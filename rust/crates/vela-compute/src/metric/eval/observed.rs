//! Samples as evaluation reads them. A window of a range selector lends them.
use super::ops::{Estimate, Rollup, rollup, seconds, statistic};
use super::{Histogram, Point, Reading, number};
use crate::metric::{Distributions, Numbers, SeriesData, data::Starts, histogram::Restarts};
use std::{borrow::Cow, cell::OnceCell};
use vela_core::raw::{Sample, SampleValue as V};

enum Source<'a> {
    Samples(&'a [Sample]),
    Numbers(&'a Numbers),
    Distributions(&'a Distributions, OnceCell<Restarts>),
}
/// The samples of one series.
pub(super) struct Observed<'a> {
    source: Source<'a>,
    times: Cow<'a, [u64]>,
    pub stale: Vec<usize>,
    histograms: bool,
    points: OnceCell<Vec<Point>>,
    /// None unless all values are integers.
    restarts: OnceCell<Option<Vec<Restart>>>,
}
/// A sample at which a counter began again. An increase is the difference of
/// two values and what the restarts between them hide. Integers make it exact.
#[derive(Clone, Copy, Default)]
struct Restart {
    at: usize,
    /// The values before this and all earlier restarts.
    hidden: i128,
    /// The number of restarts so far.
    count: u64,
}
impl<'a> Observed<'a> {
    pub fn new(samples: &'a [Sample]) -> Self {
        Self {
            source: Source::Samples(samples),
            times: samples.iter().map(|s| s.event_ns).collect(),
            stale: samples
                .iter()
                .enumerate()
                .filter(|(_, s)| matches!(s.value, V::Stale))
                .map(|(i, _)| i)
                .collect(),
            histograms: samples
                .iter()
                .any(|s| matches!(s.value, V::Explicit(_) | V::Exponential(_))),
            points: OnceCell::new(),
            restarts: OnceCell::new(),
        }
    }
    pub fn columns(data: &'a SeriesData) -> Self {
        let (times, stale, source) = match data {
            SeriesData::Samples(samples) => return Self::new(samples),
            SeriesData::Numbers(n) => {
                let stale = |(i, x): (usize, &Reading)| (*x == Reading::Stale).then_some(i);
                let stale = n.values.iter().enumerate().filter_map(stale).collect();
                (&n.at_ns, stale, Source::Numbers(n))
            }
            SeriesData::Distributions(d) => {
                let source = Source::Distributions(d, OnceCell::new());
                (&d.at_ns, vec![], source)
            }
        };
        Self {
            histograms: matches!(source, Source::Distributions(..)),
            source,
            times: Cow::Borrowed(times),
            stale,
            points: OnceCell::new(),
            restarts: OnceCell::new(),
        }
    }
    /// Where the series began at a sample, and its value unless that is a
    /// distribution.
    fn reading(&self, i: usize) -> (u64, Option<Reading>) {
        match &self.source {
            Source::Samples(s) => (s[i].start_ns, Reading::of(&s[i].value)),
            Source::Numbers(n) => (n.start_ns.at(i), Some(n.values[i])),
            Source::Distributions(d, _) => (d.start_ns.at(i), None),
        }
    }
    fn point(&self, i: usize) -> Point {
        match &self.source {
            Source::Samples(s) => Point::raw(&s[i]),
            Source::Numbers(n) => Point::read(n.at_ns[i], n.start_ns.at(i), n.values[i]),
            Source::Distributions(d, _) => {
                let mut p = Point::read(d.at_ns[i], d.start_ns.at(i), Reading::Stale);
                p.histogram = Some(Box::new(Histogram::sample(d, i)));
                p
            }
        }
    }
    /// The number of buckets of some samples.
    fn buckets(&self, lo: usize, hi: usize) -> usize {
        let count = |s: &Sample| match &s.value {
            V::Explicit(h) => h.bucket_counts.len(),
            V::Exponential(h) => {
                1 + h.positive.bucket_counts.len() + h.negative.bucket_counts.len()
            }
            _ => 0,
        };
        match &self.source {
            Source::Samples(s) if self.histograms => s[lo..hi].iter().map(count).sum(),
            Source::Distributions(d, _) => (hi - lo) * d.width,
            _ => 0,
        }
    }
    /// The increase of a histogram from one sample to another and the restarts
    /// between them. None if this needs the general way.
    fn distribution(&self, first: usize, last: usize) -> Option<(Histogram, u64)> {
        match &self.source {
            Source::Samples(s) if self.histograms => Histogram::increase(&s[first..=last]),
            Source::Distributions(d, restarts) => {
                let restarts = restarts.get_or_init(|| Restarts::new(d));
                Some(Histogram::increase_between(d, restarts, first, last))
            }
            _ => None,
        }
    }
    pub fn at(&self, i: usize) -> u64 {
        self.times[i]
    }
    /// The number of samples up to `t`. The next step of a query moves only a
    /// little, so the search starts at the last answer.
    pub fn until(&self, t: u64, hint: usize) -> usize {
        let times = &self.times;
        let mut lo = hint.min(times.len());
        if lo > 0 && times[lo - 1] > t {
            return times[..lo].partition_point(|x| *x <= t);
        }
        let mut step = 1;
        while let Some(x) = times.get(lo + step - 1) {
            if *x > t {
                break;
            }
            lo += step;
            step *= 2;
        }
        let end = (lo + step - 1).min(times.len());
        lo + times[lo..end].partition_point(|x| *x <= t)
    }

    fn points(&self, lo: usize, hi: usize) -> Cow<'_, [Point]> {
        if self.histograms {
            // Too large to keep for the whole range.
            return Cow::Owned((lo..hi).map(|i| self.point(i)).collect());
        }
        let all = self
            .points
            .get_or_init(|| (0..self.times.len()).map(|i| self.point(i)).collect());
        Cow::Borrowed(&all[lo..hi])
    }
    fn restarts(&self) -> Option<&[Restart]> {
        self.restarts
            .get_or_init(|| {
                if let Source::Numbers(n) = &self.source {
                    let values = n.values.iter().map(|x| Some(*x));
                    return match &n.start_ns {
                        // Only a smaller value shows a restart.
                        Starts::Same(_) => restarts(values.map(|x| (0, 0, x))),
                        Starts::Each(starts) => {
                            let times = n.at_ns.iter().zip(starts).zip(values);
                            restarts(times.map(|((at, start), x)| (*at, *start, x)))
                        }
                    };
                }
                restarts((0..self.times.len()).map(|i| {
                    let (start, x) = self.reading(i);
                    (self.times[i], start, x)
                }))
            })
            .as_deref()
    }
    /// The increase from one sample to another and the restarts between them,
    /// if all values are integers.
    fn increase(&self, first: usize, last: usize) -> Option<(i128, u64)> {
        let restarts = self.restarts()?;
        let until = |i| {
            let n = restarts.partition_point(|r| r.at <= i);
            n.checked_sub(1)
                .map_or_else(Restart::default, |n| restarts[n])
        };
        let (a, b) = (until(first), until(last));
        let value = |i| match self.reading(i).1 {
            Some(Reading::Int(x)) => i128::from(x),
            _ => 0,
        };
        let sum = value(last) - value(first) + b.hidden - a.hidden;
        Some((sum, b.count - a.count))
    }
}
/// The restarts of a counter with these times, starts and values. None unless
/// all values are integers.
fn restarts(samples: impl Iterator<Item = (u64, u64, Option<Reading>)>) -> Option<Vec<Restart>> {
    let mut all = vec![];
    let mut total = Restart::default();
    let mut last: Option<(u64, u64, i64)> = None;
    for (i, (at, start, x)) in samples.enumerate() {
        let x = match x? {
            Reading::Int(x) => x,
            // A window never goes across a marker.
            Reading::Stale => {
                last = None;
                continue;
            }
            Reading::Double(_) => return None,
        };
        if let Some((before, old, y)) = last
            && (x < y || restarted(before, old, start))
        {
            total.at = i;
            total.hidden += i128::from(y);
            total.count += 1;
            all.push(total);
        }
        last = Some((at, start, x));
    }
    Some(all)
}
/// Whether a counter that now began at `start` restarted after a sample.
pub(in crate::metric) fn restarted(before_ns: u64, before_start: u64, start: u64) -> bool {
    start != 0 && start != before_start && start >= before_ns
}

pub(super) enum Samples<'a> {
    One(Point),
    Points(Vec<Point>),
    /// Part of a series. Not empty.
    Window(&'a Observed<'a>, usize, usize),
}
impl Samples<'_> {
    pub fn len(&self) -> usize {
        match self {
            Self::One(_) => 1,
            Self::Points(p) => p.len(),
            Self::Window(_, lo, hi) => hi - lo,
        }
    }
    pub fn buckets(&self) -> usize {
        match self {
            Self::One(p) => p.buckets(),
            Self::Points(p) => p.iter().map(Point::buckets).sum(),
            Self::Window(all, lo, hi) => all.buckets(*lo, *hi),
        }
    }
    pub fn last(&self) -> Cow<'_, Point> {
        match self {
            Self::One(p) => Cow::Borrowed(p),
            Self::Points(p) => Cow::Borrowed(p.last().unwrap()),
            Self::Window(all, _, hi) => Cow::Owned(all.point(hi - 1)),
        }
    }
    pub fn value(&self) -> f64 {
        match self {
            Self::One(p) => p.value,
            Self::Points(p) => p.last().unwrap().value,
            Self::Window(all, _, hi) => all.reading(hi - 1).1.map_or(f64::NAN, number),
        }
    }
    pub fn points(&self) -> Cow<'_, [Point]> {
        match self {
            Self::One(p) => Cow::Borrowed(std::slice::from_ref(p)),
            Self::Points(p) => Cow::Borrowed(p),
            Self::Window(all, lo, hi) => all.points(*lo, *hi),
        }
    }
    pub fn into_points(self) -> Vec<Point> {
        match self {
            Self::One(p) => vec![p],
            Self::Points(p) => p,
            Self::Window(all, lo, hi) => all.points(lo, hi).into_owned(),
        }
    }
    pub fn to_mut(&mut self) -> &mut Vec<Point> {
        if !matches!(self, Self::Points(_)) {
            *self = Self::Points(self.points().into_owned());
        }
        let Self::Points(p) = self else {
            unreachable!()
        };
        p
    }
    pub fn rollup(&self, op: Rollup, params: &[f64], t: u64) -> Estimate<Point> {
        if let Self::Window(all, lo, hi) = *self
            && hi - lo > 1
            && op.of_increases()
        {
            let lo = if op == Rollup::Irate { hi - 2 } else { lo };
            if let Some((sum, resets)) = all.increase(lo, hi - 1) {
                let seconds = seconds(all.times[lo], all.times[hi - 1])?;
                return op.finish(t, sum, 0., resets, seconds, None);
            }
            if let Some((h, resets)) = all.distribution(lo, hi - 1) {
                let seconds = seconds(all.times[lo], all.times[hi - 1])?;
                return op.finish(t, 0, 0., resets, seconds, Some(Box::new(h)));
            }
        }
        if let (Self::Window(all, lo, hi), Rollup::Statistic(stat)) = (self, op)
            && let Source::Numbers(n) = all.source
        {
            let values = n.values[*lo..*hi].iter().map(|x| number(*x));
            return statistic(stat, values.collect(), params).map(|x| Point::new(t, x));
        }
        rollup(op, &self.points(), params, t)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;
    use vela_core::{
        ExplicitHistogram,
        raw::{Kind, Series, Temporality},
    };

    /// Deterministic numbers below `n`.
    fn random(state: &mut u64, n: u64) -> u64 {
        *state = state
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        (*state >> 33) % n
    }
    fn samples(histograms: bool, seed: u64) -> Vec<Sample> {
        let mut state = seed;
        let series = Arc::new(Series {
            service: "s".into(),
            resource: Arc::default(),
            resource_schema: "".into(),
            scope: String::new(),
            scope_version: String::new(),
            scope_schema: String::new(),
            scope_labels: vela_core::raw::Labels::default(),
            name: "n".into(),
            unit: "".into(),
            labels: vela_core::raw::Labels::default(),
            kind: if histograms {
                Kind::Explicit(Temporality::Cumulative)
            } else {
                Kind::Sum {
                    temporality: Temporality::Cumulative,
                    monotonic: true,
                }
            },
        });
        let mut start_ns = 1;
        let mut total = i64::MAX - 500;
        let mut counts = vec![0u64; 4];
        (1..=80)
            .map(|i| {
                let event_ns = i * 1_000_000_000;
                match random(&mut state, 12) {
                    // A restart that only the start time shows.
                    0 => start_ns = event_ns - 1,
                    1 => {
                        total = 3;
                        counts.fill(0);
                    }
                    2 if !histograms => {
                        return Sample {
                            series: series.clone(),
                            start_ns,
                            event_ns,
                            received_ns: 0,
                            explicit_time: true,
                            flags: 1,
                            value: V::Stale,
                        };
                    }
                    _ => {}
                }
                total = total.saturating_add_unsigned(random(&mut state, 50));
                counts[random(&mut state, 4) as usize] += random(&mut state, 9);
                let value = if histograms {
                    V::Explicit(Box::new(ExplicitHistogram {
                        count: counts.iter().sum(),
                        sum: (random(&mut state, 60) > 0).then_some(i as f64 * 0.1),
                        min: None,
                        max: None,
                        bounds: vec![1., 2.5, 9.],
                        bucket_counts: counts.clone(),
                    }))
                } else {
                    V::Int(total)
                };
                Sample {
                    series: series.clone(),
                    start_ns,
                    event_ns,
                    received_ns: 0,
                    explicit_time: true,
                    flags: 0,
                    value,
                }
            })
            .collect()
    }

    #[test]
    fn windows_of_counters_equal_the_sum_of_their_steps() {
        let mut compared = 0;
        for seed in 1..6 {
            for histograms in [false, true] {
                let samples = samples(histograms, seed);
                let all = Observed::new(&samples);
                for lo in 0..samples.len() {
                    for hi in lo + 1..=(lo + 25).min(samples.len()) {
                        if all.stale.iter().any(|i| (lo..hi).contains(i)) {
                            break;
                        }
                        let window = Samples::Window(&all, lo, hi);
                        for op in ["rate", "irate", "increase", "resets"] {
                            let op = Rollup::new(op).unwrap();
                            let text =
                                |r: Estimate<Point>| r.map(|p| serde_json::to_string(&p).unwrap());
                            let direct = rollup(op, &window.points(), &[], 5);
                            assert_eq!(text(window.rollup(op, &[], 5)), text(direct));
                            compared += 1;
                        }
                    }
                }
            }
        }
        assert!(compared > 10_000);
    }

    #[test]
    fn a_search_does_not_depend_on_its_start() {
        let samples = samples(false, 7);
        let all = Observed::new(&samples);
        for t in (0..83_000_000_000).step_by(500_000_000) {
            let expected = samples.iter().filter(|s| s.event_ns <= t).count();
            for hint in 0..=samples.len() + 2 {
                assert_eq!(all.until(t, hint), expected);
            }
        }
    }
}
