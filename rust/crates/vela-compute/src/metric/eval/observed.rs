//! Samples as evaluation reads them. A window of a range selector lends them.
use super::ops::{Estimate, Rollup, rollup, seconds};
use super::{Histogram, Point};
use std::{borrow::Cow, cell::OnceCell};
use vela_core::raw::{Sample, SampleValue as V};

/// The samples of one series.
pub(super) struct Observed<'a> {
    samples: &'a [Sample],
    times: Vec<u64>,
    pub stale: Vec<usize>,
    histograms: bool,
    points: OnceCell<Vec<Point>>,
    /// None unless all values are integers.
    increases: OnceCell<Option<Vec<Increase>>>,
}
/// The sums of all steps up to a sample. Integers make them exact, and the
/// difference of two is the same as the sum of the steps between them.
#[derive(Clone, Copy, Default)]
struct Increase {
    sum: i128,
    resets: u64,
}
impl<'a> Observed<'a> {
    pub fn new(samples: &'a [Sample]) -> Self {
        Self {
            samples,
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
            increases: OnceCell::new(),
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
            return Cow::Owned(self.samples[lo..hi].iter().map(Point::raw).collect());
        }
        let all = self
            .points
            .get_or_init(|| self.samples.iter().map(Point::raw).collect());
        Cow::Borrowed(&all[lo..hi])
    }
    fn increases(&self) -> Option<&[Increase]> {
        self.increases
            .get_or_init(|| {
                let mut all = Vec::with_capacity(self.samples.len());
                let mut total = Increase::default();
                let mut last: Option<(&Sample, i64)> = None;
                for s in self.samples {
                    let x = match s.value {
                        V::Int(x) => x,
                        // A window never goes across a marker.
                        V::Stale => {
                            last = None;
                            all.push(total);
                            continue;
                        }
                        _ => return None,
                    };
                    if let Some((old, y)) = last {
                        let reset = x < y || restarted(old.event_ns, old.start_ns, s.start_ns);
                        total.sum += i128::from(x) - if reset { 0 } else { i128::from(y) };
                        total.resets += u64::from(reset);
                    }
                    last = Some((s, x));
                    all.push(total);
                }
                Some(all)
            })
            .as_deref()
    }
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
            Self::Window(all, lo, hi) if all.histograms => all.samples[*lo..*hi]
                .iter()
                .map(|s| match &s.value {
                    V::Explicit(h) => h.bucket_counts.len(),
                    V::Exponential(h) => {
                        1 + h.positive.bucket_counts.len() + h.negative.bucket_counts.len()
                    }
                    _ => 0,
                })
                .sum(),
            Self::Window(..) => 0,
        }
    }
    pub fn last(&self) -> Cow<'_, Point> {
        match self {
            Self::One(p) => Cow::Borrowed(p),
            Self::Points(p) => Cow::Borrowed(p.last().unwrap()),
            Self::Window(all, _, hi) => Cow::Owned(Point::raw(&all.samples[hi - 1])),
        }
    }
    pub fn value(&self) -> f64 {
        match self {
            Self::One(p) => p.value,
            Self::Points(p) => p.last().unwrap().value,
            Self::Window(all, _, hi) => match all.samples[hi - 1].value {
                V::Int(x) => x as f64,
                V::Double(x) => f64::from_bits(x),
                _ => f64::NAN,
            },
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
            if let Some(sums) = all.increases() {
                let seconds = seconds(all.times[lo], all.times[hi - 1])?;
                let (a, b) = (sums[lo], sums[hi - 1]);
                return op.finish(t, b.sum - a.sum, 0., b.resets - a.resets, seconds, None);
            }
            if all.histograms
                && let Some(result) = Histogram::increase(&all.samples[lo..hi])
            {
                let seconds = seconds(all.times[lo], all.times[hi - 1])?;
                let (h, resets) = result;
                return op.finish(t, 0, 0., resets, seconds, Some(Box::new(h)));
            }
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
