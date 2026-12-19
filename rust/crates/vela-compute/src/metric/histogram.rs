use super::{Distributions, eval::restarted};
use serde::{Serialize, Serializer};
use std::sync::Arc;
use vela_core::raw::{Sample, SampleValue as V};
pub(super) const INVALID: &str = "incompatible_histogram";
type Result<T> = std::result::Result<T, &'static str>;
#[derive(Clone, Debug, PartialEq, Serialize)]
enum Layout {
    Explicit(Arc<[f64]>),
    Exponential(i32, f64),
}
#[derive(Clone, Debug, Serialize)]
struct Bin {
    low: f64,
    high: f64,
    log: bool,
    count: f64,
    #[serde(skip)]
    exact: u128,
}
/// Bins by key, in order.
#[derive(Clone, Debug, Default)]
struct Bins(Vec<(i64, Bin)>);
impl Bins {
    fn find(&self, key: i64) -> std::result::Result<usize, usize> {
        self.0.binary_search_by_key(&key, |(k, _)| *k)
    }
    fn get(&self, key: i64) -> Option<&Bin> {
        self.find(key).ok().map(|i| &self.0[i].1)
    }
    fn insert(&mut self, key: i64, bin: Bin) {
        match self.find(key) {
            Ok(i) => self.0[i].1 = bin,
            Err(i) => self.0.insert(i, (key, bin)),
        }
    }
    fn values(&self) -> impl DoubleEndedIterator<Item = &Bin> + ExactSizeIterator {
        self.0.iter().map(|(_, b)| b)
    }
    /// Whether both have the same keys, so that they can be read side by side.
    fn match_keys(&self, other: &Self) -> bool {
        self.0.len() == other.0.len() && self.0.iter().zip(&other.0).all(|(a, b)| a.0 == b.0)
    }
}
impl Serialize for Bins {
    fn serialize<S: Serializer>(&self, s: S) -> std::result::Result<S::Ok, S::Error> {
        s.collect_map(self.0.iter().map(|(k, b)| (k, b)))
    }
}
/// Signed exponential indices leave key zero for the zero bucket.
#[derive(Clone, Debug, Serialize)]
pub struct Histogram {
    layout: Layout,
    bins: Bins,
    pub count: f64,
    pub sum: Option<f64>,
    #[serde(skip)]
    exact: u128,
}
impl Histogram {
    pub(super) fn len(&self) -> usize {
        self.bins.0.len()
    }
    pub(super) fn raw(v: &V) -> Option<Self> {
        let mut bins = Bins::default();
        let mut add = |key, low, high, log, count: u64| {
            bins.insert(
                key,
                Bin {
                    low,
                    high,
                    log,
                    count: count as f64,
                    exact: u128::from(count),
                },
            );
        };
        let (layout, count, sum) = match v {
            V::Explicit(h) => {
                for (i, c) in h.bucket_counts.iter().enumerate() {
                    let (low, high) = Self::explicit_range(&h.bounds, i);
                    add(i64::try_from(i).unwrap(), low, high, false, *c);
                }
                (Layout::Explicit(h.bounds.as_slice().into()), h.count, h.sum)
            }
            V::Exponential(h) => {
                let z = h.zero_threshold;
                add(0, -z, z, false, h.zero_count);
                let step = 2f64.powi(-h.scale);
                for (neg, b) in [(true, &h.negative), (false, &h.positive)] {
                    for (i, c) in b.bucket_counts.iter().enumerate() {
                        let index = i64::from(b.offset) + i64::try_from(i).unwrap();
                        let key = index + (1i64 << 33);
                        let lo = (index as f64 * step).exp2().max(z);
                        let hi = ((index + 1) as f64 * step).exp2();
                        if neg {
                            add(-key, -hi, -lo, true, *c);
                        } else {
                            add(key, lo, hi, true, *c);
                        }
                    }
                }
                (
                    Layout::Exponential(h.scale, z),
                    h.count,
                    h.sum.is_finite().then_some(h.sum),
                )
            }
            _ => return None,
        };
        Some(Self {
            bins,
            layout,
            count: count as f64,
            sum,
            exact: u128::from(count),
        })
    }
    /// The increase over a window of a cumulative series and its resets. The
    /// same as [`Self::difference`] of each step and [`Self::add`], without a
    /// histogram for every sample. None if the window needs the general way.
    pub(super) fn increase<'a>(window: &'a [Sample]) -> Option<(Self, u64)> {
        let explicit = |s: &'a Sample| match &s.value {
            V::Explicit(h) => Some(&**h),
            _ => None,
        };
        let first = explicit(&window[0])?;
        let mut old = first;
        let mut counts = vec![0u128; first.bucket_counts.len()];
        let (mut count, mut sum, mut resets) = (0u128, None, 0);
        for (i, w) in window.windows(2).enumerate() {
            let new = explicit(&w[1])?;
            if new.bounds != first.bounds || new.bucket_counts.len() != counts.len() {
                return None;
            }
            let reset = restarted(w[0].event_ns, w[0].start_ns, w[1].start_ns)
                || new.count < old.count
                || new
                    .bucket_counts
                    .iter()
                    .zip(&old.bucket_counts)
                    .any(|(new, old)| new < old);
            let step = if reset {
                count += u128::from(new.count);
                for (c, new) in counts.iter_mut().zip(&new.bucket_counts) {
                    *c += u128::from(*new);
                }
                new.sum
            } else {
                count += u128::from(new.count - old.count);
                for ((c, new), old) in counts
                    .iter_mut()
                    .zip(&new.bucket_counts)
                    .zip(&old.bucket_counts)
                {
                    *c += u128::from(new - old);
                }
                new.sum.zip(old.sum).map(|(a, b)| a - b)
            };
            sum = if i == 0 {
                step
            } else {
                sum.zip(step).map(|(a, b): (f64, f64)| a + b)
            };
            resets += u64::from(reset);
            old = new;
        }
        let bounds = first.bounds.as_slice().into();
        Some((Self::exact(&bounds, &counts, count, sum), resets))
    }
    fn exact(bounds: &Arc<[f64]>, counts: &[u128], count: u128, sum: Option<f64>) -> Self {
        let bin = |(i, exact): (usize, &u128)| {
            let (low, high) = Self::explicit_range(bounds, i);
            let bin = Bin {
                low,
                high,
                log: false,
                count: *exact as f64,
                exact: *exact,
            };
            (i64::try_from(i).unwrap(), bin)
        };
        Self {
            layout: Layout::Explicit(Arc::clone(bounds)),
            bins: Bins(counts.iter().enumerate().map(bin).collect()),
            count: count as f64,
            sum,
            exact: count,
        }
    }
    /// One sample of many.
    pub(super) fn sample(all: &Distributions, i: usize) -> Self {
        let counts: Vec<_> = all.buckets(i).iter().copied().map(u128::from).collect();
        Self::exact(&all.bounds, &counts, all.counts[i].into(), all.sums[i])
    }
    /// The same as [`Self::increase`] over the samples from `first` to `last`.
    pub(super) fn increase_between(
        all: &Distributions,
        restarts: &Restarts,
        first: usize,
        last: usize,
    ) -> (Self, u64) {
        let (a, b) = (restarts.until(first), restarts.until(last));
        let mut counts = Vec::with_capacity(all.width);
        // Differences of hidden counts are never negative.
        for k in 0..all.width {
            let seen = u128::from(all.buckets(last)[k]) + restarts.hidden(b, k + 1);
            counts.push(seen - u128::from(all.buckets(first)[k]) - restarts.hidden(a, k + 1));
        }
        let seen = u128::from(all.counts[last]) + restarts.hidden(b, 0);
        let count = seen - u128::from(all.counts[first]) - restarts.hidden(a, 0);
        // The order in which floating point numbers are added matters.
        let mut next = a;
        let mut sum = None;
        for i in first + 1..=last {
            let new = all.sums[i];
            let step = if restarts.at.get(next) == Some(&i) {
                next += 1;
                new
            } else {
                new.zip(all.sums[i - 1]).map(|(a, b)| a - b)
            };
            sum = if i == first + 1 {
                step
            } else {
                sum.zip(step).map(|(a, b): (f64, f64)| a + b)
            };
            if sum.is_none() {
                break;
            }
        }
        (
            Self::exact(&all.bounds, &counts, count, sum),
            (b - a) as u64,
        )
    }
    fn explicit_range(bounds: &[f64], i: usize) -> (f64, f64) {
        let high = bounds.get(i).copied().unwrap_or(f64::INFINITY);
        let low = if i == 0 { high.min(0.) } else { bounds[i - 1] };
        (low, high)
    }
    pub(super) fn classic(mut pairs: Vec<(f64, f64)>) -> Result<Self> {
        pairs.sort_by(|a, b| a.0.total_cmp(&b.0));
        if pairs.len() < 2 || pairs.last().unwrap().0 != f64::INFINITY {
            return Err(INVALID);
        }
        let mut bounds = vec![];
        let mut bins = Bins::default();
        let mut count = 0.;
        for (i, (high, x)) in pairs.into_iter().enumerate() {
            if high.is_nan()
                || high == f64::NEG_INFINITY
                || !x.is_finite()
                || x < count
                || bounds.last().is_some_and(|p| *p >= high)
            {
                return Err(INVALID);
            }
            let low = bounds.last().copied().unwrap_or(high.min(0.));
            bins.insert(
                i64::try_from(i).unwrap(),
                Bin {
                    low,
                    high,
                    count: x - count,
                    log: false,
                    exact: 0,
                },
            );
            count = x;
            if high.is_finite() {
                bounds.push(high);
            }
        }
        Ok(Self {
            bins,
            count,
            layout: Layout::Explicit(bounds.into()),
            sum: None,
            exact: 0,
        })
    }
    /// Whether both have the same buckets. Explicit ones can be left out, which
    /// the bounds do not tell from a single bucket.
    fn fits(&self, other: &Self) -> bool {
        self.layout == other.layout
            && (matches!(self.layout, Layout::Exponential(..)) || self.len() == other.len())
    }
    pub(super) fn difference(&mut self, old: &Self, restart: bool) -> Result<bool> {
        if !self.fits(old) {
            return Err(INVALID);
        }
        let fell = |(k, b): &(i64, Bin)| self.bins.get(*k).map_or(0, |v| v.exact) < b.exact;
        if restart || self.exact < old.exact || old.bins.0.iter().any(fell) {
            return Ok(true);
        }
        for (k, b) in &mut self.bins.0 {
            b.exact -= old.bins.get(*k).map_or(0, |x| x.exact);
            b.count = b.exact as f64;
        }
        self.sum = self.sum.zip(old.sum).map(|(a, b)| a - b);
        self.exact -= old.exact;
        self.count = self.exact as f64;
        Ok(false)
    }
    pub(super) fn add(&mut self, other: &Self, exact: bool) -> Result<()> {
        if !self.fits(other) {
            return Err(INVALID);
        }
        let aligned = self.bins.match_keys(&other.bins);
        for (i, (k, b)) in other.bins.0.iter().enumerate() {
            let place = if aligned { Ok(i) } else { self.bins.find(*k) };
            if let Ok(i) = place {
                let x = &mut self.bins.0[i].1;
                x.exact = x.exact.checked_add(b.exact).ok_or("arithmetic_overflow")?;
                x.count = if exact {
                    x.exact as f64
                } else {
                    x.count + b.count
                };
            } else {
                self.bins.insert(*k, b.clone());
            }
        }
        self.sum = self.sum.zip(other.sum).map(|(a, b)| a + b);
        self.exact = self
            .exact
            .checked_add(other.exact)
            .ok_or("arithmetic_overflow")?;
        self.count = if exact {
            self.exact as f64
        } else {
            self.count + other.count
        };
        Ok(())
    }
    pub(super) fn divide(&mut self, d: f64) {
        self.count /= d;
        self.sum = self.sum.map(|s| s / d);
        for (_, b) in &mut self.bins.0 {
            b.count /= d;
        }
    }
    pub(super) fn estimate(&self, op: &str, args: &[f64]) -> Result<f64> {
        if op == "histogram_count" {
            return Ok(self.count);
        }
        if op == "histogram_sum" {
            return self.sum.ok_or("histogram_sum_unknown");
        }
        if self.count <= 0. || self.bins.0.is_empty() {
            return Err("empty_histogram");
        }
        if op == "histogram_fraction" {
            let cdf = |x: f64| {
                self.bins
                    .values()
                    .map(|b| {
                        b.count
                            * if x >= b.high {
                                1.
                            } else if x <= b.low {
                                0.
                            } else if b.log {
                                (x / b.low).ln() / (b.high / b.low).ln()
                            } else {
                                (x - b.low) / (b.high - b.low)
                            }
                    })
                    .sum::<f64>()
            };
            return Ok(((cdf(args[1]) - cdf(args[0])) / self.count).max(0.));
        }
        if !(0.0..=1.).contains(&args[0]) {
            return Err("invalid_quantile");
        }
        let mut rank = self.count * args[0];
        // Rounding can leave a little after the last bucket.
        let rest = self.count * 1e-9;
        let last = self.bins.values().rposition(|b| b.count > 0.);
        for (i, b) in self.bins.values().enumerate().filter(|(_, b)| b.count > 0.) {
            let is_last = Some(i) == last;
            if args[0] >= 1. && !is_last {
                continue;
            }
            if rank <= b.count || is_last && (args[0] >= 1. || rank <= b.count + rest) {
                let f = (rank / b.count).min(1.);
                return Ok(if !b.high.is_finite() {
                    b.low
                } else if b.log {
                    b.low * (b.high / b.low).powf(f)
                } else {
                    b.low + (b.high - b.low) * f
                });
            }
            rank -= b.count;
        }
        Err(INVALID)
    }
}

/// Where a series of histograms began again, and the counts that this hides.
pub(super) struct Restarts {
    at: Vec<usize>,
    /// For each restart, the sums before it and all earlier ones: of the count
    /// and of each bucket.
    hidden: Vec<u128>,
    width: usize,
}
impl Restarts {
    pub(super) fn new(all: &Distributions) -> Self {
        let width = all.width + 1;
        let mut found = Self {
            at: vec![],
            hidden: vec![],
            width,
        };
        for i in 1..all.at_ns.len() {
            let (old, new) = (all.buckets(i - 1), all.buckets(i));
            if restarted(all.at_ns[i - 1], all.start_ns.at(i - 1), all.start_ns.at(i))
                || all.counts[i] < all.counts[i - 1]
                || new.iter().zip(old).any(|(new, old)| new < old)
            {
                let before = found.hidden.len().checked_sub(width);
                for k in 0..width {
                    let last = if k == 0 {
                        all.counts[i - 1]
                    } else {
                        old[k - 1]
                    };
                    let sum = before.map_or(0, |before| found.hidden[before + k]);
                    found.hidden.push(sum + u128::from(last));
                }
                found.at.push(i);
            }
        }
        found
    }
    /// The number of restarts up to a sample.
    fn until(&self, i: usize) -> usize {
        self.at.partition_point(|at| *at <= i)
    }
    fn hidden(&self, restarts: usize, k: usize) -> u128 {
        let row = restarts.checked_sub(1);
        row.map_or(0, |row| self.hidden[row * self.width + k])
    }
}
