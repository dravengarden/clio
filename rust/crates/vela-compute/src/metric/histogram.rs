use super::eval::restarted;
use serde::Serialize;
use std::collections::BTreeMap;
use vela_core::raw::{Sample, SampleValue as V};
pub(super) const INVALID: &str = "incompatible_histogram";
type Result<T> = std::result::Result<T, &'static str>;
#[derive(Clone, Debug, PartialEq, Serialize)]
enum Layout {
    Explicit(Vec<f64>),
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
/// Signed exponential indices leave key zero for the zero bucket.
#[derive(Clone, Debug, Serialize)]
pub struct Histogram {
    layout: Layout,
    bins: BTreeMap<i64, Bin>,
    pub count: f64,
    pub sum: Option<f64>,
    #[serde(skip)]
    exact: u128,
}
impl Histogram {
    pub(super) fn len(&self) -> usize {
        self.bins.len()
    }
    pub(super) fn raw(v: &V) -> Option<Self> {
        let mut bins = BTreeMap::new();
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
                (Layout::Explicit(h.bounds.clone()), h.count, h.sum)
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
        let bins = counts
            .into_iter()
            .enumerate()
            .map(|(i, exact)| {
                let (low, high) = Self::explicit_range(&first.bounds, i);
                let bin = Bin {
                    low,
                    high,
                    log: false,
                    count: exact as f64,
                    exact,
                };
                (i64::try_from(i).unwrap(), bin)
            })
            .collect();
        let h = Self {
            layout: Layout::Explicit(first.bounds.clone()),
            bins,
            count: count as f64,
            sum,
            exact: count,
        };
        Some((h, resets))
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
        let mut bins = BTreeMap::new();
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
            layout: Layout::Explicit(bounds),
            sum: None,
            exact: 0,
        })
    }
    pub(super) fn difference(&mut self, old: &Self, restart: bool) -> Result<bool> {
        if self.layout != old.layout {
            return Err(INVALID);
        }
        if restart
            || self.exact < old.exact
            || old
                .bins
                .iter()
                .any(|(k, b)| self.bins.get(k).map_or(0, |v| v.exact) < b.exact)
        {
            return Ok(true);
        }
        for (k, b) in &mut self.bins {
            b.exact -= old.bins.get(k).map_or(0, |x| x.exact);
            b.count = b.exact as f64;
        }
        self.sum = self.sum.zip(old.sum).map(|(a, b)| a - b);
        self.exact -= old.exact;
        self.count = self.exact as f64;
        Ok(false)
    }
    pub(super) fn add(&mut self, other: &Self, exact: bool) -> Result<()> {
        if self.layout != other.layout {
            return Err(INVALID);
        }
        for (k, b) in &other.bins {
            if let Some(x) = self.bins.get_mut(k) {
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
        for b in self.bins.values_mut() {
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
        if self.count <= 0. || self.bins.is_empty() {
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
        for b in self.bins.values().filter(|b| b.count > 0.) {
            if rank <= b.count {
                let f = rank / b.count;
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
