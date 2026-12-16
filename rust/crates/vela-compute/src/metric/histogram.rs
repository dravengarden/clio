use serde::Serialize;
use std::collections::BTreeMap;
use vela_core::raw::SampleValue as V;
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
                    let high = h.bounds.get(i).copied().unwrap_or(f64::INFINITY);
                    let low = if i == 0 {
                        high.min(0.)
                    } else {
                        h.bounds[i - 1]
                    };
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
