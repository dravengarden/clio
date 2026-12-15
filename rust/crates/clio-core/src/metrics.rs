//! Metric points computed by Clio: delta `sum`, `gauge`, and delta
//! `exp_histogram`, with the `OTel` data-point fields.

// Bucket vectors hold at most a few hundred entries and scales stay within
// [-10, 20] after validation, so these casts cannot wrap.
#![allow(clippy::cast_possible_wrap)]

use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

/// Maximum buckets per sign (the `OTel` SDK default `MaxSize`).
pub const MAX_BUCKETS: usize = 160;
/// Starting scale (the `OTel` SDK default `MaxScale`).
pub const MAX_SCALE: i32 = 20;
/// Merges never downscale below this.
pub const MIN_SCALE: i32 = -10;

/// One sign's buckets: `counts[i]` belongs to bucket index `offset + i`, which
/// covers `(base^index, base^(index+1)]` with `base = 2^(2^-scale)`.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct Buckets {
    pub offset: i32,
    #[serde(default)]
    pub bucket_counts: Vec<u64>,
}

impl Buckets {
    fn is_empty(&self) -> bool {
        self.bucket_counts.is_empty()
    }

    fn end(&self) -> i64 {
        i64::from(self.offset) + self.bucket_counts.len() as i64
    }

    /// Range of indices if `idx` were added.
    fn span_with(&self, idx: i64) -> usize {
        if self.is_empty() {
            return 1;
        }
        let lo = i64::from(self.offset).min(idx);
        let hi = (self.end() - 1).max(idx);
        (hi - lo + 1) as usize
    }

    fn add(&mut self, idx: i64, n: u64) {
        let idx32 = idx as i32;
        if self.is_empty() {
            self.offset = idx32;
            self.bucket_counts.push(n);
            return;
        }
        if idx < i64::from(self.offset) {
            let grow = (i64::from(self.offset) - idx) as usize;
            let mut counts = vec![0; grow];
            counts.append(&mut self.bucket_counts);
            self.bucket_counts = counts;
            self.offset = idx32;
        } else if idx >= self.end() {
            self.bucket_counts
                .resize((idx - i64::from(self.offset) + 1) as usize, 0);
        }
        self.bucket_counts[(idx - i64::from(self.offset)) as usize] += n;
    }

    fn downscale(&mut self, by: u32) {
        if by == 0 || self.is_empty() {
            return;
        }
        let old = std::mem::take(&mut self.bucket_counts);
        let old_offset = i64::from(self.offset);
        self.offset = (old_offset >> by) as i32;
        for (i, n) in old.into_iter().enumerate() {
            if n > 0 {
                self.add((old_offset + i as i64) >> by, n);
            }
        }
        // `add` on an empty set re-bases the offset; keep it at the first index.
        if self.bucket_counts.is_empty() {
            self.offset = 0;
        }
    }

    /// Smallest downscale that lets `[lo, hi]` fit in [`MAX_BUCKETS`].
    fn needed_downscale(lo: i64, hi: i64) -> u32 {
        let mut by = 0;
        while ((hi >> by) - (lo >> by) + 1) as usize > MAX_BUCKETS {
            by += 1;
        }
        by
    }
}

/// A base-2 exponential histogram (`OTel` `ExponentialHistogramDataPoint`
/// values).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ExpHistogram {
    pub scale: i32,
    pub count: u64,
    /// May overflow to ±infinity, stored as `null` and read back as NaN.
    #[serde(deserialize_with = "f64_or_null")]
    pub sum: f64,
    #[serde(deserialize_with = "f64_or_null")]
    pub min: f64,
    #[serde(deserialize_with = "f64_or_null")]
    pub max: f64,
    pub zero_count: u64,
    #[serde(default)]
    pub zero_threshold: f64,
    #[serde(default)]
    pub positive: Buckets,
    #[serde(default)]
    pub negative: Buckets,
}

impl Default for ExpHistogram {
    fn default() -> Self {
        Self {
            scale: MAX_SCALE,
            count: 0,
            sum: 0.0,
            min: f64::INFINITY,
            max: f64::NEG_INFINITY,
            zero_count: 0,
            zero_threshold: 0.0,
            positive: Buckets::default(),
            negative: Buckets::default(),
        }
    }
}

/// JSON writes non-finite numbers as `null`; read them back as NaN.
fn f64_or_null<'de, D: serde::Deserializer<'de>>(d: D) -> Result<f64, D::Error> {
    Ok(Option::<f64>::deserialize(d)?.unwrap_or(f64::NAN))
}

/// `v` clamped to `[lo, hi]` without panicking on NaN or inverted bounds.
fn clamp(v: f64, lo: f64, hi: f64) -> f64 {
    v.max(lo).min(hi)
}

/// Bucket index of magnitude `v > 0` at `scale`.
fn index_of(v: f64, scale: i32) -> i64 {
    if scale > 0 {
        ((v.log2() * f64::from(1_u32 << scale)).ceil() as i64) - 1
    } else {
        // Exact for powers of two: bucket i holds (2^i, 2^(i+1)] at scale 0.
        let (mant, exp) = frexp(v);
        // Exact comparison on purpose: only exact powers of two sit on a boundary.
        #[allow(clippy::float_cmp)]
        let idx0 = if mant == 0.5 {
            i64::from(exp) - 2
        } else {
            i64::from(exp) - 1
        };
        idx0 >> (-scale)
    }
}

/// `v = mant * 2^exp` with `mant` in `[0.5, 1)`, for finite `v > 0`.
fn frexp(v: f64) -> (f64, i32) {
    let bits = v.to_bits();
    let raw_exp = ((bits >> 52) & 0x7ff) as i32;
    if raw_exp == 0 {
        // Subnormal: scale up first.
        let (m, e) = frexp(v * 2f64.powi(64));
        return (m, e - 64);
    }
    let mant = f64::from_bits((bits & !(0x7ff << 52)) | (1022 << 52));
    (mant, raw_exp - 1022)
}

/// Lower boundary of bucket `idx` at `scale`.
fn lower_bound(idx: i64, scale: i32) -> f64 {
    (idx as f64 / f64::from(scale).exp2()).exp2()
}

impl ExpHistogram {
    /// Row one finite value (non-finite values are ignored).
    pub fn record(&mut self, v: f64) {
        if !v.is_finite() {
            return;
        }
        self.count += 1;
        self.sum += v;
        self.min = self.min.min(v);
        self.max = self.max.max(v);
        if v.abs() <= self.zero_threshold || v == 0.0 {
            self.zero_count += 1;
            return;
        }
        let idx = index_of(v.abs(), self.scale);
        let buckets = if v > 0.0 {
            &self.positive
        } else {
            &self.negative
        };
        if buckets.span_with(idx) > MAX_BUCKETS {
            let lo = i64::from(buckets.offset).min(idx);
            let hi = (buckets.end() - 1).max(idx);
            let by = Buckets::needed_downscale(lo, hi);
            self.downscale(by);
        }
        let idx = index_of(v.abs(), self.scale);
        if v > 0.0 {
            self.positive.add(idx, 1);
        } else {
            self.negative.add(idx, 1);
        }
    }

    fn downscale(&mut self, by: u32) {
        if by == 0 {
            return;
        }
        self.positive.downscale(by);
        self.negative.downscale(by);
        self.scale -= by as i32;
    }

    /// Merge `other` into `self`, downscaling to a common scale (never below
    /// [`MIN_SCALE`]). Returns `false` (and leaves `self` unchanged) when the
    /// zero thresholds differ or the data cannot fit.
    pub fn merge(&mut self, other: &ExpHistogram) -> bool {
        if !self.is_valid() || !other.is_valid() {
            return false;
        }
        if other.count == 0 {
            return true;
        }
        if self.count == 0 {
            *self = other.clone();
            return true;
        }
        if self.zero_threshold.to_bits() != other.zero_threshold.to_bits()
            || self.count.checked_add(other.count).is_none()
        {
            return false;
        }
        let mut a = self.clone();
        let mut b = other.clone();
        let scale = a.scale.min(b.scale);
        a.downscale((a.scale - scale) as u32);
        b.downscale((b.scale - scale) as u32);
        let mut by = 0;
        for (x, y) in [(&a.positive, &b.positive), (&a.negative, &b.negative)] {
            let ranges: Vec<(i64, i64)> = [x, y]
                .into_iter()
                .filter(|b| !b.is_empty())
                .map(|b| (i64::from(b.offset), b.end() - 1))
                .collect();
            if let (Some(lo), Some(hi)) = (
                ranges.iter().map(|r| r.0).min(),
                ranges.iter().map(|r| r.1).max(),
            ) {
                by = by.max(Buckets::needed_downscale(lo, hi));
            }
        }
        if a.scale - (by as i32) < MIN_SCALE {
            return false;
        }
        a.downscale(by);
        b.downscale(by);
        for (dst, src) in [
            (&mut a.positive, &b.positive),
            (&mut a.negative, &b.negative),
        ] {
            for (i, &n) in src.bucket_counts.iter().enumerate() {
                if n > 0 {
                    dst.add(i64::from(src.offset) + i as i64, n);
                }
            }
        }
        let Some(new_count) = a.count.checked_add(b.count) else {
            return false;
        };
        let Some(new_zero) = a.zero_count.checked_add(b.zero_count) else {
            return false;
        };
        let new_sum = if a.sum.is_nan() || b.sum.is_nan() {
            f64::NAN
        } else {
            let s = a.sum + b.sum;
            if !s.is_finite() {
                return false;
            }
            s
        };
        a.count = new_count;
        a.sum = new_sum;
        a.zero_count = new_zero;
        a.min = if a.min.is_nan() || b.min.is_nan() {
            f64::NAN
        } else {
            a.min.min(b.min)
        };
        a.max = if a.max.is_nan() || b.max.is_nan() {
            f64::NAN
        } else {
            a.max.max(b.max)
        };
        *self = a;
        true
    }

    /// Estimate quantile `q` in `[0, 1]`: the harmonic midpoint of the bucket
    /// holding the rank, clamped to `[min, max]`.
    #[must_use]
    pub fn quantile(&self, q: f64) -> Option<f64> {
        if self.count == 0 {
            return None;
        }
        let rank = ((q.clamp(0.0, 1.0) * self.count as f64).ceil() as u64).max(1);
        let mid = |idx: i64| {
            let lo = lower_bound(idx, self.scale);
            let hi = lower_bound(idx + 1, self.scale);
            // Harmonic mean, written so large and small bounds cannot overflow.
            2.0 / (1.0 / lo + 1.0 / hi)
        };
        let mut seen = 0_u64;
        // Most negative first: negative buckets from the largest magnitude down.
        for (i, &n) in self.negative.bucket_counts.iter().enumerate().rev() {
            seen += n;
            if seen >= rank {
                let idx = i64::from(self.negative.offset) + i as i64;
                return Some(clamp(-mid(idx), self.min, self.max));
            }
        }
        seen += self.zero_count;
        if seen >= rank {
            return Some(clamp(0.0, self.min, self.max));
        }
        for (i, &n) in self.positive.bucket_counts.iter().enumerate() {
            seen += n;
            if seen >= rank {
                let idx = i64::from(self.positive.offset) + i as i64;
                return Some(clamp(mid(idx), self.min, self.max));
            }
        }
        if self.max.is_finite() {
            Some(self.max)
        } else if !self.positive.is_empty() {
            Some(mid(self.positive.end() - 1))
        } else if self.zero_count > 0 {
            Some(0.0)
        } else if !self.negative.is_empty() {
            Some(-mid(i64::from(self.negative.offset)))
        } else {
            None
        }
    }

    /// Whether a histogram read from disk is internally consistent (scale in
    /// range, bucket counts adding up to `count`, bounded bucket ranges).
    #[must_use]
    pub fn is_valid(&self) -> bool {
        let buckets_ok = |b: &Buckets| {
            b.bucket_counts.len() <= MAX_BUCKETS * 2
                && i64::from(b.offset) + (b.bucket_counts.len() as i64) < i64::from(i32::MAX)
        };
        let total = self
            .positive
            .bucket_counts
            .iter()
            .chain(&self.negative.bucket_counts)
            .try_fold(self.zero_count, |acc, &n| acc.checked_add(n));
        (MIN_SCALE..=MAX_SCALE).contains(&self.scale)
            && buckets_ok(&self.positive)
            && buckets_ok(&self.negative)
            && total == Some(self.count)
            && self.zero_threshold >= 0.0
            && (self.count == 0
                || self.min.partial_cmp(&self.max) != Some(std::cmp::Ordering::Greater))
    }

    /// Worst-case relative error of [`Self::quantile`] at the current scale.
    #[must_use]
    pub fn relative_error(&self) -> f64 {
        // Compute `(base - 1) / (base + 1) = (1 - base^-1) / (1 + base^-1)` using the reciprocal
        // base so negative scales down to `-10` (`2^1024`) remain finite (`1.0`) instead of `NaN` (R17#33).
        let inv_base = (-((-f64::from(self.scale)).exp2())).exp2();
        (1.0 - inv_base) / (1.0 + inv_base)
    }
}

/// A number data point value: `as_int` or `as_double`, as in OTLP.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct Number {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub as_int: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub as_double: Option<f64>,
}

impl Number {
    #[must_use]
    pub fn int(v: i64) -> Self {
        Self {
            as_int: Some(v),
            as_double: None,
        }
    }

    #[must_use]
    pub fn double(v: f64) -> Self {
        Self {
            as_int: None,
            as_double: Some(v),
        }
    }
}

/// The value of one metric point.
/// Maximum number of explicit bucket boundaries accepted per OTLP `Histogram` (R15#39).
pub const MAX_EXPLICIT_HISTOGRAM_BOUNDS: usize = 256;

/// Bounded OTLP explicit-bucket histogram (R15#39).
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct ExplicitHistogram {
    pub count: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sum: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub min: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max: Option<f64>,
    #[serde(default)]
    pub bounds: Vec<f64>,
    #[serde(default)]
    pub bucket_counts: Vec<u64>,
}

impl ExplicitHistogram {
    /// Validate invariants: bounded strictly ascending finite bounds, exact `bounds.len() + 1`
    /// bucket counts summing to `count`, and finite optional `sum`/`min`/`max`.
    #[must_use]
    pub fn is_valid(&self) -> bool {
        if self.bounds.len() > MAX_EXPLICIT_HISTOGRAM_BOUNDS {
            return false;
        }
        let count_and_sum_only = self.bounds.is_empty() && self.bucket_counts.is_empty();
        if !count_and_sum_only && self.bucket_counts.len() != self.bounds.len() + 1 {
            return false;
        }
        let mut prev: Option<f64> = None;
        for &b in &self.bounds {
            if !b.is_finite() {
                return false;
            }
            if let Some(p) = prev
                && b <= p
            {
                return false;
            }
            prev = Some(b);
        }
        if self.sum.is_some_and(|v| !v.is_finite())
            || self.min.is_some_and(|v| !v.is_finite())
            || self.max.is_some_and(|v| !v.is_finite())
        {
            return false;
        }
        if let (Some(lo), Some(hi)) = (self.min, self.max)
            && lo > hi
        {
            return false;
        }
        if count_and_sum_only {
            return true;
        }
        let sum_counts = self
            .bucket_counts
            .iter()
            .try_fold(0_u64, |acc, &c| acc.checked_add(c));
        sum_counts == Some(self.count)
    }

    /// Stable hash of bucket boundaries (and presence of bucket distribution) used to partition
    /// incompatible explicit-bucket schemas (R16#39).
    #[must_use]
    pub fn bounds_hash(&self) -> u64 {
        let mut h: u64 = 0xcbf2_9ce4_8422_2325;
        h ^= u64::from(self.bucket_counts.is_empty());
        h = h.wrapping_mul(0x0100_0000_01b3);
        for b in (self.bounds.len() as u64).to_le_bytes() {
            h ^= u64::from(b);
            h = h.wrapping_mul(0x0100_0000_01b3);
        }
        for &bound in &self.bounds {
            // Canonicalize -0.0 to +0.0.
            let bits = if bound == 0.0 {
                0.0_f64.to_bits()
            } else {
                bound.to_bits()
            };
            for b in bits.to_le_bytes() {
                h ^= u64::from(b);
                h = h.wrapping_mul(0x0100_0000_01b3);
            }
        }
        h
    }

    /// Merge `other` into `self` when both are valid and share identical bucket boundaries.
    /// Returns `false` (leaving `self` untouched) on boundary mismatch or overflow.
    pub fn merge(&mut self, other: &Self) -> bool {
        if !self.is_valid() || !other.is_valid() {
            return false;
        }
        if self.bounds.len() != other.bounds.len()
            || self.bucket_counts.len() != other.bucket_counts.len()
            || !self.bounds.iter().zip(&other.bounds).all(|(a, b)| {
                let ab = if *a == 0.0 {
                    0.0_f64.to_bits()
                } else {
                    a.to_bits()
                };
                let bb = if *b == 0.0 {
                    0.0_f64.to_bits()
                } else {
                    b.to_bits()
                };
                ab == bb
            })
        {
            return false;
        }
        let Some(new_count) = self.count.checked_add(other.count) else {
            return false;
        };
        let mut merged_counts = Vec::with_capacity(self.bucket_counts.len());
        for (&a, &b) in self.bucket_counts.iter().zip(&other.bucket_counts) {
            let Some(c) = a.checked_add(b) else {
                return false;
            };
            merged_counts.push(c);
        }
        let merged_sum = match (self.sum, other.sum) {
            (Some(a), Some(b)) => {
                let s = a + b;
                if !s.is_finite() {
                    return false;
                }
                Some(s)
            }
            (Some(a), None) if other.count == 0 => Some(a),
            (None, Some(b)) if self.count == 0 => Some(b),
            _ => None,
        };
        let merged_min = match (self.min, other.min) {
            (Some(a), Some(b)) => Some(a.min(b)),
            (Some(a), None) if other.count == 0 => Some(a),
            (None, Some(b)) if self.count == 0 => Some(b),
            _ => None,
        };
        let merged_max = match (self.max, other.max) {
            (Some(a), Some(b)) => Some(a.max(b)),
            (Some(a), None) if other.count == 0 => Some(a),
            (None, Some(b)) if self.count == 0 => Some(b),
            _ => None,
        };
        self.count = new_count;
        self.bucket_counts = merged_counts;
        self.sum = merged_sum;
        self.min = merged_min;
        self.max = merged_max;
        true
    }

    /// Estimate quantile `q` in `[0.0, 1.0]` via linear interpolation across explicit buckets.
    #[must_use]
    /// Estimate quantile `q` in `[0.0, 1.0]` constrained to known `[min, max]` extrema;
    /// returns `None` when bucket distribution is absent unless `min == max` (R16#40).
    pub fn quantile(&self, q: f64) -> Option<f64> {
        if !self.is_valid() || self.count == 0 || !q.is_finite() {
            return None;
        }
        if let (Some(lo), Some(hi)) = (self.min, self.max)
            && lo <= hi
            && hi <= lo
        {
            return Some(lo);
        }
        if self.bucket_counts.is_empty() {
            return None;
        }
        let q = q.clamp(0.0, 1.0);
        let rank = q * (self.count as f64);
        let mut cum = 0_u64;
        for (i, &c) in self.bucket_counts.iter().enumerate() {
            if c == 0 {
                continue;
            }
            let prev_cum = cum;
            cum = cum.saturating_add(c);
            if (cum as f64) >= rank {
                let frac = ((rank - prev_cum as f64) / (c as f64)).clamp(0.0, 1.0);
                let (mut lower, mut upper) = if self.bounds.is_empty() {
                    match (self.min, self.max) {
                        (Some(lo), Some(hi)) => (lo, hi),
                        _ => return None,
                    }
                } else if i == 0 {
                    let u = self.bounds[0];
                    let l = self.min.map_or_else(|| u.min(0.0), |lo| lo.min(u));
                    (l, u)
                } else if i == self.bounds.len() {
                    let l = self.bounds[i - 1];
                    let u = self.max.map_or(l, |hi| hi.max(l));
                    (l, u)
                } else {
                    (self.bounds[i - 1], self.bounds[i])
                };
                if let Some(lo) = self.min {
                    lower = lower.max(lo);
                    upper = upper.max(lo);
                }
                if let Some(hi) = self.max {
                    upper = upper.min(hi);
                    lower = lower.min(hi);
                }
                let est = if frac <= 0.0 {
                    lower
                } else if frac >= 1.0 {
                    upper
                } else {
                    let diff = upper - lower;
                    if diff.is_finite() {
                        lower + frac * diff
                    } else {
                        // Opposite-sign large finite endpoints (e.g. -1e308..1e308): avoid
                        // `(upper - lower)` overflow with convex combination (R17#32).
                        lower * (1.0 - frac) + upper * frac
                    }
                };
                return est.is_finite().then_some(est);
            }
        }
        self.max.or_else(|| self.bounds.last().copied())
    }
}

/// Strict total order over finite `Number` values so equal-timestamp gauge merges and offline
/// cross-emitter aggregations are deterministic, commutative, and idempotent (R16#6, R17#34).
#[must_use]
pub fn compare_numbers_total(a: Number, b: Number) -> std::cmp::Ordering {
    use std::cmp::Ordering;
    match ((a.as_int, a.as_double), (b.as_int, b.as_double)) {
        ((Some(ia), None), (Some(ib), None)) => ia.cmp(&ib),
        ((None, Some(da)), (None, Some(db))) => da.total_cmp(&db),
        ((Some(ia), None), (None, Some(db))) => compare_i64_f64(ia, db).then(Ordering::Less),
        ((None, Some(da)), (Some(ib), None)) => {
            compare_i64_f64(ib, da).reverse().then(Ordering::Greater)
        }
        _ => (a.as_int, a.as_double.map(f64::to_bits))
            .cmp(&(b.as_int, b.as_double.map(f64::to_bits))),
    }
}

fn compare_i64_f64(i: i64, f: f64) -> std::cmp::Ordering {
    use std::cmp::Ordering;
    if !f.is_finite() {
        return if f.is_sign_negative() {
            Ordering::Greater
        } else {
            Ordering::Less
        };
    }
    if f < (i64::MIN as f64) {
        return Ordering::Greater;
    }
    if f >= 9_223_372_036_854_775_808.0 {
        return Ordering::Less;
    }
    let trunc = f.trunc();
    match i.cmp(&(trunc as i64)) {
        Ordering::Equal => {
            let frac = f - trunc;
            if frac > 0.0 {
                Ordering::Less
            } else if frac < 0.0 {
                Ordering::Greater
            } else {
                Ordering::Equal
            }
        }
        other => other,
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum PointValue {
    /// Delta sum over the interval.
    Sum(Number),
    Gauge(Number),
    ExpHistogram(ExpHistogram),
    Histogram(ExplicitHistogram),
}

/// One data point of one series in one interval.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct DataPoint {
    pub name: String,
    #[serde(default, skip_serializing_if = "Map::is_empty")]
    pub attributes: Map<String, Value>,
    /// Reserved stream identity metadata (e.g., service, OTLP stream fingerprint, unit, monotonic)
    /// stored separately from user point attributes so user attributes are never overwritten.
    #[serde(default, skip_serializing_if = "Map::is_empty")]
    pub stream_meta: Map<String, Value>,
    pub start_time_unix_nano: u64,
    pub time_unix_nano: u64,
    #[serde(flatten)]
    pub value: PointValue,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn indexes_match_bucket_boundaries() {
        // Scale 0: bucket i is (2^i, 2^(i+1)].
        assert_eq!(index_of(1.0, 0), -1);
        assert_eq!(index_of(2.0, 0), 0);
        assert_eq!(index_of(3.0, 0), 1);
        assert_eq!(index_of(4.0, 0), 1);
        assert_eq!(index_of(4.0, -1), 0);
        assert_eq!(index_of(1.5, 1), 1);
        assert_eq!(index_of(1.0, 3), -1);
        assert_eq!(index_of(f64::MIN_POSITIVE / 4.0, 0), -1025);
    }

    #[test]
    fn quantiles_stay_within_the_stated_relative_error() {
        let mut h = ExpHistogram::default();
        for i in 1..=10_000 {
            h.record(f64::from(i) * 0.1);
        }
        assert!(h.positive.bucket_counts.len() <= MAX_BUCKETS);
        let err = h.relative_error();
        for (q, want) in [(0.5, 500.0), (0.95, 950.0), (0.99, 990.0)] {
            let got = h.quantile(q).unwrap();
            assert!(
                (got - want).abs() / want <= err + 1e-3,
                "q={q} got={got} err={err}"
            );
        }
        assert_eq!(h.count, 10_000);
        assert!((h.min - 0.1).abs() < 1e-9 && (h.max - 1000.0).abs() < 1e-9);
    }

    #[test]
    fn handles_zero_negative_and_wide_ranges() {
        let mut h = ExpHistogram::default();
        for v in [-8.0, -1.0, 0.0, 1e-300, 1e300] {
            h.record(v);
        }
        h.record(f64::NAN);
        assert_eq!(h.count, 5);
        assert_eq!(h.zero_count, 1);
        // The wide positive range forces a coarse scale shared by both signs.
        assert!(h.scale < 0);
        let low = h.quantile(0.0).unwrap();
        assert!((-8.0..0.0).contains(&low), "{low}");
        assert_eq!(h.quantile(0.5), Some(0.0));
        assert!(h.quantile(1.0).unwrap() > 1e200);
    }

    #[test]
    fn merging_equals_recording_everything_in_one() {
        let mut a = ExpHistogram::default();
        let mut b = ExpHistogram::default();
        let mut all = ExpHistogram::default();
        for i in 0..1000 {
            let v = 1.0 + f64::from(i);
            all.record(v);
            if i % 2 == 0 {
                a.record(v);
            } else {
                b.record(v);
            }
        }
        let mut wide = ExpHistogram::default();
        wide.record(1e-6);
        assert!(a.merge(&b));
        assert_eq!(a.count, all.count);
        assert_eq!(a.scale, all.scale);
        assert_eq!(a.positive, all.positive);
        assert!(a.merge(&wide));
        assert_eq!(a.count, 1001);
        let mut other_zero = ExpHistogram {
            zero_threshold: 0.5,
            ..ExpHistogram::default()
        };
        other_zero.record(1.0);
        assert!(!a.merge(&other_zero));
        let json = serde_json::to_string(&DataPoint {
            name: "x".into(),
            attributes: Map::new(),
            stream_meta: Map::new(),
            start_time_unix_nano: 0,
            time_unix_nano: 1,
            value: PointValue::ExpHistogram(a.clone()),
        })
        .unwrap();
        assert!(json.contains(r#""kind":"exp_histogram""#), "{json}");
        let back: DataPoint = serde_json::from_str(&json).unwrap();
        assert_eq!(back.value, PointValue::ExpHistogram(a));
    }
}

#[cfg(test)]
mod robustness_tests {
    use super::*;

    #[test]
    fn overflowed_sums_round_trip_and_invalid_histograms_are_detected() {
        let mut h = ExpHistogram::default();
        h.record(1e308);
        h.record(1e308);
        let back: ExpHistogram = serde_json::from_str(&serde_json::to_string(&h).unwrap()).unwrap();
        assert!(back.sum.is_nan());
        assert!(back.is_valid());
        let mut bad = back.clone();
        bad.min = 10.0;
        bad.max = 1.0;
        assert!(!bad.is_valid());
        let mut big = ExpHistogram::default();
        big.record(1e200);
        big.record(2e200);
        let p50 = big.quantile(0.5).unwrap();
        assert!((p50 - 1e200).abs() / 1e200 < 0.01, "{p50}");
    }
}

#[test]
fn reject_invalid_scales_before_merge() {
    let mut good = ExpHistogram::default();
    good.record(1.);
    let original = good.clone();
    for scale in [i32::MIN, i32::MAX] {
        let mut bad = ExpHistogram {
            scale,
            ..good.clone()
        };
        assert!(!bad.merge(&good));
        assert!(!good.merge(&bad));
        assert_eq!(good, original);
    }
}
