//! Lossless observations, independent of the interval aggregation model.
use crate::{ExpHistogram, ExplicitHistogram};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::{collections::BTreeMap, sync::Arc};

pub const FLAG_NO_RECORDED_VALUE: u32 = 1;
pub type Labels = BTreeMap<String, Value>;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum Temporality {
    Delta,
    Cumulative,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum Kind {
    Gauge,
    Sum {
        temporality: Temporality,
        monotonic: bool,
    },
    Explicit(Temporality),
    Exponential(Temporality),
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Series {
    pub service: Arc<str>,
    pub resource: Arc<Labels>,
    pub resource_schema: Arc<str>,
    pub scope: String,
    pub scope_version: String,
    pub scope_schema: String,
    pub scope_labels: Labels,
    pub name: Arc<str>,
    pub unit: Arc<str>,
    pub labels: Labels,
    pub kind: Kind,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum SampleValue {
    Stale,
    Int(i64),
    /// IEEE 754 bits preserve signed zero and NaN payloads across JSON and binary codecs.
    Double(u64),
    /// Boxed, so that a number does not take the space of a distribution.
    Explicit(Box<ExplicitHistogram>),
    Exponential(Box<ExpHistogram>),
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Sample {
    pub series: Arc<Series>,
    pub start_ns: u64,
    pub event_ns: u64,
    pub received_ns: u64,
    pub explicit_time: bool,
    pub flags: u32,
    pub value: SampleValue,
}
impl Sample {
    #[must_use]
    pub fn valid(&self) -> bool {
        if self.flags & FLAG_NO_RECORDED_VALUE != 0 {
            return matches!(self.value, SampleValue::Stale);
        }
        match (&self.series.kind, &self.value) {
            (Kind::Gauge | Kind::Sum { .. }, SampleValue::Int(_) | SampleValue::Double(_)) => true,
            (Kind::Explicit(_), SampleValue::Explicit(h)) => h.is_valid(),
            (Kind::Exponential(_), SampleValue::Exponential(h)) => {
                h.is_valid()
                    && h.zero_threshold.is_finite()
                    && ![h.min, h.max, h.sum].iter().any(|n| n.is_infinite())
            }
            _ => false,
        }
    }
}
use crate::Number;
const MAX_F64_EXACT_INT_ABS: u64 = 1 << 53;
pub fn add_numbers_exact(a: Number, b: Number) -> Result<Number, &'static str> {
    if let (Some(ia), None, Some(ib), None) = (a.as_int, a.as_double, b.as_int, b.as_double) {
        return ia
            .checked_add(ib)
            .map(Number::int)
            .ok_or("integer sum overflow");
    }
    if let Some(i) = a.as_int
        && i.unsigned_abs() > MAX_F64_EXACT_INT_ABS
    {
        return Err("cannot mix large integer sum with double without precision loss");
    }
    if let Some(i) = b.as_int
        && i.unsigned_abs() > MAX_F64_EXACT_INT_ABS
    {
        return Err("cannot mix large integer sum with double without precision loss");
    }
    let fa = a
        .as_double
        .or_else(|| a.as_int.map(|i| i as f64))
        .unwrap_or(0.0);
    let fb = b
        .as_double
        .or_else(|| b.as_int.map(|i| i as f64))
        .unwrap_or(0.0);
    let sum = fa + fb;
    if !sum.is_finite() {
        return Err("non-finite floating sum");
    }
    Ok(Number::double(sum))
}
