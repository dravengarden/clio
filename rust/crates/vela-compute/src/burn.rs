//! Count bad events and all events on the same selected rows. The target
//! is parts per billion, and thresholds are thousandths of budget per unit time.
use crate::{Op, Reducer, Scalar, Window};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use vela_core::Coverage;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BurnRateSpec {
    pub slo_target: u64,
    pub min_events: u64,
    pub pairs: Vec<BurnPair>,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BurnPair {
    pub short_window: String,
    pub long_window: String,
    pub threshold_milli: u64,
    pub priority: u8,
}
#[derive(Debug, Clone, Copy)]
pub struct Counts {
    pub bad: u64,
    pub total: u64,
    pub matched_bad: u64,
    pub matched_total: u64,
    pub coverage: Coverage,
}
const SCALE: u64 = 1_000_000_000;
impl BurnRateSpec {
    pub fn validate(
        &self,
        windows: &BTreeMap<String, Window>,
        reduce: &BTreeMap<String, Reducer>,
    ) -> Result<(), &'static str> {
        if !(1..SCALE).contains(&self.slo_target)
            || self.min_events == 0
            || !(1..=8).contains(&self.pairs.len())
        {
            return Err("expected target in 1..1000000000 ppb, positive min_events and 1-8 pairs");
        }
        if reduce.len() != 2
            || reduce.get("bad").is_none_or(|v| v.op != Op::CountIf)
            || reduce.get("total").is_none_or(|v| v.op != Op::Count)
        {
            return Err("use bad=count_if and total=count over one population");
        }
        for p in &self.pairs {
            let (Some(short), Some(long)) =
                (windows.get(&p.short_window), windows.get(&p.long_window))
            else {
                return Err("unknown burn window");
            };
            if short.width_ms == 0
                || short.width_ms >= long.width_ms
                || short.offset_ms != long.offset_ms
                || p.threshold_milli == 0
                || p.priority == 0
            {
                return Err("expected aligned short < long, positive threshold and priority");
            }
        }
        Ok(())
    }
    pub fn evaluate(
        &self,
        mut get: impl FnMut(&str) -> Option<Counts>,
    ) -> Result<Option<u8>, &'static str> {
        let budget = SCALE
            .checked_sub(self.slo_target)
            .filter(|v| *v > 0 && *v < SCALE)
            .ok_or("invalid target")?;
        let mut highest = None;
        for pair in &self.pairs {
            let mut firing = true;
            for window in [&pair.short_window, &pair.long_window] {
                let c = get(window).ok_or("missing window")?;
                if c.coverage != Coverage::Complete {
                    return Err("unverified coverage");
                }
                if c.matched_bad != c.matched_total || c.matched_total != c.total || c.bad > c.total
                {
                    return Err("population mismatch");
                }
                if c.total < self.min_events {
                    return Err("insufficient events");
                }
                let left = u128::from(c.bad) * u128::from(SCALE) * 1000;
                let right = (u128::from(c.total) * u128::from(budget))
                    .checked_mul(u128::from(pair.threshold_milli))
                    .ok_or("burn arithmetic overflow")?;
                firing &= left > right;
            }
            if firing {
                highest = highest.max(Some(pair.priority));
            }
        }
        Ok(highest)
    }
    pub(crate) fn slots(
        &self,
        windows: &BTreeMap<String, Window>,
        values: &[Scalar],
        matched: &[u64],
    ) -> Result<Option<u8>, &'static str> {
        self.evaluate(|name| {
            let i = windows.keys().position(|v| v == name)? * 2;
            let [Scalar::Int(bad), Scalar::Int(total)] = values.get(i..i + 2)? else {
                return None;
            };
            let total = u64::try_from(*total).ok()?;
            Some(Counts {
                bad: u64::try_from(*bad).ok()?,
                total,
                matched_bad: matched[i],
                matched_total: matched[i + 1],
                coverage: Coverage::Complete,
            })
        })
    }
}
#[test]
fn burn_pairs_require_verified_matching_populations() {
    let pair = |short: &str, priority| BurnPair {
        short_window: short.into(),
        long_window: "long".into(),
        threshold_milli: 2000,
        priority,
    };
    let mut spec = BurnRateSpec {
        slo_target: 990_000_000,
        min_events: 100,
        pairs: vec![pair("fast", 3), pair("slow", 1)],
    };
    let c = Counts {
        bad: 3,
        total: 100,
        matched_bad: 100,
        matched_total: 100,
        coverage: Coverage::Complete,
    };
    assert_eq!(spec.evaluate(|_| Some(c)), Ok(Some(3)));
    assert_eq!(
        spec.evaluate(|w| Some(Counts {
            bad: if w == "fast" { 2 } else { 3 },
            ..c
        })),
        Ok(Some(1))
    );
    assert_eq!(
        spec.evaluate(|w| Some(Counts {
            bad: if w == "long" { 2 } else { 3 },
            ..c
        })),
        Ok(None)
    );
    assert_eq!(
        spec.evaluate(|_| Some(Counts {
            matched_bad: 99,
            ..c
        })),
        Err("population mismatch")
    );
    assert_eq!(
        spec.evaluate(|_| Some(Counts {
            coverage: Coverage::Partial,
            ..c
        })),
        Err("unverified coverage")
    );
    spec.min_events = 101;
    assert_eq!(spec.evaluate(|_| Some(c)), Err("insufficient events"));
    spec.pairs[0].threshold_milli = u64::MAX;
    assert_eq!(
        spec.evaluate(|_| Some(Counts {
            total: u64::MAX,
            matched_bad: u64::MAX,
            matched_total: u64::MAX,
            ..c
        })),
        Err("burn arithmetic overflow")
    );
}
