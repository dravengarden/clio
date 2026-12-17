//! Pre-drop RED histograms are cumulative. Subtract only matching series
//! within one collector generation, then combine buckets before quantiles.
use crate::{QueryContext, jobs};
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet};
use vela_core::{
    Coverage, ExplicitHistogram,
    raw::{Kind, SampleValue, Temporality},
};

#[derive(Default)]
pub(super) struct Population {
    pub hist: Option<ExplicitHistogram>,
    pub errors: u64,
    pub operations: BTreeSet<(String, String)>,
}

pub(super) struct Releases {
    pub sides: [Population; 2],
    pub coverage: Coverage,
    pub reasons: BTreeSet<String>,
}

pub(super) fn read(
    ctx: &QueryContext,
    service: &str,
    versions: [&str; 2],
    from: u64,
    to: u64,
) -> Option<Releases> {
    let snap = jobs::scan(ctx, from, to, "vela_span_duration_seconds")?;
    let mut previous = BTreeMap::new();
    let mut sides = [Population::default(), Population::default()];
    let mut reasons = BTreeSet::new();
    for r in snap.records {
        let s = r.sample;
        let labels = &s.series.labels;
        if s.series.scope != "vela.span_red"
            || s.series.service.as_ref() != service
            || s.series.kind != Kind::Explicit(Temporality::Cumulative)
        {
            continue;
        }
        let label = |k: &str| labels.get(k).and_then(Value::as_str).unwrap_or_default();
        let version = label("service.version");
        let Some(index) = versions.iter().position(|v| *v == version) else {
            continue;
        };
        let SampleValue::Explicit(mut h) = s.value else {
            continue;
        };
        let op = (label("span_name").to_owned(), label("kind").to_owned());
        let status = label("status");
        let key = (index, op.clone(), status.to_owned());
        if let Some((start, old)) = previous.insert(key, (s.start_ns, h.clone()))
            && start == s.start_ns
        {
            if old.bounds != h.bounds || old.bucket_counts.len() != h.bucket_counts.len() {
                reasons.insert("histogram_schema_mismatch".into());
                continue;
            }
            if h.bucket_counts
                .iter()
                .zip(&old.bucket_counts)
                .any(|(end, begin)| end < begin)
            {
                reasons.insert("invalid_cumulative_delta".into());
                continue;
            }
            for (count, base) in h.bucket_counts.iter_mut().zip(old.bucket_counts) {
                *count -= base;
            }
            h.count -= old.count;
            h.sum = None;
            h.min = None;
            h.max = None;
        } else if s.start_ns < from.saturating_mul(1_000_000) {
            // A first observation from before the window is a baseline only.
            continue;
        }
        if h.count == 0 {
            continue;
        }
        let pop = &mut sides[index];
        pop.operations.insert(op);
        if status == "error" {
            pop.errors = pop.errors.saturating_add(h.count);
        }
        if let Some(total) = &mut pop.hist {
            if !total.merge(&h) {
                reasons.insert("histogram_schema_mismatch".into());
            }
        } else {
            pop.hist = Some(*h);
        }
    }
    if previous.is_empty() {
        return None;
    }
    if sides[0]
        .hist
        .as_ref()
        .zip(sides[1].hist.as_ref())
        .is_some_and(|(a, b)| a.bounds != b.bounds)
    {
        reasons.insert("histogram_schema_mismatch".into());
    }
    if sides[0].operations != sides[1].operations {
        reasons.insert("traffic_population_mismatch".into());
    }
    Some(Releases {
        sides,
        coverage: snap.coverage,
        reasons,
    })
}
