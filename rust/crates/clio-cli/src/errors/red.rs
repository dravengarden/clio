//! Compare adjacent five-minute service windows using the same admitted
//! snapshots, reset handling and histogram evaluation as clio metrics.
use super::Summary;
use clio_compute::{
    Limits, Pacer,
    metric::{Grid, Step},
};
use clio_core::{
    Coverage,
    raw::{Sample, SampleValue},
};
use clio_fs::raw::{ROOT, metric_snapshot};
use serde_json::{Value, json};
use std::{collections::BTreeSet, path::Path};

const WINDOW: u64 = 300_000;

struct Quality {
    coverage: Coverage,
    reasons: BTreeSet<String>,
}

impl Quality {
    fn note(&mut self, coverage: Coverage, reasons: impl IntoIterator<Item = String>) {
        self.coverage = self.coverage.max(coverage);
        self.reasons.extend(reasons);
    }
}

// Metric availability never changes the source scan or its exit code.
pub(super) fn baseline(root: &Path, group: &Summary) -> Option<Value> {
    let root = root
        .parent()
        .filter(|_| root.file_name().is_some_and(|n| n == ROOT))
        .unwrap_or(root);
    if !root.join(ROOT).exists() {
        return None;
    }
    let mut quality = Quality {
        coverage: Coverage::Complete,
        reasons: BTreeSet::new(),
    };
    let empty = || json!({"before":null,"after":null,"delta":null});
    let mut packet = match evaluate(root, group, &mut quality) {
        Ok(Some(value)) => value,
        Ok(None) if quality.coverage == Coverage::Complete => return None,
        Ok(None) => empty(),
        Err(reason) => {
            quality.note(Coverage::Unavailable, [reason]);
            empty()
        }
    };
    packet["window_ms"] = WINDOW.into();
    packet["coverage"] = json!(quality.coverage);
    packet["reasons"] = super::strings(&quality.reasons.into_iter().collect::<Vec<_>>());
    Some(packet)
}

// The collector creates an error tuple lazily. Include its first cumulative
// value in the after-window even if only one flush is available. A collector
// start before the boundary means zero is inferred, not independently proven.
fn error_origin(first: &Sample, boundary: u64, quality: &mut Quality) -> Option<Sample> {
    if first.event_ns <= boundary || first.series.labels.get("status")?.as_str()? != "error" {
        return None;
    }
    let mut zero = first.clone();
    match &mut zero.value {
        SampleValue::Int(n) => *n = 0,
        SampleValue::Explicit(h) => {
            h.count = 0;
            h.bucket_counts.fill(0);
            h.sum = h.sum.map(|_| 0.);
            h.min = None;
            h.max = None;
        }
        _ => return None,
    }
    if first.start_ns < boundary {
        quality.note(Coverage::Partial, ["lost_predecessor".into()]);
    }
    zero.event_ns = boundary;
    zero.start_ns = boundary;
    Some(zero)
}

fn evaluate(root: &Path, g: &Summary, quality: &mut Quality) -> Result<Option<Value>, String> {
    let Some(end) = g
        .first_observed
        .checked_add(WINDOW)
        .filter(|v| *v <= u64::MAX / 1_000_000)
    else {
        return Ok(None);
    };
    let grid = Grid {
        from_ms: g.first_observed,
        to_ms: end,
        step_ms: WINDOW,
    };
    let pace = Pacer::new(Limits::default().resolve()?, false);
    let mut query = |expr: &str| -> Result<Vec<Step>, String> {
        let plan = clio_promql::compile(expr).map_err(|e| e.code.to_owned())?;
        let (snap, _) =
            metric_snapshot(root, &plan, grid, &pace, false).map_err(|e| e.code.to_owned())?;
        let matches_service = |s: &Sample| {
            s.series.scope == "clio.span_red"
                && s.series.scope_version == "1"
                && s.series.service.as_ref() == g.service
        };
        quality.note(snap.coverage, snap.reasons.iter().cloned());
        if !snap.records.iter().any(|r| matches_service(&r.sample)) {
            return Ok(vec![]);
        }
        let mut data = snap.evidence();
        let samples = snap
            .records
            .into_iter()
            .map(|r| r.sample)
            .filter(matches_service);
        data.load(&plan, samples, &pace)
            .map_err(|e| e.code.to_owned())?;
        let mut steps = Vec::new();
        for at in [grid.from_ms, grid.to_ms] {
            if at == grid.to_ms {
                // Keep the inferred origin out of the before-window. Never
                // overwrite an actual predecessor, stale marker or reset.
                for points in data.series.values_mut() {
                    if let Some(first) = points.first()
                        && let Some(zero) = error_origin(first, grid.from_ms * 1_000_000, quality)
                    {
                        points.insert(0, zero);
                    }
                }
            }
            let out = plan
                .run(
                    Grid {
                        from_ms: at,
                        to_ms: at,
                        ..grid
                    },
                    &data,
                    &pace,
                )
                .map_err(|e| e.code.to_owned())?;
            quality.note(out.coverage, out.reasons);
            if out.truncated {
                break;
            }
            steps.extend(out.steps);
        }
        Ok(steps)
    };
    let service = json!(g.service);
    let calls = query(&format!(
        "sum by(status)(rate(clio_span_calls_total{{__service__={service}}}[5m]))"
    ))?;
    if calls.is_empty() {
        return Ok(None);
    }
    let latency = query(&format!(
        "histogram_quantile(0.95,sum(rate(clio_span_duration_seconds{{__service__={service}}}[5m])))"
    )).unwrap_or_else(|reason|{
        quality.note(Coverage::Partial,[reason]);
        vec![]
    });
    if latency.is_empty() {
        quality.note(Coverage::Unverified, ["missing_duration".into()]);
    }
    let window = |i: usize| {
        let mut rate = 0.;
        let mut errors = 0.;
        for row in &calls.get(i)?.rows {
            let value = row.samples.first()?.value;
            rate += value;
            if row.labels.get("status").is_some_and(|s| s == "error") {
                errors += value;
            }
        }
        let p95 = latency
            .get(i)
            .and_then(|s| s.rows.first())
            .and_then(|r| r.samples.first())
            .map(|point| point.value)
            .filter(|v| v.is_finite());
        (rate > 0. && rate.is_finite()).then_some((rate, errors / rate, p95))
    };
    let before = window(0);
    let after = window(1);
    let delta = before.zip(after).map(|(a, b)| {
        (
            b.0 - a.0,
            b.1 - a.1,
            a.2.zip(b.2).map(|(old, new)| new - old),
        )
    });
    let values = |(rate, ratio, latency): (f64, f64, Option<f64>)| json!({"rate_per_second":rate,"error_ratio":ratio,"p95_seconds":latency});
    Ok(Some(
        json!({"before":before.map(values),"after":after.map(values),"delta":delta.map(values)}),
    ))
}
