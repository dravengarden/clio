//! Compare adjacent five-minute service windows using the same admitted
//! snapshots, reset handling and histogram evaluation as clio metrics.
use super::{Scan, Summary};
use clio_compute::{
    Limits, Pacer,
    metric::{Grid, Step},
};
use clio_core::Coverage;
use clio_fs::raw::{ROOT, metric_snapshot};
use serde_json::{Value, json};
use std::path::Path;

pub(super) fn baseline(root: &Path, group: &Summary, result: &mut Scan) -> Option<Value> {
    let root = root
        .parent()
        .filter(|_| root.file_name().is_some_and(|n| n == ROOT))
        .unwrap_or(root);
    if !root.join(ROOT).exists() {
        return None;
    }
    result.sources.push(root.join(ROOT).display().to_string());
    match evaluate(root, group) {
        Ok(value) => value,
        Err(reason) => {
            result.coverage = Coverage::Partial;
            result.reasons.push(reason);
            None
        }
    }
}

fn evaluate(root: &Path, g: &Summary) -> Result<Option<Value>, String> {
    const WINDOW: u64 = 300_000;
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
    let query = |expr: &str| -> Result<Vec<Step>, String> {
        let plan = clio_promql::compile(expr).map_err(|e| e.code.to_owned())?;
        let (snap, _) =
            metric_snapshot(root, &plan, grid, &pace, false).map_err(|e| e.code.to_owned())?;
        let matches_service = |s: &clio_core::raw::Sample| {
            s.series.scope == "clio.span_red"
                && s.series.scope_version == "1"
                && s.series.service.as_ref() == g.service
        };
        // A store containing only other signals is a normal deployment.
        if snap.coverage != Coverage::Unavailable
            && !snap.records.iter().any(|r| matches_service(&r.sample))
        {
            return Ok(vec![]);
        }
        if snap.coverage != Coverage::Complete {
            return Err(format!("RED snapshot: {}", snap.reasons.join(", ")));
        }
        let mut data = snap.evidence();
        let samples = snap
            .records
            .into_iter()
            .map(|r| r.sample)
            .filter(matches_service);
        data.load(&plan, samples, &pace)
            .map_err(|e| e.code.to_owned())?;
        let out = plan
            .run(grid, &data, &pace)
            .map_err(|e| e.code.to_owned())?;
        if out.truncated || out.coverage != Coverage::Complete {
            return Err(format!("RED evaluation: {:?}", out.reasons));
        }
        Ok(out.steps)
    };
    let service = json!(g.service);
    let calls = query(&format!(
        "sum by(status)(rate(clio_span_calls_total{{__service__={service}}}[5m]))"
    ))?;
    if calls.len() != 2 || calls.iter().any(|s| s.rows.is_empty()) {
        return Ok(None);
    }
    let latency = query(&format!(
        "histogram_quantile(0.95,sum(rate(clio_span_duration_seconds{{__service__={service}}}[5m])))"
    ))?;
    let window = |i: usize| {
        let mut rate = 0.;
        let mut errors = 0.;
        for row in &calls[i].rows {
            let value = row.samples.first()?.value;
            rate += value;
            if row.labels.get("status").is_some_and(|s| s == "error") {
                errors += value;
            }
        }
        let p95 = latency.get(i)?.rows.first()?.samples.first()?.value;
        (rate > 0. && rate.is_finite() && p95.is_finite()).then_some((rate, errors / rate, p95))
    };
    let (Some(a), Some(b)) = (window(0), window(1)) else {
        return Ok(None);
    };
    let values = |(rate, ratio, latency): (f64, f64, f64)| json!({"rate_per_second":rate,"error_ratio":ratio,"p95_seconds":latency});
    Ok(Some(
        json!({"window_ms":WINDOW,"before":values(a),"after":values(b),"delta":values((b.0-a.0,b.1-a.1,b.2-a.2))}),
    ))
}
