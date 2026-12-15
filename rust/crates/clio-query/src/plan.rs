use super::{
    Coverage, LocalExecTuple, QueryContext, QueryV1, Result, Value, json, resolve_log_dirs,
};
use anyhow::ensure;
pub(super) fn run(ctx: &QueryContext, q: &QueryV1, v: &Value) -> Result<LocalExecTuple> {
    let invalid = || anyhow::anyhow!("invalid_argument");
    let mut p: clio_compute::PlanV1 = serde_json::from_value(v.clone()).map_err(|_| invalid())?;
    p.max_groups = p.max_groups.min(q.budget.max_groups as usize);
    let checked = clio_cel::check(p).map_err(|_| invalid())?;
    let limits = clio_compute::Limits {
        max_wall_ms: Some(q.budget.deadline_ms.into()),
        ..Default::default()
    }
    .resolve()
    .map_err(|_| invalid())?;
    ensure!(
        checked.logical.state_bytes <= limits.max_memory_bytes,
        "invalid_argument"
    );
    let pace = clio_compute::Pacer::new(limits, false);
    let (dirs, mut issues) = resolve_log_dirs(ctx);
    let mut engine = clio_compute::Engine::new(&checked);
    let mut slots = checked.row();
    let mut count = 0;
    let mut truncated = false;
    for dir in dirs {
        if truncated {
            break;
        }
        let result =
            clio_fs::compute::visit_committed(&dir, q.range.from_ms, false, |_, rec, def| {
                let t = rec.effective_unix_nano() / 1_000_000;
                if truncated || !(q.range.from_ms..q.range.to_ms).contains(&t) {
                    return;
                }
                if count >= q.budget.max_rows
                    || pace.expired()
                    || count % 256 == 0 && !pace.batch(0)
                {
                    truncated = true;
                    return;
                }
                count += 1;
                slots.project(&checked, &rec.to_row(def), rec.event_name.as_deref());
                engine.push(t, &mut slots);
            });
        match result {
            Ok(v) => issues.extend(v),
            Err(_) => issues.push("scan_error".into()),
        }
    }
    if truncated {
        issues.push("compute_budget_exceeded".into());
    }
    pace.report(&mut issues);
    let mut out = engine.finish(issues);
    if !checked.logical.plan.windows.is_empty() {
        let reason = "window_exceeds_query_range";
        for w in &mut out.results {
            if w.range_ms.0 < q.range.from_ms || w.range_ms.1 >= q.range.to_ms {
                for e in w.values.values_mut() {
                    e.coverage = Coverage::Partial;
                    e.reasons.push(reason.into());
                }
            }
        }
        if checked
            .logical
            .ranges
            .values()
            .any(|&(lo, hi)| lo < q.range.from_ms || hi >= q.range.to_ms)
        {
            out.reasons.push(reason.into());
            out.coverage = Coverage::Partial;
        }
    }
    let mut data = json!(out);
    clio_core::assertion::tag_integers(&mut data);
    Ok((data, out.coverage, out.reasons, truncated, None))
}
