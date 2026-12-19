//! Bounded read-only `OperationV1::Plan` over local log streams and
//! full-mode trace streams.
use super::{
    Coverage, LocalExecTuple, QueryContext, QueryV1, Result, Value, json, resolve_log_dirs,
    resolve_trace_dirs,
};
use anyhow::ensure;
pub(super) fn run(ctx: &QueryContext, q: &QueryV1, v: &Value) -> Result<LocalExecTuple> {
    let invalid = || anyhow::anyhow!("invalid_argument");
    let mut p: vela_compute::PlanV1 = serde_json::from_value(v.clone()).map_err(|_| invalid())?;
    p.max_groups = p.max_groups.min(q.budget.max_groups as usize);
    let checked = vela_cel::check(p).map_err(|_| invalid())?;
    let limits = vela_compute::Limits {
        max_wall_ms: Some(q.budget.deadline_ms.into()),
        ..ctx.limits.clone().unwrap_or_default()
    }
    .resolve()
    .map_err(|_| invalid())?;
    ensure!(
        checked.logical.state_bytes <= limits.max_memory_bytes,
        "invalid_argument"
    );
    let pace = vela_compute::Pacer::new(limits, false);
    let (mut dirs, mut issues) = resolve_log_dirs(ctx);
    let (traces, trace_issues) = resolve_trace_dirs(ctx);
    dirs.extend(traces);
    dirs.sort();
    dirs.dedup();
    issues.extend(trace_issues);
    let mut engine = vela_compute::Engine::new(&checked);
    let mut slots = checked.row();
    let mut count = 0;
    let mut truncated = false;
    for dir in dirs {
        if truncated {
            break;
        }
        let pacer = ctx.pacer();
        let result = vela_fs::compute::visit_committed(
            &dir,
            q.range.from_ms,
            false,
            &pacer,
            |_, rec, def| {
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
            },
        );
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
    vela_core::protocol::tag_integers(&mut data);
    Ok((data, out.coverage, out.reasons, truncated, None))
}

#[cfg(test)]
mod tests {
    use crate::{QueryContext, execute, targets::TargetsConfig};
    use serde_json::{Value, json};
    use std::{fs, path::PathBuf, sync::Arc};
    use vela_core::{
        Definition, LocalSink, LogRecord,
        protocol::{OperationV1, QueryV1, TargetSelector},
    };
    use vela_fs::LogFsStore;

    struct Fixture(PathBuf);
    impl Drop for Fixture {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }
    /// One log stream and one full-mode trace stream, both carrying values
    /// beyond 2^53.
    fn fixture(label: &str) -> Fixture {
        let root = std::env::temp_dir().join(format!("vela-plan-{label}-{}", std::process::id()));
        let _ = fs::remove_dir_all(&root);
        for (kind, base) in [("logs", 0_u64), ("traces", 2)] {
            let mut store = LogFsStore::open(root.join(kind).join("api"), None).unwrap();
            for i in 0..2_u64 {
                let mut rec = LogRecord {
                    time_unix_nano: Some(9_007_199_254_740_993 + base + i),
                    received_unix_nano: 9_007_199_254_740_993 + base + i,
                    ..Default::default()
                };
                if kind == "traces" {
                    rec.trace_id = Some("123456789abcdef0123456789abcdef0".into());
                    rec.span_id = Some(format!("{:016x}", i + 1));
                    rec.event_name = Some("otel.span".into());
                    rec.attributes
                        .insert("otel.span".into(), json!({"projection":"full"}));
                }
                rec.attributes
                    .insert("a.b".into(), json!(9_007_199_254_740_993_u64 + base + i));
                store
                    .write(&rec, Some(&Arc::new(Definition::service("api"))))
                    .unwrap();
            }
            store.flush().unwrap();
        }
        Fixture(root)
    }
    fn plan(plan: &Value) -> QueryV1 {
        serde_json::from_value(json!({"v":1,"operation":{"op":"plan","plan":plan},"budget":{"max_rows":10},"range":{"from_ms":9_007_199_254_u64,"to_ms":9_007_199_256_u64}})).unwrap()
    }
    fn sum() -> Value {
        json!({"version":1,"fields":{"n":{"attr":"attributes.a.b","type":"int"}},"reduce":{"total":{"op":"sum","expr":"n"},"rows":{"op":"count"},"last":{"op":"max","expr":"n"}}})
    }

    #[test]
    fn plan_scans_logs_and_full_traces_with_exact_wide_sums() {
        let f = fixture("scan");
        let ctx = QueryContext {
            data_dir: Some(f.0.clone()),
            ..QueryContext::default()
        };
        let result = execute(&plan(&sum()), &ctx).unwrap();
        let values = &result.data["results"][0]["values"];
        // 4 * (2^53 + 1) + 0 + 1 + 2 + 3: wider than i64 arithmetic in f64.
        assert_eq!(
            values["total"]["sum_exact"], "36028797018963978",
            "{result:?}"
        );
        assert_eq!(values["rows"]["value"], 4, "{result:?}");
        // Values beyond 2^53 travel as tagged integers.
        assert!(result.data.to_string().contains(r#""@t":"#), "{result:?}");
    }

    #[test]
    fn plan_is_read_only_and_degrades_windows_outside_the_range() {
        let f = fixture("window");
        let ctx = QueryContext {
            data_dir: Some(f.0.clone()),
            ..QueryContext::default()
        };
        let mut invalid = plan(&sum());
        if let OperationV1::Plan { plan } = &mut invalid.operation {
            plan["webhook"] = json!({});
        }
        assert!(execute(&invalid, &ctx).is_err());
        let mut window = plan(&sum());
        if let OperationV1::Plan { plan } = &mut window.operation {
            plan["evaluation_ms"] = json!(9_007_199_256_u64);
            plan["windows"] = json!({"wide":{"width_ms":100}});
        }
        let result = execute(&window, &ctx).unwrap();
        assert!(
            result
                .reasons
                .iter()
                .any(|r| r == "window_exceeds_query_range"),
            "{result:?}"
        );
        assert_eq!(result.coverage, vela_core::Coverage::Partial);
    }

    #[test]
    fn plan_fans_out_per_target_under_the_admission_ceiling() {
        let f = fixture("fanout");
        let mut ctx = QueryContext {
            data_dir: Some(f.0.clone()),
            ..QueryContext::default()
        };
        ctx.targets = Some(
            serde_json::from_value::<TargetsConfig>(
                json!({"targets":{"a":{"via":["local"]},"b":{"via":["local"]}}}),
            )
            .unwrap(),
        );
        let mut q = plan(&sum());
        q.targets = TargetSelector::Ids {
            ids: vec!["a".into(), "b".into()],
        };
        let result = execute(&q, &ctx).unwrap();
        assert_eq!(result.data["merge_mode"], "per_target", "{result:?}");
        assert_eq!(result.scope.answered, 2);
        // The ceiling is enforced before fan-out.
        ctx.policy.max_window_ms = Some(1);
        let err = execute(&q, &ctx).unwrap_err().to_string();
        assert!(err.contains("exceeds policy cap"), "{err}");
        ctx.policy.max_window_ms = None;
        ctx.policy.allowed_ops = Some(["records".to_owned()].into());
        assert!(
            execute(&q, &ctx)
                .unwrap_err()
                .to_string()
                .contains("denied by policy")
        );
    }
}
