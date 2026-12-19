//! Bounded read-only `OperationV1::Plan` over local log streams and
//! full-mode trace streams using parallel `vela_fs::compute::data_scan_signal`.
use super::{
    Coverage, LocalExecTuple, QueryContext, QueryV1, Result, Value, json, resolve_log_dirs,
    resolve_trace_dirs,
};
use anyhow::ensure;
use std::path::PathBuf;
use vela_core::{QuerySpec, Severity};
use vela_fs::SignalFilter;

#[allow(clippy::too_many_arguments)]
pub(super) fn run(
    ctx: &QueryContext,
    q: &QueryV1,
    v: &Value,
    signal: Option<&str>,
    service: Option<&str>,
    min_level: Option<&str>,
    contains: Option<&str>,
) -> Result<LocalExecTuple> {
    let invalid = || anyhow::anyhow!("invalid_argument");
    let mut p: vela_compute::PlanV1 = serde_json::from_value(v.clone()).map_err(|_| invalid())?;
    p.max_groups = p.max_groups.min(q.budget.max_groups as usize);
    let checked = vela_cel::check(p).map_err(|_| invalid())?;
    let deadline_ms = u64::from(q.budget.deadline_ms);
    let mut base_limits = ctx.limits.clone().unwrap_or_else(|| vela_compute::Limits {
        profile: Some("performance".into()),
        max_threads: Some(1),
        ..Default::default()
    });
    base_limits.max_wall_ms = Some(
        base_limits
            .max_wall_ms
            .map_or(deadline_ms, |m| m.min(deadline_ms)),
    );
    let limits = base_limits.resolve().map_err(|_| invalid())?;
    ensure!(
        checked.logical.state_bytes <= limits.max_memory_bytes,
        "invalid_argument"
    );
    let (inc_from, inc_to) = q.range.to_inclusive_ms().map_err(|_| invalid())?;
    let signal_filter = match signal {
        Some("logs") => SignalFilter::Logs,
        Some("traces") => SignalFilter::Traces,
        None | Some("all") => SignalFilter::All,
        Some(_) => return Err(invalid()),
    };
    let parsed_level = match min_level {
        Some(raw) => Some(Severity::parse(raw).ok_or_else(invalid)?),
        None => None,
    };
    let spec = QuerySpec {
        from_ms: Some(inc_from),
        to_ms: Some(inc_to),
        service: service.map(str::to_owned),
        min_level: parsed_level,
        contains: contains.map(str::to_owned),
        ..QuerySpec::default()
    };
    let pace = vela_compute::Pacer::new(limits, false);
    let mut out = if ctx.sources.is_none() && ctx.dirs.is_empty() {
        let root = ctx
            .data_dir
            .clone()
            .unwrap_or_else(|| PathBuf::from("/var/lib/vela"));
        if let Ok(out) =
            vela_fs::compute::data_scan_signal(&root, signal_filter, &checked, &pace, &spec)
        {
            out
        } else {
            let mut issues = vec![format!("missing_data_dir:{}", root.display())];
            pace.report(&mut issues);
            vela_compute::Engine::new(&checked).finish(issues)
        }
    } else {
        let mut dirs = Vec::new();
        let mut issues = Vec::new();
        if matches!(signal_filter, SignalFilter::All | SignalFilter::Logs) {
            let (log_dirs, log_issues) = resolve_log_dirs(ctx);
            dirs.extend(log_dirs);
            issues.extend(log_issues);
        }
        if matches!(signal_filter, SignalFilter::All | SignalFilter::Traces) {
            let (trace_dirs, trace_issues) = resolve_trace_dirs(ctx);
            dirs.extend(trace_dirs);
            issues.extend(trace_issues);
        }
        dirs.sort();
        dirs.dedup();
        let mut engine = vela_compute::Engine::new(&checked);
        let mut slots = checked.row();
        for dir in dirs {
            if pace.expired() {
                break;
            }
            match vela_fs::compute::filtered_history(&dir, inc_from, &pace, &spec, |row, ev, _| {
                if spec.matches(row) {
                    slots.project(&checked, row, ev);
                    engine.push(row.ts_ms, &mut slots);
                }
            }) {
                Ok(v) => issues.extend(v),
                Err(_) => issues.push("scan_error".into()),
            }
        }
        pace.report(&mut issues);
        engine.finish(issues)
    };
    let truncated = pace.expired() || out.reasons.iter().any(|r| r == vela_compute::EXHAUSTED);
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
        if let OperationV1::Plan { plan, .. } = &mut invalid.operation {
            plan["webhook"] = json!({});
        }
        assert!(execute(&invalid, &ctx).is_err());
        let mut window = plan(&sum());
        if let OperationV1::Plan { plan, .. } = &mut window.operation {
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

    #[test]
    fn plan_prefilters_and_scans_beyond_max_rows_via_data_scan() {
        let root = std::env::temp_dir().join(format!("vela-plan-prefilter-{}", std::process::id()));
        let _ = fs::remove_dir_all(&root);
        let base_ms = 1_700_000_000_000_u64;
        {
            let mut logs_api = LogFsStore::open(root.join("logs/api"), None).unwrap();
            let mut logs_worker = LogFsStore::open(root.join("logs/worker"), None).unwrap();
            let mut traces_api = LogFsStore::open(root.join("traces/api"), None).unwrap();
            for i in 0..120_u64 {
                let ts_ns = (base_ms + i) * 1_000_000;
                let mut rec = LogRecord {
                    time_unix_nano: Some(ts_ns),
                    received_unix_nano: ts_ns,
                    severity_number: Some(if i % 3 == 0 { 17 } else { 9 }),
                    severity_text: Some(if i % 3 == 0 { "ERROR" } else { "INFO" }.into()),
                    body: Some(json!(if i % 4 == 0 { "upstream timeout" } else { "ok" })),
                    ..Default::default()
                };
                logs_api
                    .write(&rec, Some(&Arc::new(Definition::service("api"))))
                    .unwrap();
                logs_worker
                    .write(&rec, Some(&Arc::new(Definition::service("worker"))))
                    .unwrap();
                rec.trace_id = Some("123456789abcdef0123456789abcdef0".into());
                rec.span_id = Some(format!("{:016x}", i + 1));
                rec.event_name = Some("otel.span".into());
                traces_api
                    .write(&rec, Some(&Arc::new(Definition::service("api"))))
                    .unwrap();
            }
            logs_api.flush().unwrap();
            logs_worker.flush().unwrap();
            traces_api.flush().unwrap();
        }
        let f = Fixture(root);
        let ctx = QueryContext {
            data_dir: Some(f.0.clone()),
            limits: Some(vela_compute::Limits {
                profile: Some("performance".into()),
                max_threads: Some(2),
                ..Default::default()
            }),
            ..QueryContext::default()
        };
        let count_plan = json!({"version":1,"reduce":{"n":{"op":"count"}}});
        // Even with max_rows = 5, aggregate Plan scans all 360 records across logs + traces.
        let all_q: QueryV1 = serde_json::from_value(json!({
            "v": 1,
            "operation": {"op": "plan", "plan": count_plan},
            "budget": {"max_rows": 5},
            "range": {"from_ms": base_ms, "to_ms": base_ms + 120}
        }))
        .unwrap();
        let all_res = execute(&all_q, &ctx).unwrap();
        assert_eq!(all_res.coverage, vela_core::Coverage::Complete);
        assert_eq!(all_res.data["results"][0]["values"]["n"]["value"], 360);

        // Prefilters: signal=logs, service=api, min_level=error, contains="timeout".
        // i in 0..120 where i % 3 == 0 && i % 4 == 0 => i % 12 == 0 => 10 records.
        let filt_q: QueryV1 = serde_json::from_value(json!({
            "v": 1,
            "operation": {
                "op": "plan",
                "plan": count_plan,
                "signal": "logs",
                "service": "api",
                "min_level": "error",
                "contains": "timeout"
            },
            "budget": {"max_rows": 5},
            "range": {"from_ms": base_ms, "to_ms": base_ms + 120}
        }))
        .unwrap();
        let filt_res = execute(&filt_q, &ctx).unwrap();
        assert_eq!(filt_res.coverage, vela_core::Coverage::Complete);
        assert_eq!(filt_res.data["results"][0]["values"]["n"]["value"], 10);

        // signal=traces with half-open upper bound excludes record at base_ms + 50.
        let trace_q: QueryV1 = serde_json::from_value(json!({
            "v": 1,
            "operation": {"op": "plan", "plan": count_plan, "signal": "traces"},
            "budget": {"max_rows": 5},
            "range": {"from_ms": base_ms, "to_ms": base_ms + 50}
        }))
        .unwrap();
        let trace_res = execute(&trace_q, &ctx).unwrap();
        assert_eq!(trace_res.data["results"][0]["values"]["n"]["value"], 50);
    }
}
