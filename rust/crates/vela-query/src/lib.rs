//! Canonical `QueryV1` / `ResultV1` query engine, multi-target federation
//! coordinator, application status derivation, slow/perf diagnostics, and
//! bounded AI incident packets.

pub mod exec;
mod federation;
pub mod jobs;
mod pages;
mod perf;
mod plan;
pub mod targets;
pub mod trace;

use anyhow::{Result, bail};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet};
use std::path::PathBuf;
use std::time::{Duration, Instant};
use targets::{MAX_FANOUT_CONCURRENCY, ResolvedTarget, TargetsConfig, Transport};
use vela_core::diagnostics::scrub_text;
use vela_core::protocol::{
    AlgebraicPartial, DataAuthority, ErrorTopPartition, HealthState, LogPartition, NextHandle,
    OperationV1, OutputEncoding, PROTOCOL_VERSION, QueryBudget, QueryV1, ReadAdmissionPolicy,
    RedSnapshot, Resolution, ResultV1, Scope, ScopeBasis, ServiceStatusV1, StatusInputs,
    TargetAttempt, TargetSelector, TimeRange, combine_federated_coverage, derive_service_status,
    merge_error_top_k, merge_log_suffix, to_columnar_rows,
};
use vela_core::{
    Coverage, EvidenceRef, ExpHistogram, Filter, QuerySpec, Row, Severity, SuggestedQueryRef,
};
use vela_fs::{
    AggregateSpec, Least, MetricsQuery, Need, QueryReport, aggregate_dir_paced, query_dir_paced,
    read_metrics_paced, visit_dir,
};

pub const DEFAULT_EVIDENCE_MAX_BYTES: usize = 16_384;
pub const HARD_EVIDENCE_MAX_BYTES: usize = 65_536;
const MAX_ERROR_GROUPS: usize = 1_024;
const MAX_RELEASES_PER_GROUP: usize = 32;
const MAX_STATUS_SERVICES: usize = 4_096;
const MAX_EPISODES: usize = 2_048;
const MAX_COMPARED_OPERATIONS: usize = 16_384;

pub struct QueryContext {
    pub jobs: Vec<jobs::Profile>,
    pub node_id: String,
    pub data_dir: Option<PathBuf>,
    pub dirs: Vec<PathBuf>,
    pub sources: Option<PathBuf>,
    pub targets: Option<TargetsConfig>,
    /// Single-owner read admission enforced before local execution and
    /// before federated fan-out.
    pub policy: ReadAdmissionPolicy,
    /// For reading stored data. Without them, one thread reads as fast as it can.
    pub limits: Option<vela_compute::Limits>,
}

impl QueryContext {
    fn pacer(&self) -> vela_compute::Pacer {
        self.limits
            .as_ref()
            .and_then(|limits| limits.resolve().ok())
            .map_or_else(vela_fs::compute::fast, |budget| {
                vela_compute::Pacer::new(budget, false)
            })
    }
}

impl Default for QueryContext {
    fn default() -> Self {
        Self {
            node_id: "local".into(),
            jobs: Vec::new(),
            data_dir: None,
            dirs: Vec::new(),
            sources: None,
            targets: None,
            policy: ReadAdmissionPolicy::default(),
            limits: None,
        }
    }
}

fn sha256_digest(bytes: &[u8]) -> [u8; 32] {
    let mut hasher = Sha256::new();
    hasher.update(bytes);
    hasher.finalize().into()
}

/// Compute the deterministic `sha256:<64-hex>` hash of a `QueryV1`.
pub fn query_hash(query: &QueryV1) -> Result<String> {
    query
        .canonical_hash(sha256_digest)
        .map_err(|e| anyhow::anyhow!("{e}"))
}

/// Escape ASCII control characters (except `\n` and `\t`) and bound untrusted
/// telemetry strings before returning them to AI/MCP callers.
#[must_use]
pub fn sanitize_untrusted_text(input: &str, max_bytes: usize) -> String {
    let scrubbed = scrub_text(&vela_core::redact_structured_str(input));
    let mut clean = String::with_capacity(scrubbed.len().min(max_bytes));
    for ch in scrubbed.chars() {
        if clean.len() >= max_bytes {
            break;
        }
        if ch.is_control() && ch != '\n' && ch != '\t' {
            clean.push(' ');
        } else {
            if clean.len() + ch.len_utf8() > max_bytes {
                break;
            }
            clean.push(ch);
        }
    }
    clean
}

fn apply_report_gaps(rep: &QueryReport, coverage: &mut Coverage, reasons: &mut Vec<String>) {
    if rep.unreadable > 0 {
        *coverage = Coverage::Partial;
        reasons.push(format!("unreadable_segments:{}", rep.unreadable));
    }
    if rep.retention_gap {
        *coverage = Coverage::Partial;
        reasons.push("retention_gap".into());
    }
    if rep.pull_gap {
        *coverage = Coverage::Partial;
        reasons.push(vela_fs::PULL_GAP_REASON.into());
    }
    if rep.out_of_time {
        *coverage = Coverage::Partial;
        let reason = vela_compute::EXHAUSTED;
        if !reasons.iter().any(|r| r == reason) {
            reasons.push(reason.into());
        }
    }
}

/// Everything in a time range, for operations that rank or count what they see.
fn range_spec(service: Option<&str>, from_ms: u64, to_ms: u64) -> QuerySpec {
    QuerySpec {
        from_ms: Some(from_ms),
        to_ms: Some(to_ms),
        service: service.map(str::to_owned),
        ..QuerySpec::default()
    }
}

/// Text in every record that carries an error group, current or legacy.
const ERROR_GROUP_TEXT: &str = "error.group";
/// Text in every span record.
const SPAN_TEXT: &str = "otel.span";

fn text_field<'a>(row: &'a Row, keys: [&str; 2]) -> Option<&'a str> {
    let [key, other] = keys;
    let value = row.fields.get(key).or_else(|| row.fields.get(other))?;
    value.as_str()
}

fn error_group(row: &Row) -> Option<&str> {
    row.fields.get("vela.error.group")?.as_str()
}

fn release_of(row: &Row) -> Option<&str> {
    text_field(row, ["resource.service.version", "service.version"])
}

/// Execute a canonical `QueryV1` against local storage or a multi-target set
/// resolved via `targets.toml` (`local`, `unix`, `ssh`).
pub fn execute(query: &QueryV1, ctx: &QueryContext) -> Result<ResultV1<Value>> {
    query.validate().map_err(|e| anyhow::anyhow!("{e}"))?;
    let effective_budget = ctx.policy.admit(query).map_err(anyhow::Error::msg)?;
    let mut bounded_query = query.clone();
    bounded_query.budget = effective_budget;

    let targets_cfg = ctx.targets.clone().unwrap_or_default();
    let resolved = targets_cfg.resolve(&bounded_query.targets, ctx.data_dir.clone())?;
    let max_targets = usize::from(bounded_query.budget.max_targets);
    if resolved.len() > max_targets {
        bail!(
            "target selection resolves to {} targets, exceeding budget max_targets={max_targets}",
            resolved.len()
        );
    }

    if matches!(query.targets, TargetSelector::Local) {
        return execute_local(&bounded_query, ctx);
    }
    if let [target] = resolved.as_slice()
        && let [Transport::Local { data_dir }] = target.via.as_slice()
    {
        let local = QueryContext {
            node_id: target.id.clone(),
            data_dir: data_dir.clone(),
            jobs: ctx.jobs.clone(),
            dirs: ctx.dirs.clone(),
            sources: ctx.sources.clone(),
            targets: None,
            policy: ReadAdmissionPolicy {
                max_budget: effective_budget,
                ..ctx.policy.clone()
            },
            limits: ctx.limits.clone(),
        };
        return execute_local(&bounded_query, &local);
    }

    execute_federated(&bounded_query, &resolved, ctx)
}

fn execute_federated(
    query: &QueryV1,
    resolved: &[ResolvedTarget],
    ctx: &QueryContext,
) -> Result<ResultV1<Value>> {
    let qhash = query_hash(query)?;
    let cont = pages::decode(query)?;
    let expected = resolved.len() as u32;
    let per_target_deadline = Duration::from_millis(u64::from(query.budget.deadline_ms));
    let mut leaf_results: Vec<(String, ResultV1<Value>)> = Vec::new();
    let mut attempts: Vec<TargetAttempt> = Vec::with_capacity(resolved.len());
    let mut missing: Vec<String> = Vec::new();
    let mut pending: Vec<String> = Vec::new();
    let mut reasons: Vec<String> = Vec::new();

    let mut leaf = query.clone();
    if matches!(
        query.operation,
        OperationV1::Logs { .. } | OperationV1::Status { .. } | OperationV1::SlowTop { .. }
    ) {
        leaf.encoding = OutputEncoding::Objects;
    }
    let leaf = &leaf;
    let cont_ref = cont.as_ref();
    for chunk in resolved.chunks(MAX_FANOUT_CONCURRENCY) {
        let chunk_outcomes: Vec<(String, TargetAttempt, Option<ResultV1<Value>>)> =
            std::thread::scope(|scope| {
                let mut handles = Vec::with_capacity(chunk.len());
                for target in chunk {
                    handles.push(scope.spawn(move || {
                        pages::target(target, leaf, cont_ref, ctx, per_target_deadline)
                    }));
                }
                handles
                    .into_iter()
                    .map(|h| {
                        h.join().unwrap_or_else(|_| {
                            (
                                "unknown".into(),
                                TargetAttempt {
                                    target: "unknown".into(),
                                    via: "worker".into(),
                                    coverage: Coverage::Unavailable,
                                    resolution: Resolution::L0,
                                    as_of_ms: 0,
                                    latency_ms: 0,
                                    reason: Some("worker_panicked".into()),
                                },
                                None,
                            )
                        })
                    })
                    .collect()
            });

        for (id, attempt, maybe_res) in chunk_outcomes {
            if let Some(res) = maybe_res.filter(|r| r.coverage != Coverage::Unavailable) {
                leaf_results.push((id, res));
            } else {
                missing.push(id.clone());
                if attempt
                    .reason
                    .as_deref()
                    .is_some_and(|r| r.contains("timed out"))
                {
                    pending.push(id);
                }
                if let Some(r) = &attempt.reason {
                    reasons.push(format!("{}:{r}", attempt.target));
                }
            }
            attempts.push(attempt);
        }
    }

    let answered = leaf_results.len() as u32;
    let coverage = combine_federated_coverage(&attempts, expected, false);
    let as_of_ms = leaf_results
        .iter()
        .map(|(_, r)| r.as_of_ms)
        .filter(|&ts| ts > 0)
        .min()
        .unwrap_or(0);
    let truncated = leaf_results.iter().any(|(_, r)| r.truncated);

    let fences = std::cell::RefCell::new(BTreeMap::new());
    let fence_of = |id: &str| {
        fences
            .borrow_mut()
            .entry(id.to_owned())
            .or_insert_with(|| fence(id, resolved, &attempts, ctx, per_target_deadline))
            .clone()
    };
    let (resolution, partitions) = if matches!(query.operation, OperationV1::Plan { .. }) {
        (Resolution::L0, vec![])
    } else {
        federation::check(query, &leaf_results, |id| fence_of(id).map(|f| f.0))?
    };
    let (mut merged_data, extra_reasons, extra_truncated) = if matches!(
        query.operation,
        OperationV1::Trace { .. } | OperationV1::Records { .. }
    ) {
        let current: Vec<pages::Fence> = resolved
            .iter()
            .map(|t| {
                let (node, pruned) = fence_of(&t.id).unwrap_or_default();
                (t.id.clone(), node, pruned)
            })
            .collect();
        if let Some(c) = &cont {
            c.check(&current)?;
        }
        pages::merge(query, &leaf_results, coverage, cont.as_ref(), &current)?
    } else {
        merge_federated_payloads(query, &leaf_results)
    };
    if matches!(query.operation, OperationV1::Plan { .. }) {
        merged_data["merge_mode"] = json!("per_target");
    }
    reasons.extend(extra_reasons);
    if !partitions.is_empty() {
        merged_data["partitions"] = json!(partitions);
    }

    let next = if pending.is_empty() {
        None
    } else {
        Some(NextHandle {
            cursor: None,
            pending,
            suggested: Vec::new(),
        })
    };

    bounded_result(
        ResultV1 {
            v: PROTOCOL_VERSION,
            op: query.operation.op_name().into(),
            query_hash: qhash,
            coverage,
            resolution,
            as_of_ms,
            population: federated_population_label(&query.operation).into(),
            truncated: truncated || extra_truncated,
            telemetry_untrusted: true,
            authority: None,
            scope: Scope {
                basis: ScopeBasis::Explicit,
                expected,
                answered,
                missing,
                targets: attempts,
            },
            reasons,
            data: merged_data,
            next,
        },
        query.budget,
    )
}

/// Canonical store identity and retention watermark behind the transport
/// that answered for a target.
fn fence(
    id: &str,
    resolved: &[ResolvedTarget],
    attempts: &[TargetAttempt],
    ctx: &QueryContext,
    deadline: Duration,
) -> Option<(String, u64)> {
    let label = &attempts.iter().find(|a| a.target == id)?.via;
    match resolved
        .iter()
        .find(|t| t.id == id)?
        .via
        .iter()
        .find(|v| v.label() == *label)?
    {
        Transport::Local { data_dir } => {
            pages::store_fence(data_dir.as_ref().or(ctx.data_dir.as_ref())?).ok()
        }
        remote => exec::store_fence(remote, deadline),
    }
}

fn run_single_target(
    target: &ResolvedTarget,
    query: &QueryV1,
    ctx: &QueryContext,
    deadline: Duration,
) -> (String, TargetAttempt, Option<ResultV1<Value>>) {
    let start = Instant::now();
    let mut last_err = String::new();
    let mut last_via = String::new();
    for via in &target.via {
        let Some(deadline) = deadline.checked_sub(start.elapsed()) else {
            last_err = "target timed out".into();
            break;
        };
        last_via = via.label();
        let res = match via {
            Transport::Local { data_dir } => {
                let local_ctx = QueryContext {
                    node_id: target.id.clone(),
                    jobs: ctx.jobs.clone(),
                    data_dir: data_dir.clone().or_else(|| ctx.data_dir.clone()),
                    dirs: ctx.dirs.clone(),
                    sources: ctx.sources.clone(),
                    targets: None,
                    policy: ReadAdmissionPolicy::default(),
                    limits: ctx.limits.clone(),
                };
                execute_local(query, &local_ctx)
            }
            Transport::Unix { socket } => exec::exec_remote_unix(socket, query, deadline),
            Transport::Ssh {
                destination,
                vela_bin,
            } => exec::exec_remote_ssh(destination, vela_bin, query, deadline),
        };
        match res {
            Ok(result) => {
                let attempt = TargetAttempt {
                    target: target.id.clone(),
                    via: last_via,
                    coverage: result.coverage,
                    resolution: result.resolution,
                    as_of_ms: result.as_of_ms,
                    latency_ms: start.elapsed().as_millis() as u64,
                    reason: result.reasons.first().cloned(),
                };
                return (target.id.clone(), attempt, Some(result));
            }
            Err(e) => {
                last_err = e.to_string();
            }
        }
    }
    let attempt = TargetAttempt {
        target: target.id.clone(),
        via: last_via,
        coverage: Coverage::Unavailable,
        resolution: Resolution::L0,
        as_of_ms: 0,
        latency_ms: start.elapsed().as_millis() as u64,
        reason: Some(if last_err.is_empty() {
            "target_unavailable".into()
        } else {
            last_err
        }),
    };
    (target.id.clone(), attempt, None)
}

fn merge_federated_payloads(
    query: &QueryV1,
    leaves: &[(String, ResultV1<Value>)],
) -> (Value, Vec<String>, bool) {
    let mut reasons = Vec::new();
    let mut truncated = false;
    match &query.operation {
        OperationV1::Logs { .. } => {
            let mut parts = Vec::with_capacity(leaves.len());
            for (node, res) in leaves {
                let rows: Vec<Row> = res
                    .data
                    .get("rows")
                    .and_then(|v| serde_json::from_value(v.clone()).ok())
                    .unwrap_or_default();
                let discard_max_ts = res.data.get("discard_max_ts").and_then(Value::as_u64);
                parts.push(LogPartition {
                    node_id: node.clone(),
                    stream_id: "logs".into(),
                    rows,
                    discard_max_ts,
                });
            }
            let merged = merge_log_suffix(
                parts,
                query.budget.max_rows as usize,
                query.budget.max_bytes as usize,
            );
            truncated |= merged.truncated;
            let val = format_logs_data(&merged.rows, merged.discard_max_ts, query.encoding);
            (val, reasons, truncated)
        }
        OperationV1::ErrorsTop { limit, .. } => {
            let mut parts = Vec::with_capacity(leaves.len());
            for (node, res) in leaves {
                let mut counts = BTreeMap::new();
                if let Some(arr) = res.data.get("groups").and_then(Value::as_array) {
                    for g in arr {
                        if let (Some(id), Some(c)) = (
                            g.get("group").and_then(Value::as_str),
                            g.get("count").and_then(Value::as_i64),
                        ) {
                            counts.insert(id.to_owned(), c);
                        }
                    }
                }
                let omitted_upper = res
                    .data
                    .get("omitted_upper_bound")
                    .and_then(Value::as_i64)
                    .unwrap_or(0);
                parts.push(ErrorTopPartition {
                    node_id: node.clone(),
                    counts,
                    omitted_upper_bound: omitted_upper,
                });
            }
            let merged = merge_error_top_k(&parts, (*limit).max(1) as usize);
            if !merged.ranking_exact {
                reasons.push("federated_topk_approximate".into());
            }
            (json!(merged), reasons, truncated)
        }
        OperationV1::Aggregate { .. }
            if leaves
                .iter()
                .all(|(_, r)| matches!(r.resolution, Resolution::L0 | Resolution::Mixed)) =>
        {
            let mut groups = BTreeMap::<(Option<u64>, String), AlgebraicPartial>::new();
            for (_, res) in leaves {
                for g in res.data["groups"].as_array().into_iter().flatten() {
                    let part = serde_json::from_value::<AlgebraicPartial>(g.clone());
                    let key = (g["bucket_ms"].as_u64(), g["key"].to_string());
                    if !part.is_ok_and(|p| groups.entry(key).or_default().merge(&p)) {
                        truncated = true;
                        reasons.push("invalid_aggregate".into());
                    }
                }
            }
            truncated |= groups.len() > query.budget.max_groups as usize;
            let groups = groups
                .into_iter()
                .take(query.budget.max_groups as usize)
                .map(|((ts, key), p)| {
                    let mut v = json!(p);
                    v["key"] = serde_json::from_str(&key).unwrap_or_default();
                    v["bucket_ms"] = json!(ts);
                    v
                })
                .collect::<Vec<_>>();
            (json!({"groups":groups}), reasons, truncated)
        }
        OperationV1::SlowTop {
            limit,
            threshold_ms,
            ..
        } => {
            let mut spans: Vec<_> = leaves
                .iter()
                .flat_map(|(node, res)| {
                    res.data["spans"]
                        .as_array()
                        .into_iter()
                        .flatten()
                        .map(move |span| {
                            let mut span = span.clone();
                            span["node"] = json!(node);
                            span
                        })
                })
                .collect();
            spans.sort_by_key(|s| std::cmp::Reverse(s["duration_ms"].as_u64()));
            truncated = spans.len() > *limit as usize;
            spans.truncate(*limit as usize);
            let data = if query.encoding == OutputEncoding::Rows {
                to_columnar_rows(
                    &[
                        "node",
                        "trace_id",
                        "service",
                        "span",
                        "duration_ms",
                        "ts_ms",
                        "status",
                    ],
                    &spans,
                )
            } else {
                json!({"threshold_ms":threshold_ms,"spans":spans})
            };
            (data, reasons, truncated)
        }
        OperationV1::Status { .. } => {
            let mut services: Vec<Value> = Vec::new();
            for (_, res) in leaves {
                if let Some(arr) = res.data.get("services").and_then(Value::as_array) {
                    services.extend(arr.iter().cloned());
                }
            }
            let val = if query.encoding == OutputEncoding::Rows {
                to_columnar_rows(
                    &[
                        "node",
                        "service",
                        "state",
                        "measurement_health",
                        "coverage",
                        "freshness_ms",
                    ],
                    &services,
                )
            } else {
                json!({ "services": services })
            };
            (val, reasons, truncated)
        }
        _ => {
            let mut by_target = Map::new();
            for (node, res) in leaves {
                by_target.insert(node.clone(), res.data.clone());
            }
            (json!({ "targets": by_target }), reasons, truncated)
        }
    }
}

/// Execute a validated `QueryV1` strictly against local storage (`ctx.data_dir`
/// / `ctx.dirs`). Used directly by Mode 0 CLI, `vela exec`, and `vela-mcp`.
pub fn execute_local_query(query: &QueryV1, ctx: &QueryContext) -> Result<ResultV1<Value>> {
    execute_local(query, ctx)
}

fn execute_local(query: &QueryV1, ctx: &QueryContext) -> Result<ResultV1<Value>> {
    query.validate().map_err(|e| anyhow::anyhow!("{e}"))?;
    let effective_budget = ctx.policy.admit(query).map_err(anyhow::Error::msg)?;
    let mut bounded = query.clone();
    bounded.budget = effective_budget;
    let qhash = query_hash(&bounded)?;
    let start = Instant::now();
    let (inc_from, inc_to) = bounded
        .range
        .to_inclusive_ms()
        .map_err(|e| anyhow::anyhow!("{e}"))?;
    let now_ms = vela_fs::now_epoch_ms();

    let resolution = Resolution::L0;
    let (data, coverage, reasons, truncated, authority) = match &bounded.operation {
        OperationV1::Plan {
            plan: v,
            signal,
            service,
            min_level,
            contains,
        } => plan::run(
            ctx,
            &bounded,
            v,
            signal.as_deref(),
            service.as_deref(),
            min_level.as_deref(),
            contains.as_deref(),
        )?,
        OperationV1::Job { id } => jobs::execute(ctx, id, inc_from, inc_to, now_ms),
        OperationV1::Status { service } => exec_local_status(
            ctx,
            service.as_deref(),
            inc_from,
            inc_to,
            now_ms,
            bounded.encoding,
        ),
        OperationV1::Logs {
            service,
            level,
            contains,
            filter,
        } => exec_local_logs(
            ctx,
            service.as_deref(),
            *level,
            contains.as_deref(),
            filter.as_deref(),
            inc_from,
            inc_to,
            &bounded.budget,
            bounded.encoding,
        )?,
        OperationV1::Aggregate {
            service,
            group_by,
            bucket_ms,
            metric_field,
            filter,
        } => exec_local_aggregate(
            ctx,
            service.as_deref(),
            group_by.as_deref(),
            *bucket_ms,
            metric_field.as_deref(),
            filter.as_deref(),
            inc_from,
            inc_to,
            &bounded.budget,
        )?,
        OperationV1::Metrics {
            query: Some(expr),
            step_ms,
            ..
        } => exec_local_promql(ctx, expr, inc_from, inc_to, *step_ms, &bounded.budget)?,
        OperationV1::Metrics {
            query: None,
            metric,
            service,
            step_ms: _,
        } => exec_local_metrics(
            ctx,
            metric.as_deref(),
            service.as_deref(),
            inc_from,
            inc_to,
            bounded.encoding,
        ),
        OperationV1::Trace { .. } | OperationV1::Records { .. } => pages::scan(ctx, &bounded)?,
        OperationV1::ErrorsTop {
            service,
            release,
            limit,
            include_handled,
        } => exec_local_errors_top(
            ctx,
            service.as_deref(),
            release.as_deref(),
            (*limit).max(1) as usize,
            *include_handled,
            inc_from,
            inc_to,
            bounded.encoding,
        ),
        OperationV1::ErrorsShow { group, service } => {
            exec_local_errors_show(ctx, group, service.as_deref(), inc_from, inc_to)
        }
        OperationV1::ErrorsCompare {
            service,
            release,
            against,
            limit,
        } => exec_local_errors_compare(
            ctx,
            service.as_deref(),
            release,
            against,
            (*limit).max(1) as usize,
            inc_from,
            inc_to,
        ),
        OperationV1::SlowTop {
            service,
            threshold_ms,
            limit,
        } => exec_local_slow_top(
            ctx,
            service.as_deref(),
            *threshold_ms,
            (*limit).max(1) as usize,
            inc_from,
            inc_to,
            bounded.encoding,
        ),
        OperationV1::SlowShow { trace_id } => {
            exec_local_slow_show(ctx, trace_id, inc_from, inc_to)?
        }
        OperationV1::PerfCompare {
            service,
            release,
            against,
            min_samples,
        } => exec_local_perf_compare(
            ctx,
            service,
            release,
            against,
            *min_samples,
            inc_from,
            inc_to,
        ),
        OperationV1::Episodes { service, open_only } => {
            exec_local_episodes(ctx, service.as_deref(), *open_only, inc_from, inc_to)
        }
    };

    let attempt = TargetAttempt {
        target: ctx.node_id.clone(),
        via: "local".into(),
        coverage,
        resolution,
        as_of_ms: now_ms,
        latency_ms: start.elapsed().as_millis() as u64,
        reason: reasons.first().cloned(),
    };

    bounded_result(
        ResultV1 {
            v: PROTOCOL_VERSION,
            op: bounded.operation.op_name().into(),
            query_hash: qhash,
            coverage,
            resolution,
            as_of_ms: now_ms,
            population: data
                .get("population")
                .and_then(Value::as_str)
                .unwrap_or_else(|| federated_population_label(&bounded.operation))
                .into(),
            truncated,
            telemetry_untrusted: true,
            authority,
            scope: Scope {
                basis: ScopeBasis::Explicit,
                expected: 1,
                answered: u32::from(coverage != Coverage::Unavailable),
                missing: if coverage == Coverage::Unavailable {
                    vec![ctx.node_id.clone()]
                } else {
                    Vec::new()
                },
                targets: vec![attempt],
            },
            reasons,
            data,
            next: None,
        },
        bounded.budget,
    )
}

// Redact before projections cross either stdio boundary, including nested
// labels and references from a remote target. Preserve numbers and booleans.
fn redact_projection(value: &mut Value) {
    match value {
        Value::Object(map) => {
            for (key, item) in map {
                if vela_core::is_sensitive_key(key) {
                    *item = json!("[redacted]");
                } else {
                    redact_projection(item);
                }
            }
        }
        Value::Array(items) => items.iter_mut().for_each(redact_projection),
        Value::String(text) => {
            let safe = vela_core::redact_structured_str(text);
            *text = safe.replace("[REDACTED]", "[redacted]");
        }
        _ => {}
    }
}

fn bounded_result(mut result: ResultV1<Value>, budget: QueryBudget) -> Result<ResultV1<Value>> {
    if matches!(result.op.as_str(), "records" | "trace") && result.data.get("_order").is_some() {
        return pages::finish(result, budget);
    }
    redact_projection(&mut result.data);
    if let Some(data) = result.data.as_object_mut() {
        for key in [
            "rows",
            "services",
            "groups",
            "error_groups",
            "spans",
            "slowest_spans",
            "logs",
            "series",
            "episodes",
            "items",
        ] {
            if let Some(rows) = data.get_mut(key).and_then(Value::as_array_mut) {
                let limit = if matches!(key, "groups" | "error_groups" | "items") {
                    budget.max_groups.min(budget.max_rows)
                } else {
                    budget.max_rows
                } as usize;
                if rows.len() > limit {
                    rows.truncate(limit);
                    result.truncated = true;
                }
            }
        }
    }
    if serde_json::to_vec(&result)?.len() > budget.max_bytes as usize {
        result.truncated = true;
        if result.op == "plan" {
            result.coverage = Coverage::Partial;
            result.data = json!({});
        }
        result.reasons.push("byte_budget".into());
        // Retain a bounded prefix (newest suffix for logs) when possible.
        while serde_json::to_vec(&result)?.len() > budget.max_bytes as usize {
            let Some(rows) = result.data.as_object_mut().and_then(|map| {
                map.iter_mut()
                    .filter(|(k, _)| {
                        matches!(
                            k.as_str(),
                            "rows"
                                | "services"
                                | "groups"
                                | "error_groups"
                                | "spans"
                                | "series"
                                | "items"
                                | "logs"
                                | "episodes"
                        )
                    })
                    .filter_map(|(_, v)| v.as_array_mut())
                    .filter(|a| !a.is_empty())
                    .max_by_key(|a| a.len())
            }) else {
                result.data = json!({});
                break;
            };
            if result.op == "logs" {
                rows.drain(..rows.len().div_ceil(2));
            } else {
                rows.truncate(rows.len() / 2);
            }
        }
        if result.data == json!({}) {
            result.coverage = Coverage::Partial;
            result.reasons = vec!["byte_budget".into()];
        }
        if serde_json::to_vec(&result)?.len() > budget.max_bytes as usize {
            bail!("byte budget too small for ResultV1 scope");
        }
    }
    Ok(result)
}

fn federated_population_label(op: &OperationV1) -> &'static str {
    match op {
        OperationV1::Plan { .. } => "plan",
        OperationV1::Job { .. } => "scheduled_jobs",
        OperationV1::Status { .. } => "observed_services",
        OperationV1::Records { .. } | OperationV1::Logs { .. } | OperationV1::Aggregate { .. } => {
            "matched_log_records"
        }
        OperationV1::Metrics { .. } => "stored_metric_series",
        OperationV1::Trace { .. } | OperationV1::SlowTop { .. } | OperationV1::SlowShow { .. } => {
            "retained_spans"
        }
        OperationV1::ErrorsTop { .. }
        | OperationV1::ErrorsShow { .. }
        | OperationV1::ErrorsCompare { .. } => "retained_error_records",
        OperationV1::PerfCompare { .. } => "release_span_samples",
        OperationV1::Episodes { .. } => "observed_episodes",
    }
}

fn resolve_log_dirs(ctx: &QueryContext) -> (Vec<PathBuf>, Vec<String>) {
    let mut dirs = Vec::new();
    let mut reasons = Vec::new();
    if let Some(path) = &ctx.sources {
        match vela_sources::SourcesConfig::load(path) {
            Ok(cfg) => {
                for source in cfg.sources {
                    if source.kind == "log_fs"
                        && let Some(dir) = source.path.map(PathBuf::from).filter(|d| d.is_dir())
                    {
                        dirs.push(dir);
                    } else {
                        reasons.push(format!("unsupported_or_missing_source:{}", source.name));
                    }
                }
            }
            Err(_) => reasons.push("invalid_sources".into()),
        }
        dirs.sort();
        dirs.dedup();
        return (dirs, reasons);
    }
    if !ctx.dirs.is_empty() {
        for d in &ctx.dirs {
            if d.exists() {
                dirs.push(d.clone());
            } else {
                reasons.push(format!("missing_dir:{}", d.display()));
            }
        }
        return (dirs, reasons);
    }
    let root = ctx
        .data_dir
        .clone()
        .unwrap_or_else(|| PathBuf::from("/var/lib/vela"));
    let logs_root = root.join("logs");
    if logs_root.is_dir() {
        match vela_fs::visit_log_streams(&logs_root, None, |d| {
            dirs.push(d.to_owned());
            Ok(Vec::new())
        }) {
            Ok(issues) => reasons.extend(issues),
            Err(e) => reasons.push(format!("logs_root_error:{e}")),
        }
    } else if root.is_dir() {
        dirs.push(root);
    } else {
        reasons.push(format!("missing_data_dir:{}", root.display()));
    }
    (dirs, reasons)
}

fn resolve_trace_dirs(ctx: &QueryContext) -> (Vec<PathBuf>, Vec<String>) {
    let mut dirs = Vec::new();
    let mut reasons = Vec::new();
    if !ctx.dirs.is_empty() {
        for d in &ctx.dirs {
            if d.exists() {
                dirs.push(d.clone());
            }
        }
        return (dirs, reasons);
    }
    let root = ctx
        .data_dir
        .clone()
        .unwrap_or_else(|| PathBuf::from("/var/lib/vela"));
    let traces_root = root.join("traces");
    if traces_root.is_dir() {
        match vela_fs::visit_log_streams(&traces_root, None, |d| {
            dirs.push(d.to_owned());
            Ok(Vec::new())
        }) {
            Ok(issues) => reasons.extend(issues),
            Err(e) => reasons.push(format!("traces_root_error:{e}")),
        }
    }
    (dirs, reasons)
}

fn format_logs_data(rows: &[Row], discard_max_ts: Option<u64>, encoding: OutputEncoding) -> Value {
    if encoding == OutputEncoding::Rows {
        let objs: Vec<Value> = rows
            .iter()
            .map(|r| {
                json!({
                    "ts_ms": r.ts_ms,
                    "level": r.level.as_str(),
                    "service": sanitize_untrusted_text(&r.service, 128),
                    "trace_id": r.trace_id,
                    "msg": sanitize_untrusted_text(&r.msg, 512),
                })
            })
            .collect();
        let mut col = to_columnar_rows(&["ts_ms", "level", "service", "trace_id", "msg"], &objs);
        if let Some(d) = discard_max_ts
            && let Some(m) = col.as_object_mut()
        {
            m.insert("discard_max_ts".into(), json!(d));
        }
        col
    } else {
        let safe_rows: Vec<Row> = rows
            .iter()
            .map(|r| {
                let mut copy = r.clone();
                copy.msg = sanitize_untrusted_text(&copy.msg, 512);
                for (key, value) in &mut copy.fields {
                    *value = if vela_core::is_sensitive_key(key) {
                        json!("[redacted]")
                    } else {
                        vela_core::redact_json_value(value, Some(key))
                    };
                }
                copy
            })
            .collect();
        let mut out = json!({ "rows": safe_rows });
        if let Some(d) = discard_max_ts
            && let Some(m) = out.as_object_mut()
        {
            m.insert("discard_max_ts".into(), json!(d));
        }
        out
    }
}

type LocalExecTuple = (Value, Coverage, Vec<String>, bool, Option<DataAuthority>);

#[derive(Default)]
struct ServiceAccum {
    episodes: BTreeMap<String, (u64, bool, Severity)>,
    requests: i64,
    failures: i64,
    latest_ts: u64,
    crit: bool,
    warn: bool,
    release: Option<String>,
    release_ts: u64,
    hist: ExpHistogram,
}

fn configured(
    ctx: &QueryContext,
    path: &std::path::Path,
    spec: &QuerySpec,
) -> Result<vela_core::QueryResult> {
    let config = vela_sources::SourcesConfig::load(path)?;
    if config.sources.iter().any(|s| s.kind == "command") {
        bail!("command sources disabled for protocol queries");
    }
    Ok(config
        .build_chain()?
        .query_limited(spec, &ctx.pacer(), vela_sources::ChainMode::Fallback))
}

#[allow(clippy::too_many_arguments)]
fn exec_local_logs(
    ctx: &QueryContext,
    service: Option<&str>,
    level: Option<Severity>,
    contains: Option<&str>,
    filter_expr: Option<&str>,
    inc_from: u64,
    inc_to: u64,
    budget: &QueryBudget,
    encoding: OutputEncoding,
) -> Result<LocalExecTuple> {
    let filter = match filter_expr {
        Some(expr) => {
            Some(Filter::parse(expr).map_err(|e| anyhow::anyhow!("invalid filter: {e}"))?)
        }
        None => None,
    };
    let spec = QuerySpec {
        from_ms: Some(inc_from),
        to_ms: Some(inc_to),
        min_level: level,
        service: service.map(str::to_owned),
        code: None,
        contains: contains.map(str::to_owned),
        field_equals: BTreeMap::new(),
        filter,
        limit: budget.max_rows as usize,
        max_bytes: budget.max_bytes as usize,
    };
    if let Some(path) = &ctx.sources {
        let output = configured(ctx, path, &spec)?;
        return Ok((
            format_logs_data(&output.records, None, encoding),
            output.coverage,
            output.reasons,
            output.truncated,
            None,
        ));
    }
    let (dirs, mut reasons) = resolve_log_dirs(ctx);
    if dirs.is_empty() {
        return Ok((
            format_logs_data(&[], None, encoding),
            Coverage::Unavailable,
            reasons,
            false,
            None,
        ));
    }
    let mut parts = Vec::new();
    let mut coverage = Coverage::Complete;
    let pace = ctx.pacer();
    for dir in &dirs {
        match query_dir_paced(dir, &spec, &pace) {
            Ok(rep) => {
                apply_report_gaps(&rep, &mut coverage, &mut reasons);
                parts.push(LogPartition {
                    node_id: ctx.node_id.clone(),
                    stream_id: dir
                        .file_name()
                        .and_then(|s| s.to_str())
                        .unwrap_or("stream")
                        .to_owned(),
                    rows: rep.records,
                    discard_max_ts: rep.discarded_max_ts,
                });
            }
            Err(e) => {
                coverage = Coverage::Partial;
                reasons.push(format!("dir_error:{}:{e}", dir.display()));
            }
        }
    }
    let merged = merge_log_suffix(parts, budget.max_rows as usize, budget.max_bytes as usize);
    Ok((
        format_logs_data(&merged.rows, merged.discard_max_ts, encoding),
        coverage,
        reasons,
        merged.truncated || merged.discard_max_ts.is_some(),
        None,
    ))
}

fn aggregate_spec(
    service: Option<&str>,
    group_by: Option<&str>,
    bucket_ms: Option<u64>,
    metric_field: Option<&str>,
    filter: Option<&str>,
    (from_ms, to_ms): (u64, u64),
    budget: &QueryBudget,
) -> Result<AggregateSpec> {
    Ok(AggregateSpec {
        filter: QuerySpec {
            from_ms: Some(from_ms),
            to_ms: Some(to_ms),
            min_level: None,
            service: service.map(str::to_owned),
            code: None,
            contains: None,
            field_equals: BTreeMap::new(),
            filter: filter
                .map(|expr| Filter::parse(expr).map_err(|e| anyhow::anyhow!("invalid filter: {e}")))
                .transpose()?,
            limit: 0,
            max_bytes: 0,
        },
        group_by: vec![group_by.unwrap_or("service").to_owned()],
        bucket_ms,
        metric_field: metric_field.map(str::to_owned),
        top: budget.max_groups as usize,
    })
}

/// Algebraic groups, keyed by time bucket and dimension values.
type Groups = BTreeMap<(Option<u64>, BTreeMap<String, String>), AlgebraicPartial>;
fn group_rows(groups: Groups, limit: usize) -> Vec<Value> {
    groups
        .into_iter()
        .take(limit)
        .map(|((bucket_ms, key), part)| {
            let mut group = json!({
                "bucket_ms": bucket_ms,"sum":part.sum,"samples":part.samples,
                "key": key,
                "count": part.count,
                "failures": part.failures,
                "min": part.min,
                "max": part.max,
            });
            if let Some(n) = part.sum_exact {
                group["sum_exact"] = n.into();
            }
            group
        })
        .collect()
}
#[allow(clippy::too_many_arguments)]
fn exec_local_aggregate(
    ctx: &QueryContext,
    service: Option<&str>,
    group_by: Option<&str>,
    bucket_ms: Option<u64>,
    metric_field: Option<&str>,
    filter_expr: Option<&str>,
    inc_from: u64,
    inc_to: u64,
    budget: &QueryBudget,
) -> Result<LocalExecTuple> {
    let (dirs, mut reasons) = resolve_log_dirs(ctx);
    if dirs.is_empty() {
        return Ok((
            json!({ "groups": [] }),
            Coverage::Unavailable,
            reasons,
            false,
            None,
        ));
    }
    let spec = aggregate_spec(
        service,
        group_by,
        bucket_ms,
        metric_field,
        filter_expr,
        (inc_from, inc_to),
        budget,
    )?;
    let mut merged_groups = Groups::new();
    let mut coverage = Coverage::Complete;
    let mut truncated = false;
    let pace = ctx.pacer();
    for dir in &dirs {
        match aggregate_dir_paced(dir, &spec, &pace) {
            Ok(rep) => {
                if rep.coverage == Coverage::Partial {
                    coverage = Coverage::Partial;
                }
                truncated |= rep.truncated;
                reasons.extend(rep.reasons);
                for g in rep.groups {
                    let part = algebraic_partial(&g);
                    let entry = merged_groups.entry((g.bucket_ms, g.key)).or_default();
                    let _ = entry.merge(&part);
                }
            }
            Err(e) => {
                coverage = Coverage::Partial;
                reasons.push(format!("agg_error:{}:{e}", dir.display()));
            }
        }
    }
    let groups = group_rows(merged_groups, budget.max_groups as usize);
    Ok((
        json!({ "groups": groups }),
        coverage,
        reasons,
        truncated,
        None,
    ))
}

/// Fold one aggregate group into the algebraic form leaves exchange.
fn algebraic_partial(g: &vela_fs::AggregateGroup) -> AlgebraicPartial {
    let m = g.metric.as_ref();
    AlgebraicPartial {
        count: g.count.cast_signed(),
        failures: g.error_count.cast_signed(),
        sum: m.map_or(0.0, |m| m.sum),
        samples: m.map_or(0, |m| m.samples),
        sum_exact: m.and_then(|m| m.sum_exact.clone()),
        min: m.map(|m| m.min),
        max: m.map(|m| m.max),
        histogram: None,
    }
}

/// Evaluate a `PromQL` expression via `vela-promql` against the local raw metrics
/// store in `ctx.data_dir`.
///
/// Half-open `QueryV1.range = [from_ms, to_ms)` is adapted to inclusive
/// `[inc_from, inc_to] = [from_ms, to_ms - 1]`:
/// - `step_ms == None`: instant evaluation at `inc_to` (matching `vela metrics query --from T --to T`).
/// - `step_ms == Some(step)`: inclusive range grid over `[inc_from, inc_to]` every `step` ms.
fn exec_local_promql(
    ctx: &QueryContext,
    expr: &str,
    inc_from: u64,
    inc_to: u64,
    step_ms: Option<u64>,
    budget: &QueryBudget,
) -> Result<LocalExecTuple> {
    let plan =
        vela_promql::parse(expr).map_err(|e| anyhow::anyhow!("{}: {}", e.code, e.suggestion))?;
    let checked = plan
        .check()
        .map_err(|e| anyhow::anyhow!("{}: {}", e.code, e.suggestion))?;
    let grid = match step_ms {
        None => vela_compute::metric::Grid {
            from_ms: inc_to,
            to_ms: inc_to,
            step_ms: 1,
        },
        Some(step) => {
            if step == 0 {
                bail!("invalid_argument: step_ms must be positive");
            }
            vela_compute::metric::Grid {
                from_ms: inc_from,
                to_ms: inc_to,
                step_ms: step,
            }
        }
    };
    let deadline_ms = u64::from(budget.deadline_ms);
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
    let resolved = base_limits
        .resolve()
        .map_err(|e| anyhow::anyhow!("invalid_argument: {e}"))?;
    let pace = vela_compute::Pacer::new(resolved, false);

    let root = ctx
        .data_dir
        .clone()
        .unwrap_or_else(|| PathBuf::from("/var/lib/vela"));
    let constant = !checked.plan.nodes.iter().any(|n| n.op == "select");
    let mut data = vela_compute::metric::Dataset::default();
    if constant {
        checked
            .admit(
                grid,
                vela_compute::metric::Bounds::default(),
                pace.limits.max_memory_bytes,
            )
            .map_err(|e| anyhow::anyhow!("{}: {}", e.code, e.suggestion))?;
    } else {
        let (snap, series, _cost) =
            vela_fs::raw::metric_series(&root, &checked, grid, &pace, false)
                .map_err(|e| anyhow::anyhow!("{}: {}", e.code, e.suggestion))?;
        if snap.coverage == Coverage::Unavailable {
            return Ok((
                json!({
                    "population": "raw_metrics",
                    "steps": [],
                    "sources_tried": [vela_fs::raw::ROOT],
                }),
                Coverage::Unavailable,
                vec!["raw_unavailable".into()],
                false,
                Some(DataAuthority::Metered),
            ));
        }
        data = snap.evidence();
        data.load_series(&checked, series, &pace)
            .map_err(|e| anyhow::anyhow!("{}: {}", e.code, e.suggestion))?;
    }
    let out = checked
        .run(grid, &data, &pace)
        .map_err(|e| anyhow::anyhow!("{}: {}", e.code, e.suggestion))?;
    let mut reasons: Vec<String> = out.reasons.into_iter().collect();
    pace.report(&mut reasons);
    let coverage = if pace.expired() && out.coverage == Coverage::Complete {
        Coverage::Partial
    } else {
        out.coverage
    };
    let truncated = out.truncated || pace.expired();
    let mut payload = json!({
        "population": "raw_metrics",
        "steps": out.steps,
        "sources_tried": out.sources_tried,
        "throttled_ms": out.throttled_ms,
    });
    vela_core::protocol::tag_integers(&mut payload);
    Ok((
        payload,
        coverage,
        reasons,
        truncated,
        Some(DataAuthority::Metered),
    ))
}

fn exec_local_metrics(
    ctx: &QueryContext,
    metric: Option<&str>,
    service: Option<&str>,
    inc_from: u64,
    inc_to: u64,
    encoding: OutputEncoding,
) -> LocalExecTuple {
    let root = ctx
        .data_dir
        .clone()
        .unwrap_or_else(|| PathBuf::from("/var/lib/vela"));
    let metrics_dir = root.join("metrics");
    let mq = MetricsQuery {
        emitter: None,
        names: metric.map(|m| vec![m.to_owned()]).unwrap_or_default(),
        from_ms: inc_from,
        to_ms: inc_to,
        combine_emitters: false,
    };
    let report = match read_metrics_paced(&metrics_dir, &mq, &ctx.pacer()) {
        Ok(r) => r,
        Err(e) => {
            return (
                json!({ "series": [] }),
                Coverage::Unavailable,
                vec![format!("metrics_read_error:{e}")],
                false,
                None,
            );
        }
    };
    let series: Vec<Value> = report
        .series
        .iter()
        .filter(|s| {
            service.is_none_or(|svc| {
                s.attributes
                    .get("service.name")
                    .or_else(|| s.attributes.get("service"))
                    .and_then(Value::as_str)
                    == Some(svc)
            })
        })
        .map(|s| {
            let val_i64 = s
                .value
                .as_ref()
                .and_then(|v| v.as_i64().or_else(|| v.as_f64().map(|f| f.round() as i64)));
            json!({
                "metric": s.name,
                "kind": s.kind,
                "value": s.value,
                "value_i64": val_i64,
                "labels": s.attributes,
                "histogram": s.histogram,
            })
        })
        .collect();
    let coverage = match report.coverage {
        "complete" => Coverage::Complete,
        "unverified" => Coverage::Unverified,
        "unavailable" => Coverage::Unavailable,
        _ => Coverage::Partial,
    };
    let data = if encoding == OutputEncoding::Rows {
        to_columnar_rows(&["metric", "kind", "value", "value_i64"], &series)
    } else {
        json!({ "series": series })
    };
    (
        data,
        coverage,
        report.reasons,
        false,
        Some(DataAuthority::Metered),
    )
}

fn exec_local_status(
    ctx: &QueryContext,
    service_filter: Option<&str>,
    inc_from: u64,
    inc_to: u64,
    now_ms: u64,
    encoding: OutputEncoding,
) -> LocalExecTuple {
    let (log_dirs, mut reasons) = if ctx.sources.is_some() {
        (vec![], vec![])
    } else {
        resolve_log_dirs(ctx)
    };
    let (trace_dirs, trace_reasons) = resolve_trace_dirs(ctx);
    reasons.extend(trace_reasons);

    let mut per_service: BTreeMap<String, ServiceAccum> = BTreeMap::new();
    let mut coverage = if log_dirs.is_empty() && trace_dirs.is_empty() {
        Coverage::Unavailable
    } else {
        Coverage::Complete
    };

    let spec = QuerySpec {
        from_ms: Some(inc_from),
        to_ms: Some(inc_to),
        min_level: None,
        service: service_filter.map(str::to_owned),
        code: None,
        contains: None,
        field_equals: BTreeMap::new(),
        filter: None,
        limit: 4_096,
        max_bytes: 2 * 1024 * 1024,
    };

    // Names come from the stored records, so bound how many are kept.
    let mut unkept = false;
    let mut observe = |row: &Row| {
        if !per_service.contains_key(&row.service) {
            if per_service.len() >= MAX_STATUS_SERVICES {
                unkept = true;
                return;
            }
            per_service.insert(row.service.clone(), ServiceAccum::default());
        }
        let Some(entry) = per_service.get_mut(&row.service) else {
            return;
        };
        if let Some(key) = row.fields.get("vela.episode_key").and_then(Value::as_str) {
            let known = entry.episodes.get(key);
            if known.is_none() && entry.episodes.len() >= MAX_EPISODES {
                unkept = true;
            } else if known.is_none_or(|e| e.0 <= row.ts_ms) {
                entry.episodes.insert(
                    key.to_owned(),
                    (
                        row.ts_ms,
                        row.fields.get("vela.episode.state").and_then(Value::as_str)
                            != Some("resolved"),
                        row.level,
                    ),
                );
            }
            entry.latest_ts = entry.latest_ts.max(row.ts_ms);
            return;
        }
        entry.requests += 1;
        if row.level >= Severity::Error {
            entry.failures += 1;
        }
        if row.level >= Severity::Critical {
            entry.crit = true;
        } else if row.level == Severity::Error {
            entry.warn = true;
        }
        entry.latest_ts = entry.latest_ts.max(row.ts_ms);
        if row.ts_ms >= entry.release_ts
            && let Some(rel) = release_of(row)
        {
            entry.release_ts = row.ts_ms;
            if entry.release.as_deref() != Some(rel) {
                entry.release = Some(rel.to_owned());
            }
        }
        if let Some(dur) = row
            .fields
            .get("otel.span")
            .and_then(|s| s.get("duration_ms"))
            .and_then(Value::as_f64)
        {
            entry.hist.record(dur);
        }
    };
    if let Some(path) = &ctx.sources {
        match configured(ctx, path, &spec) {
            Ok(output) => {
                coverage = output.coverage;
                if output.truncated {
                    coverage = Coverage::Partial;
                    reasons.push("status_scan_truncated".into());
                }
                reasons.extend(output.reasons);
                output.records.iter().for_each(&mut observe);
            }
            Err(e) => {
                coverage = Coverage::Unavailable;
                reasons.push(e.to_string());
            }
        }
    }
    let pace = ctx.pacer();
    for dir in log_dirs.iter().chain(trace_dirs.iter()) {
        match visit_dir(dir, &spec, Need::Nothing, &pace, &mut observe) {
            Ok(rep) => {
                apply_report_gaps(&rep, &mut coverage, &mut reasons);
            }
            Err(e) => {
                coverage = Coverage::Partial;
                reasons.push(format!("status_scan_error:{}:{e}", dir.display()));
            }
        }
    }

    if unkept {
        coverage = Coverage::Partial;
        reasons.push("status_cardinality_exceeded".into());
    }

    let window_ms = inc_to.saturating_sub(inc_from) + 1;
    let obs = jobs::Observations::read(ctx, inc_from, inc_to);
    let mut failed = BTreeSet::new();
    for ((svc, _), (ts, ok)) in &obs.probes {
        if service_filter.is_some_and(|f| f != svc) {
            continue;
        }
        let entry = per_service.entry(svc.clone()).or_default();
        entry.latest_ts = entry.latest_ts.max(*ts);
        if !ok && now_ms.saturating_sub(*ts) <= 300_000 {
            failed.insert(svc);
        }
    }
    for job in &ctx.jobs {
        if service_filter.is_none_or(|s| s == job.service) {
            per_service.entry(job.service.clone()).or_default();
        }
    }
    if !obs.probes.is_empty()
        && obs.coverage() != Coverage::Complete
        && coverage == Coverage::Complete
    {
        coverage = Coverage::Partial;
        reasons.push("incomplete_probe_history".into());
    } else if coverage == Coverage::Unavailable && (!obs.probes.is_empty() || !ctx.jobs.is_empty())
    {
        coverage = obs.coverage();
    }
    if coverage == Coverage::Complete && ctx.sources.is_none() && !reasons.is_empty() {
        coverage = Coverage::Partial;
    }
    let mut statuses: Vec<ServiceStatusV1> = Vec::new();
    for (svc, acc) in per_service {
        let ServiceAccum {
            episodes,
            requests: reqs,
            failures: fails,
            latest_ts,
            crit,
            warn,
            release,
            release_ts: _,
            hist,
        } = acc;
        let mut latest_ts = latest_ts;
        let mut job_state = None;
        for j in ctx.jobs.iter().filter(|j| j.service == svc) {
            use vela_core::protocol::HealthState::{Degraded, Healthy, Unhealthy, Unknown};
            let (state, last) = obs.state(j, now_ms);
            latest_ts = latest_ts.max(last.unwrap_or(0));
            job_state = Some(match (job_state, state) {
                (Some(Unhealthy), _) | (_, Unhealthy) => Unhealthy,
                (Some(Degraded), _) | (_, Degraded) => Degraded,
                (Some(Unknown), _) | (_, Unknown) => Unknown,
                _ => Healthy,
            });
        }
        let freshness_ms = now_ms.saturating_sub(latest_ts);
        let ratio = if reqs > 0 {
            Some(fails as f64 / reqs as f64)
        } else {
            None
        };
        let (mut state, measurement_health, mut svc_reasons) =
            derive_service_status(StatusInputs {
                coverage,
                freshness_ms,
                max_stale_ms: 300_000,
                probe_failed: failed.contains(&svc),
                critical_episode_open: crit
                    || episodes
                        .values()
                        .any(|(_, open, l)| *open && *l >= Severity::Critical),
                warning_episode_open: warn || episodes.values().any(|(_, open, _)| *open),
                error_ratio: ratio,
                observed_requests: reqs.max(i64::from(latest_ts > 0)),
            });
        if let Some(job) = job_state
            && job != HealthState::Healthy
        {
            svc_reasons.push(
                match job {
                    HealthState::Unhealthy => "job_failed",
                    HealthState::Degraded => "job_stale",
                    _ => "job_missing",
                }
                .into(),
            );
            if state != HealthState::Unhealthy
                && (job != HealthState::Unknown || state == HealthState::Healthy)
            {
                state = job;
            }
        }
        statuses.push(ServiceStatusV1 {
            service: svc,
            node: ctx.node_id.clone(),
            state,
            measurement_health,
            since_ms: latest_ts,
            freshness_ms,
            coverage,
            release,
            red: (reqs > 0).then_some(RedSnapshot {
                requests: reqs,
                failures: fails,
                rps: reqs as f64 / (window_ms as f64 / 1_000.0),
                error_ratio: ratio.unwrap_or(0.0),
                p95_ms: hist.quantile(0.95),
                window_ms,
            }),
            open_episodes: episodes
                .into_iter()
                .filter(|(_, e)| e.1)
                .map(|(key, _)| key)
                .take(32)
                .collect(),
            reasons: svc_reasons,
        });
    }

    if statuses.is_empty()
        && let Some(svc) = service_filter
    {
        let (state, measurement_health, svc_reasons) = derive_service_status(StatusInputs {
            coverage,
            freshness_ms: window_ms,
            max_stale_ms: 300_000,
            probe_failed: false,
            critical_episode_open: false,
            warning_episode_open: false,
            error_ratio: None,
            observed_requests: 0,
        });
        statuses.push(ServiceStatusV1 {
            service: svc.to_owned(),
            node: ctx.node_id.clone(),
            state,
            measurement_health,
            since_ms: 0,
            freshness_ms: window_ms,
            coverage,
            release: None,
            red: None,
            open_episodes: Vec::new(),
            reasons: svc_reasons,
        });
    }

    let values: Vec<Value> = statuses
        .into_iter()
        .map(|s| serde_json::to_value(s).unwrap_or(Value::Null))
        .collect();
    let data = if encoding == OutputEncoding::Rows {
        to_columnar_rows(
            &[
                "node",
                "service",
                "state",
                "measurement_health",
                "coverage",
                "freshness_ms",
            ],
            &values,
        )
    } else {
        json!({ "services": values })
    };
    (data, coverage, reasons, false, None)
}

fn exec_local_trace(
    ctx: &QueryContext,
    trace_id: &str,
    inc_from: u64,
    inc_to: u64,
) -> Result<LocalExecTuple> {
    let q = QueryV1 {
        v: PROTOCOL_VERSION,
        operation: OperationV1::Trace {
            trace_id: trace_id.into(),
            cursor: None,
        },
        targets: TargetSelector::Local,
        range: TimeRange {
            from_ms: inc_from,
            to_ms: inc_to.saturating_add(1),
        },
        depth: vela_core::protocol::QueryDepth::default(),
        budget: QueryBudget {
            max_rows: 1000,
            ..Default::default()
        },
        encoding: OutputEncoding::Objects,
    };
    let mut result = pages::scan(ctx, &q)?;
    if let Some(m) = result.0.as_object_mut() {
        for private in ["_order", "_more", "_as_of", "_fences"] {
            m.remove(private);
        }
    }
    Ok(result)
}

#[allow(clippy::too_many_arguments)]
fn exec_local_errors_top(
    ctx: &QueryContext,
    service: Option<&str>,
    release: Option<&str>,
    limit: usize,
    include_handled: bool,
    inc_from: u64,
    inc_to: u64,
    encoding: OutputEncoding,
) -> LocalExecTuple {
    let (log_dirs, mut reasons) = resolve_log_dirs(ctx);
    let (trace_dirs, tr) = resolve_trace_dirs(ctx);
    reasons.extend(tr);
    let mut dirs = trace_dirs;
    dirs.extend(log_dirs);
    if dirs.is_empty() {
        return (
            json!({ "groups": [], "omitted_groups": 0, "omitted_records": 0, "omitted_upper_bound": 0 }),
            Coverage::Unavailable,
            reasons,
            false,
            None,
        );
    }

    let spec = range_spec(service, inc_from, inc_to);

    let mut counts: BTreeMap<String, (i64, String, String, u64, BTreeSet<String>)> =
        BTreeMap::new();
    let mut omitted_groups = 0usize;
    let mut omitted_records = 0i64;
    let mut coverage = Coverage::Complete;

    let pace = ctx.pacer();
    for dir in &dirs {
        let report = visit_dir(dir, &spec, Need::Text(ERROR_GROUP_TEXT), &pace, |row| {
            let Some(group_id) = error_group(row) else {
                return;
            };
            let is_failure = row
                .fields
                .get("vela.error.is_failure")
                .and_then(Value::as_bool)
                .unwrap_or(row.level >= Severity::Error);
            if !include_handled && !is_failure {
                return;
            }
            let row_rel = release_of(row).unwrap_or("unknown");
            if let Some(want_rel) = release
                && row_rel != want_rel
            {
                return;
            }
            if let Some(entry) = counts.get_mut(group_id) {
                entry.0 += 1;
                entry.3 = entry.3.max(row.ts_ms);
                if entry.4.len() < MAX_RELEASES_PER_GROUP {
                    entry.4.insert(row_rel.to_owned());
                }
            } else if counts.len() < MAX_ERROR_GROUPS {
                let mut rels = BTreeSet::new();
                rels.insert(row_rel.to_owned());
                counts.insert(
                    group_id.to_owned(),
                    (
                        1,
                        row.service.clone(),
                        sanitize_untrusted_text(&row.msg, 256),
                        row.ts_ms,
                        rels,
                    ),
                );
            } else {
                omitted_groups += 1;
                omitted_records += 1;
                coverage = Coverage::Partial;
            }
        });
        match report {
            Ok(rep) => apply_report_gaps(&rep, &mut coverage, &mut reasons),
            Err(e) => {
                coverage = Coverage::Partial;
                reasons.push(format!("errors_scan_error:{}:{e}", dir.display()));
            }
        }
    }
    if omitted_groups > 0 {
        reasons.push(format!("error_group_cap_exceeded:{omitted_groups}"));
    }

    let mut ranked: Vec<_> = counts.into_iter().collect();
    ranked.sort_by(|a, b| b.1.0.cmp(&a.1.0).then_with(|| a.0.cmp(&b.0)));
    let omitted_upper_bound = ranked.get(limit).map_or(0, |r| r.1.0).max(omitted_records);
    let truncated = ranked.len() > limit || omitted_groups > 0;
    let items: Vec<Value> = ranked
        .into_iter()
        .take(limit)
        .map(|(group, (count, svc, sample_msg, last_seen_ms, rels))| {
            json!({
                "group": group,
                "service": svc,
                "count": count,
                "last_seen_ms": last_seen_ms,
                "releases": rels.into_iter().collect::<Vec<_>>(),
                "sample_msg": sample_msg,
            })
        })
        .collect();

    let data = if encoding == OutputEncoding::Rows {
        to_columnar_rows(
            &["group", "service", "count", "last_seen_ms", "sample_msg"],
            &items,
        )
    } else {
        json!({
            "groups": items,
            "omitted_groups": omitted_groups,
            "omitted_records": omitted_records,
            "omitted_upper_bound": omitted_upper_bound,
        })
    };
    (data, coverage, reasons, truncated, None)
}

fn exec_local_errors_show(
    ctx: &QueryContext,
    group: &str,
    service: Option<&str>,
    inc_from: u64,
    inc_to: u64,
) -> LocalExecTuple {
    let (log_dirs, mut reasons) = resolve_log_dirs(ctx);
    let (trace_dirs, tr) = resolve_trace_dirs(ctx);
    reasons.extend(tr);
    let mut dirs = trace_dirs;
    dirs.extend(log_dirs);
    if dirs.is_empty() {
        return (
            json!({ "group": group, "count": 0, "found": false }),
            Coverage::Unavailable,
            reasons,
            false,
            None,
        );
    }

    let spec = range_spec(service, inc_from, inc_to);
    let mut count = 0i64;
    let mut first_seen: Option<u64> = None;
    let mut last_seen: Option<u64> = None;
    let mut releases: BTreeMap<String, i64> = BTreeMap::new();
    let mut newest: Option<Row> = None;
    let mut first_trace: Option<(u64, String)> = None;
    let mut coverage = Coverage::Complete;

    let pace = ctx.pacer();
    for dir in &dirs {
        let report = visit_dir(dir, &spec, Need::Text(group), &pace, |row| {
            if error_group(row) != Some(group) {
                return;
            }
            count += 1;
            first_seen = Some(first_seen.map_or(row.ts_ms, |f| f.min(row.ts_ms)));
            last_seen = Some(last_seen.map_or(row.ts_ms, |l| l.max(row.ts_ms)));
            let rel = release_of(row).unwrap_or("unknown").to_owned();
            if releases.contains_key(&rel) || releases.len() < MAX_RELEASES_PER_GROUP {
                *releases.entry(rel).or_default() += 1;
            }
            if let Some(trace) = &row.trace_id
                && first_trace.as_ref().is_none_or(|first| row.ts_ms < first.0)
            {
                first_trace = Some((row.ts_ms, trace.clone()));
            }
            if newest.as_ref().is_none_or(|seen| row.ts_ms >= seen.ts_ms) {
                newest = Some(row.clone());
            }
        });
        match report {
            Ok(rep) => apply_report_gaps(&rep, &mut coverage, &mut reasons),
            Err(e) => {
                coverage = Coverage::Partial;
                reasons.push(format!("errors_show_error:{}:{e}", dir.display()));
            }
        }
    }

    let representative = newest.map(|row| {
        let text = |key: &str, max: usize| {
            let value = row.fields.get(key).and_then(Value::as_str)?;
            Some(sanitize_untrusted_text(value, max))
        };
        json!({
            "ts_ms": row.ts_ms,
            "service": row.service,
            "level": row.level.as_str(),
            "trace_id": row.trace_id,
            "msg": sanitize_untrusted_text(&row.msg, 512),
            "exception_type": text("exception.type", 128),
            "exception_message": text("exception.message", 512),
        })
    });
    (
        json!({
            "group": group,
            "found": count > 0,
            "count": count,
            "first_observed_ms": first_seen,
            "last_observed_ms": last_seen,
            "first_observed_scope": "retained_history",
            "releases": releases,
            "representative": representative,
            "trace_id": first_trace.map(|first| first.1),
        }),
        coverage,
        reasons,
        false,
        None,
    )
}

fn exec_local_errors_compare(
    ctx: &QueryContext,
    service: Option<&str>,
    release: &str,
    against: &str,
    limit: usize,
    inc_from: u64,
    inc_to: u64,
) -> LocalExecTuple {
    let (a_val, a_cov, mut reasons, a_trunc, _) = exec_local_errors_top(
        ctx,
        service,
        Some(release),
        MAX_ERROR_GROUPS,
        false,
        inc_from,
        inc_to,
        OutputEncoding::Objects,
    );
    let (b_val, b_cov, b_reasons, b_trunc, _) = exec_local_errors_top(
        ctx,
        service,
        Some(against),
        MAX_ERROR_GROUPS,
        false,
        inc_from,
        inc_to,
        OutputEncoding::Objects,
    );
    reasons.extend(b_reasons);
    let coverage = if a_cov == Coverage::Unavailable && b_cov == Coverage::Unavailable {
        Coverage::Unavailable
    } else if a_cov == Coverage::Partial || b_cov == Coverage::Partial {
        Coverage::Partial
    } else {
        Coverage::Complete
    };

    let to_map = |val: &Value| -> BTreeMap<String, i64> {
        let mut m = BTreeMap::new();
        if let Some(arr) = val.get("groups").and_then(Value::as_array) {
            for item in arr {
                if let (Some(g), Some(c)) = (
                    item.get("group").and_then(Value::as_str),
                    item.get("count").and_then(Value::as_i64),
                ) {
                    m.insert(g.to_owned(), c);
                }
            }
        }
        m
    };
    let map_a = to_map(&a_val);
    let map_b = to_map(&b_val);
    let mut keys: BTreeSet<String> = map_a.keys().cloned().collect();
    keys.extend(map_b.keys().cloned());

    let mut deltas: Vec<(String, i64, i64, i64)> = keys
        .into_iter()
        .map(|g| {
            let ca = *map_a.get(&g).unwrap_or(&0);
            let cb = *map_b.get(&g).unwrap_or(&0);
            (g, ca, cb, ca - cb)
        })
        .collect();
    deltas.sort_by(|x, y| y.3.cmp(&x.3).then_with(|| x.0.cmp(&y.0)));
    let items: Vec<Value> = deltas
        .into_iter()
        .take(limit)
        .map(|(g, ca, cb, diff)| {
            json!({
                "group": g,
                "release_count": ca,
                "against_count": cb,
                "delta": diff,
                "new_in_release": cb == 0 && ca > 0,
            })
        })
        .collect();

    (
        json!({
            "release": release,
            "against": against,
            "groups": items,
        }),
        coverage,
        reasons,
        a_trunc || b_trunc,
        None,
    )
}

/// The `limit` longest spans of a stream of any length. Of two equally long
/// spans, the one seen first ranks higher.
struct Slowest {
    limit: usize,
    spans: Vec<(u64, Value)>,
    /// Set once `limit` spans are known to last at least this long.
    floor: Option<u64>,
    dropped: bool,
}

impl Slowest {
    fn new(limit: usize) -> Self {
        Self {
            limit,
            spans: Vec::new(),
            floor: None,
            dropped: false,
        }
    }

    fn offer(&mut self, duration_ms: u64, span: impl FnOnce() -> Value) {
        if self.limit == 0 || self.floor.is_some_and(|floor| duration_ms <= floor) {
            self.dropped = true;
            return;
        }
        self.spans.push((duration_ms, span()));
        if self.spans.len() >= self.limit.saturating_mul(2).max(64) {
            self.keep_longest();
        }
    }

    fn keep_longest(&mut self) {
        self.spans.sort_by_key(|span| std::cmp::Reverse(span.0));
        self.dropped |= self.spans.len() > self.limit;
        self.spans.truncate(self.limit);
        if self.spans.len() == self.limit {
            self.floor = self.spans.last().map(|span| span.0);
        }
    }

    /// The spans, and whether others were left out.
    fn finish(mut self) -> (Vec<Value>, bool) {
        self.keep_longest();
        let spans = self.spans.into_iter().map(|(_, span)| span).collect();
        (spans, self.dropped)
    }
}

fn exec_local_slow_top(
    ctx: &QueryContext,
    service: Option<&str>,
    threshold_ms: u64,
    limit: usize,
    inc_from: u64,
    inc_to: u64,
    encoding: OutputEncoding,
) -> LocalExecTuple {
    let (dirs, mut reasons) = resolve_trace_dirs(ctx);
    if dirs.is_empty() {
        return (
            json!({ "spans": [], "threshold_ms": threshold_ms }),
            Coverage::Unavailable,
            reasons,
            false,
            None,
        );
    }
    let spec = range_spec(service, inc_from, inc_to);
    let mut slow = Slowest::new(limit);
    // Once enough long spans are known, only longer ones need decoding.
    let least = Least::new(threshold_ms as f64);
    let need = if threshold_ms > 0 {
        Need::AtLeast("duration_ms", &least)
    } else {
        // A span without a duration counts as 0 ms.
        Need::Text(SPAN_TEXT)
    };
    let mut coverage = Coverage::Complete;
    let pace = ctx.pacer();
    for dir in &dirs {
        let report = visit_dir(dir, &spec, need, &pace, |row| {
            let Some(meta) = row.fields.get("otel.span") else {
                return;
            };
            let dur_f = meta
                .get("duration_ms")
                .and_then(Value::as_f64)
                .unwrap_or(0.0);
            let dur = dur_f.max(0.0) as u64;
            if dur < threshold_ms {
                return;
            }
            slow.offer(dur, || {
                json!({
                    "trace_id": row.trace_id,
                    "service": row.service,
                    "span": sanitize_untrusted_text(&row.msg, 256),
                    "duration_ms": dur,
                    "ts_ms": row.ts_ms,
                    "status": meta.get("status").and_then(Value::as_str).unwrap_or("unset"),
                })
            });
            // Skipped spans are not counted, so first know that some are left out.
            if slow.dropped
                && let Some(floor) = slow.floor
            {
                least.set((threshold_ms as f64).max(floor as f64));
            }
        });
        match report {
            Ok(rep) => apply_report_gaps(&rep, &mut coverage, &mut reasons),
            Err(e) => {
                coverage = Coverage::Partial;
                reasons.push(format!("slow_scan_error:{}:{e}", dir.display()));
            }
        }
    }
    let (items, truncated) = slow.finish();
    let data = if encoding == OutputEncoding::Rows {
        to_columnar_rows(
            &[
                "trace_id",
                "service",
                "span",
                "duration_ms",
                "ts_ms",
                "status",
            ],
            &items,
        )
    } else {
        json!({ "threshold_ms": threshold_ms, "spans": items })
    };
    (data, coverage, reasons, truncated, None)
}

fn exec_local_slow_show(
    ctx: &QueryContext,
    trace_id: &str,
    inc_from: u64,
    inc_to: u64,
) -> Result<LocalExecTuple> {
    let (mut val, cov, reasons, trunc, auth) = exec_local_trace(ctx, trace_id, inc_from, inc_to)?;
    if let Some(spans) = val.get("spans").and_then(Value::as_array) {
        let mut by_dur: Vec<Value> = spans.clone();
        by_dur.sort_by(|a, b| {
            let da = a.get("duration_ms").and_then(Value::as_u64).unwrap_or(0);
            let db = b.get("duration_ms").and_then(Value::as_u64).unwrap_or(0);
            db.cmp(&da)
        });
        if let Some(obj) = val.as_object_mut() {
            obj.insert(
                "slowest_spans".into(),
                Value::Array(by_dur.into_iter().take(10).collect()),
            );
        }
    }
    Ok((val, cov, reasons, trunc, auth))
}

fn exec_local_perf_compare(
    ctx: &QueryContext,
    service: &str,
    release: &str,
    against: &str,
    min_samples: u64,
    inc_from: u64,
    inc_to: u64,
) -> LocalExecTuple {
    let red = perf::read(ctx, service, [release, against], inc_from, inc_to);
    let (dirs, mut reasons) = if red.is_none() {
        resolve_trace_dirs(ctx)
    } else {
        (vec![], vec![])
    };
    let (groups, group_coverage, _, group_truncated, _) =
        exec_local_errors_compare(ctx, Some(service), release, against, 20, inc_from, inc_to);
    let mut incomparable_reasons = Vec::new();
    if red.is_none() && dirs.is_empty() {
        incomparable_reasons.push("missing_trace_streams".to_owned());
    }
    if release == against
        || [release, against]
            .iter()
            .any(|v| matches!(*v, "unknown" | "__other__"))
    {
        incomparable_reasons.push("invalid_release_dimension".into());
    }
    let mut operations = [BTreeSet::new(), BTreeSet::new()];
    let mut unkept = false;
    let mut add_operation = |side: usize, name: &str| {
        let names: &mut BTreeSet<String> = &mut operations[side];
        if names.contains(name) {
        } else if names.len() < MAX_COMPARED_OPERATIONS {
            names.insert(name.to_owned());
        } else {
            unkept = true;
        }
    };
    let spec = range_spec(Some(service), inc_from, inc_to);

    let mut target_hist = ExpHistogram::default();
    let mut baseline_hist = ExpHistogram::default();
    let mut target_count = 0i64;
    let mut baseline_count = 0i64;
    let mut target_errors = 0i64;
    let mut baseline_errors = 0i64;
    let mut coverage = if dirs.is_empty() {
        Coverage::Unavailable
    } else {
        Coverage::Complete
    };

    let pace = ctx.pacer();
    for dir in &dirs {
        let report = visit_dir(dir, &spec, Need::Text(SPAN_TEXT), &pace, |row| {
            let Some(meta) = row.fields.get("otel.span") else {
                return;
            };
            let Some(ver) = release_of(row) else {
                return;
            };
            let Some(dur) = meta
                .get("duration_ms")
                .and_then(Value::as_f64)
                .filter(|v| *v >= 0.)
            else {
                return;
            };
            let is_err = meta.get("status").and_then(Value::as_str) == Some("error")
                || row.level >= Severity::Error;
            if ver == release {
                add_operation(0, &row.msg);
                target_count += 1;
                if is_err {
                    target_errors += 1;
                }
                target_hist.record(dur);
            } else if ver == against {
                add_operation(1, &row.msg);
                baseline_count += 1;
                if is_err {
                    baseline_errors += 1;
                }
                baseline_hist.record(dur);
            }
        });
        match report {
            Ok(rep) => apply_report_gaps(&rep, &mut coverage, &mut reasons),
            Err(e) => {
                coverage = Coverage::Partial;
                reasons.push(format!("perf_compare_error:{}:{e}", dir.display()));
            }
        }
    }

    if unkept {
        coverage = Coverage::Partial;
        incomparable_reasons.push("truncated_population".into());
    }

    if let Some(r) = &red {
        coverage = r.coverage;
        incomparable_reasons.extend(r.reasons.iter().cloned());
        [target_count, baseline_count] = r.sides.each_ref().map(|p| {
            p.hist
                .as_ref()
                .map_or(0, |h| i64::try_from(h.count).unwrap_or(i64::MAX))
        });
        [target_errors, baseline_errors] = r
            .sides
            .each_ref()
            .map(|p| i64::try_from(p.errors).unwrap_or(i64::MAX));
    } else if operations[0] != operations[1] {
        incomparable_reasons.push("traffic_population_mismatch".into());
    }
    let quantiles = |q: f64| {
        if let Some(r) = &red {
            r.sides
                .each_ref()
                .map(|p| p.hist.as_ref()?.quantile(q).map(|s| s * 1000.))
        } else {
            [target_hist.quantile(q), baseline_hist.quantile(q)]
        }
    };

    let min_req = i64::try_from(min_samples).unwrap_or(i64::MAX).max(1);
    if coverage != Coverage::Complete {
        incomparable_reasons.push("incomplete_population".into());
    }
    if target_count < min_req {
        incomparable_reasons.push(format!(
            "insufficient_samples_release:{target_count}<{min_samples}"
        ));
    }
    if baseline_count < min_req {
        incomparable_reasons.push(format!(
            "insufficient_samples_against:{baseline_count}<{min_samples}"
        ));
    }
    let comparable = incomparable_reasons.is_empty();

    (
        json!({
            "service": service,
            "release": release,
            "against": against,
            "comparable": comparable,
            "population":if red.is_some(){"pre_drop_red"}else{"retained_spans"},
            "error_groups":groups["groups"],
            "error_group_coverage":group_coverage,
            "error_groups_truncated":group_truncated,
            "incomparable_reasons": incomparable_reasons,
            "samples": [target_count, baseline_count],
            "errors": [target_errors, baseline_errors],
            "error_ratio": [
                if target_count > 0 { target_errors as f64 / target_count as f64 } else { 0.0 },
                if baseline_count > 0 { baseline_errors as f64 / baseline_count as f64 } else { 0.0 },
            ],
            "p50_ms": quantiles(0.50),
            "p95_ms": quantiles(0.95),
            "p99_ms": quantiles(0.99),
        }),
        coverage,
        reasons,
        group_truncated,
        None,
    )
}

fn keep_newest_episodes(by_key: &mut BTreeMap<String, (u64, bool, Value)>) {
    let mut times: Vec<u64> = by_key.values().map(|episode| episode.0).collect();
    times.sort_unstable_by(|a, b| b.cmp(a));
    let Some(&oldest) = times.get(MAX_EPISODES - 1) else {
        return;
    };
    // Several episodes can share the oldest time that is kept.
    let mut spare = times[..MAX_EPISODES]
        .iter()
        .filter(|&&ts| ts == oldest)
        .count();
    by_key.retain(|_, episode| match episode.0.cmp(&oldest) {
        std::cmp::Ordering::Less => false,
        std::cmp::Ordering::Greater => true,
        std::cmp::Ordering::Equal => {
            let keep = spare > 0;
            spare = spare.saturating_sub(1);
            keep
        }
    });
}

fn exec_local_episodes(
    ctx: &QueryContext,
    service: Option<&str>,
    open_only: bool,
    inc_from: u64,
    inc_to: u64,
) -> LocalExecTuple {
    let (dirs, mut reasons) = resolve_log_dirs(ctx);
    if dirs.is_empty() {
        return (
            json!({ "episodes": [] }),
            Coverage::Unavailable,
            reasons,
            false,
            None,
        );
    }
    let spec = QuerySpec {
        min_level: Some(Severity::Error),
        ..range_spec(service, inc_from, inc_to)
    };
    // Resolved episodes stay here until the end, so that an older record seen
    // later cannot open one again.
    let mut by_key: BTreeMap<String, (u64, bool, Value)> = BTreeMap::new();
    let mut unkept = false;
    let mut coverage = Coverage::Complete;
    let pace = ctx.pacer();
    for dir in &dirs {
        let report = visit_dir(dir, &spec, Need::Nothing, &pace, |row| {
            let key = row
                .fields
                .get("vela.episode_key")
                .and_then(Value::as_str)
                .or_else(|| error_group(row))
                .unwrap_or(&row.service);
            if by_key.get(key).is_some_and(|seen| seen.0 > row.ts_ms) {
                return;
            }
            let state = row
                .fields
                .get("vela.episode.state")
                .and_then(Value::as_str)
                .unwrap_or("firing");
            by_key.insert(
                key.to_owned(),
                (
                    row.ts_ms,
                    state == "resolved",
                    json!({
                        "episode_key": key,
                        "service": row.service,
                        "state": state,
                        "severity": row.level.as_str(),
                        "updated_ms": row.ts_ms,
                        "summary": sanitize_untrusted_text(&row.msg, 256),
                    }),
                ),
            );
            if by_key.len() >= 2 * MAX_EPISODES {
                unkept = true;
                keep_newest_episodes(&mut by_key);
            }
        });
        match report {
            Ok(rep) => apply_report_gaps(&rep, &mut coverage, &mut reasons),
            Err(e) => {
                coverage = Coverage::Partial;
                reasons.push(format!("episodes_scan_error:{}:{e}", dir.display()));
            }
        }
    }
    if by_key.len() > MAX_EPISODES {
        unkept = true;
        keep_newest_episodes(&mut by_key);
    }
    if unkept {
        coverage = Coverage::Partial;
        reasons.push("episode_cap_exceeded".into());
    }
    let episodes: Vec<Value> = by_key
        .into_values()
        .filter(|(_, resolved, _)| !(open_only && *resolved))
        .map(|(_, _, episode)| episode)
        .collect();
    (
        json!({ "episodes": episodes }),
        coverage,
        reasons,
        false,
        None,
    )
}

// ---------------------------------------------------------------------------
// Bounded Incident Packet Assembly (for `vela_evidence` MCP tool & CLI)
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum EvidenceView {
    #[default]
    Summary,
    Diagnostic,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", tag = "kind")]
pub enum EvidenceSelector {
    ErrorGroup {
        group: String,
        #[serde(default)]
        service: Option<String>,
    },
    TraceId {
        trace_id: String,
    },
    EpisodeKey {
        episode_key: String,
        #[serde(default)]
        service: Option<String>,
    },
    EvidenceRef {
        evidence_ref: EvidenceRef,
    },
}

/// Assemble a deterministic, bounded (`<= max_bytes`, capped at 64 KiB)
/// AI incident packet with `telemetry_untrusted: true` and typed-only
/// `suggested_queries`.
pub fn assemble_evidence_packet(
    selector: &EvidenceSelector,
    range: TimeRange,
    view: EvidenceView,
    max_bytes: usize,
    ctx: &QueryContext,
) -> Result<Value> {
    let cap = max_bytes.clamp(512, HARD_EVIDENCE_MAX_BYTES);
    let (op, typed_suggested) = match selector {
        EvidenceSelector::ErrorGroup { group, service } => (
            OperationV1::ErrorsShow {
                group: group.clone(),
                service: service.clone(),
            },
            vec![SuggestedQueryRef {
                op: "errors.show".into(),
                target: Some(ctx.node_id.clone()),
                service: service.clone(),
                error_group: Some(group.clone()),
                trace_id: None,
                episode_key: None,
                from: None,
                to: None,
            }],
        ),
        EvidenceSelector::TraceId { trace_id } => (
            OperationV1::Trace {
                cursor: None,
                trace_id: trace_id.clone(),
            },
            vec![SuggestedQueryRef {
                op: "trace".into(),
                target: Some(ctx.node_id.clone()),
                service: None,
                error_group: None,
                trace_id: Some(trace_id.clone()),
                episode_key: None,
                from: None,
                to: None,
            }],
        ),
        EvidenceSelector::EpisodeKey {
            episode_key,
            service,
        } => (
            OperationV1::Episodes {
                service: service.clone(),
                open_only: false,
            },
            vec![SuggestedQueryRef {
                op: "episodes".into(),
                target: Some(ctx.node_id.clone()),
                service: service.clone(),
                error_group: None,
                trace_id: None,
                episode_key: Some(episode_key.clone()),
                from: None,
                to: None,
            }],
        ),
        EvidenceSelector::EvidenceRef { evidence_ref } => {
            evidence_ref
                .validate()
                .map_err(|e| anyhow::anyhow!("{e}"))?;
            let op = if let Some(tid) = &evidence_ref.trace_id {
                OperationV1::Trace {
                    cursor: None,
                    trace_id: tid.clone(),
                }
            } else {
                OperationV1::Logs {
                    service: Some(evidence_ref.service.clone()),
                    level: Some(Severity::Error),
                    contains: None,
                    filter: None,
                }
            };
            (
                op,
                vec![SuggestedQueryRef {
                    op: "status".into(),
                    target: Some(evidence_ref.machine.clone()),
                    service: Some(evidence_ref.service.clone()),
                    error_group: None,
                    trace_id: evidence_ref.trace_id.clone(),
                    episode_key: None,
                    from: Some(evidence_ref.from.clone()),
                    to: Some(evidence_ref.to.clone()),
                }],
            )
        }
    };

    let q = QueryV1 {
        v: PROTOCOL_VERSION,
        operation: op,
        targets: TargetSelector::Local,
        range,
        depth: match view {
            EvidenceView::Summary => vela_core::protocol::QueryDepth::Summary,
            EvidenceView::Diagnostic => vela_core::protocol::QueryDepth::Evidence,
        },
        budget: QueryBudget {
            max_bytes: cap as u32,
            ..QueryBudget::default()
        },
        encoding: OutputEncoding::Objects,
    };

    let res = execute(&q, ctx)?;
    let mut packet = json!({
        "kind": "incident_packet",
        "view": view,
        "coverage": res.coverage,
        "resolution": res.resolution,
        "as_of_ms": res.as_of_ms,
        "truncated": res.truncated,
        "telemetry_untrusted": true,
        "scope": res.scope,
        "reasons": res.reasons,
        "evidence": res.data,
        "suggested_queries": typed_suggested,
    });

    if serde_json::to_vec(&packet).map_or(usize::MAX, |b| b.len()) > cap
        && let Some(obj) = packet.as_object_mut()
    {
        obj.insert("truncated".into(), Value::Bool(true));
        obj.insert(
            "evidence".into(),
            json!({ "omitted_reason": "packet_byte_cap_exceeded", "cap_bytes": cap }),
        );
    }
    Ok(packet)
}

#[cfg(test)]
mod tests {
    use super::*;
    use vela_core::protocol::{OutputEncoding, QueryDepth};
    use vela_fs::{LogFsStore, Policy};

    fn make_temp_dir(label: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!(
            "vela-query-test-{label}-{}-{}",
            std::process::id(),
            vela_fs::now_epoch_ms()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    #[test]
    fn local_query_status_errors_slow_and_perf_compare_work_offline() {
        let root = make_temp_dir("offline");
        let log_dir = root.join("logs/api");
        let trace_dir = root.join("traces/api");
        std::fs::create_dir_all(&log_dir).unwrap();
        std::fs::create_dir_all(&trace_dir).unwrap();

        let mut lw = LogFsStore::open(&log_dir, Some(Policy::default())).unwrap();
        lw.write_legacy_row(&Row {
            ts_ms: 1_700_000_001_000,
            id: None,
            level: Severity::Error,
            service: "api".into(),
            code: Some("E_DB".into()),
            trace_id: Some("0123456789abcdef0123456789abcdef".into()),
            msg: "db timeout token=secret123".into(),
            vela_service_id: None,
            fields: BTreeMap::from([
                ("vela.error.group".into(), json!("v1:deadbeef01234567")),
                ("vela.error.is_failure".into(), json!(true)),
                ("service.version".into(), json!("r2")),
            ]),
        })
        .unwrap();
        drop(lw);

        let mut tw = LogFsStore::open(&trace_dir, Some(Policy::default())).unwrap();
        tw.write_legacy_row(&Row {
            ts_ms: 1_700_000_001_000,
            id: None,
            level: Severity::Error,
            service: "api".into(),
            code: None,
            trace_id: Some("0123456789abcdef0123456789abcdef".into()),
            msg: "GET /checkout".into(),
            vela_service_id: None,
            fields: BTreeMap::from([
                ("span_id".into(), json!("1111111111111111")),
                ("service.version".into(), json!("r2")),
                (
                    "otel.span".into(),
                    json!({ "duration_ms": 1450.0, "status": "error" }),
                ),
            ]),
        })
        .unwrap();
        drop(tw);

        let ctx = QueryContext {
            node_id: "node-a".into(),
            data_dir: Some(root.clone()),
            ..QueryContext::default()
        };
        let range = TimeRange {
            from_ms: 1_700_000_000_000,
            to_ms: 1_700_000_010_000,
        };

        let status_res = execute(
            &QueryV1 {
                v: 1,
                operation: OperationV1::Status {
                    service: Some("api".into()),
                },
                targets: TargetSelector::Local,
                range,
                depth: QueryDepth::Summary,
                budget: QueryBudget::default(),
                encoding: OutputEncoding::Objects,
            },
            &ctx,
        )
        .unwrap();
        assert_eq!(status_res.coverage, Coverage::Complete);
        assert!(status_res.telemetry_untrusted);
        assert_eq!(status_res.data["services"][0]["state"], "degraded");

        let err_res = execute(
            &QueryV1 {
                v: 1,
                operation: OperationV1::ErrorsTop {
                    service: Some("api".into()),
                    release: None,
                    limit: 5,
                    include_handled: false,
                },
                targets: TargetSelector::Local,
                range,
                depth: QueryDepth::Summary,
                budget: QueryBudget::default(),
                encoding: OutputEncoding::Objects,
            },
            &ctx,
        )
        .unwrap();
        assert_eq!(err_res.data["groups"][0]["group"], "v1:deadbeef01234567");
        assert!(!err_res.data.to_string().contains("secret123"));

        let slow_res = execute(
            &QueryV1 {
                v: 1,
                operation: OperationV1::SlowTop {
                    service: Some("api".into()),
                    threshold_ms: 1_000,
                    limit: 5,
                },
                targets: TargetSelector::Local,
                range,
                depth: QueryDepth::Summary,
                budget: QueryBudget::default(),
                encoding: OutputEncoding::Objects,
            },
            &ctx,
        )
        .unwrap();
        assert_eq!(slow_res.data["spans"][0]["duration_ms"], 1450);

        let cmp_res = execute(
            &QueryV1 {
                v: 1,
                operation: OperationV1::PerfCompare {
                    service: "api".into(),
                    release: "r2".into(),
                    against: "r1".into(),
                    min_samples: 30,
                },
                targets: TargetSelector::Local,
                range,
                depth: QueryDepth::Summary,
                budget: QueryBudget::default(),
                encoding: OutputEncoding::Objects,
            },
            &ctx,
        )
        .unwrap();
        assert_eq!(cmp_res.data["comparable"], false);

        let packet = assemble_evidence_packet(
            &EvidenceSelector::ErrorGroup {
                group: "v1:deadbeef01234567".into(),
                service: Some("api".into()),
            },
            range,
            EvidenceView::Summary,
            8_192,
            &ctx,
        )
        .unwrap();
        assert_eq!(packet["telemetry_untrusted"], true);
        assert_eq!(packet["evidence"]["count"], 1);
        assert!(!packet.to_string().contains("secret123"));

        let _ = std::fs::remove_dir_all(&root);
    }

    /// The interesting records are the oldest of more than any row limit.
    #[test]
    fn rankings_and_counts_see_the_whole_range() {
        const RECORDS: u64 = 20_000;
        let root = make_temp_dir("whole-range");
        let start = vela_fs::now_epoch_ms() - 60_000;
        let policy = Policy {
            segment_bytes: 1024 * 1024,
            ..Policy::default()
        };
        let mut logs = LogFsStore::open(root.join("logs/api"), Some(policy.clone())).unwrap();
        let mut traces = LogFsStore::open(root.join("traces/api"), Some(policy)).unwrap();
        for number in 0..RECORDS {
            let mut row = Row {
                ts_ms: start + number,
                id: None,
                level: Severity::Error,
                service: "api".into(),
                code: None,
                trace_id: Some(format!("{number:032x}")),
                msg: "GET /checkout".into(),
                vela_service_id: None,
                fields: BTreeMap::new(),
            };
            let (group, episode) = if number < 3 {
                ("v1:old", "old")
            } else {
                ("v1:new", "new")
            };
            row.fields.insert("vela.error.group".into(), json!(group));
            if number == 1 || number == RECORDS - 1 {
                row.fields.insert("vela.episode_key".into(), json!(episode));
            }
            logs.write_legacy_row(&row).unwrap();
            let release = if number < 100 { "r1" } else { "r2" };
            let duration_ms = if number < 3 {
                5_000 - number
            } else {
                10 + number % 2_000
            };
            row.fields = BTreeMap::from([
                ("service.version".into(), json!(release)),
                (
                    "otel.span".into(),
                    json!({ "duration_ms": duration_ms, "status": "ok" }),
                ),
            ]);
            traces.write_legacy_row(&row).unwrap();
        }
        drop((logs, traces));
        let ctx = QueryContext {
            data_dir: Some(root.clone()),
            ..QueryContext::default()
        };
        let (from, to) = (start, start + RECORDS);
        let objects = OutputEncoding::Objects;

        for threshold in [0, 1_000, 4_999] {
            let (data, coverage, reasons, truncated, _) =
                exec_local_slow_top(&ctx, Some("api"), threshold, 2, from, to, objects);
            assert_eq!((coverage, reasons), (Coverage::Complete, vec![]));
            assert_eq!(data["spans"][0]["duration_ms"], 5_000, "{threshold}");
            assert_eq!(data["spans"][1]["duration_ms"], 4_999, "{threshold}");
            assert_eq!(truncated, threshold < 4_999);
        }
        // 103 spans last this long.
        for (limit, left_out) in [(102, true), (103, false), (500, false)] {
            let (data, _, _, truncated, _) =
                exec_local_slow_top(&ctx, None, 2_000, limit, from, to, objects);
            assert_eq!(data["spans"].as_array().unwrap().len(), limit.min(103));
            assert_eq!(truncated, left_out, "{limit}");
        }

        let (data, coverage, ..) =
            exec_local_errors_top(&ctx, None, None, 5, false, from, to, objects);
        assert_eq!(coverage, Coverage::Complete);
        assert_eq!(data["groups"][0]["count"], RECORDS - 3);
        assert_eq!(data["groups"][1]["group"], "v1:old");
        assert_eq!(data["groups"][1]["count"], 3);

        let (data, coverage, ..) = exec_local_errors_show(&ctx, "v1:old", None, from, to);
        assert_eq!(coverage, Coverage::Complete);
        assert_eq!(data["count"], 3);
        assert_eq!(data["first_observed_ms"], start);
        assert_eq!(data["trace_id"], format!("{:032x}", 0));
        assert_eq!(data["representative"]["ts_ms"], start + 2);

        let (data, ..) = exec_local_status(&ctx, Some("api"), from, to, to, objects);
        let status = &data["services"][0];
        assert_eq!(status["coverage"], "complete");
        assert_eq!(status["red"]["requests"], 2 * RECORDS - 2);
        assert_eq!(status["release"], "r2");

        let (data, coverage, ..) = exec_local_perf_compare(&ctx, "api", "r2", "r1", 30, from, to);
        assert_eq!(coverage, Coverage::Complete);
        assert_eq!(data["samples"], json!([RECORDS - 100, 100]));

        let (data, coverage, ..) = exec_local_episodes(&ctx, None, false, from, to);
        assert_eq!(coverage, Coverage::Complete);
        assert!(data.to_string().contains(r#""episode_key":"old""#));
        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn episodes_keep_the_newest_and_stay_resolved() {
        for at_once in [1, 4, 5, 3_000] {
            let mut by_key: BTreeMap<String, _> = (0..MAX_EPISODES + 10)
                .map(|n| {
                    (
                        format!("{n:05}"),
                        ((n / at_once) as u64, false, Value::Null),
                    )
                })
                .collect();
            keep_newest_episodes(&mut by_key);
            assert_eq!(by_key.len(), MAX_EPISODES, "{at_once}");
            assert_eq!(by_key.contains_key("00005"), at_once == 3_000, "{at_once}");
        }

        let root = make_temp_dir("episodes");
        let mut logs = LogFsStore::open(root.join("logs/api"), Some(Policy::default())).unwrap();
        let start = vela_fs::now_epoch_ms() - 1_000;
        // The resolving record arrives before an older one that fired.
        for (ts_ms, state) in [(start + 2, "resolved"), (start + 1, "firing")] {
            logs.write_legacy_row(&Row {
                ts_ms,
                id: None,
                level: Severity::Error,
                service: "api".into(),
                code: None,
                trace_id: None,
                msg: "db down".into(),
                vela_service_id: None,
                fields: BTreeMap::from([
                    ("vela.episode_key".into(), json!("db")),
                    ("vela.episode.state".into(), json!(state)),
                ]),
            })
            .unwrap();
        }
        drop(logs);
        let ctx = QueryContext {
            data_dir: Some(root.clone()),
            ..QueryContext::default()
        };
        for (open_only, expected) in [(true, 0), (false, 1)] {
            let (data, ..) = exec_local_episodes(&ctx, None, open_only, start, start + 10);
            assert_eq!(data["episodes"].as_array().unwrap().len(), expected);
        }
        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn federated_merge_matches_single_partition_query_when_complete() {
        let root_a = make_temp_dir("fed-a");
        let root_b = make_temp_dir("fed-b");
        let root_all = make_temp_dir("fed-all");
        for r in [&root_a, &root_b, &root_all] {
            std::fs::create_dir_all(r.join("logs/api")).unwrap();
        }
        let r1 = Row {
            ts_ms: 1_700_000_001_000,
            id: None,
            level: Severity::Error,
            service: "api".into(),
            code: None,
            trace_id: None,
            msg: "first".into(),
            vela_service_id: None,
            fields: BTreeMap::from([
                ("vela.error.group".into(), json!("v1:aaaaaaaaaaaaaaaa")),
                ("vela.error.is_failure".into(), json!(true)),
            ]),
        };
        let r2 = Row {
            ts_ms: 1_700_000_002_000,
            id: None,
            level: Severity::Error,
            service: "api".into(),
            code: None,
            trace_id: None,
            msg: "second".into(),
            vela_service_id: None,
            fields: BTreeMap::from([
                ("vela.error.group".into(), json!("v1:aaaaaaaaaaaaaaaa")),
                ("vela.error.is_failure".into(), json!(true)),
            ]),
        };

        LogFsStore::open(root_a.join("logs/api"), Some(Policy::default()))
            .unwrap()
            .write_legacy_row(&r1)
            .unwrap();
        LogFsStore::open(root_b.join("logs/api"), Some(Policy::default()))
            .unwrap()
            .write_legacy_row(&r2)
            .unwrap();
        let mut all_w =
            LogFsStore::open(root_all.join("logs/api"), Some(Policy::default())).unwrap();
        all_w.write_legacy_row(&r1).unwrap();
        all_w.write_legacy_row(&r2).unwrap();
        drop(all_w);

        let mut targets = TargetsConfig::default();
        targets.targets.insert(
            "node-a".into(),
            targets::TargetEntry {
                via: vec!["local".into()],
                data_dir: Some(root_a.clone()),
                services: vec!["api".into()],
            },
        );
        targets.targets.insert(
            "node-b".into(),
            targets::TargetEntry {
                via: vec!["local".into()],
                data_dir: Some(root_b.clone()),
                services: vec!["api".into()],
            },
        );
        targets
            .groups
            .insert("prod".into(), vec!["node-a".into(), "node-b".into()]);

        let range = TimeRange {
            from_ms: 1_700_000_000_000,
            to_ms: 1_700_000_010_000,
        };
        let fed_ctx = QueryContext {
            targets: Some(targets),
            ..QueryContext::default()
        };
        let fed_res = execute(
            &QueryV1 {
                v: 1,
                operation: OperationV1::ErrorsTop {
                    service: Some("api".into()),
                    release: None,
                    limit: 5,
                    include_handled: false,
                },
                targets: TargetSelector::Group {
                    name: "prod".into(),
                },
                range,
                depth: QueryDepth::Summary,
                budget: QueryBudget::default(),
                encoding: OutputEncoding::Objects,
            },
            &fed_ctx,
        )
        .unwrap();

        let single_ctx = QueryContext {
            data_dir: Some(root_all.clone()),
            ..QueryContext::default()
        };
        let single_res = execute(
            &QueryV1 {
                v: 1,
                operation: OperationV1::ErrorsTop {
                    service: Some("api".into()),
                    release: None,
                    limit: 5,
                    include_handled: false,
                },
                targets: TargetSelector::Local,
                range,
                depth: QueryDepth::Summary,
                budget: QueryBudget::default(),
                encoding: OutputEncoding::Objects,
            },
            &single_ctx,
        )
        .unwrap();

        assert_eq!(fed_res.coverage, Coverage::Complete);
        assert_eq!(fed_res.data["ranking_exact"], true);
        assert_eq!(
            fed_res.data["items"][0]["count_lo"],
            single_res.data["groups"][0]["count"]
        );

        for r in [&root_a, &root_b, &root_all] {
            let _ = std::fs::remove_dir_all(r);
        }
    }

    #[test]
    fn metrics_operation_evaluates_promql_instant_and_range_over_raw_store() {
        use std::sync::Arc;
        use vela_core::raw::{Kind, Sample, SampleValue, Series, Temporality};
        use vela_fs::raw::{Budget, Limits, Writer};

        let root = std::env::temp_dir().join(format!("vela-promql-op-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        std::fs::create_dir_all(&root).unwrap();

        let base_ms = 1_700_000_000_000_u64;
        let mut w = Writer::open(
            &root,
            vela_fs::EvidenceAccess::Private,
            Limits::default(),
            1,
        )
        .unwrap();
        let make_series = |mode: &str| {
            Arc::new(Series {
                service: "node".into(),
                resource: Arc::default(),
                resource_schema: "".into(),
                scope: "test".into(),
                scope_version: "1".into(),
                scope_schema: String::new(),
                scope_labels: BTreeMap::new(),
                name: "node_cpu_seconds_total".into(),
                unit: "s".into(),
                labels: BTreeMap::from([("mode".into(), json!(mode))]),
                kind: Kind::Sum {
                    temporality: Temporality::Cumulative,
                    monotonic: true,
                },
            })
        };
        let s_user = make_series("user");
        let s_idle = make_series("idle");
        let mut samples = Vec::new();
        // 5 samples every 15s: rate(user) = 1.0/s, rate(idle) = 2.0/s.
        for i in 0..=8_u64 {
            let ts_ms = base_ms + i * 15_000;
            let event_ns = ts_ms * 1_000_000;
            samples.push(Sample {
                series: Arc::clone(&s_user),
                start_ns: base_ms * 1_000_000,
                event_ns,
                received_ns: event_ns,
                explicit_time: true,
                flags: 0,
                value: SampleValue::Double(((i * 15) as f64).to_bits()),
            });
            samples.push(Sample {
                series: Arc::clone(&s_idle),
                start_ns: base_ms * 1_000_000,
                event_ns,
                received_ns: event_ns,
                explicit_time: true,
                flags: 0,
                value: SampleValue::Double(((i * 30) as f64).to_bits()),
            });
        }
        let budget = Budget {
            now_ns: (base_ms + 120_000) * 1_000_000,
            cutoff_ns: 1,
            peak: 64 << 20,
            cap: 64 << 20,
            max_services: 64,
        };
        w.append(samples.into_iter().map(Ok), vec![], budget)
            .unwrap();
        drop(w);

        let ctx = QueryContext {
            data_dir: Some(root.clone()),
            ..QueryContext::default()
        };

        // Instant query at inclusive to_ms = base_ms + 120_000 (range [from, to+1)).
        let at_ms = base_ms + 120_000;
        let instant_q = QueryV1 {
            v: 1,
            operation: OperationV1::Metrics {
                query: Some("sum by (mode) (rate(node_cpu_seconds_total[1m]))".into()),
                metric: None,
                service: None,
                step_ms: None,
            },
            targets: TargetSelector::Local,
            range: TimeRange {
                from_ms: at_ms,
                to_ms: at_ms + 1,
            },
            depth: QueryDepth::Summary,
            budget: QueryBudget::default(),
            encoding: OutputEncoding::Objects,
        };
        let instant_res = execute(&instant_q, &ctx).unwrap();
        assert_eq!(instant_res.coverage, Coverage::Complete, "{instant_res:?}");
        assert_eq!(instant_res.population, "raw_metrics");
        let steps = instant_res.data["steps"].as_array().unwrap();
        assert_eq!(steps.len(), 1);
        let rows = steps[0]["rows"].as_array().unwrap();
        assert_eq!(rows.len(), 2);
        let by_mode: BTreeMap<&str, f64> = rows
            .iter()
            .map(|r| {
                (
                    r["labels"]["mode"].as_str().unwrap(),
                    r["samples"][0]["value"].as_f64().unwrap(),
                )
            })
            .collect();
        assert!((by_mode["user"] - 1.0).abs() < 1e-6, "{by_mode:?}");
        assert!((by_mode["idle"] - 2.0).abs() < 1e-6, "{by_mode:?}");

        // Range query over [base_ms + 60_000, base_ms + 120_000] inclusive with step 30s -> 3 steps.
        let range_q = QueryV1 {
            v: 1,
            operation: OperationV1::Metrics {
                query: Some("sum by (mode) (rate(node_cpu_seconds_total[1m]))".into()),
                metric: None,
                service: None,
                step_ms: Some(30_000),
            },
            targets: TargetSelector::Local,
            range: TimeRange {
                from_ms: base_ms + 60_000,
                to_ms: base_ms + 120_000 + 1,
            },
            depth: QueryDepth::Summary,
            budget: QueryBudget::default(),
            encoding: OutputEncoding::Objects,
        };
        let range_res = execute(&range_q, &ctx).unwrap();
        assert_eq!(range_res.coverage, Coverage::Complete, "{range_res:?}");
        let range_steps = range_res.data["steps"].as_array().unwrap();
        assert_eq!(range_steps.len(), 3);
        for step in range_steps {
            assert_eq!(step["rows"].as_array().unwrap().len(), 2);
        }

        // Omitting `query` keeps the interval-summary listing behavior (`series` key).
        let list_q = QueryV1 {
            v: 1,
            operation: OperationV1::Metrics {
                query: None,
                metric: None,
                service: None,
                step_ms: None,
            },
            targets: TargetSelector::Local,
            range: TimeRange {
                from_ms: base_ms,
                to_ms: base_ms + 120_000,
            },
            depth: QueryDepth::Summary,
            budget: QueryBudget::default(),
            encoding: OutputEncoding::Objects,
        };
        let list_res = execute(&list_q, &ctx).unwrap();
        assert!(list_res.data.get("series").is_some(), "{list_res:?}");

        let _ = std::fs::remove_dir_all(&root);
    }
}
