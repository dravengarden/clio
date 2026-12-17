//! Execute a query under a captured frontier, and report honestly when the
//! frontier can no longer be reproduced.
//!
//! A capture runs the same replay path it hands to the caller: page 1 of a
//! capture and every later page read the identical committed records.
use super::{
    AggregateSpec, AlgebraicPartial, Coverage, OperationV1, PROTOCOL_VERSION, QueryContext,
    QuerySpec, QueryV1, Resolution, Result, ResultV1, Row, Scope, ScopeBasis, TargetSelector,
    Value, assertions, bail, federated_population_label, json, merge_log_suffix, query_hash,
    resolve_log_dirs, resolve_trace_dirs, sha256_digest,
};
use anyhow::ensure;
use std::path::{Path, PathBuf};
use vela_core::{
    Definition, LogRecord,
    assertion::decimal,
    protocol::{LogPartition, MergedLogs},
    snapshot::{
        AssertionFrontierV1, SEMANTIC_HASH_MISMATCH, SNAPSHOT_TOO_LARGE, SnapshotFrontierV1,
        SnapshotStatus, StreamFrontierV1, TargetFrontierV1, UNSUPPORTED_SNAPSHOT_OPERATION,
    },
};
use vela_fs::{FsError, compute::Position, frontier};

/// Marks an expiry reason while it travels through an operation's reasons.
const MARK: &str = "snapshot:";
const MAX_REASONS: usize = 16;

fn active(q: &QueryV1) -> bool {
    q.snapshot.is_some() || q.captures()
}

/// Verify `semantic_hash` once, against the caller's query before any rewrite.
/// `run` receives the hash to stamp, or `None` when snapshots are unused.
pub(super) fn guarded(
    original: &QueryV1,
    ctx: &QueryContext,
    run: impl FnOnce(Option<String>) -> Result<ResultV1<Value>>,
) -> Result<ResultV1<Value>> {
    if !active(original) {
        return run(None);
    }
    original.validate().map_err(|e| anyhow::anyhow!("{e}"))?;
    let semantic = original
        .semantic_hash(sha256_digest)
        .map_err(|e| anyhow::anyhow!("{e}"))?;
    let expected = original
        .snapshot
        .as_ref()
        .and_then(|s| s.semantic_hash.as_ref());
    if expected.is_none_or(|h| *h == semantic) {
        return run(Some(semantic));
    }
    let op = &original.operation;
    Ok(ResultV1 {
        v: PROTOCOL_VERSION,
        op: op.op_name().into(),
        query_hash: query_hash(original)?,
        coverage: Coverage::Unavailable,
        resolution: Resolution::L0,
        as_of_ms: vela_fs::now_epoch_ms(),
        population: federated_population_label(op).into(),
        truncated: false,
        telemetry_untrusted: true,
        authority: None,
        scope: Scope {
            basis: ScopeBasis::Explicit,
            expected: 1,
            answered: 0,
            missing: vec![ctx.node_id.clone()],
            targets: vec![],
        },
        reasons: vec!["snapshot_expired".into()],
        data: json!({}),
        next: None,
        semantic_hash: Some(semantic),
        snapshot: None,
        snapshot_status: Some(SnapshotStatus::SnapshotExpired),
        snapshot_reasons: vec![SEMANTIC_HASH_MISMATCH.into()],
    })
}

/// Name of the local store inside the frontier.
fn local_id<'a>(q: &QueryV1, ctx: &'a QueryContext) -> &'a str {
    if matches!(q.targets, TargetSelector::Local) {
        "local"
    } else {
        &ctx.node_id
    }
}
/// The captured frontier of the local store, when replaying.
pub(super) fn target<'a>(q: &'a QueryV1, ctx: &QueryContext) -> Option<&'a TargetFrontierV1> {
    q.snapshot.as_ref()?.target(local_id(q, ctx))
}
/// Captured assertion cut. `None` while replaying means the store did not
/// exist at capture time.
pub(super) fn assertion_frontier<'a>(
    q: &'a QueryV1,
    ctx: &QueryContext,
) -> Option<&'a AssertionFrontierV1> {
    target(q, ctx)?.assertions.as_ref()
}

fn stream_id(dir: &Path) -> String {
    let name = |p: Option<&Path>| {
        p.and_then(Path::file_name)
            .map(|s| s.to_string_lossy().into_owned())
            .unwrap_or_default()
    };
    let kind = if name(dir.parent()) == "traces" {
        "traces"
    } else {
        "logs"
    };
    format!("{kind}/{}", name(Some(dir)))
}
fn joins(op: &OperationV1) -> bool {
    matches!(op, OperationV1::Assertions(a) if a.mode == "anti_join" || a.joins())
}
/// Streams an operation reads: `(logs, traces)`.
fn reads(op: &OperationV1) -> (bool, bool) {
    match op {
        OperationV1::Records { .. } | OperationV1::Trace { .. } | OperationV1::Compare(_) => {
            (true, true)
        }
        OperationV1::Assertions(_) => (joins(op), joins(op)),
        _ => (true, false),
    }
}
fn dirs(ctx: &QueryContext, (logs, traces): (bool, bool)) -> Vec<(String, PathBuf)> {
    let mut out = vec![];
    if logs {
        out.extend(resolve_log_dirs(ctx).0);
    }
    if traces {
        out.extend(resolve_trace_dirs(ctx).0);
    }
    out.sort();
    out.dedup();
    out.into_iter().map(|d| (stream_id(&d), d)).collect()
}
fn artifact_root(ctx: &QueryContext) -> (&Path, String) {
    (
        assertions::root(ctx),
        ctx.tenant().unwrap_or_else(|| "default".into()),
    )
}
/// Canonical store identity shared by origins, assertions and frontiers.
pub(super) fn node_id(ctx: &QueryContext) -> Result<String> {
    let root = assertions::root(ctx);
    Ok(if root.is_dir() {
        vela_fs::assertions::node_id(root)?
    } else {
        ctx.node_id.clone()
    })
}

/// Refuse sources whose reads cannot be pinned to committed generations.
pub(super) fn admissible(ctx: &QueryContext, q: &QueryV1) -> Result<()> {
    if !active(q) {
        return Ok(());
    }
    let hub = ctx
        .auth
        .as_ref()
        .is_some_and(|a| a.hub().is_some() && a.tenant_bound())
        && !matches!(
            q.operation,
            OperationV1::Assertions(_) | OperationV1::Compare(_) | OperationV1::Plan { .. }
        );
    let external = ctx.sources.as_ref().is_some_and(|path| {
        vela_sources::SourcesConfig::load(path)
            .map_or(true, |c| c.sources.iter().any(|s| s.kind != "log_fs"))
    });
    ensure!(!hub && !external, UNSUPPORTED_SNAPSHOT_OPERATION);
    let mut ids: Vec<_> = dirs(ctx, reads(&q.operation))
        .into_iter()
        .map(|(id, _)| id)
        .collect();
    let total = ids.len();
    ids.sort();
    ids.dedup();
    // Two explicit directories with one name cannot be told apart later.
    ensure!(ids.len() == total, UNSUPPORTED_SNAPSHOT_OPERATION);
    Ok(())
}

pub(super) fn capture(
    ctx: &QueryContext,
    q: &QueryV1,
    semantic: Option<String>,
    artifacts: &[String],
) -> Result<SnapshotFrontierV1> {
    let now = vela_fs::now_epoch_ms();
    let streams = dirs(ctx, reads(&q.operation));
    ensure!(
        streams.len() <= vela_core::snapshot::MAX_SNAPSHOT_STREAMS,
        SNAPSHOT_TOO_LARGE
    );
    // Assertions refer to telemetry, so their cut is taken first. A record
    // newer than that cut can only lack an assertion, never gain a wrong one.
    let wants = match &q.operation {
        OperationV1::Assertions(_) => true,
        OperationV1::Compare(c) => {
            !c.assertion_keys.is_empty()
                || c.baseline.assertion_filter.is_some()
                || c.candidate.assertion_filter.is_some()
        }
        _ => false,
    };
    let root = assertions::root(ctx);
    let assertion = (wants && root.join("assertions-v1/CURRENT").exists())
        .then(|| vela_fs::assertions::Snapshot::open(root))
        .transpose()?
        .map(|s| s.frontier());
    let artifact = if wants || !artifacts.is_empty() {
        let (root, domain) = artifact_root(ctx);
        let mut ids = artifacts.to_vec();
        ids.sort();
        ids.dedup();
        let found = vela_fs::artifacts::frontier(root, &domain, &ids)?;
        if let Some((_, gone)) = &found {
            ensure!(gone.is_empty(), "artifact_not_found");
        }
        ensure!(
            found.is_some() || artifacts.is_empty(),
            "artifact_not_found"
        );
        found.map(|f| f.0)
    } else {
        None
    };
    let streams = streams
        .into_iter()
        .map(|(id, dir)| frontier::capture(&dir, id, q.range.from_ms, q.range.to_ms))
        .collect::<std::result::Result<Vec<_>, _>>()
        .map_err(|e| {
            if e.to_string().contains(SNAPSHOT_TOO_LARGE) {
                anyhow::anyhow!(SNAPSHOT_TOO_LARGE)
            } else {
                e.into()
            }
        })?;
    let out = seal(
        now,
        now,
        vec![TargetFrontierV1 {
            target_id: local_id(q, ctx).into(),
            node_id: node_id(ctx)?,
            streams,
            assertions: assertion,
            artifacts: artifact,
        }],
        semantic,
    )?;
    fits(q, &out)?;
    Ok(out)
}
fn seal(
    now: u64,
    as_of: u64,
    targets: Vec<TargetFrontierV1>,
    semantic: Option<String>,
) -> Result<SnapshotFrontierV1> {
    SnapshotFrontierV1::seal(now, as_of, targets, semantic, sha256_digest).map_err(|e| {
        if e.to_string().contains(SNAPSHOT_TOO_LARGE) {
            anyhow::anyhow!(SNAPSHOT_TOO_LARGE)
        } else {
            e.into()
        }
    })
}
fn fits(q: &QueryV1, frontier: &SnapshotFrontierV1) -> Result<()> {
    ensure!(
        frontier.encoded_len() < q.budget.max_bytes as usize,
        SNAPSHOT_TOO_LARGE
    );
    Ok(())
}

/// Visit the committed records of one stream, restricted to the frontier.
pub(super) fn scan(
    ctx: &QueryContext,
    q: &QueryV1,
    dir: &Path,
    visit: impl FnMut(&Position, &LogRecord, Option<&Definition>),
) -> std::result::Result<Vec<String>, FsError> {
    if q.snapshot.is_none() {
        return vela_fs::compute::visit_committed(dir, q.range.from_ms, false, &ctx.pacer(), visit);
    }
    let Some(stream) = stream(ctx, q, dir) else {
        return Ok(vec![]);
    };
    Ok(gaps(
        dir,
        &stream.stream_id,
        frontier::visit(dir, stream, q.range.from_ms, visit)?,
    ))
}
fn stream<'a>(ctx: &QueryContext, q: &'a QueryV1, dir: &Path) -> Option<&'a StreamFrontierV1> {
    let id = stream_id(dir);
    target(q, ctx)?.streams.iter().find(|s| s.stream_id == id)
}
fn gaps(dir: &Path, id: &str, expired: Vec<String>) -> Vec<String> {
    let mut out: Vec<String> = expired
        .into_iter()
        .map(|r| format!("{MARK}{id}:{r}"))
        .collect();
    if frontier::pull_gap(dir) {
        out.push(vela_fs::PULL_GAP_REASON.into());
    }
    out
}

/// `logs` under a frontier: the newest matching suffix, as the live path keeps.
pub(super) fn logs(ctx: &QueryContext, q: &QueryV1, spec: &QuerySpec) -> (MergedLogs, Vec<String>) {
    let (dirs, mut reasons) = resolve_log_dirs(ctx);
    let mut parts = Vec::new();
    let keep = spec.limit.max(1);
    for dir in &dirs {
        let id = stream_id(dir);
        let mut rows: Vec<Row> = Vec::new();
        let mut cut = None;
        let mut shrink = |rows: &mut Vec<Row>| {
            let merged = merge_log_suffix(
                vec![LogPartition {
                    node_id: String::new(),
                    stream_id: String::new(),
                    rows: std::mem::take(rows),
                    discard_max_ts: cut,
                }],
                keep,
                spec.max_bytes,
            );
            *rows = merged.rows;
            cut = merged.discard_max_ts;
        };
        let result = scan(ctx, q, dir, |_, rec, def| {
            let row = rec.to_row(def);
            if spec.matches(&row) {
                rows.push(row);
                if rows.len() >= keep.saturating_mul(2).max(64) {
                    shrink(&mut rows);
                }
            }
        });
        match result {
            Ok(v) => reasons.extend(v),
            Err(_) => reasons.push(format!("scan_error:{id}")),
        }
        shrink(&mut rows);
        parts.push(LogPartition {
            node_id: ctx.node_id.clone(),
            stream_id: id,
            rows,
            discard_max_ts: cut,
        });
    }
    let merged = merge_log_suffix(parts, keep, spec.max_bytes);
    (merged, reasons)
}
/// One stream's partial aggregate under a frontier.
pub(super) fn aggregate(
    ctx: &QueryContext,
    q: &QueryV1,
    dir: &Path,
    spec: &AggregateSpec,
) -> std::result::Result<Option<vela_fs::AggregateResult>, FsError> {
    let Some(stream) = stream(ctx, q, dir) else {
        return Ok(None);
    };
    let (mut out, expired) = frontier::aggregate(dir, stream, spec)?;
    out.reasons.extend(gaps(dir, &stream.stream_id, expired));
    if !out.reasons.is_empty() {
        out.coverage = Coverage::Partial;
    }
    Ok(Some(out))
}

/// Check every captured store that the operation itself did not fully read.
fn verify(ctx: &QueryContext, q: &QueryV1, captured: bool) -> Vec<String> {
    let mut out = vec![];
    let Some(t) = target(q, ctx) else {
        return vec!["target_missing".into()];
    };
    if let Some(s) = &q.snapshot {
        out.extend(
            s.targets
                .iter()
                .filter(|o| o.target_id != t.target_id)
                .map(|o| format!("target_not_selected:{}", o.target_id)),
        );
    }
    if !captured {
        if node_id(ctx).map_or(true, |id| id != t.node_id) {
            out.push("node_mismatch".into());
        }
        let op = &q.operation;
        let read = if matches!(
            op,
            OperationV1::Records { .. }
                | OperationV1::Trace { .. }
                | OperationV1::Logs { .. }
                | OperationV1::Aggregate { .. }
        ) {
            reads(op)
        } else {
            (false, false)
        };
        let dirs = dirs(ctx, (true, true));
        for s in &t.streams {
            let Some((_, dir)) = dirs.iter().find(|(id, _)| *id == s.stream_id) else {
                out.push(format!("{}:stream_missing", s.stream_id));
                continue;
            };
            if if s.stream_id.starts_with("logs/") {
                read.0
            } else {
                read.1
            } {
                continue;
            }
            match frontier::visit(dir, s, q.range.from_ms, |_, _, _| ()) {
                Ok(v) => out.extend(v.into_iter().map(|r| format!("{}:{r}", s.stream_id))),
                Err(_) => out.push(format!("{}:scan_error", s.stream_id)),
            }
        }
    }
    if let Some(a) = &t.assertions {
        match vela_fs::assertions::Snapshot::open(assertions::root(ctx)) {
            Err(_) => out.push("assertions:unavailable".into()),
            Ok(now) => {
                let now = now.frontier();
                let n = |s: &str| decimal(s).unwrap_or_default();
                if now.manifest_generation < a.manifest_generation {
                    out.push("assertions:rolled_back".into());
                } else if now.manifest_generation == a.manifest_generation
                    && now.manifest_sha256 != a.manifest_sha256
                    || n(&now.last_recorded_ns) < n(&a.last_recorded_ns)
                {
                    out.push("assertions:diverged".into());
                }
                if n(&now.pruned_through_ns) > n(&a.pruned_through_ns) {
                    out.push("assertions:retention_gap".into());
                }
            }
        }
    }
    if let Some(a) = &t.artifacts {
        let (root, domain) = artifact_root(ctx);
        match vela_fs::artifacts::frontier(root, &domain, &a.pinned_artifact_ids) {
            Ok(Some((now, gone))) => {
                if now.domain_key_fingerprint != a.domain_key_fingerprint {
                    out.push("artifacts:key_changed".into());
                }
                if now.manifest_generation < a.manifest_generation {
                    out.push("artifacts:rolled_back".into());
                } else if now.manifest_generation == a.manifest_generation
                    && now.manifest_sha256 != a.manifest_sha256
                {
                    out.push("artifacts:diverged".into());
                }
                if !gone.is_empty() {
                    out.push(format!("artifacts:pinned_missing:{}", gone.len()));
                }
            }
            _ => out.push("artifacts:unavailable".into()),
        }
    }
    out
}

/// Result fields of an executed snapshot query.
#[derive(Default)]
pub(super) struct Outcome {
    pub status: Option<SnapshotStatus>,
    pub reasons: Vec<String>,
    pub semantic: Option<String>,
    pub frontier: Option<SnapshotFrontierV1>,
}
impl Outcome {
    fn settle(mut self, mut expired: Vec<String>, reasons: &mut Vec<String>) -> Self {
        expired.sort();
        expired.dedup();
        if expired.len() > MAX_REASONS {
            let more = expired.len() - MAX_REASONS;
            expired.truncate(MAX_REASONS);
            expired.push(format!("more_reasons:{more}"));
        }
        self.status = Some(if expired.is_empty() {
            SnapshotStatus::Reproducible
        } else {
            reasons.push("snapshot_expired".into());
            SnapshotStatus::SnapshotExpired
        });
        self.reasons = expired;
        self
    }
}
/// Split expiry out of an operation's reasons and degrade its coverage.
pub(super) fn outcome(
    ctx: &QueryContext,
    q: &QueryV1,
    semantic: Option<String>,
    captured: Option<SnapshotFrontierV1>,
    reasons: &mut Vec<String>,
    coverage: &mut Coverage,
) -> Outcome {
    if q.snapshot.is_none() {
        return Outcome::default();
    }
    let mut expired = verify(ctx, q, captured.is_some());
    reasons.retain(|r| {
        let Some(r) = r.strip_prefix(MARK) else {
            return true;
        };
        expired.push(r.into());
        false
    });
    let out = Outcome {
        semantic,
        frontier: captured,
        ..Default::default()
    }
    .settle(expired, reasons);
    degrade(&out, coverage);
    out
}
fn degrade(out: &Outcome, coverage: &mut Coverage) {
    if out.status == Some(SnapshotStatus::SnapshotExpired) && *coverage != Coverage::Unavailable {
        *coverage = Coverage::Partial;
    }
}

/// The query one federated target receives. `None` when the frontier does not
/// contain the target: its live data must not enter a reproducible answer.
pub(super) fn leaf(q: &QueryV1, target: &str) -> Option<QueryV1> {
    let mut leaf = q.clone();
    if !active(q) {
        return Some(leaf);
    }
    leaf.targets = TargetSelector::Local;
    if let Some(s) = &q.snapshot {
        leaf.snapshot = Some(Box::new(s.slice(target, sha256_digest)?.ok()?));
    }
    Some(leaf)
}

/// Merge per-target outcomes at the coordinator. `failed` lists targets that
/// returned no usable result.
pub(super) fn federate(
    q: &QueryV1,
    leaves: &[(String, ResultV1<Value>)],
    failed: &[String],
    semantic: Option<String>,
    reasons: &mut Vec<String>,
    coverage: &mut Coverage,
) -> Result<Outcome> {
    if !active(q) {
        return Ok(Outcome::default());
    }
    let mut expired: Vec<String> = failed
        .iter()
        .map(|id| format!("{id}:target_unavailable"))
        .collect();
    if let Some(s) = &q.snapshot {
        expired.extend(
            s.targets
                .iter()
                .map(|t| &t.target_id)
                .filter(|id| !failed.contains(id) && !leaves.iter().any(|(l, _)| l == *id))
                .map(|id| format!("{id}:target_not_selected")),
        );
    }
    let mut targets = vec![];
    for (id, r) in leaves {
        match r.snapshot_status {
            Some(SnapshotStatus::Reproducible) => {}
            Some(SnapshotStatus::SnapshotExpired) => {
                expired.extend(r.snapshot_reasons.iter().map(|x| format!("{id}:{x}")));
            }
            None => expired.push(format!("{id}:snapshot_unsupported")),
        }
        if q.captures() {
            let found = r.snapshot.as_ref().and_then(|s| s.targets.first());
            if let Some(t) = found {
                let mut t = t.clone();
                t.target_id.clone_from(id);
                targets.push(t);
            } else {
                expired.push(format!("{id}:snapshot_missing"));
            }
        }
    }
    reasons.retain(|r| r != "snapshot_expired" && !r.ends_with(":snapshot_expired"));
    let frontier = if targets.is_empty() {
        None
    } else {
        let now = vela_fs::now_epoch_ms();
        let as_of = leaves.iter().map(|(_, r)| r.as_of_ms).min().unwrap_or(now);
        let f = seal(now, as_of, targets, semantic.clone())?;
        fits(q, &f)?;
        Some(f)
    };
    let out = Outcome {
        semantic,
        frontier,
        ..Default::default()
    }
    .settle(expired, reasons);
    degrade(&out, coverage);
    Ok(out)
}

/// Bound a result whose cursor must belong to the equivalent replay query,
/// then report the hash of the query that was actually asked.
pub(super) fn bind(
    q: &QueryV1,
    mut result: ResultV1<Value>,
    outcome: Outcome,
    finish: impl FnOnce(ResultV1<Value>) -> Result<ResultV1<Value>>,
) -> Result<ResultV1<Value>> {
    let asked = result.query_hash.clone();
    let capturing = outcome.frontier.is_some();
    if let Some(f) = &outcome.frontier {
        result.query_hash = query_hash(&q.replaying(f.clone()))?;
    }
    result.semantic_hash = outcome.semantic;
    result.snapshot = outcome.frontier.map(Box::new);
    result.snapshot_status = outcome.status;
    result.snapshot_reasons = outcome.reasons;
    let mut result = match finish(result) {
        Err(e)
            if capturing
                && (e.to_string().starts_with("byte budget") || e.to_string() == "byte_budget") =>
        {
            bail!(SNAPSHOT_TOO_LARGE)
        }
        other => other?,
    };
    result.query_hash = asked;
    Ok(result)
}

/// Verify one standalone frontier offline, without executing a query.
/// `from_ms` is the start of the captured query range.
pub fn verify_frontier(
    ctx: &QueryContext,
    frontier: &SnapshotFrontierV1,
    from_ms: u64,
) -> Result<Vec<String>> {
    frontier
        .validate(sha256_digest)
        .map_err(|e| anyhow::anyhow!("{e}"))?;
    let q = QueryV1 {
        snapshot: Some(Box::new(frontier.clone())),
        ..probe(vela_core::protocol::TimeRange {
            from_ms,
            to_ms: from_ms.saturating_add(1).max(1),
        })
    };
    let mut out = verify(ctx, &q, false);
    out.sort();
    out.dedup();
    Ok(out)
}
fn probe(range: vela_core::protocol::TimeRange) -> QueryV1 {
    QueryV1 {
        v: PROTOCOL_VERSION,
        // `plan` forces verification of every stream in the frontier.
        operation: OperationV1::Plan { plan: json!({}) },
        targets: TargetSelector::Local,
        range,
        depth: vela_core::protocol::QueryDepth::default(),
        budget: super::QueryBudget {
            max_bytes: vela_core::protocol::HARD_MAX_RESULT_BYTES,
            ..Default::default()
        },
        encoding: super::OutputEncoding::default(),
        tenant_id: None,
        capture_snapshot: None,
        snapshot: None,
    }
}
/// Capture every log and trace stream, the assertion store when present, and
/// the named artifacts, without executing a query.
pub fn capture_frontier(
    ctx: &QueryContext,
    range: vela_core::protocol::TimeRange,
    artifacts: &[String],
) -> Result<SnapshotFrontierV1> {
    range.validate().map_err(|e| anyhow::anyhow!("{e}"))?;
    let join = serde_json::from_value(json!({"op":"assertions","mode":"anti_join"}))?;
    let q = QueryV1 {
        operation: join,
        capture_snapshot: Some(true),
        ..probe(range)
    };
    admissible(ctx, &q)?;
    capture(ctx, &q, None, artifacts)
}

/// Fold one aggregate group into the algebraic form leaves exchange.
pub(super) fn partial(g: &vela_fs::AggregateGroup) -> AlgebraicPartial {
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{execute, targets::TargetsConfig};
    use std::{fs, sync::Arc};
    use vela_core::{LocalSink, assertion::Source};
    use vela_fs::{
        LogFsStore,
        assertions::{Limits, Owner},
        now_epoch_ms, pins,
    };
    const TRACE: &str = "123456789abcdef0123456789abcdef0";

    struct Fixture(PathBuf);
    impl Drop for Fixture {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }
    impl Fixture {
        fn new(label: &str) -> Self {
            let p = std::env::temp_dir().join(format!("vela-snap-{label}-{}", std::process::id()));
            let _ = fs::remove_dir_all(&p);
            fs::create_dir_all(&p).unwrap();
            fs::write(p.join("node-id"), format!("node-{label}")).unwrap();
            let f = Self(p);
            f.write(&[100, 200, 300]);
            f
        }
        fn write(&self, times: &[u64]) {
            let mut store = LogFsStore::open(self.0.join("logs/api"), None).unwrap();
            for &ms in times {
                let rec = LogRecord {
                    time_unix_nano: Some(ms * 1_000_000),
                    received_unix_nano: ms * 1_000_000,
                    trace_id: Some(TRACE.into()),
                    span_id: Some(format!("{ms:016x}")),
                    event_name: Some("otel.span".into()),
                    attributes: json!({"n":ms,"otel.span":{"projection":"full"}})
                        .as_object()
                        .unwrap()
                        .clone(),
                    ..Default::default()
                };
                store
                    .write(&rec, Some(&Arc::new(Definition::service("api"))))
                    .unwrap();
            }
            store.flush().unwrap();
        }
        fn seal(&self) {
            let mut store = LogFsStore::open(self.0.join("logs/api"), None).unwrap();
            assert!(store.rotate_now(now_epoch_ms()).unwrap());
        }
        fn context(&self) -> QueryContext {
            QueryContext {
                data_dir: Some(self.0.clone()),
                ..Default::default()
            }
        }
    }
    fn query(op: &Value) -> QueryV1 {
        serde_json::from_value(
            json!({"v":1,"operation":op,"budget":{"max_bytes":65536},"range":{"from_ms":1,"to_ms":1000}}),
        )
        .unwrap()
    }
    fn captured(mut q: QueryV1, ctx: &QueryContext) -> (ResultV1<Value>, QueryV1) {
        q.capture_snapshot = Some(true);
        let r = execute(&q, ctx).unwrap();
        assert_eq!(
            r.snapshot_status,
            Some(SnapshotStatus::Reproducible),
            "{r:?}"
        );
        let replay = q.replaying((**r.snapshot.as_ref().unwrap()).clone());
        (r, replay)
    }
    fn times(r: &ResultV1<Value>) -> Vec<u64> {
        r.data["records"]
            .as_array()
            .unwrap()
            .iter()
            .map(|v| {
                v["time_unix_nano"]
                    .as_str()
                    .unwrap()
                    .parse::<u64>()
                    .unwrap()
                    / 1_000_000
            })
            .collect()
    }
    fn next(q: &mut QueryV1, r: &ResultV1<Value>) {
        let c = r.next.as_ref().and_then(|n| n.cursor.clone());
        match &mut q.operation {
            OperationV1::Records { cursor, .. } | OperationV1::Trace { cursor, .. } => *cursor = c,
            OperationV1::Assertions(a) => a.cursor = c,
            _ => unreachable!(),
        }
    }
    fn catalog(nodes: &[(&str, &Fixture)]) -> TargetsConfig {
        let targets: serde_json::Map<String, Value> = nodes
            .iter()
            .map(|(id, f)| ((*id).into(), json!({"via":["local"],"data_dir":f.0})))
            .collect();
        serde_json::from_value(json!({ "targets": targets })).unwrap()
    }
    fn select(ids: &[&str]) -> TargetSelector {
        TargetSelector::Ids {
            ids: ids.iter().map(|s| (*s).into()).collect(),
        }
    }

    #[test]
    fn capture_page_one_then_writes_then_replay_page_two() {
        let f = Fixture::new("page");
        let ctx = f.context();
        for op in [
            json!({"op":"records"}),
            json!({"op":"trace","trace_id":TRACE}),
        ] {
            let mut q = query(&op);
            q.budget.max_rows = 1;
            let (first, mut replay) = captured(q.clone(), &ctx);
            assert_eq!(
                first.query_hash,
                execute(&q, &ctx).unwrap().query_hash,
                "capture keeps the hash of the plain query"
            );
            assert!(first.semantic_hash.is_some());
            let key = if first.op == "trace" {
                "spans"
            } else {
                "records"
            };
            f.write(&[150, 400]);
            f.seal();
            next(&mut replay, &first);
            let mut seen = first.data[key].as_array().unwrap().len();
            loop {
                let page = execute(&replay, &ctx).unwrap();
                assert_eq!(page.snapshot_status, Some(SnapshotStatus::Reproducible));
                assert!(page.snapshot.is_none(), "a replay does not echo its input");
                assert_eq!(page.semantic_hash, first.semantic_hash);
                seen += page.data[key].as_array().unwrap().len();
                if page.next.is_none() {
                    break;
                }
                next(&mut replay, &page);
            }
            let live = execute(&query(&json!({"op":"records"})), &ctx).unwrap();
            assert!(seen < times(&live).len());
            // A cursor cannot move between snapshots or to a live query.
            let (_, mut other) = captured(q.clone(), &ctx);
            next(&mut other, &first);
            assert_eq!(
                execute(&other, &ctx).unwrap_err().to_string(),
                "invalid_cursor"
            );
            next(&mut q, &first);
            assert!(execute(&q, &ctx).is_err());
        }
    }

    #[test]
    fn every_supported_operation_replays_identically() {
        let f = Fixture::new("ops");
        let ctx = f.context();
        let mut owner = Owner::open(&f.0, Limits::default()).unwrap();
        let set = |id: &str, rev: &str, value: bool| {
            json!({"target":{"type":"trace","trace_id":TRACE},"assertion_id":id,"revision":rev,
                "lineage_id":"one","key":"valid","op":{"type":"set","value":{"type":"bool","value":value}}})
        };
        owner
            .put("default", Source::Api, vec![set("a", "1", true)])
            .unwrap();
        let range = json!({"from_ms":1,"to_ms":1000});
        let cohort = json!({"time_range":range});
        let all = json!({"from_ns":"0","to_ns":u64::MAX.to_string()});
        let ops = [
            json!({"op":"records"}),
            json!({"op":"trace","trace_id":TRACE}),
            json!({"op":"logs","service":"api"}),
            json!({"op":"aggregate","metric_field":"n"}),
            json!({"op":"plan","plan":{"version":1,"reduce":{"n":{"op":"count"}}}}),
            json!({"op":"compare","baseline":cohort,"candidate":cohort,"metric_fields":["n"],"assertion_keys":["valid"]}),
            json!({"op":"assertions","mode":"lookup","recorded_range":all}),
            json!({"op":"assertions","mode":"latest"}),
            json!({"op":"assertions","mode":"anti_join","left":"traces"}),
            json!({"op":"assertions","mode":"semi_join","left":"traces"}),
            json!({"op":"assertions","mode":"left_join","left":"traces"}),
        ];
        let mut runs = vec![];
        for op in ops {
            let q = query(&op);
            let live = execute(&q, &ctx).unwrap();
            assert!(
                live.snapshot_status.is_none() && live.semantic_hash.is_none(),
                "unused fields stay absent"
            );
            let (r, replay) = captured(q, &ctx);
            assert_eq!(r.data, live.data, "{}", r.op);
            assert_eq!(r.coverage, Coverage::Complete, "{r:?}");
            runs.push((r, replay));
        }
        f.write(&[120, 500]);
        owner
            .put("default", Source::Api, vec![set("b", "2", false)])
            .unwrap();
        for (r, mut replay) in runs {
            let again = execute(&replay, &ctx).unwrap();
            assert_eq!(again.data, r.data, "{}", r.op);
            assert_eq!(again.snapshot_status, Some(SnapshotStatus::Reproducible));
            assert_eq!(again.coverage, Coverage::Complete);
            // Another budget asks the same logical question.
            replay.budget.max_rows = 49;
            assert_eq!(
                execute(&replay, &ctx).unwrap().semantic_hash,
                r.semantic_hash
            );
        }
    }

    #[test]
    fn unsupported_operations_sources_and_small_budgets_are_refused() {
        let f = Fixture::new("refuse");
        let mut ctx = f.context();
        let mut q = query(&json!({"op":"status"}));
        q.capture_snapshot = Some(true);
        assert!(
            execute(&q, &ctx)
                .unwrap_err()
                .to_string()
                .contains(UNSUPPORTED_SNAPSHOT_OPERATION)
        );
        let mut q = query(&json!({"op":"records"}));
        q.capture_snapshot = Some(true);
        q.budget.max_bytes = 300;
        assert_eq!(
            execute(&q, &ctx).unwrap_err().to_string(),
            SNAPSHOT_TOO_LARGE
        );
        q.budget.max_bytes = 65536;
        let sources = f.0.join("sources.json");
        fs::write(
            &sources,
            r#"{"version":1,"sources":[{"name":"vl","kind":"victoria_logs","url":"http://127.0.0.1:1"}]}"#,
        )
        .unwrap();
        ctx.sources = Some(sources);
        assert_eq!(
            execute(&q, &ctx).unwrap_err().to_string(),
            UNSUPPORTED_SNAPSHOT_OPERATION
        );
    }

    #[test]
    fn replay_reports_semantic_node_and_stream_drift() {
        let f = Fixture::new("drift");
        let ctx = f.context();
        let (_, replay) = captured(query(&json!({"op":"records"})), &ctx);
        let mut other = replay.clone();
        other.operation =
            serde_json::from_value(json!({"op":"records","service":"other"})).unwrap();
        let r = execute(&other, &ctx).unwrap();
        assert_eq!(r.snapshot_status, Some(SnapshotStatus::SnapshotExpired));
        assert_eq!(r.snapshot_reasons, [SEMANTIC_HASH_MISMATCH]);
        assert_eq!((r.coverage, &r.data), (Coverage::Unavailable, &json!({})));

        // Streams created later are ignored; captured ones must remain.
        let mut late = LogFsStore::open(f.0.join("traces/late"), None).unwrap();
        late.write(
            &LogRecord {
                received_unix_nano: 150_000_000,
                ..Default::default()
            },
            None,
        )
        .unwrap();
        late.flush().unwrap();
        assert_eq!(times(&execute(&replay, &ctx).unwrap()), [100, 200, 300]);
        fs::write(f.0.join("node-id"), "someone-else").unwrap();
        let r = execute(&replay, &ctx).unwrap();
        assert_eq!(r.snapshot_reasons, ["node_mismatch"]);
        assert_eq!(r.coverage, Coverage::Partial);
        assert!(r.reasons.contains(&"snapshot_expired".into()));
        fs::write(f.0.join("node-id"), "node-drift").unwrap();
        fs::remove_dir_all(f.0.join("logs/api")).unwrap();
        let r = execute(&replay, &ctx).unwrap();
        assert_eq!(r.snapshot_reasons, ["logs/api:stream_missing"]);
        assert_ne!(r.coverage, Coverage::Complete);
    }

    #[test]
    fn assertion_retention_and_rollback_expire_the_frontier() {
        let f = Fixture::new("assertion-drift");
        let ctx = f.context();
        let put = |owner: &mut Owner, id: &str, rev: &str| {
            owner.put("default", Source::Api, vec![json!({"target":{"type":"trace","trace_id":TRACE},
                "assertion_id":id,"revision":rev,"lineage_id":"one","key":"k","op":{"type":"set","value":{"type":"int","value":1}}})]).unwrap();
        };
        let mut owner = Owner::open(&f.0, Limits::default()).unwrap();
        put(&mut owner, "a", "1");
        let store = f.0.join("assertions-v1");
        let saved = fs::read(store.join("CURRENT")).unwrap();
        put(&mut owner, "b", "2");
        let (r, replay) = captured(query(&json!({"op":"assertions","mode":"latest"})), &ctx);
        assert_eq!(r.data["assertions"][0]["revision"], "2");
        owner.compact().unwrap();
        put(&mut owner, "c", "3");
        let again = execute(&replay, &ctx).unwrap();
        assert_eq!(again.data, r.data, "compaction keeps the captured revision");
        assert_eq!(again.snapshot_status, Some(SnapshotStatus::Reproducible));
        drop(owner);
        let mut owner = Owner::open(
            &f.0,
            Limits {
                max_age_ns: 1,
                ..Limits::default()
            },
        )
        .unwrap();
        owner.compact().unwrap();
        let r = execute(&replay, &ctx).unwrap();
        assert_eq!(r.snapshot_reasons, ["assertions:retention_gap"]);
        drop(owner);
        fs::write(store.join("CURRENT"), saved).unwrap();
        let r = execute(&replay, &ctx).unwrap();
        assert_eq!(r.snapshot_status, Some(SnapshotStatus::SnapshotExpired));
        fs::remove_file(store.join("CURRENT")).unwrap();
        let r = execute(&replay, &ctx).unwrap();
        assert!(
            r.snapshot_reasons
                .contains(&"assertions:unavailable".into())
        );
        assert_eq!(r.coverage, Coverage::Unavailable);
    }

    #[test]
    fn artifact_drift_is_rollback_key_change_or_loss_only() {
        use vela_fs::artifacts::{Limits, Store};
        let f = Fixture::new("artifact-drift");
        let ctx = f.context();
        let mut store = Store::open(&f.0, Limits::default()).unwrap();
        let put = |store: &mut Store, body: &[u8]| {
            let mut up = store.upload().unwrap();
            std::io::Write::write_all(&mut up, body).unwrap();
            let sum = up.sha256();
            let r = store
                .put("default", up, "text/plain", &sum, 300_000)
                .unwrap();
            json!(r)["artifact_id"].as_str().unwrap().to_owned()
        };
        let id = put(&mut store, b"one");
        let range = vela_core::protocol::TimeRange {
            from_ms: 1,
            to_ms: 1000,
        };
        assert_eq!(
            capture_frontier(&ctx, range, &["missing".into()])
                .unwrap_err()
                .to_string(),
            "artifact_not_found"
        );
        let frontier = capture_frontier(&ctx, range, std::slice::from_ref(&id)).unwrap();
        let check = |f: &SnapshotFrontierV1| verify_frontier(&ctx, f, 1).unwrap();
        assert!(check(&frontier).is_empty());
        put(&mut store, b"unrelated");
        assert!(check(&frontier).is_empty(), "forward uploads are not drift");
        let edit = |change: &dyn Fn(&mut vela_core::snapshot::ArtifactFrontierV1)| {
            let mut t = frontier.targets.clone();
            change(t[0].artifacts.as_mut().unwrap());
            check(&seal(1, 1, t, None).unwrap())
        };
        assert_eq!(
            edit(&|a| a.domain_key_fingerprint = "other".into()),
            ["artifacts:key_changed"]
        );
        assert_eq!(
            edit(&|a| a.manifest_generation = 1 << 40),
            ["artifacts:rolled_back"]
        );
        store.redact("default", &id).unwrap();
        assert_eq!(check(&frontier), ["artifacts:pinned_missing:1"]);
        drop(store);
        fs::remove_dir_all(f.0.join("artifacts-v1")).unwrap();
        assert_eq!(check(&frontier), ["artifacts:unavailable"]);
    }

    #[test]
    fn federated_capture_replays_and_scopes_expiry_per_target() {
        let a = Fixture::new("fed-a");
        let b = Fixture::new("fed-b");
        let mut ctx = a.context();
        ctx.targets = Some(catalog(&[("east", &a), ("west", &b)]));
        for op in [
            json!({"op":"records"}),
            json!({"op":"trace","trace_id":TRACE}),
        ] {
            let mut q = query(&op);
            q.targets = select(&["west", "east"]);
            q.budget.max_rows = 2;
            let (first, mut replay) = captured(q, &ctx);
            let s = first.snapshot.as_ref().unwrap();
            let ids: Vec<_> = s
                .targets
                .iter()
                .map(|t| (t.target_id.as_str(), t.node_id.as_str()))
                .collect();
            assert_eq!(ids, [("east", "node-fed-a"), ("west", "node-fed-b")]);
            assert_eq!(s.semantic_hash, first.semantic_hash);
            let total: usize = s.targets.len() * 3;
            let total = total
                + if first.op == "trace" {
                    2 // the previous iteration wrote one record per node
                } else {
                    0
                };
            a.write(&[110]);
            b.write(&[120]);
            let key = if first.op == "trace" {
                "spans"
            } else {
                "records"
            };
            let mut seen = first.data[key].as_array().unwrap().len();
            next(&mut replay, &first);
            while replay.operation.cursor().is_some() {
                let page = execute(&replay, &ctx).unwrap();
                assert_eq!(
                    page.snapshot_status,
                    Some(SnapshotStatus::Reproducible),
                    "{page:?}"
                );
                seen += page.data[key].as_array().unwrap().len();
                next(&mut replay, &page);
            }
            assert_eq!(seen, total, "{}", first.op);
        }
        let mut q = query(&json!({"op":"aggregate","metric_field":"n"}));
        q.targets = select(&["east", "west"]);
        let (r, replay) = captured(q.clone(), &ctx);
        a.write(&[130]);
        assert_eq!(execute(&replay, &ctx).unwrap().data, r.data);

        // A subset of the captured targets is not the captured question.
        let mut stripped = (**replay.snapshot.as_ref().unwrap()).clone();
        stripped = seal(1, 1, stripped.targets, None).unwrap();
        let mut subset = q.replaying(stripped.clone());
        subset.capture_snapshot = None;
        subset.targets = select(&["east"]);
        let r = execute(&subset, &ctx).unwrap();
        assert_eq!(r.snapshot_reasons, ["target_not_selected:west"]);
        // A selected target without a frontier never contributes live data.
        let only = seal(1, 1, vec![stripped.targets[0].clone()], None).unwrap();
        let r = execute(&q.replaying(only), &ctx).unwrap();
        assert_eq!(r.scope.missing, ["west"]);
        assert_eq!(r.coverage, Coverage::Partial);
        assert_eq!(r.snapshot_reasons, ["west:target_unavailable"]);
        fs::write(b.0.join("node-id"), "replaced").unwrap();
        let r = execute(&replay, &ctx).unwrap();
        assert_eq!(r.snapshot_reasons, ["west:node_mismatch"]);
    }

    #[test]
    fn pinned_historical_snapshot_outlives_later_evictions() {
        let f = Fixture::new("history");
        f.seal();
        f.write(&[2000]);
        f.seal();
        let ctx = f.context();
        let (r, replay) = captured(query(&json!({"op":"records"})), &ctx);
        let s = &r.snapshot.as_ref().unwrap().targets[0].streams[0];
        let (first, last) = s.generation_ranges[0];
        let request = |id: &str| pins::Request {
            min_generation: first,
            max_generation: last,
            ttl_ms: 60_000,
            pin_id: Some(id.into()),
            ..Default::default()
        };
        let limits = pins::Limits::new(1 << 30);
        pins::create_offline(&f.0, "logs", "api", request("hold"), limits).unwrap();
        let dir = f.0.join("logs/api");
        let (n, _, _) = vela_fs::retain_unopened_age_only(&dir, 60, now_epoch_ms()).unwrap();
        assert_eq!(n, 1, "only the later generation is evicted");
        let live = execute(&query(&json!({"op":"records"})), &ctx).unwrap();
        assert_eq!(live.coverage, Coverage::Partial, "live reads stay cautious");
        let again = execute(&replay, &ctx).unwrap();
        assert_eq!(again.snapshot_status, Some(SnapshotStatus::Reproducible));
        assert_eq!((again.coverage, &again.data), (Coverage::Complete, &r.data));
        pins::release_offline(&f.0, "logs", "api", "hold").unwrap();
        vela_fs::retain_unopened_age_only(&dir, 60, now_epoch_ms()).unwrap();
        let gone = execute(&replay, &ctx).unwrap();
        assert_eq!(gone.snapshot_status, Some(SnapshotStatus::SnapshotExpired));
        assert!(
            gone.snapshot_reasons
                .contains(&"logs/api:generation_missing:1".into())
        );
    }
}
