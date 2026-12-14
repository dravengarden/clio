//! `clio trace <trace_id>`: correlate spans and logs across local `clio serve`
//! stream directories and optional configured `sources.json` into a single
//! chronological timeline with explicit `coverage`.

use clio_core::{Coverage, Filter, QuerySpec, Row};
use clio_fs::query_dir_report;
use clio_sources::{ChainMode, SourceChain, SourcesConfig};
use serde::Serialize;
use std::collections::BTreeSet;
use std::path::{Path, PathBuf};

#[derive(Debug, Serialize)]
pub struct TraceTimelineEntry {
    pub kind: &'static str,
    pub ts_ms: u64,
    pub service: String,
    pub level: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub span_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub parent_span_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub duration_ms: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub code: Option<String>,
    pub msg: String,
    #[serde(skip_serializing_if = "std::collections::BTreeMap::is_empty")]
    pub fields: std::collections::BTreeMap<String, serde_json::Value>,
}

#[derive(Debug, Serialize)]
pub struct TraceReport {
    pub trace_id: String,
    pub coverage: &'static str,
    pub reasons: Vec<String>,
    pub sources_tried: Vec<String>,
    pub spans: usize,
    pub logs: usize,
    pub telemetry_untrusted: bool,
    #[serde(flatten)]
    pub integrity: Integrity,
    /// Compatibility list of all unresolved IDs regardless of provenance.
    pub missing_parents: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub missing_parent_span_ids: Vec<String>,
    /// Redacted remote peer services/hosts observed in matched span/log attributes to guide
    /// cross-machine `clio trace` fan-out.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub remote_peers: Vec<String>,
    /// Distinct sibling/async `trace_id` values referenced by span links.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub linked_trace_ids: Vec<String>,
    pub entries: Vec<TraceTimelineEntry>,
}

fn canonical(row: &Row) -> bool {
    row.fields
        .get("otel.span")
        .is_some_and(|v| v["projection"].is_string() && v["parent_provenance"].is_string())
}

#[derive(Debug, Default, Serialize)]
pub struct Truncation {
    pub attrs_truncated: u64,
    pub stack_truncated: bool,
    pub dropped_count: u64,
}
impl Truncation {
    pub fn observe(&mut self, meta: &serde_json::Value) {
        let attrs = &meta["attrs_truncated"];
        self.attrs_truncated = self
            .attrs_truncated
            .saturating_add(attrs.as_u64().unwrap_or_else(|| u64::from(attrs == true)));
        self.stack_truncated |= meta["stack_truncated"] == true;
        self.dropped_count = self
            .dropped_count
            .saturating_add(meta["dropped_count"].as_u64().unwrap_or_default());
    }
    pub fn any(&self) -> bool {
        self.attrs_truncated > 0 || self.stack_truncated || self.dropped_count > 0
    }
}

#[derive(Debug, Serialize)]
pub struct Integrity {
    pub trace_completeness: &'static str,
    pub missing_local_parents: BTreeSet<String>,
    pub remote_parent_boundaries: BTreeSet<String>,
    #[serde(flatten)]
    pub truncation: Truncation,
}
impl Integrity {
    fn assess(
        entries: &[TraceTimelineEntry],
        missing: &BTreeSet<String>,
        coverage: &str,
        dropped: bool,
    ) -> Self {
        let mut result = Self {
            trace_completeness: "unverified",
            missing_local_parents: BTreeSet::new(),
            remote_parent_boundaries: BTreeSet::new(),
            truncation: Truncation::default(),
        };
        let mut root = false;
        let mut verified = coverage == "complete";
        for entry in entries {
            if entry.kind != "span" {
                if let Some(meta) = entry.fields.get("clio.diagnostic") {
                    result.truncation.observe(meta);
                }
                continue;
            }
            let Some(meta) = entry.fields.get("otel.span") else {
                verified = false;
                continue;
            };
            result.truncation.observe(meta);
            verified &= meta["projection"] == "full";
            let parent = entry.parent_span_id.as_deref().and_then(validated_span_id);
            match (meta["parent_provenance"].as_str(), parent) {
                (Some("root"), None) => root = true,
                (Some("remote"), Some(id)) => {
                    root = true;
                    result.remote_parent_boundaries.insert(id);
                }
                (Some("local"), Some(id)) => {
                    if missing.contains(&id) {
                        result.missing_local_parents.insert(id);
                    }
                }
                (Some("unknown"), Some(id)) if !missing.contains(&id) => {}
                _ => verified = false,
            }
        }
        if dropped || result.truncation.any() || !result.missing_local_parents.is_empty() {
            result.trace_completeness = "partial";
        } else if verified && root {
            result.trace_completeness = "complete_local";
        }
        result
    }
}

/// Scan `<data_dir>/traces/*/` and `<data_dir>/logs/*/` (plus any extra stream
/// directories and optional `sources.json`) for records matching `trace_id`.
const MAX_LOCAL_SPAN_IDS: usize = 65_536;

pub fn run_trace(
    trace_id: &str,
    data_dir: &Path,
    extra_dirs: &[PathBuf],
    sources_path: Option<&Path>,
    from_ms: Option<u64>,
    to_ms: Option<u64>,
    limit: usize,
) -> TraceReport {
    let target = trace_id.trim().to_ascii_lowercase();
    let effective_limit = limit.max(1);
    let mut streams = discover(Some(data_dir), extra_dirs);
    if let Some(path) = sources_path {
        streams.load(path);
    }
    correlate(&target, streams, from_ms, to_ms, effective_limit)
}

#[derive(Clone, Default)]
pub struct Streams {
    pub dirs: Vec<(PathBuf, bool)>,
    pub config: Option<(String, SourcesConfig)>,
    pub sources_tried: Vec<String>,
    pub reasons: Vec<String>,
}
impl Streams {
    pub fn load(&mut self, path: &Path) {
        let label = format!("sources:{}", path.display());
        match SourcesConfig::load(path) {
            Ok(cfg) => self.config = Some((label, cfg)),
            Err(e) => {
                self.reasons.push(format!("{label}: {e}"));
                self.sources_tried.push(label);
            }
        }
    }
}
pub fn discover(data_dir: Option<&Path>, extra_dirs: &[PathBuf]) -> Streams {
    let mut dirs: Vec<(PathBuf, bool)> = Vec::new();
    let mut sources_tried = Vec::new();
    let mut reasons = Vec::new();

    for (sub, is_trace_dir) in [("traces", true), ("logs", false)] {
        let Some(base) = data_dir.map(|d| d.join(sub)) else {
            break;
        };
        match std::fs::symlink_metadata(&base) {
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => continue,
            Err(err) => {
                sources_tried.push(base.display().to_string());
                reasons.push(format!("{}: {err}", base.display()));
                continue;
            }
            Ok(meta) if meta.file_type().is_symlink() || !meta.is_dir() => {
                sources_tried.push(base.display().to_string());
                reasons.push(format!("{}: not a regular directory", base.display()));
                continue;
            }
            Ok(_) => {}
        }
        match std::fs::read_dir(&base) {
            Ok(entries) => {
                let mut subdirs: Vec<PathBuf> = Vec::new();
                for entry_res in entries {
                    match entry_res {
                        Ok(entry) => {
                            let p = entry.path();
                            match entry.file_type() {
                                Ok(ft) if ft.is_symlink() => {
                                    sources_tried.push(p.display().to_string());
                                    reasons.push(format!(
                                        "{}: symlink directory refused",
                                        p.display()
                                    ));
                                }
                                Ok(ft) if ft.is_dir() => subdirs.push(p),
                                Ok(_) => {}
                                Err(err) => {
                                    sources_tried.push(p.display().to_string());
                                    reasons.push(format!("{}: {err}", p.display()));
                                }
                            }
                        }
                        Err(err) => {
                            sources_tried.push(base.display().to_string());
                            reasons
                                .push(format!("{}: read_dir entry error: {err}", base.display()));
                        }
                    }
                }
                subdirs.sort();
                for p in subdirs {
                    dirs.push((p, is_trace_dir));
                }
            }
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
            Err(err) => {
                sources_tried.push(base.display().to_string());
                reasons.push(format!("{}: {err}", base.display()));
            }
        }
    }

    let mut seen_dir_ids: std::collections::HashSet<(u64, u64)> = std::collections::HashSet::new();
    let mut seen_canon_paths: std::collections::HashSet<PathBuf> = std::collections::HashSet::new();
    let mut record_dir_identity = |p: &Path| -> bool {
        #[cfg(unix)]
        {
            use std::os::unix::fs::MetadataExt as _;
            if let Ok(meta) = std::fs::symlink_metadata(p) {
                return seen_dir_ids.insert((meta.dev(), meta.ino()));
            }
        }
        let canon = std::fs::canonicalize(p).unwrap_or_else(|_| p.to_path_buf());
        seen_canon_paths.insert(canon)
    };
    dirs.retain(|(p, _)| record_dir_identity(p));

    for d in extra_dirs {
        match std::fs::symlink_metadata(d) {
            Ok(meta) if !meta.file_type().is_symlink() && meta.is_dir() => {
                if record_dir_identity(d) {
                    dirs.push((d.clone(), is_trace_stream(d)));
                }
            }
            Ok(meta) if meta.file_type().is_symlink() => {
                let label = d.display().to_string();
                sources_tried.push(label.clone());
                reasons.push(format!("{label}: symlink directory refused"));
            }
            Ok(_) => {
                let label = d.display().to_string();
                sources_tried.push(label.clone());
                reasons.push(format!("{label}: directory not found or not a directory"));
            }
            Err(err) => {
                let label = d.display().to_string();
                sources_tried.push(label.clone());
                reasons.push(format!("{label}: {err}"));
            }
        }
    }

    Streams {
        dirs,
        sources_tried,
        reasons,
        config: None,
    }
}
fn is_trace_stream(d: &Path) -> bool {
    d.parent()
        .and_then(Path::file_name)
        .is_some_and(|n| n == "traces")
}

/// Keep configured adapters under the same time and memory limits for
/// aggregation and for the representative trace lookup.
pub fn configured_query(chain: &SourceChain, spec: &QuerySpec) -> clio_core::QueryResult {
    let limits = clio_compute::Limits::default()
        .resolve()
        .expect("valid default limits");
    let pace = clio_compute::Pacer::new(limits, false);
    let mut result = chain.query_paced(spec, Some(&pace), ChainMode::Fallback);
    if pace.expired() {
        result.truncated = true;
        pace.report(&mut result.reasons);
    }
    result
}

pub fn correlate(
    target: &str,
    streams: Streams,
    from_ms: Option<u64>,
    to_ms: Option<u64>,
    effective_limit: usize,
) -> TraceReport {
    let Streams {
        dirs,
        mut sources_tried,
        mut reasons,
        config,
    } = streams;
    let mut partial = !reasons.is_empty();
    let mut unverified = false;
    let mut dropped = false;
    let mut succeeded_sources = 0;
    // Push trace_id matching directly into QuerySpec so per-stream limits apply ONLY to matching rows.
    let filter_expr = format!("trace_id = \"{}\"", escape_filter_literal(target));
    let filter = Filter::parse(&filter_expr).ok();
    let spec = QuerySpec {
        from_ms,
        to_ms,
        filter,
        limit: effective_limit,
        ..QuerySpec::default()
    };

    let trace_dirs: Vec<PathBuf> = dirs
        .iter()
        .filter(|(_, is_trace)| *is_trace)
        .map(|(d, _)| d.clone())
        .collect();
    let mut matched: Vec<(bool, Row)> = Vec::new();
    let mut local_span_ids: BTreeSet<String> = BTreeSet::new();
    let mut fanin_truncated = false;
    let push_matched = |is_span: bool,
                        row: Row,
                        matched: &mut Vec<(bool, Row)>,
                        local_span_ids: &mut BTreeSet<String>,
                        fanin_truncated: &mut bool| {
        if is_span
            && local_span_ids.len() < MAX_LOCAL_SPAN_IDS
            && let Some(sid) = row
                .fields
                .get("span_id")
                .and_then(serde_json::Value::as_str)
                .and_then(validated_span_id)
        {
            local_span_ids.insert(sid);
        }
        matched.push((is_span, row));
        if matched.len() >= effective_limit.saturating_mul(2).max(64) {
            matched.sort_by_key(|(sp, r)| (r.ts_ms, u8::from(!*sp)));
            if matched.len() > effective_limit {
                let drop_count = matched.len() - effective_limit;
                matched.drain(..drop_count);
                *fanin_truncated = true;
            }
        }
    };

    for (dir, is_trace_dir) in dirs {
        let label = dir.display().to_string();
        sources_tried.push(label.clone());
        match query_dir_report(&dir, &spec) {
            Ok(report) => {
                succeeded_sources += 1;
                dropped |= report.truncated || report.retention_gap;
                if report.incomplete() || report.truncated {
                    partial = true;
                    reasons.push(format!(
                        "{label}: incomplete scan (unreadable={}, retention_gap={}, pull_gap={}, truncated={})",
                        report.unreadable, report.retention_gap, report.pull_gap, report.truncated
                    ));
                }
                for row in report.records {
                    if row
                        .trace_id
                        .as_deref()
                        .is_some_and(|t| t.eq_ignore_ascii_case(target))
                    {
                        push_matched(
                            is_trace_dir
                                || (dir
                                    .parent()
                                    .and_then(Path::file_name)
                                    .is_none_or(|n| n != "logs")
                                    && canonical(&row)),
                            row,
                            &mut matched,
                            &mut local_span_ids,
                            &mut fanin_truncated,
                        );
                    }
                }
            }
            Err(err) => {
                partial = true;
                reasons.push(format!("{label}: {err}"));
            }
        }
    }

    // Optional `sources.json` fan-out / fallback (e.g. journald or VictoriaLogs).
    if let Some((label, cfg)) = config {
        match cfg.build_chain() {
            Ok(chain) => {
                let res = configured_query(&chain, &spec);
                for attempt in &res.sources_tried {
                    sources_tried.push(format!("{} ({:?})", attempt.name, attempt.status));
                    if attempt.truncated {
                        dropped = true;
                        partial = true;
                        reasons.push(format!(
                            "{label}: source `{}` hit its scan truncation cap",
                            attempt.name
                        ));
                    }
                }
                for reason in &res.reasons {
                    dropped |= reason.contains("requested range overlaps pruned data");
                    reasons.push(reason.clone());
                }
                if res.truncated {
                    dropped = true;
                    partial = true;
                    reasons.push(format!("{label}: configured source results were truncated"));
                }
                match res.coverage {
                    Coverage::Complete => {
                        succeeded_sources += 1;
                    }
                    Coverage::Unverified => {
                        succeeded_sources += 1;
                        unverified = true;
                    }
                    Coverage::Partial => {
                        succeeded_sources += 1;
                        partial = true;
                    }
                    Coverage::Unavailable => {
                        partial = true;
                        if res.reasons.is_empty() {
                            reasons.push(format!("{label}: all configured sources unavailable"));
                        }
                    }
                }
                for row in res.records {
                    if row
                        .trace_id
                        .as_deref()
                        .is_some_and(|t| t.eq_ignore_ascii_case(target))
                    {
                        push_matched(
                            canonical(&row),
                            row,
                            &mut matched,
                            &mut local_span_ids,
                            &mut fanin_truncated,
                        );
                    }
                }
            }
            Err(err) => {
                sources_tried.push(label.clone());
                partial = true;
                reasons.push(format!("{label}: {err}"));
            }
        }
    }

    matched.sort_by_key(|(is_span, row)| (row.ts_ms, u8::from(!*is_span)));
    if matched.len() > effective_limit {
        let drop_count = matched.len() - effective_limit;
        matched.drain(..drop_count);
        fanin_truncated = true;
    }
    if fanin_truncated {
        partial = true;
        reasons.push(format!("truncated to newest {effective_limit} entries"));
    }

    let mut spans = 0_usize;
    let mut logs = 0_usize;
    let entries: Vec<TraceTimelineEntry> = matched
        .into_iter()
        .map(|(is_span, row)| {
            if is_span {
                spans += 1;
            } else {
                logs += 1;
            }
            let span_id = row
                .fields
                .get("span_id")
                .and_then(serde_json::Value::as_str)
                .map(ToOwned::to_owned);
            let canonical_span = is_span
                .then(|| {
                    row.fields
                        .get("otel.span")
                        .and_then(serde_json::Value::as_object)
                })
                .flatten();
            let parent_span_id = is_span
                .then(|| {
                    canonical_span
                        .and_then(|obj| obj.get("parent_id").and_then(serde_json::Value::as_str))
                        .or_else(|| {
                            // Backward-compatibility for pre-0.3.0 trace rows written before
                            // canonical `otel.span` metadata was introduced (#35).
                            canonical_span
                                .is_none()
                                .then(|| {
                                    row.fields
                                        .get("span.parent_id")
                                        .and_then(serde_json::Value::as_str)
                                })
                                .flatten()
                        })
                        .map(ToOwned::to_owned)
                })
                .flatten();
            let duration_ms = is_span
                .then(|| {
                    canonical_span
                        .and_then(|obj| obj.get("duration_ms").and_then(serde_json::Value::as_f64))
                        .or_else(|| {
                            row.fields
                                .get("duration_ms")
                                .and_then(serde_json::Value::as_f64)
                        })
                })
                .flatten();
            TraceTimelineEntry {
                kind: if is_span { "span" } else { "log" },
                ts_ms: row.ts_ms,
                service: scrub_peer_or_url_value(&row.service),
                level: row.level.as_str().to_owned(),
                span_id: span_id.map(|id| sanitize_report_id(&id, 16)),
                parent_span_id: parent_span_id.map(|id| sanitize_report_id(&id, 16)),
                duration_ms,
                code: row.code.as_deref().map(scrub_text_with_urls),
                msg: scrub_structured_or_text_msg(&row.msg),
                fields: scrub_report_peer_fields(row.fields),
            }
        })
        .collect();

    let coverage = if succeeded_sources == 0 {
        if reasons.is_empty() {
            reasons.push("no sources answered".into());
        }
        "unavailable"
    } else if partial {
        "partial"
    } else if unverified {
        "unverified"
    } else {
        "complete"
    };

    let mut missing_parents = BTreeSet::new();
    let mut remote_peers = BTreeSet::new();
    let mut linked_traces = BTreeSet::new();
    for entry in &entries {
        let is_span = entry.kind == "span";
        if is_span
            && let Some(pid) = entry.parent_span_id.as_deref().and_then(validated_span_id)
            && !local_span_ids.contains(&pid)
        {
            missing_parents.insert(pid);
        }
        collect_cross_machine_hints(
            is_span,
            &entry.fields,
            target,
            &mut remote_peers,
            &mut linked_traces,
        );
    }
    // When per-stream truncation or display limits may have dropped local parent spans, perform
    // ONE existence-only pass per trace directory across up to 32 candidate parent IDs with a
    // shared total line budget (avoiding repeated scans and 256 KiB output truncation) (R12#19, R13#20, R14#39).
    if !missing_parents.is_empty() && partial && !trace_dirs.is_empty() {
        const MAX_PARENT_PROBES: usize = 32;
        const MAX_TOTAL_PROBE_LINES: usize = 200_000;
        let all_candidates: Vec<String> = missing_parents.iter().cloned().collect();
        let mut probed: BTreeSet<String> = all_candidates
            .iter()
            .take(MAX_PARENT_PROBES)
            .cloned()
            .collect();
        let skipped_excess: Vec<String> = all_candidates
            .iter()
            .skip(MAX_PARENT_PROBES)
            .cloned()
            .collect();
        let mut remaining_budget = MAX_TOTAL_PROBE_LINES;
        let mut remaining_bytes_budget = clio_fs::DEFAULT_PROBE_MAX_BYTES;
        let mut probe_incomplete = false;
        for tdir in &trace_dirs {
            if probed.is_empty() {
                break;
            }
            if remaining_budget == 0 || remaining_bytes_budget == 0 {
                probe_incomplete = true;
                break;
            }
            match clio_fs::probe_matching_span_ids(
                tdir,
                target,
                &probed,
                from_ms,
                to_ms,
                &mut remaining_budget,
                &mut remaining_bytes_budget,
            ) {
                Ok(res) => {
                    if res.incomplete {
                        probe_incomplete = true;
                    }
                    for found_id in res.found {
                        probed.remove(&found_id);
                        missing_parents.remove(&found_id);
                    }
                }
                Err(_) => {
                    probe_incomplete = true;
                }
            }
        }
        if !skipped_excess.is_empty() {
            reasons.push(format!(
                "bounded parent probe skipped {} additional candidate IDs: {}",
                skipped_excess.len(),
                skipped_excess.join(",")
            ));
        }
        if probe_incomplete && !probed.is_empty() {
            let unverified: Vec<String> = probed.into_iter().collect();
            reasons.push(format!(
                "bounded parent probe incomplete (unreadable files or scan budget exhausted) for {} candidate IDs: {}",
                unverified.len(),
                unverified.join(",")
            ));
        }
    }
    if !missing_parents.is_empty() && coverage != "complete" {
        reasons.push(
            "missing_parent_span_ids reflects parent spans unresolved in the queried window/coverage"
                .to_owned(),
        );
    }

    let safe_reasons: Vec<String> = reasons
        .into_iter()
        .map(|r| scrub_text_with_urls(&r))
        .collect();
    let safe_sources_tried: Vec<String> = sources_tried
        .into_iter()
        .map(|s| scrub_text_with_urls(&s))
        .collect();

    let integrity = Integrity::assess(
        &entries,
        &missing_parents,
        coverage,
        dropped || fanin_truncated,
    );
    TraceReport {
        telemetry_untrusted: true,
        integrity,
        missing_parents: missing_parents.iter().cloned().collect(),
        trace_id: sanitize_report_id(target, 32),
        coverage,
        reasons: safe_reasons,
        sources_tried: safe_sources_tried,
        spans,
        logs,
        missing_parent_span_ids: missing_parents.into_iter().collect(),
        remote_peers: remote_peers.into_iter().collect(),
        linked_trace_ids: linked_traces.into_iter().collect(),
        entries,
    }
}

fn validated_hex_id(raw: &str, expected_len: usize) -> Option<String> {
    let trimmed = raw.trim();
    if trimmed.len() != expected_len
        || !trimmed.bytes().all(|b| b.is_ascii_hexdigit())
        || trimmed.bytes().all(|b| b == b'0')
    {
        return None;
    }
    Some(trimmed.to_ascii_lowercase())
}

fn validated_span_id(raw: &str) -> Option<String> {
    validated_hex_id(raw, 16)
}

pub fn validated_trace_id(raw: &str) -> Option<String> {
    validated_hex_id(raw, 32)
}

/// Return `Some((scheme_prefix, rest))` only when `s` begins with a valid RFC 3986 scheme
/// followed immediately by `://` (never matching a nested URL in query/path text, R14#14).
fn split_leading_scheme(s: &str) -> Option<(&str, &str)> {
    let idx = s.find("://")?;
    let scheme = &s[..idx];
    let mut bytes = scheme.bytes();
    let first = bytes.next()?;
    if !first.is_ascii_alphabetic() {
        return None;
    }
    if !bytes.all(|b| b.is_ascii_alphanumeric() || matches!(b, b'+' | b'-' | b'.')) {
        return None;
    }
    Some((&s[..idx + 3], &s[idx + 3..]))
}

/// Split the leading authority segment (before the first `/`, `?`, or `#`) into `(authority, rest)`.
fn split_leading_authority(s: &str) -> (&str, &str) {
    match s.find(['/', '?', '#']) {
        Some(pos) => (&s[..pos], &s[pos..]),
        None => (s, ""),
    }
}

/// Scrub leading authority userinfo (both schemeful and scheme-less, even when followed by a nested
/// URL in path/query text) and run `clio_core::redact_str` over the remainder (R14#14).
fn scrub_peer_or_url_value(val: &str) -> String {
    let trimmed = val.trim();
    if let Some((prefix, rest)) = split_leading_scheme(trimmed) {
        let (auth, suffix) = split_leading_authority(rest);
        let safe_auth = match auth.rsplit_once('@') {
            Some((_, host)) => format!("[REDACTED]@{host}"),
            None => auth.to_owned(),
        };
        clio_core::redact_str(&format!("{prefix}{safe_auth}{suffix}"))
    } else if let Some(rest) = trimmed.strip_prefix("//") {
        // Protocol-relative URL `//user:pass@host/path` (R15#16).
        let (auth, suffix) = split_leading_authority(rest);
        let safe_auth = match auth.rsplit_once('@') {
            Some((_, host)) => format!("[REDACTED]@{host}"),
            None => auth.to_owned(),
        };
        clio_core::redact_str(&format!("//{safe_auth}{suffix}"))
    } else {
        let (auth, suffix) = split_leading_authority(trimmed);
        if let Some((_, host)) = auth.rsplit_once('@') {
            clio_core::redact_str(&format!("[REDACTED]@{host}{suffix}"))
        } else {
            clio_core::redact_str(val)
        }
    }
}

/// Validate hex correlation IDs or scrub untrusted identifier strings before rendering (R16#12).
fn sanitize_report_id(raw: &str, expected_hex_len: usize) -> String {
    if let Some(valid) = validated_hex_id(raw, expected_hex_len) {
        return valid;
    }
    let cleaned: String = clio_core::redact_str(raw)
        .chars()
        .filter(|c| !c.is_control())
        .take(128)
        .collect();
    cleaned
}

/// Scrub free-form text (messages/errors/reasons) through the unified `clio_core::redact_str`
/// authority and credential redactor (R15#16, R16#12, R16#14).
fn scrub_text_with_urls(val: &str) -> String {
    clio_core::redact_str(val)
}

/// Apply key-aware JSON redaction when `msg` carries a serialized structured JSON body
/// (including OTLP `kvlistValue` structures) before falling back to text redaction (R16#13).
pub fn scrub_structured_or_text_msg(val: &str) -> String {
    let trimmed = val.trim();
    let looks_json = (trimmed.starts_with('{') && trimmed.ends_with('}'))
        || (trimmed.starts_with('[') && trimmed.ends_with(']'));
    if looks_json && let Ok(parsed) = serde_json::from_str::<serde_json::Value>(trimmed) {
        let redacted = clio_core::redact_json_value(&parsed, None);
        if let Ok(serialized) = serde_json::to_string(&redacted) {
            return serialized;
        }
    }
    scrub_text_with_urls(val)
}

/// Extract a validated service or host[:port] token from a peer attribute using the same leading
/// authority parser as report scrubbing, rejecting/stripping credentials (R11#17, R14#14).
fn sanitize_peer_hint(raw: &str) -> Option<String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() || trimmed.len() > 256 {
        return None;
    }
    let authority = if let Some((_, rest)) = split_leading_scheme(trimmed) {
        split_leading_authority(rest).0
    } else if let Some(rest) = trimmed.strip_prefix("//") {
        split_leading_authority(rest).0
    } else {
        split_leading_authority(trimmed).0
    };
    let candidate = authority.rsplit('@').next().unwrap_or_default().to_owned();
    let clean = clio_core::redact_str(&candidate);
    let clean = clean.trim();
    if clean.is_empty()
        || clean.len() > 256
        || clean.contains("[REDACTED]")
        || clean.bytes().any(|b| {
            b.is_ascii_control()
                || b.is_ascii_whitespace()
                || matches!(b, b'@' | b'/' | b'?' | b'#' | b'\'' | b'"')
        })
    {
        return None;
    }
    // Only allow safe service/host[:port] characters (DNS, IPv6 brackets, gRPC/service names).
    if !clean
        .bytes()
        .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b':' | b'[' | b']'))
    {
        return None;
    }
    Some(clean.to_owned())
}

fn is_peer_or_url_key(key: &str) -> bool {
    let base = key
        .strip_prefix("resource.")
        .or_else(|| key.strip_prefix("scope."))
        .unwrap_or(key);
    matches!(
        base,
        "peer.service"
            | "rpc.service"
            | "net.peer.name"
            | "url.host"
            | "server.address"
            | "url.full"
            | "http.url"
            | "http.target"
            | "db.connection_string"
    ) || std::path::Path::new(base)
        .extension()
        .is_some_and(|ext| ext.eq_ignore_ascii_case("url"))
        || base.ends_with(".url.full")
        || base.ends_with(".http.url")
        || base.ends_with(".peer.service")
        || base.ends_with(".rpc.service")
        || base.ends_with(".net.peer.name")
        || base.ends_with(".url.host")
        || base.ends_with(".server.address")
}

fn scrub_report_value(key_hint: Option<&str>, val: &mut serde_json::Value) {
    // First apply key-aware structured redaction from `clio_core` so sensitive key names
    // (including `resource.password`, nested `events`/`links`, and OTLP kvlists) are always
    // redacted, then run authority/URL scrubbing on remaining strings (R15#16).
    *val = clio_core::redact_json_value(val, key_hint);
    scrub_report_urls_only(key_hint, val);
}

fn scrub_report_urls_only(key_hint: Option<&str>, val: &mut serde_json::Value) {
    match val {
        serde_json::Value::String(s) => {
            if key_hint.is_some_and(is_peer_or_url_key) {
                *s = scrub_peer_or_url_value(s);
            } else {
                *s = scrub_text_with_urls(s);
            }
        }
        serde_json::Value::Array(items) => {
            for item in items {
                scrub_report_urls_only(key_hint, item);
            }
        }
        serde_json::Value::Object(map) => {
            for (k, v) in map.iter_mut() {
                scrub_report_urls_only(Some(k.as_str()), v);
            }
        }
        _ => {}
    }
}

/// Recursively scrub credentials and scheme-less/schemeful URL userinfo across top-level fields,
/// projected `resource.*` attributes, and nested OTLP span `events`/`links` collections (R12#20, R14#14, R14#15).
pub fn scrub_report_peer_fields(
    mut fields: std::collections::BTreeMap<String, serde_json::Value>,
) -> std::collections::BTreeMap<String, serde_json::Value> {
    for (k, v) in &mut fields {
        scrub_report_value(Some(k.as_str()), v);
    }
    fields
}

fn collect_cross_machine_hints(
    is_span: bool,
    fields: &std::collections::BTreeMap<String, serde_json::Value>,
    self_trace_id: &str,
    remote_peers: &mut BTreeSet<String>,
    linked_traces: &mut BTreeSet<String>,
) {
    let mut record_peer = |raw: &str| {
        if remote_peers.len() < 32
            && let Some(peer) = sanitize_peer_hint(raw)
        {
            remote_peers.insert(peer);
        }
    };
    for key in ["peer.service", "rpc.service", "net.peer.name", "url.host"] {
        if let Some(s) = fields.get(key).and_then(serde_json::Value::as_str) {
            record_peer(s);
        }
    }
    if let Some(addr) = fields
        .get("server.address")
        .and_then(serde_json::Value::as_str)
        && let Some(host) = sanitize_peer_hint(addr)
    {
        if let Some(port) = fields
            .get("server.port")
            .and_then(serde_json::Value::as_u64)
            .filter(|&p| p > 0 && p <= 65_535)
        {
            record_peer(&format!("{host}:{port}"));
        } else {
            record_peer(&host);
        }
    }
    for url_key in ["url.full", "http.url"] {
        if let Some(raw) = fields.get(url_key).and_then(serde_json::Value::as_str) {
            record_peer(raw);
        }
    }
    // Read `otel.span.links` ONLY from canonical span rows and require valid nonzero 32-hex
    // trace IDs so log attributes cannot inject arbitrary text (R11#17).
    if is_span
        && let Some(links) = fields
            .get("otel.span")
            .and_then(|v| v.get("links"))
            .and_then(serde_json::Value::as_array)
    {
        for link in links {
            if let Some(tid) = link
                .get("trace_id")
                .and_then(serde_json::Value::as_str)
                .and_then(validated_trace_id)
                && tid != self_trace_id
                && linked_traces.len() < 32
            {
                linked_traces.insert(tid);
            }
        }
    }
}

fn escape_filter_literal(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for ch in s.chars() {
        if matches!(ch, '\\' | '"') {
            out.push('\\');
        }
        out.push(ch);
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use clio_core::{Definition, LogRecord};
    use clio_fs::{AsyncLogWriter, WriterOptions};
    use clio_otlp::{OtlpSpan, SpanKind, SpanStatusCode};
    use std::sync::Arc;

    #[test]
    fn correlates_spans_and_logs_even_among_many_unrelated_rows() {
        let dir = std::env::temp_dir().join(format!("clio-trace-test-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let trace_id = "4bf92f3577b34da6a3ce929d0e0e4736";

        let def = Arc::new(Definition::service("api"));
        let log_w =
            AsyncLogWriter::open(dir.join("logs/api"), None, &WriterOptions::default()).unwrap();

        // Target log record with an app attribute `span_id` that must NOT shadow canonical span_id,
        // and `event_name = "otel.span"` which must still be classified as a log!
        let mut attrs = serde_json::Map::new();
        attrs.insert("span_id".into(), serde_json::json!("spoofed-attr-span"));
        let rec = LogRecord {
            time_unix_nano: Some(1_796_000_000_200_000_000),
            observed_time_unix_nano: None,
            received_unix_nano: 1_796_000_000_200_000_000,
            res: None,
            clio_service_id: None,
            severity_number: Some(17),
            severity_text: Some("ERROR".into()),
            body: Some(serde_json::json!("db query timed out")),
            attributes: attrs,
            dropped_attributes_count: 0,
            flags: 0,
            trace_id: Some(trace_id.into()),
            span_id: Some("00f067aa0ba902b7".into()),
            event_name: Some("otel.span".into()),
        };
        assert!(log_w.write_record(Arc::clone(&def), &rec));

        // Flood 30 unrelated logs after the target record with limit=2 to prove filter pushdown.
        for i in 0..30_u64 {
            let noise = LogRecord {
                time_unix_nano: Some(1_796_000_001_000_000_000 + i * 1_000_000),
                observed_time_unix_nano: None,
                received_unix_nano: 1_796_000_001_000_000_000 + i * 1_000_000,
                res: None,
                clio_service_id: None,
                severity_number: Some(9),
                severity_text: Some("INFO".into()),
                body: Some(serde_json::json!("unrelated noise")),
                attributes: serde_json::Map::new(),
                dropped_attributes_count: 0,
                flags: 0,
                trace_id: Some("aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa".into()),
                span_id: None,
                event_name: None,
            };
            assert!(log_w.write_record(Arc::clone(&def), &noise));
        }
        log_w.flush();
        drop(log_w);

        let trace_w =
            AsyncLogWriter::open(dir.join("traces/api"), None, &WriterOptions::default()).unwrap();
        let span = OtlpSpan {
            trace_id: trace_id.into(),
            span_id: "00f067aa0ba902b7".into(),
            parent_span_id: None,
            trace_state: None,
            name: "POST /checkout".into(),
            kind: SpanKind::Server,
            start_time_unix_nano: 1_796_000_000_000_000_000,
            end_time_unix_nano: 1_796_000_000_500_000_000,
            received_unix_nano: 1_796_000_000_500_000_000,
            status_code: SpanStatusCode::Error,
            status_message: Some("timeout".into()),
            attributes: serde_json::Map::new(),
            dropped_attributes_count: 0,
            events: Vec::new(),
            dropped_events_count: 0,
            links: Vec::new(),
            dropped_links_count: 0,
            flags: 1,
        };
        assert!(trace_w.write_record(Arc::clone(&def), &span.to_log_record(true)));
        trace_w.flush();
        drop(trace_w);

        let report = run_trace(
            &trace_id.to_ascii_uppercase(),
            &dir,
            &[],
            None,
            None,
            None,
            2,
        );
        assert_eq!(report.coverage, "complete");
        assert_eq!(report.spans, 1);
        assert_eq!(report.logs, 1);
        assert_eq!(report.entries.len(), 2);
        assert_eq!(report.entries[0].kind, "span");
        assert_eq!(report.entries[1].kind, "log");
        assert_eq!(
            report.entries[1].span_id.as_deref(),
            Some("00f067aa0ba902b7")
        );

        // Missing explicit directory reports unavailable when no other source succeeds.
        let missing = run_trace(
            trace_id,
            &dir.join("nonexistent-data"),
            &[dir.join("nonexistent-extra")],
            None,
            None,
            None,
            10,
        );
        assert_eq!(missing.coverage, "unavailable");
        assert!(!missing.reasons.is_empty());

        let _ = std::fs::remove_dir_all(&dir);
    }
    #[test]
    fn trace_reads_canonical_otel_span_and_legacy_parent_id_rows() {
        use clio_core::LocalSink;
        let dir = std::env::temp_dir().join(format!(
            "clio-trace-legacy-{}-{}",
            std::process::id(),
            clio_fs::now_epoch_ms()
        ));
        let trace_dir = dir.join("traces").join("api");
        let trace_id = "4bf92f3577b34da6a3ce929d0e0e4736";
        {
            let mut store = clio_fs::LogFsStore::open(&trace_dir, None).expect("open");
            // Canonical 0.3.0 span with `otel.span` (ignores spoofed app `span.parent_id`).
            let mut attrs = serde_json::Map::new();
            attrs.insert(
                "otel.span".into(),
                serde_json::json!({"parent_id": "aaaa000000000001", "duration_ms": 12.5}),
            );
            attrs.insert("span.parent_id".into(), serde_json::json!("spoofed"));
            let canonical_rec = clio_core::LogRecord {
                time_unix_nano: Some(1_796_000_001_000_000_000),
                observed_time_unix_nano: None,
                received_unix_nano: 1_796_000_001_000_000_000,
                res: None,
                clio_service_id: None,
                severity_number: Some(9),
                severity_text: Some("INFO".into()),
                body: Some(serde_json::json!("canonical-span")),
                attributes: attrs,
                dropped_attributes_count: 0,
                flags: 0,
                trace_id: Some(trace_id.into()),
                span_id: Some("bbbb000000000002".into()),
                event_name: Some("otel.span".into()),
            };
            store.write(&canonical_rec, None).expect("write canonical");

            // Legacy pre-fix span row with `span.parent_id` and no `otel.span`.
            let mut legacy_fields = std::collections::BTreeMap::new();
            legacy_fields.insert("span_id".into(), serde_json::json!("cccc000000000003"));
            legacy_fields.insert(
                "span.parent_id".into(),
                serde_json::json!("bbbb000000000002"),
            );
            legacy_fields.insert("duration_ms".into(), serde_json::json!(4.2));
            let legacy_row = clio_core::Row {
                ts_ms: 1_796_000_002_000,
                id: None,
                level: clio_core::Severity::Info,
                service: "api".into(),
                msg: "legacy-span".into(),
                code: None,
                trace_id: Some(trace_id.into()),
                clio_service_id: None,
                fields: legacy_fields,
            };
            store.write_legacy_row(&legacy_row).expect("write legacy");
            store.flush().expect("flush");
        }

        let report = run_trace(trace_id, &dir, &[], None, None, None, 100);
        assert_eq!(report.spans, 2);
        assert_eq!(
            report.entries[0].parent_span_id.as_deref(),
            Some("aaaa000000000001")
        );
        assert_eq!(
            report.entries[1].parent_span_id.as_deref(),
            Some("bbbb000000000002")
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn trace_extracts_cross_machine_missing_parents_peers_and_linked_traces() {
        let dir = std::env::temp_dir().join(format!(
            "clio-trace-hints-{}-{}",
            std::process::id(),
            clio_fs::now_epoch_ms()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        let tdir = dir.join("traces").join("payments");
        let w = clio_fs::AsyncLogWriter::open(
            &tdir,
            Some(clio_fs::Policy::default()),
            &clio_fs::WriterOptions::default(),
        )
        .expect("open");
        let def = std::sync::Arc::new(clio_core::Definition::service("payments"));
        let tid = "4bf92f3577b34da6a3ce929d0e0e4736";
        let mut attrs = serde_json::Map::new();
        attrs.insert("span_id".into(), serde_json::json!("00f067aa0ba902b7"));
        attrs.insert("peer.service".into(), serde_json::json!("ledger-db"));
        attrs.insert(
            "server.address".into(),
            serde_json::json!("ledger.example.test"),
        );
        attrs.insert("server.port".into(), serde_json::json!(5432));
        attrs.insert(
            "url.full".into(),
            serde_json::json!("https://alice:topsecret@billing.example.test:8443/charge"),
        );
        attrs.insert(
            "otel.span".into(),
            serde_json::json!({
                "parent_id": "1111222233334444",
                "duration_ms": 42.5,
                "links": [{"trace_id": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa", "span_id": "bbbbbbbbbbbbbbbb"}]
            }),
        );
        let _ = w.write_batch_sync(&[(
            def,
            clio_core::LogRecord {
                received_unix_nano: clio_fs::now_epoch_ms().saturating_mul(1_000_000),
                trace_id: Some(tid.into()),
                attributes: attrs,
                body: Some(serde_json::Value::String("POST /charge".into())),
                ..clio_core::LogRecord::default()
            },
        )]);
        drop(w);

        let report = run_trace(tid, &dir, &[], None, None, None, 50);
        assert_eq!(report.spans, 1);
        assert_eq!(report.missing_parent_span_ids, vec!["1111222233334444"]);
        assert!(report.remote_peers.contains(&"ledger-db".to_owned()));
        assert!(
            report
                .remote_peers
                .contains(&"ledger.example.test:5432".to_owned())
        );
        assert!(
            report
                .remote_peers
                .contains(&"billing.example.test:8443".to_owned())
        );
        assert!(
            !report.remote_peers.iter().any(|p| p.contains("topsecret")),
            "URL credentials must never leak into remote_peers: {:?}",
            report.remote_peers
        );
        assert_eq!(
            report.linked_trace_ids,
            vec!["aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"]
        );

        // R11#17 & R11#18: log rows carrying parent span_id or forged `otel.span.links` must NOT
        // suppress missing_parent_span_ids or pollute linked_trace_ids; scheme-less `user:pass@host`
        // peer attributes must strip credentials; truncated local parent spans must not be missing.
        let ldir = dir.join("logs").join("billing");
        let lw = AsyncLogWriter::open(&ldir, None, &WriterOptions::default()).expect("open log");
        let mut log_attrs = serde_json::Map::new();
        log_attrs.insert("span_id".into(), serde_json::json!("1111222233334444"));
        log_attrs.insert(
            "peer.service".into(),
            serde_json::json!("dbuser:s3cr3tpw@secret-peer.example.test"),
        );
        log_attrs.insert(
            "url.full".into(),
            serde_json::json!("apiuser:urlpw99@api.example.test/v1"),
        );
        log_attrs.insert(
            "otel.span".into(),
            serde_json::json!({
                "links": [{ "trace_id": "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb" }]
            }),
        );
        let _ = lw.write_batch_sync(&[(
            std::sync::Arc::new(Definition::service("billing")),
            LogRecord {
                received_unix_nano: 1_700_000_001_500_000_000,
                trace_id: Some(tid.into()),
                attributes: log_attrs,
                body: Some(serde_json::Value::String("log with parent span_id".into())),
                ..LogRecord::default()
            },
        )]);
        drop(lw);

        let report2 = run_trace(tid, &dir, &[], None, None, None, 50);
        assert_eq!(
            report2.missing_parent_span_ids,
            vec!["1111222233334444"],
            "log carrying parent span_id must NOT suppress missing_parent_span_ids"
        );
        assert_eq!(
            report2.linked_trace_ids,
            vec!["aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"],
            "forged log otel.span.links must be ignored"
        );
        assert!(
            report2
                .remote_peers
                .contains(&"secret-peer.example.test".to_owned()),
            "scheme-less user:pass@host should retain only validated host: {:?}",
            report2.remote_peers
        );
        assert!(
            !report2.remote_peers.iter().any(|p| p.contains("s3cr3tpw")),
            "scheme-less credentials must never leak: {:?}",
            report2.remote_peers
        );
        // R12#20: serialized entries[].fields must also scrub scheme-less credentials.
        let report_json = serde_json::to_string(&report2).expect("serialize report2");
        assert!(
            !report_json.contains("s3cr3tpw") && !report_json.contains("urlpw99"),
            "scheme-less peer/url passwords must not leak into trace JSON fields: {report_json}"
        );

        // R12#19: when a parent span exists locally in the same stream but `--limit 1` truncates it
        // out of the display window, the bounded span-only probe must NOT report it as missing.
        let mut parent_attrs = serde_json::Map::new();
        parent_attrs.insert("span_id".into(), serde_json::json!("1111222233334444"));
        parent_attrs.insert(
            "otel.span".into(),
            serde_json::json!({ "name": "root-parent" }),
        );
        let tw = AsyncLogWriter::open(
            dir.join("traces").join("billing"),
            None,
            &WriterOptions::default(),
        )
        .expect("reopen trace");
        let _ = tw.write_batch_sync(&[(
            std::sync::Arc::new(Definition::service("billing")),
            LogRecord {
                received_unix_nano: 1_700_000_000_500_000_000,
                trace_id: Some(tid.into()),
                attributes: parent_attrs,
                body: Some(serde_json::Value::String("root parent".into())),
                ..LogRecord::default()
            },
        )]);
        drop(tw);
        let lim1 = run_trace(tid, &dir, &[], None, None, None, 1);
        assert!(
            lim1.missing_parent_span_ids.is_empty(),
            "local parent truncated by --limit 1 must be resolved via bounded span probe: {:?}",
            lim1.missing_parent_span_ids
        );

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn round14_scrubs_schemeless_authority_nested_urls_and_resource_events() {
        // R14#14: scheme-less peer with credentials and nested URL query param.
        let scrubbed_peer = sanitize_peer_hint(
            "alice:supersecret@db.example:5432/path?next=https://x:y@other.test",
        );
        assert_eq!(scrubbed_peer.as_deref(), Some("db.example:5432"));
        assert!(!scrubbed_peer.unwrap().contains("supersecret"));

        // R14#15: recursive scrubbing covers resource.*, events, and links.
        let mut rec = LogRecord {
            received_unix_nano: 1_700_000_000_000_000_000,
            ..LogRecord::default()
        };
        rec.attributes.insert(
            "events".into(),
            serde_json::json!([{"name": "redir", "attributes": {"url.full": "https://u:p@api.test/v1?token=secret"}}]),
        );
        rec.attributes.insert(
            "resource.url.full".into(),
            serde_json::Value::String("https://ruser:rpass@res.test/p?secret=1".into()),
        );
        rec.attributes.insert(
            "links".into(),
            serde_json::json!([{"attributes": {"http.url": "https://u2:p2@link.test/a?api_key=mysecret"}}]),
        );
        let mut def = Definition::service("web");
        def.resource.get_or_insert_with(Default::default).insert(
            "url.full".into(),
            serde_json::Value::String("https://ruser:rpass@res.test/p?secret=1".into()),
        );
        let dir = std::env::temp_dir().join(format!("clio-r14-trace-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let tw = AsyncLogWriter::open(
            dir.join("traces").join("web"),
            None,
            &WriterOptions::default(),
        )
        .unwrap();
        let tid = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
        rec.trace_id = Some(tid.into());
        let _ = tw.write_batch_sync(&[(std::sync::Arc::new(def), rec)]);
        drop(tw);

        let rep = run_trace(tid, &dir, &[], None, None, None, 10);
        let rendered = serde_json::to_string(&rep).unwrap();
        for leaked in [
            "supersecret",
            "rpass",
            "token=secret",
            "api_key=mysecret",
            "u2:p2",
            "u:p",
        ] {
            assert!(
                !rendered.contains(leaked),
                "trace report leaked `{leaked}`: {rendered}"
            );
        }
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn round15_trace_report_scrubs_protocol_relative_urls_and_resource_secrets() {
        let dir = std::env::temp_dir().join(format!(
            "clio-trace-r15-{}",
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        let trace_dir = dir.join("traces/gateway");
        std::fs::create_dir_all(&trace_dir).unwrap();
        let tid = "11223344556677889900aabbccddeeff";
        let mut attrs = serde_json::Map::new();
        attrs.insert(
            "http.url".into(),
            serde_json::json!("//alice:proto_rel_secret@api.example/v1"),
        );
        attrs.insert("resource.password".into(), serde_json::json!("res_pw_99"));
        let rec = clio_core::LogRecord {
            time_unix_nano: Some(1_700_000_000_000_000_000),
            received_unix_nano: 1_700_000_000_000_000_000,
            severity_number: Some(17),
            body: Some(serde_json::json!(
                "call //bob:body_rel_secret@db.example failed"
            )),
            attributes: attrs,
            trace_id: Some(tid.into()),
            span_id: Some("1122334455667788".into()),
            ..clio_core::LogRecord::default()
        };
        let def = std::sync::Arc::new(clio_core::Definition::service("gateway"));
        let w = clio_fs::AsyncLogWriter::open(
            &trace_dir,
            Some(clio_fs::Policy::default()),
            &clio_fs::WriterOptions::default(),
        )
        .unwrap();
        assert!(w.write_record(def, &rec));
        w.flush();
        drop(w);

        let rep = run_trace(tid, &dir, &[], None, None, None, 10);
        let rendered = serde_json::to_string(&rep).unwrap();
        for leaked in ["proto_rel_secret", "body_rel_secret", "res_pw_99"] {
            assert!(
                !rendered.contains(leaked),
                "trace report leaked `{leaked}`: {rendered}"
            );
        }
        let _ = std::fs::remove_dir_all(&dir);
    }
}
