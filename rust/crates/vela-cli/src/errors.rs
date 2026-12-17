//! Retained-history diagnostics. Only show needs to retain a representative row.
use crate::trace::{self, Streams, Truncation};
use clap::{Args, Subcommand};
use serde::Serialize;
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, BTreeSet},
    path::{Path, PathBuf},
};
use vela_core::{Coverage, QuerySpec, Row, diagnostics::scrub_text};
use vela_sources::{SourceEntryConfig, SourcesConfig};

mod red;

const GROUPS: usize = 1024;
const RELEASES: usize = 32;

#[derive(Args)]
pub struct Input {
    /// Vela storage root. Defaults to /var/lib/vela when no input is given.
    #[arg(long, conflicts_with_all = ["dirs", "sources"])]
    data_dir: Option<PathBuf>,
    /// A stream directory (repeatable).
    #[arg(long = "dir", conflicts_with = "sources")]
    dirs: Vec<PathBuf>,
    #[arg(long)]
    sources: Option<PathBuf>,
    #[arg(long)]
    from: Option<String>,
    #[arg(long)]
    to: Option<String>,
    /// Compact machine-readable output.
    #[arg(long)]
    json: bool,
    #[command(flatten)]
    limits: crate::compute::Options,
}

#[derive(Subcommand)]
pub enum Command {
    /// Rank groups by observed record count.
    Top {
        #[command(flatten)]
        input: Input,
        #[arg(long)]
        service: Option<String>,
        #[arg(long)]
        release: Option<String>,
        #[arg(long)]
        include_handled: bool,
        #[arg(long, default_value_t = 20)]
        limit: usize,
    },
    /// Assemble an incident packet including handled exceptions.
    Show {
        group: String,
        #[command(flatten)]
        input: Input,
        /// Storage root containing raw-metrics-v1.
        #[arg(long)]
        metrics_dir: Option<PathBuf>,
    },
    /// Compare counts for a release against a reference release.
    Compare {
        #[command(flatten)]
        input: Input,
        #[arg(long)]
        service: Option<String>,
        #[arg(long)]
        release: String,
        #[arg(long)]
        against: String,
        #[arg(long)]
        include_handled: bool,
    },
}

impl Input {
    fn root(&self) -> Option<&Path> {
        self.data_dir.as_deref().or_else(|| {
            (self.dirs.is_empty() && self.sources.is_none()).then(|| Path::new("/var/lib/vela"))
        })
    }
}

// Discover only the current candidate. A lower-priority source may be
// expensive, unreachable or a replica of the same records.
fn candidate(label: &str, entry: SourceEntryConfig) -> Result<Streams, String> {
    if entry.kind != "log_fs" {
        return Ok(Streams {
            config: Some((
                label.to_owned(),
                SourcesConfig {
                    version: 1,
                    sources: vec![entry],
                },
            )),
            ..Streams::default()
        });
    }
    let root = Path::new(entry.path.as_deref().expect("validated log_fs path"));
    let mut streams = if vela_fs::check_log_root(root).is_ok()
        && root.join("traces").symlink_metadata().is_ok()
    {
        trace::discover(Some(root), &[])
    } else {
        let mut dirs = vec![];
        let issues = vela_fs::visit_log_streams(root, None, |d| {
            dirs.push(d.to_owned());
            Ok(vec![])
        });
        let mut streams = trace::discover(None, &dirs);
        streams
            .reasons
            .extend(issues.map_err(|e| format!("{}: {e}", entry.name))?);
        streams
    };
    streams.sources_tried.insert(0, entry.name);
    Ok(streams)
}

#[derive(Default, Serialize)]
struct Summary {
    group: String,
    group_version: String,
    confidence: String,
    service: String,
    exception_type: Option<String>,
    count: u64,
    failure_count: u64,
    handled_count: u64,
    first_observed: u64,
    last_observed: u64,
    first_observed_release: Option<String>,
    releases: BTreeMap<String, u64>,
    trace_ids: Vec<String>,
}

fn field<'a>(r: &'a Row, key: &str) -> Option<&'a str> {
    r.fields.get(key)?.as_str()
}
fn bounded(s: &str, max: usize) -> String {
    let mut clean = scrub_text(s);
    clean.truncate(clean.floor_char_boundary(max.min(clean.len())));
    clean
}
fn trace_id(row: &Row) -> Option<String> {
    row.trace_id.as_deref().and_then(trace::validated_trace_id)
}

#[derive(Default)]
struct Aggregate {
    groups: BTreeMap<String, Summary>,
    // Distinct rejected IDs are counted separately, without per-group state.
    rejected: BTreeSet<String>,
    lower_bound: bool,
    omitted_records: u64,
    release_limit: bool,
    representative: Option<Row>,
    markers: Truncation,
}

impl Aggregate {
    fn observe(&mut self, cmd: &Command, row: &Row) {
        let (Some(key), Some(failure)) = (
            field(row, "vela.error.group").or_else(|| field(row, "clio.error.group")),
            row.fields
                .get("vela.error.is_failure")
                .or_else(|| row.fields.get("clio.error.is_failure"))
                .and_then(Value::as_bool),
        ) else {
            return;
        };
        if key.is_empty() {
            return;
        }
        let version =
            field(row, "resource.service.version").or_else(|| field(row, "service.version"));
        match cmd {
            Command::Top {
                release,
                include_handled,
                ..
            } => {
                if (!failure && !include_handled)
                    || release.as_deref().is_some_and(|r| Some(r) != version)
                {
                    return;
                }
            }
            Command::Compare {
                release,
                against,
                include_handled,
                ..
            } => {
                if (!failure && !include_handled)
                    || !version.is_some_and(|v| v == release || v == against)
                {
                    return;
                }
            }
            Command::Show { group, .. } => {
                if key != group {
                    return;
                }
            }
        }
        if key.len() > 256 || (self.groups.len() == GROUPS && !self.groups.contains_key(key)) {
            self.omitted_records += 1;
            if key.len() > 256 || (self.rejected.len() >= 4096 && !self.rejected.contains(key)) {
                self.lower_bound = true;
            } else {
                self.rejected.insert(key.into());
            }
            return;
        }
        if version.is_some_and(|s| s.len() > 2048) {
            self.omitted_records += 1;
            self.release_limit = true;
            return;
        }
        let group = self
            .groups
            .entry(key.to_owned())
            .or_insert_with(|| Summary {
                group: bounded(key, 256),
                group_version: bounded(
                    field(row, "vela.error.group_version")
                        .or_else(|| field(row, "clio.error.group_version"))
                        .unwrap_or("v1"),
                    32,
                ),
                confidence: bounded(
                    field(row, "vela.error.group_confidence")
                        .or_else(|| field(row, "clio.error.group_confidence"))
                        .unwrap_or("low"),
                    32,
                ),
                service: bounded(&row.service, 256),
                exception_type: field(row, "exception.type")
                    .or_else(|| field(row, "error.type"))
                    .map(|s| bounded(s, 256)),
                ..Default::default()
            });
        let release = version.map(|s| bounded(s, 2048));
        if let Some(v) = &release {
            if group.releases.len() == RELEASES && !group.releases.contains_key(v) {
                self.omitted_records += 1;
                self.release_limit = true;
                return;
            }
            *group.releases.entry(v.clone()).or_default() += 1;
        }
        if group.count == 0 || row.ts_ms < group.first_observed {
            group.first_observed = row.ts_ms;
            group.first_observed_release = release;
        }
        group.last_observed = group.last_observed.max(row.ts_ms);
        group.count += 1;
        group.failure_count += u64::from(failure);
        group.handled_count += u64::from(!failure);
        if group.trace_ids.len() < 8
            && let Some(id) = trace_id(row)
            && !group.trace_ids.contains(&id)
        {
            group.trace_ids.push(id);
        }
        for name in ["otel.span", "vela.diagnostic"] {
            if let Some(m) = row.fields.get(name) {
                self.markers.observe(m);
            }
        }
        if matches!(cmd, Command::Show { .. })
            && self
                .representative
                .as_ref()
                .is_none_or(|prev| rank(row) > rank(prev))
        {
            self.representative = Some(row.clone());
        }
    }
}

fn rank(row: &Row) -> (bool, bool, bool, u64) {
    (
        row.fields
            .get("vela.error.is_failure")
            .or_else(|| row.fields.get("clio.error.is_failure"))
            == Some(&Value::Bool(true)),
        trace_id(row).is_some(),
        field(row, "exception.stacktrace").is_some(),
        row.ts_ms,
    )
}

fn classification(a: u64, b: u64) -> &'static str {
    match (a, b) {
        (x, y) if x == y => "unchanged",
        (_, 0) => "new_in_release",
        (0, _) => "resolved_in_release",
        (x, y) if x > y => "regressed",
        _ => "improved",
    }
}

struct Scan {
    coverage: Coverage,
    reasons: Vec<String>,
    sources: Vec<String>,
}

fn scan_one(
    streams: &Streams,
    spec: &QuerySpec,
    need: vela_fs::Need<'_>,
    pace: &vela_compute::Pacer,
    mut accept: impl FnMut(&Row),
) -> Scan {
    if let Some((label, cfg)) = &streams.config {
        let chain = match cfg.build_chain() {
            Ok(chain) => chain,
            Err(e) => {
                return Scan {
                    coverage: Coverage::Unavailable,
                    reasons: vec![format!("{label}: {e}")],
                    sources: vec![label.clone()],
                };
            }
        };
        let result = trace::configured_query(&chain, spec, pace);
        let mut coverage = result.coverage;
        let mut reasons = result.reasons;
        if result.truncated || result.sources_tried.iter().any(|s| s.truncated) {
            coverage = coverage.max(Coverage::Partial);
            reasons.push("source_truncated".into());
        }
        for row in &result.records {
            accept(row);
        }
        return Scan {
            coverage,
            reasons,
            sources: result.sources_tried.into_iter().map(|s| s.name).collect(),
        };
    }

    let mut sources = streams.sources_tried.clone();
    let mut reasons = streams.reasons.clone();
    let mut answered = false;
    // Stream all matching rows, even when an ordinary query would hit
    // its result-size limit before the end of an error storm.
    for (dir, _) in &streams.dirs {
        let label = dir.display().to_string();
        sources.push(label.clone());
        match vela_fs::visit_dir(dir, spec, need, pace, &mut accept) {
            Ok(report) => {
                answered = true;
                reasons.extend(
                    report
                        .reasons()
                        .into_iter()
                        .map(|s| format!("{label}: {s}")),
                );
            }
            Err(e) => reasons.push(format!("{label}: {e}")),
        }
    }
    let coverage = if !answered {
        if reasons.is_empty() {
            reasons.push("no sources answered".into());
        }
        Coverage::Unavailable
    } else if !reasons.is_empty() {
        Coverage::Partial
    } else {
        Coverage::Complete
    };
    Scan {
        coverage,
        reasons,
        sources,
    }
}

fn scan(
    input: &Input,
    spec: &QuerySpec,
    pace: &vela_compute::Pacer,
    mut accept: impl FnMut(&Row),
) -> (Scan, Streams) {
    let Some(path) = &input.sources else {
        let streams = trace::discover(input.root(), &input.dirs);
        // Text in the key of every error group, current or legacy.
        let need = vela_fs::Need::Text("error.group");
        return (scan_one(&streams, spec, need, pace, accept), streams);
    };
    let mut streams = Streams::default();
    streams.load(path);
    let Some((label, mut cfg)) = streams.config.take() else {
        return (
            scan_one(&streams, spec, vela_fs::Need::Nothing, pace, accept),
            streams,
        );
    };
    cfg.sources.sort_by_key(|entry| entry.priority);
    let mut scan = Scan {
        coverage: Coverage::Unavailable,
        reasons: vec![],
        sources: vec![],
    };
    for entry in cfg.sources {
        let name = entry.name.clone();
        let source = match candidate(&label, entry) {
            Ok(source) => source,
            Err(reason) => {
                scan.sources.push(name);
                scan.reasons.push(reason);
                continue;
            }
        };
        let mut matched = false;
        let attempt = if source.config.is_none() && source.dirs.is_empty() {
            // Opening an empty collection is a successful empty answer.
            Scan {
                coverage: if source.reasons.is_empty() {
                    Coverage::Complete
                } else {
                    Coverage::Partial
                },
                sources: source.sources_tried.clone(),
                reasons: source.reasons.clone(),
            }
        } else {
            scan_one(&source, spec, vela_fs::Need::Nothing, pace, |row| {
                // Fallback selects on QuerySpec records, before grouping.
                matched = true;
                accept(row);
            })
        };
        scan.sources.extend(attempt.sources);
        scan.reasons.extend(attempt.reasons);
        if matched {
            // Earlier incomplete empty scans may hide primary records.
            // Unavailable or unverified empty sources do not taint a winner.
            scan.coverage = if scan.coverage == Coverage::Partial {
                Coverage::Partial
            } else {
                attempt.coverage
            };
            return (scan, source);
        }
        if attempt.coverage != Coverage::Unavailable {
            scan.coverage = if scan.coverage == Coverage::Unavailable {
                attempt.coverage
            } else {
                scan.coverage.max(attempt.coverage)
            };
        }
    }
    if scan.sources.is_empty() {
        scan.reasons.push("no sources are configured".into());
    }
    (scan, streams)
}

pub fn run(cmd: &Command, now: u64) -> anyhow::Result<()> {
    let (input, service, command) = match cmd {
        Command::Top { input, service, .. } => (input, service.clone(), "top"),
        Command::Show { input, .. } => (input, None, "show"),
        Command::Compare { input, service, .. } => (input, service.clone(), "compare"),
    };
    let (from_ms, to_ms) =
        crate::diagnostic_window(input.from.as_deref(), input.to.as_deref(), now);
    let spec = QuerySpec {
        from_ms,
        to_ms,
        service,
        limit: 65536,
        max_bytes: 16 << 20,
        ..Default::default()
    };
    let mut agg = Aggregate::default();
    let pace = input.limits.interactive();
    let (mut result, streams) = scan(input, &spec, &pace, |row| agg.observe(cmd, row));
    if !agg.rejected.is_empty() || agg.lower_bound {
        result.reasons.insert(0, "group_admission_limit".into());
    }
    if agg.release_limit {
        result.reasons.insert(
            usize::from(!agg.rejected.is_empty() || agg.lower_bound),
            "release_admission_limit".into(),
        );
    }
    if agg.omitted_records > 0 {
        result.coverage = Coverage::Partial;
    }
    let mut groups: Vec<_> = agg.groups.into_values().collect();
    let mut packet = json!({
        "schema_version":1,
        "command":command,
        "telemetry_untrusted":true,
        "first_observed_scope":"retained_history_in_window",
        "from_ms":from_ms,
        "to_ms":to_ms,
        "omitted_groups":agg.rejected.len(),
        "omitted_groups_lower_bound":agg.lower_bound,
        "omitted_records":agg.omitted_records,
        "truncated":agg.omitted_records>0,
        "trace_completeness":if agg.markers.any(){"partial"}else{"unverified"},
        "truncation":agg.markers,
    });
    match cmd {
        Command::Top { limit, .. } => {
            groups.sort_by_key(|g| std::cmp::Reverse(g.count));
            if groups.len() > *limit {
                packet["truncated"] = true.into();
                groups.truncate(*limit);
            }
            packet["groups"] = json!(groups);
        }
        Command::Compare {
            release, against, ..
        } => {
            packet["release"] = json!(bounded(release, 2048));
            packet["against"] = json!(bounded(against, 2048));
            packet["groups"] = Value::Array(
                groups
                    .into_iter()
                    .map(|g| {
                        let count = |s: &str| {
                            g.releases
                                .get(&bounded(s, 2048))
                                .copied()
                                .unwrap_or_default()
                        };
                        let (a, b) = (count(release), count(against));
                        let mut item = json!(g);
                        item["release_count"] = a.into();
                        item["against_count"] = b.into();
                        item["classification"] = classification(a, b).into();
                        item
                    })
                    .collect(),
            );
        }
        Command::Show { metrics_dir, .. } => {
            let group = groups.first();
            packet["group"] = json!(group);
            packet["representative"] = agg
                .representative
                .as_ref()
                .map_or(Value::Null, representative);
            packet["red_baseline"] = Value::Null;
            packet["trace"] = Value::Null;
            if let Some(g) = group
                && let Some(root) = metrics_dir.as_deref().or_else(|| input.root())
            {
                packet["red_baseline"] = red::baseline(root, g, &pace).unwrap_or(Value::Null);
            }
            if let Some(id) = agg.representative.as_ref().and_then(trace_id) {
                let mut report = trace::correlate(&id, streams, from_ms, to_ms, 64, &pace);
                if report.coverage == "partial" || report.coverage == "unavailable" {
                    result.coverage = Coverage::Partial;
                } else if report.coverage == "unverified" && result.coverage == Coverage::Complete {
                    result.coverage = Coverage::Unverified;
                }
                for reason in &report.reasons {
                    if !result.reasons.contains(reason) {
                        result.reasons.push(reason.clone());
                    }
                }
                packet["trace_completeness"] = report.integrity.trace_completeness.into();
                // The incident timeline carries summaries only. Do not copy
                // full events, links or arbitrary log attributes into it.
                for entry in &mut report.entries {
                    entry.fields.clear();
                    entry.msg = bounded(&entry.msg, 512);
                    entry.service = bounded(&entry.service, 256);
                    entry.code = entry.code.as_deref().map(|v| bounded(v, 128));
                }
                packet["trace"] = json!(report);
                packet["trace"]["reasons"] = strings(&report.reasons);
                packet["trace"]["sources_tried"] = strings(&report.sources_tried);
            }
        }
    }
    packet["coverage"] = json!(result.coverage);
    packet["sources_tried"] = strings(&result.sources);
    packet["reasons"] = strings(&result.reasons);
    if input.json {
        println!("{}", serde_json::to_string(&packet)?);
    } else {
        println!("{}", serde_json::to_string_pretty(&packet)?);
    }
    if result.coverage != Coverage::Complete {
        crate::exit_with_meta(result.coverage.exit_code());
    }
    Ok(())
}

fn strings(list: &[String]) -> Value {
    const LIMIT: usize = 128;
    let mut out: Vec<_> = list
        .iter()
        .take(LIMIT)
        .map(|s| Value::String(bounded(s, 512)))
        .collect();
    if list.len() > LIMIT {
        out.push(format!("{} additional entries omitted", list.len() - LIMIT).into());
    }
    Value::Array(out)
}

fn representative(row: &Row) -> Value {
    let mut fields = trace::scrub_report_peer_fields(row.fields.clone())
        .into_iter()
        .collect();
    vela_core::diagnostics::scrub_fields(&mut fields);
    let message = fields
        .remove("exception.message")
        .and_then(|v| v.as_str().map(str::to_owned))
        .unwrap_or_else(|| trace::scrub_structured_or_text_msg(&row.msg));
    let stack = fields.remove("exception.stacktrace");
    let frames = fields
        .remove("vela.exception.frames")
        .or_else(|| fields.remove("clio.exception.frames"))
        .or_else(|| fields.remove("exception.frames"))
        .map(|mut v| if v.is_object() { v["frames"].take() } else { v });
    let crumbs = fields
        .remove("vela.breadcrumbs")
        .or_else(|| fields.remove("breadcrumbs"));
    let mut attrs = serde_json::Map::new();
    for (key, value) in fields {
        if key == "otel.span" || key.starts_with("vela.") || key.starts_with("exception.") {
            continue;
        }
        attrs.insert(key.clone(), value);
        if serde_json::to_vec(&attrs).unwrap().len() > 2048 {
            attrs.remove(&key);
        }
        if attrs.len() == 16 {
            break;
        }
    }
    json!({
        "trace_id":trace_id(row),
        "ts_ms":row.ts_ms,
        "exception_type":field(row,"exception.type").map(|s|bounded(s,256)),
        "message":bounded(&message,2048),
        "stacktrace":stack.as_ref().and_then(Value::as_str).map(|s|bounded(s,8192)),
        "frames":bounded_array(frames,8192,false),
        "breadcrumbs":bounded_array(crumbs,3072,true),
        "attributes":attrs
    })
}

fn bounded_array(input: Option<Value>, budget: usize, newest: bool) -> Value {
    let Some(Value::Array(mut values)) = input else {
        return json!([]);
    };
    if newest {
        values.reverse();
    } else if values.len() > 32 {
        values.drain(24..values.len() - 8);
    }
    let mut out = vec![];
    let mut remaining = budget - 2;
    for value in values.into_iter().take(32) {
        let size = value.to_string().len() + 1;
        if size <= remaining {
            out.push(value);
            remaining -= size;
        }
    }
    if newest {
        out.reverse();
    }
    Value::Array(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn representative_bounds_versioned_frames_and_recent_breadcrumbs() {
        let frames: Vec<_> = (0..40).collect();
        let mut row = Row {
            ts_ms: 1,
            id: None,
            level: vela_core::Severity::Error,
            service: "api".into(),
            msg: String::new(),
            code: None,
            trace_id: None,
            vela_service_id: None,
            fields: BTreeMap::new(),
        };
        row.fields.insert(
            "vela.exception.frames".into(),
            json!({"version":1,"frames":frames}),
        );
        row.fields.insert("vela.breadcrumbs".into(), json!(frames));
        row.fields
            .insert("exception.message".into(), json!("☃".repeat(2048)));
        let packet = representative(&row);
        assert_eq!(packet["frames"][23], 23);
        assert_eq!(packet["frames"][24], 32);
        assert_eq!(packet["frames"][31], 39);
        assert_eq!(packet["breadcrumbs"][0], 8);
        assert_eq!(packet["message"].as_str().unwrap().len(), 2046);
    }
}
