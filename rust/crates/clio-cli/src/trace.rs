//! `clio trace <trace_id>`: correlate spans and logs across local `clio serve`
//! stream directories and optional configured `sources.json` into a single
//! chronological timeline with explicit `coverage`.

use clio_core::{Coverage, Filter, QuerySpec, Row};
use clio_fs::query_dir_report;
use clio_sources::{ChainMode, SourcesConfig};
use serde::Serialize;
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
    pub entries: Vec<TraceTimelineEntry>,
}

/// Scan `<data_dir>/traces/*/` and `<data_dir>/logs/*/` (plus any extra stream
/// directories and optional `sources.json`) for records matching `trace_id`.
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
    let mut dirs: Vec<(PathBuf, bool)> = Vec::new();
    let mut sources_tried = Vec::new();
    let mut reasons = Vec::new();
    let mut partial = false;
    let mut succeeded_sources = 0_usize;
    let mut failed_sources = 0_usize;

    for (sub, is_trace_dir) in [("traces", true), ("logs", false)] {
        let base = data_dir.join(sub);
        match std::fs::read_dir(&base) {
            Ok(entries) => {
                let mut subdirs: Vec<PathBuf> = entries
                    .flatten()
                    .map(|e| e.path())
                    .filter(|p| p.is_dir())
                    .collect();
                subdirs.sort();
                for p in subdirs {
                    dirs.push((p, is_trace_dir));
                }
            }
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
            Err(err) => {
                partial = true;
                failed_sources += 1;
                sources_tried.push(base.display().to_string());
                reasons.push(format!("{}: {err}", base.display()));
            }
        }
    }

    for d in extra_dirs {
        if d.is_dir() {
            dirs.push((d.clone(), false));
        } else {
            partial = true;
            failed_sources += 1;
            let label = d.display().to_string();
            sources_tried.push(label.clone());
            reasons.push(format!("{label}: directory not found or not a directory"));
        }
    }

    // Push trace_id matching directly into QuerySpec so per-stream limits apply ONLY to matching rows.
    let filter_expr = format!("trace_id = \"{}\"", escape_filter_literal(&target));
    let filter = Filter::parse(&filter_expr).ok();
    let spec = QuerySpec {
        from_ms,
        to_ms,
        filter,
        limit: effective_limit,
        ..QuerySpec::default()
    };

    let mut matched: Vec<(bool, Row)> = Vec::new();

    for (dir, is_trace_dir) in dirs {
        let label = dir.display().to_string();
        sources_tried.push(label.clone());
        match query_dir_report(&dir, &spec) {
            Ok(report) => {
                succeeded_sources += 1;
                if report.unreadable > 0 || report.retention_gap || report.truncated {
                    partial = true;
                    reasons.push(format!(
                        "{label}: incomplete scan (unreadable={}, retention_gap={}, truncated={})",
                        report.unreadable, report.retention_gap, report.truncated
                    ));
                }
                for row in report.records {
                    if row
                        .trace_id
                        .as_deref()
                        .is_some_and(|t| t.eq_ignore_ascii_case(&target))
                    {
                        // Determine span vs log strictly from stream origin so an app log with
                        // `event_name = "otel.span"` is never misclassified as a span.
                        matched.push((is_trace_dir, row));
                    }
                }
            }
            Err(err) => {
                partial = true;
                failed_sources += 1;
                reasons.push(format!("{label}: {err}"));
            }
        }
    }

    // Optional `sources.json` fan-out / fallback (e.g. journald or VictoriaLogs).
    if let Some(src_path) = sources_path {
        let label = format!("sources:{}", src_path.display());
        match SourcesConfig::load(src_path).and_then(|cfg| cfg.build_chain()) {
            Ok(chain) => {
                let res = chain.query(&spec, ChainMode::Fallback);
                for attempt in &res.sources_tried {
                    sources_tried.push(format!("{} ({:?})", attempt.name, attempt.status));
                    if attempt.truncated {
                        partial = true;
                        reasons.push(format!(
                            "{label}: source `{}` hit its scan truncation cap",
                            attempt.name
                        ));
                    }
                }
                for reason in &res.reasons {
                    reasons.push(reason.clone());
                }
                if res.truncated {
                    partial = true;
                    reasons.push(format!("{label}: configured source results were truncated"));
                }
                match res.coverage {
                    Coverage::Complete => {
                        succeeded_sources += 1;
                    }
                    Coverage::Partial | Coverage::Unverified => {
                        succeeded_sources += 1;
                        partial = true;
                    }
                    Coverage::Unavailable => {
                        partial = true;
                        failed_sources += 1;
                        if res.reasons.is_empty() {
                            reasons.push(format!("{label}: all configured sources unavailable"));
                        }
                    }
                }
                for row in res.records {
                    if row
                        .trace_id
                        .as_deref()
                        .is_some_and(|t| t.eq_ignore_ascii_case(&target))
                    {
                        matched.push((false, row));
                    }
                }
            }
            Err(err) => {
                sources_tried.push(label.clone());
                partial = true;
                failed_sources += 1;
                reasons.push(format!("{label}: {err}"));
            }
        }
    }

    // Sort chronologically, retaining the newest `effective_limit` matches consistently with
    // `query_dir_report`'s newest-matching semantics before presenting in ascending order.
    matched.sort_by_key(|(is_span, row)| (row.ts_ms, u8::from(!*is_span)));
    if matched.len() > effective_limit {
        let drop_count = matched.len() - effective_limit;
        matched.drain(..drop_count);
        partial = true;
        reasons.push(format!("truncated to newest {effective_limit} entries"));
    }

    let mut spans = 0_usize;
    let mut logs = 0_usize;
    let entries = matched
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
                service: row.service,
                level: row.level.as_str().to_owned(),
                span_id,
                parent_span_id,
                duration_ms,
                code: row.code,
                msg: row.msg,
                fields: row.fields,
            }
        })
        .collect();

    let coverage = if sources_tried.is_empty() || (succeeded_sources == 0 && failed_sources > 0) {
        "unavailable"
    } else if partial {
        "partial"
    } else {
        "complete"
    };

    TraceReport {
        trace_id: target,
        coverage,
        reasons,
        sources_tried,
        spans,
        logs,
        entries,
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
}
