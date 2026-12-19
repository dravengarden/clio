use super::*;
use crate::layout::{active_name, col_name, idx_name, seg_name};
use serde_json::json;
use std::fs::{self, File};
use std::io::Write;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;
use vela_core::{Definition, LocalSink, LogRecord};

struct TempDir(PathBuf);

impl TempDir {
    fn new(tag: &str) -> Self {
        let dir = std::env::temp_dir().join(format!(
            "vela-fs-{tag}-{}-{}",
            std::process::id(),
            now_epoch_ms()
        ));
        let _ = fs::remove_dir_all(&dir);
        Self(dir)
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn small_policy() -> Policy {
    Policy {
        retain_seconds: 3600,
        rotate_seconds: 600,
        segment_bytes: 4096,
        max_bytes: 16 * 1024,
        zstd_level: 3,
        seal_idle_seconds: 60,
        ..Policy::default()
    }
}

fn rec(i: u64, t0: u64) -> Row {
    let mut fields = BTreeMap::new();
    fields.insert("latency_ms".into(), json!(10.0 + (i % 25) as f64));
    Row {
        ts_ms: t0 + i * 1000,
        id: Some(format!("rec-{i}")),
        level: if i.is_multiple_of(10) {
            Severity::Error
        } else {
            Severity::Info
        },
        service: if i < 40 {
            "alpha".into()
        } else {
            "beta".into()
        },
        code: Some(if i.is_multiple_of(10) {
            "E_TIMEOUT".into()
        } else {
            "OK".into()
        }),
        trace_id: None,
        msg: format!("processed request #{i} with payload padding for compression"),
        vela_service_id: None,
        fields,
    }
}

fn all_ids(dir: &Path) -> Vec<String> {
    let (recs, _) = query_dir(
        dir,
        &QuerySpec {
            limit: 100_000,
            max_bytes: usize::MAX,
            ..QuerySpec::default()
        },
    )
    .expect("query");
    let mut ids: Vec<String> = recs.into_iter().filter_map(|r| r.id).collect();
    ids.sort();
    ids
}

// Far in the future (2100-01-01, a whole minute) so wall-clock retention never
// ages the fixtures out; tests that need "now" pass it explicitly.
const T0: u64 = 4_102_444_800_000;

#[test]
fn rotates_compresses_prunes_and_aggregates_with_segment_skipping() {
    let tmp = TempDir::new("basic");
    let dir = &tmp.0;
    let mut store = LogFsStore::open(dir, Some(small_policy())).expect("open");
    for i in 0..80_u64 {
        store.write_legacy_row(&rec(i, T0)).expect("write");
        // Batches reach the active file at flush time; rotation is checked per batch.
        if i % 10 == 9 {
            store.flush().expect("flush");
        }
    }
    store.rotate_now(T0 + 90_000).expect("rotate");
    let st = stats_dir(dir).expect("stats");
    assert_eq!(st.total_records_in_cold, 80);
    assert!(st.compression_ratio > 2.0);
    let agg = aggregate_dir(
        dir,
        &AggregateSpec {
            filter: QuerySpec {
                service: Some("beta".into()),
                ..QuerySpec::default()
            },
            group_by: vec!["service".into(), "level".into()],
            bucket_ms: None,
            metric_field: Some("latency_ms".into()),
            top: 10,
        },
    )
    .expect("agg");
    assert_eq!(agg.matched_records, 40);
    assert!(agg.segments_pruned >= 1);
    assert!(agg.groups[0].metric.as_ref().expect("metric").p95 >= 20.0);
    let rep = store
        .maintain_report(T0 + 10_000_000, false)
        .expect("maintain");
    assert!(rep.pruned_by_age >= 1);
    assert_eq!(rep.health.cold_bytes, 0);
    assert_eq!(store::read_pruned(dir), Some(T0 + 79_000));
}

#[test]
fn second_owner_is_refused_and_maintain_reports_busy() {
    let tmp = TempDir::new("busy");
    let _owner = LogFsStore::open(&tmp.0, None).expect("first owner");
    assert!(matches!(
        LogFsStore::open(&tmp.0, None),
        Err(FsError::StreamBusy)
    ));
    let rep = maintain_dir(&tmp.0, None, now_epoch_ms(), true).expect("maintain");
    assert!(rep.owner_busy);
}

#[test]
fn records_are_readable_before_and_after_compression_exactly_once() {
    let tmp = TempDir::new("once");
    let dir = &tmp.0;
    let mut store = LogFsStore::open(dir, None).expect("open");
    for i in 0..10 {
        store.write_legacy_row(&rec(i, T0)).expect("write");
    }
    store.flush().expect("flush");
    assert_eq!(all_ids(dir).len(), 10);
    store.rotate_now(T0).expect("rotate");
    assert_eq!(all_ids(dir).len(), 10);
    assert!(!dir.join(active_name(1)).exists());
    assert!(dir.join(idx_name(1)).exists());
}

/// Recreate the on-disk state left by a crash at each compression step, then
/// open a new owner and check every record is readable exactly once.
#[test]
fn recovery_handles_every_interrupted_compression_step() {
    for step in 0..4 {
        let tmp = TempDir::new(&format!("recover.col.{step}"));
        let dir = &tmp.0;
        {
            let mut store = LogFsStore::open(dir, None).expect("open");
            for i in 0..20 {
                store.write_legacy_row(&rec(i, T0)).expect("write");
            }
            store.flush().expect("flush");
        }
        let active = dir.join(active_name(1));
        let raw = fs::read(&active).expect("active");
        let seg = dir.join(seg_name(1));
        let compressed = zstd::encode_all(&raw[..], 3).expect("compress");
        match step {
            // Crash while writing the temporary segment.
            0 => fs::write(dir.join(format!("{}.tmp", seg_name(1))), b"partial").expect("tmp"),
            // Crash after the segment rename, before the index.
            1 => fs::write(&seg, &compressed).expect("seg"),
            // Crash after the index, before the active file was removed.
            2 => {
                fs::write(&seg, &compressed).expect("seg");
                let meta = store::tests_summarize(&raw, &seg);
                atomic_write_json(&dir.join(idx_name(1)), &meta).expect("idx");
            }
            // Crash mid-write: a torn last line in the active file.
            _ => {
                let mut f = fs::OpenOptions::new()
                    .append(true)
                    .open(&active)
                    .expect("open");
                f.write_all(b"{\"ts_ms\":1,\"lev").expect("torn");
            }
        }
        assert_eq!(layout::list(dir).unwrap().unreadable, 0, "step {step}");
        // Readers already see each record once, even before recovery.
        assert_eq!(all_ids(dir).len(), 20, "step {step} before recovery");
        let mut store = LogFsStore::open(dir, None).expect("reopen");
        // The newest small raw file is reused as the active file; force the
        // rotation that a size or age trigger would cause.
        store.maintain_report(T0, true).expect("maintain");
        assert_eq!(all_ids(dir).len(), 20, "step {step} after recovery");
        assert!(!dir.join(format!("{}.tmp", seg_name(1))).exists());
        assert!(!active.exists(), "step {step}: finished file compressed");
        let sealed = seg.exists() || dir.join(col_name(1)).exists();
        assert!(sealed && dir.join(idx_name(1)).exists());
    }
}

#[test]
fn interrupted_retention_does_not_resurrect_expired_data() {
    let tmp = TempDir::new("noresurrect");
    let dir = &tmp.0;
    let mut store = LogFsStore::open(dir, None).expect("open");
    for i in 0..5 {
        store.write_legacy_row(&rec(i, T0)).expect("write");
    }
    store.rotate_now(T0).expect("rotate");
    drop(store);
    // Retention durably advanced `pruned.json` (private 0600) and removed the index, then died before the payload.
    crate::fs_security::atomic_write_private(
        &dir.join("pruned.json"),
        format!(r#"{{"pruned_effective_max_ms":{}}}"#, T0 + 4000).as_bytes(),
    )
    .expect("write pruned watermark");
    fs::remove_file(dir.join(idx_name(1))).expect("unlink idx");
    assert!(all_ids(dir).is_empty());
    let _store = LogFsStore::open(dir, None).expect("reopen");
    assert!(!dir.join(col_name(1)).exists());
    assert!(all_ids(dir).is_empty());
}

#[test]
fn retention_reclaims_a_raw_backlog_but_keeps_the_newest_file() {
    let tmp = TempDir::new("backlog");
    let dir = &tmp.0;
    fs::create_dir_all(dir).expect("dir");
    let mut line = Vec::new();
    serde_json::to_writer(&mut line, &rec(1, T0)).expect("ser");
    line.push(b'\n');
    for n in 1..=4 {
        let body: Vec<u8> = line.repeat(40);
        fs::write(dir.join(active_name(n)), body).expect("raw");
    }
    let policy = Policy {
        max_bytes: 8192 * 2,
        segment_bytes: 8192,
        ..small_policy()
    };
    store::retain(dir, &policy, T0).expect("retain");
    assert!(!dir.join(active_name(1)).exists());
    assert!(dir.join(active_name(4)).exists());
}

#[test]
fn retention_reads_an_unchanged_segment_only_once() {
    let tmp = TempDir::new("retain-once");
    let dir = &tmp.0;
    let mut store = LogFsStore::open(dir, None).expect("open");
    for n in 0..6 {
        store.write_legacy_row(&rec(n, T0)).expect("write");
        store.rotate_now(T0).expect("rotate");
    }
    drop(store);
    let reads = |policy: &Policy, now: u64| {
        let before = crate::TAGS_COMPUTED.get();
        let removed = store::retain(dir, policy, now).expect("retain");
        (removed, crate::TAGS_COMPUTED.get() - before)
    };
    let keep = Policy::default();
    // A version 7 index is trusted from the seal trailer of its payload.
    assert_eq!(reads(&keep, T0), ((0, 0), 0));
    assert_eq!(reads(&keep, T0), ((0, 0), 0), "nothing changed");

    let now = T0 + 2500 + keep.retain_seconds * 1000;
    assert_eq!(reads(&keep, now), ((3, 0), 0));

    // Damage is noticed, and a damaged segment is never removed.
    let damaged = dir.join(col_name(4));
    let len = fs::metadata(&damaged).expect("segment").len();
    let file = File::options().write(true).open(&damaged).expect("open");
    file.set_len(len / 2).expect("truncate");
    let later = now + 60_000;
    assert_eq!(reads(&keep, later).0, (2, 0));
    assert!(damaged.exists());
}

#[test]
fn legacy_layout_stays_readable_and_sidecar_file_field_is_not_trusted() {
    let tmp = TempDir::new("legacy");
    let dir = &tmp.0;
    fs::create_dir_all(dir).expect("dir");
    let mut lines = Vec::new();
    for i in 0..5 {
        serde_json::to_writer(&mut lines, &rec(i, T0)).expect("ser");
        lines.push(b'\n');
    }
    let base = "seg-0000000000000001-0000000000000002-0000";
    fs::write(
        dir.join(format!("{base}.jsonl.zst")),
        zstd::encode_all(&lines[..], 3).expect("z"),
    )
    .expect("seg");
    let meta = SegmentMeta {
        version: 1,
        // A hostile or stale `file` field must be ignored.
        file: "../../etc/passwd".into(),
        min_ts_ms: T0,
        max_ts_ms: T0 + 4000,
        record_count: 5,
        raw_bytes: lines.len() as u64,
        compressed_bytes: 10,
        level_counts: BTreeMap::new(),
        services: vec!["alpha".into()],
        has_traces: false,
        has_spans: false,
        has_codes: false,
        trace_bloom: None,
        span_bloom: None,
        code_bloom: None,
        search: None,
        payload_tag: None,
        seal: None,
        frames: None,
        format: None,
        counts: Vec::new(),
        raw_prefix_sha256: None,
        raw_prefix_len: None,
        footer_sha256: None,
        blocks: None,
        meta_checksum: None,
        catalog: None,
    };
    atomic_write_json(&dir.join(format!("{base}.meta.json")), &meta).expect("meta");
    let mut active = Vec::new();
    serde_json::to_writer(&mut active, &rec(5, T0)).expect("ser");
    active.extend_from_slice(b"\n{\"partial");
    fs::write(dir.join("active.jsonl"), active).expect("active");
    // Legacy (0.1) directories are read-only: readable, never owned or maintained.
    assert_eq!(all_ids(dir).len(), 6);
    assert!(matches!(
        LogFsStore::open(dir, None),
        Err(FsError::LegacyLayout)
    ));
    assert!(matches!(
        maintain_dir(dir, None, T0, true),
        Err(FsError::LegacyLayout)
    ));
    assert!(dir.join(format!("{base}.jsonl.zst")).exists());
}

#[test]
fn short_lived_owners_reuse_the_newest_raw_file() {
    let tmp = TempDir::new("reuse");
    let dir = &tmp.0;
    for i in 0..5 {
        let mut store = LogFsStore::open(dir, None).expect("open");
        store
            .write_legacy_row(&rec(i, now_epoch_ms()))
            .expect("write");
    }
    let raw: Vec<_> = fs::read_dir(dir)
        .expect("dir")
        .filter_map(Result::ok)
        .filter(|e| {
            let n = e.file_name().to_string_lossy().into_owned();
            matches!(
                crate::layout::parse_store_name(&n),
                Some(crate::layout::StoreName::Active(_))
            )
        })
        .collect();
    assert_eq!(raw.len(), 1);
    assert_eq!(all_ids(dir).len(), 5);
}

#[test]
fn service_filter_matches_the_same_records_before_and_after_compression() {
    let tmp = TempDir::new("svc");
    let dir = &tmp.0;
    let mut store = LogFsStore::open(dir, None).expect("open");
    let mut r = rec(1, T0);
    r.service = "api.service".into();
    store.write_legacy_row(&r).expect("write");
    store.flush().expect("flush");
    let spec = QuerySpec {
        service: Some("api".into()),
        ..QuerySpec::default()
    };
    assert_eq!(query_dir(dir, &spec).expect("q").0.len(), 1);
    store.rotate_now(T0).expect("rotate");
    assert_eq!(query_dir(dir, &spec).expect("q").0.len(), 1);
}

#[test]
fn tail_returns_the_newest_records_in_order() {
    let tmp = TempDir::new("tail");
    let dir = &tmp.0;
    let mut store = LogFsStore::open(dir, None).expect("open");
    for i in 0..30 {
        store.write_legacy_row(&rec(i, T0)).expect("write");
        if i == 19 {
            store.rotate_now(T0).expect("rotate");
        }
    }
    store.flush().expect("flush");
    let ids: Vec<String> = tail_dir(dir, 15, &interactive())
        .expect("tail")
        .records
        .into_iter()
        .filter_map(|r| r.id)
        .collect();
    let want: Vec<String> = (15..30).map(|i| format!("rec-{i}")).collect();
    assert_eq!(ids, want);
}

#[test]
fn corrupted_segment_is_skipped_and_reported() {
    let tmp = TempDir::new("corrupt");
    let dir = &tmp.0;
    let mut store = LogFsStore::open(dir, None).expect("open");
    for i in 0..10 {
        store.write_legacy_row(&rec(i, T0)).expect("write");
    }
    store.rotate_now(T0).expect("rotate");
    for i in 10..15 {
        store.write_legacy_row(&rec(i, T0)).expect("write");
    }
    store.flush().expect("flush");
    fs::write(dir.join(col_name(1)), b"not zstd").expect("corrupt");
    let agg = aggregate_dir(dir, &AggregateSpec::default()).expect("agg");
    assert_eq!(agg.segments_unreadable, 1);
    assert_eq!(agg.matched_records, 5);
}

#[test]
fn async_writer_never_blocks_and_flushes_on_drop() {
    let tmp = TempDir::new("async");
    let dir = &tmp.0;
    {
        let writer = AsyncLogWriter::open(
            dir,
            None,
            &WriterOptions {
                flush_interval: Duration::from_millis(20),
                ..WriterOptions::default()
            },
        )
        .expect("open");
        let handle = writer.handle();
        let clone = handle.clone();
        for i in 0..500 {
            assert!(handle.write_legacy_row(&rec(i, T0)));
        }
        writer.flush();
        assert_eq!(all_ids(dir).len(), 500);
        drop(writer);
        // Logging after close is refused and counted, never silently lost.
        assert!(!clone.write_legacy_row(&rec(999, T0)));
    }
    assert_eq!(all_ids(dir).len(), 500);
    // The next owner continues the file and compresses it on rotation.
    let mut store = LogFsStore::open(dir, None).expect("reopen");
    store
        .maintain_report(now_epoch_ms(), true)
        .expect("maintain");
    assert_eq!(all_ids(dir).len(), 500);
    assert!(!dir.join(active_name(1)).exists());
}

#[test]
fn async_writer_drops_and_counts_when_the_queue_is_full() {
    let tmp = TempDir::new("full");
    let writer = AsyncLogWriter::open(
        &tmp.0,
        None,
        &WriterOptions {
            flush_interval: Duration::from_hours(1),
            max_queued_bytes: 2048,
            ..WriterOptions::default()
        },
    )
    .expect("open");
    let handle = writer.handle();
    let accepted = (0..100)
        .filter(|&i| handle.write_legacy_row(&rec(i, T0)))
        .count();
    assert!(accepted < 100);
    assert_eq!(
        handle
            .stats()
            .dropped_queue_full
            .load(std::sync::atomic::Ordering::Relaxed),
        100 - accepted as u64
    );
}

#[test]
fn oversized_records_are_rejected_before_full_serialization() {
    let tmp = TempDir::new("big");
    let writer = AsyncLogWriter::open(
        &tmp.0,
        None,
        &WriterOptions {
            max_record_bytes: 512,
            ..WriterOptions::default()
        },
    )
    .expect("open");
    let handle = writer.handle();
    let mut big = rec(1, T0);
    big.msg = "x".repeat(10_000);
    assert!(!handle.write_legacy_row(&big));
    assert_eq!(
        handle
            .stats()
            .dropped_too_large
            .load(std::sync::atomic::Ordering::Relaxed),
        1
    );
    assert!(handle.write_legacy_row(&rec(2, T0)));
}

#[test]
fn query_reports_unreadable_and_retention_gaps_as_incomplete() {
    let tmp = TempDir::new("incomplete");
    let dir = &tmp.0;
    let mut store = LogFsStore::open(dir, Some(small_policy())).expect("open");
    for i in 0..10 {
        store.write_legacy_row(&rec(i, T0)).expect("write");
    }
    store.rotate_now(T0).expect("rotate");
    let all = QuerySpec::default();
    assert!(!query_dir_report(dir, &all).expect("q").incomplete());
    let orig_seg = fs::read(dir.join(col_name(1))).expect("orig seg");
    fs::write(dir.join(col_name(1)), b"not zstd").expect("corrupt");
    assert!(query_dir_report(dir, &all).expect("q").incomplete());
    // R14#10: a mismatched/corrupted payload must NOT be blindly age-evicted via its old sidecar.
    store
        .maintain_report(T0 + 10_000_000, false)
        .expect("preserve mismatched");
    assert!(dir.join(col_name(1)).exists());
    // Restore the valid segment and verify age retention prunes it and records `retention_gap`.
    fs::write(dir.join(col_name(1)), orig_seg).expect("restore seg");
    store
        .maintain_report(T0 + 10_000_000, false)
        .expect("prune");
    let report = query_dir_report(dir, &all).expect("q");
    assert!(report.retention_gap);
    let recent = QuerySpec {
        from_ms: Some(T0 + 9_000_000),
        ..QuerySpec::default()
    };
    assert!(!query_dir_report(dir, &recent).expect("q").retention_gap);
}

fn active_text(dir: &Path, n: u64) -> String {
    fs::read_to_string(dir.join(active_name(n))).expect("read active")
}

#[test]
fn files_hold_definition_lines_and_records() {
    let tmp = TempDir::new("lines");
    let dir = &tmp.0;
    let mut store = LogFsStore::open(dir, None).expect("open");
    for i in 0..3 {
        store.write_legacy_row(&rec(i, T0)).expect("write");
    }
    store.write_legacy_row(&rec(45, T0)).expect("write");
    store.flush().expect("flush");
    let text = active_text(dir, 1);
    assert!(matches!(
        vela_core::classify(text.lines().next().unwrap()),
        Some(vela_core::Line::Epoch(_, 0))
    ));
    let lines: Vec<&str> = text.lines().skip(1).collect();
    assert!(
        lines[0].starts_with(r#"{"vela_def":"res","id":1"#),
        "{}",
        lines[0]
    );
    assert!(lines[1].contains(r#""res":1"#), "{}", lines[1]);
    assert!(lines[1].contains("time_unix_nano"));
    // The second service gets its own definition before its first record.
    assert_eq!(text.matches(r#""vela_def":"res""#).count(), 2);
    let (recs, _) = query_dir(dir, &QuerySpec::default()).expect("query");
    let services: Vec<&str> = recs.iter().map(|r| r.service.as_str()).collect();
    assert_eq!(services, ["alpha", "alpha", "alpha", "beta"]);
    assert_eq!(recs[0].id.as_deref(), Some("rec-0"));
    assert_eq!(recs[0].code.as_deref(), Some("E_TIMEOUT"));
    assert_eq!(recs[0].ts_ms, T0);
}

#[test]
fn definitions_are_reemitted_per_file_after_rotation_and_reuse() {
    let tmp = TempDir::new("reemit");
    let dir = &tmp.0;
    {
        let mut store = LogFsStore::open(dir, None).expect("open");
        store.write_legacy_row(&rec(0, T0)).expect("write");
        store.rotate_now(T0).expect("rotate");
        store.write_legacy_row(&rec(1, T0)).expect("write");
        store.flush().expect("flush");
        assert!(active_text(dir, 2).starts_with(r#"{"vela_def""#));
    }
    // A new owner reuses active-2 and must not rely on the old owner's ids.
    let mut store = LogFsStore::open(dir, None).expect("reopen");
    store.write_legacy_row(&rec(2, T0)).expect("write");
    store.flush().expect("flush");
    let text = active_text(dir, 2);
    assert_eq!(text.matches(r#""vela_def":"res""#).count(), 2, "{text}");
    let (recs, _) = query_dir(dir, &QuerySpec::default()).expect("query");
    assert_eq!(recs.len(), 3);
    assert!(recs.iter().all(|r| r.service == "alpha"));
}

#[test]
fn legacy_rows_and_records_mix_in_one_file() {
    let tmp = TempDir::new("mix");
    let dir = &tmp.0;
    fs::create_dir_all(dir).expect("mkdir");
    let mut f = File::create(dir.join(active_name(1))).expect("create");
    writeln!(f, "{}", serde_json::to_string(&rec(0, T0)).expect("json")).expect("w");
    writeln!(
        f,
        r#"{{"vela_def":"res","id":7,"resource":{{"attributes":{{"service.name":"gamma"}}}}}}"#
    )
    .expect("w");
    writeln!(
        f,
        r#"{{"time_unix_nano":{},"received_unix_nano":1,"severity_number":17,"body":"boom","res":7}}"#,
        T0 * 1_000_000
    )
    .expect("w");
    // Unknown definition id: the record keeps an empty service.
    writeln!(
        f,
        r#"{{"received_unix_nano":{},"body":"orphan","res":9}}"#,
        T0 * 1_000_000
    )
    .expect("w");
    drop(f);
    let (recs, _) = query_dir(dir, &QuerySpec::default()).expect("query");
    assert_eq!(recs.len(), 3);
    assert_eq!(recs[0].service, "alpha");
    assert_eq!(recs[1].service, "gamma");
    assert_eq!(recs[1].level, Severity::Error);
    assert_eq!(recs[1].msg, "boom");
    assert_eq!(recs[2].msg, "orphan");
}

#[test]
fn write_keeps_resource_and_scope_definitions() {
    let tmp = TempDir::new("def");
    let dir = &tmp.0;
    let mut store = LogFsStore::open(dir, None).expect("open");
    let mut def = vela_core::Definition::service("api");
    def.scope = Some(serde_json::from_value(json!({"name": "http"})).expect("scope"));
    let def = std::sync::Arc::new(def);
    let mut r = vela_core::LogRecord::from_row(&rec(1, T0), 1);
    r.res = Some(99);
    store.write(&r, Some(&def)).expect("write");
    store.write(&r, Some(&def)).expect("write");
    store.flush().expect("flush");
    let text = active_text(dir, 1);
    assert_eq!(text.matches(r#""vela_def":"res""#).count(), 1, "{text}");
    assert!(text.contains(r#""name":"http""#));
    assert!(!text.contains(r#""res":99"#));
    let (recs, _) = query_dir(dir, &QuerySpec::default()).expect("query");
    assert_eq!(recs.len(), 2);
    assert_eq!(recs[0].service, "api");
}

fn metric_job(emitter: &str) -> MetricJob {
    let mut job = MetricJob::new(emitter, 60_000);
    job.group_by = vec!["service".into()];
    job.metric_field = Some("latency_ms".into());
    job
}

fn sum_of(report: &MetricsReport, name: &str, service: &str) -> i64 {
    report
        .series
        .iter()
        .find(|s| s.name == name && s.attributes.get("service") == Some(&json!(service)))
        .and_then(|s| s.value.as_ref())
        .and_then(serde_json::Value::as_i64)
        .unwrap_or(0)
}

fn write_logs(dir: &Path, n: u64) {
    let mut store = LogFsStore::open(dir, None).expect("open");
    for i in 0..n {
        store.write_legacy_row(&rec(i, T0)).expect("write");
    }
    store.flush().expect("flush");
}

#[test]
fn emitted_metric_intervals_are_idempotent_and_readable() {
    let tmp = TempDir::new("metrics");
    let logs = tmp.0.join("logs");
    let out = tmp.0.join("metrics-out");
    write_logs(&logs, 80);
    let job = metric_job("api-summary");
    let now = T0 + 10 * 60_000;
    let q = MetricsQuery {
        from_ms: T0 - 60_000,
        to_ms: T0 + 3 * 60_000,
        ..MetricsQuery::default()
    };
    for _ in 0..2 {
        let report = emit_metrics(
            std::slice::from_ref(&logs),
            &out,
            &job,
            now,
            Some(T0 - 60_000),
            None,
        )
        .expect("emit");
        assert_eq!(report.records_matched, 80);
        let read = read_metrics(&out, &q).expect("read");
        // Recomputing replaces intervals instead of adding to them.
        assert_eq!(sum_of(&read, "vela.logs.records", "alpha"), 40);
        assert_eq!(sum_of(&read, "vela.logs.records", "beta"), 40);
        assert_eq!(sum_of(&read, "vela.logs.errors", "alpha"), 4);
        assert_eq!(read.coverage, "complete", "{:?}", read.intervals_incomplete);
        let hist = read
            .series
            .iter()
            .find(|s| s.name == "vela.logs.latency_ms" && s.attributes["service"] == "alpha")
            .and_then(|s| s.histogram.clone())
            .expect("histogram");
        assert_eq!(hist.count, 40);
        assert!((hist.min.unwrap() - 10.0).abs() < 1e-9 && (hist.max.unwrap() - 34.0).abs() < 1e-9);
    }
    // A wider read window reports the intervals nobody computed as missing.
    let wide = read_metrics(
        &out,
        &MetricsQuery {
            from_ms: T0 - 10 * 60_000,
            to_ms: T0 + 3 * 60_000,
            ..MetricsQuery::default()
        },
    )
    .expect("read");
    assert_eq!(wide.coverage, "partial");
    assert!(
        wide.intervals_incomplete
            .iter()
            .all(|i| i.status == IntervalStatus::Missing)
    );

    let mut changed = job.clone();
    changed.group_by = vec!["level".into()];
    assert!(matches!(
        emit_metrics(&[logs], &out, &changed, now, None, None),
        Err(FsError::JobChanged(_))
    ));
}

#[test]
fn weaker_recomputation_keeps_stored_points_as_stale() {
    let tmp = TempDir::new("metrics-stale");
    let logs = tmp.0.join("logs");
    let out = tmp.0.join("out");
    write_logs(&logs, 80);
    let job = metric_job("e1");
    let now = T0 + 10 * 60_000;
    emit_metrics(
        std::slice::from_ref(&logs),
        &out,
        &job,
        now,
        Some(T0 - 60_000),
        None,
    )
    .expect("emit");
    // Pretend retention removed everything up to the end of the data.
    fs::write(
        logs.join("pruned.json"),
        format!(r#"{{"pruned_effective_max_ms":{}}}"#, T0 + 90_000),
    )
    .expect("pruned");
    let report = emit_metrics(&[logs], &out, &job, now, Some(T0 - 60_000), None).expect("emit");
    assert!(report.intervals_stale >= 2, "{report:?}");
    let read = read_metrics(
        &out,
        &MetricsQuery {
            from_ms: T0 - 60_000,
            to_ms: T0 + 3 * 60_000,
            ..MetricsQuery::default()
        },
    )
    .expect("read");
    assert_eq!(read.coverage, "partial");
    assert!(
        read.intervals_incomplete
            .iter()
            .any(|i| i.status == IntervalStatus::Stale)
    );
    // The stored counts survive.
    assert_eq!(sum_of(&read, "vela.logs.records", "alpha"), 40);
}

#[test]
fn series_beyond_the_cap_go_to_the_overflow_series() {
    let tmp = TempDir::new("metrics-cap");
    let logs = tmp.0.join("logs");
    let out = tmp.0.join("out");
    write_logs(&logs, 30);
    let mut job = metric_job("cap");
    job.group_by = vec!["latency_ms".into()];
    job.max_points_per_metric = 5;
    emit_metrics(
        &[logs],
        &out,
        &job,
        T0 + 10 * 60_000,
        Some(T0 - 60_000),
        None,
    )
    .expect("emit");
    let read = read_metrics(
        &out,
        &MetricsQuery {
            from_ms: T0 - 60_000,
            to_ms: T0 + 60_000,
            names: vec!["vela.logs.records".into()],
            ..MetricsQuery::default()
        },
    )
    .expect("read");
    let value = |s: &SeriesSummary| s.value.as_ref().and_then(serde_json::Value::as_i64);
    let overflow: i64 = read
        .series
        .iter()
        .filter(|s| s.attributes.get("otel.metric.overflow") == Some(&json!(true)))
        .filter_map(value)
        .sum();
    let total: i64 = read.series.iter().filter_map(value).sum();
    assert_eq!(total, 30);
    assert!(overflow > 0);
    // The cap holds per interval file.
    let edir = out.join("metrics").join("cap");
    for entry in fs::read_dir(&edir).expect("dir").flatten() {
        if entry.file_name() == "job.json" || entry.file_name() == "owner.lock" {
            continue;
        }
        let file: IntervalFile =
            serde_json::from_slice(&fs::read(entry.path()).expect("read")).expect("json");
        let series = file
            .points
            .iter()
            .filter(|p| p.name == "vela.logs.records")
            .count();
        assert!(series <= 5, "{series}");
    }
}

#[test]
fn query_limit_returns_the_newest_matches() {
    let tmp = TempDir::new("newest");
    let dir = &tmp.0;
    let mut store = LogFsStore::open(dir, Some(small_policy())).expect("open");
    for i in 0..30 {
        store.write_legacy_row(&rec(i, T0)).expect("write");
        if i % 10 == 9 {
            store.rotate_now(T0).expect("rotate");
        }
    }
    store.flush().expect("flush");
    let report = query_dir_report(
        dir,
        &QuerySpec {
            limit: 5,
            ..QuerySpec::default()
        },
    )
    .expect("query");
    let ids: Vec<_> = report.records.iter().filter_map(|r| r.id.clone()).collect();
    assert_eq!(ids, ["rec-25", "rec-26", "rec-27", "rec-28", "rec-29"]);
    assert!(report.truncated);
}

#[test]
fn missing_or_weaker_inputs_never_replace_stored_intervals() {
    let tmp = TempDir::new("metrics-missing");
    let logs = tmp.0.join("logs");
    let out = tmp.0.join("out");
    write_logs(&logs, 80);
    let job = metric_job("m1");
    let now = T0 + 10 * 60_000;
    emit_metrics(
        std::slice::from_ref(&logs),
        &out,
        &job,
        now,
        Some(T0 - 60_000),
        None,
    )
    .expect("emit");
    fs::rename(&logs, tmp.0.join("moved")).expect("move");
    let report = emit_metrics(&[logs], &out, &job, now, Some(T0 - 60_000), None).expect("emit");
    assert!(report.intervals_stale > 0, "{report:?}");
    let read = read_metrics(
        &out,
        &MetricsQuery {
            from_ms: T0 - 60_000,
            to_ms: T0 + 3 * 60_000,
            ..MetricsQuery::default()
        },
    )
    .expect("read");
    assert_eq!(sum_of(&read, "vela.logs.records", "alpha"), 40);
    // A different input under the same emitter is refused.
    assert!(matches!(
        emit_metrics(&[tmp.0.join("moved")], &out, &job, now, None, None),
        Err(FsError::JobChanged(_))
    ));
    // Metrics may not be written into a log stream.
    assert!(matches!(
        emit_metrics(
            &[tmp.0.join("moved")],
            &tmp.0.join("moved").join("m"),
            &metric_job("m2"),
            now,
            None,
            None
        ),
        Err(FsError::InvalidJob(_))
    ));
    // Unknown emitters are reported, not silently complete.
    let none = read_metrics(
        &out,
        &MetricsQuery {
            emitter: Some("nope".into()),
            from_ms: T0,
            to_ms: T0 + 60_000,
            ..MetricsQuery::default()
        },
    )
    .expect("read");
    assert_eq!(none.coverage, "partial");
}

#[test]
fn a_late_old_record_in_the_active_file_does_not_hide_newer_segments() {
    let tmp = TempDir::new("late");
    let dir = &tmp.0;
    let mut store = LogFsStore::open(dir, Some(small_policy())).expect("open");
    store.write_legacy_row(&rec(50, T0)).expect("write");
    store.rotate_now(T0).expect("rotate");
    // Arrives later but carries an older source time.
    store.write_legacy_row(&rec(1, T0)).expect("write");
    store.flush().expect("flush");
    let report = query_dir_report(
        dir,
        &QuerySpec {
            limit: 1,
            ..QuerySpec::default()
        },
    )
    .expect("query");
    assert_eq!(report.records[0].id.as_deref(), Some("rec-50"));
    assert!(report.truncated);
}

#[test]
fn many_definitions_roll_files_instead_of_exceeding_the_reader_cap() {
    let tmp = TempDir::new("manydefs");
    let dir = &tmp.0;
    let mut policy = small_policy();
    policy.segment_bytes = 64 * 1024 * 1024;
    policy.max_bytes = 256 * 1024 * 1024;
    let mut store = LogFsStore::open(dir, Some(policy)).expect("open");
    for i in 0..5000_u64 {
        let mut r = rec(i, T0);
        r.service = format!("svc-{i}");
        store.write_legacy_row(&r).expect("write");
    }
    store.flush().expect("flush");
    let (recs, _) = query_dir(
        dir,
        &QuerySpec {
            limit: 10_000,
            max_bytes: usize::MAX,
            ..QuerySpec::default()
        },
    )
    .expect("query");
    assert_eq!(recs.len(), 5000);
    assert!(recs.iter().all(|r| r.service.starts_with("svc-")));
}

struct UpstreamTimeout {
    route: &'static str,
    latency_ms: i64,
}

impl vela_core::LogEvent for UpstreamTimeout {
    const NAME: &'static str = "http.upstream_timeout";
    const SEVERITY: Severity = Severity::Error;
    fn attrs(&self) -> Vec<vela_core::Attr> {
        vec![
            vela_core::Attr::str("http.route", self.route),
            vela_core::Attr::int("latency_ms", self.latency_ms),
        ]
    }
}

#[test]
fn logger_writes_typed_records_under_its_registered_resource() {
    use vela_core::{Attr, Resource};
    let tmp = TempDir::new("logger");
    let dir = &tmp.0;
    {
        let writer = AsyncLogWriter::open(dir, None, &WriterOptions::default()).expect("open");
        let log = writer.logger(Resource::service("api").attr("host.name", "node-1"));
        assert!(log.error(
            "upstream timeout",
            &[Attr::str("http.route", "/v1"), Attr::int("latency_ms", 120)]
        ));
        assert!(log.event(&UpstreamTimeout {
            route: "/v2",
            latency_ms: 900
        }));
        let http = log.scope("http");
        assert!(http.info("ok", &[]));
    }
    let report = query_dir_report(
        dir,
        &QuerySpec {
            filter: Some(
                vela_core::Filter::parse("service = api and resource.host.name = 'node-1'")
                    .expect("filter"),
            ),
            ..QuerySpec::default()
        },
    )
    .expect("query");
    assert_eq!(report.records.len(), 3);
    let timeout = &report.records[1];
    assert_eq!(timeout.level, Severity::Error);
    assert_eq!(timeout.code.as_deref(), Some("http.upstream_timeout"));
    assert_eq!(timeout.fields["latency_ms"], json!(900));
    assert_eq!(report.records[2].fields["scope.name"], json!("http"));
    let text = fs::read_to_string(dir.join(active_name(1))).expect("read");
    assert!(
        text.contains(r#""event_name":"http.upstream_timeout""#),
        "{text}"
    );
}

#[test]
fn logger_rejects_invalid_input_and_counts_it() {
    use std::sync::atomic::Ordering;
    use vela_core::{Attr, AttrValue, Resource};
    let tmp = TempDir::new("logger-invalid");
    let writer = AsyncLogWriter::open(&tmp.0, None, &WriterOptions::default()).expect("open");
    let mut deep = AttrValue::Int(1);
    for _ in 0..9 {
        deep = AttrValue::Array(vec![deep]);
    }
    let log = writer.logger(Resource::service("api"));
    assert!(!log.info("deep", &[Attr::new("x", deep.clone())]));
    assert!(!writer.logger(Resource::service("")).info("no service", &[]));
    assert!(
        !writer
            .logger(Resource::service("api").attr("x", deep))
            .info("deep resource", &[])
    );
    assert!(log.info("ok", &[]));
    assert_eq!(log.stats().dropped_invalid.load(Ordering::Relaxed), 3);
}

#[test]
fn cli_rejects_reserved_otlp_emitter_namespace() {
    let tmp = TempDir::new("otlp-ns");
    let logs = tmp.0.join("logs");
    let out = tmp.0.join("out");
    let _store = LogFsStore::open(&logs, None).expect("open");
    let job = MetricJob::new("otlp-svc", 60_000);
    let err = emit_metrics(&[logs], &out, &job, 120_000, None, None).unwrap_err();
    assert!(matches!(err, FsError::InvalidJob(_)));
}

#[test]
fn eviction_retires_duplicate_raw_generation_without_resurrection() {
    let tmp = TempDir::new("dup-raw");
    let dir = &tmp.0;
    {
        let mut store = LogFsStore::open(dir, None).expect("open");
        store.write_legacy_row(&rec(0, 10_000)).expect("write");
        store.maintain_report(10_000, true).expect("compress");
    }
    let listing = list_dir(dir).expect("list");
    assert_eq!(listing.segments.len(), 1);
    let seg_name = listing.segments[0]
        .0
        .file_name()
        .unwrap()
        .to_str()
        .unwrap()
        .to_owned();
    // Simulate a crash that left the exact uncompressed `active-1.jsonl` alongside `seg-1.jsonl.zst`+`seg-1.idx.json`.
    let raw_dup = dir.join(active_name(1));
    let mut decompressed = Vec::new();
    std::io::Read::read_to_end(
        &mut crate::unverified_text(&dir.join(&seg_name), |file| Box::new(file)).unwrap(),
        &mut decompressed,
    )
    .expect("decompress seg");
    crate::fs_security::atomic_write_private(&raw_dup, &decompressed).expect("write dup raw");
    let freed = evict_oldest_segment_locked(dir, &seg_name).expect("evict");
    assert!(freed > 0);
    assert!(
        !raw_dup.exists(),
        "duplicate raw generation must be removed"
    );
    let (rows, _) = query_dir(dir, &QuerySpec::default()).expect("query");
    assert!(rows.is_empty(), "evicted data must not be resurrected");
    assert!(
        pruned_watermark(dir).is_some(),
        "pruned watermark must be recorded"
    );
}

#[test]
fn offline_metric_aggregation_marks_precision_loss_as_partial() {
    let tmp = TempDir::new("partial-agg");
    let out = &tmp.0;
    let edir = out.join("metrics").join("otlp-svc");
    ensure_otlp_job_record(&edir, "otlp-svc", 60_000).expect("job");
    // Interval 1: large integer > 2^53. Interval 2: float 0.5 -> mixed int/float loses precision.
    for (k, val) in [
        (1_u64, vela_core::Number::int((1_i64 << 54) + 1)),
        (2_u64, vela_core::Number::double(0.5)),
    ] {
        let f = IntervalFile {
            schema: "vela-metric-interval".into(),
            emitter: "otlp-svc".into(),
            job_hash: OTLP_INGEST_JOB_HASH.into(),
            interval_ms: 60_000,
            k,
            status: IntervalStatus::Complete,
            stale_reason: None,
            coverage: Coverage {
                complete: true,
                unreadable_files: 0,
                retention_gap: false,
                pruned_until_ms: None,
            },
            computed_unix_nano: (k + 1) * 60_000 * 1_000_000,
            points: vec![vela_core::DataPoint {
                name: "big.sum".into(),
                attributes: serde_json::Map::new(),
                stream_meta: serde_json::Map::new(),
                start_time_unix_nano: k * 60_000 * 1_000_000,
                time_unix_nano: (k + 1) * 60_000 * 1_000_000,
                value: vela_core::PointValue::Sum(val),
            }],
        };
        crate::atomic_write_json(&edir.join(format!("{k:020}.json")), &f).expect("write");
    }
    let report = read_metrics(
        out,
        &MetricsQuery {
            emitter: Some("otlp-svc".into()),
            names: Vec::new(),
            from_ms: 60_000,
            to_ms: 180_000,
            combine_emitters: false,
        },
    )
    .expect("read");
    assert_eq!(report.coverage, "partial");
    assert!(!report.reasons.is_empty());
}

#[test]
fn len_sidecar_bounds_committed_prefix_and_prevents_reopen() {
    let dir = TempDir::new("len-sidecar");
    let def = std::sync::Arc::new(vela_core::Definition::service("sidecar-svc"));
    let base_ns = now_epoch_ms().saturating_sub(10_000) * 1_000_000;
    let rec1 = vela_core::LogRecord {
        time_unix_nano: Some(base_ns + 1_000_000_000),
        observed_time_unix_nano: Some(base_ns + 1_000_000_000),
        severity_number: Some(9),
        severity_text: Some("INFO".into()),
        body: Some(json!("committed-line")),
        ..vela_core::LogRecord::default()
    };
    let rec2 = vela_core::LogRecord {
        time_unix_nano: Some(base_ns + 2_000_000_000),
        observed_time_unix_nano: Some(base_ns + 2_000_000_000),
        severity_number: Some(9),
        severity_text: Some("INFO".into()),
        body: Some(json!("uncommitted-tail")),
        ..vela_core::LogRecord::default()
    };
    let rec3 = vela_core::LogRecord {
        time_unix_nano: Some(base_ns + 3_000_000_000),
        observed_time_unix_nano: Some(base_ns + 3_000_000_000),
        severity_number: Some(9),
        severity_text: Some("INFO".into()),
        body: Some(json!("after-reopen")),
        ..vela_core::LogRecord::default()
    };

    // Write rec1 via real writer so active-000001.jsonl has a valid def + rec1 prefix.
    {
        let writer = AsyncLogWriter::open(&dir.0, None, &WriterOptions::default()).unwrap();
        let (outs, _) = writer.write_batch_sync(&[(std::sync::Arc::clone(&def), rec1)]);
        assert_eq!(outs, vec![WriteOutcome::Accepted]);
        writer.flush();
    }
    let active_path = dir.0.join(active_name(1));
    let committed_bytes = fs::read(&active_path).unwrap();
    let committed_len = committed_bytes.len() as u64;

    // Simulate a torn uncommitted tail written after `committed_len` and bounded by `.len` sidecar.
    {
        let mut f = fs::OpenOptions::new()
            .append(true)
            .open(&active_path)
            .unwrap();
        let tail_line = serde_json::to_string(&rec2).unwrap();
        writeln!(f, "{tail_line}").unwrap();
    }
    fs::write(
        dir.0.join(format!("{}.len", active_name(1))),
        committed_len.to_string(),
    )
    .unwrap();

    // Querying must only see the committed prefix, never the uncommitted tail.
    let rep = query_dir_report(&dir.0, &QuerySpec::default()).unwrap();
    assert_eq!(rep.records.len(), 1);
    assert_eq!(rep.records[0].msg, "committed-line");
    assert_eq!(rep.unreadable, 0);

    // Reopening the store must NOT append to the `.len`-bounded active file; it rotates to gen 2.
    {
        let writer = AsyncLogWriter::open(&dir.0, None, &WriterOptions::default()).unwrap();
        let (outs, _) = writer.write_batch_sync(&[(std::sync::Arc::clone(&def), rec3)]);
        assert_eq!(outs, vec![WriteOutcome::Accepted]);
        writer.flush();
    }
    assert!(dir.0.join(active_name(2)).exists());

    let (after, _) = query_dir(&dir.0, &QuerySpec::default()).unwrap();
    let msgs: Vec<&str> = after.iter().map(|r| r.msg.as_str()).collect();
    assert!(msgs.contains(&"committed-line"), "{msgs:?}");
    assert!(msgs.contains(&"after-reopen"), "{msgs:?}");
    assert!(!msgs.contains(&"uncommitted-tail"), "{msgs:?}");
}

#[test]
fn normalize_legacy_otlp_point_requires_legacy_provenance() {
    let mut gauge = vela_core::DataPoint {
        name: "cpu.load".into(),
        attributes: {
            let mut m = serde_json::Map::new();
            m.insert("vela.monotonic".into(), json!(false));
            m.insert("vela.unit".into(), json!("1"));
            m.insert("vela.service".into(), json!("user-tag"));
            m
        },
        stream_meta: serde_json::Map::new(),
        start_time_unix_nano: 0,
        time_unix_nano: 1_000_000_000,
        value: vela_core::PointValue::Gauge(vela_core::Number::int(5)),
    };
    // Gauge on regular emitter has no legacy provenance -> user `vela.*` attributes remain intact!
    normalize_legacy_otlp_point("vela-metric-interval-v1", "otlp-payments", &mut gauge);
    assert!(gauge.stream_meta.is_empty());
    assert!(gauge.attributes.contains_key("vela.monotonic"));
    assert!(gauge.attributes.contains_key("vela.unit"));
    assert!(gauge.attributes.contains_key("vela.service"));
}

#[test]
fn sealed_raw_eviction_never_unlinks_live_active_file() {
    let tmp = TempDir::new("sealed_pin");
    let writer = AsyncLogWriter::open(&tmp.0, None, &WriterOptions::default()).expect("open");
    let log = writer.logger(vela_core::Resource::service("api"));
    assert!(log.log(Severity::Info, "live-record", &[]));
    writer.flush();
    // Only the live active file exists -> must return 0 and keep it intact!
    assert_eq!(writer.evict_oldest_sealed_raw().expect("evict"), 0);
    let (rows, _) = query_dir(&tmp.0, &QuerySpec::default()).expect("query");
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].msg, "live-record");
}

#[test]
fn corrupt_vela_def_raw_line_blocks_compression_and_reports_unreadable() {
    let tmp = TempDir::new("corrupt_def");
    fs::create_dir_all(&tmp.0).unwrap();
    let raw_path = tmp.0.join("active-00000000000000000001.jsonl");
    let good = serde_json::to_string(&rec(1, T0)).unwrap();
    // Malformed line containing `"vela_def"` must NOT be exempted as a valid definition (R7#8).
    let content = format!("{good}\n{{\"vela_def\":\"res\",\"id\":\"bad\"}}\n");
    fs::write(&raw_path, content).expect("write");
    assert!(crate::store::compress(&tmp.0, 1, 1).is_err());
    assert!(
        oldest_evictable_raw_dir(&tmp.0, true)
            .expect("scan")
            .is_none()
    );
    let rep = query_dir_report(&tmp.0, &QuerySpec::default()).expect("query");
    assert!(rep.unreadable >= 1, "expected unreadable >= 1, got {rep:?}");
}

#[test]
fn query_dir_report_enforces_max_bytes_on_first_row_and_legacy_overflow_migrates_service() {
    let tmp = TempDir::new("cap_first");
    let mut store = LogFsStore::open(&tmp.0, None).expect("open");
    let mut big = rec(1, T0);
    big.msg = "x".repeat(400);
    store.write_legacy_row(&big).expect("write");
    store.flush().expect("flush");
    let rep = query_dir_report(
        &tmp.0,
        &QuerySpec {
            max_bytes: 50,
            ..QuerySpec::default()
        },
    )
    .expect("query");
    assert!(
        rep.records.is_empty(),
        "oversized first row must be omitted"
    );
    assert!(
        rep.truncated,
        "omitted oversized row must set truncated=true"
    );

    // Legacy v1 `otlp-_other` gauge with only `service.name` + `vela.service` migrates `vela.service` (R7#15).
    let mut overflow_gauge = vela_core::DataPoint {
        name: "mem.bytes".into(),
        attributes: {
            let mut m = serde_json::Map::new();
            m.insert("vela.service".into(), json!("overflow-svc"));
            m
        },
        stream_meta: serde_json::Map::new(),
        start_time_unix_nano: 0,
        time_unix_nano: 1_000_000_000,
        value: vela_core::PointValue::Gauge(vela_core::Number::int(42)),
    };
    normalize_legacy_otlp_point(
        "vela-metric-interval-v1",
        "otlp-_other",
        &mut overflow_gauge,
    );
    assert_eq!(
        overflow_gauge
            .stream_meta
            .get("service")
            .and_then(|v| v.as_str()),
        Some("overflow-svc")
    );
    assert!(!overflow_gauge.attributes.contains_key("vela.service"));

    // R8#24: standalone `vela.unit` on an `otlp-_other` point with `vela.service` but NO
    // legacy stream_fp / sum monotonic provenance must remain a user attribute.
    let mut overflow_with_unit = vela_core::DataPoint {
        name: "custom".into(),
        attributes: {
            let mut m = serde_json::Map::new();
            m.insert("vela.service".into(), serde_json::json!("overflow-svc"));
            m.insert("vela.unit".into(), serde_json::json!("user-unit"));
            m
        },
        stream_meta: serde_json::Map::new(),
        start_time_unix_nano: 0,
        time_unix_nano: 1_000_000_000,
        value: vela_core::PointValue::Gauge(vela_core::Number::int(7)),
    };
    normalize_legacy_otlp_point(
        "vela-metric-interval-v1",
        "otlp-_other",
        &mut overflow_with_unit,
    );
    assert_eq!(
        overflow_with_unit
            .attributes
            .get("vela.unit")
            .and_then(|v| v.as_str()),
        Some("user-unit")
    );
}

#[test]
fn round8_reopen_len_sidecar_halted_unreadable_compaction_and_metrics_loss_isolation() {
    use std::sync::Arc;
    use vela_core::{Definition, LogRecord, QuerySpec};

    let dir = std::env::temp_dir().join(format!("vela-fs-round8-{}", std::process::id()));
    let _ = fs::remove_dir_all(&dir);
    let stream_dir = dir.join("stream");
    let def = Definition::service("svc");

    // R8#1 + R8#11: first write creates 76-byte `.len` sidecar (counted in written bytes),
    // and reopen preserves the valid 76-byte `.len` without truncating it.
    {
        let writer =
            AsyncLogWriter::open(&stream_dir, None, &WriterOptions::default()).expect("open 1");
        let rec = LogRecord {
            time_unix_nano: Some(1_796_000_001_000_000_000),
            received_unix_nano: 1_796_000_001_000_000_000,
            body: Some(serde_json::json!("first")),
            ..LogRecord::default()
        };
        let (outs, written) = writer.write_batch_sync(&[(Arc::new(def.clone()), rec)]);
        assert_eq!(outs, vec![WriteOutcome::Accepted]);
        let len_path = stream_dir.join(format!("{}.len", active_name(1)));
        let raw_len = fs::metadata(stream_dir.join(active_name(1))).unwrap().len();
        assert_eq!(
            fs::metadata(&len_path).unwrap().len(),
            layout::LEN_FILE_BYTES as u64
        );
        assert!(
            written >= raw_len + layout::LEN_FILE_BYTES as u64,
            "written={written} raw_len={raw_len}"
        );
    }
    {
        let writer =
            AsyncLogWriter::open(&stream_dir, None, &WriterOptions::default()).expect("reopen 2");
        let len_path = stream_dir.join(format!("{}.len", active_name(1)));
        assert_eq!(
            fs::metadata(&len_path).unwrap().len(),
            layout::LEN_FILE_BYTES as u64
        );
        let rec2 = LogRecord {
            time_unix_nano: Some(1_796_000_002_000_000_000),
            received_unix_nano: 1_796_000_002_000_000_000,
            body: Some(serde_json::json!("second")),
            ..LogRecord::default()
        };
        let (outs, _) = writer.write_batch_sync(&[(Arc::new(def.clone()), rec2)]);
        assert_eq!(outs, vec![WriteOutcome::Accepted]);
        assert_eq!(
            fs::metadata(&len_path).unwrap().len(),
            layout::LEN_FILE_BYTES as u64
        );
    }

    // R8#26: `stream.halted` alone must mark listing & query_dir_report unreadable.
    fs::write(stream_dir.join("stream.halted"), b"halted").unwrap();
    let rep = query_dir_report(&stream_dir, &QuerySpec::default()).expect("query halted");
    assert!(rep.unreadable >= 1);
    let _ = fs::remove_file(stream_dir.join("stream.halted"));

    // R8#19: segment-boundary-independent max_bytes truncation (`discarded_max_ts`).
    let seg_dir = dir.join("seg-order");
    let pol = Policy {
        segment_bytes: 4096,
        ..Policy::default()
    };
    let writer =
        AsyncLogWriter::open(&seg_dir, Some(pol), &WriterOptions::default()).expect("open seg");
    let small_old = LogRecord {
        time_unix_nano: Some(1_796_000_001_000_000_000),
        received_unix_nano: 1_796_000_001_000_000_000,
        body: Some(serde_json::json!("a")),
        ..LogRecord::default()
    };
    let big_mid = LogRecord {
        time_unix_nano: Some(1_796_000_002_000_000_000),
        received_unix_nano: 1_796_000_002_000_000_000,
        body: Some(serde_json::json!("x".repeat(400))),
        ..LogRecord::default()
    };
    let small_new = LogRecord {
        time_unix_nano: Some(1_796_000_003_000_000_000),
        received_unix_nano: 1_796_000_003_000_000_000,
        body: Some(serde_json::json!("b")),
        ..LogRecord::default()
    };
    let _ = writer.write_batch_sync(&[(Arc::new(def.clone()), small_old)]);
    assert!(writer.force_rotate_and_compress());
    let _ = writer.write_batch_sync(&[
        (Arc::new(def.clone()), big_mid),
        (Arc::new(def.clone()), small_new),
    ]);
    drop(writer);
    let q = QuerySpec {
        max_bytes: 250,
        ..QuerySpec::default()
    };
    let r = query_dir_report(&seg_dir, &q).expect("query bounded");
    assert!(r.truncated);
    assert_eq!(
        r.records.len(),
        1,
        "older small row must not skip past discarded newer big row: {:?}",
        r.records
    );
    assert_eq!(r.records[0].msg, "b");

    // R8#23 + R8#15: metrics_loss.json applies ONLY to OTLP jobs, and lock-only phantom
    // emitter dirs are ignored by read_metrics.
    let mroot = dir.join("metrics");
    let cli_dir = mroot.join("cli-job");
    crate::fs_security::ensure_private_dir(&mroot).unwrap();
    crate::fs_security::ensure_private_dir(&cli_dir).unwrap();
    let k = 1_796_000_000_000_u64 / 60_000;
    let cli_job = JobRecord {
        emitter: "cli-job".into(),
        job_hash: "cli-custom-hash".into(),
        interval_ms: 60_000,
    };
    crate::fs_security::atomic_write_private(
        &cli_dir.join("job.json"),
        &serde_json::to_vec(&cli_job).unwrap(),
    )
    .unwrap();
    let iv = IntervalFile {
        schema: INTERVAL_SCHEMA_V2.into(),
        emitter: "cli-job".into(),
        job_hash: "cli-custom-hash".into(),
        interval_ms: 60_000,
        k,
        status: IntervalStatus::Complete,
        stale_reason: None,
        coverage: Coverage {
            complete: true,
            unreadable_files: 0,
            retention_gap: false,
            pruned_until_ms: None,
        },
        computed_unix_nano: (k + 1) * 60_000 * 1_000_000,
        points: Vec::new(),
    };
    crate::fs_security::atomic_write_private(
        &cli_dir.join(format!("{k:020}.json")),
        &serde_json::to_vec(&iv).unwrap(),
    )
    .unwrap();
    let mut ledger = MetricLossLedger::default();
    ledger.record_range(0, u64::MAX);
    write_metric_loss_ledger(&mroot, &ledger).unwrap();
    let phantom = mroot.join("otlp-phantom");
    crate::fs_security::ensure_private_dir(&phantom).unwrap();
    crate::fs_security::atomic_write_private(&phantom.join("owner.lock"), b"").unwrap();

    let mrep = read_metrics(
        &dir,
        &MetricsQuery {
            from_ms: k * 60_000,
            to_ms: (k + 1) * 60_000,
            ..MetricsQuery::default()
        },
    )
    .expect("read metrics");
    assert!(
        mrep.intervals_incomplete.is_empty(),
        "non-OTLP job and lock-only phantom dir must not appear incomplete: {:?}",
        mrep.intervals_incomplete
    );

    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn round9_short_active_prefix_equal_ms_ties_and_legacy_vela_unit() {
    use std::sync::Arc;
    use vela_core::{Definition, LogRecord, QuerySpec};

    let dir = std::env::temp_dir().join(format!(
        "vela-fs-round9-{}-{}",
        std::process::id(),
        crate::now_epoch_ms()
    ));
    let _ = fs::remove_dir_all(&dir);

    // R9#8: active file physically shorter than its `.len` sidecar must be treated as unreadable
    // during query rather than yielding a partial prefix.
    let sdir = dir.join("short-active");
    let w = AsyncLogWriter::open(&sdir, Some(Policy::default()), &WriterOptions::default())
        .expect("open");
    let def = Arc::new(Definition::service("svc-short"));
    let _ = w.write_batch_sync(&[(
        Arc::clone(&def),
        LogRecord {
            received_unix_nano: 1_700_000_000_000_000_000,
            body: Some(serde_json::Value::String("hello-short".into())),
            ..LogRecord::default()
        },
    )]);
    drop(w);
    let active = fs::read_dir(&sdir)
        .unwrap()
        .flatten()
        .find(|e| {
            let n = e.file_name();
            let s = n.to_string_lossy();
            s.starts_with("active-") && s.ends_with(".jsonl")
        })
        .expect("active file")
        .path();
    let sidecar = sdir.join(format!(
        "{}.len",
        active.file_name().unwrap().to_string_lossy()
    ));
    let actual_len = fs::metadata(&active).unwrap().len();
    fs::write(&sidecar, format!("{}\n", actual_len + 64)).unwrap();

    let rep = query_dir_report(&sdir, &QuerySpec::default()).expect("query short active");
    assert!(
        rep.unreadable > 0,
        "truncated committed prefix must increment unreadable"
    );
    assert!(
        rep.records.is_empty(),
        "truncated active file must not yield partial prefix rows"
    );

    // R9#20: equal-millisecond tie-breaking must be identical before and after rotation.
    let tdir = dir.join("equal-ms");
    let w2 = AsyncLogWriter::open(&tdir, Some(Policy::default()), &WriterOptions::default())
        .expect("open equal-ms");
    let now_ns = crate::now_epoch_ms().saturating_mul(1_000_000);
    let mut batch = Vec::new();
    for i in 0..4 {
        batch.push((
            Arc::clone(&def),
            LogRecord {
                received_unix_nano: now_ns,
                body: Some(serde_json::Value::String(format!("msg-{i}"))),
                ..LogRecord::default()
            },
        ));
    }
    let _ = w2.write_batch_sync(&batch);
    let q = QuerySpec {
        limit: 2,
        ..QuerySpec::default()
    };
    let before: Vec<String> = query_dir_report(&tdir, &q)
        .unwrap()
        .records
        .into_iter()
        .map(|r| r.msg)
        .collect();
    assert!(w2.force_rotate_and_compress());
    drop(w2);
    let after: Vec<String> = query_dir_report(&tdir, &q)
        .unwrap()
        .records
        .into_iter()
        .map(|r| r.msg)
        .collect();
    assert_eq!(
        before, after,
        "equal-ms newest tie-breaking must survive rotation"
    );
    assert_eq!(before, vec!["msg-2".to_string(), "msg-3".to_string()]);

    // R9#25: legacy v1 interval with ambiguous `attributes["vela.unit"]` downgrades to Partial.
    let mdir = dir.join("metrics-legacy");
    let edir = mdir.join("metrics").join("otlp-legacy-unit");
    crate::ensure_otlp_job_record(&edir, "otlp-legacy-unit", 60_000).unwrap();
    let k = 28_500_000_u64;
    let mut attrs = serde_json::Map::new();
    attrs.insert("vela.unit".into(), serde_json::Value::String("ms".into()));
    let iv = IntervalFile {
        schema: "vela-metric-interval".into(),
        emitter: "otlp-legacy-unit".into(),
        job_hash: OTLP_INGEST_JOB_HASH.into(),
        interval_ms: 60_000,
        k,
        status: IntervalStatus::Complete,
        stale_reason: None,
        coverage: Coverage {
            complete: true,
            unreadable_files: 0,
            retention_gap: false,
            pruned_until_ms: None,
        },
        computed_unix_nano: (k + 1) * 60_000 * 1_000_000,
        points: vec![vela_core::DataPoint {
            name: "req.latency".into(),
            attributes: attrs,
            stream_meta: serde_json::Map::new(),
            start_time_unix_nano: k * 60_000 * 1_000_000,
            time_unix_nano: k * 60_000 * 1_000_000 + 1_000,
            value: vela_core::PointValue::Gauge(vela_core::Number::int(5)),
        }],
    };
    crate::fs_security::atomic_write_private(
        &edir.join(format!("{k:020}.json")),
        &serde_json::to_vec(&iv).unwrap(),
    )
    .unwrap();
    let mrep = read_metrics(
        &mdir,
        &MetricsQuery {
            from_ms: k * 60_000,
            to_ms: (k + 1) * 60_000,
            ..MetricsQuery::default()
        },
    )
    .unwrap();
    assert!(
        !mrep.intervals_incomplete.is_empty(),
        "legacy v1 interval with ambiguous vela.unit must downgrade to Partial"
    );

    // v4 Bloom index & raw-byte prefilter: trace_id query prunes non-matching cold segments and
    // returns exact matches via both `==` and `in (...)`.
    let bdir = dir.join("bloom-trace");
    let bw = AsyncLogWriter::open(&bdir, Some(Policy::default()), &WriterOptions::default())
        .expect("open bloom");
    let target_tid = "abcdef0123456789abcdef0123456789";
    let _ = bw.write_batch_sync(&[(
        Arc::clone(&def),
        LogRecord {
            received_unix_nano: now_ns,
            trace_id: Some("11111111111111111111111111111111".into()),
            body: Some(serde_json::Value::String("seg-a".into())),
            ..LogRecord::default()
        },
    )]);
    assert!(bw.force_rotate_and_compress());
    let _ = bw.write_batch_sync(&[(
        Arc::clone(&def),
        LogRecord {
            received_unix_nano: now_ns + 1_000_000,
            trace_id: Some(target_tid.into()),
            body: Some(serde_json::Value::String("seg-b-hit".into())),
            ..LogRecord::default()
        },
    )]);
    assert!(bw.force_rotate_and_compress());
    drop(bw);

    let agg_bloom = aggregate_dir(
        &bdir,
        &AggregateSpec {
            filter: QuerySpec {
                filter: Some(
                    vela_core::Filter::parse(&format!(
                        r#"trace_id in ("{target_tid}", "deadbeef")"#
                    ))
                    .unwrap(),
                ),
                ..QuerySpec::default()
            },
            ..AggregateSpec::default()
        },
    )
    .expect("agg bloom");
    assert_eq!(agg_bloom.matched_records, 1);
    assert_eq!(
        agg_bloom.segments_pruned, 1,
        "non-matching cold segment must be pruned by v4 trace_bloom"
    );

    // R11#4: `--contains` must still match attributes inherited from `def` lines on v4 cold segments.
    let res_def = vela_core::Resource::service("svc-def-contains")
        .attr("deployment.region", "eu-west-unique-needle")
        .definition();
    let rdir = dir.join("r11-def-contains");
    let rw = AsyncLogWriter::open(&rdir, Some(Policy::default()), &WriterOptions::default())
        .expect("open def-contains");
    let mut ev_attrs = serde_json::Map::new();
    ev_attrs.insert(
        "event_name".into(),
        serde_json::Value::String(String::new()),
    );
    let _ = rw.write_batch_sync(&[(
        Arc::new(res_def),
        LogRecord {
            received_unix_nano: (T0 + 5_000) * 1_000_000,
            attributes: ev_attrs,
            body: Some(serde_json::Value::String("plain body".into())),
            ..LogRecord::default()
        },
    )]);
    assert!(rw.force_rotate_and_compress());
    drop(rw);
    let def_hit = query_dir_report(
        &rdir,
        &QuerySpec {
            contains: Some("eu-west-unique-needle".into()),
            ..QuerySpec::default()
        },
    )
    .expect("contains def query");
    assert_eq!(
        def_hit.records.len(),
        1,
        "def attribute needle must match after compression"
    );

    // R11#13: empty `event_name == ""` must NOT be pruned by v4 presence/Bloom flags.
    let empty_ev_hit = query_dir_report(
        &rdir,
        &QuerySpec {
            filter: Some(vela_core::Filter::parse(r#"event_name == """#).unwrap()),
            ..QuerySpec::default()
        },
    )
    .expect("empty event_name query");
    assert_eq!(
        empty_ev_hit.records.len(),
        1,
        "empty event_name must survive v4 index"
    );

    // R11#6: corrupting `trace_bloom` to wrong JSON type in sidecar must NOT hide the segment.
    let idx_path = rdir.join("seg-00000000000000000001.idx.json");
    let mut idx_val: serde_json::Value =
        serde_json::from_slice(&fs::read(&idx_path).unwrap()).unwrap();
    idx_val["trace_bloom"] = serde_json::json!(12345);
    fs::write(&idx_path, serde_json::to_vec(&idx_val).unwrap()).unwrap();
    let corrupt_bloom_hit =
        query_dir_report(&rdir, &QuerySpec::default()).expect("read corrupt bloom");
    assert_eq!(
        corrupt_bloom_hit.records.len(),
        1,
        "wrong-typed bloom must fail open, not hide segment"
    );

    // R11#23: corrupt metric interval file must report Partial with error reason, not unqualified Missing.
    let mdir = dir.join("r11-corrupt-metric");
    let edir = mdir.join("metrics").join("otlp-broken");
    fs::create_dir_all(&edir).unwrap();
    ensure_otlp_job_record(&edir, "otlp-broken", 60_000).expect("job");
    let k = T0 / 60_000;
    fs::write(edir.join(format!("{k:020}.json")), b"{corrupt-json").unwrap();
    let corrupt_mrep = read_metrics(
        &mdir,
        &MetricsQuery {
            from_ms: k * 60_000,
            to_ms: (k + 1) * 60_000,
            ..MetricsQuery::default()
        },
    )
    .expect("read_metrics");
    assert!(
        corrupt_mrep
            .intervals_incomplete
            .iter()
            .any(|st| st.emitter == "otlp-broken"
                && st.status == IntervalStatus::Partial
                && st
                    .reason
                    .as_deref()
                    .is_some_and(|r| r.contains("unreadable"))),
        "corrupt interval must report Partial with reason, got {:?}",
        corrupt_mrep.intervals_incomplete
    );

    // R13#15 & R12#22: interval with empty Number (neither as_int nor as_double) fails valid_interval
    // and reports Partial (not Complete or Missing).
    let bad_num_iv = IntervalFile {
        schema: INTERVAL_SCHEMA_V2.into(),
        emitter: "otlp-broken".into(),
        job_hash: OTLP_INGEST_JOB_HASH.into(),
        interval_ms: 60_000,
        k: k + 1,
        status: IntervalStatus::Complete,
        stale_reason: None,
        coverage: Coverage {
            complete: true,
            unreadable_files: 0,
            retention_gap: false,
            pruned_until_ms: None,
        },
        computed_unix_nano: (k + 2) * 60_000 * 1_000_000,
        points: vec![vela_core::DataPoint {
            name: "empty_sum".into(),
            attributes: serde_json::Map::new(),
            stream_meta: serde_json::Map::new(),
            start_time_unix_nano: (k + 1) * 60_000 * 1_000_000,
            time_unix_nano: (k + 2) * 60_000 * 1_000_000,
            value: vela_core::PointValue::Sum(vela_core::Number {
                as_int: None,
                as_double: None,
            }),
        }],
    };
    fs::write(
        edir.join(format!("{:020}.json", k + 1)),
        serde_json::to_vec(&bad_num_iv).unwrap(),
    )
    .unwrap();
    let bad_num_rep = read_metrics(
        &mdir,
        &MetricsQuery {
            from_ms: (k + 1) * 60_000,
            to_ms: (k + 2) * 60_000,
            ..MetricsQuery::default()
        },
    )
    .expect("read bad num");
    assert!(
        bad_num_rep
            .intervals_incomplete
            .iter()
            .any(|st| st.emitter == "otlp-broken"
                && st.k == k + 1
                && st.status == IntervalStatus::Partial),
        "empty Number arm must fail valid_interval as Partial, got {:?}",
        bad_num_rep.intervals_incomplete
    );

    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn round14_len_discriminator_meta_seal_corrupt_watermark_and_loss_ledger() {
    use std::sync::Arc;
    use vela_core::{Definition, LogRecord, QuerySpec};

    let tmp = TempDir::new("r14-fs");
    let stream_dir = tmp.0.join("stream");

    // R14#1: truncated zero-padded prefix `000` in .len sidecar must NOT parse as 0 bytes
    // or unlink a nonempty active file during compression.
    let w = AsyncLogWriter::open(
        &stream_dir,
        Some(Policy {
            segment_bytes: 64 * 1024,
            ..Policy::default()
        }),
        &WriterOptions::default(),
    )
    .expect("open writer");
    let def = Arc::new(Definition::service("svc"));
    let rec = LogRecord {
        received_unix_nano: 1_700_000_000_000_000_000,
        body: Some(serde_json::Value::String("preserve-me".into())),
        ..LogRecord::default()
    };
    let (outs, _) = w.write_batch_sync(&[(Arc::clone(&def), rec.clone())]);
    assert!(matches!(outs[0], WriteOutcome::Accepted));
    drop(w);

    let active_raw = fs::read_dir(&stream_dir)
        .unwrap()
        .flatten()
        .map(|e| e.path())
        .find(|p| p.extension().and_then(|e| e.to_str()) == Some("jsonl"))
        .expect("active raw");
    let len_path = layout::committed_len_path(&active_raw);
    let raw_bytes_before = fs::read(&active_raw).unwrap();
    assert!(!raw_bytes_before.is_empty());
    fs::write(&len_path, b"000").unwrap();
    assert!(
        layout::read_committed_len(&active_raw, false).is_err(),
        "zero-padded truncated `000` .len sidecar must fail as InvalidData"
    );
    let q = query_dir_report(&stream_dir, &QuerySpec::default()).expect("query corrupt len");
    assert!(q.unreadable > 0, "corrupt .len must report unreadable");
    assert!(
        active_raw.exists() && fs::read(&active_raw).unwrap() == raw_bytes_before,
        "nonempty active file must be preserved when .len is ambiguous"
    );
    // Restore valid committed length via dual-slot writer and compress to test R14#10 & R14#34.
    fs::write(
        &len_path,
        layout::encode_committed_len_pair(raw_bytes_before.len() as u64),
    )
    .unwrap();
    let _ = maintain_dir(&stream_dir, None, 1_700_000_001_000, true)
        .expect("maintain compresses active-1");

    // R14#10: tampered SegmentMeta (future version or mismatched payload_tag) must not be trusted.
    let seg_path = fs::read_dir(&stream_dir)
        .unwrap()
        .flatten()
        .map(|e| e.path())
        .find(|p| p.to_string_lossy().ends_with(".col"))
        .expect("compressed segment");
    let meta_path = seg_path.with_file_name(idx_name(1));
    let orig_meta_bytes = fs::read(&meta_path).unwrap();
    let mut meta: SegmentMeta = serde_json::from_slice(&orig_meta_bytes).unwrap();
    assert!(meta.is_trusted_for(&seg_path));
    meta.version = 99;
    fs::write(&meta_path, serde_json::to_vec(&meta).unwrap()).unwrap();
    let loaded: SegmentMeta = serde_json::from_slice(&fs::read(&meta_path).unwrap()).unwrap();
    assert!(
        !loaded.is_trusted_for(&seg_path),
        "future version meta must be untrusted"
    );
    // Even with untrusted meta, query still scans conservatively and finds the record!
    let q2 = query_dir_report(&stream_dir, &QuerySpec::default()).expect("scan untrusted meta");
    assert_eq!(q2.records.len(), 1);
    fs::write(&meta_path, &orig_meta_bytes).unwrap();

    // R14#34: corrupt pruned.json must fail closed and refuse eviction.
    let pruned_path = stream_dir.join("pruned.json");
    fs::write(&pruned_path, b"{not-json").unwrap();
    assert_eq!(
        reclaimable_stream_bytes(&stream_dir, false),
        0,
        "corrupt watermark must report 0 reclaimable bytes"
    );
    let seg_name = seg_path.file_name().unwrap().to_str().unwrap();
    assert!(
        crate::store::evict_segment_if_oldest(&stream_dir, seg_name).is_err(),
        "corrupt pruned.json must refuse destructive eviction"
    );
    assert!(seg_path.exists(), "segment must survive failed eviction");

    // R14#37: malformed/unsorted MetricLossLedger must be rejected on read.
    let mdir = tmp.0.join("metrics");
    fs::create_dir_all(&mdir).unwrap();
    let mut buckets = std::collections::BTreeMap::new();
    buckets.insert("svc".to_owned(), vec![20, 10]); // unsorted buckets
    let bad_ledger = MetricLossLedger {
        global_ranges: vec![(100, 50)], // invalid s > e
        buckets,
    };
    fs::write(
        mdir.join(METRICS_LOSS_FILE),
        serde_json::to_vec(&bad_ledger).unwrap(),
    )
    .unwrap();
    assert!(
        read_metric_loss_ledger(&mdir).is_err(),
        "unsorted/invalid MetricLossLedger must fail closed"
    );
}

#[test]
fn round15_full_digest_len_zero_recovery_corrupt_pruned_reopen_and_stats() {
    use std::sync::Arc;
    let tmp = TempDir::new("r15-fs");
    let stream = tmp.0.join("stream");
    let policy = Policy {
        segment_bytes: 16 * 1024,
        ..Policy::default()
    };

    // R15#22: reopening an active file restores existing definitions without colliding def ID 1.
    {
        let w =
            AsyncLogWriter::open(&stream, Some(policy.clone()), &WriterOptions::default()).unwrap();
        let def1 = Arc::new(vela_core::Definition::service("svc-a"));
        let r1 = vela_core::LogRecord {
            time_unix_nano: Some(1_000_000),
            received_unix_nano: 1_000_000,
            body: Some(json!("first")),
            ..vela_core::LogRecord::default()
        };
        assert!(w.write_record(def1, &r1));
        w.flush();
    }
    {
        let w =
            AsyncLogWriter::open(&stream, Some(policy.clone()), &WriterOptions::default()).unwrap();
        let def2 = Arc::new(vela_core::Definition::service("svc-b"));
        let r2 = vela_core::LogRecord {
            time_unix_nano: Some(2_000_000),
            received_unix_nano: 2_000_000,
            body: Some(json!("second")),
            ..vela_core::LogRecord::default()
        };
        assert!(w.write_record(def2, &r2));
        w.flush();
    }
    let (rows, _) = query_dir(&stream, &QuerySpec::default()).unwrap();
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0].service, "svc-a");
    assert_eq!(rows[1].service, "svc-b");

    // R15#4: bare legacy "0" `.len` sidecar on a nonempty active file must report unreadable.
    let len_path = stream.join("active-00000000000000000001.jsonl.len");
    let saved_len = fs::read(&len_path).unwrap();
    fs::write(&len_path, b"0\n").unwrap();
    let rep_bad_len = query_dir_report(&stream, &QuerySpec::default()).unwrap();
    assert!(
        rep_bad_len.unreadable > 0,
        "ambiguous bare 0 len on nonempty active file must report unreadable"
    );
    fs::write(&len_path, &saved_len).unwrap();

    // Rotate & compress active-1 into seg-1, then verify R15#9 interior byte flip invalidates seal
    // and R15#42 dir_health reports store_errors instead of trusting forged index metadata.
    maintain_dir(&stream, Some(policy.clone()), 100, true).unwrap();
    let seg_path = stream.join(col_name(1));
    let idx_path = stream.join(idx_name(1));
    assert!(seg_path.exists() && idx_path.exists());
    let mut seg_bytes = fs::read(&seg_path).unwrap();
    // The first chunk after the header holds columns that every read needs.
    seg_bytes[20] ^= 0xff;
    fs::write(&seg_path, &seg_bytes).unwrap();
    // Trust reads no chunk. A read of the damaged one finds it.
    let report = query_dir_report(&stream, &QuerySpec::default()).unwrap();
    assert_eq!(report.unreadable, 1, "interior byte flip must be reported");
    let end = seg_bytes.len() - 5;
    seg_bytes[end] ^= 0xff;
    fs::write(&seg_path, &seg_bytes).unwrap();

    let meta = crate::layout::read_meta(&idx_path).unwrap();
    assert!(
        !meta.is_trusted_for(&seg_path),
        "a damaged seal trailer must invalidate the index"
    );
    let health = dir_health(&stream).unwrap();
    assert!(
        health.store_errors > 0,
        "tampered segment must report store_errors in dir_health"
    );

    // R15#3: startup recovery keeps committed active file when duplicate seg-<n> is damaged.
    let rec_dir = tmp.0.join("recovery");
    {
        let w = AsyncLogWriter::open(&rec_dir, Some(policy.clone()), &WriterOptions::default())
            .unwrap();
        let def = Arc::new(vela_core::Definition::service("svc-rec"));
        let r = vela_core::LogRecord {
            time_unix_nano: Some(5_000_000),
            received_unix_nano: 5_000_000,
            body: Some(json!("keep-me")),
            ..vela_core::LogRecord::default()
        };
        assert!(w.write_record(def, &r));
        w.flush();
    }
    {
        let mut core = crate::store::StreamCore::open(&rec_dir, Some(policy.clone())).unwrap();
        core.rotate().unwrap();
    }
    fs::write(rec_dir.join(col_name(1)), b"corrupt-zstd-payload").unwrap();
    fs::write(
        rec_dir.join(idx_name(1)),
        serde_json::to_vec(&meta).unwrap(),
    )
    .unwrap();
    {
        let _core = crate::store::StreamCore::open(&rec_dir, Some(policy.clone())).unwrap();
    }
    assert!(
        rec_dir.join(active_name(1)).exists(),
        "recovery must retain committed active file when compressed copy is damaged"
    );
    let (rec_rows, _) = query_dir(&rec_dir, &QuerySpec::default()).unwrap();
    assert_eq!(rec_rows.len(), 1);
    assert_eq!(rec_rows[0].msg, "keep-me");

    // R15#13: corrupt pruned.json makes query_dir_report incomplete.
    fs::write(rec_dir.join("pruned.json"), b"{corrupt").unwrap();
    let rep_pruned = query_dir_report(&rec_dir, &QuerySpec::default()).unwrap();
    assert!(
        rep_pruned.unreadable > 0,
        "corrupt pruned.json must mark coverage incomplete"
    );

    // R15#14: unknown field in metrics_loss.json rejected fail-closed.
    let mdir = tmp.0.join("metrics-r15");
    fs::create_dir_all(&mdir).unwrap();
    fs::write(
        mdir.join(METRICS_LOSS_FILE),
        br#"{"global_ranges":[],"buckets":{},"rogue":true}"#,
    )
    .unwrap();
    assert!(
        read_metric_loss_ledger(&mdir).is_err(),
        "unknown field in metrics_loss.json must fail closed"
    );
}

#[test]
fn round16_meta_integrity_mismatch_orphan_idx_and_duplicate_ledger_keys() {
    let tmp = TempDir::new("round16");
    let dir = tmp.0.join("stream");
    let mut store = LogFsStore::open(&dir, Some(small_policy())).expect("open");
    store.write_legacy_row(&rec(1, T0)).expect("write");
    store.rotate_now(T0).expect("rotate");
    drop(store);

    // R16#21: tampering a sealed v5 sidecar reports unreadable >= 1 even when zstd parses cleanly.
    let seg_path = dir.join(col_name(1));
    let idx_path = dir.join(idx_name(1));
    let orig_idx = fs::read(&idx_path).expect("read idx");
    let mut meta: SegmentMeta = serde_json::from_slice(&orig_idx).expect("parse idx");
    meta.min_ts_ms = meta.min_ts_ms.saturating_add(1);
    fs::write(&idx_path, serde_json::to_vec(&meta).unwrap()).unwrap();
    let rep = query_dir_report(&dir, &QuerySpec::default()).expect("query tampered idx");
    assert_eq!(
        rep.records.len(),
        1,
        "fail-open scan still returns intact row"
    );
    assert!(
        rep.unreadable >= 1,
        "sealed meta integrity mismatch must mark coverage incomplete"
    );
    fs::write(&idx_path, &orig_idx).unwrap();
    assert!(seg_path.exists());

    // R16#21: orphan seg-<n>.idx.json without payload or active file increments unreadable.
    fs::write(dir.join(idx_name(99)), &orig_idx).unwrap();
    let rep_orphan = query_dir_report(&dir, &QuerySpec::default()).expect("query orphan idx");
    assert!(
        rep_orphan.unreadable >= 1,
        "orphan .idx.json without payload must increment unreadable"
    );
    fs::remove_file(dir.join(idx_name(99))).unwrap();

    // R16#33: duplicate top-level or bucket keys in metrics_loss.json must be rejected.
    let mroot = tmp.0.join("metrics");
    fs::create_dir_all(&mroot).unwrap();
    fs::write(
        mroot.join(METRICS_LOSS_FILE),
        br#"{"global_ranges":[[1,2]],"global_ranges":[[3,4]]}"#,
    )
    .unwrap();
    assert!(
        read_metric_loss_ledger(&mroot).is_err(),
        "duplicate top-level key in metrics_loss.json must fail closed"
    );
    fs::write(
        mroot.join(METRICS_LOSS_FILE),
        br#"{"buckets":{"otlp-a":[1],"otlp-a":[2]}}"#,
    )
    .unwrap();
    assert!(
        read_metric_loss_ledger(&mroot).is_err(),
        "duplicate emitter bucket key in metrics_loss.json must fail closed"
    );
}

#[test]
fn round17_recovery_preserves_conflicts_indexless_and_enforces_line_limit() {
    // R17#12: Policy::validate caps segment_bytes at 256 MiB and LogFsStore rejects > 2 MiB rows.
    let bad_policy = Policy {
        segment_bytes: 512 * 1024 * 1024,
        ..Policy::default()
    };
    assert!(bad_policy.validate().is_err());

    let tmp = TempDir::new("r17-fs");
    let dir = &tmp.0;
    {
        let mut store = LogFsStore::open(dir, None).expect("open");
        let huge = Row {
            msg: "x".repeat(crate::MAX_RECORD_LINE_BYTES),
            ..rec(1, T0)
        };
        assert!(store.write_legacy_row(&huge).is_err());
        store.write_legacy_row(&rec(1, T0)).expect("write 1");
        store.write_legacy_row(&rec(2, T0)).expect("write 2");
        store.rotate_now(T0).expect("rotate");
    }

    // R17#2: shorter committed raw copy alongside sealed segment preserves BOTH and reports unreadable.
    let active1 = dir.join(active_name(1));
    crate::fs_security::atomic_write_private(
        &active1,
        b"{\"ts_ms\":1700000000000,\"level\":\"info\",\"service\":\"alpha\",\"msg\":\"short\"}\n",
    )
    .unwrap();
    {
        let _reopen = LogFsStore::open(dir, None).expect("reopen conflict");
    }
    assert!(
        dir.join(col_name(1)).exists(),
        "sealed segment must be preserved on conflict"
    );
    assert!(
        dir.join(idx_name(1)).exists(),
        "sealed index must be preserved on conflict"
    );
    assert!(active1.exists(), "conflicting raw file must be preserved");
    let rep = query_dir_report(dir, &QuerySpec::default()).expect("report");
    assert!(
        rep.unreadable > 0,
        "conflicting generation must report unreadable"
    );

    // R17#3: sole unpruned indexless segment is preserved on open and reported unreadable.
    let tmp2 = TempDir::new("r17-indexless");
    let d2 = &tmp2.0;
    {
        let mut store = LogFsStore::open(d2, None).expect("open2");
        store.write_legacy_row(&rec(1, T0)).expect("write");
        store.rotate_now(T0).expect("rotate");
    }
    fs::remove_file(d2.join(idx_name(1))).expect("unlink idx");
    {
        let _reopen = LogFsStore::open(d2, None).expect("reopen2");
    }
    assert!(
        d2.join(col_name(1)).exists(),
        "sole unpruned indexless segment must be preserved"
    );
    assert!(list_dir(d2).expect("list").unreadable > 0);
}

#[test]
fn ordinary_aggregation_bounds_groups_and_reports_omitted_records() {
    let tmp = TempDir::new("agg-cap");
    fs::create_dir_all(&tmp.0).unwrap();
    let mut file = File::create(tmp.0.join("active.jsonl")).unwrap();
    for i in 0..MAX_AGGREGATE_GROUPS + 3 {
        let mut row = rec(i as u64, T0);
        row.service = format!("group-{i:04}");
        writeln!(file, "{}", serde_json::to_string(&row).unwrap()).unwrap();
    }
    // Continue counting admitted groups even when new groups are rejected.
    let mut row = rec(0, T0);
    row.service = "group-0000".into();
    for _ in 0..=MAX_SAMPLES_PER_GROUP {
        writeln!(file, "{}", serde_json::to_string(&row).unwrap()).unwrap();
    }
    drop(file);
    let spec = AggregateSpec {
        group_by: vec!["service".into()],
        metric_field: Some("latency_ms".into()),
        top: 0,
        ..Default::default()
    };
    let result = aggregate_dir(&tmp.0, &spec).unwrap();
    assert_eq!(result.groups.len(), MAX_AGGREGATE_GROUPS);
    assert_eq!(result.dropped_group_records, 3);
    assert_eq!(
        result.matched_records,
        (MAX_AGGREGATE_GROUPS + MAX_SAMPLES_PER_GROUP + 4) as u64
    );
    assert_eq!(result.groups[0].count, (MAX_SAMPLES_PER_GROUP + 2) as u64);
    assert_eq!(
        result.groups[0].metric.as_ref().unwrap().samples,
        result.groups[0].count
    );
    assert_eq!(result.groups[1].key["service"], "group-0001");
    assert_eq!(result.coverage, vela_core::Coverage::Partial);
    assert!(result.truncated);
    assert!(result.reasons[0].contains("aggregation group limit"));
    let mut accumulator = GroupAcc::default();
    let seen = spec.observed(&row).unwrap();
    for _ in 0..=MAX_SAMPLES_PER_GROUP {
        accumulator.add(&seen, 1);
    }
    assert_eq!(accumulator.reservoir.len(), MAX_SAMPLES_PER_GROUP);
    let top = aggregate_dir(&tmp.0, &AggregateSpec { top: 1, ..spec }).unwrap();
    assert_eq!(top.groups.len(), 1);
    assert_eq!(top.dropped_group_records, 3);
    assert_eq!(top.coverage, vela_core::Coverage::Partial);
    let complete = aggregate_dir(
        &tmp.0,
        &AggregateSpec {
            filter: QuerySpec {
                to_ms: Some(T0 + (MAX_AGGREGATE_GROUPS as u64 - 1) * 1000),
                ..Default::default()
            },
            group_by: vec!["service".into()],
            top: 1,
            ..Default::default()
        },
    )
    .unwrap();
    assert_eq!(complete.coverage, vela_core::Coverage::Complete);
    assert!(complete.truncated);
    assert_eq!(complete.dropped_group_records, 0);
}

fn search_segment(dir: &Path, n: u64, raw: &[u8]) -> SegmentMeta {
    fs::create_dir_all(dir).unwrap();
    let path = dir.join(seg_name(n));
    fs::write(&path, zstd::encode_all(raw, 1).unwrap()).unwrap();
    let meta = store::tests_summarize(raw, &path);
    atomic_write_json(&dir.join(idx_name(n)), &meta).unwrap();
    meta
}

fn contains(needle: &str) -> QuerySpec {
    QuerySpec {
        contains: Some(needle.into()),
        ..QuerySpec::default()
    }
}

fn unit(value: &str) -> QuerySpec {
    QuerySpec {
        field_equals: BTreeMap::from([("systemd.unit".into(), value.into())]),
        ..QuerySpec::default()
    }
}

// With no hints, filtered_history decodes every row and the caller applies
// exactly the same row predicate. Count visits separately to verify pruning.
fn search_history(dir: &Path, spec: &QuerySpec, force: bool) -> (Vec<Row>, Vec<String>, usize) {
    let pace = compute::Pacer::new(compute::Limits::default().resolve().unwrap(), false);
    let full = QuerySpec::default();
    let mut visits = 0;
    let mut rows = vec![];
    let mut issues = compute::filtered_history(
        dir,
        0,
        &pace,
        if force { &full } else { spec },
        |row, _, _| {
            visits += 1;
            if spec.matches(row) {
                rows.push(row.clone());
            }
        },
    )
    .unwrap();
    pace.report(&mut issues);
    (rows, issues, visits)
}

#[test]
fn v6_search_matches_full_scan_with_v5_missing_filters_and_raw() {
    let tmp = TempDir::new("v6-mixed");
    let dir = &tmp.0;
    for n in [1, 2, 3, 4, 5] {
        let mut row = rec(n, T0);
        row.msg = "shared prefix".into();
        row.fields
            .insert("systemd.unit".into(), json!("worker.service"));
        let raw = format!("{}\n", serde_json::to_string(&row).unwrap());
        if n == 5 {
            fs::write(dir.join(active_name(n)), raw).unwrap();
            continue;
        }
        if n == 3 {
            continue;
        }
        let mut meta = search_segment(dir, n, raw.as_bytes());
        if n <= 2 {
            if n == 1 {
                meta.version = 5;
            }
            meta.search = None;
            meta.seal_for_segment(&dir.join(seg_name(n))).unwrap();
            atomic_write_json(&dir.join(idx_name(n)), &meta).unwrap();
            assert!(meta.is_trusted_for(&dir.join(seg_name(n))));
        }
    }
    let raw = format!(
        r#"{{"vela_def":"res","id":1,"resource":{{"attributes":{{"zone":"WestRegion"}}}},"scope":{{"name":"QueueScope"}}}}
{{"res":1,"received_unix_nano":{},"body":"shared Pre\u0046ix-SuFfix\n\"Quoted\" Éclair","event_name":"EventCode","attributes":{{"custom":"One\\Two","systemd.unit":"Worker.service"}}}}
{{"received_unix_nano":{},"body":"second","attributes":{{"systemd.unit":42}}}}
"#,
        (T0 + 3000) * 1_000_000,
        (T0 + 3000) * 1_000_000
    );
    let meta = search_segment(dir, 3, raw.as_bytes());
    assert_eq!(meta.version, 6);
    let search = meta.search.as_ref().unwrap();
    assert!(search.tokens.as_ref().unwrap().might_contain(b"prefix"));
    assert!(search.fragments.as_ref().unwrap().might_contain(b"efi"));
    for spec in [contains("missing"), unit("other.service")] {
        assert!(!meta.matches_query(&spec));
        assert_eq!(search_history(dir, &spec, false).2, 3);
    }
    for needle in ["", "xx", "--", "Åmissing", "xy-zz"] {
        assert_eq!(search_history(dir, &contains(needle), false).2, 6);
    }
    // Find a real positive collision on a trigram absent from all decoded values.
    let collision = (0..1000)
        .map(|i| format!("{i:03}"))
        .find(|s| meta.matches_query(&contains(s)))
        .unwrap();
    assert!(
        search_history(dir, &contains(&collision), true)
            .0
            .is_empty()
    );
    let specs = [
        "shared",
        "efi",
        "FiX-sUF",
        "fix\n\"qu",
        "Éclair",
        "Écl",
        "streg",
        "uesco",
        "ntcod",
        "e\\tw",
        "x-",
        "a",
        "@",
        "absent",
        &collision,
    ]
    .into_iter()
    .map(contains)
    .chain([
        unit("worker.service"),
        unit("Worker.service"),
        unit("42"),
        unit("worker"),
        unit("absent"),
    ]);
    for spec in specs {
        let (expected, issues, visited) = search_history(dir, &spec, true);
        assert!(issues.is_empty());
        assert_eq!(visited, 6);
        let (rows, actual, _) = search_history(dir, &spec, false);
        assert_eq!(actual, issues);
        assert_eq!(rows, expected, "{spec:?}");
        let report = query_dir_report(dir, &spec).unwrap();
        assert!(!report.incomplete() && !report.truncated);
        assert_eq!(report.records, expected, "{spec:?}");
    }
    let mut spec = contains("shared");
    spec.limit = 2;
    let suffix = query_dir_report(dir, &spec).unwrap();
    assert!(suffix.truncated);
    assert_eq!(
        suffix.records.iter().map(|r| r.ts_ms).collect::<Vec<_>>(),
        [T0 + 4000, T0 + 5000]
    );
}

#[test]
fn v6_overflow_never_publishes_partial_search_sets() {
    use std::fmt::Write as _;
    let tmp = TempDir::new("v6-overflow");
    let mut row = rec(1, T0);
    row.msg.clear();
    for n in 0..13_000 {
        write!(
            row.msg,
            "{}{}{} ",
            char::from(b'a' + (n / 676) as u8),
            char::from(b'a' + (n / 26 % 26) as u8),
            char::from(b'a' + (n % 26) as u8)
        )
        .unwrap();
    }
    row.msg.push_str("postoverflow");
    row.fields.insert("systemd.unit".into(), json!("worker"));
    let raw = format!("{}\n", serde_json::to_string(&row).unwrap());
    let meta = search_segment(&tmp.0, 1, raw.as_bytes());
    let search = meta.search.as_ref().unwrap();
    assert!(search.fragments.is_none() && search.tokens.is_none() && search.units.is_some());
    let spec = contains("overflow");
    assert!(meta.matches_query(&spec));
    assert_eq!(query_dir_report(&tmp.0, &spec).unwrap().records, [row]);
    assert_eq!(
        search_history(&tmp.0, &spec, false),
        search_history(&tmp.0, &spec, true)
    );
}

#[test]
fn v6_corruption_is_reported_even_on_negative_probes() {
    let tmp = TempDir::new("v6-damage");
    let dir = &tmp.0;
    let mut row = rec(1, T0);
    row.msg = "recoverable".into();
    row.fields.insert("systemd.unit".into(), json!("alpha"));
    let raw = format!("{}\n", serde_json::to_string(&row).unwrap());
    let meta = search_segment(dir, 1, raw.as_bytes());
    let path = dir.join(idx_name(1));
    let seg = dir.join(seg_name(1));
    let miss = contains("absent");
    assert!(!meta.matches_query(&miss));
    let check = |needle: &str| {
        let hit = contains(needle);
        for spec in [&hit, &miss] {
            let report = query_dir_report(dir, spec).unwrap();
            assert_eq!(report.unreadable, 1);
            assert_eq!(
                report.records.len(),
                usize::from(spec.contains == hit.contains)
            );
            let (rows, issues, visits) = search_history(dir, spec, false);
            assert_eq!(rows, report.records);
            assert_eq!(visits, 1);
            assert_eq!(issues, ["1 unreadable or damaged files"]);
        }
    };
    for (pointer, value) in [
        ("/search/tokenizer", json!(2)),
        ("/search/width", json!(4)),
        ("/search/tokens/k", json!(8)),
        ("/search/units/bits", json!(0)),
        ("/search/fragments/data", json!("A".repeat(100_000))),
        (
            "/search/fragments",
            serde_json::to_value(BloomIndex::from_keys(["xxx"], 1)).unwrap(),
        ),
        ("/search", json!(null)),
    ] {
        let mut bad = serde_json::to_value(&meta).unwrap();
        *bad.pointer_mut(pointer).unwrap() = value;
        atomic_write_json(&path, &bad).unwrap();
        check("recoverable");
    }
    // Replace only the payload with a different valid frame. Its recovered
    // row must remain visible even though the original filter excludes it.
    atomic_write_json(&path, &meta).unwrap();
    assert!(!meta.matches_query(&contains("replacement")));
    fs::write(
        &seg,
        zstd::encode_all(raw.replace("recoverable", "replacement").as_bytes(), 1).unwrap(),
    )
    .unwrap();
    check("replacement");
}

#[test]
fn sealed_v5_still_requires_both_integrity_fields() {
    let tmp = TempDir::new("v5-damage");
    let dir = &tmp.0;
    let seg = dir.join(seg_name(1));
    let idx = dir.join(idx_name(1));
    let raw = format!("{}\n", serde_json::to_string(&rec(1, T0)).unwrap());
    let mut meta = search_segment(dir, 1, raw.as_bytes());
    meta.version = 5;
    meta.search = None;
    meta.seal_for_segment(&seg).unwrap();
    assert!(meta.is_trusted_for(&seg));
    let mut damaged = meta.clone();
    damaged.meta_checksum = None;
    damaged.payload_tag = None;
    assert_eq!(damaged.trust_for(&seg), MetaTrust::IntegrityMismatch);
    damaged = meta.clone();
    damaged.min_ts_ms += 1;
    assert_eq!(damaged.trust_for(&seg), MetaTrust::IntegrityMismatch);
    atomic_write_json(&idx, &meta).unwrap();
    let new_raw = format!("{}\n", serde_json::to_string(&rec(2, T0)).unwrap());
    fs::write(&seg, zstd::encode_all(new_raw.as_bytes(), 1).unwrap()).unwrap();
    let report = query_dir_report(dir, &QuerySpec::default()).unwrap();
    assert_eq!(report.unreadable, 1);
    assert_eq!(report.records, [rec(2, T0)]);
}

#[test]
fn v6_suffix_retains_conservative_truncation_and_equal_time_order() {
    let tmp = TempDir::new("v6-suffix");
    for n in 1..=3 {
        let mut row = rec(n, T0);
        row.ts_ms = T0;
        row.msg = if n == 1 { "unrelated" } else { "shared" }.into();
        let raw = format!("{}\n", serde_json::to_string(&row).unwrap());
        search_segment(&tmp.0, n, raw.as_bytes());
    }
    let spec = QuerySpec {
        limit: 2,
        ..contains("shared")
    };
    let report = query_dir_report(&tmp.0, &spec).unwrap();
    assert!(report.truncated);
    assert!(!report.incomplete());
    assert_eq!(
        report
            .records
            .iter()
            .filter_map(|r| r.id.as_deref())
            .collect::<Vec<_>>(),
        ["rec-2", "rec-3"]
    );
}

fn sample_log_record(body: &str, ts_ms: u64) -> vela_core::LogRecord {
    vela_core::LogRecord {
        redaction: None,
        time_unix_nano: Some(ts_ms.saturating_mul(1_000_000)),
        observed_time_unix_nano: None,
        received_unix_nano: ts_ms.saturating_mul(1_000_000),
        res: None,
        vela_service_id: None,
        severity_number: Some(9),
        severity_text: Some("INFO".into()),
        body: Some(json!(body)),
        attributes: serde_json::Map::new(),
        dropped_attributes_count: 0,
        trace_id: None,
        span_id: None,
        flags: 0,
        event_name: None,
    }
}

#[test]
fn grouped_sync_enforces_order_and_retains_proven_prefix_on_injected_faults() {
    use crate::store::SyncStage;
    use std::sync::Mutex;

    let tmp = TempDir::new("grouped-sync-faults");
    let stages: Arc<Mutex<Vec<SyncStage>>> = Arc::new(Mutex::new(Vec::new()));
    let fail_stage: Arc<Mutex<Option<SyncStage>>> = Arc::new(Mutex::new(None));

    let stages_cb = Arc::clone(&stages);
    let fail_cb = Arc::clone(&fail_stage);
    let opts = WriterOptions {
        flush_interval: Duration::from_millis(50),
        sync_interval: Duration::from_millis(40),
        sync_hook: Some(Arc::new(move |stage| {
            stages_cb.lock().unwrap().push(stage);
            if *fail_cb.lock().unwrap() == Some(stage) {
                return Err(std::io::Error::other(format!("injected {stage:?} failure")));
            }
            Ok(())
        })),
        ..WriterOptions::default()
    };

    let writer = AsyncLogWriter::open(&tmp.0, Some(small_policy()), &opts).unwrap();
    let def = Arc::new(Definition::service("journal"));

    // 1. Ordinary append does NOT advance synced_through until grouped sync runs,
    //    and the bounded idle timer advances it without any further writes.
    let (out1, _, pos1) =
        writer.write_batch_sync_with_position(&[(Arc::clone(&def), sample_log_record("m1", T0))]);
    assert_eq!(out1, vec![WriteOutcome::Accepted]);
    let pos1 = pos1.expect("receipt for accepted batch 1");
    assert_eq!(pos1.generation, 1);
    assert!(pos1.end_byte > 0);
    assert!(
        writer.synced_through().is_none(),
        "ordinary append must not fsync inline"
    );

    let deadline = std::time::Instant::now() + Duration::from_secs(2);
    while writer.synced_through().is_none() && std::time::Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(10));
    }
    let synced1 = writer
        .synced_through()
        .expect("idle grouped timer must advance synced_through");
    assert!(synced1.covers(&pos1));
    assert_eq!(
        &stages.lock().unwrap()[..3],
        &[SyncStage::Data, SyncStage::Len, SyncStage::Dir],
        "sync barrier must run Data -> Len -> Dir in strict order"
    );

    // 2. Inject failure at each stage (Data, Len, Dir) on a fresh synced baseline:
    //    `synced_through` MUST retain only previously proven progress and surface the sync error.
    for (idx, bad_stage) in [SyncStage::Data, SyncStage::Len, SyncStage::Dir]
        .into_iter()
        .enumerate()
    {
        *fail_stage.lock().unwrap() = None;
        let (_, _, base_pos) = writer.write_batch_sync_with_position(&[(
            Arc::clone(&def),
            sample_log_record(&format!("base-{idx}"), T0 + 1000 * (idx as u64 + 1)),
        )]);
        let base_pos = base_pos.expect("base append succeeds");
        let proven_before_fault = writer
            .sync_now()
            .expect("baseline sync succeeds")
            .expect("proven baseline watermark");
        assert!(proven_before_fault.covers(&base_pos));

        *fail_stage.lock().unwrap() = Some(bad_stage);
        let (_, _, pos_next) = writer.write_batch_sync_with_position(&[(
            Arc::clone(&def),
            sample_log_record(&format!("fault-{idx}"), T0 + 1000 * (idx as u64 + 1) + 500),
        )]);
        let pos_next = pos_next.expect("append succeeds before sync");
        assert!(pos_next.end_byte > proven_before_fault.end_byte);
        assert!(
            writer.sync_now().is_err(),
            "sync_now must surface injected {bad_stage:?} error"
        );
        assert_eq!(
            writer.synced_through().as_ref(),
            Some(&proven_before_fault),
            "failed {bad_stage:?} sync must retain only previously proven progress"
        );
        assert!(writer.stats().sync_errors.load(Ordering::Relaxed) >= (idx as u64 + 1));
        assert!(writer.last_sync_error().is_some());
    }

    // 3. Clear injected fault and write a fresh batch (retiring the poisoned generation into a
    //    new epoch): next sync succeeds and proves only the new epoch's contiguous prefix.
    *fail_stage.lock().unwrap() = None;
    let (_, _, pos_final) = writer.write_batch_sync_with_position(&[(
        Arc::clone(&def),
        sample_log_record("recovered", T0 + 9000),
    )]);
    let pos_final = pos_final.expect("final append receipt");
    let synced_final = writer
        .sync_now()
        .expect("sync succeeds after fault clears on fresh generation")
        .expect("synced watermark");
    assert!(synced_final.covers(&pos_final));
    assert!(!synced_final.covers(&pos1));
    assert!(writer.last_sync_error().is_none());
}

#[test]
fn proven_prefix_survives_len_slot_reuse_generation_replacement_and_epoch_changes() {
    let tmp = TempDir::new("sync-slot-reuse-epoch");
    let def = Arc::new(Definition::service("journal"));
    let policy = Policy {
        segment_bytes: 64 * 1024,
        max_bytes: 1024 * 1024,
        ..small_policy()
    };
    let opts = WriterOptions {
        flush_interval: Duration::from_mins(1),
        sync_interval: Duration::from_mins(1),
        ..WriterOptions::default()
    };

    let writer = AsyncLogWriter::open(&tmp.0, Some(policy.clone()), &opts).unwrap();
    let epoch1 = writer.epoch();

    // Batch 1 synced -> pins `end1` in `synced_slot`.
    let (_, _, pos1) =
        writer.write_batch_sync_with_position(&[(Arc::clone(&def), sample_log_record("b1", T0))]);
    let pos1 = pos1.expect("pos1");
    let synced1 = writer.sync_now().unwrap().expect("synced1");
    assert_eq!(synced1, pos1);

    // Multiple subsequent unsynced batches reuse only the opposite `.len` slot; the proven
    // `synced1.end_byte` slot on disk must remain completely untouched until the next sync.
    let mut last_pos = pos1.clone();
    for i in 2..=5 {
        let (_, _, pos_i) = writer.write_batch_sync_with_position(&[(
            Arc::clone(&def),
            sample_log_record(&format!("unsynced-{i}"), T0 + i * 1000),
        )]);
        last_pos = pos_i.expect("pos_i");
        assert!(last_pos.end_byte > synced1.end_byte);
        let len_bytes = fs::read(layout::committed_len_path(&tmp.0.join(active_name(1)))).unwrap();
        assert_eq!(len_bytes.len(), layout::LEN_FILE_BYTES);
        let s0 = layout::parse_committed_len_slot(&len_bytes[..layout::LEN_SLOT_BYTES]).unwrap();
        let s1 = layout::parse_committed_len_slot(&len_bytes[layout::LEN_SLOT_BYTES..]).unwrap();
        assert!(
            s0 == synced1.end_byte || s1 == synced1.end_byte,
            "pinned proven prefix {} must survive unsynced slot reuse (slots: {s0}, {s1})",
            synced1.end_byte
        );
        assert_eq!(s0.max(s1), last_pos.end_byte);
    }

    // Force rotation + compression (generation replacement: active-1 -> seg-1.jsonl.zst + idx).
    assert!(writer.force_rotate_and_compress());
    assert!(tmp.0.join(col_name(1)).exists());
    assert!(tmp.0.join(idx_name(1)).exists());
    assert!(!tmp.0.join(active_name(1)).exists());
    let synced_after_rot = writer.synced_through().expect("preserved through rotation");
    assert!(synced_after_rot.covers(&last_pos));
    assert_eq!(synced_after_rot.epoch, epoch1);
    assert_eq!(synced_after_rot.generation, 1);

    // Append to generation 2 and sync -> advances monotonically to generation 2.
    let (_, _, pos_gen2) = writer.write_batch_sync_with_position(&[(
        Arc::clone(&def),
        sample_log_record("gen2", T0 + 10_000),
    )]);
    let pos_gen2 = pos_gen2.expect("pos_gen2");
    assert_eq!(pos_gen2.generation, 2);
    assert_eq!(pos_gen2.epoch, epoch1);
    let synced_gen2 = writer.sync_now().unwrap().expect("synced_gen2");
    assert!(synced_gen2.covers(&pos_gen2));
    assert!(synced_gen2.covers(&pos1));

    // Restart writer -> brand-new epoch; old receipts MUST NOT compare across epochs.
    drop(writer);
    let writer2 = AsyncLogWriter::open(&tmp.0, Some(policy), &opts).unwrap();
    let epoch2 = writer2.epoch();
    assert_ne!(epoch2, epoch1, "restart must allocate a fresh writer epoch");
    assert!(writer2.synced_through().is_none());
    let (_, _, pos_restarted) = writer2.write_batch_sync_with_position(&[(
        Arc::clone(&def),
        sample_log_record("after-restart", T0 + 20_000),
    )]);
    let pos_restarted = pos_restarted.expect("pos_restarted");
    assert_eq!(pos_restarted.epoch, epoch2);
    let synced_restarted = writer2.sync_now().unwrap().expect("synced_restarted");
    assert!(synced_restarted.covers(&pos_restarted));
    assert!(
        !synced_restarted.covers(&pos1),
        "must never compare watermarks across different epochs"
    );
}

#[cfg(target_os = "linux")]
#[test]
fn reader_group_applies_0750_0640_across_lifecycle_keeping_owner_lock_private() {
    use std::os::unix::fs::MetadataExt;

    let tmp = TempDir::new("reader-group-lifecycle");
    let stream_dir = tmp.0.join("logs-stream");
    let gid = unsafe { libc::getegid() };
    let access = crate::EvidenceAccess::ReaderGroup(gid);
    let policy = Policy {
        retain_seconds: 3600,
        rotate_seconds: 3600,
        segment_bytes: 4096,
        max_bytes: 65536,
        zstd_level: 1,
        seal_idle_seconds: 60,
        ..Policy::default()
    };
    let opts = WriterOptions {
        evidence_access: access,
        flush_interval: Duration::from_millis(50),
        sync_interval: Duration::from_millis(50),
        maintain_interval: Duration::from_millis(50),
        ..WriterOptions::default()
    };

    let writer = AsyncLogWriter::open(&stream_dir, Some(policy), &opts).unwrap();
    let def = Arc::new(Definition::service("svc"));
    let payload = "x".repeat(512);
    for i in 0..40_u64 {
        let (out, _) = writer.write_batch_sync(&[(
            Arc::clone(&def),
            sample_log_record(&format!("{payload}-{i}"), now_epoch_ms()),
        )]);
        assert_eq!(out, vec![WriteOutcome::Accepted]);
    }
    assert!(writer.force_rotate_and_compress());
    // Trigger retention eviction so `pruned.json` is written too.
    if let Some((_, _, oldest)) = writer.oldest_evictable_segment() {
        let _ = writer.evict_segment_if_oldest(&oldest).unwrap();
    }
    let _ = writer.sync_now().unwrap();

    let dmeta = fs::symlink_metadata(&stream_dir).unwrap();
    assert_eq!(dmeta.mode() & 0o777, 0o750);
    assert_eq!(dmeta.gid(), gid);

    let mut saw_evidence = 0usize;
    let mut saw_lock = false;
    for entry in fs::read_dir(&stream_dir).unwrap() {
        let entry = entry.unwrap();
        let name = entry.file_name().into_string().unwrap();
        let meta = fs::symlink_metadata(entry.path()).unwrap();
        if name == "owner.lock" {
            assert_eq!(
                meta.mode() & 0o777,
                0o600,
                "owner.lock must remain strictly private 0600"
            );
            saw_lock = true;
        } else {
            assert_eq!(
                meta.mode() & 0o777,
                0o640,
                "evidence file `{name}` must have 0640 mode"
            );
            assert_eq!(
                meta.gid(),
                gid,
                "evidence file `{name}` must be owned by reader_group gid"
            );
            saw_evidence += 1;
        }
    }
    assert!(saw_lock, "owner.lock must exist");
    assert!(
        saw_evidence >= 3,
        "expected policy, segment/active, and sidecar evidence files"
    );
}

#[test]
fn reopen_unsynced_tail_syncs_before_slot_reuse_and_refuses_reuse_on_sync_fault() {
    use crate::store::{DefRef, Pending, StreamCore, SyncStage};
    use std::sync::Mutex;

    let tmp = TempDir::new("reopen-unsynced-tail");
    let make_pending = |msg: &str, ts: u64| Pending {
        def: DefRef::Def(Arc::new(Definition::service("journal"))),
        line: serde_json::to_vec(&sample_log_record(msg, ts)).unwrap(),
        received_span: None,
        _def_charge: None,
    };

    // Simulate crash: batch 1 synced into slot 0, batch 2 appended unsynced into slot 1, then drop.
    let (end1, end2) = {
        let mut core = StreamCore::open_with_access(
            &tmp.0,
            Some(small_policy()),
            crate::EvidenceAccess::Private,
        )
        .unwrap();
        let (_, _, p1, res1) = core.append_records_counted_with_pos(&[make_pending("b1", T0)], T0);
        res1.unwrap();
        let end1 = p1.unwrap().end_byte;
        core.sync_active().unwrap();
        let (_, _, p2, res2) = core
            .append_records_counted_with_pos(&[make_pending("b2-unsynced", T0 + 1000)], T0 + 1000);
        res2.unwrap();
        let end2 = p2.unwrap().end_byte;
        assert!(end2 > end1);
        (end1, end2)
    };

    let read_slots = || {
        let bytes = fs::read(layout::committed_len_path(&tmp.0.join(active_name(1)))).unwrap();
        let s0 = layout::parse_committed_len_slot(&bytes[..layout::LEN_SLOT_BYTES]).unwrap();
        let s1 = layout::parse_committed_len_slot(&bytes[layout::LEN_SLOT_BYTES..]).unwrap();
        (s0, s1)
    };
    let slots_before = read_slots();
    assert!(slots_before == (end1, end2) || slots_before == (end2, end1));

    // 1. If reopen durability sync fails, `try_reopen_active` MUST refuse reuse of gen 1 so
    //    neither `.len` slot is overwritten (#2).
    {
        let mut core = StreamCore::open_with_access_and_hook(
            &tmp.0,
            Some(small_policy()),
            crate::EvidenceAccess::Private,
            Some(Arc::new(|stage| {
                if stage == SyncStage::Data {
                    Err(std::io::Error::other("reopen data sync failed"))
                } else {
                    Ok(())
                }
            })),
        )
        .unwrap();
        assert_eq!(
            core.active_gen(),
            None,
            "must not reuse unsynced active on sync fault"
        );
        let (_, _, p3, res3) = core
            .append_records_counted_with_pos(&[make_pending("b3-fresh-gen", T0 + 2000)], T0 + 2000);
        res3.unwrap();
        assert_eq!(p3.unwrap().generation, 2, "must allocate fresh generation");
        assert_eq!(
            read_slots(),
            slots_before,
            "both gen-1 .len slots must remain completely untouched"
        );
    }

    // 2. On clean reopen of an unsynced tail, Data -> Len -> Dir sync MUST run during reopen
    //    BEFORE protecting the selected slot (#2).
    let tmp2 = TempDir::new("reopen-unsynced-tail-clean");
    {
        let mut core = StreamCore::open_with_access(
            &tmp2.0,
            Some(small_policy()),
            crate::EvidenceAccess::Private,
        )
        .unwrap();
        core.append_records_counted_with_pos(&[make_pending("c1", T0)], T0)
            .3
            .unwrap();
        core.sync_active().unwrap();
        core.append_records_counted_with_pos(&[make_pending("c2-unsynced", T0 + 1000)], T0 + 1000)
            .3
            .unwrap();
    }
    let reopen_stages: Arc<Mutex<Vec<SyncStage>>> = Arc::new(Mutex::new(Vec::new()));
    let st_cb = Arc::clone(&reopen_stages);
    let core2 = StreamCore::open_with_access_and_hook(
        &tmp2.0,
        Some(small_policy()),
        crate::EvidenceAccess::Private,
        Some(Arc::new(move |stage| {
            st_cb.lock().unwrap().push(stage);
            Ok(())
        })),
    )
    .unwrap();
    assert_eq!(core2.active_gen(), Some(1));
    assert_eq!(
        *reopen_stages.lock().unwrap(),
        vec![SyncStage::Data, SyncStage::Len, SyncStage::Dir],
        "reopen must durably sync Data -> Len -> Dir before protecting recovered .len slot"
    );
}

#[test]
fn failed_sync_poisons_active_generation_until_epoch_rotation() {
    use crate::store::SyncStage;
    use std::sync::Mutex;

    let tmp = TempDir::new("sync-poison-gen");
    let fail_data = Arc::new(Mutex::new(false));
    let fail_cb = Arc::clone(&fail_data);
    let opts = WriterOptions {
        flush_interval: Duration::from_mins(1),
        sync_interval: Duration::from_mins(1),
        sync_hook: Some(Arc::new(move |stage| {
            if stage == SyncStage::Data && *fail_cb.lock().unwrap() {
                return Err(std::io::Error::other("simulated writeback EIO"));
            }
            Ok(())
        })),
        ..WriterOptions::default()
    };

    let writer = AsyncLogWriter::open(&tmp.0, Some(small_policy()), &opts).unwrap();
    let def = Arc::new(Definition::service("journal"));
    let epoch1 = writer.epoch();

    let (_, _, pos1) =
        writer.write_batch_sync_with_position(&[(Arc::clone(&def), sample_log_record("b1", T0))]);
    let pos1 = pos1.unwrap();
    let synced1 = writer.sync_now().unwrap().unwrap();
    assert_eq!(synced1, pos1);

    // Append batch 2 and fail Data sync (simulating Linux writeback discarding dirty pages).
    let (_, _, pos2) = writer.write_batch_sync_with_position(&[(
        Arc::clone(&def),
        sample_log_record("b2-lost-writeback", T0 + 1000),
    )]);
    let pos2 = pos2.unwrap();
    *fail_data.lock().unwrap() = true;
    assert!(writer.sync_now().is_err());
    assert_eq!(writer.synced_through().as_ref(), Some(&synced1));

    // Even after the fault clears (as Linux errseq_t does on second fsync!), retrying `sync_now`
    // MUST STILL FAIL and MUST NOT falsely certify `pos2` (#3).
    *fail_data.lock().unwrap() = false;
    assert!(
        writer.sync_now().is_err(),
        "poisoned generation must refuse retry certification"
    );
    assert_eq!(
        writer.synced_through().as_ref(),
        Some(&synced1),
        "poisoned retry must not advance synced_through over uncertain tail"
    );

    // Appending a new batch retires the poisoned generation and rotates the writer epoch so
    // `pos2` from `epoch1` can never be certified by subsequent writes in `epoch2`.
    let (_, _, pos3) = writer.write_batch_sync_with_position(&[(
        Arc::clone(&def),
        sample_log_record("b3-new-epoch", T0 + 2000),
    )]);
    let pos3 = pos3.unwrap();
    assert_ne!(
        pos3.epoch, epoch1,
        "recovery from poisoned generation must rotate epoch"
    );
    assert_eq!(pos3.generation, 2);
    let synced3 = writer.sync_now().unwrap().unwrap();
    assert!(synced3.covers(&pos3));
    assert!(
        !synced3.covers(&pos2),
        "new epoch watermark must never certify poisoned receipt from prior epoch"
    );
}

#[test]
fn continuous_ingestion_does_not_starve_grouped_sync_deadline() {
    use std::sync::atomic::AtomicBool;

    let tmp = TempDir::new("continuous-sync-no-starve");
    let opts = WriterOptions {
        flush_interval: Duration::from_millis(15),
        sync_interval: Duration::from_millis(40),
        ..WriterOptions::default()
    };
    let writer = Arc::new(AsyncLogWriter::open(&tmp.0, Some(small_policy()), &opts).unwrap());
    let stop = Arc::new(AtomicBool::new(false));
    let w_bg = Arc::clone(&writer);
    let stop_bg = Arc::clone(&stop);
    let def = Arc::new(Definition::service("journal"));

    // Hammer the writer continuously with zero idle gaps while waiting for grouped sync.
    let producer = std::thread::spawn(move || {
        let mut seq = 0_u64;
        while !stop_bg.load(Ordering::Relaxed) {
            let _ = w_bg.write_batch_sync_with_position(&[(
                Arc::clone(&def),
                sample_log_record(&format!("burst-{seq}"), T0 + seq),
            )]);
            seq += 1;
        }
    });

    let deadline = std::time::Instant::now() + Duration::from_secs(2);
    let mut first_synced = None;
    let mut advanced_synced = None;
    while std::time::Instant::now() < deadline {
        if let Some(pos) = writer.synced_through() {
            if first_synced.is_none() {
                first_synced = Some(pos);
            } else if first_synced
                .as_ref()
                .is_some_and(|p| pos.end_byte > p.end_byte || pos.generation > p.generation)
            {
                advanced_synced = Some(pos);
                break;
            }
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    stop.store(true, Ordering::Relaxed);
    producer.join().unwrap();

    assert!(
        first_synced.is_some() && advanced_synced.is_some(),
        "grouped sync must keep advancing under continuous ingestion without starving sync_deadline (first={first_synced:?}, second={advanced_synced:?})"
    );
}

#[cfg(target_os = "linux")]
#[test]
fn maintain_dir_locks_before_touching_permissions_and_preserves_reader_group() {
    use std::os::unix::fs::MetadataExt;

    let tmp = TempDir::new("maintain-reader-group");
    let stream_dir = tmp.0.join("logs-stream");
    let gid = unsafe { libc::getegid() };
    let access = crate::EvidenceAccess::ReaderGroup(gid);
    let policy = Policy {
        retain_seconds: 3600,
        rotate_seconds: 3600,
        segment_bytes: 4096,
        max_bytes: 64 * 1024,
        zstd_level: 1,
        seal_idle_seconds: 60,
        ..Policy::default()
    };
    let opts = WriterOptions {
        evidence_access: access,
        flush_interval: Duration::from_millis(20),
        sync_interval: Duration::from_millis(20),
        ..WriterOptions::default()
    };

    let now_ms = now_epoch_ms();
    let writer = AsyncLogWriter::open(&stream_dir, Some(policy), &opts).unwrap();
    let def = Arc::new(Definition::service("svc"));
    let _ = writer.write_batch_sync(&[(Arc::clone(&def), sample_log_record("live-row", now_ms))]);
    let _ = writer.sync_now().unwrap();

    // 1. While live owner holds `owner.lock`, `maintain_dir` must return `owner_busy` WITHOUT
    //    revoking `0750` on the live directory or `0640` on evidence files (#7).
    let busy = maintain_dir(&stream_dir, None, now_ms + 1000, true).unwrap();
    assert!(busy.owner_busy, "live owner must cause owner_busy");
    let live_meta = fs::symlink_metadata(&stream_dir).unwrap();
    assert_eq!(
        live_meta.mode() & 0o777,
        0o750,
        "owner_busy maintain_dir must never revoke reader_group 0750 on live stream"
    );

    // 2. Once owner stops, `maintain_dir` succeeds and preserves 0750/0640 + gid on newly
    //    published segments and sidecars while keeping owner.lock at 0600 (#7).
    drop(writer);
    let rep = maintain_dir(&stream_dir, None, now_ms + 2000, true).unwrap();
    assert!(!rep.owner_busy);
    assert!(rep.rotated);
    assert!(stream_dir.join(col_name(1)).exists());
    assert!(stream_dir.join(idx_name(1)).exists());
    assert_eq!(
        fs::symlink_metadata(&stream_dir).unwrap().mode() & 0o777,
        0o750
    );
    for entry in fs::read_dir(&stream_dir).unwrap() {
        let entry = entry.unwrap();
        let name = entry.file_name().into_string().unwrap();
        let meta = fs::symlink_metadata(entry.path()).unwrap();
        if name == "owner.lock" {
            assert_eq!(meta.mode() & 0o777, 0o600);
        } else {
            assert_eq!(
                meta.mode() & 0o777,
                0o640,
                "maintained evidence file `{name}` must stay 0640"
            );
            assert_eq!(meta.gid(), gid);
        }
    }
}

#[cfg(target_os = "linux")]
#[test]
fn maintain_dir_rejects_mixed_0750_dir_with_private_0600_active_files() {
    use std::os::unix::fs::{MetadataExt, PermissionsExt};

    let tmp = TempDir::new("maintain-mixed-0750-0600");
    let stream_dir = tmp.0.join("logs-stream");
    let gid = unsafe { libc::getegid() };

    // Create a private stream (`0700` dir, `0600` active + policy), then widen ONLY the
    // directory to `0750` (leaving `active-1.jsonl` strictly private `0600`).
    let now_ms = now_epoch_ms();
    {
        let mut st = LogFsStore::open(&stream_dir, Some(small_policy())).unwrap();
        let def = Arc::new(Definition::service("svc"));
        st.write(&sample_log_record("private-secret", now_ms), Some(&def))
            .unwrap();
    }
    fs::set_permissions(&stream_dir, fs::Permissions::from_mode(0o750)).unwrap();

    // Both detection and `maintain_dir` MUST fail closed on mixed private/delegated evidence
    // without promoting `0600` evidence to `0640` segments (#1 / #7).
    assert!(
        fs_security::detect_existing_dir_evidence_access(&stream_dir).is_err(),
        "mixed 0750 dir with 0600 evidence must fail detection"
    );
    assert!(
        maintain_dir(&stream_dir, None, now_ms + 2000, true).is_err(),
        "maintain_dir must fail closed on mixed 0750/0600 stream"
    );
    assert!(
        !stream_dir.join(col_name(1)).exists(),
        "must not publish 0640 compressed segment from mixed private active file"
    );
    let act_meta = fs::symlink_metadata(stream_dir.join(active_name(1))).unwrap();
    assert_eq!(act_meta.mode() & 0o777, 0o600);
    assert_eq!(fs::symlink_metadata(&stream_dir).unwrap().gid(), gid);
}

#[test]
fn reopen_sync_fault_surfaces_in_writer_stats_and_last_sync_error() {
    use crate::store::{DefRef, Pending, StreamCore, SyncStage};

    let tmp = TempDir::new("reopen-sync-error-surface");
    let make_pending = |msg: &str, ts: u64| Pending {
        def: DefRef::Def(Arc::new(Definition::service("journal"))),
        line: serde_json::to_vec(&sample_log_record(msg, ts)).unwrap(),
        received_span: None,
        _def_charge: None,
    };

    // Simulate crash leaving an unsynced tail on generation 1.
    {
        let mut core = StreamCore::open_with_access(
            &tmp.0,
            Some(small_policy()),
            crate::EvidenceAccess::Private,
        )
        .unwrap();
        core.append_records_counted_with_pos(&[make_pending("b1", T0)], T0)
            .3
            .unwrap();
        core.sync_active().unwrap();
        core.append_records_counted_with_pos(&[make_pending("b2-unsynced", T0 + 1000)], T0 + 1000)
            .3
            .unwrap();
    }

    // Reopen via `AsyncLogWriter` with Data sync failing during reopen barrier: the writer
    // MUST surface the reopen sync error in `stats().sync_errors` AND `last_sync_error()`
    // while safely allocating fresh generation 2 on the next append (#6 / #2).
    let opts = WriterOptions {
        flush_interval: Duration::from_mins(1),
        sync_interval: Duration::from_mins(1),
        sync_hook: Some(Arc::new(|stage| {
            if stage == SyncStage::Data {
                Err(std::io::Error::other("injected reopen data sync fault"))
            } else {
                Ok(())
            }
        })),
        ..WriterOptions::default()
    };
    let writer = AsyncLogWriter::open(&tmp.0, Some(small_policy()), &opts).unwrap();
    assert!(
        writer.stats().sync_errors.load(Ordering::Relaxed) >= 1,
        "failed reopen durability barrier must increment writer sync_errors"
    );
    let err_msg = writer
        .last_sync_error()
        .expect("failed reopen durability barrier must populate last_sync_error");
    assert!(
        err_msg.contains("reopen durability sync failed"),
        "unexpected reopen sync diagnostic: {err_msg}"
    );
    let def = Arc::new(Definition::service("journal"));
    let (_, _, pos) = writer.write_batch_sync_with_position(&[(
        Arc::clone(&def),
        sample_log_record("after-reopen-fault", T0 + 2000),
    )]);
    assert_eq!(pos.unwrap().generation, 2);
}

#[cfg(all(unix, not(target_os = "linux")))]
#[test]
fn non_linux_unix_rejects_reader_group_with_unsupported() {
    let tmp = TempDir::new("nonlinux-reader-group-refuse");
    let gid = unsafe { libc::getegid() };
    // Private mode succeeds.
    let priv_opts = WriterOptions::default();
    let _priv_w = AsyncLogWriter::open(&tmp.0.join("priv"), Some(small_policy()), &priv_opts)
        .expect("private writer succeeds on non-Linux Unix");
    // Delegated ReaderGroup fails closed with Unsupported (#8 / #10).
    let del_opts = WriterOptions {
        evidence_access: crate::EvidenceAccess::ReaderGroup(gid),
        ..WriterOptions::default()
    };
    let err = match AsyncLogWriter::open(&tmp.0.join("delegated"), Some(small_policy()), &del_opts)
    {
        Ok(_) => panic!("non-Linux Unix must refuse delegated ReaderGroup"),
        Err(err) => err,
    };
    assert!(matches!(
        err,
        FsError::Io(ref io_err) if io_err.kind() == std::io::ErrorKind::Unsupported
    ));
}

#[test]
fn committed_epoch_positions_survive_sealing_and_unknown_kinds() {
    let tmp = TempDir::new("epoch");
    let mut store = LogFsStore::open(&tmp.0, None).unwrap();
    store.write_legacy_row(&rec(0, T0)).unwrap();
    store.flush().unwrap();
    let scan = || {
        let mut seen = vec![];
        let issues = compute::visit_committed(&tmp.0, 0, true, &interactive(), |p, _, _| {
            seen.push(p.clone());
        })
        .unwrap();
        assert!(issues.is_empty(), "{issues:?}");
        seen
    };
    let first = scan();
    assert_eq!(first.len(), 1);
    assert!(first[0].epoch.is_some());
    store.rotate_now(T0).unwrap();
    assert_eq!(scan(), first);
    drop(store);
    let extra = tmp.0.join(active_name(2));
    let data = "{\"vela_def\":\"future\"}\n{\"received_unix_nano\":2}\n";
    fs::write(&extra, format!("{data}{{\"received_unix_nano\":3}}\n")).unwrap();
    fs::write(layout::committed_len_path(&extra), data.len().to_string()).unwrap();
    let seen = scan();
    assert_eq!(seen.len(), 2);
    assert!(seen[1].epoch.is_none());
}

/// Limits delay compression, but never the reclamation of space.
#[test]
fn space_is_reclaimed_while_compression_waits() {
    use std::sync::atomic::{AtomicBool, Ordering};
    struct Guard;
    impl crate::DiskBudgetGuard for Guard {
        fn settle(self: Box<Self>, _: u64, _: u64) {}
        fn mark_dirty(self: Box<Self>) {}
    }
    #[derive(Default)]
    struct Hook(AtomicBool);
    impl crate::DiskBudgetHook for Hook {
        fn try_reserve(&self, _: u64) -> Option<Box<dyn crate::DiskBudgetGuard>> {
            Some(Box::new(Guard))
        }
        fn begin_mutation(&self, _: u64) -> Option<Box<dyn crate::DiskBudgetGuard>> {
            Some(Box::new(Guard))
        }
        fn start_background(&self, _: Duration) -> Option<Box<dyn std::any::Any + Send>> {
            self.0.load(Ordering::Relaxed).then(|| Box::new(()) as _)
        }
        fn rest(&self, _: u64, _: Duration) -> Option<Duration> {
            Some(Duration::ZERO)
        }
    }
    let tmp = TempDir::new("waits");
    let dir = tmp.0.join("stream");
    let hook = Arc::new(Hook::default());
    let policy = Policy {
        segment_bytes: 4096,
        max_bytes: 32 * 1024,
        ..Policy::default()
    };
    let options = WriterOptions {
        maintain_interval: Duration::from_millis(50),
        disk_budget: Some(hook.clone()),
        ..WriterOptions::default()
    };
    let writer = AsyncLogWriter::open(&dir, Some(policy), &options).unwrap();
    let def = Arc::new(Definition::service("svc"));
    let files = |suffix: &str| -> Vec<u64> {
        fs::read_dir(&dir)
            .unwrap()
            .filter_map(Result::ok)
            .filter(|e| e.file_name().to_str().unwrap().ends_with(suffix))
            .filter_map(|e| Some(e.metadata().ok()?.len()))
            .collect()
    };
    let mut n = 0;
    let mut write = |count: usize| {
        for _ in 0..count {
            n += 1;
            let record = sample_log_record(&format!("{} {n}", "x".repeat(500)), now_epoch_ms());
            let (out, _) = writer.write_batch_sync(&[(Arc::clone(&def), record)]);
            assert_eq!(out, [WriteOutcome::Accepted]);
        }
    };
    let until = |done: &dyn Fn() -> bool| {
        let start = std::time::Instant::now();
        while !done() {
            assert!(start.elapsed() < Duration::from_secs(30), "timeout");
            std::thread::sleep(Duration::from_millis(20));
        }
    };
    write(200);
    until(&|| files(".jsonl").iter().sum::<u64>() <= 32 * 1024);
    assert!(files(".col").is_empty());
    hook.0.store(true, Ordering::Relaxed);
    write(20);
    until(&|| !files(".col").is_empty());
}

/// A span as the OTLP projection stores it, with every member that a
/// compact line can leave out.
fn compact_span(i: u64) -> LogRecord {
    let start = T0 * 1_000_000 + i * 1_000_000;
    let end = start + 1_597_474 + i;
    let span = json!({
        "attrs_truncated": false,
        "dropped_count": 0,
        "duration_ms": (end - start) as f64 / 1_000_000.0,
        "end_unix_nano": end.to_string(),
        "kind": "server",
        "parent_provenance": "root",
        "projection": "full",
        "stack_truncated": false,
        "start_unix_nano": start.to_string(),
        "status": "ok",
    });
    LogRecord {
        time_unix_nano: Some(start),
        observed_time_unix_nano: Some(end),
        received_unix_nano: start + 5_000_000,
        severity_number: Some(9),
        severity_text: Some("INFO".into()),
        body: Some(json!(format!("GET /cart/{i}"))),
        attributes: [
            ("http.route".to_owned(), json!("/cart")),
            ("otel.span".to_owned(), span),
        ]
        .into_iter()
        .collect(),
        trace_id: Some(format!("{:032x}", i / 4 + 1)),
        span_id: Some(format!("{:016x}", i + 1)),
        event_name: Some("otel.span".into()),
        ..LogRecord::default()
    }
}

/// A log record whose observed time, severity text and redaction are implied.
fn compact_log(i: u64) -> LogRecord {
    let time = T0 * 1_000_000 + i * 1_000_000;
    LogRecord {
        redaction: Some(Box::new(vela_core::diagnostics::Redaction {
            policy_version: 1,
            removed_keys: Vec::new(),
            removed_keys_overflow: 0,
            rewritten_values: 2,
        })),
        time_unix_nano: Some(time),
        observed_time_unix_nano: Some(time),
        received_unix_nano: time + 7_000_000,
        severity_number: Some(13),
        severity_text: Some("WARN".into()),
        body: Some(json!(format!("handled request {i} from [REDACTED]"))),
        attributes: [("user.id".to_owned(), json!(i.to_string()))]
            .into_iter()
            .collect(),
        ..LogRecord::default()
    }
}

/// Every record line of `dir`'s active file `n`, decoded.
fn stored_records(dir: &Path, n: u64) -> (Vec<String>, Vec<LogRecord>) {
    let text = active_text(dir, n);
    let lines: Vec<String> = text
        .lines()
        .filter(|l| !l.contains("_def\""))
        .map(str::to_owned)
        .collect();
    let records = lines
        .iter()
        .map(|line| match vela_core::classify(line) {
            Some(vela_core::Line::Record(rec)) => rec,
            other => panic!("not a record: {other:?} {line}"),
        })
        .collect();
    (lines, records)
}

fn rows_of(dir: &Path, spec: &QuerySpec) -> Vec<serde_json::Value> {
    let report = query_dir_report(dir, spec).expect("query");
    assert_eq!(report.unreadable, 0);
    report
        .records
        .iter()
        .map(|row| serde_json::to_value(row).unwrap())
        .collect()
}

fn expected_rows(records: &[LogRecord], def: &Definition) -> Vec<serde_json::Value> {
    records
        .iter()
        .map(|rec| serde_json::to_value(rec.to_row(Some(def))).unwrap())
        .collect()
}

fn everything() -> QuerySpec {
    QuerySpec {
        limit: 100_000,
        max_bytes: usize::MAX,
        ..QuerySpec::default()
    }
}

#[test]
fn compact_records_read_as_full_records() {
    let tmp = TempDir::new("compact");
    let dir = &tmp.0;
    let def = Arc::new(Definition::service("checkout"));
    let records: Vec<LogRecord> = (0..20)
        .map(|i| {
            if i % 2 == 0 {
                compact_span(i)
            } else {
                compact_log(i)
            }
        })
        .collect();
    let mut store = LogFsStore::open(dir, None).expect("open");
    for rec in &records {
        store.write(rec, Some(&def)).expect("write");
    }
    store.flush().expect("flush");
    let (lines, stored) = stored_records(dir, 1);
    for (line, (stored, original)) in lines.iter().zip(stored.iter().zip(&records)) {
        assert!(line.contains("\"vela_c\":["), "{line}");
        for left_out in [
            "received_unix_nano",
            "observed_time_unix_nano",
            "severity_text",
            "start_unix_nano",
            "duration_ms",
            "projection",
            "policy_version",
            "event_name",
        ] {
            assert!(!line.contains(left_out), "{left_out} in {line}");
        }
        let mut stored = stored.clone();
        assert_eq!(stored.res, Some(1));
        stored.res = None;
        assert_eq!(&stored, original, "{line}");
    }
    let want = expected_rows(&records, &def);
    assert_eq!(rows_of(dir, &everything()), want);
    store.rotate_now(T0).expect("rotate");
    assert!(dir.join(col_name(1)).exists());
    assert_eq!(rows_of(dir, &everything()), want);
    let spans = QuerySpec {
        code: Some("otel.span".into()),
        ..everything()
    };
    let want_spans: Vec<_> = want.iter().step_by(2).cloned().collect();
    assert_eq!(rows_of(dir, &spans), want_spans);
}

#[test]
fn compact_and_full_lines_share_a_file() {
    let tmp = TempDir::new("compact-mixed");
    let dir = &tmp.0;
    let def = Arc::new(Definition::service("alpha"));
    // Nothing of this record is implied, so its line is a full one.
    let plain = LogRecord {
        time_unix_nano: Some(T0 * 1_000_000),
        received_unix_nano: T0 * 1_000_000 + 1,
        severity_number: Some(9),
        severity_text: Some("info".into()),
        body: Some(json!("plain")),
        ..LogRecord::default()
    };
    assert_eq!(plain.compact_mask(), 0);
    let mut store = LogFsStore::open(dir, None).expect("open");
    store.write_legacy_row(&rec(0, T0)).expect("legacy");
    store.write(&plain, Some(&def)).expect("plain");
    store.write(&compact_span(1), Some(&def)).expect("span");
    store.write(&compact_log(2), Some(&def)).expect("log");
    store.flush().expect("flush");
    drop(store);
    // A later owner continues the same file.
    let mut store = LogFsStore::open(dir, None).expect("reopen");
    store.write(&compact_span(3), Some(&def)).expect("span");
    store.flush().expect("flush");
    let text = active_text(dir, 1);
    assert_eq!(text.matches("\"received_unix_nano\"").count(), 2, "{text}");
    assert_eq!(text.matches("\"vela_c\"").count(), 3, "{text}");
    let rows = rows_of(dir, &everything());
    assert_eq!(rows.len(), 5);
    let want = expected_rows(
        &[plain, compact_span(1), compact_log(2), compact_span(3)],
        &def,
    );
    assert_eq!(rows[1..], want[..]);
    store.rotate_now(T0).expect("rotate");
    assert_eq!(rows_of(dir, &everything())[1..], want[..]);
}

#[test]
fn absent_fields_stay_absent_in_compact_lines() {
    let tmp = TempDir::new("compact-absent");
    let dir = &tmp.0;
    let def = Arc::new(Definition::service("alpha"));
    let mut span = compact_span(1);
    {
        let meta = span.attributes["otel.span"].as_object_mut().unwrap();
        for key in ["projection", "dropped_count", "attrs_truncated"] {
            meta.remove(key);
        }
    }
    span.severity_text = None;
    span.observed_time_unix_nano = None;
    let mut log = compact_log(2);
    log.severity_text = None;
    log.redaction = None;
    // A severity text that is not the short name stays.
    let mut other = compact_log(3);
    other.severity_text = Some("Warning".into());
    // Implied by nothing: a time of zero and a non-default redaction.
    let mut zero = compact_log(4);
    zero.time_unix_nano = Some(0);
    zero.observed_time_unix_nano = Some(0);
    zero.redaction.as_mut().unwrap().removed_keys = vec!["password".into()];
    let records = [span, log, other, zero];
    let mut store = LogFsStore::open(dir, None).expect("open");
    for rec in &records {
        store.write(rec, Some(&def)).expect("write");
    }
    store.flush().expect("flush");
    let (lines, stored) = stored_records(dir, 1);
    assert!(lines[0].contains("\"vela_c\""), "{}", lines[0]);
    assert!(lines[1].contains("\"vela_c\""), "{}", lines[1]);
    assert!(
        lines[2].contains("\"severity_text\":\"Warning\""),
        "{}",
        lines[2]
    );
    assert!(
        lines[3].contains("\"observed_time_unix_nano\":0"),
        "{}",
        lines[3]
    );
    assert!(lines[3].contains("\"password\""), "{}", lines[3]);
    for (mut stored, original) in stored.into_iter().zip(&records) {
        stored.res = None;
        assert_eq!(&stored, original);
    }
    let meta = &rows_of(dir, &everything())[0]["fields"]["otel.span"];
    for key in ["projection", "dropped_count", "attrs_truncated"] {
        assert!(meta.get(key).is_none(), "{key} in {meta}");
    }
    assert_eq!(meta["stack_truncated"], json!(false));
}

#[test]
fn block_and_reverse_reads_restore_compact_lines() {
    let tmp = TempDir::new("compact-blocks");
    let dir = &tmp.0;
    let def = Arc::new(Definition::service("checkout"));
    let policy = Policy {
        segment_bytes: 4 * 1024 * 1024,
        max_bytes: 64 * 1024 * 1024,
        ..Policy::default()
    };
    let records: Vec<LogRecord> = (0..3000)
        .map(|i| {
            let mut rec = if i % 3 == 0 {
                compact_log(i)
            } else {
                compact_span(i)
            };
            rec.attributes
                .insert("padding".into(), json!(format!("{i:0>200}")));
            rec
        })
        .collect();
    let mut store = LogFsStore::open(dir, Some(policy)).expect("open");
    for rec in &records {
        store.write(rec, Some(&def)).expect("write");
    }
    store.rotate_now(T0).expect("rotate");
    let blocks = crate::blocks::Blocks::open(dir, 1, None).unwrap();
    assert!(blocks.blocks.unwrap().columns.is_some());
    let want = expected_rows(&records, &def);
    assert_eq!(rows_of(dir, &everything()), want);
    // The newest matches, read from the end of the segment.
    let newest = QuerySpec {
        limit: 7,
        ..everything()
    };
    assert_eq!(rows_of(dir, &newest), want[want.len() - 7..]);
    let tail: Vec<_> = tail_dir(dir, 9, &interactive())
        .expect("tail")
        .records
        .iter()
        .map(|row| serde_json::to_value(row).unwrap())
        .collect();
    assert_eq!(tail, want[want.len() - 9..]);
    // One trace in the middle, found through the block filters.
    let trace = records[1501].trace_id.clone().unwrap();
    let one = QuerySpec {
        filter: Some(vela_core::Filter::parse(&format!("trace_id = \"{trace}\"")).unwrap()),
        ..everything()
    };
    let want_one: Vec<_> = records
        .iter()
        .zip(&want)
        .filter(|(rec, _)| rec.trace_id.as_deref() == Some(&trace))
        .map(|(_, row)| row.clone())
        .collect();
    assert!(!want_one.is_empty());
    assert_eq!(rows_of(dir, &one), want_one);
    // Slow spans: the number is only in restored `duration_ms`.
    let least = Least::new(1.599);
    let mut slow = Vec::new();
    let report = visit_dir(
        dir,
        &everything(),
        Need::AtLeast("duration_ms", &least),
        &interactive(),
        |row| {
            let took = row
                .fields
                .get("otel.span")
                .and_then(|span| span.get("duration_ms"));
            if took
                .and_then(serde_json::Value::as_f64)
                .is_some_and(|took| took >= 1.599)
            {
                slow.push(row.ts_ms);
            }
        },
    );
    report.expect("visit");
    let want_slow = records
        .iter()
        .filter(|rec| {
            rec.attributes
                .get("otel.span")
                .and_then(|span| span["duration_ms"].as_f64())
                .is_some_and(|took| took >= 1.599)
        })
        .count();
    assert!(want_slow > 0);
    assert_eq!(slow.len(), want_slow);
}

#[test]
fn idle_generations_are_sealed() {
    let tmp = TempDir::new("idle");
    let dir = &tmp.0;
    let def = Arc::new(Definition::service("quiet"));
    let mut store = LogFsStore::open(dir, None).expect("open");
    assert_eq!(store.policy().seal_idle_seconds, 60);
    // A few records stay raw however long they wait.
    store.write(&compact_log(0), Some(&def)).expect("write");
    store.flush().expect("flush");
    store
        .maintain_report(now_epoch_ms() + 600_000, false)
        .expect("maintain");
    assert!(
        dir.join(active_name(1)).exists(),
        "a small generation was sealed"
    );
    let mut i = 1;
    while store.active_bytes() < IDLE_SEAL_MIN_BYTES {
        store.write(&compact_log(i), Some(&def)).expect("write");
        store.flush().expect("flush");
        i += 1;
    }
    let now = now_epoch_ms();
    store
        .maintain_report(now + 30_000, false)
        .expect("maintain");
    assert!(
        dir.join(active_name(1)).exists(),
        "sealed before it was idle"
    );
    store
        .maintain_report(now + 61_000, false)
        .expect("maintain");
    assert!(
        !dir.join(active_name(1)).exists(),
        "an idle generation stays raw"
    );
    assert!(dir.join(col_name(1)).exists());
    assert_eq!(rows_of(dir, &everything()).len(), i as usize);

    // `0` never seals an idle generation.
    let tmp = TempDir::new("idle-off");
    let dir = &tmp.0;
    let policy = Policy {
        seal_idle_seconds: 0,
        ..Policy::default()
    };
    let mut store = LogFsStore::open(dir, Some(policy)).expect("open");
    for i in 0..1000 {
        store.write(&compact_log(i), Some(&def)).expect("write");
    }
    store.flush().expect("flush");
    assert!(store.active_bytes() >= IDLE_SEAL_MIN_BYTES);
    store
        .maintain_report(now_epoch_ms() + 600_000, false)
        .expect("maintain");
    assert!(dir.join(active_name(1)).exists());
}

/// Generation `n` of `dir`, sealed from these lines by the store.
fn sealed_v7(dir: &Path, n: u64, lines: &[String]) -> SegmentMeta {
    drop(LogFsStore::open(dir, None).unwrap());
    let raw = lines.join("\n") + "\n";
    fs::write(dir.join(active_name(n)), raw).unwrap();
    assert!(store::compress_old(dir, n, 3).unwrap());
    let meta = layout::read_meta(&dir.join(idx_name(n))).unwrap();
    assert_eq!(meta.version, 7);
    meta
}

/// The same in columns.
fn sealed_v8(dir: &Path, n: u64, lines: &[String]) -> SegmentMeta {
    drop(LogFsStore::open(dir, None).unwrap());
    let raw = lines.join("\n") + "\n";
    fs::write(dir.join(active_name(n)), raw).unwrap();
    assert!(store::compress(dir, n, 3).unwrap());
    let meta = layout::read_meta(&dir.join(idx_name(n))).unwrap();
    assert_eq!(meta.version, 8);
    meta
}

fn rows_lines(rows: impl IntoIterator<Item = Row>) -> Vec<String> {
    rows.into_iter()
        .map(|row| serde_json::to_string(&row).unwrap())
        .collect()
}

#[test]
fn trust_reads_only_the_seal_trailer() {
    let tmp = TempDir::new("seal-trust");
    let dir = &tmp.0;
    let meta = sealed_v7(dir, 1, &rows_lines((0..2000).map(|i| rec(i, T0))));
    let seg = dir.join(seg_name(1));
    let before = crate::TAGS_COMPUTED.get();
    assert_eq!(meta.trust_for(&seg), MetaTrust::Trusted);
    // Damage in the middle of the payload, which trust does not read.
    let mut bytes = fs::read(&seg).unwrap();
    let middle = bytes.len() / 2;
    bytes[middle] ^= 0x10;
    fs::write(&seg, &bytes).unwrap();
    assert_eq!(meta.trust_for(&seg), MetaTrust::Trusted);
    let pace = compute::fast();
    assert!(compute::verified(&seg, &meta, &pace));
    assert_eq!(crate::TAGS_COMPUTED.get(), before);
    // The frame that a scan reads is checked.
    let report = query_dir_report(dir, &QuerySpec::default()).unwrap();
    assert_eq!(report.unreadable, 1);
}

#[test]
fn a_same_length_payload_of_another_seal_is_not_trusted() {
    let lines = rows_lines((0..500).map(|i| rec(i, T0)));
    let (a, b) = (TempDir::new("seal-a"), TempDir::new("seal-b"));
    let meta = sealed_v7(&a.0, 1, &lines);
    sealed_v7(&b.0, 1, &lines);
    let seg = a.0.join(seg_name(1));
    let other = b.0.join(seg_name(1));
    let intact = fs::read(&seg).unwrap();
    let copied = fs::read(&other).unwrap();
    assert_eq!(intact.len(), copied.len());
    assert_ne!(intact, copied);
    let expect_untrusted = |payload: &[u8]| {
        fs::write(&seg, payload).unwrap();
        assert_eq!(meta.trust_for(&seg), MetaTrust::IntegrityMismatch);
        assert!(crate::blocks::Blocks::open(&a.0, 1, None).is_none());
        let report = query_dir_report(&a.0, &QuerySpec::default()).unwrap();
        assert_eq!(report.unreadable, 1);
    };
    // A copied file of another seal, which reads the same records.
    expect_untrusted(&copied);
    assert_eq!(
        query_dir_report(&a.0, &QuerySpec::default())
            .unwrap()
            .records
            .len(),
        200
    );
    // The same records compressed again, with or without a trailer.
    let raw = zstd::decode_all(&intact[..]).unwrap();
    let mut again = zstd::encode_all(&raw[..], 3).unwrap();
    expect_untrusted(&again);
    again.extend(&intact[intact.len() - seal::LEN as usize..]);
    expect_untrusted(&again);
    // A trailer that is cut, or that says something else.
    expect_untrusted(&intact[..intact.len() - 1]);
    expect_untrusted(&intact[..intact.len() - seal::LEN as usize]);
    let mut wrong = intact.clone();
    let at = wrong.len() - 20;
    wrong[at] ^= 1;
    expect_untrusted(&wrong);
    fs::write(&seg, &intact).unwrap();
    assert_eq!(meta.trust_for(&seg), MetaTrust::Trusted);
    // An index that names another seal.
    let mut moved = meta.clone();
    moved.seal = layout::read_meta(&b.0.join(idx_name(1))).unwrap().seal;
    moved.meta_checksum = Some(moved.compute_meta_checksum());
    assert_eq!(moved.trust_for(&seg), MetaTrust::IntegrityMismatch);
}

#[test]
fn frames_without_a_content_checksum_are_unreadable() {
    let tmp = TempDir::new("seal-nochecksum");
    let dir = &tmp.0;
    let mut meta = sealed_v7(dir, 1, &rows_lines((0..50).map(|i| rec(i, T0))));
    let seg = dir.join(seg_name(1));
    let raw = zstd::decode_all(&fs::read(&seg).unwrap()[..]).unwrap();
    let mut encoder = zstd::bulk::Compressor::new(3).unwrap();
    encoder.include_checksum(false).unwrap();
    let mut payload = encoder.compress(&raw).unwrap();
    let trailer = seal::Trailer {
        data_len: payload.len() as u64,
        frames: 1,
        ..meta.expected_trailer().unwrap()
    };
    payload.extend(trailer.encode());
    fs::write(&seg, &payload).unwrap();
    fs::remove_file(dir.join(layout::blocks_name(1))).unwrap();
    meta.compressed_bytes = payload.len() as u64;
    meta.frames = Some(1);
    meta.meta_checksum = Some(meta.compute_meta_checksum());
    atomic_write_json(&dir.join(idx_name(1)), &meta).unwrap();
    // The binding holds, but the frame cannot be checked.
    assert_eq!(meta.trust_for(&seg), MetaTrust::Trusted);
    let report = query_dir_report(dir, &QuerySpec::default()).unwrap();
    assert_eq!((report.records.len(), report.unreadable), (0, 1));
    let pace = compute::fast();
    assert_eq!(verify_dir(dir, &pace).unwrap().damaged, [1]);
}

#[test]
fn v6_segments_keep_their_payload_tag_check() {
    let tmp = TempDir::new("v6-tag");
    let dir = &tmp.0;
    let raw = rows_lines((0..20).map(|i| rec(i, T0))).join("\n") + "\n";
    let meta = search_segment(dir, 1, raw.as_bytes());
    assert_eq!((meta.version, meta.seal.as_ref()), (6, None));
    let seg = dir.join(seg_name(1));
    let before = crate::TAGS_COMPUTED.get();
    assert_eq!(meta.trust_for(&seg), MetaTrust::Trusted);
    assert_eq!(crate::TAGS_COMPUTED.get(), before + 1);
    // A block index of an earlier format is unknown.
    fs::write(dir.join(layout::blocks_name(1)), b"VELABLK\x01junk").unwrap();
    assert!(crate::blocks::Blocks::open(dir, 1, None).is_none());
    let all = query_dir_report(dir, &QuerySpec::default()).unwrap();
    assert_eq!((all.records.len(), all.unreadable), (20, 0));
    // Another payload of the same length.
    let other = raw.replace("rec-1", "rec-X");
    let mut bytes = zstd::encode_all(other.as_bytes(), 1).unwrap();
    bytes.resize(fs::metadata(&seg).unwrap().len() as usize, 0);
    fs::write(&seg, &bytes).unwrap();
    assert_eq!(meta.trust_for(&seg), MetaTrust::IntegrityMismatch);
    assert_eq!(
        query_dir_report(dir, &QuerySpec::default())
            .unwrap()
            .unreadable,
        1
    );
    let pace = compute::fast();
    assert_eq!(verify_dir(dir, &pace).unwrap().damaged, [1]);
}

#[test]
fn a_leftover_checks_file_is_ignored() {
    let tmp = TempDir::new("checks-leftover");
    let dir = &tmp.0;
    sealed_v7(dir, 1, &rows_lines((0..100).map(|i| rec(i, T0))));
    let checks = dir.join(crate::checks::CHECKS_FILE);
    let only = QuerySpec {
        field_equals: BTreeMap::from([("latency_ms".into(), "12.0".into())]),
        limit: 1000,
        ..QuerySpec::default()
    };
    let expected = query_dir_report(dir, &only).unwrap();
    assert_eq!((expected.records.len(), expected.unreadable), (4, 0));
    for leftover in [
        r#"{"version":1,"checked":[],"damaged":[[1,1]]}"#,
        r#"{"version":1,"checked":[[1,1,0]],"damaged":[]}"#,
        "{",
    ] {
        fs::write(&checks, leftover).unwrap();
        let report = query_dir_report(dir, &only).unwrap();
        assert_eq!(
            (report.records, report.unreadable),
            (expected.records.clone(), 0)
        );
        assert!(crate::blocks::Blocks::open(dir, 1, None).is_some());
    }
    let pace = compute::fast();
    assert_eq!(verify_dir(dir, &pace).unwrap().damaged, [0; 0]);
    assert!(checks.exists(), "verification changes nothing");
    drop(LogFsStore::open(dir, None).unwrap());
    assert!(!checks.exists(), "the owner deletes it");
}

#[test]
fn attribute_equality_matches_full_scan_with_and_without_value_filters() {
    let tmp = TempDir::new("value-filters");
    let dir = &tmp.0;
    let row = |i: u64| {
        let mut row = rec(i, T0);
        row.fields
            .insert("user.id".into(), json!(format!("u{}", i % 37)));
        row.fields.insert("n".into(), json!(i % 11));
        row.fields
            .insert("http".into(), json!({"route": format!("/r{}", i % 5)}));
        if i.is_multiple_of(3) {
            row.fields.insert("sometimes".into(), json!("yes"));
        }
        if i >= 3000 {
            row.fields.insert("late".into(), json!(true));
        }
        row
    };
    // Version 6, version 7 with and without its block index, and raw.
    let raw = |range: std::ops::Range<u64>| rows_lines(range.map(row)).join("\n") + "\n";
    let v6 = search_segment(dir, 1, raw(0..1000).as_bytes());
    assert_eq!(v6.version, 6);
    sealed_v7(dir, 2, &rows_lines((1000..3500).map(row)));
    sealed_v7(dir, 3, &rows_lines((3500..4500).map(row)));
    fs::remove_file(dir.join(layout::blocks_name(3))).unwrap();
    sealed_v8(dir, 4, &rows_lines((4500..14_500).map(row)));
    fs::write(dir.join(active_name(5)), raw(14_500..14_800)).unwrap();
    let blocks = crate::blocks::Blocks::open(dir, 2, None)
        .unwrap()
        .blocks
        .unwrap();
    assert!(blocks.parts.len() > 2);

    let mut specs = Vec::new();
    for (key, value) in [
        ("user.id", "u3"),
        ("user.id", "u-none"),
        ("n", "7"),
        ("n", "70"),
        ("sometimes", "yes"),
        ("late", "true"),
        ("late", "false"),
        ("http", r#"{"route":"/r1"}"#),
    ] {
        specs.push(QuerySpec {
            field_equals: BTreeMap::from([(key.into(), value.into())]),
            ..QuerySpec::default()
        });
    }
    for text in [
        r#"attributes["user.id"] = "u5""#,
        r#"attributes["user.id"] in ["u1", "u2", "nobody"]"#,
        r#"attributes.http.route = "/r2""#,
        r#"attributes.http.route = "/none""#,
        r#"attributes.sometimes = "yes" and attributes["user.id"] = "u9""#,
        r#"attributes.sometimes = "no" or attributes["user.id"] = "u9""#,
        r#"not attributes["user.id"] = "u9""#,
        "attributes.n = 7",
    ] {
        specs.push(QuerySpec {
            filter: Some(vela_core::Filter::parse(text).unwrap()),
            ..QuerySpec::default()
        });
    }
    for mut spec in specs {
        spec.limit = 100_000;
        spec.max_bytes = 1 << 30;
        let (expected, issues, _) = search_history(dir, &spec, true);
        assert!(issues.is_empty(), "{issues:?}");
        let (rows, issues, _) = search_history(dir, &spec, false);
        assert!(issues.is_empty(), "{issues:?}");
        assert_eq!(rows, expected, "{spec:?}");
        let report = query_dir_report(dir, &spec).unwrap();
        assert!(!report.incomplete(), "{spec:?}");
        let mut records = report.records;
        records.sort_by_key(|row| row.ts_ms);
        let mut expected = expected;
        expected.sort_by_key(|row| row.ts_ms);
        assert_eq!(records, expected, "{spec:?}");
    }
    let absent = QuerySpec {
        field_equals: BTreeMap::from([("user.id".into(), "u-none".into())]),
        ..QuerySpec::default()
    };
    assert!(!blocks.select(&absent, None, &mut false).contains(&true));
    let columns = crate::blocks::Blocks::open(dir, 4, None).unwrap();
    assert!(columns.blocks.unwrap().parts.len() > 2);
}

#[test]
fn a_damaged_sealed_copy_never_hides_its_raw_generation() {
    let tmp = TempDir::new("sealed-and-raw");
    let dir = &tmp.0;
    let lines = rows_lines((0..2000).map(|i| rec(i, T0)));
    sealed_v7(dir, 1, &lines);
    let raw = lines.join("\n") + "\n";
    let all = QuerySpec {
        limit: 10_000,
        max_bytes: 1 << 30,
        ..QuerySpec::default()
    };
    // Every record once: as rows, distinct ids, and counted.
    let counts = || {
        let report = query_dir_report(dir, &all).unwrap();
        let ids = report.records.iter().filter_map(|row| row.id.clone());
        let ids = ids.collect::<BTreeSet<_>>().len();
        let agg = aggregate_dir(dir, &AggregateSpec::default()).unwrap();
        assert_eq!(report.unreadable > 0, agg.segments_unreadable > 0);
        (
            report.records.len(),
            ids,
            agg.matched_records,
            report.unreadable > 0,
        )
    };
    // A crash left the raw copy next to a published segment.
    fs::write(dir.join(active_name(1)), &raw).unwrap();
    assert_eq!(counts(), (2000, 2000, 2000, false));
    // The sealed copy is damaged where trust does not look, after frames
    // that decode.
    let seg = dir.join(seg_name(1));
    let mut bytes = fs::read(&seg).unwrap();
    let middle = bytes.len() / 2;
    bytes[middle] ^= 0x10;
    fs::write(&seg, &bytes).unwrap();
    assert_eq!(counts(), (2000, 2000, 2000, true));
}

#[test]
fn a_verified_sealed_copy_is_read_instead_of_a_damaged_raw_one() {
    let tmp = TempDir::new("raw-damaged");
    let dir = &tmp.0;
    let lines = rows_lines((0..2000).map(|i| rec(i, T0)));
    sealed_v7(dir, 1, &lines);
    // A raw copy of the same length, with one record that no longer parses.
    let mut raw = (lines.join("\n") + "\n").into_bytes();
    let at = raw.len() / 2;
    let start = at - raw[..at].iter().rev().position(|&b| b == b'\n').unwrap();
    assert_eq!(raw[start], b'{');
    raw[start] = b'x';
    fs::write(dir.join(active_name(1)), &raw).unwrap();
    let all = QuerySpec {
        limit: 10_000,
        max_bytes: 1 << 30,
        ..QuerySpec::default()
    };
    let report = query_dir_report(dir, &all).unwrap();
    let ids = report.records.iter().filter_map(|row| row.id.clone());
    let ids = ids.collect::<BTreeSet<_>>().len();
    let agg = aggregate_dir(dir, &AggregateSpec::default()).unwrap();
    assert_eq!(
        (report.records.len(), ids, agg.matched_records),
        (2000, 2000, 2000)
    );
    assert!(report.unreadable > 0 && agg.segments_unreadable > 0);
}

#[test]
fn a_sealed_copy_without_frame_checksums_never_hides_its_raw_generation() {
    let tmp = TempDir::new("sealed-unchecked");
    let dir = &tmp.0;
    let lines = rows_lines((0..2000).map(|i| rec(i, T0)));
    let mut meta = sealed_v7(dir, 1, &lines);
    let raw = lines.join("\n") + "\n";
    // The same text in a frame that zstd decodes but cannot check.
    let seg = dir.join(seg_name(1));
    let mut encoder = zstd::bulk::Compressor::new(3).unwrap();
    encoder.include_checksum(false).unwrap();
    let mut payload = encoder.compress(raw.as_bytes()).unwrap();
    let trailer = seal::Trailer {
        data_len: payload.len() as u64,
        frames: 1,
        ..meta.expected_trailer().unwrap()
    };
    payload.extend(trailer.encode());
    fs::write(&seg, &payload).unwrap();
    meta.compressed_bytes = payload.len() as u64;
    meta.frames = Some(1);
    meta.meta_checksum = Some(meta.compute_meta_checksum());
    atomic_write_json(&dir.join(idx_name(1)), &meta).unwrap();
    assert_eq!(meta.trust_for(&seg), MetaTrust::Trusted);
    fs::write(dir.join(active_name(1)), &raw).unwrap();

    let all = QuerySpec {
        limit: 10_000,
        max_bytes: 1 << 30,
        ..QuerySpec::default()
    };
    let report = query_dir_report(dir, &all).unwrap();
    assert_eq!(report.records.len(), 2000);
    assert!(report.unreadable > 0);
}

#[test]
fn span_probes_count_ids_only_from_verified_frames() {
    let tmp = TempDir::new("span-probe");
    let dir = &tmp.0;
    let trace = "ab".repeat(16);
    let lines = rows_lines((0..2000).map(|i| {
        let mut row = rec(i, T0);
        row.trace_id = Some(trace.clone());
        row.fields
            .insert("span_id".into(), json!(format!("{i:016x}")));
        row
    }));
    let mut meta = sealed_v7(dir, 1, &lines);
    let wanted: BTreeSet<String> = [format!("{:016x}", 5)].into();
    let probe = || {
        let (mut lines, mut bytes) = (1_000_000, 1 << 30);
        probe_matching_span_ids(dir, &trace, &wanted, None, None, &mut lines, &mut bytes).unwrap()
    };
    let found = probe();
    assert_eq!((found.found, found.incomplete), (wanted.clone(), false));

    // Damage at the end of the payload, long after the id.
    let seg = dir.join(seg_name(1));
    let intact = fs::read(&seg).unwrap();
    let mut bytes = intact.clone();
    let at = bytes.len() - seal::LEN as usize - 100;
    bytes[at] ^= 0x10;
    fs::write(&seg, &bytes).unwrap();
    let found = probe();
    assert!(found.found.is_empty() && found.incomplete);

    // Frames without checksums.
    let raw = zstd::decode_all(&intact[..]).unwrap();
    let mut encoder = zstd::bulk::Compressor::new(3).unwrap();
    encoder.include_checksum(false).unwrap();
    let mut payload = encoder.compress(&raw).unwrap();
    let trailer = seal::Trailer {
        data_len: payload.len() as u64,
        frames: 1,
        ..meta.expected_trailer().unwrap()
    };
    payload.extend(trailer.encode());
    fs::write(&seg, &payload).unwrap();
    meta.compressed_bytes = payload.len() as u64;
    meta.frames = Some(1);
    meta.meta_checksum = Some(meta.compute_meta_checksum());
    atomic_write_json(&dir.join(idx_name(1)), &meta).unwrap();
    assert_eq!(meta.trust_for(&seg), MetaTrust::Trusted);
    let found = probe();
    assert!(found.found.is_empty() && found.incomplete);
}

#[test]
fn span_probes_never_count_ids_of_a_sealed_payload_without_a_trusted_index() {
    let tmp = TempDir::new("span-probe-untrusted");
    let dir = &tmp.0;
    let trace = "ab".repeat(16);
    let lines = rows_lines((0..2000).map(|i| {
        let mut row = rec(i, T0);
        row.trace_id = Some(trace.clone());
        row.fields
            .insert("span_id".into(), json!(format!("{i:016x}")));
        row
    }));
    let meta = sealed_v7(dir, 1, &lines);
    let wanted: BTreeSet<String> = [format!("{:016x}", 5)].into();
    let probe = || {
        let (mut lines, mut bytes) = (1_000_000, 1 << 30);
        probe_matching_span_ids(dir, &trace, &wanted, None, None, &mut lines, &mut bytes).unwrap()
    };
    assert_eq!(probe().found, wanted);
    let index = dir.join(idx_name(1));
    let seg = dir.join(seg_name(1));

    // An index that does not match its checksum, one of another seal, and
    // one that cannot be read.
    let mut changed = meta.clone();
    changed.record_count += 1;
    let mut other = meta.clone();
    other.seal = Some("00".repeat(16));
    other.meta_checksum = Some(other.compute_meta_checksum());
    for bytes in [
        serde_json::to_vec(&changed).unwrap(),
        serde_json::to_vec(&other).unwrap(),
        b"{".to_vec(),
    ] {
        fs::write(&index, bytes).unwrap();
        assert_ne!(
            layout::read_meta(&index).map(|meta| meta.trust_for(&seg)),
            Some(MetaTrust::Trusted)
        );
        let found = probe();
        assert!(found.found.is_empty() && found.incomplete);
    }

    // An index that cannot be read, and a trailer with a wrong length.
    let mut payload = fs::read(&seg).unwrap();
    let end = payload.len();
    payload[end - 8..].copy_from_slice(&u64::MAX.to_le_bytes());
    fs::write(&seg, &payload).unwrap();
    let found = probe();
    assert!(found.found.is_empty() && found.incomplete);
}

#[test]
fn span_probes_verify_the_rest_of_a_payload_within_their_byte_budget() {
    let tmp = TempDir::new("span-probe-budget");
    let dir = &tmp.0;
    let trace = "ab".repeat(16);
    let lines = rows_lines((0..2000).map(|i| {
        let mut row = rec(i, T0);
        row.trace_id = Some(trace.clone());
        row.fields
            .insert("span_id".into(), json!(format!("{i:016x}")));
        row
    }));
    let meta = sealed_v7(dir, 1, &lines);
    // In the first line.
    let wanted: BTreeSet<String> = [format!("{:016x}", 0)].into();
    let probe = |budget: usize| {
        let (mut lines, mut bytes) = (1_000_000, budget);
        let found =
            probe_matching_span_ids(dir, &trace, &wanted, None, None, &mut lines, &mut bytes)
                .unwrap();
        (found, bytes)
    };
    let (found, left) = probe(1 << 30);
    assert_eq!((found.found, found.incomplete), (wanted.clone(), false));
    // The whole payload was charged, compressed and decoded.
    assert_eq!(
        (1 << 30) - left,
        (meta.compressed_bytes + meta.raw_bytes) as usize
    );
    // Room for all but the last byte, with a candidate that is not there so
    // that every line is read: the last one does not fit.
    let wanted: BTreeSet<String> = [format!("{:016x}", 0), "ffffffffffffffff".into()].into();
    let (mut lines, mut bytes) = (
        1_000_000,
        (meta.compressed_bytes + meta.raw_bytes - 1) as usize,
    );
    let found =
        probe_matching_span_ids(dir, &trace, &wanted, None, None, &mut lines, &mut bytes).unwrap();
    assert!(found.found.is_empty() && found.incomplete);
    let wanted: BTreeSet<String> = [format!("{:016x}", 0)].into();
    let probe = |budget: usize| {
        let (mut lines, mut bytes) = (1_000_000, budget);
        let found =
            probe_matching_span_ids(dir, &trace, &wanted, None, None, &mut lines, &mut bytes)
                .unwrap();
        (found, bytes)
    };
    // Room for the payload and the first lines only.
    let (found, left) = probe(meta.compressed_bytes as usize + 10_000);
    assert!(found.found.is_empty() && found.incomplete);
    assert_eq!(left, 0);
}

#[test]
fn span_probes_charge_comparing_a_sealed_copy_with_its_raw_one() {
    let tmp = TempDir::new("span-probe-compare");
    let dir = &tmp.0;
    let trace = "ab".repeat(16);
    let lines = rows_lines((0..2000).map(|i| {
        let mut row = rec(i, T0);
        row.trace_id = Some(trace.clone());
        row.fields
            .insert("span_id".into(), json!(format!("{i:016x}")));
        row
    }));
    let meta = sealed_v7(dir, 1, &lines);
    // A crash left the raw copy next to the published segment.
    fs::write(dir.join(active_name(1)), lines.join("\n") + "\n").unwrap();
    let wanted: BTreeSet<String> = [format!("{:016x}", 0)].into();
    let probe = |budget: usize| {
        let (mut lines, mut bytes) = (1_000_000, budget);
        let found =
            probe_matching_span_ids(dir, &trace, &wanted, None, None, &mut lines, &mut bytes)
                .unwrap();
        (found, budget - bytes)
    };
    let whole = (meta.compressed_bytes + meta.raw_bytes) as usize;
    // The comparison, then the probe, each read all of the sealed copy.
    let (found, charged) = probe(1 << 30);
    assert_eq!((found.found, found.incomplete), (wanted.clone(), false));
    assert_eq!(charged, 2 * whole);
    // Without room to compare, neither copy is read.
    let (found, charged) = probe(whole - 1);
    assert!(found.found.is_empty() && found.incomplete);
    assert_eq!(charged, 0);
}

#[test]
fn writer_monotonic_received_clamps_inverted_live_writes_without_mutating_offline_writes() {
    use vela_core::{Line, classify};

    let def = Arc::new(Definition::service("api"));
    let full = |received_ns: u64, msg: &str| LogRecord {
        time_unix_nano: Some(T0 * 1_000_000),
        received_unix_nano: received_ns,
        severity_number: Some(9),
        severity_text: Some("info".into()),
        body: Some(json!(msg)),
        ..LogRecord::default()
    };
    let compact = |received_ns: u64, msg: &str| LogRecord {
        time_unix_nano: Some(T0 * 1_000_000),
        received_unix_nano: received_ns,
        severity_number: Some(9),
        severity_text: Some("INFO".into()),
        body: Some(json!(msg)),
        ..LogRecord::default()
    };
    assert_eq!(full(1, "a").compact_mask(), 0);
    assert_ne!(compact(1, "b").compact_mask(), 0);

    let read_received = |dir: &Path| -> Vec<u64> {
        active_text(dir, 1)
            .lines()
            .filter_map(|line| match classify(line) {
                Some(Line::Record(rec)) => Some(rec.received_unix_nano),
                _ => None,
            })
            .collect()
    };

    // 1. Live writer (`monotonic_received: true`) clamps inverted full and compact records
    //    monotonically on the writer thread (including digit-length growth).
    let live_tmp = TempDir::new("monotonic-live");
    let writer = AsyncLogWriter::open(
        &live_tmp.0,
        None,
        &WriterOptions {
            monotonic_received: true,
            ..WriterOptions::default()
        },
    )
    .expect("open live writer");
    let (outs1, _) = writer.write_batch_sync(&[(Arc::clone(&def), full(2_000_000_000, "first"))]);
    assert_eq!(outs1, vec![WriteOutcome::Accepted]);
    let (outs2, _) = writer.write_batch_sync(&[
        (Arc::clone(&def), full(99, "inverted-full")),
        (Arc::clone(&def), compact(1_500_000_000, "inverted-compact")),
        (Arc::clone(&def), compact(3_000_000_000, "newer-compact")),
        (Arc::clone(&def), full(2_500_000_000, "inverted-again")),
    ]);
    assert!(outs2.iter().all(|o| *o == WriteOutcome::Accepted));
    writer.flush();
    drop(writer);
    assert_eq!(
        read_received(&live_tmp.0),
        vec![
            2_000_000_000,
            2_000_000_000,
            2_000_000_000,
            3_000_000_000,
            3_000_000_000,
        ]
    );

    // 2. Offline `LogFsStore::write` preserves explicit historical/out-of-order timestamps.
    let offline_tmp = TempDir::new("monotonic-offline");
    let mut store = LogFsStore::open(&offline_tmp.0, None).expect("open offline store");
    store
        .write(&full(2_000_000_000, "first"), Some(&def))
        .expect("write 1");
    store
        .write(&compact(1_000_000_000, "second"), Some(&def))
        .expect("write 2");
    store.flush().expect("flush");
    drop(store);
    assert_eq!(
        read_received(&offline_tmp.0),
        vec![2_000_000_000, 1_000_000_000]
    );
}

#[test]
fn unlimited_max_age_skips_age_pruning_but_enforces_byte_cap() {
    let tmp = TempDir::new("unlimited-max-age");
    let policy = Policy {
        retain_seconds: 0,
        rotate_seconds: 600,
        segment_bytes: 4096,
        max_bytes: 16 * 1024,
        zstd_level: 1,
        seal_idle_seconds: 0,
        sync_interval_ms: 0,
    };
    policy
        .validate()
        .expect("unlimited retain_seconds is valid");
    let mut store = LogFsStore::open(&tmp.0, Some(policy)).expect("open");
    // Write records timestamped 30 days in the past.
    let old_ts = T0;
    for i in 0..40 {
        store.write_legacy_row(&rec(i, old_ts)).expect("write");
    }
    let far_future = old_ts + 30 * 86_400_000;
    let rep = store.maintain_report(far_future, true).expect("maintain");
    assert_eq!(
        rep.pruned_by_age, 0,
        "retain_seconds == 0 must never age-prune"
    );
    let count_before = query_dir(&tmp.0, &QuerySpec::default()).unwrap().0.len();
    assert_eq!(count_before, 40);

    // Writing past max_bytes (16 KiB) must still trigger byte-cap eviction.
    let mut total_by_bytes = 0;
    for batch in 1..=25_u64 {
        for i in 0..80_u64 {
            let mut r = rec(batch * 100 + i, old_ts + batch * 1000);
            r.msg = format!("payload-{batch}-{i}-{}", "z".repeat(120));
            store.write_legacy_row(&r).expect("write");
        }
        let m = store
            .maintain_report(far_future + batch * 1000, true)
            .expect("maintain");
        assert_eq!(m.pruned_by_age, 0);
        total_by_bytes += m.pruned_by_bytes;
    }
    assert!(
        total_by_bytes > 0,
        "byte cap must still reclaim oldest segments when retain_seconds == 0"
    );
}
mod columnar;

/// A columnar segment next to the raw generation that it was made from.
fn sealed_and_raw(dir: &Path) -> (Vec<u8>, SegmentMeta) {
    let lines = rows_lines((0..2000).map(|i| rec(i, T0)));
    let meta = sealed_v8(dir, 1, &lines);
    let raw = (lines.join("\n") + "\n").into_bytes();
    fs::write(dir.join(active_name(1)), &raw).unwrap();
    (raw, meta)
}

/// Records of a query, matches of an aggregation, and whether both say that
/// something was not readable.
fn records_and_matches(dir: &Path) -> (usize, u64, bool) {
    let all = QuerySpec {
        limit: 10_000,
        max_bytes: 1 << 30,
        ..QuerySpec::default()
    };
    let report = query_dir_report(dir, &all).unwrap();
    let agg = aggregate_dir(dir, &AggregateSpec::default()).unwrap();
    assert_eq!(report.unreadable > 0, agg.segments_unreadable > 0);
    (
        report.records.len(),
        agg.matched_records,
        report.unreadable > 0,
    )
}

#[test]
fn a_generation_with_two_copies_is_read_once() {
    let tmp = TempDir::new("columns-and-raw");
    let dir = &tmp.0;
    let (raw, _) = sealed_and_raw(dir);
    let index = fs::read(dir.join(idx_name(1))).unwrap();
    assert_eq!(records_and_matches(dir), (2000, 2000, false));
    // An index that does not parse, one that is not trusted, and a longer raw copy.
    fs::write(dir.join(idx_name(1)), b"{").unwrap();
    assert_eq!(records_and_matches(dir), (2000, 2000, true));
    let other = String::from_utf8(index.clone()).unwrap();
    let other = other.replacen("\"record_count\": 2000", "\"record_count\": 2001", 1);
    assert_ne!(other.as_bytes(), index);
    fs::write(dir.join(idx_name(1)), other).unwrap();
    assert_eq!(records_and_matches(dir), (2000, 2000, true));
    fs::write(dir.join(idx_name(1)), &index).unwrap();
    let last = raw[..raw.len() - 1].iter().rposition(|&b| b == b'\n');
    let longer = [&raw[..], &raw[last.unwrap() + 1..]].concat();
    fs::write(dir.join(active_name(1)), longer).unwrap();
    assert_eq!(records_and_matches(dir), (2001, 2001, true));
    // The segment still takes space, and can be reclaimed.
    assert_eq!(store::list_evictable_segments_dir(dir).unwrap().len(), 1);
}

#[test]
fn a_shorter_raw_copy_is_read_when_its_segment_is_damaged() {
    let tmp = TempDir::new("columns-and-less-raw");
    let dir = &tmp.0;
    let (raw, _) = sealed_and_raw(dir);
    let mut ends = raw.iter().enumerate().filter(|(_, b)| **b == b'\n');
    let end = ends.nth(999).unwrap().0 + 1;
    fs::write(dir.join(active_name(1)), &raw[..end]).unwrap();
    assert_eq!(records_and_matches(dir), (2000, 2000, true));
    let seg = dir.join(layout::col_name(1));
    let mut bytes = fs::read(&seg).unwrap();
    bytes[crate::col::file::HEADER + 40] ^= 0x10;
    fs::write(&seg, &bytes).unwrap();
    assert_eq!(records_and_matches(dir), (1000, 1000, true));
}

/// Trust compares only the index and the footer. What replaces a raw copy has
/// to hold in every part.
#[test]
fn a_seal_that_does_not_hold_never_retires_its_raw_generation() {
    type Change = fn(&mut SegmentMeta);
    let changes: [Change; 3] = [
        |meta| meta.record_count += 1,
        |meta| meta.raw_prefix_sha256 = Some("0".repeat(64)),
        |meta| meta.raw_prefix_len = Some(1),
    ];
    for change in changes {
        let tmp = TempDir::new("seal-does-not-hold");
        let dir = &tmp.0;
        let (_, mut meta) = sealed_and_raw(dir);
        change(&mut meta);
        meta.meta_checksum = Some(meta.compute_meta_checksum());
        atomic_write_json(&dir.join(idx_name(1)), &meta).unwrap();
        assert!(meta.is_trusted_for(&dir.join(layout::col_name(1))));
        assert_eq!(records_and_matches(dir), (2000, 2000, true));
        drop(LogFsStore::open(dir, None).unwrap());
        assert!(dir.join(active_name(1)).exists());
    }
    // An intact one does.
    let tmp = TempDir::new("seal-holds");
    sealed_and_raw(&tmp.0);
    drop(LogFsStore::open(&tmp.0, None).unwrap());
    assert!(!tmp.0.join(active_name(1)).exists());
    assert_eq!(records_and_matches(&tmp.0), (2000, 2000, false));
}

/// Retention protects the newest raw file, which has to be the one in use.
#[test]
fn a_raw_file_older_than_a_conflicting_copy_is_not_continued() {
    let tmp = TempDir::new("conflict-is-newer");
    let dir = &tmp.0;
    let lines = rows_lines((0..2000).map(|i| rec(i, T0)));
    sealed_v8(dir, 2, &lines);
    let raw = lines[..10].join("\n") + "\n";
    fs::write(dir.join(active_name(2)), &raw).unwrap();
    fs::write(dir.join(active_name(1)), &raw).unwrap();
    let seg = dir.join(layout::col_name(2));
    let mut bytes = fs::read(&seg).unwrap();
    bytes[crate::col::file::HEADER + 40] ^= 0x10;
    fs::write(&seg, &bytes).unwrap();
    let mut store = LogFsStore::open(dir, None).unwrap();
    store.write_legacy_row(&rec(5000, T0)).unwrap();
    store.flush().unwrap();
    assert_eq!(fs::read_to_string(dir.join(active_name(1))).unwrap(), raw);
    let newest = layout::list(dir).unwrap().actives.pop().unwrap();
    assert_eq!(newest, dir.join(active_name(3)));
}

/// After a power loss, the larger length can be there without its data. The
/// other slot still has the length that was synced.
#[test]
fn a_lost_tail_does_not_hide_what_was_synced_before() {
    let tmp = TempDir::new("lost-tail");
    let dir = &tmp.0;
    let mut store = LogFsStore::open(dir, None).unwrap();
    store.write_legacy_row(&rec(1, T0)).unwrap();
    store.flush().unwrap();
    store.core.sync_active().unwrap();
    let synced = fs::metadata(dir.join(active_name(1))).unwrap().len();
    store.write_legacy_row(&rec(2, T0)).unwrap();
    store.flush().unwrap();
    drop(store);
    let len_path = layout::committed_len_path(&dir.join(active_name(1)));
    let slots = fs::read(&len_path).unwrap();
    assert_ne!(
        slots[..layout::LEN_SLOT_BYTES],
        slots[layout::LEN_SLOT_BYTES..]
    );
    let file = fs::OpenOptions::new()
        .write(true)
        .open(dir.join(active_name(1)))
        .unwrap();
    file.set_len(synced).unwrap();
    assert!(store::has_committed_stream_data(dir));
    assert_eq!(records_and_matches(dir), (1, 1, true));
    let mut store = LogFsStore::open(dir, None).unwrap();
    store.write_legacy_row(&rec(3, T0)).unwrap();
    store.flush().unwrap();
    assert_eq!(records_and_matches(dir), (2, 2, true));
    // Sealing it would hide that something was lost.
    assert!(store::compress(dir, 1, 3).is_err());
    assert_eq!(records_and_matches(dir), (2, 2, true));
    // So would retention.
    let policy = Policy {
        max_bytes: 1,
        ..Policy::default()
    };
    let access = crate::fs_security::EvidenceAccess::Private;
    let _ = store::retain_with_delta_with_access(dir, &policy, crate::now_epoch_ms(), access);
    assert!(dir.join(active_name(1)).exists());
    assert!(records_and_matches(dir).2);
}

/// Recovery keeps both copies of a generation that differ, and so does sealing.
#[test]
fn sealing_never_replaces_a_segment_that_has_more() {
    for with_index in [false, true] {
        let tmp = TempDir::new("seal-over-conflict");
        let dir = &tmp.0;
        let (raw, _) = sealed_and_raw(dir);
        let mut ends = raw.iter().enumerate().filter(|(_, b)| **b == b'\n');
        let end = ends.nth(999).unwrap().0 + 1;
        fs::write(dir.join(active_name(1)), &raw[..end]).unwrap();
        if !with_index {
            fs::remove_file(dir.join(idx_name(1))).unwrap();
        }
        let segment = fs::read(dir.join(layout::col_name(1))).unwrap();
        let mut store = LogFsStore::open(dir, None).unwrap();
        store.write_legacy_row(&rec(5000, T0)).unwrap();
        store.flush().unwrap();
        assert!(records_and_matches(dir).2);
        for n in store::pending_raw(dir) {
            store::compress(dir, n, 3).unwrap();
        }
        assert_eq!(fs::read(dir.join(layout::col_name(1))).unwrap(), segment);
        assert!(dir.join(active_name(1)).exists());
        assert!(records_and_matches(dir).2);
    }
}

/// An import of old records leaves no gap at the time of the import.
#[test]
fn the_watermark_of_a_pruned_raw_file_is_that_of_its_records() {
    let tmp = TempDir::new("raw-watermark");
    let dir = &tmp.0;
    drop(LogFsStore::open(dir, None).unwrap());
    for n in 1..=2 {
        let lines = rows_lines((0..100).map(|i| rec(i, T0)));
        fs::write(dir.join(active_name(n)), lines.join("\n") + "\n").unwrap();
    }
    let policy = Policy {
        max_bytes: 1,
        retain_seconds: 0,
        ..Policy::default()
    };
    let access = crate::fs_security::EvidenceAccess::Private;
    store::retain_with_delta_with_access(dir, &policy, crate::now_epoch_ms(), access).unwrap();
    assert!(!dir.join(active_name(1)).exists());
    let newest = rows_lines((0..100).map(|i| rec(i, T0)));
    let newest = newest.iter().map(|line| {
        let row: Row = serde_json::from_str(line).unwrap();
        row.ts_ms
    });
    assert_eq!(crate::pruned_watermark(dir), newest.max());
}

#[test]
fn damage_in_a_filter_that_was_used_is_reported() {
    let tmp = TempDir::new("damaged-filter");
    let dir = &tmp.0;
    let lines = rows_lines((0..2000).map(|i| rec(i, T0)));
    sealed_v8(dir, 1, &lines);
    let seg = dir.join(layout::col_name(1));
    let found = |needle: &str| {
        let spec = QuerySpec {
            contains: Some(needle.into()),
            limit: 10_000,
            max_bytes: 1 << 30,
            ..QuerySpec::default()
        };
        let report = query_dir_report(dir, &spec).unwrap();
        (report.records.len(), report.unreadable > 0)
    };
    let needle = serde_json::from_str::<Row>(&lines[0]).unwrap().msg;
    let (count, false) = found(&needle) else {
        panic!("damaged before");
    };
    assert!(count > 0);
    let (at, len) = crate::col::file::place_of_filter(&seg, crate::col::index::Kind::Text);
    let mut bytes = fs::read(&seg).unwrap();
    bytes[at + len / 2] ^= 0xff;
    fs::write(&seg, &bytes).unwrap();
    assert_eq!(found(&needle), (count, true));
    // This one needs no filter.
    let report = query_dir_report(dir, &QuerySpec::default()).unwrap();
    assert_eq!(report.unreadable, 0);
}

/// A stream that syncs every batch does not answer for one that it could not
/// sync, and neither does closing it.
#[test]
fn a_batch_that_was_not_synced_is_not_accepted() {
    use crate::store::SyncStage;
    use std::sync::atomic::{AtomicBool, Ordering};

    let tmp = TempDir::new("strict-sync");
    let fail = Arc::new(AtomicBool::new(false));
    let hook = Arc::clone(&fail);
    let opts = WriterOptions {
        sync_interval: Duration::ZERO,
        sync_hook: Some(Arc::new(move |stage| {
            if stage == SyncStage::Data && hook.load(Ordering::Relaxed) {
                return Err(std::io::Error::other("injected"));
            }
            Ok(())
        })),
        ..WriterOptions::default()
    };
    let writer = AsyncLogWriter::open(&tmp.0, Some(small_policy()), &opts).unwrap();
    let def = Arc::new(Definition::service("strict"));
    let write = |body: &str| {
        let batch = [(Arc::clone(&def), sample_log_record(body, T0))];
        let (outcomes, _, position) = writer.write_batch_sync_with_position(&batch);
        (outcomes, position.is_some())
    };
    assert_eq!(write("a"), (vec![WriteOutcome::Accepted], true));
    fail.store(true, Ordering::Relaxed);
    assert_eq!(write("b"), (vec![WriteOutcome::Unsynced], false));
    assert_eq!(records_and_matches(&tmp.0).0, 2);
    fail.store(false, Ordering::Relaxed);
    assert_eq!(write("c"), (vec![WriteOutcome::Accepted], true));
    assert!(writer.close().is_ok());
    assert_eq!(write("d"), (vec![WriteOutcome::Closed], false));
    drop(writer);

    let opts = WriterOptions {
        sync_interval: Duration::from_mins(1),
        ..opts
    };
    let writer = AsyncLogWriter::open(&tmp.0, Some(small_policy()), &opts).unwrap();
    let batch = [(Arc::clone(&def), sample_log_record("e", T0))];
    let _ = writer.write_batch_sync(&batch);
    fail.store(true, Ordering::Relaxed);
    assert!(writer.close().is_err());
}

/// An index of another segment says nothing about the one that is there.
#[test]
fn sealing_never_trusts_the_index_of_another_segment() {
    let tmp = TempDir::new("seal-stale-index");
    let dir = &tmp.0;
    let (raw, _) = sealed_and_raw(dir);
    let index = fs::read(dir.join(idx_name(1))).unwrap();
    let other = TempDir::new("seal-stale-index-other");
    sealed_v8(&other.0, 1, &rows_lines((0..2100).map(|i| rec(i, T0))));
    let segment = fs::read(other.0.join(layout::col_name(1))).unwrap();
    fs::write(dir.join(layout::col_name(1)), &segment).unwrap();
    fs::write(dir.join(idx_name(1)), index).unwrap();
    fs::write(dir.join(active_name(1)), raw).unwrap();
    let _ = store::compress(dir, 1, 3);
    assert_eq!(fs::read(dir.join(layout::col_name(1))).unwrap(), segment);
    assert!(dir.join(active_name(1)).exists());
}

/// Copies of the same length can still differ.
#[test]
fn a_segment_without_an_index_is_compared_with_its_raw_copy() {
    for differs in [false, true] {
        let tmp = TempDir::new("indexless-differs");
        let dir = &tmp.0;
        let (mut raw, _) = sealed_and_raw(dir);
        fs::remove_file(dir.join(idx_name(1))).unwrap();
        if differs {
            let at = raw.windows(6).position(|w| w == b"\"msg\":").unwrap() + 7;
            raw[at] = if raw[at] == b'z' { b'y' } else { b'z' };
        }
        fs::write(dir.join(active_name(1)), raw).unwrap();
        assert_eq!(layout::list(dir).unwrap().unreadable, usize::from(differs));
    }
}

/// What was submitted before closing but comes after it is not accepted either.
#[test]
fn nothing_is_accepted_after_the_sync_of_closing() {
    for _ in 0..20 {
        let tmp = TempDir::new("close-race");
        let opts = WriterOptions {
            sync_interval: Duration::from_mins(1),
            ..WriterOptions::default()
        };
        let writer = AsyncLogWriter::open(&tmp.0, None, &opts).unwrap();
        let def = Arc::new(Definition::service("race"));
        let accepted = std::thread::scope(|s| {
            let threads: Vec<_> = (0..4)
                .map(|_| {
                    s.spawn(|| {
                        let batch = [(Arc::clone(&def), sample_log_record("x", T0))];
                        let mut accepted = 0;
                        loop {
                            match writer.write_batch_sync(&batch).0[0] {
                                WriteOutcome::Accepted | WriteOutcome::Unsynced => accepted += 1,
                                WriteOutcome::Closed => return accepted,
                                other => panic!("{other:?}"),
                            }
                        }
                    })
                })
                .collect();
            std::thread::sleep(Duration::from_millis(3));
            writer.close().unwrap();
            let at_close = records_and_matches(&tmp.0).0;
            let accepted: usize = threads.into_iter().map(|t| t.join().unwrap()).sum();
            assert_eq!(at_close, accepted);
            accepted
        });
        assert_eq!(
            writer
                .stats()
                .queued_bytes
                .load(std::sync::atomic::Ordering::Acquire),
            0
        );
        drop(writer);
        assert_eq!(records_and_matches(&tmp.0).0, accepted);
    }
}

/// Closing waits for who was let in, so that what is taken is also synced.
#[test]
fn closing_waits_for_records_that_are_being_sent() {
    for drops in [false, true] {
        let tmp = TempDir::new("close-waits");
        let opts = WriterOptions {
            sync_interval: Duration::from_mins(1),
            ..WriterOptions::default()
        };
        let writer = AsyncLogWriter::open(&tmp.0, None, &opts).unwrap();
        let logger = writer.logger(vela_core::Resource::service("race"));
        let sending = logger.stats().sending().unwrap();
        std::thread::scope(|s| {
            let closing = s.spawn(move || {
                if !drops {
                    writer.close().unwrap();
                }
                drop(writer);
            });
            std::thread::sleep(Duration::from_millis(50));
            assert!(!closing.is_finished());
            drop(sending);
        });
        assert!(logger.stats().sending().is_none());
        assert!(!logger.info("late", &[]));
    }
}

/// What a logger was told is taken is in the store.
#[test]
fn a_logger_is_told_of_what_closing_drops() {
    for _ in 0..20 {
        let tmp = TempDir::new("close-loggers");
        let writer = AsyncLogWriter::open(&tmp.0, None, &WriterOptions::default()).unwrap();
        let taken: usize = std::thread::scope(|s| {
            let threads: Vec<_> = (0..4)
                .map(|_| {
                    let logger = writer.logger(vela_core::Resource::service("race"));
                    s.spawn(move || (0..2000).filter(|_| logger.info("x", &[])).count())
                })
                .collect();
            std::thread::sleep(Duration::from_millis(1));
            writer.close().unwrap();
            threads.into_iter().map(|t| t.join().unwrap()).sum()
        });
        assert_eq!(records_and_matches(&tmp.0).1, taken as u64);
    }
}

/// Comparing a segment without an index costs what it reads.
#[test]
fn an_unfinished_seal_is_compared_within_the_budget() {
    let tmp = TempDir::new("indexless-budget");
    let dir = &tmp.0;
    let (raw, _) = sealed_and_raw(dir);
    fs::remove_file(dir.join(idx_name(1))).unwrap();
    let stored = fs::metadata(dir.join(layout::col_name(1))).unwrap().len() as usize;
    let cost = raw.len() + stored;
    for (budget, unreadable, rest) in [(cost, 0, 0), (cost - 1, 1, cost - 1)] {
        let mut left = budget;
        let listing = layout::list_within(dir, &mut left).unwrap();
        assert_eq!((listing.unreadable, left), (unreadable, rest));
        assert_eq!(listing.actives.len(), 1);
    }
}
