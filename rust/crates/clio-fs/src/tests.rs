use super::*;
use crate::layout::{active_name, idx_name, seg_name};
use clio_core::LocalSink;
use serde_json::json;
use std::io::Write;
use std::path::PathBuf;
use std::time::Duration;

struct TempDir(PathBuf);

impl TempDir {
    fn new(tag: &str) -> Self {
        let dir = std::env::temp_dir().join(format!(
            "clio-fs-{tag}-{}-{}",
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
    }
}

fn rec(i: u64, t0: u64) -> Record {
    let mut fields = BTreeMap::new();
    fields.insert("latency_ms".into(), json!(10.0 + (i % 25) as f64));
    Record {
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

const T0: u64 = 1_795_800_000_000;

#[test]
fn rotates_compresses_prunes_and_aggregates_with_segment_skipping() {
    let tmp = TempDir::new("basic");
    let dir = &tmp.0;
    let mut store = LogFsStore::open(dir, Some(small_policy())).expect("open");
    for i in 0..80_u64 {
        store.write(&rec(i, T0)).expect("write");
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
        store.write(&rec(i, T0)).expect("write");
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
        let tmp = TempDir::new(&format!("recover{step}"));
        let dir = &tmp.0;
        {
            let mut store = LogFsStore::open(dir, None).expect("open");
            for i in 0..20 {
                store.write(&rec(i, T0)).expect("write");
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
        // Readers already see each record once, even before recovery.
        assert_eq!(all_ids(dir).len(), 20, "step {step} before recovery");
        let mut store = LogFsStore::open(dir, None).expect("reopen");
        // The newest small raw file is reused as the active file; force the
        // rotation that a size or age trigger would cause.
        store.maintain_report(T0, true).expect("maintain");
        assert_eq!(all_ids(dir).len(), 20, "step {step} after recovery");
        assert!(!dir.join(format!("{}.tmp", seg_name(1))).exists());
        assert!(!active.exists(), "step {step}: finished file compressed");
        assert!(seg.exists() && dir.join(idx_name(1)).exists());
    }
}

#[test]
fn interrupted_retention_does_not_resurrect_expired_data() {
    let tmp = TempDir::new("noresurrect");
    let dir = &tmp.0;
    let mut store = LogFsStore::open(dir, None).expect("open");
    for i in 0..5 {
        store.write(&rec(i, T0)).expect("write");
    }
    store.rotate_now(T0).expect("rotate");
    drop(store);
    // Retention removed the index, then the process died before the payload.
    fs::remove_file(dir.join(idx_name(1))).expect("unlink idx");
    assert!(all_ids(dir).is_empty());
    let _store = LogFsStore::open(dir, None).expect("reopen");
    assert!(!dir.join(seg_name(1)).exists());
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
fn v1_layout_stays_readable_and_sidecar_file_field_is_not_trusted() {
    let tmp = TempDir::new("v1");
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
    };
    atomic_write_json(&dir.join(format!("{base}.meta.json")), &meta).expect("meta");
    let mut active = Vec::new();
    serde_json::to_writer(&mut active, &rec(5, T0)).expect("ser");
    active.extend_from_slice(b"\n{\"partial");
    fs::write(dir.join("active.jsonl"), active).expect("active");
    // v1 directories are read-only to v2: readable, never owned or maintained.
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
        store.write(&rec(i, now_epoch_ms())).expect("write");
    }
    let raw: Vec<_> = fs::read_dir(dir)
        .expect("dir")
        .filter_map(Result::ok)
        .filter(|e| e.file_name().to_string_lossy().starts_with("active-"))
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
    store.write(&r).expect("write");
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
        store.write(&rec(i, T0)).expect("write");
        if i == 19 {
            store.rotate_now(T0).expect("rotate");
        }
    }
    store.flush().expect("flush");
    let ids: Vec<String> = tail_dir(dir, 15)
        .expect("tail")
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
        store.write(&rec(i, T0)).expect("write");
    }
    store.rotate_now(T0).expect("rotate");
    for i in 10..15 {
        store.write(&rec(i, T0)).expect("write");
    }
    store.flush().expect("flush");
    fs::write(dir.join(seg_name(1)), b"not zstd").expect("corrupt");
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
            assert!(handle.log(&rec(i, T0)));
        }
        writer.flush();
        assert_eq!(all_ids(dir).len(), 500);
        drop(writer);
        // Logging after close is refused and counted, never silently lost.
        assert!(!clone.log(&rec(999, T0)));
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
    let accepted = (0..100).filter(|&i| handle.log(&rec(i, T0))).count();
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
    assert!(!handle.log(&big));
    assert_eq!(
        handle
            .stats()
            .dropped_too_large
            .load(std::sync::atomic::Ordering::Relaxed),
        1
    );
    assert!(handle.log(&rec(2, T0)));
}

#[test]
fn query_reports_unreadable_and_retention_gaps_as_incomplete() {
    let tmp = TempDir::new("incomplete");
    let dir = &tmp.0;
    let mut store = LogFsStore::open(dir, Some(small_policy())).expect("open");
    for i in 0..10 {
        store.write(&rec(i, T0)).expect("write");
    }
    store.rotate_now(T0).expect("rotate");
    let all = QuerySpec::default();
    assert!(!query_dir_report(dir, &all).expect("q").incomplete());
    fs::write(dir.join(seg_name(1)), b"not zstd").expect("corrupt");
    assert!(query_dir_report(dir, &all).expect("q").incomplete());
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
