//! Multi-service local storage manager for `clio serve`.
//!
//! Owns per-service `AsyncLogWriter` streams for logs and traces, writes
//! incoming OTLP metrics into `<data_dir>/metrics/otlp-<service>/` interval
//! files readable by `clio metrics`, enforces `storage.max_streams`,
//! `signals.metrics.*`, and `storage.global_max_bytes`, and tracks `/stats`.

use crate::config::{ClioConfig, TraceMode, parse_byte_size, parse_duration_ms};
use clio_core::{DataPoint, Definition, LogRecord, Number, PointValue};
use clio_fs::fs_security;
use clio_fs::{
    AsyncLogWriter, Coverage, FsError, INTERVAL_SCHEMA_V2, IntervalFile, IntervalStatus, JobRecord,
    OTLP_INGEST_JOB_HASH, Policy, WriteOutcome, WriterOptions, ensure_otlp_job_record_locked,
    evict_oldest_raw_locked, evict_oldest_segment_locked, is_otlp_emitter_dir,
    lock_metrics_emitter, normalize_legacy_otlp_point, now_epoch_ms, oldest_evictable_raw_dir,
    oldest_evictable_segment_dir, read_metric_loss_ledger, reclaimable_stream_bytes,
    valid_interval, validate_otlp_job_record, write_metric_loss_ledger,
};
use clio_otlp::{
    AggregationTemporality, OtlpMetricData, OtlpMetricPoint, OtlpSpan, SpanStatusCode,
    service_name_from_def,
};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::fs::{self, File};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, RwLock};
use std::time::{Duration, Instant};

const METRIC_INTERVAL_MS: u64 = 60_000;
const MAX_POINTS_PER_INTERVAL: usize = 2_000;
const MAX_INTERVAL_FILE_BYTES: usize = 4 * 1024 * 1024;
const MAX_METRIC_NAME_BYTES: usize = 256;
const MAX_METRIC_UNIT_BYTES: usize = 64;
const MAX_SERVICE_NAME_BYTES: usize = 128;
const MAX_F64_EXACT_INT_ABS: u64 = 1_u64 << 53;
const MAX_METRIC_BUCKETS_PER_REQUEST: usize = 128;
const MAX_METRIC_FUTURE_SKEW_MS: u64 = 300_000;
const METRICS_PRUNED_FILE: &str = "pruned_metrics.json";

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HealthResponse {
    pub status: String,
    pub version: String,
    pub uptime_seconds: u64,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct StatsResponse {
    pub uptime_seconds: u64,
    pub ingest: IngestStats,
    pub storage: StorageStats,
    pub remote_sinks: Vec<RemoteSinkStats>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct IngestStats {
    pub logs_accepted: u64,
    pub logs_dropped: u64,
    pub metrics_accepted: u64,
    pub metrics_dropped: u64,
    pub traces_accepted: u64,
    pub traces_dropped_by_policy: u64,
    pub traces_dropped_overflow: u64,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct StorageStats {
    pub streams: usize,
    pub total_bytes: u64,
    pub oldest_record_unix_ms: Option<u64>,
    pub actual_retention_hours: Option<f64>,
    pub write_errors: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RemoteSinkStats {
    pub name: String,
    pub kind: String,
    pub sent: u64,
    pub retried: u64,
    pub dropped: u64,
    /// Records or data points reported rejected in downstream OTLP `partialSuccess`.
    #[serde(default)]
    pub rejected: u64,
    pub backlog: u64,
    pub last_success_unix_ms: Option<u64>,
    pub last_error: Option<String>,
}

/// Outcome returned from local ingestion so OTLP HTTP handlers can emit accurate
/// `200 OK`, `200 OK` with `partialSuccess`, or `503 Service Unavailable`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct IngestOutcome {
    pub accepted: u64,
    /// Items permanently rejected for unsupported semantics, invalid structure, oversize, or cap.
    pub rejected: u64,
    /// Items failed because local storage was full, overloaded, or returned an I/O error.
    pub storage_failed: u64,
    /// Items intentionally discarded by policy (e.g. `traces.mode = "off"` or `"errors_slow"`).
    pub dropped_by_policy: u64,
    pub error_message: Option<String>,
}

impl IngestOutcome {
    fn set_error(&mut self, msg: impl Into<String>) {
        if self.error_message.is_none() {
            self.error_message = Some(msg.into());
        }
    }
}

/// Optional observer notified strictly after records/metrics are durably accepted locally.
/// Uses shared `Arc` references so multiple sinks never deep-copy on the ingest path.
pub trait IngestObserver: Send + Sync {
    fn on_log(
        &self,
        service: &str,
        stream_dir: &Path,
        def: &Arc<Definition>,
        record: &Arc<LogRecord>,
    );
    fn on_metric(&self, point: &Arc<OtlpMetricPoint>);
    fn sink_stats(&self) -> Vec<RemoteSinkStats>;
}

/// Sanitize a `service.name` into a collision-resistant, disjoint single-component slug.
///
/// Only raw, untrimmed lowercase ASCII names (matching `[a-z0-9._-]`, `<= 64` bytes,
/// not starting with `_` or `.`, not ending with `.`) pass through unchanged. Any name
/// with surrounding whitespace, uppercase, punctuation, or leading `_` is encoded under
/// the strictly disjoint `_enc-<prefix>-<16-hex-fnv1a64>` namespace using the raw bytes.
#[must_use]
pub fn sanitize_service_slug(raw: &str) -> String {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return "unknown".into();
    }

    let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
    for b in raw.as_bytes() {
        hash ^= u64::from(*b);
        hash = hash.wrapping_mul(0x0100_0000_01b3);
    }

    // Never embed credential-bearing service names into on-disk directory slugs (#5).
    if clio_core::redact_str(raw) != raw {
        return format!("_enc-redacted-{hash:016x}");
    }

    let clean_direct = raw.len() <= 64
        && !raw.starts_with('_')
        && !raw.starts_with('.')
        && !raw.ends_with('.')
        && raw.bytes().all(|b| {
            b.is_ascii_lowercase() || b.is_ascii_digit() || matches!(b, b'.' | b'_' | b'-')
        });
    if clean_direct {
        return raw.to_owned();
    }

    let mut prefix = String::with_capacity(42);
    for ch in trimmed.chars() {
        if prefix.len() >= 42 {
            break;
        }
        let lower = ch.to_ascii_lowercase();
        if lower.is_ascii_lowercase() || lower.is_ascii_digit() || matches!(lower, '.' | '_' | '-')
        {
            prefix.push(lower);
        } else {
            prefix.push('_');
        }
    }
    let clean = prefix.trim_matches(|c| c == '.' || c == '_');
    let base = if clean.is_empty() { "svc" } else { clean };
    format!("_enc-{base}-{hash:016x}")
}

struct StreamPool {
    open: BTreeMap<String, AsyncLogWriter>,
    /// Persisted + opened dedicated stream slugs (excluding `_other`), seeded on startup
    /// so `storage.max_streams` does not reset across restarts.
    known: BTreeSet<String>,
    /// Set by `close_writers` during shutdown so late in-flight requests cannot reopen writers (R7#21).
    closed: bool,
}

struct DiskReservation<'a> {
    mgr: &'a StreamManager,
    bytes: u64,
}

impl Drop for DiskReservation<'_> {
    fn drop(&mut self) {
        self.mgr
            .reserved_bytes
            .fetch_sub(self.bytes, Ordering::AcqRel);
    }
}

/// Leaf-level atomic disk accounting preventing eviction scans from overwriting
/// concurrent committed growth or in-progress filesystem writes (#7).
struct DiskAccounting {
    total_bytes: u64,
    write_gen: u64,
    in_flight_commits: u64,
    /// Set when a reconciliation scan overlapped an in-flight commit so the next quiescent
    /// admission schedules a fresh directory reconciliation without double-counting (R7#11).
    needs_reconcile: bool,
}

struct CommitGuard<'a> {
    acct: &'a Mutex<DiskAccounting>,
    finished: bool,
}

impl<'a> CommitGuard<'a> {
    fn enter(acct: &'a Mutex<DiskAccounting>) -> Self {
        acct.lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .in_flight_commits += 1;
        Self {
            acct,
            finished: false,
        }
    }

    fn commit_add(mut self, written_bytes: u64) {
        let mut g = self
            .acct
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if written_bytes > 0 {
            g.total_bytes = g.total_bytes.saturating_add(written_bytes);
            g.write_gen = g.write_gen.wrapping_add(1);
        }
        g.in_flight_commits = g.in_flight_commits.saturating_sub(1);
        self.finished = true;
    }

    fn commit_replace(mut self, new_len: u64, old_len: u64, extra_meta_bytes: u64) {
        let mut g = self
            .acct
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if new_len >= old_len {
            g.total_bytes = g
                .total_bytes
                .saturating_add(new_len - old_len)
                .saturating_add(extra_meta_bytes);
        } else {
            g.total_bytes = g
                .total_bytes
                .saturating_sub(old_len - new_len)
                .saturating_add(extra_meta_bytes);
        }
        g.write_gen = g.write_gen.wrapping_add(1);
        g.in_flight_commits = g.in_flight_commits.saturating_sub(1);
        self.finished = true;
    }
}

impl Drop for CommitGuard<'_> {
    fn drop(&mut self) {
        if !self.finished {
            let mut g = self
                .acct
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            g.in_flight_commits = g.in_flight_commits.saturating_sub(1);
        }
    }
}

pub struct StreamManager {
    data_dir: PathBuf,
    global_max_bytes: u64,
    max_streams: usize,
    logs_enabled: bool,
    metrics_enabled: bool,
    metrics_max_age_ms: u64,
    metrics_max_bytes: u64,
    traces_mode: TraceMode,
    slow_threshold_ms: f64,
    logs_policy: Policy,
    traces_policy: Policy,
    started_at: Instant,
    /// Lock hierarchy: always acquire `evict_lock` (Level 1) BEFORE any Level 2 lock
    /// (`log_streams`, `trace_streams`, `metrics_state`). Never hold two Level 2 locks at once (#1).
    /// In-process per-emitter serialization for OTLP metric ingestion so concurrent requests
    /// to the same emitter wait cleanly while external `owner.lock` holders fail fast (R7#6).
    metric_emitter_locks: Mutex<HashMap<String, Arc<Mutex<()>>>>,
    evict_lock: Mutex<()>,
    log_streams: Mutex<StreamPool>,
    trace_streams: Mutex<StreamPool>,
    metrics_state: Mutex<MetricsState>,
    _metrics_file_lock: File,
    global_cap_exceeded: AtomicBool,
    disk_acct: Mutex<DiskAccounting>,
    reserved_bytes: AtomicU64,
    estimated_metrics_bytes: AtomicU64,
    last_cap_check_ms: AtomicU64,
    observer: Option<Arc<dyn IngestObserver>>,
    observer_closed: AtomicBool,
    observer_gate: RwLock<()>,
    logs_accepted: AtomicU64,
    logs_dropped: AtomicU64,
    metrics_accepted: AtomicU64,
    metrics_dropped: AtomicU64,
    traces_accepted: AtomicU64,
    traces_dropped_by_policy: AtomicU64,
    traces_dropped_overflow: AtomicU64,
    write_errors: AtomicU64,
}

type GroupedLogs = BTreeMap<Arc<str>, Vec<(Arc<str>, Arc<Definition>, LogRecord)>>;

struct MetricsState {
    emitters: BTreeSet<String>,
}

impl StreamManager {
    pub fn open(
        cfg: &ClioConfig,
        observer: Option<Arc<dyn IngestObserver>>,
    ) -> Result<Self, String> {
        let data_dir = cfg.storage.data_dir.clone();
        ensure_private_dir(&data_dir)?;
        let logs_root = data_dir.join("logs");
        let traces_root = data_dir.join("traces");
        let metrics_root = data_dir.join("metrics");
        ensure_private_dir(&logs_root)?;
        ensure_private_dir(&traces_root)?;
        ensure_private_dir(&metrics_root)?;

        // Acquire an exclusive process lock on the metrics root so concurrent `clio serve`
        // processes cannot clobber interval files.
        let lock_path = metrics_root.join("owner.lock");
        let lock_file = fs_security::open_private_file_rw(&lock_path, true)
            .map_err(|e| format!("open metrics lock `{}`: {e}", lock_path.display()))?;
        match lock_file.try_lock() {
            Ok(()) => {}
            Err(fs::TryLockError::WouldBlock) => {
                return Err(format!(
                    "metrics store `{}` is already owned by another clio process",
                    metrics_root.display()
                ));
            }
            Err(fs::TryLockError::Error(err)) => {
                return Err(format!(
                    "lock metrics store `{}`: {err}",
                    metrics_root.display()
                ));
            }
        }

        let seed_stream_names = |root: &Path| -> BTreeSet<String> {
            list_subdir_paths(root)
                .into_iter()
                .filter_map(|p| p.file_name()?.to_str().map(ToOwned::to_owned))
                .filter(|name| name != "_other")
                .collect()
        };
        let known_logs = seed_stream_names(&logs_root);
        let known_traces = seed_stream_names(&traces_root);

        let mut existing_emitters = BTreeSet::new();
        if let Ok(entries) = fs::read_dir(&metrics_root) {
            for entry in entries.flatten() {
                if entry.file_type().ok().is_some_and(|ft| ft.is_dir())
                    && let Some(name) = entry.file_name().to_str()
                    && name.starts_with("otlp-")
                    && name != "otlp-_other"
                    && is_otlp_emitter_dir(&entry.path())
                {
                    existing_emitters.insert(name.to_owned());
                }
            }
        }

        let global_max_bytes = parse_byte_size(&cfg.storage.global_max_bytes)?;
        let metrics_max_age_ms = parse_duration_ms(&cfg.signals.metrics.max_age)?;
        let metrics_max_bytes = parse_byte_size(&cfg.signals.metrics.max_bytes)?;
        let mut logs_policy = cfg.logs_policy()?;
        let mut traces_policy = cfg.traces_policy()?;
        // Derive an effective rotation threshold that leaves headroom below global_max_bytes (#11).
        let max_active_seg = (global_max_bytes / 4).max(1024);
        logs_policy.segment_bytes = logs_policy.segment_bytes.min(max_active_seg);
        traces_policy.segment_bytes = traces_policy.segment_bytes.min(max_active_seg);

        let init_total = dir_bytes(&data_dir);
        let init_metrics = list_otlp_metric_interval_files(&metrics_root)
            .iter()
            .map(|(_, _, len)| *len)
            .sum();

        let mgr = Self {
            data_dir,
            global_max_bytes,
            max_streams: cfg.storage.max_streams,
            logs_enabled: cfg.signals.logs.enabled,
            metrics_enabled: cfg.signals.metrics.enabled,
            metrics_max_age_ms,
            metrics_max_bytes,
            traces_mode: cfg.signals.traces.mode,
            slow_threshold_ms: cfg.signals.traces.slow_threshold_ms as f64,
            logs_policy,
            traces_policy,
            started_at: Instant::now(),
            metric_emitter_locks: Mutex::new(HashMap::new()),
            log_streams: Mutex::new(StreamPool {
                open: BTreeMap::new(),
                known: known_logs,
                closed: false,
            }),
            trace_streams: Mutex::new(StreamPool {
                open: BTreeMap::new(),
                known: known_traces,
                closed: false,
            }),
            metrics_state: Mutex::new(MetricsState {
                emitters: existing_emitters,
            }),
            evict_lock: Mutex::new(()),
            _metrics_file_lock: lock_file,
            global_cap_exceeded: AtomicBool::new(false),
            disk_acct: Mutex::new(DiskAccounting {
                total_bytes: init_total,
                write_gen: 0,
                in_flight_commits: 0,
                needs_reconcile: false,
            }),
            reserved_bytes: AtomicU64::new(0),
            estimated_metrics_bytes: AtomicU64::new(init_metrics),
            last_cap_check_ms: AtomicU64::new(0),
            observer,
            observer_closed: AtomicBool::new(false),
            observer_gate: RwLock::new(()),
            logs_accepted: AtomicU64::new(0),
            logs_dropped: AtomicU64::new(0),
            metrics_accepted: AtomicU64::new(0),
            metrics_dropped: AtomicU64::new(0),
            traces_accepted: AtomicU64::new(0),
            traces_dropped_by_policy: AtomicU64::new(0),
            traces_dropped_overflow: AtomicU64::new(0),
            write_errors: AtomicU64::new(0),
        };
        let _ = mgr.enforce_global_cap();
        Ok(mgr)
    }

    #[must_use]
    pub fn data_dir(&self) -> &Path {
        &self.data_dir
    }

    #[must_use]
    pub fn uptime_seconds(&self) -> u64 {
        self.started_at.elapsed().as_secs()
    }

    /// Stop further observer notifications and wait for any in-progress callback to finish (#15).
    pub fn close_observer(&self) {
        self.observer_closed.store(true, Ordering::Release);
        let _w = self
            .observer_gate
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
    }

    /// Close writer admission under the pool mutexes, then take and drop all open
    /// `AsyncLogWriter`s inside bounded blocking shutdown teardown so late requests cannot
    /// reopen writers and joins never run unbounded on the async caller (#5, R7#21).
    pub fn close_writers(&self) {
        let log_writers: Vec<AsyncLogWriter> = self
            .log_streams
            .lock()
            .map(|mut g| {
                g.closed = true;
                std::mem::take(&mut g.open).into_values().collect()
            })
            .unwrap_or_default();
        let trace_writers: Vec<AsyncLogWriter> = self
            .trace_streams
            .lock()
            .map(|mut g| {
                g.closed = true;
                std::mem::take(&mut g.open).into_values().collect()
            })
            .unwrap_or_default();
        drop(log_writers);
        drop(trace_writers);
    }

    fn current_total_bytes(&self) -> u64 {
        self.disk_acct
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .total_bytes
    }

    fn subtract_total_bytes(&self, bytes: u64) {
        let mut g = self
            .disk_acct
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        g.total_bytes = g.total_bytes.saturating_sub(bytes);
    }

    /// Fast-path reservation when headroom is already available without eviction (#1).
    fn try_reserve_disk_fast(&self, incoming_bytes: u64) -> Option<DiskReservation<'_>> {
        if incoming_bytes > self.global_max_bytes {
            return None;
        }
        let prev_res = self
            .reserved_bytes
            .fetch_add(incoming_bytes, Ordering::AcqRel);
        let guard = DiskReservation {
            mgr: self,
            bytes: incoming_bytes,
        };
        let (cur_total, needs_reconcile) = {
            let g = self
                .disk_acct
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            (g.total_bytes, g.needs_reconcile)
        };
        if !needs_reconcile
            && !self.global_cap_exceeded.load(Ordering::Acquire)
            && cur_total
                .saturating_add(prev_res)
                .saturating_add(incoming_bytes)
                <= self.global_max_bytes
        {
            Some(guard)
        } else {
            None
        }
    }

    /// Reserve `incoming_bytes` after evicting under `evict_lock` (Level 1).
    /// Callers MUST NOT hold `metrics_state`, `log_streams`, or `trace_streams` (#1).
    /// When `max_metric_evict_end_ms` is `Some(end_ms)`, only metric intervals strictly
    /// older than `end_ms` may be evicted so metric backfills never evict newer data (#11).
    fn try_reserve_disk_evict(
        &self,
        incoming_bytes: u64,
        protected_metric: Option<&Path>,
        max_metric_evict_end_ms: Option<u64>,
        locked_dest_dir: Option<&Path>,
    ) -> Option<DiskReservation<'_>> {
        if incoming_bytes > self.global_max_bytes {
            return None;
        }
        let prev_res = self
            .reserved_bytes
            .fetch_add(incoming_bytes, Ordering::AcqRel);
        let guard = DiskReservation {
            mgr: self,
            bytes: incoming_bytes,
        };
        let (cur_total, needs_reconcile) = {
            let g = self
                .disk_acct
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            (g.total_bytes, g.needs_reconcile)
        };
        if !needs_reconcile
            && !self.global_cap_exceeded.load(Ordering::Acquire)
            && cur_total
                .saturating_add(prev_res)
                .saturating_add(incoming_bytes)
                <= self.global_max_bytes
        {
            return Some(guard);
        }

        // Evict down to `global_max_bytes - total_reserved` before deciding admission.
        let _evict_guard = self
            .evict_lock
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let total_reserved = self.reserved_bytes.load(Ordering::Acquire);
        if total_reserved > self.global_max_bytes {
            return None;
        }
        let target = self.global_max_bytes.saturating_sub(total_reserved);
        self.enforce_global_cap_locked(
            target,
            protected_metric,
            max_metric_evict_end_ms,
            locked_dest_dir,
        );
        let final_total = self.current_total_bytes();
        if final_total.saturating_add(self.reserved_bytes.load(Ordering::Acquire))
            <= self.global_max_bytes
        {
            Some(guard)
        } else {
            None
        }
    }

    /// Atomically reserve `incoming_bytes` against `storage.global_max_bytes`.
    fn try_reserve_disk(&self, incoming_bytes: u64) -> Option<DiskReservation<'_>> {
        self.try_reserve_disk_evict(incoming_bytes, None, None, None)
    }

    /// Resolve and validate service name + slug once per shared `Arc<Definition>` pointer
    /// so batches sharing one large `service.name` never multiply allocations by record count.
    fn resolve_def_service(
        cache: &mut HashMap<usize, (Arc<str>, Arc<str>)>,
        def: &Arc<Definition>,
    ) -> (Arc<str>, Arc<str>) {
        let ptr = Arc::as_ptr(def) as usize;
        if let Some((svc, slug)) = cache.get(&ptr) {
            return (Arc::clone(svc), Arc::clone(slug));
        }
        let svc_str = service_name_from_def(def);
        let slug_str = sanitize_service_slug(&svc_str);
        let pair = (Arc::<str>::from(svc_str), Arc::<str>::from(slug_str));
        cache.insert(ptr, (Arc::clone(&pair.0), Arc::clone(&pair.1)));
        pair
    }

    /// Synchronously ingest decoded OTLP log records into per-service local streams,
    /// returning exact append outcomes so OTLP never acknowledges failed disk writes.
    pub fn ingest_logs(&self, batch: Vec<(Arc<Definition>, LogRecord)>) -> IngestOutcome {
        let mut outcome = IngestOutcome::default();
        if !self.logs_enabled || batch.is_empty() {
            outcome.dropped_by_policy = batch.len() as u64;
            return outcome;
        }

        // Pre-validate BOTH definition size AND exact serialized record bytes before
        // reserving disk or evicting retained history (#8, #10).
        let max_record_bytes = WriterOptions::default().max_record_bytes;
        let max_def_bytes = max_record_bytes as u64;
        let seg_bytes = self.logs_policy.segment_bytes.max(1);
        let mut def_cache: HashMap<usize, (Arc<str>, Arc<str>)> = HashMap::new();
        let mut def_len_cache: HashMap<usize, (u64, u64)> = HashMap::new();
        let mut seen_stream_defs: HashSet<(Arc<str>, usize)> = HashSet::new();
        let mut stream_bytes: HashMap<Arc<str>, (u64, u64)> = HashMap::new();
        let mut stream_def_counts: HashMap<Arc<str>, usize> = HashMap::new();
        let mut grouped: GroupedLogs = BTreeMap::new();
        let mut exact_growth = 0_u64;
        let mut eligible_count = 0_u64;

        for (def, record) in batch {
            let def_ptr = Arc::as_ptr(&def) as usize;
            let (bare_def_bytes, def_bytes) = *def_len_cache.entry(def_ptr).or_insert_with(|| {
                let bare = serde_json::to_vec(def.as_ref()).map_or(u64::MAX, |v| v.len() as u64);
                (bare, exact_def_disk_bytes(&def))
            });
            if bare_def_bytes > max_def_bytes {
                self.logs_dropped.fetch_add(1, Ordering::Relaxed);
                outcome.rejected += 1;
                outcome.set_error("log resource/scope definition exceeded writer size limit");
                continue;
            }
            if let Ok(rec_bytes) = exact_record_disk_bytes(&record, max_record_bytes) {
                let (service, slug) = Self::resolve_def_service(&mut def_cache, &def);
                let entry = stream_bytes.entry(Arc::clone(&slug)).or_insert((0, 0));
                if seen_stream_defs.insert((Arc::clone(&slug), def_ptr)) {
                    exact_growth = exact_growth.saturating_add(def_bytes);
                    entry.1 = entry.1.saturating_add(def_bytes);
                    *stream_def_counts.entry(Arc::clone(&slug)).or_insert(0) += 1;
                }
                // Reserve extra bytes when a redacted service may route to `_other` and receive
                // writer-owned `"clio_service_id":"redacted-<16hex>"` metadata.
                let selector_overhead = if slug.starts_with("_enc-redacted-") {
                    48_u64
                } else {
                    0
                };
                let adj_rec_bytes = rec_bytes.saturating_add(selector_overhead);
                exact_growth = exact_growth.saturating_add(adj_rec_bytes);
                entry.0 = entry.0.saturating_add(adj_rec_bytes);
                grouped
                    .entry(slug)
                    .or_default()
                    .push((service, def, record));
                eligible_count += 1;
            } else {
                self.logs_dropped.fetch_add(1, Ordering::Relaxed);
                outcome.rejected += 1;
                outcome.set_error("log record exceeded writer size or validity limits");
            }
        }

        // Account for definition re-emission across byte-based OR def-count rotations INCLUDING
        // crossing an already-accumulated active file boundary (+1 rotation + `.len` sidecar, #8, #12, R7#10).
        for (slug, (rec_sum, unique_def_sum)) in &stream_bytes {
            let byte_rots = rec_sum.saturating_add(*unique_def_sum) / seg_bytes;
            let def_rots = (*stream_def_counts.get(slug).unwrap_or(&0) / 256) as u64;
            let extra_rotations = 1_u64.saturating_add(byte_rots.max(def_rots));
            exact_growth = exact_growth
                .saturating_add(unique_def_sum.saturating_mul(extra_rotations))
                .saturating_add(76_u64.saturating_mul(extra_rotations.saturating_add(1)));
        }

        if eligible_count == 0 {
            return outcome;
        }

        let Some(_disk_guard) = self.try_reserve_disk(exact_growth) else {
            self.logs_dropped
                .fetch_add(eligible_count, Ordering::Relaxed);
            outcome.storage_failed = eligible_count;
            outcome.set_error("local storage global_max_bytes cap exceeded");
            return outcome;
        };

        for (slug, group) in grouped {
            let items: Vec<(Arc<Definition>, LogRecord)> = group
                .iter()
                .map(|(_, d, r)| (Arc::clone(d), r.clone()))
                .collect();
            let commit = CommitGuard::enter(&self.disk_acct);
            if let Ok((stream_dir, outcomes, written_bytes)) = self.write_batch_to_pool(
                &self.log_streams,
                "logs",
                &slug,
                &self.logs_policy,
                &items,
            ) {
                commit.commit_add(written_bytes);
                for ((service, def, record), item_out) in group.into_iter().zip(outcomes) {
                    match item_out {
                        WriteOutcome::Accepted => {
                            self.logs_accepted.fetch_add(1, Ordering::Relaxed);
                            outcome.accepted += 1;
                            if let Some(obs) = &self.observer
                                && !self.observer_closed.load(Ordering::Acquire)
                            {
                                let _gate = self
                                    .observer_gate
                                    .read()
                                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                                if !self.observer_closed.load(Ordering::Acquire) {
                                    let rec_arc = Arc::new(record);
                                    obs.on_log(&service, &stream_dir, &def, &rec_arc);
                                }
                            }
                        }
                        WriteOutcome::TooLarge | WriteOutcome::Invalid => {
                            self.logs_dropped.fetch_add(1, Ordering::Relaxed);
                            outcome.rejected += 1;
                            outcome.set_error("log record exceeded writer size or validity limits");
                        }
                        WriteOutcome::QueueFull
                        | WriteOutcome::WriteError
                        | WriteOutcome::Closed => {
                            self.logs_dropped.fetch_add(1, Ordering::Relaxed);
                            outcome.storage_failed += 1;
                            outcome.set_error("local log append failed or writer queue full");
                        }
                    }
                }
            } else {
                drop(commit);
                let n = group.len() as u64;
                self.logs_dropped.fetch_add(n, Ordering::Relaxed);
                outcome.storage_failed += n;
                outcome.set_error("failed to open local log stream");
            }
        }
        outcome
    }

    /// Synchronously ingest decoded OTLP trace spans according to `signals.traces.mode`,
    /// returning exact append outcomes so failed disk writes are never acknowledged.
    pub fn ingest_traces(&self, spans: Vec<(Arc<Definition>, OtlpSpan)>) -> IngestOutcome {
        let mut outcome = IngestOutcome::default();
        if spans.is_empty() {
            return outcome;
        }
        if self.traces_mode == TraceMode::Off {
            let n = spans.len() as u64;
            self.traces_dropped_by_policy
                .fetch_add(n, Ordering::Relaxed);
            outcome.dropped_by_policy = n;
            return outcome;
        }

        let qualifying_traces: HashSet<String> = if self.traces_mode == TraceMode::ErrorsSlow {
            spans
                .iter()
                .filter(|(_, s)| {
                    s.status_code == SpanStatusCode::Error
                        || s.duration_ms() >= self.slow_threshold_ms
                })
                .map(|(_, s)| s.trace_id.clone())
                .collect()
        } else {
            HashSet::new()
        };

        let summary_only = self.traces_mode != TraceMode::Full;
        let max_record_bytes = WriterOptions::default().max_record_bytes;
        let max_def_bytes = max_record_bytes as u64;
        let seg_bytes = self.traces_policy.segment_bytes.max(1);
        let mut def_cache: HashMap<usize, (Arc<str>, Arc<str>)> = HashMap::new();
        let mut def_len_cache: HashMap<usize, (u64, u64)> = HashMap::new();
        let mut seen_stream_defs: HashSet<(Arc<str>, usize)> = HashSet::new();
        let mut stream_bytes: HashMap<Arc<str>, (u64, u64)> = HashMap::new();
        let mut stream_def_counts: HashMap<Arc<str>, usize> = HashMap::new();
        let mut grouped: BTreeMap<Arc<str>, Vec<(Arc<Definition>, LogRecord)>> = BTreeMap::new();
        let mut kept_count = 0_u64;
        let mut exact_growth = 0_u64;

        for (def, span) in spans {
            let keep = match self.traces_mode {
                TraceMode::Off => false,
                TraceMode::ErrorsSlow => {
                    span.status_code == SpanStatusCode::Error
                        || span.duration_ms() >= self.slow_threshold_ms
                        || (span.parent_span_id.is_none()
                            && qualifying_traces.contains(&span.trace_id))
                }
                TraceMode::Summary | TraceMode::Full => true,
            };
            if !keep {
                self.traces_dropped_by_policy
                    .fetch_add(1, Ordering::Relaxed);
                outcome.dropped_by_policy += 1;
                continue;
            }
            let def_ptr = Arc::as_ptr(&def) as usize;
            let (bare_def_bytes, def_bytes) = *def_len_cache.entry(def_ptr).or_insert_with(|| {
                let bare = serde_json::to_vec(def.as_ref()).map_or(u64::MAX, |v| v.len() as u64);
                (bare, exact_def_disk_bytes(&def))
            });
            if bare_def_bytes > max_def_bytes {
                self.traces_dropped_overflow.fetch_add(1, Ordering::Relaxed);
                outcome.rejected += 1;
                outcome.set_error("span resource/scope definition exceeded writer size limit");
                continue;
            }
            let record = span.to_log_record(summary_only);
            if let Ok(rec_bytes) = exact_record_disk_bytes(&record, max_record_bytes) {
                let (_, slug) = Self::resolve_def_service(&mut def_cache, &def);
                let entry = stream_bytes.entry(Arc::clone(&slug)).or_insert((0, 0));
                if seen_stream_defs.insert((Arc::clone(&slug), def_ptr)) {
                    exact_growth = exact_growth.saturating_add(def_bytes);
                    entry.1 = entry.1.saturating_add(def_bytes);
                    *stream_def_counts.entry(Arc::clone(&slug)).or_insert(0) += 1;
                }
                exact_growth = exact_growth.saturating_add(rec_bytes);
                entry.0 = entry.0.saturating_add(rec_bytes);
                grouped.entry(slug).or_default().push((def, record));
                kept_count += 1;
            } else {
                self.traces_dropped_overflow.fetch_add(1, Ordering::Relaxed);
                outcome.rejected += 1;
                outcome.set_error("span record exceeded writer size or validity limits");
            }
        }

        for (slug, (rec_sum, unique_def_sum)) in &stream_bytes {
            let byte_rots = rec_sum.saturating_add(*unique_def_sum) / seg_bytes;
            let def_rots = (*stream_def_counts.get(slug).unwrap_or(&0) / 256) as u64;
            let extra_rotations = 1_u64.saturating_add(byte_rots.max(def_rots));
            exact_growth = exact_growth
                .saturating_add(unique_def_sum.saturating_mul(extra_rotations))
                .saturating_add(76_u64.saturating_mul(extra_rotations.saturating_add(1)));
        }

        if kept_count == 0 {
            return outcome;
        }
        let Some(_disk_guard) = self.try_reserve_disk(exact_growth) else {
            self.traces_dropped_overflow
                .fetch_add(kept_count, Ordering::Relaxed);
            outcome.storage_failed = kept_count;
            outcome.set_error("local storage global_max_bytes cap exceeded");
            return outcome;
        };

        for (slug, items) in grouped {
            let commit = CommitGuard::enter(&self.disk_acct);
            if let Ok((_, outcomes, written_bytes)) = self.write_batch_to_pool(
                &self.trace_streams,
                "traces",
                &slug,
                &self.traces_policy,
                &items,
            ) {
                commit.commit_add(written_bytes);
                for item_out in outcomes {
                    match item_out {
                        WriteOutcome::Accepted => {
                            self.traces_accepted.fetch_add(1, Ordering::Relaxed);
                            outcome.accepted += 1;
                        }
                        WriteOutcome::TooLarge | WriteOutcome::Invalid => {
                            self.traces_dropped_overflow.fetch_add(1, Ordering::Relaxed);
                            outcome.rejected += 1;
                            outcome
                                .set_error("span record exceeded writer size or validity limits");
                        }
                        WriteOutcome::QueueFull
                        | WriteOutcome::WriteError
                        | WriteOutcome::Closed => {
                            self.traces_dropped_overflow.fetch_add(1, Ordering::Relaxed);
                            outcome.storage_failed += 1;
                            outcome.set_error("local trace append failed or writer queue full");
                        }
                    }
                }
            } else {
                drop(commit);
                let n = items.len() as u64;
                self.traces_dropped_overflow.fetch_add(n, Ordering::Relaxed);
                outcome.storage_failed += n;
                outcome.set_error("failed to open local trace stream");
            }
        }
        outcome
    }

    /// Ingest decoded OTLP metric points into `clio metrics`-compatible delta interval files.
    pub fn ingest_metrics(&self, points: Vec<OtlpMetricPoint>) -> IngestOutcome {
        self.ingest_metrics_with_rejects(points, Vec::new())
    }

    /// Ingest decoded OTLP metric points along with attributable decode rejections `(service, time_unix_nano)`
    /// so any interval with decode-time losses persists `IntervalStatus::Partial` (#22).
    pub fn ingest_metrics_with_rejects(
        &self,
        points: Vec<OtlpMetricPoint>,
        decode_rejects: Vec<(Arc<str>, u64)>,
    ) -> IngestOutcome {
        self.ingest_metrics_with_rejects_full(points, decode_rejects, false)
    }

    /// Ingest decoded OTLP metric points with decode rejection attribution and overflow flag (#17, #18).
    #[allow(clippy::too_many_lines)]
    pub fn ingest_metrics_with_rejects_full(
        &self,
        points: Vec<OtlpMetricPoint>,
        decode_rejects: Vec<(Arc<str>, u64)>,
        decode_rejects_overflow: bool,
    ) -> IngestOutcome {
        let mut outcome = IngestOutcome::default();
        if !self.metrics_enabled || (points.is_empty() && decode_rejects.is_empty()) {
            outcome.dropped_by_policy = points.len() as u64;
            return outcome;
        }

        let current_ms = now_epoch_ms();
        let now_ns = current_ms.saturating_mul(1_000_000).max(1);
        let interval_ns = METRIC_INTERVAL_MS * 1_000_000;
        let cutoff_ms = current_ms.saturating_sub(self.metrics_max_age_ms);
        let future_limit_ms = current_ms.saturating_add(MAX_METRIC_FUTURE_SKEW_MS);

        // Phase 1a: validate service length and compute slugs ONCE per shared Arc<str> OUTSIDE
        // `metrics_state` so oversized or repeated service names never stall ingestion/eviction (#6).
        let mut ptr_slug_cache: HashMap<usize, Option<String>> = HashMap::new();
        let mut str_slug_cache: HashMap<String, String> = HashMap::new();
        let mut resolve_slug = |svc: &Arc<str>| -> Option<String> {
            let ptr = Arc::as_ptr(svc).cast::<u8>() as usize;
            if let Some(cached) = ptr_slug_cache.get(&ptr) {
                return cached.clone();
            }
            if svc.len() > MAX_SERVICE_NAME_BYTES {
                ptr_slug_cache.insert(ptr, None);
                return None;
            }
            let slug = if let Some(s) = str_slug_cache.get(svc.as_ref()) {
                s.clone()
            } else {
                let s = sanitize_service_slug(svc);
                str_slug_cache.insert(svc.to_string(), s.clone());
                s
            };
            ptr_slug_cache.insert(ptr, Some(slug.clone()));
            Some(slug)
        };

        let mut pending_rejects: Vec<(String, u64)> = Vec::new();
        for (svc, raw_ts_ns) in decode_rejects {
            let ts_ns = if raw_ts_ns == 0 { now_ns } else { raw_ts_ns };
            let k = ts_ns.saturating_sub(1) / interval_ns;
            let interval_end_ms = k.saturating_add(1).saturating_mul(METRIC_INTERVAL_MS);
            if interval_end_ms < cutoff_ms || interval_end_ms > future_limit_ms {
                continue;
            }
            if let Some(slug) = resolve_slug(&svc) {
                pending_rejects.push((slug, k));
            }
        }

        let mut pending_points: Vec<(String, u64, OtlpMetricPoint)> = Vec::new();
        let mut pending_point_rejects: Vec<(String, u64, &'static str)> = Vec::new();
        for pt in points {
            let ts_ns = if pt.time_unix_nano == 0 {
                now_ns
            } else {
                pt.time_unix_nano
            };
            let k = ts_ns.saturating_sub(1) / interval_ns;
            let interval_end_ms = k.saturating_add(1).saturating_mul(METRIC_INTERVAL_MS);
            if interval_end_ms < cutoff_ms {
                self.metrics_dropped.fetch_add(1, Ordering::Relaxed);
                outcome.rejected += 1;
                outcome.set_error("metric data point is older than signals.metrics.max_age");
                continue;
            }
            if interval_end_ms > future_limit_ms {
                self.metrics_dropped.fetch_add(1, Ordering::Relaxed);
                outcome.rejected += 1;
                outcome.set_error("metric data point timestamp is too far in the future");
                continue;
            }
            let Some(slug) = resolve_slug(&pt.service) else {
                let reason = "metric name, unit, or service exceeds metadata length bounds";
                self.metrics_dropped.fetch_add(1, Ordering::Relaxed);
                outcome.rejected += 1;
                outcome.set_error(reason);
                continue;
            };
            if pt.name.len() > MAX_METRIC_NAME_BYTES || pt.unit.len() > MAX_METRIC_UNIT_BYTES {
                let reason = "metric name, unit, or service exceeds metadata length bounds";
                self.metrics_dropped.fetch_add(1, Ordering::Relaxed);
                outcome.rejected += 1;
                outcome.set_error(reason);
                pending_point_rejects.push((slug, k, reason));
                continue;
            }
            let supported = match &pt.data {
                OtlpMetricData::Gauge(_) => true,
                OtlpMetricData::Sum { temporality, .. } => {
                    *temporality == AggregationTemporality::Delta
                }
                OtlpMetricData::ExpHistogram {
                    histogram,
                    temporality,
                } => *temporality == AggregationTemporality::Delta && histogram.is_valid(),
            };
            if !supported {
                let reason = "only gauge and delta-temporality sum/exponential-histogram data points are supported";
                self.metrics_dropped.fetch_add(1, Ordering::Relaxed);
                outcome.rejected += 1;
                outcome.set_error(reason);
                pending_point_rejects.push((slug, k, reason));
                continue;
            }
            pending_points.push((slug, k, pt));
        }

        // Phase 1b: map validated slugs to emitters under `metrics_state` ONLY (fast O(1) lookup, #6).
        let mut grouped: BTreeMap<(String, u64), Vec<OtlpMetricPoint>> = BTreeMap::new();
        let mut pre_rejections: BTreeMap<(String, u64), String> = BTreeMap::new();
        {
            let mut state = self
                .metrics_state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let mut slug_to_emitter: HashMap<String, String> = HashMap::new();
            let mut resolve_emitter = |slug: String| -> String {
                if let Some(em) = slug_to_emitter.get(&slug) {
                    return em.clone();
                }
                let candidate = format!("otlp-{slug}");
                let emitter = if state.emitters.contains(&candidate)
                    || state.emitters.len() < self.max_streams
                {
                    state.emitters.insert(candidate.clone());
                    candidate
                } else {
                    "otlp-_other".to_owned()
                };
                slug_to_emitter.insert(slug, emitter.clone());
                emitter
            };
            for (slug, k) in pending_rejects {
                let emitter = resolve_emitter(slug);
                pre_rejections.entry((emitter, k)).or_insert_with(|| {
                    "one or more metric points in interval were rejected during OTLP decode".into()
                });
            }
            for (slug, k, reason) in pending_point_rejects {
                let emitter = resolve_emitter(slug);
                pre_rejections
                    .entry((emitter, k))
                    .or_insert_with(|| reason.to_owned());
            }
            for (slug, k, pt) in pending_points {
                let emitter = resolve_emitter(slug);
                grouped.entry((emitter, k)).or_default().push(pt);
            }
        }

        let mut all_buckets_vec: Vec<(String, u64)> = grouped
            .keys()
            .cloned()
            .chain(pre_rejections.keys().cloned())
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect();
        // Bound per-request interval fan-out, preferring newest intervals (#18), and persist
        // dropped buckets / overflow ranges into `metrics_loss.json` so already-complete
        // intervals affected by dropped updates are never falsely reported as Complete (R7#12).
        let mut dropped_loss_buckets: Vec<(String, u64)> = Vec::new();
        if all_buckets_vec.len() > MAX_METRIC_BUCKETS_PER_REQUEST {
            all_buckets_vec.sort_by(|a, b| b.1.cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
            let overflow_buckets = all_buckets_vec.split_off(MAX_METRIC_BUCKETS_PER_REQUEST);
            for key in overflow_buckets {
                pre_rejections.remove(&key);
                if let Some(dropped_pts) = grouped.remove(&key) {
                    let n = dropped_pts.len() as u64;
                    self.metrics_dropped.fetch_add(n, Ordering::Relaxed);
                    outcome.rejected += n;
                    outcome.set_error(
                        "metric request exceeded maximum distinct interval buckets per request",
                    );
                }
                dropped_loss_buckets.push(key);
            }
            all_buckets_vec.sort();
        }
        if decode_rejects_overflow {
            for key in &all_buckets_vec {
                pre_rejections.entry(key.clone()).or_insert_with(|| {
                    "OTLP metric decode rejection metadata overflowed; interval may be incomplete"
                        .into()
                });
            }
        }
        if !dropped_loss_buckets.is_empty() || decode_rejects_overflow {
            let overflow_range = decode_rejects_overflow.then(|| {
                let mut lo = current_ms.saturating_sub(self.metrics_max_age_ms);
                let mut hi = current_ms.saturating_add(MAX_METRIC_FUTURE_SKEW_MS);
                for &(_, bk) in all_buckets_vec.iter().chain(dropped_loss_buckets.iter()) {
                    lo = lo.min(bk.saturating_mul(METRIC_INTERVAL_MS));
                    hi = hi.max(bk.saturating_add(1).saturating_mul(METRIC_INTERVAL_MS));
                }
                (lo, hi)
            });
            self.record_metric_loss(&dropped_loss_buckets, overflow_range);
        }

        let mut succeeded_for_observer: Vec<Arc<OtlpMetricPoint>> = Vec::new();
        for (emitter, k) in all_buckets_vec {
            let bucket = grouped.remove(&(emitter.clone(), k)).unwrap_or_default();
            let pre_reason = pre_rejections.remove(&(emitter.clone(), k));
            let dir = self.data_dir.join("metrics").join(&emitter);
            let path = dir.join(format!("{k:020}.json"));
            let job_path = dir.join("job.json");
            let start_ns = k.saturating_mul(interval_ns);
            let interval_end_ms = k.saturating_add(1).saturating_mul(METRIC_INTERVAL_MS);

            // Serialize in-process writes per emitter, validate `job.json` read-only, and lock
            // destination emitter `owner.lock` BEFORE any destructive admission or eviction (R7#6).
            let inproc_emitter_mutex = self.emitter_inproc_lock(&emitter);
            let _inproc_guard = inproc_emitter_mutex
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);

            let job_exists_initial = match validate_otlp_job_record(
                &dir,
                &emitter,
                METRIC_INTERVAL_MS,
            ) {
                Ok(exists) => exists,
                Err(err) => {
                    let n = bucket.len() as u64;
                    if n > 0 {
                        self.write_errors.fetch_add(1, Ordering::Relaxed);
                        self.metrics_dropped.fetch_add(n, Ordering::Relaxed);
                        outcome.storage_failed += n;
                        outcome.set_error(format!(
                            "existing metric job `{}` is invalid or owned by non-OTLP emitter: {err}",
                            job_path.display()
                        ));
                    }
                    continue;
                }
            };
            // Ensure emitter directory exists and acquire destination `owner.lock` BEFORE any eviction
            // so a busy external owner fails fast without evicting history (R7#6).
            if let Err(err) = ensure_private_dir(&dir) {
                let n = bucket.len() as u64;
                if n > 0 {
                    self.write_errors.fetch_add(1, Ordering::Relaxed);
                    self.metrics_dropped.fetch_add(n, Ordering::Relaxed);
                    outcome.storage_failed += n;
                    outcome.set_error(err);
                }
                continue;
            }
            let emitter_lock = match lock_metrics_emitter(&dir) {
                Ok(guard) => guard,
                Err(err) => {
                    let n = bucket.len() as u64;
                    if n > 0 {
                        self.write_errors.fetch_add(1, Ordering::Relaxed);
                        self.metrics_dropped.fetch_add(n, Ordering::Relaxed);
                        outcome.storage_failed += n;
                        outcome.set_error(format!("lock OTLP metric emitter `{emitter}`: {err}"));
                    }
                    continue;
                }
            };

            // Strict lock order (#1): hold `metrics_state` (Level 2) for read/merge/plan,
            // never write `job.json` or unlink non-expired intervals until BOTH metric AND
            // global caps are confirmed (#14, #15).
            let mut pre_reservation: Option<DiskReservation<'_>> = None;
            let mut retries = 0_u8;
            let _ = job_exists_initial;

            loop {
                let state = self
                    .metrics_state
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);

                // Revalidate `job.json` under the emitter lock (#14, #16).
                let job_exists = match validate_otlp_job_record(&dir, &emitter, METRIC_INTERVAL_MS)
                {
                    Ok(exists) => exists,
                    Err(err) => {
                        let n = bucket.len() as u64;
                        if n > 0 {
                            self.write_errors.fetch_add(1, Ordering::Relaxed);
                            self.metrics_dropped.fetch_add(n, Ordering::Relaxed);
                            outcome.storage_failed += n;
                            outcome.set_error(format!(
                                "existing metric job `{}` is invalid or owned by non-OTLP emitter: {err}",
                                job_path.display()
                            ));
                        }
                        break;
                    }
                };

                let interval_start_ms = k.saturating_mul(METRIC_INTERVAL_MS);
                let fresh_interval_state = || {
                    let pruned_wm = self.read_metrics_pruned_watermark();
                    if pruned_wm.is_some_and(|wm| interval_end_ms <= wm) {
                        (
                            0_u64,
                            Vec::new(),
                            IntervalStatus::Partial,
                            Coverage {
                                complete: false,
                                unreadable_files: 0,
                                retention_gap: true,
                                pruned_until_ms: pruned_wm,
                            },
                            Some(
                                "interval was previously pruned by metric retention or global cap"
                                    .into(),
                            ),
                        )
                    } else if self.metric_loss_affects(
                        &emitter,
                        k,
                        interval_start_ms,
                        interval_end_ms,
                    ) {
                        (
                            0_u64,
                            Vec::new(),
                            IntervalStatus::Partial,
                            Coverage {
                                complete: false,
                                unreadable_files: 0,
                                retention_gap: false,
                                pruned_until_ms: None,
                            },
                            Some("metrics loss recorded for interval".into()),
                        )
                    } else {
                        (
                            0_u64,
                            Vec::new(),
                            IntervalStatus::Complete,
                            Coverage {
                                complete: true,
                                unreadable_files: 0,
                                retention_gap: false,
                                pruned_until_ms: None,
                            },
                            None,
                        )
                    }
                };

                // Always check for an existing target file under the emitter lock even when
                // `job.json` is absent (preserve orphaned files for recovery!), and validate
                // existing intervals with the exact same `valid_interval` validator used by
                // `read_metrics` (#13, #16, R7#14).
                let expected_job = JobRecord {
                    emitter: emitter.clone(),
                    job_hash: OTLP_INGEST_JOB_HASH.into(),
                    interval_ms: METRIC_INTERVAL_MS,
                };
                let (
                    existing_file_len,
                    existing_points,
                    mut interval_status,
                    mut interval_coverage,
                    mut stale_reason,
                ) = if job_exists {
                    match fs_security::read_private_file(&path) {
                        Ok(bytes) => {
                            let len = bytes.len() as u64;
                            match serde_json::from_slice::<IntervalFile>(&bytes) {
                                Ok(mut existing) => {
                                    if !valid_interval(&existing, &expected_job, k) {
                                        let n = bucket.len() as u64;
                                        if n > 0 {
                                            self.write_errors.fetch_add(1, Ordering::Relaxed);
                                            self.metrics_dropped.fetch_add(n, Ordering::Relaxed);
                                            outcome.storage_failed += n;
                                            outcome.set_error(format!(
                                                "existing metric interval `{}` failed interval validation; preserving for recovery",
                                                path.display()
                                            ));
                                        }
                                        break;
                                    }
                                    let allow_legacy = existing.schema != INTERVAL_SCHEMA_V2
                                        && existing.points.iter().all(|p| p.stream_meta.is_empty());
                                    if allow_legacy {
                                        let schema = existing.schema.clone();
                                        for dp in &mut existing.points {
                                            normalize_legacy_otlp_point(&schema, &emitter, dp);
                                        }
                                    }
                                    (
                                        len,
                                        existing.points,
                                        existing.status,
                                        existing.coverage,
                                        existing.stale_reason,
                                    )
                                }
                                Err(err) => {
                                    let n = bucket.len() as u64;
                                    if n > 0 {
                                        self.write_errors.fetch_add(1, Ordering::Relaxed);
                                        self.metrics_dropped.fetch_add(n, Ordering::Relaxed);
                                        outcome.storage_failed += n;
                                        outcome.set_error(format!(
                                            "existing metric interval `{}` is unreadable: {err}",
                                            path.display()
                                        ));
                                    }
                                    break;
                                }
                            }
                        }
                        Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
                            fresh_interval_state()
                        }
                        Err(err) => {
                            let n = bucket.len() as u64;
                            if n > 0 {
                                self.write_errors.fetch_add(1, Ordering::Relaxed);
                                self.metrics_dropped.fetch_add(n, Ordering::Relaxed);
                                outcome.storage_failed += n;
                                outcome.set_error(format!(
                                    "read metric interval `{}`: {err}",
                                    path.display()
                                ));
                            }
                            break;
                        }
                    }
                } else {
                    match fs::symlink_metadata(&path) {
                        Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
                            fresh_interval_state()
                        }
                        Ok(_) => {
                            let n = bucket.len() as u64;
                            if n > 0 {
                                self.write_errors.fetch_add(1, Ordering::Relaxed);
                                self.metrics_dropped.fetch_add(n, Ordering::Relaxed);
                                outcome.storage_failed += n;
                                outcome.set_error(format!(
                                    "existing orphaned metric interval `{}` without job.json; preserving for recovery",
                                    path.display()
                                ));
                            }
                            break;
                        }
                        Err(err) => {
                            let n = bucket.len() as u64;
                            if n > 0 {
                                self.write_errors.fetch_add(1, Ordering::Relaxed);
                                self.metrics_dropped.fetch_add(n, Ordering::Relaxed);
                                outcome.storage_failed += n;
                                outcome.set_error(format!(
                                    "inspect metric interval `{}`: {err}",
                                    path.display()
                                ));
                            }
                            break;
                        }
                    }
                };

                let mut series_map: BTreeMap<SeriesMergeKey, DataPoint> = BTreeMap::new();
                let mut series_json_lens: BTreeMap<SeriesMergeKey, usize> = BTreeMap::new();
                let mut points_json_bytes = 256_usize;
                for dp in existing_points {
                    let key = series_merge_key(&dp);
                    if merge_data_point(&mut series_map, key.clone(), dp).is_ok()
                        && let Some(cur) = series_map.get(&key)
                    {
                        let len = serde_json::to_vec(cur).map_or(0, |b| b.len() + 1);
                        let prev = series_json_lens.insert(key, len).unwrap_or(0);
                        points_json_bytes =
                            points_json_bytes.saturating_sub(prev).saturating_add(len);
                    }
                }

                let is_other_emitter = emitter == "otlp-_other";
                let mut bucket_accepted: Vec<Arc<OtlpMetricPoint>> =
                    Vec::with_capacity(bucket.len());
                let mut local_rejected = 0_u64;
                let mut local_error: Option<String> = None;
                let mut lost_in_interval = pre_reason.is_some();
                if let Some(reason) = &pre_reason
                    && stale_reason.is_none()
                {
                    stale_reason = Some(reason.clone());
                }

                for pt in &bucket {
                    let ts_ns = if pt.time_unix_nano == 0 {
                        now_ns
                    } else {
                        pt.time_unix_nano
                    };
                    let (value, non_monotonic) = match &pt.data {
                        OtlpMetricData::Gauge(n) => (PointValue::Gauge(*n), false),
                        OtlpMetricData::Sum {
                            value,
                            is_monotonic,
                            ..
                        } => (PointValue::Sum(*value), !*is_monotonic),
                        OtlpMetricData::ExpHistogram { histogram, .. } => {
                            (PointValue::ExpHistogram(histogram.clone()), false)
                        }
                    };

                    let attrs: serde_json::Map<String, Value> = pt
                        .attributes
                        .iter()
                        .map(|(k, v)| (k.clone(), v.clone()))
                        .collect();
                    let mut stream_meta = serde_json::Map::new();
                    if is_other_emitter {
                        stream_meta.insert("service".into(), Value::String(pt.service.to_string()));
                    }
                    if !pt.stream_fingerprint.is_empty() {
                        stream_meta.insert(
                            "stream".into(),
                            Value::String(pt.stream_fingerprint.to_string()),
                        );
                    }
                    if !pt.unit.is_empty() {
                        stream_meta.insert("unit".into(), Value::String(pt.unit.to_string()));
                    }
                    if non_monotonic {
                        stream_meta.insert("monotonic".into(), Value::Bool(false));
                    }

                    let dp = DataPoint {
                        name: pt.name.to_string(),
                        attributes: attrs,
                        stream_meta,
                        start_time_unix_nano: start_ns,
                        time_unix_nano: ts_ns,
                        value,
                    };
                    let key = series_merge_key(&dp);
                    let prev_dp = series_map.get(&key).cloned();
                    let prev_len = series_json_lens.get(&key).copied().unwrap_or(0);
                    if prev_dp.is_none() && series_map.len() >= MAX_POINTS_PER_INTERVAL {
                        local_rejected += 1;
                        if local_error.is_none() {
                            local_error = Some("metric interval series cap exceeded".into());
                        }
                        lost_in_interval = true;
                        continue;
                    }
                    match merge_data_point(&mut series_map, key.clone(), dp) {
                        Ok(()) => {
                            let new_dp_len = series_map
                                .get(&key)
                                .and_then(|cur| serde_json::to_vec(cur).ok())
                                .map_or(MAX_INTERVAL_FILE_BYTES + 1, |b| b.len() + 1);
                            let projected = points_json_bytes
                                .saturating_sub(prev_len)
                                .saturating_add(new_dp_len);
                            if projected > MAX_INTERVAL_FILE_BYTES {
                                if let Some(old) = prev_dp {
                                    series_map.insert(key, old);
                                } else {
                                    series_map.remove(&key);
                                }
                                local_rejected += 1;
                                if local_error.is_none() {
                                    local_error =
                                        Some("metric interval serialized byte cap exceeded".into());
                                }
                                lost_in_interval = true;
                                continue;
                            }
                            points_json_bytes = projected;
                            series_json_lens.insert(key, new_dp_len);
                            bucket_accepted.push(Arc::new(pt.clone()));
                        }
                        Err(reason) => {
                            local_rejected += 1;
                            if local_error.is_none() {
                                local_error = Some(reason.into());
                            }
                            lost_in_interval = true;
                        }
                    }
                }

                if lost_in_interval {
                    interval_status = IntervalStatus::Partial;
                    interval_coverage.complete = false;
                    if stale_reason.is_none() {
                        stale_reason =
                            Some("some series or points in interval were rejected".into());
                    }
                }

                if bucket_accepted.is_empty() && !lost_in_interval {
                    if local_rejected > 0 {
                        self.metrics_dropped
                            .fetch_add(local_rejected, Ordering::Relaxed);
                        outcome.rejected += local_rejected;
                        if let Some(e) = local_error {
                            outcome.set_error(e);
                        }
                    }
                    break;
                }

                let file = IntervalFile {
                    schema: INTERVAL_SCHEMA_V2.into(),
                    emitter: emitter.clone(),
                    job_hash: OTLP_INGEST_JOB_HASH.into(),
                    interval_ms: METRIC_INTERVAL_MS,
                    k,
                    status: interval_status,
                    stale_reason,
                    coverage: interval_coverage,
                    computed_unix_nano: now_ns,
                    points: series_map.into_values().collect(),
                };

                let encoded = match serde_json::to_vec(&file) {
                    Ok(b) => b,
                    Err(err) => {
                        let n = bucket_accepted.len() as u64;
                        self.write_errors.fetch_add(1, Ordering::Relaxed);
                        self.metrics_dropped
                            .fetch_add(n + local_rejected, Ordering::Relaxed);
                        outcome.rejected += local_rejected;
                        outcome.storage_failed += n;
                        outcome.set_error(format!("serialize metric interval: {err}"));
                        break;
                    }
                };
                let new_len = encoded.len() as u64;
                if encoded.len() > MAX_INTERVAL_FILE_BYTES || new_len > self.metrics_max_bytes {
                    let n = bucket_accepted.len() as u64;
                    self.metrics_dropped
                        .fetch_add(n + local_rejected, Ordering::Relaxed);
                    outcome.rejected += n + local_rejected;
                    outcome.set_error(
                        "metric interval exceeds serialized interval cap or signals.metrics.max_bytes",
                    );
                    break;
                }

                // Reserve full temporary replacement workspace (old + tmp coexist, #8) + new job.json (#14).
                let workspace_bytes = new_len.saturating_add(if job_exists { 0 } else { 1024 });

                // Plan metric headroom FIRST without unlinking non-expired intervals (#15).
                let Some(metric_victims) = self.plan_metric_headroom_locked(
                    current_ms,
                    &path,
                    interval_end_ms,
                    workspace_bytes,
                    Some(&dir),
                ) else {
                    let n = bucket_accepted.len() as u64;
                    self.metrics_dropped
                        .fetch_add(n + local_rejected, Ordering::Relaxed);
                    outcome.rejected += local_rejected;
                    outcome.storage_failed += n;
                    outcome.set_error("signals.metrics.max_bytes cap exceeded");
                    break;
                };

                // Acquire global disk reservation BEFORE unlinking non-expired metric intervals
                // or creating `job.json` (#1, #11, #14, #15).
                let have_global_res = pre_reservation
                    .as_ref()
                    .is_some_and(|r| r.bytes >= workspace_bytes);
                if !have_global_res {
                    if let Some(guard) = self.try_reserve_disk_fast(workspace_bytes) {
                        pre_reservation = Some(guard);
                    } else if retries < 2 {
                        drop(pre_reservation.take());
                        drop(state); // Release Level 2 BEFORE acquiring Level 1 `evict_lock` (#1).
                        let Some(guard) = self.try_reserve_disk_evict(
                            workspace_bytes,
                            Some(&path),
                            Some(interval_end_ms),
                            Some(&dir),
                        ) else {
                            let n = bucket_accepted.len() as u64;
                            self.metrics_dropped
                                .fetch_add(n + local_rejected, Ordering::Relaxed);
                            outcome.rejected += local_rejected;
                            outcome.storage_failed += n;
                            outcome.set_error("local storage global_max_bytes cap exceeded");
                            break;
                        };
                        pre_reservation = Some(guard);
                        retries += 1;
                        continue;
                    } else {
                        let n = bucket_accepted.len() as u64;
                        self.metrics_dropped
                            .fetch_add(n + local_rejected, Ordering::Relaxed);
                        outcome.rejected += local_rejected;
                        outcome.storage_failed += n;
                        outcome.set_error("local storage global_max_bytes cap exceeded");
                        break;
                    }
                }

                // Both metric AND global admission succeeded (destination `emitter_lock` already
                // held from before destructive admission). Acquire each victim emitter lock,
                // revalidate, advance watermark, unlink, and confirm actual reclaimed headroom (R7#6, R7#7).
                let commit = CommitGuard::enter(&self.disk_acct);
                let _reclaimed = self.apply_metric_victims_locked(&metric_victims, Some(&dir));
                if !metric_victims.is_empty()
                    && self
                        .estimated_metrics_bytes
                        .load(Ordering::Acquire)
                        .saturating_add(workspace_bytes)
                        > self.metrics_max_bytes
                {
                    drop(commit);
                    let n = bucket_accepted.len() as u64;
                    self.write_errors.fetch_add(1, Ordering::Relaxed);
                    self.metrics_dropped
                        .fetch_add(n + local_rejected, Ordering::Relaxed);
                    outcome.rejected += local_rejected;
                    outcome.storage_failed += n;
                    outcome.set_error(
                        "failed to reclaim enough metric headroom under signals.metrics.max_bytes",
                    );
                    drop(pre_reservation);
                    break;
                }

                let mut extra_job_bytes = 0_u64;
                if !job_exists {
                    if let Err(err) =
                        ensure_otlp_job_record_locked(&dir, &emitter, METRIC_INTERVAL_MS)
                            .map_err(|e| format!("prepare OTLP metric job `{emitter}`: {e}"))
                    {
                        drop(commit);
                        let n = bucket_accepted.len() as u64;
                        self.write_errors.fetch_add(1, Ordering::Relaxed);
                        self.metrics_dropped
                            .fetch_add(n + local_rejected, Ordering::Relaxed);
                        outcome.rejected += local_rejected;
                        outcome.storage_failed += n;
                        outcome.set_error(err);
                        drop(pre_reservation);
                        break;
                    }
                    extra_job_bytes = job_path.metadata().map_or(0, |m| m.len());
                }

                if local_rejected > 0 {
                    self.metrics_dropped
                        .fetch_add(local_rejected, Ordering::Relaxed);
                    outcome.rejected += local_rejected;
                    if let Some(e) = local_error {
                        outcome.set_error(e);
                    }
                }

                match fs_security::atomic_write_private_checked(&path, &encoded) {
                    Ok(fs_security::AtomicWriteOutcome::Synced) => {
                        if new_len >= existing_file_len {
                            self.estimated_metrics_bytes
                                .fetch_add(new_len - existing_file_len, Ordering::AcqRel);
                        } else {
                            saturating_sub_atomic(
                                &self.estimated_metrics_bytes,
                                existing_file_len - new_len,
                            );
                        }
                        commit.commit_replace(new_len, existing_file_len, extra_job_bytes);
                        let n = bucket_accepted.len() as u64;
                        self.metrics_accepted.fetch_add(n, Ordering::Relaxed);
                        outcome.accepted += n;
                        succeeded_for_observer.extend(bucket_accepted);
                    }
                    Ok(fs_security::AtomicWriteOutcome::PublishedUnsynced(_sync_err)) => {
                        if new_len >= existing_file_len {
                            self.estimated_metrics_bytes
                                .fetch_add(new_len - existing_file_len, Ordering::AcqRel);
                        } else {
                            saturating_sub_atomic(
                                &self.estimated_metrics_bytes,
                                existing_file_len - new_len,
                            );
                        }
                        commit.commit_replace(new_len, existing_file_len, extra_job_bytes);
                        self.write_errors.fetch_add(1, Ordering::Relaxed);
                        let n = bucket_accepted.len() as u64;
                        self.metrics_accepted.fetch_add(n, Ordering::Relaxed);
                        outcome.accepted += n;
                        succeeded_for_observer.extend(bucket_accepted);
                    }
                    Err(err) => {
                        if extra_job_bytes > 0 {
                            commit.commit_add(extra_job_bytes);
                        } else {
                            drop(commit);
                        }
                        let n = bucket_accepted.len() as u64;
                        self.write_errors.fetch_add(1, Ordering::Relaxed);
                        self.metrics_dropped.fetch_add(n, Ordering::Relaxed);
                        outcome.storage_failed += n;
                        outcome.set_error(format!(
                            "write metric interval `{}`: {err}",
                            path.display()
                        ));
                    }
                }
                drop(pre_reservation);
                break;
            }
            drop(emitter_lock);
        }

        if let Some(obs) = &self.observer
            && !self.observer_closed.load(Ordering::Acquire)
        {
            let _gate = self
                .observer_gate
                .read()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if !self.observer_closed.load(Ordering::Acquire) {
                for pt in &succeeded_for_observer {
                    obs.on_metric(pt);
                }
            }
        }
        outcome
    }

    /// Prune already-expired OTLP metric intervals and PLAN (without unlinking!) which
    /// strictly older (`end_ms < incoming_end_ms`) intervals would free enough room for
    /// `workspace_bytes`. Returns `None` without unlinking any non-expired interval if
    /// eligible victims cannot cover the shortfall (#15, #21).
    fn emitter_inproc_lock(&self, emitter: &str) -> Arc<Mutex<()>> {
        let mut map = self
            .metric_emitter_locks
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        Arc::clone(
            map.entry(emitter.to_owned())
                .or_insert_with(|| Arc::new(Mutex::new(()))),
        )
    }

    fn read_metrics_pruned_watermark(&self) -> Option<u64> {
        let wm_path = self.data_dir.join("metrics").join(METRICS_PRUNED_FILE);
        let bytes = fs_security::read_private_file(&wm_path).ok()?;
        let val: Value = serde_json::from_slice(&bytes).ok()?;
        val.get("pruned_until_ms").and_then(Value::as_u64)
    }

    /// Durably advance `metrics/pruned_metrics.json` BEFORE unlinking any age- or size-evicted
    /// metric interval. Returns `Err` if publication fails so the caller MUST stop deletion (R7#7).
    fn record_metrics_pruned_watermark(&self, evicted_end_ms: u64) -> Result<(), String> {
        let metrics_root = self.data_dir.join("metrics");
        ensure_private_dir(&metrics_root)?;
        let current = self.read_metrics_pruned_watermark().unwrap_or(0);
        let next = current.max(evicted_end_ms);
        if next == current && current > 0 {
            return Ok(());
        }
        let wm_path = metrics_root.join(METRICS_PRUNED_FILE);
        let bytes = serde_json::to_vec(&serde_json::json!({
            "pruned_until_ms": next,
        }))
        .map_err(|e| format!("serialize metrics pruned watermark: {e}"))?;
        fs_security::atomic_write_private(&wm_path, &bytes)
            .map_err(|e| format!("write metrics pruned watermark: {e}"))
    }

    fn record_metric_loss(
        &self,
        dropped_buckets: &[(String, u64)],
        overflow_range: Option<(u64, u64)>,
    ) {
        let _guard = self
            .metrics_state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let metrics_root = self.data_dir.join("metrics");
        let mut ledger = read_metric_loss_ledger(&metrics_root)
            .ok()
            .flatten()
            .unwrap_or_default();
        for (emitter, k) in dropped_buckets {
            ledger.record_bucket(emitter, *k, METRIC_INTERVAL_MS);
        }
        if let Some((from_ms, to_ms)) = overflow_range {
            ledger.record_range(from_ms, to_ms);
        }
        if write_metric_loss_ledger(&metrics_root, &ledger).is_err() {
            self.write_errors.fetch_add(1, Ordering::Relaxed);
        }
    }

    fn metric_loss_affects(&self, emitter: &str, k: u64, start_ms: u64, end_ms: u64) -> bool {
        let metrics_root = self.data_dir.join("metrics");
        match read_metric_loss_ledger(&metrics_root) {
            Ok(Some(ledger)) => ledger.affects(emitter, k, start_ms, end_ms),
            Ok(None) => false,
            Err(_) => true, // Fail closed when loss ledger is unreadable
        }
    }

    /// Acquire the victim emitter's `owner.lock` (unless already held by `locked_dest_dir`),
    /// revalidate the OTLP job and regular-file size under that lock, durably advance
    /// `pruned_metrics.json` BEFORE unlinking, and return verified reclaimed bytes (R7#6, R7#7).
    fn unlink_metric_victim(
        &self,
        end_ms: u64,
        path: &Path,
        locked_dest_dir: Option<&Path>,
    ) -> Option<u64> {
        let victim_dir = path.parent()?;
        let victim_emitter = victim_dir.file_name()?.to_str()?;
        let _victim_lock = if locked_dest_dir == Some(victim_dir) {
            None
        } else {
            Some(lock_metrics_emitter(victim_dir).ok()?)
        };
        if validate_otlp_job_record(victim_dir, victim_emitter, METRIC_INTERVAL_MS).ok()
            != Some(true)
        {
            return None;
        }
        let meta = fs::symlink_metadata(path).ok()?;
        if meta.file_type().is_symlink() || !meta.is_file() {
            return None;
        }
        let actual_len = meta.len();
        // Publish durable watermark BEFORE unlinking; abort deletion if publication fails (R7#7).
        self.record_metrics_pruned_watermark(end_ms).ok()?;
        fs::remove_file(path).ok()?;
        let _ = fs_security::sync_dir(victim_dir);
        Some(actual_len)
    }

    fn plan_metric_headroom_locked(
        &self,
        now_ms: u64,
        protected_path: &Path,
        incoming_end_ms: u64,
        workspace_bytes: u64,
        locked_dest_dir: Option<&Path>,
    ) -> Option<Vec<(u64, PathBuf, u64)>> {
        let cutoff_ms = now_ms.saturating_sub(self.metrics_max_age_ms);
        let mut files = list_otlp_metric_interval_files(&self.data_dir.join("metrics"));
        files.sort_by_key(|(end_ms, _, _)| *end_ms);

        let mut remaining = Vec::with_capacity(files.len());
        let mut total_bytes = 0_u64;
        for (end_ms, path, len) in files {
            if path != protected_path
                && end_ms < cutoff_ms
                && let Some(actual_len) = self.unlink_metric_victim(end_ms, &path, locked_dest_dir)
            {
                self.subtract_total_bytes(actual_len);
                continue;
            }
            total_bytes = total_bytes.saturating_add(len);
            remaining.push((end_ms, path, len));
        }
        self.estimated_metrics_bytes
            .store(total_bytes, Ordering::Release);

        if total_bytes.saturating_add(workspace_bytes) <= self.metrics_max_bytes {
            return Some(Vec::new());
        }
        let target = self.metrics_max_bytes.saturating_sub(workspace_bytes);
        let mut planned_total = total_bytes;
        let mut victims = Vec::new();
        for (end_ms, path, len) in remaining {
            if planned_total <= target {
                break;
            }
            if path == protected_path || end_ms >= incoming_end_ms {
                continue;
            }
            // Only plan victims whose emitter lock is available right now (R7#6).
            let Some(vdir) = path.parent() else {
                continue;
            };
            if locked_dest_dir != Some(vdir) && lock_metrics_emitter(vdir).is_err() {
                continue;
            }
            planned_total = planned_total.saturating_sub(len);
            victims.push((end_ms, path, len));
        }
        (planned_total.saturating_add(workspace_bytes) <= self.metrics_max_bytes).then_some(victims)
    }

    fn apply_metric_victims_locked(
        &self,
        victims: &[(u64, PathBuf, u64)],
        locked_dest_dir: Option<&Path>,
    ) -> u64 {
        let mut reclaimed = 0_u64;
        for (end_ms, path, _planned_len) in victims {
            if let Some(actual_len) = self.unlink_metric_victim(*end_ms, path, locked_dest_dir) {
                saturating_sub_atomic(&self.estimated_metrics_bytes, actual_len);
                self.subtract_total_bytes(actual_len);
                reclaimed = reclaimed.saturating_add(actual_len);
            }
        }
        reclaimed
    }

    /// Flush all open log and trace writers to disk (used in tests and graceful shutdown).
    pub fn flush_all(&self) {
        if let Ok(guard) = self.log_streams.lock() {
            for writer in guard.open.values() {
                writer.flush();
            }
        }
        if let Ok(guard) = self.trace_streams.lock() {
            for writer in guard.open.values() {
                writer.flush();
            }
        }
    }

    /// Enforce OTLP metric retention and `storage.global_max_bytes` using exact generation-checked,
    /// owner-coordinated eviction across both open and unopened streams on disk.
    pub fn enforce_global_cap(&self) -> bool {
        let _evict_guard = self
            .evict_lock
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let reserved = self.reserved_bytes.load(Ordering::Acquire);
        let target = self.global_max_bytes.saturating_sub(reserved);
        self.enforce_global_cap_locked(target, None, None, None)
    }

    /// Evict down to `target_bytes` under `evict_lock` (Level 1), obeying `max_metric_evict_end_ms`
    /// so backfills never evict newer metric intervals (#11), reclaiming both open active files
    /// and unopened raw files (#12), and reconciling disk totals atomically with `disk_acct` (#7).
    fn enforce_global_cap_locked(
        &self,
        target_bytes: u64,
        protected_metric: Option<&Path>,
        max_metric_evict_end_ms: Option<u64>,
        locked_dest_dir: Option<&Path>,
    ) -> bool {
        let now_ms = now_epoch_ms();
        self.last_cap_check_ms.store(now_ms, Ordering::Relaxed);

        // Step 1a: prune strictly expired (`end_ms < cutoff_ms`) OTLP metric intervals first
        // (always safe, never touches non-expired data, R7#5, R7#7).
        self.prune_expired_metrics_only(now_ms, protected_metric, locked_dest_dir);

        // Step 2: pre-flight check for age-bounded backfills BEFORE ANY non-expired deletion
        // (including non-expired metric size retention, R7#5).
        let mut total = dir_bytes(&self.data_dir);
        let mut excluded: HashSet<PathBuf> = HashSet::new();
        let mut rotated_dirs: HashSet<PathBuf> = HashSet::new();
        if let Some(p) = protected_metric {
            excluded.insert(p.to_path_buf());
        }

        let skip_eviction = if max_metric_evict_end_ms.is_some() && total > target_bytes {
            let reclaimable = self.estimate_eligible_reclaimable_bytes(
                protected_metric,
                max_metric_evict_end_ms,
                locked_dest_dir,
            );
            total.saturating_sub(reclaimable) > target_bytes
        } else {
            false
        };

        // Step 1b: non-expired metric size-cap pruning runs only when not aborting an infeasible
        // age-bounded backfill (R7#5).
        if !skip_eviction {
            let freed_m = self.prune_metrics_size_cap(
                protected_metric,
                max_metric_evict_end_ms,
                locked_dest_dir,
            );
            if freed_m > 0 {
                total = total.saturating_sub(freed_m);
            }
        }

        while !skip_eviction && total > target_bytes {
            let mut victim: Option<EvictVictim> = None;

            let mut open_log_slugs = HashSet::new();
            if let Ok(guard) = self.log_streams.lock() {
                for (slug, w) in &guard.open {
                    open_log_slugs.insert(slug.clone());
                    let sdir = w.dir().to_path_buf();
                    if excluded.contains(&sdir) {
                        continue;
                    }
                    if let Some((max_ts, _, filename)) = w.oldest_evictable_segment()
                        && victim.as_ref().is_none_or(|v| max_ts < v.ts_ms())
                    {
                        victim = Some(EvictVictim::OpenLog(max_ts, slug.clone(), sdir, filename));
                    }
                }
            }
            for dir in list_subdir_paths(&self.data_dir.join("logs")) {
                if excluded.contains(&dir) {
                    continue;
                }
                if let Some(name) = dir.file_name().and_then(|n| n.to_str())
                    && !open_log_slugs.contains(name)
                    && let Ok(Some((max_ts, _, filename))) = oldest_evictable_segment_dir(&dir)
                    && victim.as_ref().is_none_or(|v| max_ts < v.ts_ms())
                {
                    victim = Some(EvictVictim::UnopenedStream(max_ts, dir, filename));
                }
            }

            let mut open_trace_slugs = HashSet::new();
            if let Ok(guard) = self.trace_streams.lock() {
                for (slug, w) in &guard.open {
                    open_trace_slugs.insert(slug.clone());
                    let sdir = w.dir().to_path_buf();
                    if excluded.contains(&sdir) {
                        continue;
                    }
                    if let Some((max_ts, _, filename)) = w.oldest_evictable_segment()
                        && victim.as_ref().is_none_or(|v| max_ts < v.ts_ms())
                    {
                        victim = Some(EvictVictim::OpenTrace(max_ts, slug.clone(), sdir, filename));
                    }
                }
            }
            for dir in list_subdir_paths(&self.data_dir.join("traces")) {
                if excluded.contains(&dir) {
                    continue;
                }
                if let Some(name) = dir.file_name().and_then(|n| n.to_str())
                    && !open_trace_slugs.contains(name)
                    && let Ok(Some((max_ts, _, filename))) = oldest_evictable_segment_dir(&dir)
                    && victim.as_ref().is_none_or(|v| max_ts < v.ts_ms())
                {
                    victim = Some(EvictVictim::UnopenedStream(max_ts, dir, filename));
                }
            }

            // OTLP-owned metric interval files only (respecting backfill age cap, #11).
            let metric_candidate = {
                let _guard = self
                    .metrics_state
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                oldest_otlp_metric_interval_file_excluding(
                    &self.data_dir.join("metrics"),
                    &excluded,
                    max_metric_evict_end_ms,
                )
            };
            if let Some((t, path, sz)) = metric_candidate
                && victim.as_ref().is_none_or(|v| t < v.ts_ms())
            {
                victim = Some(EvictVictim::Metric(t, path, sz));
            }

            let Some(chosen) = victim else {
                // No finalized segment or metric interval left: try force-rotating open active
                // streams (skipping empty ones), then reclaim raw files in unopened streams (#11, #12).
                if self.try_force_rotate_open_streams(&excluded, &mut rotated_dirs)
                    || self.try_evict_unopened_raw_stream(
                        &open_log_slugs,
                        &open_trace_slugs,
                        &mut excluded,
                    )
                {
                    total = dir_bytes(&self.data_dir);
                    continue;
                }
                break;
            };
            let candidate_key = chosen.key_path().to_path_buf();

            let freed = match chosen {
                EvictVictim::OpenLog(_, slug, _, filename) => self
                    .log_streams
                    .lock()
                    .ok()
                    .and_then(|g| {
                        g.open
                            .get(&slug)
                            .and_then(|w| w.evict_segment_if_oldest(&filename).ok())
                    })
                    .unwrap_or(0),
                EvictVictim::OpenTrace(_, slug, _, filename) => self
                    .trace_streams
                    .lock()
                    .ok()
                    .and_then(|g| {
                        g.open
                            .get(&slug)
                            .and_then(|w| w.evict_segment_if_oldest(&filename).ok())
                    })
                    .unwrap_or(0),
                EvictVictim::UnopenedStream(_, dir, filename) => {
                    evict_oldest_segment_locked(&dir, &filename).unwrap_or(0)
                }
                EvictVictim::Metric(end_ms, path, _sz) => {
                    let _guard = self
                        .metrics_state
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner);
                    if let Some(actual_len) =
                        self.unlink_metric_victim(end_ms, &path, locked_dest_dir)
                    {
                        saturating_sub_atomic(&self.estimated_metrics_bytes, actual_len);
                        actual_len
                    } else {
                        0
                    }
                }
            };

            if freed == 0 {
                excluded.insert(candidate_key);
                total = dir_bytes(&self.data_dir);
            } else {
                self.subtract_total_bytes(freed);
                total = total.saturating_sub(freed);
            }
        }

        // Atomic generation + in-flight reconciliation with CommitGuard (#7, #10, R7#11).
        // Only overwrite `disk_acct.total_bytes` from a quiescent directory scan; if all
        // attempts overlapped an in-flight commit, retain the delta-adjusted total (avoiding
        // double-counting the overlapping commit) and flag `needs_reconcile` for a fresh scan.
        let mut effective_total = 0_u64;
        for attempt in 0..3_u8 {
            let (gen_before, in_flight_before) = {
                let g = self
                    .disk_acct
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                (g.write_gen, g.in_flight_commits)
            };
            let final_total = dir_bytes(&self.data_dir);
            let mut g = self
                .disk_acct
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if in_flight_before == 0 && g.in_flight_commits == 0 && g.write_gen == gen_before {
                g.total_bytes = final_total;
                g.needs_reconcile = false;
                effective_total = g.total_bytes;
                break;
            }
            if attempt == 2 {
                g.needs_reconcile = true;
                effective_total = g.total_bytes;
            } else {
                drop(g);
                std::thread::yield_now();
            }
        }
        let within_global = effective_total <= self.global_max_bytes;
        self.global_cap_exceeded
            .store(!within_global, Ordering::Release);
        effective_total <= target_bytes
    }

    fn list_stream_dirs(root: &Path) -> Vec<PathBuf> {
        let Ok(entries) = fs::read_dir(root) else {
            return Vec::new();
        };
        entries
            .flatten()
            .filter(|e| e.file_type().ok().is_some_and(|ft| ft.is_dir()))
            .map(|e| e.path())
            .collect()
    }

    /// Count ONLY genuinely evictable, lockable victims (segments + valid non-corrupt raw files
    /// in owned or lockable streams + eligible lockable OTLP metric intervals), excluding policy
    /// files, locks, quarantined/corrupt files, and busy streams (R7#5).
    fn estimate_eligible_reclaimable_bytes(
        &self,
        protected_metric: Option<&Path>,
        max_metric_evict_end_ms: Option<u64>,
        locked_dest_dir: Option<&Path>,
    ) -> u64 {
        let mut reclaimable = 0_u64;
        let mut open_log_dirs = HashSet::new();
        if let Ok(guard) = self.log_streams.lock() {
            for w in guard.open.values() {
                let d = w.dir().to_path_buf();
                reclaimable = reclaimable.saturating_add(reclaimable_stream_bytes(&d, false));
                open_log_dirs.insert(d);
            }
        }
        for sdir in Self::list_stream_dirs(&self.data_dir.join("logs")) {
            if !open_log_dirs.contains(&sdir) {
                reclaimable = reclaimable.saturating_add(reclaimable_stream_bytes(&sdir, true));
            }
        }

        let mut open_trace_dirs = HashSet::new();
        if let Ok(guard) = self.trace_streams.lock() {
            for w in guard.open.values() {
                let d = w.dir().to_path_buf();
                reclaimable = reclaimable.saturating_add(reclaimable_stream_bytes(&d, false));
                open_trace_dirs.insert(d);
            }
        }
        for sdir in Self::list_stream_dirs(&self.data_dir.join("traces")) {
            if !open_trace_dirs.contains(&sdir) {
                reclaimable = reclaimable.saturating_add(reclaimable_stream_bytes(&sdir, true));
            }
        }

        let _guard = self
            .metrics_state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let mut emitter_lockable: HashMap<PathBuf, bool> = HashMap::new();
        for (end_ms, path, len) in list_otlp_metric_interval_files(&self.data_dir.join("metrics")) {
            if protected_metric.is_some_and(|p| p == path) {
                continue;
            }
            if max_metric_evict_end_ms.is_some_and(|cap| end_ms >= cap) {
                continue;
            }
            let Some(edir) = path.parent() else {
                continue;
            };
            let lockable = *emitter_lockable
                .entry(edir.to_path_buf())
                .or_insert_with(|| {
                    locked_dest_dir == Some(edir) || lock_metrics_emitter(edir).is_ok()
                });
            if lockable {
                reclaimable = reclaimable.saturating_add(len);
            }
        }
        reclaimable
    }

    /// Seal and compress (or directly reclaim if compression cannot fit) open active log/trace
    /// files, continuing past streams with no active bytes (#11, #12, #13).
    fn try_force_rotate_open_streams(
        &self,
        excluded: &HashSet<PathBuf>,
        rotated_dirs: &mut HashSet<PathBuf>,
    ) -> bool {
        let mut candidates: Vec<(u64, bool, String, PathBuf)> = Vec::new();
        if let Ok(guard) = self.log_streams.lock() {
            for (slug, w) in &guard.open {
                let sdir = w.dir().to_path_buf();
                if excluded.contains(&sdir) || rotated_dirs.contains(&sdir) {
                    continue;
                }
                let sz = dir_bytes(&sdir);
                if sz > 0 {
                    candidates.push((sz, true, slug.clone(), sdir));
                }
            }
        }
        if let Ok(guard) = self.trace_streams.lock() {
            for (slug, w) in &guard.open {
                let sdir = w.dir().to_path_buf();
                if excluded.contains(&sdir) || rotated_dirs.contains(&sdir) {
                    continue;
                }
                let sz = dir_bytes(&sdir);
                if sz > 0 {
                    candidates.push((sz, false, slug.clone(), sdir));
                }
            }
        }
        candidates.sort_by_key(|b| std::cmp::Reverse(b.0));
        for (_, is_log, slug, sdir) in candidates {
            rotated_dirs.insert(sdir);
            let rotated = if is_log {
                self.log_streams
                    .lock()
                    .ok()
                    .and_then(|g| {
                        g.open.get(&slug).map(|w| {
                            w.force_rotate_and_compress()
                                || w.evict_oldest_sealed_raw().is_ok_and(|n| n > 0)
                        })
                    })
                    .unwrap_or(false)
            } else {
                self.trace_streams
                    .lock()
                    .ok()
                    .and_then(|g| {
                        g.open.get(&slug).map(|w| {
                            w.force_rotate_and_compress()
                                || w.evict_oldest_sealed_raw().is_ok_and(|n| n > 0)
                        })
                    })
                    .unwrap_or(false)
            };
            if rotated {
                return true;
            }
        }
        false
    }

    /// Reclaim raw `active-*.jsonl` files in unopened log/trace directories under `owner.lock`
    /// so startup disk pressure or cap reductions never strand raw files and block ingestion (#12).
    fn try_evict_unopened_raw_stream(
        &self,
        open_log_slugs: &HashSet<String>,
        open_trace_slugs: &HashSet<String>,
        excluded: &mut HashSet<PathBuf>,
    ) -> bool {
        loop {
            let mut best: Option<(u64, PathBuf, String)> = None;
            for (sub, open_slugs) in [("logs", open_log_slugs), ("traces", open_trace_slugs)] {
                for dir in list_subdir_paths(&self.data_dir.join(sub)) {
                    if excluded.contains(&dir) {
                        continue;
                    }
                    if let Some(name) = dir.file_name().and_then(|n| n.to_str())
                        && !open_slugs.contains(name)
                        && let Ok(Some((eff_ts, _, filename))) =
                            oldest_evictable_raw_dir(&dir, true)
                        && best.as_ref().is_none_or(|(t, ..)| eff_ts < *t)
                    {
                        best = Some((eff_ts, dir, filename));
                    }
                }
            }
            let Some((_, dir, filename)) = best else {
                return false;
            };
            match evict_oldest_raw_locked(&dir, &filename) {
                Ok(_) => return true,
                Err(_) => {
                    excluded.insert(dir);
                }
            }
        }
    }

    /// Prune ONLY strictly expired (`end_ms < cutoff_ms`) OTLP metric intervals, acquiring
    /// each victim emitter's lock and durably advancing `pruned_metrics.json` BEFORE unlink (R7#6, R7#7).
    fn prune_expired_metrics_only(
        &self,
        now_ms: u64,
        protected_metric: Option<&Path>,
        locked_dest_dir: Option<&Path>,
    ) {
        let _guard = self
            .metrics_state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let cutoff_ms = now_ms.saturating_sub(self.metrics_max_age_ms);
        let mut files = list_otlp_metric_interval_files(&self.data_dir.join("metrics"));
        files.sort_by_key(|(end_ms, _, _)| *end_ms);

        let mut total_bytes = 0_u64;
        for (end_ms, path, len) in files {
            if protected_metric.is_some_and(|p| p == path) {
                total_bytes = total_bytes.saturating_add(len);
                continue;
            }
            if end_ms < cutoff_ms {
                if let Some(actual_len) = self.unlink_metric_victim(end_ms, &path, locked_dest_dir)
                {
                    self.subtract_total_bytes(actual_len);
                } else {
                    total_bytes = total_bytes.saturating_add(len);
                }
            } else {
                total_bytes = total_bytes.saturating_add(len);
            }
        }
        self.estimated_metrics_bytes
            .store(total_bytes, Ordering::Release);
    }

    /// Enforce `signals.metrics.max_bytes` on non-expired OTLP metric intervals, acquiring
    /// each victim emitter's lock and durably advancing `pruned_metrics.json` BEFORE unlink (R7#5, R7#6, R7#7).
    fn prune_metrics_size_cap(
        &self,
        protected_metric: Option<&Path>,
        max_metric_evict_end_ms: Option<u64>,
        locked_dest_dir: Option<&Path>,
    ) -> u64 {
        let _guard = self
            .metrics_state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let mut files = list_otlp_metric_interval_files(&self.data_dir.join("metrics"));
        files.sort_by_key(|(end_ms, _, _)| *end_ms);

        let mut total_bytes: u64 = files.iter().map(|(_, _, l)| *l).sum();
        let mut freed_total = 0_u64;
        for (end_ms, path, len) in files {
            if total_bytes <= self.metrics_max_bytes {
                break;
            }
            if protected_metric.is_some_and(|p| p == path) {
                continue;
            }
            if max_metric_evict_end_ms.is_some_and(|cap| end_ms >= cap) {
                continue;
            }
            if let Some(actual_len) = self.unlink_metric_victim(end_ms, &path, locked_dest_dir) {
                total_bytes = total_bytes.saturating_sub(len);
                self.subtract_total_bytes(actual_len);
                freed_total = freed_total.saturating_add(actual_len);
            }
        }
        self.estimated_metrics_bytes
            .store(total_bytes, Ordering::Release);
        freed_total
    }

    #[must_use]
    pub fn health(&self) -> HealthResponse {
        HealthResponse {
            status: "ok".into(),
            version: env!("CARGO_PKG_VERSION").into(),
            uptime_seconds: self.uptime_seconds(),
        }
    }

    #[must_use]
    pub fn stats(&self) -> StatsResponse {
        let mut streams = 0_usize;
        let mut writer_errors = self.write_errors.load(Ordering::Relaxed);
        if let Ok(guard) = self.log_streams.lock() {
            streams += guard.known.len() + usize::from(guard.open.contains_key("_other"));
            for w in guard.open.values() {
                writer_errors += w.stats().dropped_write_error.load(Ordering::Relaxed);
            }
        }
        if let Ok(guard) = self.trace_streams.lock() {
            streams += guard.known.len() + usize::from(guard.open.contains_key("_other"));
            for w in guard.open.values() {
                writer_errors += w.stats().dropped_write_error.load(Ordering::Relaxed);
            }
        }
        let total_bytes = dir_bytes(&self.data_dir);
        let oldest = oldest_record_ms_in_dir(&self.data_dir);
        let now_ms = now_epoch_ms();
        let retention_hours = oldest.map(|o| now_ms.saturating_sub(o) as f64 / 3_600_000.0);

        StatsResponse {
            uptime_seconds: self.uptime_seconds(),
            ingest: IngestStats {
                logs_accepted: self.logs_accepted.load(Ordering::Relaxed),
                logs_dropped: self.logs_dropped.load(Ordering::Relaxed),
                metrics_accepted: self.metrics_accepted.load(Ordering::Relaxed),
                metrics_dropped: self.metrics_dropped.load(Ordering::Relaxed),
                traces_accepted: self.traces_accepted.load(Ordering::Relaxed),
                traces_dropped_by_policy: self.traces_dropped_by_policy.load(Ordering::Relaxed),
                traces_dropped_overflow: self.traces_dropped_overflow.load(Ordering::Relaxed),
            },
            storage: StorageStats {
                streams,
                total_bytes,
                oldest_record_unix_ms: oldest,
                actual_retention_hours: retention_hours,
                write_errors: writer_errors,
            },
            remote_sinks: self
                .observer
                .as_ref()
                .map_or_else(Vec::new, |o| o.sink_stats()),
        }
    }

    fn stream_dir_for(&self, kind: &str, slug: &str) -> PathBuf {
        self.data_dir.join(kind).join(slug)
    }

    fn write_batch_to_pool(
        &self,
        pool_mutex: &Mutex<StreamPool>,
        kind: &str,
        slug: &str,
        policy: &Policy,
        items: &[(Arc<Definition>, LogRecord)],
    ) -> Result<(PathBuf, Vec<WriteOutcome>, u64), ()> {
        let mut pool = pool_mutex
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if pool.closed {
            return Err(());
        }
        // Enforce `storage.max_streams` against persisted + opened stream identities (#16).
        let key = if pool.known.contains(slug) || pool.known.len() < self.max_streams {
            pool.known.insert(slug.to_owned());
            slug.to_owned()
        } else {
            "_other".to_owned()
        };
        if !pool.open.contains_key(&key) {
            let dir = self.stream_dir_for(kind, &key);
            if ensure_private_dir(&dir).is_err() {
                self.write_errors.fetch_add(1, Ordering::Relaxed);
                return Err(());
            }
            let opts = WriterOptions {
                flush_interval: Duration::from_secs(1),
                maintain_interval: Duration::from_mins(1),
                ..WriterOptions::default()
            };
            if let Ok(w) = open_writer(&dir, policy, &opts) {
                pool.open.insert(key.clone(), w);
            } else {
                self.write_errors.fetch_add(1, Ordering::Relaxed);
                return Err(());
            }
        }
        let Some(writer) = pool.open.get(&key) else {
            return Err(());
        };
        let stream_dir = writer.dir().to_path_buf();
        let (outcomes, written_bytes) = if key == "_other"
            && let Some(hex) = slug.strip_prefix("_enc-redacted-")
        {
            let service_id = format!("redacted-{hex}");
            let tagged: Vec<(Arc<Definition>, LogRecord)> = items
                .iter()
                .map(|(d, r)| {
                    let mut rec = r.clone();
                    rec.clio_service_id = Some(service_id.clone());
                    (Arc::clone(d), rec)
                })
                .collect();
            writer.write_batch_sync(&tagged)
        } else {
            // Ensure writer-owned selector is never carried over from non-overflow paths.
            if items.iter().any(|(_, r)| r.clio_service_id.is_some()) {
                let cleaned: Vec<(Arc<Definition>, LogRecord)> = items
                    .iter()
                    .map(|(d, r)| {
                        let mut rec = r.clone();
                        rec.clio_service_id = None;
                        (Arc::clone(d), rec)
                    })
                    .collect();
                writer.write_batch_sync(&cleaned)
            } else {
                writer.write_batch_sync(items)
            }
        };
        Ok((stream_dir, outcomes, written_bytes))
    }
}

enum EvictVictim {
    OpenLog(u64, String, PathBuf, String),
    OpenTrace(u64, String, PathBuf, String),
    UnopenedStream(u64, PathBuf, String),
    Metric(u64, PathBuf, u64),
}

impl EvictVictim {
    const fn ts_ms(&self) -> u64 {
        match self {
            Self::OpenLog(t, _, _, _)
            | Self::OpenTrace(t, _, _, _)
            | Self::UnopenedStream(t, _, _)
            | Self::Metric(t, _, _) => *t,
        }
    }

    fn key_path(&self) -> &Path {
        match self {
            Self::OpenLog(_, _, p, _)
            | Self::OpenTrace(_, _, p, _)
            | Self::UnopenedStream(_, p, _)
            | Self::Metric(_, p, _) => p,
        }
    }
}

fn saturating_sub_atomic(atom: &AtomicU64, delta: u64) {
    let mut cur = atom.load(Ordering::Acquire);
    loop {
        let next = cur.saturating_sub(delta);
        match atom.compare_exchange_weak(cur, next, Ordering::AcqRel, Ordering::Acquire) {
            Ok(_) => break,
            Err(actual) => cur = actual,
        }
    }
}

struct BoundedByteCounter {
    len: usize,
    cap: usize,
    overflowed: bool,
}

impl Write for BoundedByteCounter {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        let Some(next) = self.len.checked_add(buf.len()) else {
            self.overflowed = true;
            return Err(std::io::Error::new(
                std::io::ErrorKind::WriteZero,
                "record exceeds max_record_bytes",
            ));
        };
        if next > self.cap {
            self.overflowed = true;
            return Err(std::io::Error::new(
                std::io::ErrorKind::WriteZero,
                "record exceeds max_record_bytes",
            ));
        }
        self.len = next;
        Ok(buf.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// Exact serialized NDJSON disk byte length for a `Definition` line (#8).
fn exact_def_disk_bytes(def: &Definition) -> u64 {
    def.to_line(u32::MAX).len() as u64 + 1
}

/// Validate and compute exact serialized NDJSON disk bytes for a `LogRecord` (including
/// `,"res":<u32>\n` overhead) without allocating or touching disk caps (#8, #10).
fn exact_record_disk_bytes(rec: &LogRecord, max_record_bytes: usize) -> Result<u64, WriteOutcome> {
    let mut counter = BoundedByteCounter {
        len: 0,
        cap: max_record_bytes,
        overflowed: false,
    };
    if serde_json::to_writer(&mut counter, rec).is_err() {
        return Err(if counter.overflowed {
            WriteOutcome::TooLarge
        } else {
            WriteOutcome::Invalid
        });
    }
    // Account for `,"res":4294967295\n` added by `StreamCore` when appending.
    Ok(counter.len as u64 + 20)
}

/// (name, kind, canonical attributes JSON, canonical `stream_meta` JSON, histogram `zero_threshold` bits)
type SeriesMergeKey = (String, &'static str, String, String, u64);

fn series_merge_key(dp: &DataPoint) -> SeriesMergeKey {
    let (kind, thresh) = match &dp.value {
        PointValue::Sum(_) => ("sum", 0),
        PointValue::Gauge(_) => ("gauge", 0),
        PointValue::ExpHistogram(h) => ("exp_histogram", h.zero_threshold.to_bits()),
    };
    let attrs = Value::Object(dp.attributes.clone()).to_string();
    let meta = Value::Object(dp.stream_meta.clone()).to_string();
    (dp.name.clone(), kind, attrs, meta, thresh)
}

fn merge_data_point(
    map: &mut BTreeMap<SeriesMergeKey, DataPoint>,
    key: SeriesMergeKey,
    dp: DataPoint,
) -> Result<(), &'static str> {
    use std::collections::btree_map::Entry;
    match map.entry(key) {
        Entry::Vacant(slot) => {
            slot.insert(dp);
            Ok(())
        }
        Entry::Occupied(mut slot) => {
            let cur = slot.get_mut();
            match (&mut cur.value, dp.value) {
                (PointValue::Gauge(cur_n), PointValue::Gauge(new_n)) => {
                    if dp.time_unix_nano >= cur.time_unix_nano {
                        *cur_n = new_n;
                        cur.time_unix_nano = dp.time_unix_nano;
                    }
                    Ok(())
                }
                (PointValue::Sum(cur_n), PointValue::Sum(new_n)) => {
                    let sum = add_numbers_exact(*cur_n, new_n)?;
                    *cur_n = sum;
                    cur.time_unix_nano = cur.time_unix_nano.max(dp.time_unix_nano);
                    Ok(())
                }
                (PointValue::ExpHistogram(cur_h), PointValue::ExpHistogram(new_h)) => {
                    if !cur_h.merge(&new_h) {
                        return Err("incompatible exponential histogram merge");
                    }
                    cur.time_unix_nano = cur.time_unix_nano.max(dp.time_unix_nano);
                    Ok(())
                }
                _ => Err("conflicting metric point kind"),
            }
        }
    }
}

fn add_numbers_exact(a: Number, b: Number) -> Result<Number, &'static str> {
    if let (Some(ia), None, Some(ib), None) = (a.as_int, a.as_double, b.as_int, b.as_double) {
        return ia
            .checked_add(ib)
            .map(Number::int)
            .ok_or("integer sum overflow");
    }
    if let Some(i) = a.as_int
        && i.unsigned_abs() > MAX_F64_EXACT_INT_ABS
    {
        return Err("cannot mix large integer sum with double without precision loss");
    }
    if let Some(i) = b.as_int
        && i.unsigned_abs() > MAX_F64_EXACT_INT_ABS
    {
        return Err("cannot mix large integer sum with double without precision loss");
    }
    let fa = a
        .as_double
        .or_else(|| a.as_int.map(|i| i as f64))
        .unwrap_or(0.0);
    let fb = b
        .as_double
        .or_else(|| b.as_int.map(|i| i as f64))
        .unwrap_or(0.0);
    let sum = fa + fb;
    if !sum.is_finite() {
        return Err("non-finite floating sum");
    }
    Ok(Number::double(sum))
}

fn open_writer(
    dir: &Path,
    policy: &Policy,
    opts: &WriterOptions,
) -> Result<AsyncLogWriter, FsError> {
    AsyncLogWriter::open(dir, Some(policy.clone()), opts)
}

fn ensure_private_dir(path: &Path) -> Result<(), String> {
    fs_security::ensure_private_dir(path)
        .map_err(|e| format!("prepare storage directory `{}`: {e}", path.display()))
}

fn list_subdir_paths(root: &Path) -> Vec<PathBuf> {
    let Ok(entries) = fs::read_dir(root) else {
        return Vec::new();
    };
    entries
        .flatten()
        .filter(|e| e.file_type().ok().is_some_and(|ft| ft.is_dir()))
        .map(|e| e.path())
        .collect()
}

/// List interval files strictly inside OTLP-owned emitter directories (`otlp-*` with matching
/// `job_hash == OTLP_INGEST_JOB_HASH`), never touching CLI-owned `clio agg --emit-metrics` dirs.
fn list_otlp_metric_interval_files(metrics_root: &Path) -> Vec<(u64, PathBuf, u64)> {
    let mut out = Vec::new();
    let Ok(emitters) = fs::read_dir(metrics_root) else {
        return out;
    };
    for emitter in emitters.flatten() {
        if !emitter.file_type().ok().is_some_and(|ft| ft.is_dir()) {
            continue;
        }
        let Some(ename) = emitter.file_name().to_str().map(ToOwned::to_owned) else {
            continue;
        };
        if !ename.starts_with("otlp-") || !is_otlp_emitter_dir(&emitter.path()) {
            continue;
        }
        let Ok(files) = fs::read_dir(emitter.path()) else {
            continue;
        };
        for file in files.flatten() {
            let name = file.file_name();
            let Some(name_str) = name.to_str() else {
                continue;
            };
            let Some(stem) = name_str.strip_suffix(".json") else {
                continue;
            };
            if stem.len() != 20 {
                continue;
            }
            let Ok(k) = stem.parse::<u64>() else {
                continue;
            };
            let len = file.metadata().map_or(0, |m| m.len());
            let end_ms = (k + 1).saturating_mul(METRIC_INTERVAL_MS);
            out.push((end_ms, file.path(), len));
        }
    }
    out
}

fn oldest_otlp_metric_interval_file_excluding(
    metrics_root: &Path,
    excluded: &HashSet<PathBuf>,
    max_end_ms: Option<u64>,
) -> Option<(u64, PathBuf, u64)> {
    list_otlp_metric_interval_files(metrics_root)
        .into_iter()
        .filter(|(end_ms, p, _)| {
            !excluded.contains(p) && max_end_ms.is_none_or(|cap| *end_ms < cap)
        })
        .min_by_key(|(end_ms, _, _)| *end_ms)
}

fn dir_bytes(path: &Path) -> u64 {
    let Ok(entries) = fs::read_dir(path) else {
        return 0;
    };
    let mut sum = 0_u64;
    for entry in entries.flatten() {
        let Ok(meta) = entry.metadata() else {
            continue;
        };
        if meta.is_dir() {
            sum = sum.saturating_add(dir_bytes(&entry.path()));
        } else {
            sum = sum.saturating_add(meta.len());
        }
    }
    sum
}

fn oldest_record_ms_in_dir(data_dir: &Path) -> Option<u64> {
    let mut oldest: Option<u64> = None;
    for sub in ["logs", "traces"] {
        let Ok(entries) = fs::read_dir(data_dir.join(sub)) else {
            continue;
        };
        for entry in entries.flatten() {
            if entry.path().is_dir()
                && let Ok(st) = clio_fs::stats_dir(entry.path())
                && let Some(o) = st.health.oldest_ts_ms
            {
                oldest = Some(oldest.map_or(o, |cur| cur.min(o)));
            }
        }
    }
    oldest
}

#[cfg(test)]
mod tests {
    use super::*;
    use clio_fs::ensure_otlp_job_record;

    fn test_cfg(dir: &Path) -> ClioConfig {
        ClioConfig {
            machine: "test-node".into(),
            server: crate::config::ServerConfig::default(),
            storage: crate::config::StorageConfig {
                data_dir: dir.to_path_buf(),
                ..crate::config::StorageConfig::default()
            },
            signals: crate::config::SignalsConfig::default(),
            remote: crate::config::RemoteConfig::default(),
        }
    }

    #[test]
    fn sanitize_service_slug_distinguishes_whitespace_and_encodes_disjointly() {
        assert_eq!(sanitize_service_slug("payments"), "payments");
        let padded = sanitize_service_slug(" payments ");
        assert!(padded.starts_with("_enc-"));
        assert_ne!(padded, "payments");
        assert_ne!(
            sanitize_service_slug(" payments"),
            sanitize_service_slug("payments ")
        );
    }

    #[test]
    fn mixed_numeric_merge_handles_i64_extremes_without_overflow() {
        assert!(add_numbers_exact(Number::int(i64::MIN), Number::double(0.5)).is_err());
        assert!(add_numbers_exact(Number::int(i64::MAX), Number::double(0.5)).is_err());
        assert!(add_numbers_exact(Number::double(0.5), Number::int(i64::MIN)).is_err());
        assert!(add_numbers_exact(Number::double(0.5), Number::int(i64::MAX)).is_err());
        assert_eq!(
            add_numbers_exact(Number::int(42), Number::double(0.5)),
            Ok(Number::double(42.5))
        );
    }

    #[test]
    fn sanitize_service_slug_redacts_credential_bearing_names() {
        let slug = sanitize_service_slug("payments Bearer eyJsecretToken123456");
        assert!(slug.starts_with("_enc-redacted-"), "slug={slug}");
        assert!(!slug.contains("eyJsecretToken123456"), "slug={slug}");
        assert!(!slug.contains("Bearer"), "slug={slug}");
        assert!(!slug.contains("payments"), "slug={slug}");
    }

    #[test]
    fn expired_metric_points_are_rejected_without_creating_emitter_dir() {
        let dir = std::env::temp_dir().join(format!("clio-sm-exp-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let mut cfg = test_cfg(&dir);
        cfg.signals.metrics.max_age = "1h".into();
        let mgr = StreamManager::open(&cfg, None).expect("open manager");

        let expired_pt = OtlpMetricPoint {
            service: Arc::from("ancient-svc"),
            stream_fingerprint: Arc::from("fp"),
            stream_identity: Arc::default(),
            name: Arc::from("req.count"),
            unit: Arc::from("1"),
            attributes: BTreeMap::new(),
            start_time_unix_nano: 0,
            time_unix_nano: 1_700_000_000_000_000_000, // years old
            data: OtlpMetricData::Gauge(Number::int(1)),
        };
        let out = mgr.ingest_metrics(vec![expired_pt]);
        assert_eq!(out.accepted, 0);
        assert_eq!(out.rejected, 1);
        assert!(
            !dir.join("metrics/otlp-ancient-svc").exists(),
            "expired interval must not create emitter dir"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn decode_rejects_mark_metric_interval_partial_and_legacy_v1_normalizes() {
        let dir = std::env::temp_dir().join(format!("clio-sm-v1v2-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let cfg = test_cfg(&dir);
        let mgr = StreamManager::open(&cfg, None).expect("open manager");

        let now_ms = now_epoch_ms();
        let k = (now_ms / METRIC_INTERVAL_MS).saturating_sub(1);
        let start_ns = k * METRIC_INTERVAL_MS * 1_000_000;
        let ts_ns = start_ns + 5_000_000_000;

        // Seed a legacy v1 interval file storing `clio.stream` inside `attributes`.
        let emitter_dir = dir.join("metrics/otlp-billing");
        fs_security::ensure_private_dir(&emitter_dir).unwrap();
        ensure_otlp_job_record(&emitter_dir, "otlp-billing", METRIC_INTERVAL_MS).unwrap();
        let mut legacy_attrs = serde_json::Map::new();
        legacy_attrs.insert(
            "clio.stream".into(),
            Value::String("0123456789abcdef".into()),
        );
        legacy_attrs.insert("clio.unit".into(), Value::String("1".into()));
        legacy_attrs.insert("route".into(), Value::String("/pay".into()));
        let legacy = IntervalFile {
            schema: "clio-metric-interval".into(),
            emitter: "otlp-billing".into(),
            job_hash: OTLP_INGEST_JOB_HASH.into(),
            interval_ms: METRIC_INTERVAL_MS,
            k,
            status: IntervalStatus::Complete,
            stale_reason: None,
            coverage: Coverage {
                complete: true,
                unreadable_files: 0,
                retention_gap: false,
                pruned_until_ms: None,
            },
            computed_unix_nano: ts_ns,
            points: vec![DataPoint {
                name: "http.requests".into(),
                attributes: legacy_attrs,
                stream_meta: serde_json::Map::new(),
                start_time_unix_nano: start_ns,
                time_unix_nano: ts_ns,
                value: PointValue::Sum(Number::int(10)),
            }],
        };
        let path = emitter_dir.join(format!("{k:020}.json"));
        fs_security::atomic_write_private(&path, &serde_json::to_vec(&legacy).unwrap()).unwrap();

        // Ingest a v2 delta sum for the exact same series + an attributable decode rejection.
        let pt = OtlpMetricPoint {
            service: Arc::from("billing"),
            stream_fingerprint: Arc::from("0123456789abcdef"),
            stream_identity: Arc::default(),
            name: Arc::from("http.requests"),
            unit: Arc::from("1"),
            attributes: BTreeMap::from([("route".into(), Value::String("/pay".into()))]),
            start_time_unix_nano: start_ns,
            time_unix_nano: ts_ns + 1_000_000_000,
            data: OtlpMetricData::Sum {
                value: Number::int(5),
                temporality: AggregationTemporality::Delta,
                is_monotonic: true,
            },
        };
        let out = mgr.ingest_metrics_with_rejects(vec![pt], vec![(Arc::from("billing"), ts_ns)]);
        assert_eq!(out.accepted, 1);

        let updated: IntervalFile =
            serde_json::from_slice(&fs::read(&path).unwrap()).expect("read updated interval");
        assert_eq!(updated.schema, INTERVAL_SCHEMA_V2);
        assert_eq!(updated.status, IntervalStatus::Partial);
        assert_eq!(
            updated.points.len(),
            1,
            "legacy v1 and v2 must merge into 1 series"
        );
        assert_eq!(updated.points[0].value, PointValue::Sum(Number::int(15)));
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn oversized_log_record_is_rejected_without_evicting_history() {
        let dir = std::env::temp_dir().join(format!("clio-sm-oversize-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let mut cfg = test_cfg(&dir);
        cfg.storage.global_max_bytes = "1 MiB".into();
        let mgr = StreamManager::open(&cfg, None).expect("open manager");

        let def = Arc::new(clio_core::Resource::service("api").definition());
        let good = LogRecord {
            time_unix_nano: Some(now_epoch_ms() * 1_000_000),
            observed_time_unix_nano: None,
            received_unix_nano: now_epoch_ms() * 1_000_000,
            res: None,
            clio_service_id: None,
            severity_number: Some(9),
            severity_text: Some("INFO".into()),
            body: Some(Value::String("important retained log".into())),
            attributes: serde_json::Map::new(),
            dropped_attributes_count: 0,
            flags: 0,
            trace_id: None,
            span_id: None,
            event_name: None,
        };
        assert_eq!(mgr.ingest_logs(vec![(Arc::clone(&def), good)]).accepted, 1);

        let huge = LogRecord {
            time_unix_nano: Some(now_epoch_ms() * 1_000_000),
            observed_time_unix_nano: None,
            received_unix_nano: now_epoch_ms() * 1_000_000,
            res: None,
            clio_service_id: None,
            severity_number: Some(9),
            severity_text: Some("INFO".into()),
            body: Some(Value::String(
                "x".repeat(WriterOptions::default().max_record_bytes + 4096),
            )),
            attributes: serde_json::Map::new(),
            dropped_attributes_count: 0,
            flags: 0,
            trace_id: None,
            span_id: None,
            event_name: None,
        };
        let out = mgr.ingest_logs(vec![(def, huge)]);
        assert_eq!(out.accepted, 0);
        assert_eq!(out.rejected, 1);
        assert_eq!(out.storage_failed, 0);

        mgr.flush_all();
        let (rows, _) =
            clio_fs::query_dir(dir.join("logs/api"), &clio_core::QuerySpec::default()).unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].msg, "important retained log");
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn concurrent_metric_ingestion_and_global_eviction_do_not_deadlock() {
        let dir = std::env::temp_dir().join(format!("clio-sm-lockorder-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let mut cfg = test_cfg(&dir);
        cfg.storage.global_max_bytes = "16 KiB".into();
        cfg.signals.metrics.max_bytes = "16 KiB".into();
        let mgr = Arc::new(StreamManager::open(&cfg, None).expect("open manager"));

        let m1 = Arc::clone(&mgr);
        let m2 = Arc::clone(&mgr);
        let now_ns = now_epoch_ms() * 1_000_000;
        let t1 = std::thread::spawn(move || {
            for i in 0..20_u64 {
                let pt = OtlpMetricPoint {
                    service: Arc::from("svc-a"),
                    stream_fingerprint: Arc::from("fp"),
                    stream_identity: Arc::default(),
                    name: Arc::from(format!("m.{i}")),
                    unit: Arc::from("1"),
                    attributes: BTreeMap::new(),
                    start_time_unix_nano: now_ns,
                    time_unix_nano: now_ns + i * 60_000_000_000,
                    data: OtlpMetricData::Gauge(Number::int(i.cast_signed())),
                };
                let _ = m1.ingest_metrics(vec![pt]);
            }
        });
        let t2 = std::thread::spawn(move || {
            for _ in 0..20 {
                let _ = m2.enforce_global_cap();
            }
        });
        t1.join().expect("metric ingest thread");
        t2.join().expect("eviction thread");
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn metric_future_skew_and_bucket_fanout_are_bounded() {
        let dir = std::env::temp_dir().join(format!(
            "clio-r6-metrics-bounds-{}-{}",
            std::process::id(),
            now_epoch_ms()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        let mut cfg = test_cfg(&dir);
        cfg.storage.global_max_bytes = "64MiB".into();
        cfg.signals.metrics.max_bytes = "10MiB".into();
        cfg.signals.metrics.max_age = "365d".into();
        let mgr = StreamManager::open(&cfg, None).expect("manager");

        let now_ms = now_epoch_ms();
        // 1. Far-future metric point (> 5 min ahead) is rejected without creating files.
        let future_pt = OtlpMetricPoint {
            service: Arc::from("future-svc"),
            stream_fingerprint: Arc::from(""),
            stream_identity: Arc::default(),
            name: Arc::from("req.count"),
            unit: Arc::from("1"),
            attributes: std::collections::BTreeMap::new(),
            start_time_unix_nano: 0,
            time_unix_nano: (now_ms + 3_600_000) * 1_000_000,
            data: OtlpMetricData::Gauge(clio_core::Number::int(1)),
        };
        let out_future = mgr.ingest_metrics(vec![future_pt]);
        assert_eq!(out_future.accepted, 0);
        assert_eq!(out_future.rejected, 1);
        assert!(!dir.join("metrics").join("otlp-future-svc").exists());

        // 2. Request spanning > MAX_METRIC_BUCKETS_PER_REQUEST distinct buckets caps fan-out.
        let mut pts = Vec::new();
        for i in 0..(MAX_METRIC_BUCKETS_PER_REQUEST + 10) {
            let ts_ms = now_ms.saturating_sub((i as u64) * METRIC_INTERVAL_MS);
            pts.push(OtlpMetricPoint {
                service: Arc::from("fanout-svc"),
                stream_fingerprint: Arc::from(""),
                stream_identity: Arc::default(),
                name: Arc::from("req.count"),
                unit: Arc::from("1"),
                attributes: std::collections::BTreeMap::new(),
                start_time_unix_nano: 0,
                time_unix_nano: ts_ms * 1_000_000,
                data: OtlpMetricData::Gauge(clio_core::Number::int(i64::try_from(i).unwrap())),
            });
        }
        let out_fanout = mgr.ingest_metrics(pts);
        assert_eq!(out_fanout.accepted as usize, MAX_METRIC_BUCKETS_PER_REQUEST);
        assert_eq!(out_fanout.rejected, 10);

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn round7_shutdown_orphan_loss_ledger_and_lock_guards() {
        let dir = std::env::temp_dir().join(format!(
            "clio-r7-sm-{}-{}",
            std::process::id(),
            now_epoch_ms()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        let cfg: ClioConfig = toml::from_str(&format!(
            r#"
machine = "test"
[storage]
data_dir = "{}"
global_max_bytes = "512KiB"
[signals.metrics]
max_bytes = "256KiB"
"#,
            dir.display()
        ))
        .expect("cfg");
        let mgr = StreamManager::open(&cfg, None).expect("open");

        let now_ms = now_epoch_ms();
        let k = (now_ms / METRIC_INTERVAL_MS).saturating_sub(2);

        // 1. Orphaned interval file without job.json is preserved (never overwritten, R7#14).
        let orphan_dir = dir.join("metrics").join("otlp-orphan-svc");
        std::fs::create_dir_all(&orphan_dir).unwrap();
        let orphan_path = orphan_dir.join(format!("{k:020}.json"));
        std::fs::write(&orphan_path, br#"{"preserved":"orphan"}"#).unwrap();
        let out_orphan = mgr.ingest_metrics(vec![OtlpMetricPoint {
            service: Arc::from("orphan-svc"),
            stream_fingerprint: Arc::from(""),
            stream_identity: Arc::default(),
            name: Arc::from("cpu"),
            unit: Arc::from("1"),
            attributes: std::collections::BTreeMap::new(),
            start_time_unix_nano: 0,
            time_unix_nano: (k * METRIC_INTERVAL_MS + 1000) * 1_000_000,
            data: OtlpMetricData::Gauge(clio_core::Number::int(7)),
        }]);
        assert_eq!(out_orphan.accepted, 0);
        assert_eq!(out_orphan.storage_failed, 1);
        assert_eq!(
            std::fs::read(&orphan_path).unwrap(),
            br#"{"preserved":"orphan"}"#
        );

        // 2. Complete interval affected by fan-out drop is reported Partial via metrics_loss.json (R7#12).
        let base_k =
            (now_ms / METRIC_INTERVAL_MS).saturating_sub(MAX_METRIC_BUCKETS_PER_REQUEST as u64 + 5);
        let first_out = mgr.ingest_metrics(vec![OtlpMetricPoint {
            service: Arc::from("loss-svc"),
            stream_fingerprint: Arc::from(""),
            stream_identity: Arc::default(),
            name: Arc::from("req"),
            unit: Arc::from("1"),
            attributes: std::collections::BTreeMap::new(),
            start_time_unix_nano: 0,
            time_unix_nano: (base_k * METRIC_INTERVAL_MS + 1000) * 1_000_000,
            data: OtlpMetricData::Gauge(clio_core::Number::int(1)),
        }]);
        assert_eq!(first_out.accepted, 1);
        let mut fanout_pts = Vec::new();
        for i in 0..=(MAX_METRIC_BUCKETS_PER_REQUEST as u64 + 5) {
            let bk = base_k + i;
            fanout_pts.push(OtlpMetricPoint {
                service: Arc::from("loss-svc"),
                stream_fingerprint: Arc::from(""),
                stream_identity: Arc::default(),
                name: Arc::from("req"),
                unit: Arc::from("1"),
                attributes: std::collections::BTreeMap::new(),
                start_time_unix_nano: 0,
                time_unix_nano: (bk * METRIC_INTERVAL_MS + 2000) * 1_000_000,
                data: OtlpMetricData::Gauge(clio_core::Number::int(2)),
            });
        }
        let _ = mgr.ingest_metrics(fanout_pts);
        let report = clio_fs::read_metrics(
            &dir,
            &clio_fs::MetricsQuery {
                emitter: Some("otlp-loss-svc".into()),
                from_ms: base_k * METRIC_INTERVAL_MS,
                to_ms: (base_k + 1) * METRIC_INTERVAL_MS,
                names: Vec::new(),
                combine_emitters: false,
            },
        )
        .expect("read_metrics");
        assert_eq!(
            report.intervals_complete, 0,
            "dropped bucket must not stay Complete"
        );
        assert_eq!(report.intervals_incomplete.len(), 1);
        assert_eq!(
            report.intervals_incomplete[0].status,
            IntervalStatus::Partial
        );

        // 3. close_writers closes pool admission so late log writes cannot reopen writers (R7#21).
        mgr.close_writers();
        let late = mgr.ingest_logs(vec![(
            Arc::new(Definition::service("late-svc")),
            LogRecord {
                received_unix_nano: now_ms * 1_000_000,
                body: Some(Value::String("late".into())),
                ..LogRecord::default()
            },
        )]);
        assert_eq!(late.accepted, 0);
        assert_eq!(late.storage_failed, 1);
        assert!(mgr.log_streams.lock().unwrap().open.is_empty());

        let _ = std::fs::remove_dir_all(&dir);
    }
}
