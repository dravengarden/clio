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
    AsyncLogWriter, Coverage, FsError, IntervalFile, IntervalStatus, OTLP_INGEST_JOB_HASH, Policy,
    WriteOutcome, WriterOptions, ensure_otlp_job_record, evict_oldest_segment_locked,
    is_otlp_emitter_dir, lock_metrics_emitter, now_epoch_ms, oldest_evictable_segment_dir,
};
use clio_otlp::{
    AggregationTemporality, OtlpMetricData, OtlpMetricPoint, OtlpSpan, SpanStatusCode,
    estimate_map_bytes, estimate_value_bytes, service_name_from_def,
};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::fs::{self, File};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

const METRIC_INTERVAL_MS: u64 = 60_000;
const MAX_POINTS_PER_INTERVAL: usize = 2_000;
const MAX_INTERVAL_FILE_BYTES: usize = 4 * 1024 * 1024;
const MAX_METRIC_NAME_BYTES: usize = 256;
const MAX_METRIC_UNIT_BYTES: usize = 64;
const MAX_SERVICE_NAME_BYTES: usize = 128;
const MAX_F64_EXACT_INT_ABS: u64 = 1_u64 << 53;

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

    let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
    for b in raw.as_bytes() {
        hash ^= u64::from(*b);
        hash = hash.wrapping_mul(0x0100_0000_01b3);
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
    log_streams: Mutex<StreamPool>,
    trace_streams: Mutex<StreamPool>,
    metrics_state: Mutex<MetricsState>,
    evict_lock: Mutex<()>,
    _metrics_file_lock: File,
    global_cap_exceeded: AtomicBool,
    estimated_total_bytes: AtomicU64,
    reserved_bytes: AtomicU64,
    estimated_metrics_bytes: AtomicU64,
    last_cap_check_ms: AtomicU64,
    observer: Option<Arc<dyn IngestObserver>>,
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
        let logs_policy = cfg.logs_policy()?;
        let traces_policy = cfg.traces_policy()?;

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
            log_streams: Mutex::new(StreamPool {
                open: BTreeMap::new(),
                known: known_logs,
            }),
            trace_streams: Mutex::new(StreamPool {
                open: BTreeMap::new(),
                known: known_traces,
            }),
            metrics_state: Mutex::new(MetricsState {
                emitters: existing_emitters,
            }),
            evict_lock: Mutex::new(()),
            _metrics_file_lock: lock_file,
            global_cap_exceeded: AtomicBool::new(false),
            estimated_total_bytes: AtomicU64::new(init_total),
            reserved_bytes: AtomicU64::new(0),
            estimated_metrics_bytes: AtomicU64::new(init_metrics),
            last_cap_check_ms: AtomicU64::new(0),
            observer,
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

    /// Atomically reserve `incoming_bytes` against `storage.global_max_bytes`,
    /// evicting older segments/metric intervals down to `global_max_bytes - reserved`
    /// when headroom is needed so concurrent writers cannot overshoot the cap and
    /// stores just below the cap never stall when evictable data exists.
    fn try_reserve_disk(&self, incoming_bytes: u64) -> Option<DiskReservation<'_>> {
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
        let cur_total = self.estimated_total_bytes.load(Ordering::Acquire);
        if !self.global_cap_exceeded.load(Ordering::Acquire)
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
        self.enforce_global_cap_locked(target, None);
        let final_total = self.estimated_total_bytes.load(Ordering::Acquire);
        if final_total.saturating_add(self.reserved_bytes.load(Ordering::Acquire))
            <= self.global_max_bytes
        {
            Some(guard)
        } else {
            None
        }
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

        let est_growth = estimate_log_batch_disk_bytes(&batch);
        let Some(_disk_guard) = self.try_reserve_disk(est_growth) else {
            let n = batch.len() as u64;
            self.logs_dropped.fetch_add(n, Ordering::Relaxed);
            outcome.storage_failed = n;
            outcome.set_error("local storage global_max_bytes cap exceeded");
            return outcome;
        };

        // Resolve service/slug once per shared Definition Arc, never allocating per record.
        let mut def_cache: HashMap<usize, (Arc<str>, Arc<str>)> = HashMap::new();
        let mut grouped: GroupedLogs = BTreeMap::new();
        for (def, record) in batch {
            let (service, slug) = Self::resolve_def_service(&mut def_cache, &def);
            grouped
                .entry(slug)
                .or_default()
                .push((service, def, record));
        }

        for (slug, group) in grouped {
            let items: Vec<(Arc<Definition>, LogRecord)> = group
                .iter()
                .map(|(_, d, r)| (Arc::clone(d), r.clone()))
                .collect();
            if let Ok((stream_dir, outcomes, written_bytes)) = self.write_batch_to_pool(
                &self.log_streams,
                "logs",
                &slug,
                &self.logs_policy,
                &items,
            ) {
                self.estimated_total_bytes
                    .fetch_add(written_bytes, Ordering::AcqRel);
                for ((service, def, record), item_out) in group.into_iter().zip(outcomes) {
                    match item_out {
                        WriteOutcome::Accepted => {
                            self.logs_accepted.fetch_add(1, Ordering::Relaxed);
                            outcome.accepted += 1;
                            if let Some(obs) = &self.observer {
                                let rec_arc = Arc::new(record);
                                obs.on_log(&service, &stream_dir, &def, &rec_arc);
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
                let n = group.len() as u64;
                self.logs_dropped.fetch_add(n, Ordering::Relaxed);
                outcome.storage_failed += n;
                outcome.set_error("failed to open local log stream");
            }
        }
        outcome
    }

    /// Synchronously ingest decoded OTLP spans according to `signals.traces.mode`.
    pub fn ingest_traces(&self, spans: Vec<(Arc<Definition>, OtlpSpan)>) -> IngestOutcome {
        let mut outcome = IngestOutcome::default();
        if self.traces_mode == TraceMode::Off || spans.is_empty() {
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
        let mut def_cache: HashMap<usize, (Arc<str>, Arc<str>)> = HashMap::new();
        let mut grouped: BTreeMap<Arc<str>, Vec<(Arc<Definition>, LogRecord)>> = BTreeMap::new();
        let mut kept_count = 0_u64;
        let mut est_growth = 0_u64;
        let mut seen_defs: HashSet<usize> = HashSet::new();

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
            let (_, slug) = Self::resolve_def_service(&mut def_cache, &def);
            let record = span.to_log_record(summary_only);
            if seen_defs.insert(Arc::as_ptr(&def) as usize) {
                est_growth = est_growth.saturating_add(estimate_def_disk_bytes(&def));
            }
            est_growth = est_growth.saturating_add(estimate_record_disk_bytes(&record));
            grouped.entry(slug).or_default().push((def, record));
            kept_count += 1;
        }

        if kept_count == 0 {
            return outcome;
        }
        let Some(_disk_guard) = self.try_reserve_disk(est_growth) else {
            self.traces_dropped_overflow
                .fetch_add(kept_count, Ordering::Relaxed);
            outcome.storage_failed = kept_count;
            outcome.set_error("local storage global_max_bytes cap exceeded");
            return outcome;
        };

        for (slug, items) in grouped {
            if let Ok((_, outcomes, written_bytes)) = self.write_batch_to_pool(
                &self.trace_streams,
                "traces",
                &slug,
                &self.traces_policy,
                &items,
            ) {
                self.estimated_total_bytes
                    .fetch_add(written_bytes, Ordering::AcqRel);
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
                let n = items.len() as u64;
                self.traces_dropped_overflow.fetch_add(n, Ordering::Relaxed);
                outcome.storage_failed += n;
                outcome.set_error("failed to open local trace stream");
            }
        }
        outcome
    }

    /// Ingest decoded OTLP metric points into `clio metrics`-compatible delta interval files.
    #[allow(clippy::too_many_lines)]
    pub fn ingest_metrics(&self, points: Vec<OtlpMetricPoint>) -> IngestOutcome {
        let mut outcome = IngestOutcome::default();
        if !self.metrics_enabled || points.is_empty() {
            outcome.dropped_by_policy = points.len() as u64;
            return outcome;
        }

        let current_ms = now_epoch_ms();
        let now_ns = current_ms.saturating_mul(1_000_000).max(1);
        let interval_ns = METRIC_INTERVAL_MS * 1_000_000;

        let mut state = self
            .metrics_state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);

        // Group accepted points by (emitter, k) AND track attributable rejections so any
        // metadata-limit or unsupported-temporality drop still marks that interval `Partial` (#23).
        let mut grouped: BTreeMap<(String, u64), Vec<OtlpMetricPoint>> = BTreeMap::new();
        let mut pre_rejections: BTreeMap<(String, u64), String> = BTreeMap::new();

        for pt in points {
            let slug = sanitize_service_slug(&pt.service);
            let candidate = format!("otlp-{slug}");
            let emitter =
                if state.emitters.contains(&candidate) || state.emitters.len() < self.max_streams {
                    state.emitters.insert(candidate.clone());
                    candidate
                } else {
                    "otlp-_other".to_owned()
                };
            let ts_ns = if pt.time_unix_nano == 0 {
                now_ns
            } else {
                pt.time_unix_nano
            };
            let k = ts_ns.saturating_sub(1) / interval_ns;

            if pt.name.len() > MAX_METRIC_NAME_BYTES
                || pt.unit.len() > MAX_METRIC_UNIT_BYTES
                || pt.service.len() > MAX_SERVICE_NAME_BYTES
            {
                let reason = "metric name, unit, or service exceeds metadata length bounds";
                self.metrics_dropped.fetch_add(1, Ordering::Relaxed);
                outcome.rejected += 1;
                outcome.set_error(reason);
                pre_rejections
                    .entry((emitter, k))
                    .or_insert_with(|| reason.to_owned());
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
                pre_rejections
                    .entry((emitter, k))
                    .or_insert_with(|| reason.to_owned());
                continue;
            }
            grouped.entry((emitter, k)).or_default().push(pt);
        }

        // Ensure intervals with only attributable rejections are also marked Partial on disk.
        let mut all_buckets: BTreeSet<(String, u64)> = grouped.keys().cloned().collect();
        all_buckets.extend(pre_rejections.keys().cloned());

        let mut succeeded_for_observer: Vec<Arc<OtlpMetricPoint>> = Vec::new();
        for (emitter, k) in all_buckets {
            let bucket = grouped.remove(&(emitter.clone(), k)).unwrap_or_default();
            let pre_reason = pre_rejections.remove(&(emitter.clone(), k));
            let dir = self.data_dir.join("metrics").join(&emitter);
            if let Err(err) = ensure_private_dir(&dir).and_then(|()| {
                ensure_otlp_job_record(&dir, &emitter, METRIC_INTERVAL_MS)
                    .map_err(|e| e.to_string())
            }) {
                let n = bucket.len() as u64;
                if n > 0 {
                    self.write_errors.fetch_add(1, Ordering::Relaxed);
                    self.metrics_dropped.fetch_add(n, Ordering::Relaxed);
                    outcome.storage_failed += n;
                    outcome.set_error(format!("prepare metric emitter `{emitter}`: {err}"));
                }
                continue;
            }
            let _emitter_lock = match lock_metrics_emitter(&dir) {
                Ok(lock) => lock,
                Err(err) => {
                    let n = bucket.len() as u64;
                    if n > 0 {
                        self.write_errors.fetch_add(1, Ordering::Relaxed);
                        self.metrics_dropped.fetch_add(n, Ordering::Relaxed);
                        outcome.storage_failed += n;
                        outcome.set_error(format!("lock metric emitter `{emitter}`: {err}"));
                    }
                    continue;
                }
            };

            let path = dir.join(format!("{k:020}.json"));
            let start_ns = k.saturating_mul(interval_ns);

            let (
                existing_file_len,
                existing_points,
                mut interval_status,
                mut interval_coverage,
                mut stale_reason,
            ) = match fs::read(&path) {
                Ok(bytes) => {
                    let old_len = bytes.len() as u64;
                    match serde_json::from_slice::<IntervalFile>(&bytes) {
                        Ok(existing) => (
                            old_len,
                            existing.points,
                            existing.status,
                            existing.coverage,
                            existing.stale_reason,
                        ),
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
                            continue;
                        }
                    }
                }
                Err(err) if err.kind() == std::io::ErrorKind::NotFound => (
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
                ),
                Err(err) => {
                    let n = bucket.len() as u64;
                    if n > 0 {
                        self.write_errors.fetch_add(1, Ordering::Relaxed);
                        self.metrics_dropped.fetch_add(n, Ordering::Relaxed);
                        outcome.storage_failed += n;
                        outcome
                            .set_error(format!("read metric interval `{}`: {err}", path.display()));
                    }
                    continue;
                }
            };

            let mut series_map: BTreeMap<SeriesMergeKey, DataPoint> = BTreeMap::new();
            let mut series_json_lens: BTreeMap<SeriesMergeKey, usize> = BTreeMap::new();
            let mut points_json_bytes = 256_usize; // envelope overhead
            for dp in existing_points {
                let key = series_merge_key(&dp);
                if merge_data_point(&mut series_map, key.clone(), dp).is_ok()
                    && let Some(cur) = series_map.get(&key)
                {
                    let len = serde_json::to_vec(cur).map_or(0, |b| b.len() + 1);
                    let prev = series_json_lens.insert(key, len).unwrap_or(0);
                    points_json_bytes = points_json_bytes.saturating_sub(prev).saturating_add(len);
                }
            }

            let is_other_emitter = emitter == "otlp-_other";
            let mut bucket_accepted: Vec<Arc<OtlpMetricPoint>> = Vec::with_capacity(bucket.len());
            let mut lost_in_interval = pre_reason.is_some();
            if let Some(reason) = pre_reason
                && stale_reason.is_none()
            {
                stale_reason = Some(reason);
            }

            for pt in bucket {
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

                // Keep user point attributes strictly separate from OTLP stream identity (#20).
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
                    self.metrics_dropped.fetch_add(1, Ordering::Relaxed);
                    outcome.rejected += 1;
                    outcome.set_error("metric interval series cap exceeded");
                    lost_in_interval = true;
                    continue;
                }
                match merge_data_point(&mut series_map, key.clone(), dp) {
                    Ok(()) => {
                        // Validate serialized size for BOTH new series and updates to existing series (#22).
                        let new_dp_len = series_map
                            .get(&key)
                            .and_then(|cur| serde_json::to_vec(cur).ok())
                            .map_or(MAX_INTERVAL_FILE_BYTES + 1, |b| b.len() + 1);
                        let projected = points_json_bytes
                            .saturating_sub(prev_len)
                            .saturating_add(new_dp_len);
                        if projected > MAX_INTERVAL_FILE_BYTES {
                            // Revert this point's mutation, retaining prior series state.
                            if let Some(old) = prev_dp {
                                series_map.insert(key, old);
                            } else {
                                series_map.remove(&key);
                            }
                            self.metrics_dropped.fetch_add(1, Ordering::Relaxed);
                            outcome.rejected += 1;
                            outcome.set_error("metric interval serialized byte cap exceeded");
                            lost_in_interval = true;
                            continue;
                        }
                        points_json_bytes = projected;
                        series_json_lens.insert(key, new_dp_len);
                        bucket_accepted.push(Arc::new(pt));
                    }
                    Err(reason) => {
                        self.metrics_dropped.fetch_add(1, Ordering::Relaxed);
                        outcome.rejected += 1;
                        outcome.set_error(reason);
                        lost_in_interval = true;
                    }
                }
            }

            if lost_in_interval {
                interval_status = IntervalStatus::Partial;
                interval_coverage.complete = false;
                if stale_reason.is_none() {
                    stale_reason = Some("some series or points in interval were rejected".into());
                }
            }

            // Persist when new points were accepted OR when an interval transitioned/was marked Partial (#23).
            if bucket_accepted.is_empty() && !lost_in_interval {
                continue;
            }

            let file = IntervalFile {
                schema: "clio-metric-interval".into(),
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

            // Serialize first so we validate exact byte length against interval cap, metrics cap,
            // and global cap BEFORE publishing or acknowledging (#7, #22).
            let encoded = match serde_json::to_vec(&file) {
                Ok(b) => b,
                Err(err) => {
                    let n = bucket_accepted.len() as u64;
                    self.write_errors.fetch_add(1, Ordering::Relaxed);
                    self.metrics_dropped.fetch_add(n, Ordering::Relaxed);
                    outcome.storage_failed += n;
                    outcome.set_error(format!("serialize metric interval: {err}"));
                    continue;
                }
            };
            let new_len = encoded.len() as u64;
            if encoded.len() > MAX_INTERVAL_FILE_BYTES || new_len > self.metrics_max_bytes {
                let n = bucket_accepted.len() as u64;
                self.metrics_dropped.fetch_add(n, Ordering::Relaxed);
                outcome.rejected += n;
                outcome.set_error(
                    "metric interval exceeds serialized interval cap or signals.metrics.max_bytes",
                );
                continue;
            }

            let delta = new_len.saturating_sub(existing_file_len);
            // Evict older OTHER OTLP metric intervals (never `&path`) before writing (#7).
            if !self.make_metric_headroom_locked(current_ms, &path, delta) {
                let n = bucket_accepted.len() as u64;
                self.metrics_dropped.fetch_add(n, Ordering::Relaxed);
                outcome.storage_failed += n;
                outcome.set_error("signals.metrics.max_bytes cap exceeded");
                continue;
            }

            // Reserve global disk headroom before committing (#5, #7).
            let Some(_disk_guard) = self.try_reserve_disk_excluding_metric(delta, Some(&path))
            else {
                let n = bucket_accepted.len() as u64;
                self.metrics_dropped.fetch_add(n, Ordering::Relaxed);
                outcome.storage_failed += n;
                outcome.set_error("local storage global_max_bytes cap exceeded");
                continue;
            };

            match fs_security::atomic_write_private(&path, &encoded) {
                Ok(()) => {
                    if new_len >= existing_file_len {
                        let grow = new_len - existing_file_len;
                        self.estimated_metrics_bytes
                            .fetch_add(grow, Ordering::AcqRel);
                        self.estimated_total_bytes.fetch_add(grow, Ordering::AcqRel);
                    } else {
                        let shrink = existing_file_len - new_len;
                        saturating_sub_atomic(&self.estimated_metrics_bytes, shrink);
                        saturating_sub_atomic(&self.estimated_total_bytes, shrink);
                    }
                    let n = bucket_accepted.len() as u64;
                    self.metrics_accepted.fetch_add(n, Ordering::Relaxed);
                    outcome.accepted += n;
                    succeeded_for_observer.extend(bucket_accepted);
                }
                Err(err) => {
                    let n = bucket_accepted.len() as u64;
                    self.write_errors.fetch_add(1, Ordering::Relaxed);
                    self.metrics_dropped.fetch_add(n, Ordering::Relaxed);
                    outcome.storage_failed += n;
                    outcome.set_error(format!("write metric interval `{}`: {err}", path.display()));
                }
            }
        }
        drop(state);

        if let Some(obs) = &self.observer {
            for pt in &succeeded_for_observer {
                obs.on_metric(pt);
            }
        }
        outcome
    }

    /// Evict expired and oldest OTHER OTLP metric intervals under `metrics_state` lock so
    /// adding `delta` bytes fits within `signals.metrics.max_bytes` without ever deleting
    /// `protected_path`.
    fn make_metric_headroom_locked(&self, now_ms: u64, protected_path: &Path, delta: u64) -> bool {
        let cutoff_ms = now_ms.saturating_sub(self.metrics_max_age_ms);
        let mut files = list_otlp_metric_interval_files(&self.data_dir.join("metrics"));
        files.sort_by_key(|(end_ms, _, _)| *end_ms);

        let mut remaining = Vec::with_capacity(files.len());
        let mut total_bytes = 0_u64;
        for (end_ms, path, len) in files {
            if path != protected_path && end_ms < cutoff_ms && fs::remove_file(&path).is_ok() {
                saturating_sub_atomic(&self.estimated_total_bytes, len);
                continue;
            }
            total_bytes = total_bytes.saturating_add(len);
            remaining.push((end_ms, path, len));
        }

        let target = self.metrics_max_bytes.saturating_sub(delta);
        for (_, path, len) in remaining {
            if total_bytes <= target {
                break;
            }
            if path == protected_path {
                continue;
            }
            if fs::remove_file(&path).is_ok() {
                total_bytes = total_bytes.saturating_sub(len);
                saturating_sub_atomic(&self.estimated_total_bytes, len);
            }
        }
        self.estimated_metrics_bytes
            .store(total_bytes, Ordering::Release);
        total_bytes.saturating_add(delta) <= self.metrics_max_bytes
    }

    fn try_reserve_disk_excluding_metric(
        &self,
        incoming_bytes: u64,
        protected_metric: Option<&Path>,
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
        let cur_total = self.estimated_total_bytes.load(Ordering::Acquire);
        if !self.global_cap_exceeded.load(Ordering::Acquire)
            && cur_total
                .saturating_add(prev_res)
                .saturating_add(incoming_bytes)
                <= self.global_max_bytes
        {
            return Some(guard);
        }

        let _evict_guard = self
            .evict_lock
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let total_reserved = self.reserved_bytes.load(Ordering::Acquire);
        if total_reserved > self.global_max_bytes {
            return None;
        }
        let target = self.global_max_bytes.saturating_sub(total_reserved);
        self.enforce_global_cap_locked(target, protected_metric);
        let final_total = self.estimated_total_bytes.load(Ordering::Acquire);
        if final_total.saturating_add(self.reserved_bytes.load(Ordering::Acquire))
            <= self.global_max_bytes
        {
            Some(guard)
        } else {
            None
        }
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
        self.enforce_global_cap_locked(target, None)
    }

    /// Evict down to `target_bytes`, excluding any busy/failed candidate for the rest of
    /// this sweep so one busy unopened stream never stalls retention (#15).
    fn enforce_global_cap_locked(
        &self,
        target_bytes: u64,
        protected_metric: Option<&Path>,
    ) -> bool {
        let now_ms = now_epoch_ms();
        self.last_cap_check_ms.store(now_ms, Ordering::Relaxed);

        // Step 1: enforce signals.metrics.max_age and signals.metrics.max_bytes (OTLP-owned only),
        // skipping `metrics_state` lock if called while the caller already holds it (`protected_metric.is_some()`).
        if protected_metric.is_none() {
            self.prune_metrics_retention(now_ms);
        }

        // Step 2: enforce target across data_dir with busy-candidate exclusion (#15).
        let mut total = dir_bytes(&self.data_dir);
        let mut excluded: HashSet<PathBuf> = HashSet::new();
        if let Some(p) = protected_metric {
            excluded.insert(p.to_path_buf());
        }

        while total > target_bytes {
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

            // OTLP-owned metric interval files only.
            let metric_candidate = if protected_metric.is_some() {
                // Caller already holds `metrics_state` lock.
                oldest_otlp_metric_interval_file_excluding(
                    &self.data_dir.join("metrics"),
                    &excluded,
                )
            } else {
                let _guard = self
                    .metrics_state
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                oldest_otlp_metric_interval_file_excluding(
                    &self.data_dir.join("metrics"),
                    &excluded,
                )
            };
            if let Some((t, path, sz)) = metric_candidate
                && victim.as_ref().is_none_or(|v| t < v.ts_ms())
            {
                victim = Some(EvictVictim::Metric(t, path, sz));
            }

            let Some(chosen) = victim else {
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
                EvictVictim::Metric(_, path, sz) => {
                    let remove = || {
                        if fs::remove_file(&path).is_ok() {
                            saturating_sub_atomic(&self.estimated_metrics_bytes, sz);
                            sz
                        } else {
                            0
                        }
                    };
                    if protected_metric.is_some() {
                        remove()
                    } else {
                        let _guard = self
                            .metrics_state
                            .lock()
                            .unwrap_or_else(std::sync::PoisonError::into_inner);
                        remove()
                    }
                }
            };

            if freed == 0 {
                // Exclude this busy/failed candidate for the rest of this sweep and keep going.
                excluded.insert(candidate_key);
                total = dir_bytes(&self.data_dir);
            } else {
                total = total.saturating_sub(freed);
            }
        }

        let final_total = dir_bytes(&self.data_dir);
        self.estimated_total_bytes
            .store(final_total, Ordering::Release);
        let within_global = final_total <= self.global_max_bytes;
        self.global_cap_exceeded
            .store(!within_global, Ordering::Release);
        final_total <= target_bytes
    }

    fn prune_metrics_retention(&self, now_ms: u64) {
        let _guard = self
            .metrics_state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let cutoff_ms = now_ms.saturating_sub(self.metrics_max_age_ms);
        let mut files = list_otlp_metric_interval_files(&self.data_dir.join("metrics"));
        files.sort_by_key(|(end_ms, _, _)| *end_ms);

        let mut remaining = Vec::with_capacity(files.len());
        let mut total_bytes = 0_u64;
        for (end_ms, path, len) in files {
            if end_ms < cutoff_ms {
                let _ = fs::remove_file(&path);
            } else {
                total_bytes = total_bytes.saturating_add(len);
                remaining.push((end_ms, path, len));
            }
        }
        for (_, path, len) in remaining {
            if total_bytes <= self.metrics_max_bytes {
                break;
            }
            if fs::remove_file(&path).is_ok() {
                total_bytes = total_bytes.saturating_sub(len);
            }
        }
        self.estimated_metrics_bytes
            .store(total_bytes, Ordering::Release);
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
        let (outcomes, written_bytes) = writer.write_batch_sync(items);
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

fn estimate_def_disk_bytes(def: &Definition) -> u64 {
    let mut bytes = 64_usize + def.resource_schema_url.len() + def.scope_schema_url.len();
    if let Some(r) = &def.resource {
        bytes = bytes.saturating_add(estimate_map_bytes(r));
    }
    if let Some(s) = &def.scope {
        bytes = bytes.saturating_add(estimate_map_bytes(s));
    }
    bytes as u64
}

fn estimate_record_disk_bytes(rec: &LogRecord) -> u64 {
    let mut bytes = 128_usize
        + estimate_map_bytes(&rec.attributes)
        + rec.body.as_ref().map_or(0, estimate_value_bytes)
        + rec.event_name.as_ref().map_or(0, String::len)
        + rec.severity_text.as_ref().map_or(0, String::len);
    if rec.trace_id.is_some() {
        bytes += 48;
    }
    if rec.span_id.is_some() {
        bytes += 32;
    }
    bytes as u64
}

fn estimate_log_batch_disk_bytes(batch: &[(Arc<Definition>, LogRecord)]) -> u64 {
    let mut seen_defs: HashSet<usize> = HashSet::new();
    let mut total = 0_u64;
    for (def, rec) in batch {
        if seen_defs.insert(Arc::as_ptr(def) as usize) {
            total = total.saturating_add(estimate_def_disk_bytes(def));
        }
        total = total.saturating_add(estimate_record_disk_bytes(rec));
    }
    total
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
) -> Option<(u64, PathBuf, u64)> {
    list_otlp_metric_interval_files(metrics_root)
        .into_iter()
        .filter(|(_, p, _)| !excluded.contains(p))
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
}
