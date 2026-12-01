//! Multi-service local storage manager for `clio serve`.
//!
//! Owns per-service `AsyncLogWriter` streams for logs and traces, writes
//! incoming OTLP metrics into `<data_dir>/metrics/otlp-<service>/` interval
//! files readable by `clio metrics`, enforces `storage.max_streams`,
//! `signals.metrics.*`, and `storage.global_max_bytes`, and tracks `/stats`.

use crate::config::{ClioConfig, TraceMode, parse_byte_size, parse_duration_ms};
use clio_core::{DataPoint, Definition, LogRecord, Number, PointValue};
use clio_fs::{
    AsyncLogWriter, Coverage, FsError, IntervalFile, IntervalStatus, OTLP_INGEST_JOB_HASH, Policy,
    WriteOutcome, WriterOptions, ensure_otlp_job_record, evict_oldest_segment_locked,
    is_otlp_emitter_dir, now_epoch_ms, oldest_evictable_segment_dir,
};
use clio_otlp::{
    AggregationTemporality, OtlpMetricData, OtlpMetricPoint, OtlpSpan, SpanStatusCode,
    service_name_from_def,
};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::fs::{self, File, OpenOptions};
use std::io::Write;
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
const MAX_F64_EXACT_INT: i64 = 1_i64 << 53;

static TMP_FILE_SEQ: AtomicU64 = AtomicU64::new(0);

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
/// Clean lowercase ASCII names (matching `[a-z0-9._-]`, `<= 64` bytes, not starting with `_` or `.`,
/// not ending with `.`) pass through unchanged. Any name that requires normalization, truncation,
/// or starts with `_` is encoded under the strictly disjoint `_enc-<prefix>-<16-hex-fnv1a64>`
/// namespace so encoded slugs can NEVER collide with any direct service name or `_other`.
#[must_use]
pub fn sanitize_service_slug(raw: &str) -> String {
    let trimmed_raw = raw.trim();
    if trimmed_raw.is_empty() {
        return "unknown".into();
    }
    let clean_direct = trimmed_raw.len() <= 64
        && !trimmed_raw.starts_with('_')
        && !trimmed_raw.starts_with('.')
        && !trimmed_raw.ends_with('.')
        && trimmed_raw.bytes().all(|b| {
            b.is_ascii_lowercase() || b.is_ascii_digit() || matches!(b, b'.' | b'_' | b'-')
        });
    if clean_direct {
        return trimmed_raw.to_owned();
    }

    let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
    for b in raw.as_bytes() {
        hash ^= u64::from(*b);
        hash = hash.wrapping_mul(0x0100_0000_01b3);
    }

    let mut prefix = String::with_capacity(42);
    for ch in trimmed_raw.chars() {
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
    log_streams: Mutex<BTreeMap<String, AsyncLogWriter>>,
    trace_streams: Mutex<BTreeMap<String, AsyncLogWriter>>,
    metrics_state: Mutex<MetricsState>,
    _metrics_file_lock: File,
    global_cap_exceeded: AtomicBool,
    estimated_total_bytes: AtomicU64,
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
        ensure_private_dir(&data_dir.join("logs"))?;
        ensure_private_dir(&data_dir.join("traces"))?;
        let metrics_root = data_dir.join("metrics");
        ensure_private_dir(&metrics_root)?;

        // Acquire an exclusive process lock on the metrics root so concurrent `clio serve`
        // processes cannot clobber interval files.
        let lock_path = metrics_root.join("owner.lock");
        let lock_file = open_private_lock_file(&lock_path)?;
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
            log_streams: Mutex::new(BTreeMap::new()),
            trace_streams: Mutex::new(BTreeMap::new()),
            metrics_state: Mutex::new(MetricsState {
                emitters: existing_emitters,
            }),
            _metrics_file_lock: lock_file,
            global_cap_exceeded: AtomicBool::new(false),
            estimated_total_bytes: AtomicU64::new(init_total),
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

    /// Check whether global storage has headroom for `incoming_bytes`; proactively runs
    /// eviction immediately when projected disk growth would cross `global_max_bytes`.
    fn ensure_storage_headroom(&self, incoming_bytes: u64) -> bool {
        let projected = self
            .estimated_total_bytes
            .load(Ordering::Relaxed)
            .saturating_add(incoming_bytes);
        if projected <= self.global_max_bytes && !self.global_cap_exceeded.load(Ordering::Acquire) {
            return true;
        }
        let now = now_epoch_ms();
        let last = self.last_cap_check_ms.load(Ordering::Relaxed);
        if projected > self.global_max_bytes || now.saturating_sub(last) >= 1_000 {
            let ok = self.enforce_global_cap();
            if !ok {
                return false;
            }
            return self
                .estimated_total_bytes
                .load(Ordering::Relaxed)
                .saturating_add(incoming_bytes)
                <= self.global_max_bytes;
        }
        false
    }

    /// Synchronously ingest decoded OTLP log records into per-service local streams,
    /// returning exact append outcomes so OTLP never acknowledges failed disk writes.
    pub fn ingest_logs(&self, batch: Vec<(Arc<Definition>, LogRecord)>) -> IngestOutcome {
        let mut outcome = IngestOutcome::default();
        if !self.logs_enabled || batch.is_empty() {
            outcome.dropped_by_policy = batch.len() as u64;
            return outcome;
        }

        let est_growth = (batch.len() as u64).saturating_mul(256);
        if !self.ensure_storage_headroom(est_growth) {
            let n = batch.len() as u64;
            self.logs_dropped.fetch_add(n, Ordering::Relaxed);
            outcome.storage_failed = n;
            outcome.set_error("local storage global_max_bytes cap exceeded");
            return outcome;
        }

        // Group batch by resolved stream slug while preserving original service names.
        let mut grouped: BTreeMap<String, Vec<(String, Arc<Definition>, LogRecord)>> =
            BTreeMap::new();
        for (def, record) in batch {
            let service = service_name_from_def(&def);
            let slug = sanitize_service_slug(&service);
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
                    .fetch_add(written_bytes, Ordering::Relaxed);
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

        // Two-pass filter for `errors_slow`: retain error spans, slow spans, AND the root
        // span of any trace in this batch that contains an error or slow span.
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
        let mut grouped: BTreeMap<String, Vec<(Arc<Definition>, LogRecord)>> = BTreeMap::new();
        let mut kept_count = 0_u64;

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
            let service = service_name_from_def(&def);
            let slug = sanitize_service_slug(&service);
            let record = span.to_log_record(summary_only);
            grouped.entry(slug).or_default().push((def, record));
            kept_count += 1;
        }

        if kept_count == 0 {
            return outcome;
        }
        let est_growth = kept_count.saturating_mul(384);
        if !self.ensure_storage_headroom(est_growth) {
            self.traces_dropped_overflow
                .fetch_add(kept_count, Ordering::Relaxed);
            outcome.storage_failed = kept_count;
            outcome.set_error("local storage global_max_bytes cap exceeded");
            return outcome;
        }

        for (slug, items) in grouped {
            if let Ok((_, outcomes, written_bytes)) = self.write_batch_to_pool(
                &self.trace_streams,
                "traces",
                &slug,
                &self.traces_policy,
                &items,
            ) {
                self.estimated_total_bytes
                    .fetch_add(written_bytes, Ordering::Relaxed);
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

        let est_growth = (points.len() as u64).saturating_mul(256);
        if !self.ensure_storage_headroom(est_growth) {
            let n = points.len() as u64;
            self.metrics_dropped.fetch_add(n, Ordering::Relaxed);
            outcome.storage_failed = n;
            outcome.set_error("local storage global_max_bytes cap exceeded");
            return outcome;
        }

        let current_ms = now_epoch_ms();
        let now_ns = current_ms.saturating_mul(1_000_000).max(1);
        let interval_ns = METRIC_INTERVAL_MS * 1_000_000;

        // Enforce metrics budget proactively when projected growth crosses signals.metrics.max_bytes.
        if self
            .estimated_metrics_bytes
            .load(Ordering::Relaxed)
            .saturating_add(est_growth)
            > self.metrics_max_bytes
        {
            self.prune_metrics_retention(current_ms);
        }

        // Validate metadata length bounds (#5) and delta/gauge semantics (#14).
        let mut accepted_points: Vec<OtlpMetricPoint> = Vec::with_capacity(points.len());
        for pt in points {
            if pt.name.len() > MAX_METRIC_NAME_BYTES
                || pt.unit.len() > MAX_METRIC_UNIT_BYTES
                || pt.service.len() > MAX_SERVICE_NAME_BYTES
            {
                self.metrics_dropped.fetch_add(1, Ordering::Relaxed);
                outcome.rejected += 1;
                outcome.set_error("metric name, unit, or service exceeds metadata length bounds");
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
            if supported {
                accepted_points.push(pt);
            } else {
                self.metrics_dropped.fetch_add(1, Ordering::Relaxed);
                outcome.rejected += 1;
                outcome.set_error(
                    "only gauge and delta-temporality sum/exponential-histogram data points are supported",
                );
            }
        }
        if accepted_points.is_empty() {
            return outcome;
        }

        let mut state = self
            .metrics_state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);

        // Group points by (emitter_name, interval_index_k) using right-closed intervals (k*I, (k+1)*I].
        let mut grouped: BTreeMap<(String, u64), Vec<OtlpMetricPoint>> = BTreeMap::new();
        for pt in accepted_points {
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
            grouped.entry((emitter, k)).or_default().push(pt);
        }

        let mut succeeded_for_observer: Vec<Arc<OtlpMetricPoint>> = Vec::new();
        for ((emitter, k), bucket) in grouped {
            let dir = self.data_dir.join("metrics").join(&emitter);
            if let Err(err) = ensure_private_dir(&dir).and_then(|()| {
                ensure_otlp_job_record(&dir, &emitter, METRIC_INTERVAL_MS)
                    .map_err(|e| e.to_string())
            }) {
                let n = bucket.len() as u64;
                self.write_errors.fetch_add(1, Ordering::Relaxed);
                self.metrics_dropped.fetch_add(n, Ordering::Relaxed);
                outcome.storage_failed += n;
                outcome.set_error(format!("prepare metric emitter `{emitter}`: {err}"));
                continue;
            }

            let path = dir.join(format!("{k:020}.json"));
            let start_ns = k.saturating_mul(interval_ns);

            // Only start empty when the file does not exist; never wipe an existing unreadable file.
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
                            self.write_errors.fetch_add(1, Ordering::Relaxed);
                            self.metrics_dropped.fetch_add(n, Ordering::Relaxed);
                            outcome.storage_failed += n;
                            outcome.set_error(format!(
                                "existing metric interval `{}` is unreadable: {err}",
                                path.display()
                            ));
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
                    self.write_errors.fetch_add(1, Ordering::Relaxed);
                    self.metrics_dropped.fetch_add(n, Ordering::Relaxed);
                    outcome.storage_failed += n;
                    outcome.set_error(format!("read metric interval `{}`: {err}", path.display()));
                    continue;
                }
            };

            let mut series_map: BTreeMap<SeriesMergeKey, DataPoint> = BTreeMap::new();
            let mut materialized_bytes = 0_usize;
            for dp in existing_points {
                let sz = estimate_datapoint_bytes(&dp);
                let key = series_merge_key(&dp);
                if merge_data_point(&mut series_map, key, dp).is_ok() {
                    materialized_bytes = materialized_bytes.saturating_add(sz);
                }
            }

            let is_other_emitter = emitter == "otlp-_other";
            let mut bucket_accepted: Vec<Arc<OtlpMetricPoint>> = Vec::with_capacity(bucket.len());
            let mut lost_in_interval = false;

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

                // Preserve full stream identity in persisted attributes (#12) so distinct
                // resources, scopes, units, monotonicities, and `_other` services never conflate.
                let mut attrs: serde_json::Map<String, Value> = pt
                    .attributes
                    .iter()
                    .map(|(k, v)| (k.clone(), v.clone()))
                    .collect();
                if is_other_emitter {
                    attrs.insert("clio.service".into(), Value::String(pt.service.to_string()));
                }
                if !pt.stream_fingerprint.is_empty() {
                    attrs.insert(
                        "clio.stream".into(),
                        Value::String(pt.stream_fingerprint.to_string()),
                    );
                }
                if !pt.unit.is_empty() {
                    attrs.insert("clio.unit".into(), Value::String(pt.unit.to_string()));
                }
                if non_monotonic {
                    attrs.insert("clio.monotonic".into(), Value::Bool(false));
                }

                let dp = DataPoint {
                    name: pt.name.to_string(),
                    attributes: attrs,
                    start_time_unix_nano: start_ns,
                    time_unix_nano: ts_ns,
                    value,
                };
                let dp_bytes = estimate_datapoint_bytes(&dp);
                let key = series_merge_key(&dp);
                let is_new_series = !series_map.contains_key(&key);
                if is_new_series
                    && (series_map.len() >= MAX_POINTS_PER_INTERVAL
                        || materialized_bytes.saturating_add(dp_bytes) > MAX_INTERVAL_FILE_BYTES)
                {
                    self.metrics_dropped.fetch_add(1, Ordering::Relaxed);
                    outcome.rejected += 1;
                    outcome.set_error("metric interval series or byte cap exceeded");
                    lost_in_interval = true;
                    continue;
                }
                match merge_data_point(&mut series_map, key, dp) {
                    Ok(()) => {
                        if is_new_series {
                            materialized_bytes = materialized_bytes.saturating_add(dp_bytes);
                        }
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

            // Write when new points were accepted OR when an existing interval transitioned to Partial (#21).
            if bucket_accepted.is_empty() && !(lost_in_interval && existing_file_len > 0) {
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

            match atomic_write_private_json(&path, &file) {
                Ok(new_len) => {
                    let delta = new_len.saturating_sub(existing_file_len);
                    self.estimated_metrics_bytes
                        .fetch_add(delta, Ordering::Relaxed);
                    self.estimated_total_bytes
                        .fetch_add(delta, Ordering::Relaxed);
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

        if self.estimated_metrics_bytes.load(Ordering::Relaxed) > self.metrics_max_bytes {
            self.prune_metrics_retention(current_ms);
        }

        if let Some(obs) = &self.observer {
            for pt in &succeeded_for_observer {
                obs.on_metric(pt);
            }
        }
        outcome
    }

    /// Flush all open log and trace writers to disk (used in tests and graceful shutdown).
    pub fn flush_all(&self) {
        if let Ok(guard) = self.log_streams.lock() {
            for writer in guard.values() {
                writer.flush();
            }
        }
        if let Ok(guard) = self.trace_streams.lock() {
            for writer in guard.values() {
                writer.flush();
            }
        }
    }

    /// Enforce OTLP metric retention and `storage.global_max_bytes` using exact generation-checked,
    /// owner-coordinated eviction across both open and unopened streams on disk (#8, #10, #17, #18).
    pub fn enforce_global_cap(&self) -> bool {
        let now_ms = now_epoch_ms();
        self.last_cap_check_ms.store(now_ms, Ordering::Relaxed);

        // Step 1: enforce signals.metrics.max_age and signals.metrics.max_bytes (OTLP-owned only).
        self.prune_metrics_retention(now_ms);

        // Step 2: enforce global cap across data_dir.
        let mut total = dir_bytes(&self.data_dir);
        let mut consecutive_no_progress = 0_usize;

        while total > self.global_max_bytes && consecutive_no_progress < 4 {
            let mut victim: Option<EvictVictim> = None;

            // Open log streams + unopened existing log dirs on disk (#8).
            let mut open_log_slugs = HashSet::new();
            if let Ok(guard) = self.log_streams.lock() {
                for (slug, w) in guard.iter() {
                    open_log_slugs.insert(slug.clone());
                    if let Some((max_ts, _, filename)) = w.oldest_evictable_segment()
                        && victim.as_ref().is_none_or(|v| max_ts < v.ts_ms())
                    {
                        victim = Some(EvictVictim::OpenLog(max_ts, slug.clone(), filename));
                    }
                }
            }
            for dir in list_subdir_paths(&self.data_dir.join("logs")) {
                if let Some(name) = dir.file_name().and_then(|n| n.to_str())
                    && !open_log_slugs.contains(name)
                    && let Ok(Some((max_ts, _, filename))) = oldest_evictable_segment_dir(&dir)
                    && victim.as_ref().is_none_or(|v| max_ts < v.ts_ms())
                {
                    victim = Some(EvictVictim::UnopenedStream(max_ts, dir, filename));
                }
            }

            // Open trace streams + unopened existing trace dirs on disk (#8).
            let mut open_trace_slugs = HashSet::new();
            if let Ok(guard) = self.trace_streams.lock() {
                for (slug, w) in guard.iter() {
                    open_trace_slugs.insert(slug.clone());
                    if let Some((max_ts, _, filename)) = w.oldest_evictable_segment()
                        && victim.as_ref().is_none_or(|v| max_ts < v.ts_ms())
                    {
                        victim = Some(EvictVictim::OpenTrace(max_ts, slug.clone(), filename));
                    }
                }
            }
            for dir in list_subdir_paths(&self.data_dir.join("traces")) {
                if let Some(name) = dir.file_name().and_then(|n| n.to_str())
                    && !open_trace_slugs.contains(name)
                    && let Ok(Some((max_ts, _, filename))) = oldest_evictable_segment_dir(&dir)
                    && victim.as_ref().is_none_or(|v| max_ts < v.ts_ms())
                {
                    victim = Some(EvictVictim::UnopenedStream(max_ts, dir, filename));
                }
            }

            // OTLP-owned metric interval files only (#10).
            if let Some((t, path, sz)) = self.oldest_otlp_metric_interval_file()
                && victim.as_ref().is_none_or(|v| t < v.ts_ms())
            {
                victim = Some(EvictVictim::Metric(t, path, sz));
            }

            let Some(chosen) = victim else {
                break;
            };

            let freed = match chosen {
                EvictVictim::OpenLog(_, slug, filename) => self
                    .log_streams
                    .lock()
                    .ok()
                    .and_then(|g| {
                        g.get(&slug)
                            .and_then(|w| w.evict_segment_if_oldest(&filename).ok())
                    })
                    .unwrap_or(0),
                EvictVictim::OpenTrace(_, slug, filename) => self
                    .trace_streams
                    .lock()
                    .ok()
                    .and_then(|g| {
                        g.get(&slug)
                            .and_then(|w| w.evict_segment_if_oldest(&filename).ok())
                    })
                    .unwrap_or(0),
                EvictVictim::UnopenedStream(_, dir, filename) => {
                    evict_oldest_segment_locked(&dir, &filename).unwrap_or(0)
                }
                EvictVictim::Metric(_, path, sz) => {
                    let _guard = self
                        .metrics_state
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner);
                    if fs::remove_file(&path).is_ok() {
                        sz
                    } else {
                        0
                    }
                }
            };

            if freed == 0 {
                consecutive_no_progress += 1;
                total = dir_bytes(&self.data_dir);
            } else {
                consecutive_no_progress = 0;
                total = total.saturating_sub(freed);
            }
        }

        // Re-measure accurately after eviction.
        let final_total = dir_bytes(&self.data_dir);
        self.estimated_total_bytes
            .store(final_total, Ordering::Relaxed);
        let within_cap = final_total <= self.global_max_bytes;
        self.global_cap_exceeded
            .store(!within_cap, Ordering::Release);
        within_cap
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
            .store(total_bytes, Ordering::Relaxed);
    }

    fn oldest_otlp_metric_interval_file(&self) -> Option<(u64, PathBuf, u64)> {
        let _guard = self
            .metrics_state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        list_otlp_metric_interval_files(&self.data_dir.join("metrics"))
            .into_iter()
            .min_by_key(|(end_ms, _, _)| *end_ms)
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
            streams += guard.len();
            for w in guard.values() {
                writer_errors += w.stats().dropped_write_error.load(Ordering::Relaxed);
            }
        }
        if let Ok(guard) = self.trace_streams.lock() {
            streams += guard.len();
            for w in guard.values() {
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
        pool: &Mutex<BTreeMap<String, AsyncLogWriter>>,
        kind: &str,
        slug: &str,
        policy: &Policy,
        items: &[(Arc<Definition>, LogRecord)],
    ) -> Result<(PathBuf, Vec<WriteOutcome>, u64), ()> {
        let mut map = pool
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let key = if map.contains_key(slug) || map.len() < self.max_streams {
            slug.to_owned()
        } else {
            "_other".to_owned()
        };
        if !map.contains_key(&key) {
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
                map.insert(key.clone(), w);
            } else {
                self.write_errors.fetch_add(1, Ordering::Relaxed);
                return Err(());
            }
        }
        let Some(writer) = map.get(&key) else {
            return Err(());
        };
        let stream_dir = writer.dir().to_path_buf();
        let (outcomes, written_bytes) = writer.write_batch_sync(items);
        Ok((stream_dir, outcomes, written_bytes))
    }
}

enum EvictVictim {
    OpenLog(u64, String, String),
    OpenTrace(u64, String, String),
    UnopenedStream(u64, PathBuf, String),
    Metric(u64, PathBuf, u64),
}

impl EvictVictim {
    const fn ts_ms(&self) -> u64 {
        match self {
            Self::OpenLog(t, _, _)
            | Self::OpenTrace(t, _, _)
            | Self::UnopenedStream(t, _, _)
            | Self::Metric(t, _, _) => *t,
        }
    }
}

type SeriesMergeKey = (String, &'static str, String, u64);

fn series_merge_key(dp: &DataPoint) -> SeriesMergeKey {
    let (kind, thresh) = match &dp.value {
        PointValue::Sum(_) => ("sum", 0),
        PointValue::Gauge(_) => ("gauge", 0),
        PointValue::ExpHistogram(h) => ("exp_histogram", h.zero_threshold.to_bits()),
    };
    let attrs = Value::Object(dp.attributes.clone()).to_string();
    (dp.name.clone(), kind, attrs, thresh)
}

fn estimate_datapoint_bytes(dp: &DataPoint) -> usize {
    let attr_bytes: usize = dp
        .attributes
        .iter()
        .map(|(k, v)| k.len() + v.to_string().len() + 8)
        .sum();
    let val_bytes = match &dp.value {
        PointValue::Sum(_) | PointValue::Gauge(_) => 32,
        PointValue::ExpHistogram(h) => {
            96 + (h.positive.bucket_counts.len() + h.negative.bucket_counts.len()) * 8
        }
    };
    64 + dp.name.len() + attr_bytes + val_bytes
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
        && i.abs() > MAX_F64_EXACT_INT
    {
        return Err("cannot mix large integer sum with double without precision loss");
    }
    if let Some(i) = b.as_int
        && i.abs() > MAX_F64_EXACT_INT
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
    #[cfg(unix)]
    {
        use std::os::unix::fs::{DirBuilderExt, MetadataExt, PermissionsExt};
        match fs::symlink_metadata(path) {
            Ok(meta) => {
                if meta.file_type().is_symlink() {
                    return Err(format!(
                        "refusing to use symlinked storage directory `{}`",
                        path.display()
                    ));
                }
                if !meta.is_dir() {
                    return Err(format!(
                        "storage path `{}` exists and is not a directory",
                        path.display()
                    ));
                }
                let euid = unsafe { libc::geteuid() };
                if meta.uid() != euid {
                    return Err(format!(
                        "storage directory `{}` is owned by uid {}, expected {euid}",
                        path.display(),
                        meta.uid()
                    ));
                }
                fs::set_permissions(path, fs::Permissions::from_mode(0o700)).map_err(|e| {
                    format!(
                        "enforce mode 0700 on storage directory `{}`: {e}",
                        path.display()
                    )
                })?;
            }
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
                let mut builder = fs::DirBuilder::new();
                builder.recursive(true).mode(0o700);
                builder
                    .create(path)
                    .map_err(|e| format!("create dir `{}`: {e}", path.display()))?;
                fs::set_permissions(path, fs::Permissions::from_mode(0o700)).map_err(|e| {
                    format!(
                        "enforce mode 0700 on new storage directory `{}`: {e}",
                        path.display()
                    )
                })?;
            }
            Err(err) => {
                return Err(format!(
                    "stat storage directory `{}`: {err}",
                    path.display()
                ));
            }
        }
    }
    #[cfg(not(unix))]
    {
        fs::create_dir_all(path).map_err(|e| format!("create dir `{}`: {e}", path.display()))?;
    }
    Ok(())
}

fn open_private_lock_file(path: &Path) -> Result<File, String> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::{MetadataExt, OpenOptionsExt, PermissionsExt};
        let mut opts = OpenOptions::new();
        opts.read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .mode(0o600)
            .custom_flags(libc::O_NOFOLLOW);
        let file = opts
            .open(path)
            .map_err(|e| format!("open private lock file `{}`: {e}", path.display()))?;
        let meta = file
            .metadata()
            .map_err(|e| format!("fstat private lock file `{}`: {e}", path.display()))?;
        let euid = unsafe { libc::geteuid() };
        if !meta.is_file() || meta.uid() != euid {
            return Err(format!(
                "lock file `{}` must be a regular file owned by uid {euid}",
                path.display()
            ));
        }
        fs::set_permissions(path, fs::Permissions::from_mode(0o600))
            .map_err(|e| format!("enforce mode 0600 on lock file `{}`: {e}", path.display()))?;
        Ok(file)
    }
    #[cfg(not(unix))]
    {
        OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(path)
            .map_err(|e| format!("open lock file `{}`: {e}", path.display()))
    }
}

fn atomic_write_private_json<T: Serialize>(path: &Path, value: &T) -> Result<u64, String> {
    let seq = TMP_FILE_SEQ.fetch_add(1, Ordering::Relaxed);
    let tmp = path.with_file_name(format!(
        ".{}.{}.{seq}.tmp",
        path.file_name().and_then(|n| n.to_str()).unwrap_or("file"),
        std::process::id()
    ));
    let bytes = serde_json::to_vec(value).map_err(|e| e.to_string())?;
    let len = bytes.len() as u64;
    let write_res = (|| -> std::io::Result<()> {
        let mut opts = OpenOptions::new();
        opts.write(true).create_new(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            opts.mode(0o600).custom_flags(libc::O_NOFOLLOW);
        }
        let mut f = opts.open(&tmp)?;
        f.write_all(&bytes)?;
        f.sync_all()?;
        Ok(())
    })();
    if let Err(err) = write_res {
        let _ = fs::remove_file(&tmp);
        return Err(err.to_string());
    }
    if let Err(err) = fs::rename(&tmp, path) {
        let _ = fs::remove_file(&tmp);
        return Err(err.to_string());
    }
    Ok(len)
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
