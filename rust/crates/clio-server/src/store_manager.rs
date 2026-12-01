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
    WriterOptions, ensure_otlp_job_record, now_epoch_ms,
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
    pub backlog: u64,
    pub last_success_unix_ms: Option<u64>,
    pub last_error: Option<String>,
}

/// Outcome returned from local ingestion so OTLP HTTP handlers can emit accurate
/// `200 OK`, `200 OK` with `partialSuccess`, or `503 Service Unavailable`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct IngestOutcome {
    pub accepted: u64,
    /// Items rejected for unsupported semantics, invalid structure, or per-interval cap.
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

/// Optional observer notified strictly after records/metrics are accepted locally.
pub trait IngestObserver: Send + Sync {
    fn on_log(&self, service: &str, stream_dir: &Path, def: &Definition, record: &LogRecord);
    fn on_metric(&self, point: &OtlpMetricPoint);
    fn sink_stats(&self) -> Vec<RemoteSinkStats>;
}

/// Sanitize a `service.name` into a collision-resistant, portable single-component directory slug.
///
/// Clean lowercase ASCII names (matching `[a-z0-9._-]`, no leading/trailing dots, `<= 64` bytes,
/// and not `_other`) pass through unchanged. Any name that requires lowercasing, character
/// replacement, trimming, or truncation receives a deterministic 8-hex FNV-1a suffix so distinct
/// names (e.g. `a/b` vs `a_b`, `Api` vs `api`) never alias.
#[must_use]
pub fn sanitize_service_slug(raw: &str) -> String {
    let trimmed_raw = raw.trim();
    if trimmed_raw.is_empty() {
        return "unknown".into();
    }
    let clean_direct = trimmed_raw.len() <= 64
        && trimmed_raw != "_other"
        && !trimmed_raw.starts_with('.')
        && !trimmed_raw.ends_with('.')
        && trimmed_raw.bytes().all(|b| {
            b.is_ascii_lowercase() || b.is_ascii_digit() || matches!(b, b'.' | b'_' | b'-')
        });
    if clean_direct {
        return trimmed_raw.to_owned();
    }

    let mut hash: u32 = 0x811c_9dc5;
    for b in raw.as_bytes() {
        hash ^= u32::from(*b);
        hash = hash.wrapping_mul(0x0100_0193);
    }

    let mut prefix = String::with_capacity(55);
    for ch in trimmed_raw.chars() {
        if prefix.len() >= 55 {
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
    let clean = prefix.trim_matches('.');
    let base = if clean.is_empty() || clean == "_other" {
        "svc"
    } else {
        clean
    };
    format!("{base}-{hash:08x}")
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
        create_private_dir(&data_dir)?;
        create_private_dir(&data_dir.join("logs"))?;
        create_private_dir(&data_dir.join("traces"))?;
        let metrics_root = data_dir.join("metrics");
        create_private_dir(&metrics_root)?;

        // Acquire an exclusive process lock on the metrics root so concurrent `clio serve`
        // processes cannot clobber interval files.
        let lock_path = metrics_root.join("owner.lock");
        let lock_file = open_private_file(&lock_path, true)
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

        let mut existing_emitters = BTreeSet::new();
        if let Ok(entries) = fs::read_dir(&metrics_root) {
            for entry in entries.flatten() {
                if entry.file_type().ok().is_some_and(|ft| ft.is_dir())
                    && let Some(name) = entry.file_name().to_str()
                    && name.starts_with("otlp-")
                    && name != "otlp-_other"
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

    /// Check whether global storage has headroom; if currently over cap, re-attempt reclamation
    /// at most once per second.
    fn has_storage_headroom(&self) -> bool {
        if !self.global_cap_exceeded.load(Ordering::Acquire) {
            return true;
        }
        let now = now_epoch_ms();
        let last = self.last_cap_check_ms.load(Ordering::Relaxed);
        if now.saturating_sub(last) >= 1_000 {
            return self.enforce_global_cap();
        }
        false
    }

    /// Ingest decoded OTLP log records into per-service local streams.
    pub fn ingest_logs(&self, batch: Vec<(Arc<Definition>, LogRecord)>) -> IngestOutcome {
        let mut outcome = IngestOutcome::default();
        if !self.logs_enabled || batch.is_empty() {
            outcome.dropped_by_policy = batch.len() as u64;
            return outcome;
        }
        if !self.has_storage_headroom() {
            let n = batch.len() as u64;
            self.logs_dropped.fetch_add(n, Ordering::Relaxed);
            outcome.storage_failed = n;
            outcome.set_error("local storage global_max_bytes cap exceeded");
            return outcome;
        }

        for (def, record) in batch {
            let service = service_name_from_def(&def);
            let slug = sanitize_service_slug(&service);
            if let Some(stream_dir) = self.enqueue_to_pool(
                &self.log_streams,
                "logs",
                &slug,
                &self.logs_policy,
                Arc::clone(&def),
                &record,
            ) {
                self.logs_accepted.fetch_add(1, Ordering::Relaxed);
                outcome.accepted += 1;
                if let Some(obs) = &self.observer {
                    obs.on_log(&service, &stream_dir, &def, &record);
                }
            } else {
                self.logs_dropped.fetch_add(1, Ordering::Relaxed);
                outcome.storage_failed += 1;
                outcome.set_error("local log writer queue full or unavailable");
            }
        }
        outcome
    }

    /// Ingest decoded OTLP spans according to `signals.traces.mode`.
    pub fn ingest_traces(&self, spans: Vec<(Arc<Definition>, OtlpSpan)>) -> IngestOutcome {
        let mut outcome = IngestOutcome::default();
        if self.traces_mode == TraceMode::Off || spans.is_empty() {
            let n = spans.len() as u64;
            self.traces_dropped_by_policy
                .fetch_add(n, Ordering::Relaxed);
            outcome.dropped_by_policy = n;
            return outcome;
        }
        if !self.has_storage_headroom() {
            let n = spans.len() as u64;
            self.traces_dropped_overflow.fetch_add(n, Ordering::Relaxed);
            outcome.storage_failed = n;
            outcome.set_error("local storage global_max_bytes cap exceeded");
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
            if self
                .enqueue_to_pool(
                    &self.trace_streams,
                    "traces",
                    &slug,
                    &self.traces_policy,
                    Arc::clone(&def),
                    &record,
                )
                .is_some()
            {
                self.traces_accepted.fetch_add(1, Ordering::Relaxed);
                outcome.accepted += 1;
            } else {
                self.traces_dropped_overflow.fetch_add(1, Ordering::Relaxed);
                outcome.storage_failed += 1;
                outcome.set_error("local trace writer queue full or unavailable");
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
        if !self.has_storage_headroom() {
            let n = points.len() as u64;
            self.metrics_dropped.fetch_add(n, Ordering::Relaxed);
            outcome.storage_failed = n;
            outcome.set_error("local storage global_max_bytes cap exceeded");
            return outcome;
        }

        let current_ms = now_epoch_ms();
        let now_ns = current_ms.saturating_mul(1_000_000).max(1);
        let interval_ns = METRIC_INTERVAL_MS * 1_000_000;

        // Validate semantics first; only Gauge and Delta Sum/ExpHistogram can be stored losslessly
        // in delta interval files.
        let mut accepted_points: Vec<OtlpMetricPoint> = Vec::with_capacity(points.len());
        for pt in points {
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

        let mut succeeded_for_observer: Vec<OtlpMetricPoint> = Vec::new();
        for ((emitter, k), bucket) in grouped {
            let dir = self.data_dir.join("metrics").join(&emitter);
            if let Err(err) = create_private_dir(&dir).and_then(|()| {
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
            let existing_points = match fs::read(&path) {
                Ok(bytes) => match serde_json::from_slice::<IntervalFile>(&bytes) {
                    Ok(existing) => existing.points,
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
                },
                Err(err) if err.kind() == std::io::ErrorKind::NotFound => Vec::new(),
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
            for dp in existing_points {
                let key = series_merge_key(&dp);
                merge_data_point(&mut series_map, key, dp);
            }

            let mut bucket_accepted = Vec::with_capacity(bucket.len());
            for pt in bucket {
                let ts_ns = if pt.time_unix_nano == 0 {
                    now_ns
                } else {
                    pt.time_unix_nano
                };
                let value = match &pt.data {
                    OtlpMetricData::Gauge(n) => PointValue::Gauge(*n),
                    OtlpMetricData::Sum { value, .. } => PointValue::Sum(*value),
                    OtlpMetricData::ExpHistogram { histogram, .. } => {
                        PointValue::ExpHistogram(histogram.clone())
                    }
                };
                let attrs: serde_json::Map<String, Value> = pt
                    .attributes
                    .iter()
                    .map(|(k, v)| (k.clone(), v.clone()))
                    .collect();
                let dp = DataPoint {
                    name: pt.name.to_string(),
                    attributes: attrs,
                    start_time_unix_nano: start_ns,
                    time_unix_nano: ts_ns,
                    value,
                };
                let key = series_merge_key(&dp);
                if !series_map.contains_key(&key) && series_map.len() >= MAX_POINTS_PER_INTERVAL {
                    self.metrics_dropped.fetch_add(1, Ordering::Relaxed);
                    outcome.rejected += 1;
                    outcome.set_error("metric interval series cap exceeded");
                    continue;
                }
                merge_data_point(&mut series_map, key, dp);
                bucket_accepted.push(pt);
            }

            if bucket_accepted.is_empty() {
                continue;
            }

            let file = IntervalFile {
                schema: "clio-metric-interval".into(),
                emitter: emitter.clone(),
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
                computed_unix_nano: now_ns,
                points: series_map.into_values().collect(),
            };

            match atomic_write_private_json(&path, &file) {
                Ok(()) => {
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

    /// Enforce metric retention and `storage.global_max_bytes` using owner-coordinated eviction.
    ///
    /// Returns `true` when total storage is within `global_max_bytes`, or `false` if disk usage
    /// still exceeds the global budget after evicting all finalized segments and metric intervals.
    pub fn enforce_global_cap(&self) -> bool {
        let now_ms = now_epoch_ms();
        self.last_cap_check_ms.store(now_ms, Ordering::Relaxed);

        // Step 1: enforce signals.metrics.max_age and signals.metrics.max_bytes.
        self.prune_metrics_retention(now_ms);

        // Step 2: check global cap across data_dir.
        let mut total = dir_bytes(&self.data_dir);
        while total > self.global_max_bytes {
            let mut oldest_log: Option<(u64, String)> = None;
            if let Ok(guard) = self.log_streams.lock() {
                for (slug, w) in guard.iter() {
                    if let Some((max_ts, _)) = w.oldest_evictable_segment()
                        && oldest_log.as_ref().is_none_or(|(t, _)| max_ts < *t)
                    {
                        oldest_log = Some((max_ts, slug.clone()));
                    }
                }
            }
            let mut oldest_trace: Option<(u64, String)> = None;
            if let Ok(guard) = self.trace_streams.lock() {
                for (slug, w) in guard.iter() {
                    if let Some((max_ts, _)) = w.oldest_evictable_segment()
                        && oldest_trace.as_ref().is_none_or(|(t, _)| max_ts < *t)
                    {
                        oldest_trace = Some((max_ts, slug.clone()));
                    }
                }
            }
            let oldest_metric = self.oldest_metric_interval_file();

            let mut victim: Option<EvictVictim> = None;
            if let Some((t, slug)) = oldest_log {
                victim = Some(EvictVictim::Log(t, slug));
            }
            if let Some((t, slug)) = oldest_trace
                && victim.as_ref().is_none_or(|v| {
                    t < match v {
                        EvictVictim::Log(vt, _)
                        | EvictVictim::Trace(vt, _)
                        | EvictVictim::Metric(vt, _, _) => *vt,
                    }
                })
            {
                victim = Some(EvictVictim::Trace(t, slug));
            }
            if let Some((t, path, sz)) = oldest_metric
                && victim.as_ref().is_none_or(|v| {
                    t < match v {
                        EvictVictim::Log(vt, _)
                        | EvictVictim::Trace(vt, _)
                        | EvictVictim::Metric(vt, _, _) => *vt,
                    }
                })
            {
                victim = Some(EvictVictim::Metric(t, path, sz));
            }

            let freed = match victim {
                Some(EvictVictim::Log(_, slug)) => self
                    .log_streams
                    .lock()
                    .ok()
                    .and_then(|g| {
                        g.get(&slug)
                            .and_then(|w| w.evict_oldest_segment().ok().flatten())
                    })
                    .unwrap_or(0),
                Some(EvictVictim::Trace(_, slug)) => self
                    .trace_streams
                    .lock()
                    .ok()
                    .and_then(|g| {
                        g.get(&slug)
                            .and_then(|w| w.evict_oldest_segment().ok().flatten())
                    })
                    .unwrap_or(0),
                Some(EvictVictim::Metric(_, path, sz)) => {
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
                None => 0,
            };

            if freed == 0 {
                break;
            }
            total = total.saturating_sub(freed);
        }

        // Re-measure accurately once after eviction.
        let final_total = dir_bytes(&self.data_dir);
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
        let mut files = list_metric_interval_files(&self.data_dir.join("metrics"));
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
    }

    fn oldest_metric_interval_file(&self) -> Option<(u64, PathBuf, u64)> {
        let _guard = self
            .metrics_state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        list_metric_interval_files(&self.data_dir.join("metrics"))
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

    fn enqueue_to_pool(
        &self,
        pool: &Mutex<BTreeMap<String, AsyncLogWriter>>,
        kind: &str,
        slug: &str,
        policy: &Policy,
        def: Arc<Definition>,
        record: &LogRecord,
    ) -> Option<PathBuf> {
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
            let opts = WriterOptions {
                flush_interval: Duration::from_secs(1),
                maintain_interval: Duration::from_mins(1),
                ..WriterOptions::default()
            };
            if let Ok(w) = open_writer(&dir, policy, &opts) {
                map.insert(key.clone(), w);
            } else {
                self.write_errors.fetch_add(1, Ordering::Relaxed);
                return None;
            }
        }
        let writer = map.get(&key)?;
        if writer.write_record(def, record) {
            Some(writer.dir().to_path_buf())
        } else {
            None
        }
    }
}

enum EvictVictim {
    Log(u64, String),
    Trace(u64, String),
    Metric(u64, PathBuf, u64),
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

fn merge_data_point(
    map: &mut BTreeMap<SeriesMergeKey, DataPoint>,
    key: SeriesMergeKey,
    dp: DataPoint,
) {
    use std::collections::btree_map::Entry;
    match map.entry(key) {
        Entry::Vacant(slot) => {
            slot.insert(dp);
        }
        Entry::Occupied(mut slot) => {
            let cur = slot.get_mut();
            match (&mut cur.value, dp.value) {
                (PointValue::Gauge(cur_n), PointValue::Gauge(new_n)) => {
                    if dp.time_unix_nano >= cur.time_unix_nano {
                        *cur_n = new_n;
                        cur.time_unix_nano = dp.time_unix_nano;
                    }
                }
                (PointValue::Sum(cur_n), PointValue::Sum(new_n)) => {
                    *cur_n = add_numbers(*cur_n, new_n);
                    cur.time_unix_nano = cur.time_unix_nano.max(dp.time_unix_nano);
                }
                (PointValue::ExpHistogram(cur_h), PointValue::ExpHistogram(new_h)) => {
                    let _ = cur_h.merge(&new_h);
                    cur.time_unix_nano = cur.time_unix_nano.max(dp.time_unix_nano);
                }
                _ => {}
            }
        }
    }
}

fn add_numbers(a: Number, b: Number) -> Number {
    if let (Some(ia), None, Some(ib), None) = (a.as_int, a.as_double, b.as_int, b.as_double) {
        if let Some(sum) = ia.checked_add(ib) {
            Number::int(sum)
        } else {
            Number::double(ia as f64 + ib as f64)
        }
    } else {
        let fa = a
            .as_double
            .or_else(|| a.as_int.map(|i| i as f64))
            .unwrap_or(0.0);
        let fb = b
            .as_double
            .or_else(|| b.as_int.map(|i| i as f64))
            .unwrap_or(0.0);
        Number::double(fa + fb)
    }
}

fn open_writer(
    dir: &Path,
    policy: &Policy,
    opts: &WriterOptions,
) -> Result<AsyncLogWriter, FsError> {
    AsyncLogWriter::open(dir, Some(policy.clone()), opts)
}

fn create_private_dir(path: &Path) -> Result<(), String> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::{DirBuilderExt, PermissionsExt};
        let mut builder = fs::DirBuilder::new();
        builder.recursive(true).mode(0o700);
        builder
            .create(path)
            .map_err(|e| format!("create dir `{}`: {e}", path.display()))?;
        let _ = fs::set_permissions(path, fs::Permissions::from_mode(0o700));
    }
    #[cfg(not(unix))]
    {
        fs::create_dir_all(path).map_err(|e| format!("create dir `{}`: {e}", path.display()))?;
    }
    Ok(())
}

fn open_private_file(path: &Path, create: bool) -> std::io::Result<File> {
    let mut opts = OpenOptions::new();
    opts.read(true).write(true).create(create);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        opts.mode(0o600);
    }
    opts.open(path)
}

fn atomic_write_private_json<T: Serialize>(path: &Path, value: &T) -> Result<(), String> {
    let tmp = path.with_file_name(format!(
        ".{}.{}.tmp",
        path.file_name().and_then(|n| n.to_str()).unwrap_or("file"),
        std::process::id()
    ));
    let bytes = serde_json::to_vec(value).map_err(|e| e.to_string())?;
    let write_res = (|| -> std::io::Result<()> {
        let mut opts = OpenOptions::new();
        opts.write(true).create(true).truncate(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            opts.mode(0o600);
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
    Ok(())
}

fn list_metric_interval_files(metrics_root: &Path) -> Vec<(u64, PathBuf, u64)> {
    let mut out = Vec::new();
    let Ok(emitters) = fs::read_dir(metrics_root) else {
        return out;
    };
    for emitter in emitters.flatten() {
        if !emitter.file_type().ok().is_some_and(|ft| ft.is_dir()) {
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
