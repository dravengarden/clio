//! Multi-service local storage manager for `clio serve`.
//!
//! Owns per-service `AsyncLogWriter` streams for logs and traces, writes
//! incoming OTLP metrics into `<data_dir>/metrics/otlp-<service>/` interval
//! files readable by `clio metrics`, enforces `storage.max_streams` and
//! `storage.global_max_bytes`, and tracks `/stats` counters.

use crate::config::{ClioConfig, TraceMode, parse_byte_size, parse_duration_ms};
use clio_core::{DataPoint, Definition, LogRecord, Number, PointValue};
use clio_fs::{
    AsyncLogWriter, Coverage, FsError, IntervalFile, IntervalStatus, Policy, WriterOptions,
    now_epoch_ms,
};
use clio_otlp::{OtlpMetricKind, OtlpMetricPoint, OtlpSpan, SpanStatusCode, service_name_from_def};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

const METRIC_INTERVAL_MS: u64 = 60_000;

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

/// Optional observer notified after records/metrics are ingested locally.
pub trait IngestObserver: Send + Sync {
    fn on_log(&self, service: &str, stream_dir: &Path, def: &Definition, record: &LogRecord);
    fn on_metric(&self, point: &OtlpMetricPoint);
    fn sink_stats(&self) -> Vec<RemoteSinkStats>;
}

/// Sanitize a `service.name` into a safe single-component directory slug.
#[must_use]
pub fn sanitize_service_slug(raw: &str) -> String {
    let mut slug = String::with_capacity(raw.len().min(64));
    for ch in raw.trim().chars() {
        if slug.len() >= 64 {
            break;
        }
        if ch.is_ascii_alphanumeric() || matches!(ch, '.' | '_' | '-') {
            slug.push(ch);
        } else {
            slug.push('_');
        }
    }
    let trimmed = slug.trim_matches('.');
    if trimmed.is_empty() || trimmed == "_other" {
        "unknown".into()
    } else {
        trimmed.to_owned()
    }
}

pub struct StreamManager {
    data_dir: PathBuf,
    global_max_bytes: u64,
    max_streams: usize,
    logs_enabled: bool,
    metrics_enabled: bool,
    traces_mode: TraceMode,
    slow_threshold_ms: f64,
    logs_policy: Policy,
    traces_policy: Policy,
    started_at: Instant,
    log_streams: Mutex<BTreeMap<String, AsyncLogWriter>>,
    trace_streams: Mutex<BTreeMap<String, AsyncLogWriter>>,
    metrics_lock: Mutex<()>,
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

impl StreamManager {
    pub fn open(
        cfg: &ClioConfig,
        observer: Option<Arc<dyn IngestObserver>>,
    ) -> Result<Self, String> {
        let data_dir = cfg.storage.data_dir.clone();
        std::fs::create_dir_all(data_dir.join("logs"))
            .map_err(|e| format!("create logs dir: {e}"))?;
        std::fs::create_dir_all(data_dir.join("traces"))
            .map_err(|e| format!("create traces dir: {e}"))?;
        std::fs::create_dir_all(data_dir.join("metrics"))
            .map_err(|e| format!("create metrics dir: {e}"))?;

        let global_max_bytes = parse_byte_size(&cfg.storage.global_max_bytes)?;
        let logs_max_age_ms = parse_duration_ms(&cfg.signals.logs.max_age)?;
        let logs_max_bytes = parse_byte_size(&cfg.signals.logs.max_bytes_per_stream)?;
        let seg_bytes = parse_byte_size(&cfg.signals.logs.segment_bytes)?;
        let rotate_ms = parse_duration_ms(&cfg.signals.logs.rotate_interval)?;
        let traces_max_age_ms = parse_duration_ms(&cfg.signals.traces.max_age)?;
        let traces_max_bytes = parse_byte_size(&cfg.signals.traces.max_bytes_per_stream)?;

        let logs_policy = Policy {
            retain_seconds: (logs_max_age_ms / 1000).max(60),
            max_bytes: logs_max_bytes,
            segment_bytes: seg_bytes,
            rotate_seconds: (rotate_ms / 1000).max(60),
            zstd_level: 3,
        };
        let traces_policy = Policy {
            retain_seconds: (traces_max_age_ms / 1000).max(60),
            max_bytes: traces_max_bytes,
            segment_bytes: seg_bytes.min(traces_max_bytes),
            rotate_seconds: (rotate_ms / 1000).max(60),
            zstd_level: 3,
        };

        Ok(Self {
            data_dir,
            global_max_bytes,
            max_streams: cfg.storage.max_streams.max(1),
            logs_enabled: cfg.signals.logs.enabled,
            metrics_enabled: cfg.signals.metrics.enabled,
            traces_mode: cfg.signals.traces.mode,
            slow_threshold_ms: cfg.signals.traces.slow_threshold_ms as f64,
            logs_policy,
            traces_policy,
            started_at: Instant::now(),
            log_streams: Mutex::new(BTreeMap::new()),
            trace_streams: Mutex::new(BTreeMap::new()),
            metrics_lock: Mutex::new(()),
            observer,
            logs_accepted: AtomicU64::new(0),
            logs_dropped: AtomicU64::new(0),
            metrics_accepted: AtomicU64::new(0),
            metrics_dropped: AtomicU64::new(0),
            traces_accepted: AtomicU64::new(0),
            traces_dropped_by_policy: AtomicU64::new(0),
            traces_dropped_overflow: AtomicU64::new(0),
            write_errors: AtomicU64::new(0),
        })
    }

    #[must_use]
    pub fn data_dir(&self) -> &Path {
        &self.data_dir
    }

    #[must_use]
    pub fn uptime_seconds(&self) -> u64 {
        self.started_at.elapsed().as_secs()
    }

    /// Ingest decoded OTLP log records into per-service `clio-fs` streams.
    pub fn ingest_logs(&self, records: Vec<(Arc<Definition>, LogRecord)>, rejected: u64) {
        if rejected > 0 {
            self.logs_dropped.fetch_add(rejected, Ordering::Relaxed);
        }
        if !self.logs_enabled {
            self.logs_dropped
                .fetch_add(records.len() as u64, Ordering::Relaxed);
            return;
        }
        for (def, rec) in records {
            let service = service_name_from_def(&def);
            let slug = sanitize_service_slug(&service);
            let stream_dir = self.stream_dir_for("logs", &slug);
            let accepted = self.enqueue_to_pool(
                &self.log_streams,
                "logs",
                &slug,
                &self.logs_policy,
                Arc::clone(&def),
                &rec,
            );
            if accepted {
                self.logs_accepted.fetch_add(1, Ordering::Relaxed);
                if let Some(obs) = &self.observer {
                    obs.on_log(&service, &stream_dir, &def, &rec);
                }
            } else {
                self.logs_dropped.fetch_add(1, Ordering::Relaxed);
            }
        }
    }

    /// Ingest decoded OTLP spans subject to `signals.traces.mode`.
    pub fn ingest_traces(&self, spans: Vec<(Arc<Definition>, OtlpSpan)>, rejected: u64) {
        if rejected > 0 {
            self.traces_dropped_overflow
                .fetch_add(rejected, Ordering::Relaxed);
        }
        if self.traces_mode == TraceMode::Off {
            self.traces_dropped_by_policy
                .fetch_add(spans.len() as u64, Ordering::Relaxed);
            return;
        }
        let summary_only = matches!(self.traces_mode, TraceMode::Summary | TraceMode::ErrorsSlow);
        for (def, span) in spans {
            if self.traces_mode == TraceMode::ErrorsSlow {
                let is_err = span.status_code == SpanStatusCode::Error;
                let is_slow = span.duration_ms() >= self.slow_threshold_ms;
                if !is_err && !is_slow {
                    self.traces_dropped_by_policy
                        .fetch_add(1, Ordering::Relaxed);
                    continue;
                }
            }
            let service = service_name_from_def(&def);
            let slug = sanitize_service_slug(&service);
            let rec = span.to_log_record(summary_only);
            let accepted = self.enqueue_to_pool(
                &self.trace_streams,
                "traces",
                &slug,
                &self.traces_policy,
                def,
                &rec,
            );
            if accepted {
                self.traces_accepted.fetch_add(1, Ordering::Relaxed);
            } else {
                self.traces_dropped_overflow.fetch_add(1, Ordering::Relaxed);
            }
        }
    }

    /// Ingest decoded OTLP metric points into `<data_dir>/metrics/otlp-<service>/`.
    pub fn ingest_metrics(&self, points: Vec<OtlpMetricPoint>, rejected: u64) {
        if rejected > 0 {
            self.metrics_dropped.fetch_add(rejected, Ordering::Relaxed);
        }
        if !self.metrics_enabled {
            self.metrics_dropped
                .fetch_add(points.len() as u64, Ordering::Relaxed);
            return;
        }
        if points.is_empty() {
            return;
        }

        // Notify remote observer first (non-blocking bounded enqueue).
        if let Some(obs) = &self.observer {
            for pt in &points {
                obs.on_metric(pt);
            }
        }

        let _guard = self
            .metrics_lock
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let now_ns = now_epoch_ms().saturating_mul(1_000_000);
        // Group points by (emitter, bucket k).
        let mut grouped: BTreeMap<(String, u64), Vec<DataPoint>> = BTreeMap::new();
        for pt in points {
            let slug = sanitize_service_slug(&pt.service);
            let emitter = format!("otlp-{slug}");
            let ts_ms = pt.time_unix_nano / 1_000_000;
            let k = ts_ms / METRIC_INTERVAL_MS;
            let start_ns = if pt.start_time_unix_nano > 0 {
                pt.start_time_unix_nano
            } else {
                k.saturating_mul(METRIC_INTERVAL_MS)
                    .saturating_mul(1_000_000)
            };
            let end_ns = k
                .saturating_add(1)
                .saturating_mul(METRIC_INTERVAL_MS)
                .saturating_mul(1_000_000);
            let val = match pt.kind {
                OtlpMetricKind::Gauge => PointValue::Gauge(Number::double(pt.value)),
                OtlpMetricKind::Sum | OtlpMetricKind::Histogram => {
                    PointValue::Sum(Number::double(pt.value))
                }
            };
            grouped.entry((emitter, k)).or_default().push(DataPoint {
                name: pt.name,
                attributes: pt.attributes.into_iter().collect(),
                start_time_unix_nano: start_ns,
                time_unix_nano: end_ns,
                value: val,
            });
        }

        for ((emitter, k), new_points) in grouped {
            let dir = self.data_dir.join("metrics").join(&emitter);
            if std::fs::create_dir_all(&dir).is_err() {
                self.write_errors.fetch_add(1, Ordering::Relaxed);
                self.metrics_dropped
                    .fetch_add(new_points.len() as u64, Ordering::Relaxed);
                continue;
            }
            let path = dir.join(format!("{k:020}.json"));
            let mut merged = if let Ok(raw) = std::fs::read_to_string(&path)
                && let Ok(existing) = serde_json::from_str::<IntervalFile>(&raw)
            {
                existing.points
            } else {
                Vec::new()
            };
            let added = new_points.len() as u64;
            merged.extend(new_points);
            let file = IntervalFile {
                schema: "clio-metric-interval".into(),
                emitter: emitter.clone(),
                job_hash: "otlp-ingest".into(),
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
                points: merged,
            };
            let tmp = dir.join(format!(".{k:020}.{}.tmp", std::process::id()));
            let ok = serde_json::to_vec(&file)
                .ok()
                .and_then(|bytes| std::fs::write(&tmp, bytes).ok())
                .and_then(|()| std::fs::rename(&tmp, &path).ok())
                .is_some();
            if ok {
                self.metrics_accepted.fetch_add(added, Ordering::Relaxed);
            } else {
                let _ = std::fs::remove_file(&tmp);
                self.write_errors.fetch_add(1, Ordering::Relaxed);
                self.metrics_dropped.fetch_add(added, Ordering::Relaxed);
            }
        }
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

    /// Enforce `storage.global_max_bytes` by removing oldest cold `.jsonl.zst` segments across streams.
    pub fn enforce_global_cap(&self) {
        let mut total = dir_bytes(&self.data_dir);
        if total <= self.global_max_bytes {
            return;
        }
        let mut cold_segments: Vec<(std::time::SystemTime, u64, PathBuf, PathBuf)> = Vec::new();
        for sub in ["logs", "traces"] {
            let base = self.data_dir.join(sub);
            let Ok(entries) = std::fs::read_dir(&base) else {
                continue;
            };
            for stream in entries.flatten() {
                let Ok(files) = std::fs::read_dir(stream.path()) else {
                    continue;
                };
                for file in files.flatten() {
                    let p = file.path();
                    if p.file_name()
                        .and_then(|n| n.to_str())
                        .is_some_and(|n| n.starts_with("seg-") && n.ends_with(".jsonl.zst"))
                        && let Ok(meta) = file.metadata()
                    {
                        let mtime = meta.modified().unwrap_or(std::time::UNIX_EPOCH);
                        let idx = p.with_file_name(
                            p.file_name()
                                .unwrap_or_default()
                                .to_string_lossy()
                                .replace(".jsonl.zst", ".idx.json"),
                        );
                        cold_segments.push((mtime, meta.len(), p, idx));
                    }
                }
            }
        }
        cold_segments.sort_by_key(|(mtime, _, _, _)| *mtime);
        for (_, size, seg, idx) in cold_segments {
            if total <= self.global_max_bytes {
                break;
            }
            if std::fs::remove_file(&seg).is_ok() {
                let _ = std::fs::remove_file(&idx);
                total = total.saturating_sub(size);
            }
        }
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
    ) -> bool {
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
                return false;
            }
        }
        map.get(&key).is_some_and(|w| w.write_record(def, record))
    }
}

fn open_writer(
    dir: &Path,
    policy: &Policy,
    opts: &WriterOptions,
) -> Result<AsyncLogWriter, FsError> {
    AsyncLogWriter::open(dir, Some(policy.clone()), opts)
}

fn dir_bytes(path: &Path) -> u64 {
    let Ok(entries) = std::fs::read_dir(path) else {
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
        let Ok(entries) = std::fs::read_dir(data_dir.join(sub)) else {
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
