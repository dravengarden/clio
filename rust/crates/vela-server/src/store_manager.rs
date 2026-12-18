//! Multi-service local storage manager for `vela serve`.
//!
//! Owns per-service `AsyncLogWriter` streams for logs and traces, writes
//! incoming OTLP metrics to the versioned raw store, enforces `storage.max_streams`,
//! `signals.metrics.*`, and `storage.global_max_bytes`, and tracks `/stats`.

use crate::config::{TraceMode, VelaConfig, parse_byte_size, parse_duration_ms};
use crate::limits::{Limits, LimitsStats};
use crate::series_cache::{Points, SeriesCache};
use serde::{Deserialize, Serialize};
#[cfg(test)]
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::fs::{self, File};
use std::io::Read;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, RwLock};
use std::time::{Duration, Instant};
use vela_core::{Definition, LogRecord};
use vela_fs::{
    AsyncLogWriter, DiskBudgetGuard, DiskBudgetHook, EvidenceAccess, FsError, IntervalFile,
    JobRecord, LogPosition, OTLP_INGEST_JOB_HASH, Policy, SegmentMeta, StoredLine, WriteOutcome,
    WriterOptions, evict_oldest_raw_with_delta_and_lock_access,
    evict_oldest_segment_with_delta_and_lock_access, has_committed_stream_data,
    is_legacy_stream_dir, list_evictable_segments_dir, now_epoch_ms, oldest_evictable_raw_dir,
    reclaimable_stream_bytes, reconcile_dormant_indexless_segments,
    retain_unopened_age_only_with_access, stream_has_watermark, stream_watermark_covers,
    try_lock_stream_dir, valid_interval, validate_otlp_job_record,
};
use vela_fs::{fs_security, raw};
use vela_otlp::{OtlpMetricPoint, OtlpSpan, SpanProjection, service_name_from_def};

#[cfg(test)]
use std::sync::Weak;
#[cfg(test)]
use vela_core::{DataPoint, Number, PointValue};
#[cfg(test)]
use vela_fs::{
    Coverage, INTERVAL_SCHEMA_V2, IntervalStatus, METRICS_LOSS_FILE, is_otlp_emitter_dir,
    normalize_legacy_otlp_point, read_metric_loss_ledger,
};
#[cfg(test)]
use vela_otlp::{AggregationTemporality, OtlpMetricData};
const METRIC_INTERVAL_MS: u64 = 60_000;
/// What an open stream holds without records: file buffers and the index of the
/// active file.
const WRITER_MEMORY: u64 = 64 * 1024;
/// Bounded headroom held back from regular write admission so background retention's `pruned.json`
/// replacement never exceeds `global_max_bytes` at a full cap (R13#14).
const RETENTION_WATERMARK_RESERVE: u64 = 1024;
#[cfg(test)]
const MAX_POINTS_PER_INTERVAL: usize = 2_000;
/// Temporary watermark file workspace reserved during stream segment/raw evictions (R16#23).
const STREAM_WM_TEMP_BYTES: u64 = 1024;
/// Dedicated preallocated watermark workspace budget permitted strictly for over-quota reclamation
/// when an existing store exceeds a newly lowered `global_max_bytes` cap (R17#9).
const RECLAMATION_WM_BUDGET: u64 = 16 * 1024;

const MAX_INTERVAL_FILE_BYTES: usize = 4 * 1024 * 1024;
#[cfg(test)]
const MAX_METRIC_NAME_BYTES: usize = 256;
#[cfg(test)]
const MAX_METRIC_UNIT_BYTES: usize = 64;
#[cfg(test)]
const MAX_SERVICE_NAME_BYTES: usize = 128;
#[cfg(test)]
use vela_core::raw::add_numbers_exact;
#[cfg(test)]
const MAX_METRIC_BUCKETS_PER_REQUEST: usize = 128;
#[cfg(test)]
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
    #[serde(default)]
    pub limits: LimitsStats,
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

/// Additive HTTP response header carrying the bound append position for a fully accepted
/// single-stream log batch arriving over the Unix pull socket.
pub const HEADER_LOG_POSITION: &str = "Vela-Log-Position";

/// Durable log sync watermark or append receipt for one admitted stream.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct StreamSyncPosition {
    pub stream: String,
    pub epoch: String,
    pub generation: u64,
    pub end_byte: u64,
}

impl<'de> Deserialize<'de> for StreamSyncPosition {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct RawStreamSyncPosition {
            stream: String,
            epoch: String,
            generation: u64,
            end_byte: u64,
        }
        let raw = RawStreamSyncPosition::deserialize(deserializer)?;
        let pos = Self {
            stream: raw.stream,
            epoch: raw.epoch,
            generation: raw.generation,
            end_byte: raw.end_byte,
        };
        pos.validate().map_err(serde::de::Error::custom)?;
        Ok(pos)
    }
}

impl StreamSyncPosition {
    /// Enforce the exact `OpenAPI` / wire contract schema invariants (`stream`, `epoch`,
    /// `generation >= 1`, `end_byte >= 1`, excluding `_other`).
    pub fn validate(&self) -> Result<(), String> {
        if self.stream.is_empty()
            || self.stream.len() > 128
            || self.stream == "_other"
            || !self.stream.bytes().all(|b| {
                b.is_ascii_lowercase() || b.is_ascii_digit() || matches!(b, b'.' | b'_' | b'-')
            })
        {
            return Err("invalid stream identifier in StreamSyncPosition".into());
        }
        if !(16..=64).contains(&self.epoch.len())
            || !self
                .epoch
                .bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
        {
            return Err("invalid epoch identifier in StreamSyncPosition".into());
        }
        if self.generation == 0 || self.end_byte == 0 {
            return Err("generation and end_byte must be >= 1".into());
        }
        Ok(())
    }

    /// Return `true` iff both `self` and `receipt` satisfy schema constraints AND `self`
    /// (a durable `synced_through` watermark) proves durability of `receipt` (matching `stream`
    /// and `epoch`, and `(generation, end_byte)` at or beyond `receipt`). Never compares invalid
    /// positions or across streams/epochs.
    #[must_use]
    pub fn covers(&self, receipt: &Self) -> bool {
        self.validate().is_ok()
            && receipt.validate().is_ok()
            && self.stream == receipt.stream
            && self.epoch == receipt.epoch
            && (self.generation, self.end_byte) >= (receipt.generation, receipt.end_byte)
    }

    /// Format as the canonical `Vela-Log-Position` HTTP header value.
    #[must_use]
    pub fn to_header_value(&self) -> String {
        format!(
            "stream={}; epoch={}; generation={}; end_byte={}",
            self.stream, self.epoch, self.generation, self.end_byte
        )
    }

    /// Strictly parse a `Vela-Log-Position` HTTP header value.
    pub fn parse_header_value(raw: &str) -> Result<Self, String> {
        let parts: Vec<&str> = raw.split("; ").collect();
        if parts.len() != 4 {
            return Err("expected 4 semicolon-delimited fields in Vela-Log-Position".into());
        }
        let stream = parts[0]
            .strip_prefix("stream=")
            .ok_or_else(|| "missing stream field".to_owned())?;
        let epoch = parts[1]
            .strip_prefix("epoch=")
            .ok_or_else(|| "missing epoch field".to_owned())?;
        let gen_s = parts[2]
            .strip_prefix("generation=")
            .ok_or_else(|| "missing generation field".to_owned())?;
        let end_s = parts[3]
            .strip_prefix("end_byte=")
            .ok_or_else(|| "missing end_byte field".to_owned())?;
        if gen_s.starts_with('0') || !gen_s.bytes().all(|b| b.is_ascii_digit()) {
            return Err("invalid generation integer in Vela-Log-Position".into());
        }
        if end_s.starts_with('0') || !end_s.bytes().all(|b| b.is_ascii_digit()) {
            return Err("invalid end_byte integer in Vela-Log-Position".into());
        }
        let generation: u64 = gen_s
            .parse()
            .map_err(|_| "generation overflows u64".to_owned())?;
        let end_byte: u64 = end_s
            .parse()
            .map_err(|_| "end_byte overflows u64".to_owned())?;
        let pos = Self {
            stream: stream.to_owned(),
            epoch: epoch.to_owned(),
            generation,
            end_byte,
        };
        pos.validate()?;
        Ok(pos)
    }
}

/// Deterministic proof-set membership for `storage.synced_through` and `Vela-Log-Position`:
/// excludes `_other` and caps membership to the first `max_streams` admitted streams in
/// deterministic `BTreeSet` order so lowering `max_streams` below existing streams on disk
/// never issues receipts for streams truncated out of `GET /stats` (#5).
fn stream_in_bounded_proof_set(known: &BTreeSet<String>, stream: &str, max_streams: usize) -> bool {
    stream != "_other" && known.iter().take(max_streams).any(|s| s == stream)
}

#[derive(Debug, Clone, Copy)]
pub(crate) struct DiskStats {
    total_bytes: u64,
    oldest_record_unix_ms: Option<u64>,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct StorageStats {
    pub streams: usize,
    pub total_bytes: u64,
    pub oldest_record_unix_ms: Option<u64>,
    pub actual_retention_hours: Option<f64>,
    pub write_errors: u64,
    #[serde(default)]
    pub synced_through: Vec<StreamSyncPosition>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub raw_synced_through: Option<raw::Position>,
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
    /// Forces a retryable HTTP 503 response when ZERO updates from this request became visible
    /// on disk (safe for OTLP exporter retry, R9#4, R11#1).
    pub retryable_storage_failure: bool,
    /// Forces a NON-retryable HTTP 500 response when a storage/sync/loss-ledger failure occurred
    /// AFTER at least one update from this request became visible on disk (prevents retry
    /// double-counting of committed sums/histograms, R11#1).
    pub nonretryable_storage_failure: bool,
    /// Bound log append receipt populated ONLY when a single dedicated log stream
    /// accepted the entire batch without overflow routing, partial success, or errors.
    pub log_position: Option<StreamSyncPosition>,
    pub metric_position: Option<raw::Position>,
    pub error_message: Option<String>,
}

impl IngestOutcome {
    /// Shared with the OTLP response path so retryable batches never publish
    /// trace side effects that would be replayed by the exporter.
    pub(crate) fn should_retry(&self) -> bool {
        !self.nonretryable_storage_failure
            && (self.retryable_storage_failure || (self.storage_failed > 0 && self.accepted == 0))
    }

    fn set_error(&mut self, msg: impl Into<String>) {
        if self.error_message.is_none() {
            self.error_message = Some(msg.into());
        }
    }
}

/// Optional observer notified strictly after records/metrics are durably accepted locally.
/// Uses shared `Arc` references so multiple sinks never deep-copy on the ingest path.
pub trait IngestObserver: Send + Sync {
    fn on_transition(
        &self,
        _rule: &vela_compute::RuleV1,
        _event: &vela_compute::Transition,
        _root: &Path,
    ) {
    }
    fn on_log(
        &self,
        service: &str,
        stream_dir: &Path,
        def: &Arc<Definition>,
        record: &Arc<LogRecord>,
    );
    fn on_metric(&self, point: &Arc<OtlpMetricPoint>);
    fn sink_stats(&self) -> Vec<RemoteSinkStats>;
    /// Records that wait for a remote sink.
    fn queued_bytes(&self) -> u64 {
        0
    }
}

pub use vela_core::sanitize_service_slug;

/// What became of one slice of metric compaction.
#[derive(Debug, PartialEq)]
pub(crate) enum Slice {
    /// Rest this long before the next one.
    Done(Duration),
    /// It is not its turn yet.
    Waits,
    Failed,
}

struct StreamPool {
    open: BTreeMap<String, Arc<AsyncLogWriter>>,
    /// Committed + in-flight provisional dedicated stream slugs (excluding `_other`), seeded
    /// on startup only from directories with actual committed stream data (R10#16).
    known: BTreeSet<String>,
    /// Reference-counted in-flight claims for slugs not yet promoted by a successful write (R10#15).
    provisional_refs: HashMap<String, usize>,
    /// Slugs whose directory was freshly created from `NotFound` by this daemon before first commit (R17#1).
    created_dirs: HashSet<String>,
    /// Per-destination serialization locks so cold writer open/recovery runs outside the global
    /// `StreamPool` mutex without blocking hot-path streams (R16#28).
    opening: HashMap<String, Arc<Mutex<()>>>,
    /// Set by `close_writers` during shutdown so late in-flight requests cannot reopen writers (R7#21).
    closed: bool,
}

struct DiskReservation {
    acct: Arc<Mutex<DiskAccounting>>,
    bytes: u64,
    is_watermark: bool,
}

impl DiskReservation {
    fn release(&mut self, delta: u64) {
        let take = delta.min(self.bytes);
        if take > 0 {
            self.bytes -= take;
            let mut g = self
                .acct
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if self.is_watermark {
                g.watermark_reserved_bytes = g.watermark_reserved_bytes.saturating_sub(take);
            } else {
                g.reserved_bytes = g.reserved_bytes.saturating_sub(take);
            }
        }
    }

    /// Release `delta` while the caller ALREADY holds `disk_acct` (R10#9).
    fn release_locked(&mut self, g: &mut DiskAccounting, delta: u64) {
        let take = delta.min(self.bytes);
        if take > 0 {
            self.bytes -= take;
            if self.is_watermark {
                g.watermark_reserved_bytes = g.watermark_reserved_bytes.saturating_sub(take);
            } else {
                g.reserved_bytes = g.reserved_bytes.saturating_sub(take);
            }
        }
    }

    /// Split `amount` reserved bytes into a separate reservation guard without touching `disk_acct` (R15#1).
    #[cfg(test)]
    fn split(&mut self, amount: u64) -> DiskReservation {
        let take = amount.min(self.bytes);
        self.bytes -= take;
        DiskReservation {
            acct: Arc::clone(&self.acct),
            bytes: take,
            is_watermark: self.is_watermark,
        }
    }
}

impl Drop for DiskReservation {
    fn drop(&mut self) {
        if self.bytes > 0 {
            let mut g = self
                .acct
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if self.is_watermark {
                g.watermark_reserved_bytes = g.watermark_reserved_bytes.saturating_sub(self.bytes);
            } else {
                g.reserved_bytes = g.reserved_bytes.saturating_sub(self.bytes);
            }
            self.bytes = 0;
        }
    }
}

/// Leaf-level atomic disk accounting holding BOTH committed `total_bytes` and `reserved_bytes`
/// under one lock so admission never mixes snapshots across concurrent transfers (R10#9).
struct DiskAccounting {
    limits: Arc<Limits>,
    total_bytes: u64,
    reserved_bytes: u64,
    /// Dedicated watermark workspace reserved for over-quota reclamation (capped at
    /// `RECLAMATION_WM_BUDGET`, never usable by regular data admission, R17#9).
    watermark_reserved_bytes: u64,
    /// Pending bytes requested by the active slow-path eviction holder, kept separate from
    /// `reserved_bytes` so watermark workspace checks see only committed + already-admitted bytes
    /// while fast-path writers still respect it (R16#3).
    evict_pending_bytes: u64,
    write_gen: u64,
    in_flight_commits: u64,
    /// Set when a reconciliation scan overlapped an in-flight commit or a failed writer open
    /// left untracked metadata so the next admission reconciles cleanly (R7#11, R10#18).
    needs_reconcile: bool,
    /// Directories whose post-unlink `sync_dir` failed (dir -> dirtying `write_gen`); reconciliation
    /// retries all pending dirs before clearing `needs_reconcile` or crediting freed space (R16#8, R17#6).
    pending_unlink_sync_dirs: HashMap<PathBuf, u64>,
}

struct EvictPendingGuard {
    acct: Arc<Mutex<DiskAccounting>>,
    bytes: u64,
}

impl EvictPendingGuard {
    fn promote_if_fits(
        mut self,
        write_cap: u64,
        writers_closed: &AtomicBool,
    ) -> Option<DiskReservation> {
        let bytes = self.bytes;
        self.bytes = 0;
        let mut g = self
            .acct
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        g.evict_pending_bytes = g.evict_pending_bytes.saturating_sub(bytes);
        if writers_closed.load(Ordering::Acquire)
            || g.needs_reconcile
            || !g.pending_unlink_sync_dirs.is_empty()
        {
            return None;
        }
        if g.total_bytes
            .saturating_add(g.reserved_bytes)
            .saturating_add(g.evict_pending_bytes)
            .saturating_add(bytes)
            <= write_cap
        {
            g.reserved_bytes = g.reserved_bytes.saturating_add(bytes);
            Some(DiskReservation {
                acct: Arc::clone(&self.acct),
                bytes,
                is_watermark: false,
            })
        } else {
            None
        }
    }
}

impl Drop for EvictPendingGuard {
    fn drop(&mut self) {
        if self.bytes > 0 {
            let mut g = self
                .acct
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            g.evict_pending_bytes = g.evict_pending_bytes.saturating_sub(self.bytes);
            self.bytes = 0;
        }
    }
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
    #[cfg(test)]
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

    fn commit_delta(mut self, added: u64, removed: u64) {
        let mut g = self
            .acct
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if added > 0 || removed > 0 {
            g.total_bytes = g.total_bytes.saturating_add(added).saturating_sub(removed);
            g.write_gen = g.write_gen.wrapping_add(1);
        }
        g.in_flight_commits = g.in_flight_commits.saturating_sub(1);
        self.finished = true;
    }

    /// Atomically add `written_bytes` to `total_bytes` and release `release_reserved` from `res`
    /// under `disk_acct` (R9#9, R10#9).
    fn commit_delta_releasing(
        mut self,
        added_bytes: u64,
        removed_bytes: u64,
        release_reserved: u64,
        res: &mut DiskReservation,
    ) {
        let mut g = self
            .acct
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        g.limits.wrote(added_bytes);
        if added_bytes > 0 || removed_bytes > 0 {
            g.total_bytes = g
                .total_bytes
                .saturating_add(added_bytes)
                .saturating_sub(removed_bytes);
            g.write_gen = g.write_gen.wrapping_add(1);
        }
        res.release_locked(&mut g, release_reserved);
        g.in_flight_commits = g.in_flight_commits.saturating_sub(1);
        self.finished = true;
    }

    fn commit_replace_releasing(
        mut self,
        new_len: u64,
        old_len: u64,
        extra_meta_bytes: u64,
        res: Option<&mut DiskReservation>,
    ) {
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
        if let Some(r) = res {
            let all = r.bytes;
            r.release_locked(&mut g, all);
        }
        g.write_gen = g.write_gen.wrapping_add(1);
        g.in_flight_commits = g.in_flight_commits.saturating_sub(1);
        self.finished = true;
    }

    /// Atomically subtract `removed_bytes`, bump write generation, and exit in-flight commits (R12#6).
    fn commit_remove(mut self, removed_bytes: u64) {
        let mut g = self
            .acct
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        g.total_bytes = g.total_bytes.saturating_sub(removed_bytes);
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

struct BgBudgetGuard {
    acct: Arc<Mutex<DiskAccounting>>,
    bytes: u64,
    is_watermark: bool,
    settled: bool,
}

fn release_bg_bytes_locked(g: &mut DiskAccounting, bytes: &mut u64, is_watermark: bool) {
    if is_watermark {
        g.watermark_reserved_bytes = g.watermark_reserved_bytes.saturating_sub(*bytes);
    } else {
        g.reserved_bytes = g.reserved_bytes.saturating_sub(*bytes);
    }
    *bytes = 0;
}

impl DiskBudgetGuard for BgBudgetGuard {
    fn settle(mut self: Box<Self>, added: u64, removed: u64) {
        if !self.settled {
            let mut g = self
                .acct
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            g.limits.wrote(added);
            g.total_bytes = g.total_bytes.saturating_add(added).saturating_sub(removed);
            release_bg_bytes_locked(&mut g, &mut self.bytes, self.is_watermark);
            g.in_flight_commits = g.in_flight_commits.saturating_sub(1);
            g.write_gen = g.write_gen.wrapping_add(1);
            self.settled = true;
        }
    }

    fn mark_dirty(mut self: Box<Self>) {
        if !self.settled {
            let mut g = self
                .acct
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            g.needs_reconcile = true;
            release_bg_bytes_locked(&mut g, &mut self.bytes, self.is_watermark);
            g.in_flight_commits = g.in_flight_commits.saturating_sub(1);
            g.write_gen = g.write_gen.wrapping_add(1);
            self.settled = true;
        }
    }
}

impl Drop for BgBudgetGuard {
    fn drop(&mut self) {
        if !self.settled {
            let mut g = self
                .acct
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            g.needs_reconcile = true;
            release_bg_bytes_locked(&mut g, &mut self.bytes, self.is_watermark);
            g.in_flight_commits = g.in_flight_commits.saturating_sub(1);
            g.write_gen = g.write_gen.wrapping_add(1);
            self.settled = true;
        }
    }
}

/// Coordinates `AsyncLogWriter` compression & retention with `StreamManager`'s global disk cap
/// and atomic accounting generation (R10#19, R11#7, R11#8, R17#6, R17#9).
struct ManagerDiskHook {
    limits: Arc<Limits>,
    acct: Arc<Mutex<DiskAccounting>>,
    global_max_bytes: u64,
    global_cap_exceeded: Arc<AtomicBool>,
    writers_closed: Arc<AtomicBool>,
}

impl DiskBudgetHook for ManagerDiskHook {
    fn start_background(&self, waited: Duration) -> Option<Box<dyn std::any::Any + Send>> {
        let turn = self.limits.start_background(waited)?;
        Some(Box::new(turn))
    }

    fn rest(&self, bytes: u64, cpu: Duration) -> Option<Duration> {
        Some(self.limits.rest(bytes, cpu))
    }

    fn try_reserve(&self, bytes: u64) -> Option<Box<dyn DiskBudgetGuard>> {
        let write_cap = write_admission_cap(self.global_max_bytes);
        if bytes > write_cap || self.writers_closed.load(Ordering::Acquire) {
            return None;
        }
        let mut g = self
            .acct
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if g.needs_reconcile
            || !g.pending_unlink_sync_dirs.is_empty()
            || self.global_cap_exceeded.load(Ordering::Acquire)
            || self.writers_closed.load(Ordering::Acquire)
            || g.total_bytes
                .saturating_add(g.reserved_bytes)
                .saturating_add(g.evict_pending_bytes)
                .saturating_add(bytes)
                > write_cap
        {
            return None;
        }
        g.reserved_bytes = g.reserved_bytes.saturating_add(bytes);
        g.in_flight_commits += 1;
        Some(Box::new(BgBudgetGuard {
            acct: Arc::clone(&self.acct),
            bytes,
            is_watermark: false,
            settled: false,
        }))
    }

    fn begin_mutation(&self, workspace_bytes: u64) -> Option<Box<dyn DiskBudgetGuard>> {
        let mut g = self
            .acct
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if g.needs_reconcile || !g.pending_unlink_sync_dirs.is_empty() {
            return None;
        }
        if workspace_bytes == 0 {
            g.in_flight_commits += 1;
            return Some(Box::new(BgBudgetGuard {
                acct: Arc::clone(&self.acct),
                bytes: 0,
                is_watermark: false,
                settled: false,
            }));
        }
        if g.total_bytes
            .saturating_add(g.reserved_bytes)
            .saturating_add(workspace_bytes)
            <= self.global_max_bytes
        {
            g.reserved_bytes = g.reserved_bytes.saturating_add(workspace_bytes);
            g.in_flight_commits += 1;
            Some(Box::new(BgBudgetGuard {
                acct: Arc::clone(&self.acct),
                bytes: workspace_bytes,
                is_watermark: false,
                settled: false,
            }))
        } else if g.total_bytes > self.global_max_bytes
            && g.watermark_reserved_bytes.saturating_add(workspace_bytes) <= RECLAMATION_WM_BUDGET
        {
            g.watermark_reserved_bytes = g.watermark_reserved_bytes.saturating_add(workspace_bytes);
            g.in_flight_commits += 1;
            Some(Box::new(BgBudgetGuard {
                acct: Arc::clone(&self.acct),
                bytes: workspace_bytes,
                is_watermark: true,
                settled: false,
            }))
        } else {
            None
        }
    }
}

fn write_admission_cap(global_max_bytes: u64) -> u64 {
    if global_max_bytes >= 8192 {
        global_max_bytes.saturating_sub(RETENTION_WATERMARK_RESERVE)
    } else {
        global_max_bytes
    }
}

fn decode_loss(service: &str, ts: u64, count: u64) -> raw::Loss {
    let from = ts.saturating_sub(1) / 60_000_000_000 * 60_000_000_000;
    raw::Loss {
        cause: "OTLP decode rejection".into(),
        source: sanitize_service_slug(service),
        from_ns: from,
        through_ns: from.saturating_add(60_000_000_000),
        count,
    }
}
fn unknown_decode_loss(count: u64, received_ns: u64, max_age_ms: u64) -> raw::Loss {
    raw::Loss {
        cause: "unattributed OTLP decode rejection".into(),
        source: "*".into(),
        from_ns: received_ns.saturating_sub(max_age_ms.saturating_mul(1_000_000)),
        through_ns: received_ns.saturating_add(300_000_000_000),
        count,
    }
}
fn sha256(input: &[u8]) -> [u8; 32] {
    use sha2::{Digest, Sha256};
    Sha256::digest(input).into()
}

// Preserve sharing within a request without changing producer-owned definitions.
type ServiceCache = HashMap<
    usize,
    (
        Arc<str>,
        Arc<str>,
        Option<Box<vela_core::diagnostics::Redaction>>,
    ),
>;
fn scrub_definitions<T>(batch: &mut [(Arc<Definition>, T)]) -> ServiceCache {
    let mut services = ServiceCache::new();
    let mut cache = HashMap::new();
    for (d, _) in batch {
        let clean = cache.entry(Arc::as_ptr(d)).or_insert_with(|| {
            let mut clean = (**d).clone();
            let edits = vela_core::diagnostics::scrub_definition(&mut clean);
            let clean = Arc::new(clean);
            let slug = sanitize_service_slug(&service_name_from_def(d));
            services.insert(
                Arc::as_ptr(&clean) as usize,
                (service_name_from_def(&clean).into(), slug.into(), edits),
            );
            clean
        });
        *d = Arc::clone(clean);
    }
    services
}

/// A raw metric request waiting for a group commit (req-g7c4m2).
struct Request {
    id: u64,
    points: Vec<OtlpMetricPoint>,
    losses: Vec<raw::Loss>,
}
/// How a group commit failed for a member.
#[derive(Clone, Copy)]
enum Failure {
    /// Nothing became visible; the client may retry.
    Retryable,
    /// Publication may have happened.
    Visible,
}
/// The points of a request, returned to it, and its outcome.
type Answer = (Vec<OtlpMetricPoint>, Result<raw::Outcome, Failure>);
#[derive(Default)]
struct QueueState {
    leading: bool,
    next: u64,
    waiting: std::collections::VecDeque<Request>,
    answers: HashMap<u64, Answer>,
}
#[derive(Default)]
struct MetricQueue {
    state: Mutex<QueueState>,
    ready: std::sync::Condvar,
}
/// Answers the members of a group as uncertain if its leader panics, so
/// that no follower waits forever.
struct Lead<'a> {
    queue: &'a MetricQueue,
    ids: Vec<u64>,
}
impl Drop for Lead<'_> {
    fn drop(&mut self) {
        if self.ids.is_empty() {
            return;
        }
        let mut state = self
            .queue
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        // The leader itself unwinds; its followers get an answer.
        for id in self.ids.drain(..).skip(1) {
            state
                .answers
                .entry(id)
                .or_insert_with(|| (vec![], Err(Failure::Visible)));
        }
        state.leading = false;
        drop(state);
        self.queue.ready.notify_all();
    }
}

pub struct StreamManager {
    pub(crate) limits: Arc<Limits>,
    raw: Mutex<raw::Writer>,
    series: Mutex<SeriesCache>,
    metric_queue: MetricQueue,
    raw_watermark: raw::Watermark,
    compute: Option<crate::live::Worker>,
    retention: Option<(vela_compute::Retention, vela_compute::Program)>,
    data_dir: PathBuf,
    evidence_access: EvidenceAccess,
    global_max_bytes: u64,
    max_streams: usize,
    logs_enabled: bool,
    metrics_enabled: bool,
    metrics_max_age_ms: u64,
    metrics_max_bytes: u64,
    traces_mode: TraceMode,
    traces: crate::config::TracesSignalConfig,
    diagnostic_limit: usize,
    pending: Option<Mutex<crate::ancestors::Pending>>,
    keep_if: Option<vela_compute::Program>,
    red: Option<crate::red::Worker>,
    logs_policy: Policy,
    traces_policy: Policy,
    started_at: Instant,
    /// Lock hierarchy: always acquire `evict_lock` (Level 1) BEFORE any Level 2 lock
    /// (`log_streams`, `trace_streams`, `metrics_state`). Never hold two Level 2 locks at once (#1).
    /// In-process per-emitter serialization for OTLP metric ingestion so concurrent requests
    /// to the same emitter wait cleanly while external `owner.lock` holders fail fast (R7#6).
    #[cfg(test)]
    metric_emitter_locks: Mutex<HashMap<String, Weak<Mutex<()>>>>,
    evict_lock: Mutex<()>,
    log_streams: Mutex<StreamPool>,
    trace_streams: Mutex<StreamPool>,
    metrics_state: Mutex<MetricsState>,
    _metrics_file_lock: File,
    /// Serializes durable `pruned_metrics.json` read-max-write-sync across all callers (R10#6).
    watermark_lock: Mutex<()>,
    global_cap_exceeded: Arc<AtomicBool>,
    disk_acct: Arc<Mutex<DiskAccounting>>,
    estimated_metrics_bytes: AtomicU64,
    last_cap_check_ms: AtomicU64,
    writers_closed: Arc<AtomicBool>,
    synced_metrics_pruned_wm: AtomicU64,
    /// See [`Self::measure_memory`].
    resident: Mutex<[u64; 5]>,
    dormant_sweep_cursor: AtomicUsize,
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

/// Each with its record, if something needs that once the line is stored.
type GroupedLogs =
    BTreeMap<Arc<str>, Vec<(Arc<str>, Arc<Definition>, StoredLine, Option<LogRecord>)>>;

type GroupedSpans = BTreeMap<Arc<str>, Vec<(Arc<Definition>, StoredLine, Option<LogRecord>)>>;

/// Incremental in-memory index of retained OTLP metric interval files so ingestion does NOT
/// walk and sort the entire metrics directory tree per bucket under `metrics_state` (R14#19).
#[derive(Default)]
struct MetricsRetentionIndex {
    entries: HashMap<PathBuf, MetricIntervalEntry>,
    by_end: BTreeSet<(u64, PathBuf)>,
    total_bytes: u64,
    dirty: bool,
}

impl MetricsRetentionIndex {
    fn from_scan(metrics_root: &Path) -> Self {
        let mut idx = Self::default();
        idx.rebuild(metrics_root);
        idx
    }

    fn rebuild(&mut self, metrics_root: &Path) -> bool {
        self.entries.clear();
        self.by_end.clear();
        self.total_bytes = 0;
        let (entries, complete) = list_otlp_metric_interval_files_checked(metrics_root);
        for entry in entries {
            self.upsert(entry);
        }
        self.dirty = !complete;
        complete
    }

    fn memory(&self) -> usize {
        // Each entry holds its path twice.
        self.entries.len() * (2 * size_of::<(PathBuf, MetricIntervalEntry)>() + 256)
    }

    fn ensure_fresh(&mut self, metrics_root: &Path) -> bool {
        if self.dirty {
            self.rebuild(metrics_root)
        } else {
            true
        }
    }

    fn upsert(&mut self, entry: MetricIntervalEntry) {
        if let Some(prev) = self.entries.remove(&entry.path) {
            self.by_end.remove(&(prev.end_ms, prev.path.clone()));
            self.total_bytes = self.total_bytes.saturating_sub(prev.len);
        }
        self.total_bytes = self.total_bytes.saturating_add(entry.len);
        self.by_end.insert((entry.end_ms, entry.path.clone()));
        self.entries.insert(entry.path.clone(), entry);
    }

    fn remove(&mut self, path: &Path) {
        if let Some(prev) = self.entries.remove(path) {
            self.by_end.remove(&(prev.end_ms, prev.path));
            self.total_bytes = self.total_bytes.saturating_sub(prev.len);
        }
    }
    #[cfg(test)]
    fn oldest_end_ms(&self) -> Option<u64> {
        self.by_end.first().map(|(end_ms, _)| *end_ms)
    }
}

struct MetricsState {
    #[cfg(test)]
    emitters: BTreeSet<String>,
    /// In-flight requests referencing emitters not yet committed on disk (`job.json`) (R9#14).
    #[cfg(test)]
    provisional_refs: HashMap<String, usize>,
    /// Emitters whose directory was freshly created from `NotFound` by this daemon before first commit (R17#1).
    #[cfg(test)]
    created_dirs: HashSet<String>,
    index: MetricsRetentionIndex,
    /// Set when `metrics_loss.json` was renamed into place but parent directory sync failed (R15#6).
    #[cfg(test)]
    loss_ledger_sync_dirty: bool,
    /// Active in-flight `legacy_ingest_metrics` destination interval paths protected against concurrent eviction (R15#5).
    active_pending_paths: HashMap<PathBuf, usize>,
    /// Active in-flight `legacy_ingest_metrics` earliest interval end timestamps (`end_ms`) (R15#5).
    active_pending_cutoffs: BTreeMap<u64, usize>,
}

impl MetricsState {
    fn is_path_protected(&self, path: &Path, local: &HashSet<PathBuf>) -> bool {
        local.contains(path) || self.active_pending_paths.contains_key(path)
    }

    fn effective_max_evict_end_ms(&self, local_cap: Option<u64>) -> Option<u64> {
        let active_min = self.active_pending_cutoffs.keys().next().copied();
        match (local_cap, active_min) {
            (Some(a), Some(b)) => Some(a.min(b)),
            (Some(a), None) => Some(a),
            (None, Some(b)) => Some(b),
            (None, None) => None,
        }
    }
}

#[cfg(test)]
struct PendingMetricsGuard<'a> {
    state: &'a Mutex<MetricsState>,
    paths: Vec<PathBuf>,
    cutoff_ms: Option<u64>,
}

#[cfg(test)]
impl<'a> PendingMetricsGuard<'a> {
    fn register(
        state: &'a Mutex<MetricsState>,
        paths: Vec<PathBuf>,
        cutoff_ms: Option<u64>,
    ) -> Self {
        let mut g = state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        for p in &paths {
            *g.active_pending_paths.entry(p.clone()).or_insert(0) += 1;
        }
        if let Some(c) = cutoff_ms {
            *g.active_pending_cutoffs.entry(c).or_insert(0) += 1;
        }
        Self {
            state,
            paths,
            cutoff_ms,
        }
    }

    fn release_path(&mut self, path: &Path) {
        if let Some(pos) = self.paths.iter().position(|p| p == path) {
            let removed = self.paths.swap_remove(pos);
            let mut g = self
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if let Some(cnt) = g.active_pending_paths.get_mut(&removed) {
                *cnt = cnt.saturating_sub(1);
                if *cnt == 0 {
                    g.active_pending_paths.remove(&removed);
                }
            }
        }
    }
}

#[cfg(test)]
impl Drop for PendingMetricsGuard<'_> {
    fn drop(&mut self) {
        let mut g = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        for p in self.paths.drain(..) {
            if let Some(cnt) = g.active_pending_paths.get_mut(&p) {
                *cnt = cnt.saturating_sub(1);
                if *cnt == 0 {
                    g.active_pending_paths.remove(&p);
                }
            }
        }
        if let Some(c) = self.cutoff_ms.take()
            && let Some(cnt) = g.active_pending_cutoffs.get_mut(&c)
        {
            *cnt = cnt.saturating_sub(1);
            if *cnt == 0 {
                g.active_pending_cutoffs.remove(&c);
            }
        }
    }
}

impl StreamManager {
    /// The live writer that owns a stream, if this daemon has it open.
    pub(crate) fn writer(&self, kind: &str, stream: &str) -> Option<Arc<AsyncLogWriter>> {
        let pool = match kind {
            "logs" => &self.log_streams,
            "traces" => &self.trace_streams,
            _ => return None,
        };
        pool.lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .open
            .get(stream)
            .cloned()
    }

    pub fn open(
        cfg: &VelaConfig,
        observer: Option<Arc<dyn IngestObserver>>,
    ) -> Result<Self, String> {
        let traces = &cfg.signals.traces;
        traces.validate_limits(cfg.signals.metrics.enabled)?;
        cfg.validate_secret_isolation()?;
        let limits = Limits::new(cfg)?;
        let evidence_access = cfg.resolve_evidence_access()?;
        let data_dir = cfg.storage.data_dir.clone();
        if matches!(evidence_access, EvidenceAccess::ReaderGroup(_))
            && std::fs::symlink_metadata(&data_dir).is_ok()
        {
            fs_security::audit_existing_tree_read_only(&data_dir, evidence_access).map_err(
                |e| format!("audit existing storage tree `{}`: {e}", data_dir.display()),
            )?;
        }
        ensure_evidence_dir(&data_dir, evidence_access)?;
        let logs_root = data_dir.join("logs");
        let traces_root = data_dir.join("traces");
        let metrics_root = data_dir.join("metrics");
        ensure_evidence_dir(&logs_root, evidence_access)?;
        ensure_evidence_dir(&traces_root, evidence_access)?;
        ensure_evidence_dir(&metrics_root, evidence_access)?;

        // Acquire an exclusive process lock on the metrics root so concurrent `vela serve`
        // processes cannot clobber interval files.
        let lock_path = metrics_root.join("owner.lock");
        let lock_file = fs_security::open_private_file_rw(&lock_path, true)
            .map_err(|e| format!("open metrics lock `{}`: {e}", lock_path.display()))?;
        match lock_file.try_lock() {
            Ok(()) => {}
            Err(fs::TryLockError::WouldBlock) => {
                return Err(format!(
                    "metrics store `{}` is already owned by another vela process",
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
                .filter(|p| dir_has_committed_stream_data(p))
                .filter_map(|p| p.file_name()?.to_str().map(ToOwned::to_owned))
                .filter(|name| name != "_other")
                .collect()
        };
        let known_logs = seed_stream_names(&logs_root);
        let known_traces = seed_stream_names(&traces_root);

        #[cfg(test)]
        let mut existing_emitters = BTreeSet::new();
        #[cfg(test)]
        if let Ok(entries) = fs::read_dir(&metrics_root) {
            for entry in entries.flatten() {
                if entry.file_type().ok().is_some_and(|ft| ft.is_dir())
                    && let Some(name) = entry.file_name().to_str()
                    && name.starts_with("otlp-")
                    && name != "otlp-_other"
                    && dir_has_committed_metric_data(&entry.path())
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
        let max_active_seg = (global_max_bytes / 4).max(4096);
        logs_policy.segment_bytes = logs_policy.segment_bytes.min(max_active_seg);
        traces_policy.segment_bytes = traces_policy.segment_bytes.min(max_active_seg);

        // Reap leftover crash-debris temp files and orphan sidecars under owner locks BEFORE
        // measuring baseline disk usage or building the metrics retention index (R15#15, #3/#9).
        reap_crash_debris(
            &data_dir,
            &logs_root,
            &traces_root,
            &metrics_root,
            evidence_access,
        );

        let raw = raw::Writer::open(
            &data_dir,
            evidence_access,
            cfg.signals.metrics.raw.clone(),
            now_epoch_ms().saturating_mul(1_000_000),
        )
        .map_err(|e| format!("open raw metrics: {e}"))?;
        let (init_total, init_needs_reconcile) = match storage_bytes(&data_dir) {
            Ok(bytes) => (bytes, false),
            Err(_) => (global_max_bytes, true),
        };
        let init_metric_index = MetricsRetentionIndex::from_scan(&metrics_root);
        let init_metrics = init_metric_index.total_bytes;

        let retention = cfg
            .signals
            .traces
            .retain_if
            .as_ref()
            .map(|r| {
                vela_cel::retention(r)
                    .map(|p| (r.clone(), p))
                    .map_err(|d| d.suggestion)
            })
            .transpose()?;
        let mut mgr = Self {
            limits: Arc::clone(&limits),
            raw_watermark: raw.watermark(),
            raw: Mutex::new(raw),
            series: Mutex::default(),
            metric_queue: MetricQueue::default(),
            retention,
            compute: None,
            data_dir,
            evidence_access,
            global_max_bytes,
            max_streams: cfg.storage.max_streams,
            logs_enabled: cfg.signals.logs.enabled,
            metrics_enabled: cfg.signals.metrics.enabled,
            metrics_max_age_ms,
            metrics_max_bytes,
            traces_mode: cfg.signals.traces.mode,
            traces: traces.clone(),
            // Leave room for the writer's resource ID and overflow selector.
            diagnostic_limit: parse_byte_size(&traces.diagnostic_max_bytes)? as usize - 72,
            pending: if traces.mode == TraceMode::ErrorsSlow {
                Some(Mutex::new(crate::ancestors::Pending::new(
                    traces.pending_ancestor_max_entries,
                    parse_duration_ms(&traces.pending_ancestor_ttl)?,
                )))
            } else {
                None
            },
            keep_if: traces
                .keep_if
                .as_ref()
                .map(vela_cel::retention)
                .transpose()
                .map_err(|d| d.suggestion)?,
            red: crate::red::Worker::start(&traces.red_metrics)?,
            logs_policy,
            traces_policy,
            started_at: Instant::now(),
            #[cfg(test)]
            metric_emitter_locks: Mutex::new(HashMap::new()),
            log_streams: Mutex::new(StreamPool {
                open: BTreeMap::new(),
                known: known_logs,
                provisional_refs: HashMap::new(),
                created_dirs: HashSet::new(),
                opening: HashMap::new(),
                closed: false,
            }),
            trace_streams: Mutex::new(StreamPool {
                open: BTreeMap::new(),
                known: known_traces,
                provisional_refs: HashMap::new(),
                created_dirs: HashSet::new(),
                opening: HashMap::new(),
                closed: false,
            }),
            metrics_state: Mutex::new(MetricsState {
                #[cfg(test)]
                emitters: existing_emitters,
                #[cfg(test)]
                provisional_refs: HashMap::new(),
                #[cfg(test)]
                created_dirs: HashSet::new(),
                index: init_metric_index,
                #[cfg(test)]
                loss_ledger_sync_dirty: metrics_root.join(METRICS_LOSS_FILE).exists()
                    && fs_security::sync_dir(&metrics_root).is_err(),
                active_pending_paths: HashMap::new(),
                active_pending_cutoffs: BTreeMap::new(),
            }),
            evict_lock: Mutex::new(()),
            _metrics_file_lock: lock_file,
            watermark_lock: Mutex::new(()),
            global_cap_exceeded: Arc::new(AtomicBool::new(false)),
            disk_acct: Arc::new(Mutex::new(DiskAccounting {
                limits,
                total_bytes: init_total,
                reserved_bytes: 0,
                watermark_reserved_bytes: 0,
                evict_pending_bytes: 0,
                write_gen: 0,
                in_flight_commits: 0,
                needs_reconcile: init_needs_reconcile,
                pending_unlink_sync_dirs: HashMap::new(),
            })),
            estimated_metrics_bytes: AtomicU64::new(init_metrics),
            last_cap_check_ms: AtomicU64::new(0),
            writers_closed: Arc::new(AtomicBool::new(false)),
            synced_metrics_pruned_wm: AtomicU64::new(0),
            resident: Mutex::new([0; 5]),
            dormant_sweep_cursor: AtomicUsize::new(0),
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
        if !cfg.compute.rules.is_empty() {
            mgr.compute = crate::live::Worker::start(
                cfg,
                mgr.observer.clone(),
                mgr.stream_writer_options().disk_budget.unwrap(),
            )?;
        }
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
        if let Some(worker) = &self.compute {
            worker.close();
        }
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
        self.writers_closed.store(true, Ordering::Release);
        let evict_guard = self
            .evict_lock
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let log_writers: Vec<Arc<AsyncLogWriter>> = self
            .log_streams
            .lock()
            .map(|mut g| {
                g.closed = true;
                std::mem::take(&mut g.open).into_values().collect()
            })
            .unwrap_or_default();
        let trace_writers: Vec<Arc<AsyncLogWriter>> = self
            .trace_streams
            .lock()
            .map(|mut g| {
                g.closed = true;
                std::mem::take(&mut g.open).into_values().collect()
            })
            .unwrap_or_default();
        let metrics_sync = self
            .metrics_state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        drop(metrics_sync);
        drop(evict_guard);
        drop(self.raw.lock());
        drop(log_writers);
        drop(trace_writers);
    }

    /// Mark `disk_acct` dirty (`needs_reconcile = true`) and bump `write_gen` atomically when an
    /// eviction/unlink leaves on-disk state uncertain (R15#8, R15#10).
    fn mark_disk_acct_dirty(&self) {
        let mut g = self
            .disk_acct
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        g.write_gen = g.write_gen.wrapping_add(1);
        g.needs_reconcile = true;
    }

    /// Reserve temporary watermark workspace coherently with `disk_acct`.
    /// When `for_reclamation` is true and the store is already over a lowered `global_max_bytes`
    /// cap, permits up to `RECLAMATION_WM_BUDGET` from the dedicated watermark pool so eviction
    /// can advance durable watermarks and shrink back under quota without deadlocking (R15#11, R17#9).
    fn try_reserve_watermark_workspace_mode(
        &self,
        workspace_bytes: u64,
        for_reclamation: bool,
    ) -> Option<DiskReservation> {
        if self.writers_closed.load(Ordering::Acquire) {
            return None;
        }
        let mut g = self
            .disk_acct
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if self.writers_closed.load(Ordering::Acquire) {
            return None;
        }
        if workspace_bytes == 0 {
            if g.needs_reconcile || !g.pending_unlink_sync_dirs.is_empty() {
                return None;
            }
            return Some(DiskReservation {
                acct: Arc::clone(&self.disk_acct),
                bytes: 0,
                is_watermark: false,
            });
        }
        if g.needs_reconcile || !g.pending_unlink_sync_dirs.is_empty() {
            return None;
        }
        if g.total_bytes
            .saturating_add(g.reserved_bytes)
            .saturating_add(workspace_bytes)
            <= self.global_max_bytes
        {
            g.reserved_bytes = g.reserved_bytes.saturating_add(workspace_bytes);
            Some(DiskReservation {
                acct: Arc::clone(&self.disk_acct),
                bytes: workspace_bytes,
                is_watermark: false,
            })
        } else if for_reclamation
            && g.total_bytes > self.global_max_bytes
            && g.watermark_reserved_bytes.saturating_add(workspace_bytes) <= RECLAMATION_WM_BUDGET
        {
            g.watermark_reserved_bytes = g.watermark_reserved_bytes.saturating_add(workspace_bytes);
            Some(DiskReservation {
                acct: Arc::clone(&self.disk_acct),
                bytes: workspace_bytes,
                is_watermark: true,
            })
        } else {
            None
        }
    }

    fn try_reserve_watermark_workspace(&self, workspace_bytes: u64) -> Option<DiskReservation> {
        self.try_reserve_watermark_workspace_mode(workspace_bytes, true)
    }

    /// Fast-path reservation checking and updating `total_bytes + reserved_bytes` atomically
    /// under `disk_acct` against `write_admission_cap` (R10#9, R13#14).
    fn try_reserve_disk_fast(&self, incoming_bytes: u64) -> Option<DiskReservation> {
        let write_cap = write_admission_cap(self.global_max_bytes);
        if incoming_bytes > write_cap || self.writers_closed.load(Ordering::Acquire) {
            return None;
        }
        let mut g = self
            .disk_acct
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if !g.needs_reconcile
            && g.pending_unlink_sync_dirs.is_empty()
            && !self.global_cap_exceeded.load(Ordering::Acquire)
            && !self.writers_closed.load(Ordering::Acquire)
            && g.total_bytes
                .saturating_add(g.reserved_bytes)
                .saturating_add(g.evict_pending_bytes)
                .saturating_add(incoming_bytes)
                <= write_cap
        {
            g.reserved_bytes = g.reserved_bytes.saturating_add(incoming_bytes);
            Some(DiskReservation {
                acct: Arc::clone(&self.disk_acct),
                bytes: incoming_bytes,
                is_watermark: false,
            })
        } else {
            None
        }
    }

    fn mark_unlink_sync_dirty(&self, dir: &Path) {
        let mut g = self
            .disk_acct
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        g.write_gen = g.write_gen.wrapping_add(1);
        let sync_gen = g.write_gen;
        g.pending_unlink_sync_dirs
            .insert(dir.to_path_buf(), sync_gen);
        g.needs_reconcile = true;
    }

    fn drain_pending_unlink_syncs(&self) -> bool {
        let dirs: Vec<(PathBuf, u64)> = {
            let g = self
                .disk_acct
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if g.pending_unlink_sync_dirs.is_empty() {
                return true;
            }
            g.pending_unlink_sync_dirs
                .iter()
                .map(|(p, &sync_gen)| (p.clone(), sync_gen))
                .collect()
        };
        let mut all_ok = true;
        for (dir, gen_seen) in dirs {
            match fs_security::sync_dir(&dir) {
                Ok(()) => {
                    let mut g = self
                        .disk_acct
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner);
                    if g.pending_unlink_sync_dirs.get(&dir).copied() == Some(gen_seen) {
                        g.pending_unlink_sync_dirs.remove(&dir);
                    }
                }
                Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
                    let mut g = self
                        .disk_acct
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner);
                    if g.pending_unlink_sync_dirs.get(&dir).copied() == Some(gen_seen) {
                        g.pending_unlink_sync_dirs.remove(&dir);
                    }
                }
                Err(_) => {
                    all_ok = false;
                }
            }
        }
        all_ok
    }

    /// Atomically top up an existing `DiskReservation` by `shortfall` bytes without double-reserving
    /// already-held space (R13#10).
    #[cfg(test)]
    fn try_top_up_reservation_fast(&self, res: &mut DiskReservation, shortfall: u64) -> bool {
        if shortfall == 0 {
            return true;
        }
        let write_cap = write_admission_cap(self.global_max_bytes);
        if self.writers_closed.load(Ordering::Acquire) {
            return false;
        }
        let mut g = self
            .disk_acct
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if !g.needs_reconcile
            && g.pending_unlink_sync_dirs.is_empty()
            && !self.global_cap_exceeded.load(Ordering::Acquire)
            && !self.writers_closed.load(Ordering::Acquire)
            && g.total_bytes
                .saturating_add(g.reserved_bytes)
                .saturating_add(g.evict_pending_bytes)
                .saturating_add(shortfall)
                <= write_cap
        {
            g.reserved_bytes = g.reserved_bytes.saturating_add(shortfall);
            res.bytes = res.bytes.saturating_add(shortfall);
            true
        } else {
            false
        }
    }

    /// Reserve `incoming_bytes` after evicting under `evict_lock` (Level 1), keeping `incoming_bytes`
    /// in `evict_pending_bytes` rather than `reserved_bytes` during eviction so watermark workspace
    /// reservations see only committed + already-admitted bytes (R10#9, R13#3, R16#3).
    fn try_reserve_disk_evict(
        &self,
        incoming_bytes: u64,
        protected_metrics: &HashSet<PathBuf>,
        max_metric_evict_end_ms: Option<u64>,
        locked_dest_dir: Option<&Path>,
    ) -> Option<DiskReservation> {
        let write_cap = write_admission_cap(self.global_max_bytes);
        if incoming_bytes > write_cap || self.writers_closed.load(Ordering::Acquire) {
            return None;
        }
        if let Some(fast) = self.try_reserve_disk_fast(incoming_bytes) {
            return Some(fast);
        }

        let _evict_guard = self
            .evict_lock
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if self.writers_closed.load(Ordering::Acquire) {
            return None;
        }
        if let Some(fast) = self.try_reserve_disk_fast(incoming_bytes) {
            return Some(fast);
        }
        let pending_guard = {
            let mut g = self
                .disk_acct
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if g.reserved_bytes
                .saturating_add(g.evict_pending_bytes)
                .saturating_add(incoming_bytes)
                > write_cap
            {
                return None;
            }
            g.evict_pending_bytes = g.evict_pending_bytes.saturating_add(incoming_bytes);
            EvictPendingGuard {
                acct: Arc::clone(&self.disk_acct),
                bytes: incoming_bytes,
            }
        };
        self.enforce_global_cap_locked(
            protected_metrics,
            max_metric_evict_end_ms,
            locked_dest_dir,
            true,
        );
        pending_guard.promote_if_fits(write_cap, &self.writers_closed)
    }

    fn try_reserve_disk_for_writers(&self, incoming_bytes: u64) -> Option<DiskReservation> {
        self.try_reserve_disk_evict(incoming_bytes, &HashSet::new(), None, None)
    }

    /// Release reference-counted provisional stream claims and remove empty dirs when no
    /// committed data or concurrent claim remains (R10#15, R10#16).
    fn release_provisional_stream_slots(
        &self,
        pool_mutex: &Mutex<StreamPool>,
        kind: &str,
        slugs: &[String],
    ) {
        if slugs.is_empty() {
            return;
        }
        let mut pool = pool_mutex
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        for slug in slugs {
            if let Some(cnt) = pool.provisional_refs.get_mut(slug) {
                *cnt = cnt.saturating_sub(1);
                if *cnt == 0 {
                    pool.provisional_refs.remove(slug);
                    if !pool.open.contains_key(slug) {
                        let created_here = pool.created_dirs.remove(slug);
                        let dir = self.stream_dir_for(kind, slug);
                        if !dir_has_committed_stream_data(&dir) {
                            // Never unlink `owner.lock` or `policy.json` in a directory this
                            // attempt did not create; an external writer may hold it (R17#1).
                            if created_here {
                                let policy_path = dir.join(vela_fs::POLICY_FILE);
                                let policy_len =
                                    fs::symlink_metadata(&policy_path).map_or(0, |m| m.len());
                                let commit = CommitGuard::enter(&self.disk_acct);
                                let removed_policy = fs::remove_file(&policy_path).is_ok();
                                let _ = fs::remove_file(dir.join("owner.lock"));
                                let _ = fs::remove_dir(&dir);
                                let _ = fs_security::sync_dir(&self.data_dir.join(kind));
                                if removed_policy && policy_len > 0 {
                                    commit.commit_remove(policy_len);
                                } else {
                                    drop(commit);
                                }
                            }
                            pool.known.remove(slug);
                        }
                    }
                }
            }
        }
    }

    fn prepare_stream_record(
        &self,
        pool_mutex: &Mutex<StreamPool>,
        dest_cache: &mut HashMap<Arc<str>, Arc<str>>,
        provisional_slugs: &mut Vec<String>,
        slug: &Arc<str>,
        record: &mut LogRecord,
        max_record_bytes: usize,
    ) -> Result<(Arc<str>, StoredLine), RecordPrepError> {
        // Stored as is later, so that a record is serialized only once.
        let stored = |record: &LogRecord| {
            StoredLine::new(record, max_record_bytes).map_err(|_| RecordPrepError::Rejected)
        };
        let redacted_id = slug
            .strip_prefix("_enc-redacted-")
            .map(|hex| format!("redacted-{hex}"));

        if let Some(dest) = dest_cache.get(slug) {
            record.vela_service_id = if dest.as_ref() == "_other" {
                redacted_id
            } else {
                None
            };
            let line = stored(record)?;
            return Ok((Arc::clone(dest), line));
        }

        let (closed, already_known, has_slot) = {
            let pool = pool_mutex
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            (
                pool.closed,
                pool.known.contains(slug.as_ref()),
                pool.known.len() < self.max_streams,
            )
        };
        if closed {
            return Err(RecordPrepError::Closed);
        }

        if !already_known && !has_slot {
            record.vela_service_id = redacted_id;
            let line = stored(record)?;
            let dest: Arc<str> = Arc::from("_other");
            dest_cache.insert(Arc::clone(slug), Arc::clone(&dest));
            return Ok((dest, line));
        }

        record.vela_service_id = None;
        let line = stored(record)?;

        let dest_key = {
            let mut pool = pool_mutex
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if pool.closed {
                return Err(RecordPrepError::Closed);
            }
            if pool.known.contains(slug.as_ref()) {
                if pool.provisional_refs.contains_key(slug.as_ref()) {
                    *pool.provisional_refs.entry(slug.to_string()).or_insert(0) += 1;
                    provisional_slugs.push(slug.to_string());
                }
                Arc::clone(slug)
            } else if pool.known.len() < self.max_streams {
                pool.known.insert(slug.to_string());
                *pool.provisional_refs.entry(slug.to_string()).or_insert(0) += 1;
                provisional_slugs.push(slug.to_string());
                Arc::clone(slug)
            } else {
                Arc::from("_other")
            }
        };

        if dest_key.as_ref() == "_other" && redacted_id.is_some() {
            record.vela_service_id = redacted_id;
            let line = stored(record)?;
            dest_cache.insert(Arc::clone(slug), Arc::clone(&dest_key));
            return Ok((dest_key, line));
        }
        dest_cache.insert(Arc::clone(slug), Arc::clone(&dest_key));
        Ok((dest_key, line))
    }

    /// Synchronously ingest decoded OTLP log records into per-service local streams,
    /// returning exact append outcomes so OTLP never acknowledges failed disk writes.
    /// Charge OTLP decoder rejections into `/stats` independently of subsequent storage outcomes (R14#51).
    pub fn record_log_decode_rejections(&self, count: u64) {
        if count > 0 {
            self.logs_dropped.fetch_add(count, Ordering::Relaxed);
        }
    }

    /// Charge OTLP metric decoder rejections into `/stats` independently of storage outcomes (R14#51).
    pub fn record_metric_decode_rejections(&self, count: u64) {
        if count > 0 {
            self.metrics_dropped.fetch_add(count, Ordering::Relaxed);
        }
    }

    /// Charge OTLP trace decoder rejections into `/stats` independently of storage outcomes (R14#51).
    pub fn record_trace_decode_rejections(&self, count: u64) {
        if count > 0 {
            self.traces_dropped_overflow
                .fetch_add(count, Ordering::Relaxed);
        }
    }

    pub fn ingest_logs(&self, batch: Vec<(Arc<Definition>, LogRecord)>) -> IngestOutcome {
        self.ingest_transport_logs(batch, false)
    }

    pub(crate) fn ingest_transport_logs(
        &self,
        batch: Vec<(Arc<Definition>, LogRecord)>,
        unix: bool,
    ) -> IngestOutcome {
        let mut outcome = IngestOutcome::default();
        if !self.logs_enabled || batch.is_empty() {
            outcome.dropped_by_policy = batch.len() as u64;
            return outcome;
        }
        if self.writers_closed.load(Ordering::Acquire) {
            let n = batch.len() as u64;
            self.logs_dropped.fetch_add(n, Ordering::Relaxed);
            outcome.storage_failed = n;
            outcome.set_error("local log writer closed");
            return outcome;
        }

        let max_record_bytes = WriterOptions::default().max_record_bytes;
        let max_def_bytes = max_record_bytes as u64;
        let seg_bytes = self.logs_policy.segment_bytes.max(1);
        let mut dest_cache: HashMap<Arc<str>, Arc<str>> = HashMap::new();
        let mut provisional_slugs: Vec<String> = Vec::new();
        let mut def_len_cache: HashMap<usize, (u64, u64)> = HashMap::new();
        let mut stream_def_uses: HashMap<(Arc<str>, usize), (u64, u64)> = HashMap::new();
        let mut stream_bytes: HashMap<Arc<str>, (u64, u64, u64)> = HashMap::new();
        let mut stream_def_counts: HashMap<Arc<str>, usize> = HashMap::new();
        let mut grouped: GroupedLogs = BTreeMap::new();
        let mut exact_growth = 0_u64;
        let mut eligible_count = 0_u64;

        let mut batch = batch;
        let keep_records = self.observer.is_some() || self.compute.is_some();
        let mut pull_gap = false;
        let def_cache = scrub_definitions(&mut batch);
        for (def, mut record) in batch {
            if matches!(
                record.event_name.as_deref(),
                Some("span.started" | "span.heartbeat")
            ) {
                record.attributes.insert(
                    "vela.terminal_retained".into(),
                    (self.retention.is_none()
                        && (matches!(self.traces_mode, TraceMode::Full | TraceMode::Summary)
                            || self.traces_mode == TraceMode::ErrorsSlow
                                && self.traces.ended_markers))
                        .into(),
                );
            }
            let signal =
                vela_core::diagnostics::Signal::Log(record.severity_number.unwrap_or_default());
            vela_core::diagnostics::project(
                &mut record,
                signal,
                SpanProjection::Diagnostic,
                Some((&def, sha256)),
                self.diagnostic_limit,
            );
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
            let (service, slug, edits) = &def_cache[&def_ptr];
            let (service, slug) = (service.clone(), slug.clone());
            if let Some(e) = edits {
                e.attach(&mut record);
            }
            match self.prepare_stream_record(
                &self.log_streams,
                &mut dest_cache,
                &mut provisional_slugs,
                &slug,
                &mut record,
                max_record_bytes,
            ) {
                Ok((dest_key, line)) => {
                    let rec_bytes = line.max_disk_bytes();
                    pull_gap |= unix
                        && dest_key.as_ref() == "journald"
                        && record.event_name.as_deref() == Some("vela.pull.gap");
                    let entry = stream_bytes
                        .entry(Arc::clone(&dest_key))
                        .or_insert((0, 0, 0));
                    let def_use = stream_def_uses
                        .entry((Arc::clone(&dest_key), def_ptr))
                        .or_insert_with(|| {
                            exact_growth = exact_growth.saturating_add(def_bytes);
                            entry.1 = entry.1.saturating_add(def_bytes);
                            *stream_def_counts.entry(Arc::clone(&dest_key)).or_insert(0) += 1;
                            (def_bytes, 0)
                        });
                    def_use.1 = def_use.1.saturating_add(1);
                    exact_growth = exact_growth.saturating_add(rec_bytes);
                    entry.0 = entry.0.saturating_add(rec_bytes);
                    entry.2 = entry.2.saturating_add(1);
                    grouped.entry(dest_key).or_default().push((
                        service,
                        def,
                        line,
                        keep_records.then_some(record),
                    ));
                    eligible_count += 1;
                }
                Err(RecordPrepError::Rejected) => {
                    self.logs_dropped.fetch_add(1, Ordering::Relaxed);
                    outcome.rejected += 1;
                    outcome.set_error("log record exceeded writer size or validity limits");
                }
                Err(RecordPrepError::Closed) => {
                    self.logs_dropped.fetch_add(1, Ordering::Relaxed);
                    outcome.storage_failed += 1;
                    outcome.set_error("local log writer closed");
                }
            }
        }

        let mut per_stream_reserved: HashMap<Arc<str>, u64> = HashMap::new();
        for (dest_key, (rec_sum, unique_def_sum, rec_count)) in &stream_bytes {
            let byte_rots = rec_sum.saturating_add(*unique_def_sum) / seg_bytes;
            let def_rots = (*stream_def_counts.get(dest_key).unwrap_or(&0) / 256) as u64;
            let max_mid_rotations = rec_count
                .saturating_sub(1)
                .min(byte_rots.max(def_rots).saturating_add(1));
            let reemit_def_bytes: u64 = if max_mid_rotations == 0 {
                0
            } else {
                stream_def_uses
                    .iter()
                    .filter(|((dk, _), _)| dk == dest_key)
                    .map(|(_, &(db, uses))| {
                        db.saturating_mul(uses.saturating_sub(1).min(max_mid_rotations))
                    })
                    .sum()
            };
            let sidecar_rots = max_mid_rotations.saturating_add(1);
            let overhead = reemit_def_bytes
                .saturating_add(82_u64.saturating_mul(sidecar_rots))
                .saturating_add(512);
            exact_growth = exact_growth.saturating_add(overhead);
            per_stream_reserved.insert(
                Arc::clone(dest_key),
                rec_sum
                    .saturating_add(*unique_def_sum)
                    .saturating_add(overhead),
            );
        }

        if eligible_count == 0 {
            self.release_provisional_stream_slots(&self.log_streams, "logs", &provisional_slugs);
            return outcome;
        }

        let mut pinned_writers: HashMap<Arc<str>, (Arc<AsyncLogWriter>, bool)> = HashMap::new();
        let disk_guard_opt = if let Some(fast) = self.try_reserve_disk_fast(exact_growth) {
            Some(fast)
        } else {
            // Slow/evicting path: pin healthy destination writers before eviction (R14#2, R15#2).
            let mut unwritable: Vec<(Arc<str>, String)> = Vec::new();
            for dest_key in grouped.keys() {
                match self.pin_stream_dest_writer(
                    &self.log_streams,
                    "logs",
                    dest_key,
                    &self.logs_policy,
                ) {
                    Ok(Some(pinned)) => {
                        pinned_writers.insert(Arc::clone(dest_key), pinned);
                    }
                    Ok(None) => {}
                    Err(err) => unwritable.push((Arc::clone(dest_key), err)),
                }
            }
            for (bad_key, err) in unwritable {
                if let Some(bad_group) = grouped.remove(&bad_key) {
                    let n = bad_group.len() as u64;
                    eligible_count = eligible_count.saturating_sub(n);
                    let freed_res = per_stream_reserved.remove(&bad_key).unwrap_or(0);
                    exact_growth = exact_growth.saturating_sub(freed_res);
                    if let Some(pos) = provisional_slugs.iter().position(|x| x == bad_key.as_ref())
                    {
                        let slug = provisional_slugs.swap_remove(pos);
                        self.release_provisional_stream_slots(&self.log_streams, "logs", &[slug]);
                    }
                    self.write_errors.fetch_add(1, Ordering::Relaxed);
                    self.logs_dropped.fetch_add(n, Ordering::Relaxed);
                    outcome.storage_failed += n;
                    outcome.set_error(err);
                }
            }
            if eligible_count == 0 {
                self.release_provisional_stream_slots(
                    &self.log_streams,
                    "logs",
                    &provisional_slugs,
                );
                return outcome;
            }
            self.try_reserve_disk_for_writers(exact_growth)
        };
        let Some(mut disk_guard) = disk_guard_opt else {
            Self::cleanup_uncommitted_pinned_writers(&self.log_streams, pinned_writers);
            self.release_provisional_stream_slots(&self.log_streams, "logs", &provisional_slugs);
            self.logs_dropped
                .fetch_add(eligible_count, Ordering::Relaxed);
            outcome.storage_failed += eligible_count;
            if self.writers_closed.load(Ordering::Acquire) {
                outcome.set_error("local log writer closed");
            } else {
                outcome.set_error("local storage global_max_bytes cap exceeded");
            }
            return outcome;
        };

        let single_dedicated_dest: Option<String> = if grouped.len() == 1
            && outcome.rejected == 0
            && outcome.storage_failed == 0
            && outcome.dropped_by_policy == 0
        {
            grouped
                .keys()
                .next()
                .filter(|k| k.as_ref() != "_other")
                .map(|k| k.as_ref().to_owned())
        } else {
            None
        };

        let mut observer_events: Vec<(Arc<str>, PathBuf, Arc<Definition>, LogRecord)> = Vec::new();
        for (dest_key, group) in grouped {
            let stream_res = per_stream_reserved.get(&dest_key).copied().unwrap_or(0);
            let (records, lines): (Vec<_>, Vec<_>) = group
                .into_iter()
                .map(|(service, def, line, record)| {
                    let record = record.map(|record| (service, Arc::clone(&def), record));
                    (record, (def, line))
                })
                .unzip();
            let count = records.len() as u64;
            let commit = CommitGuard::enter(&self.disk_acct);
            if let Ok((stream_dir, outcomes, written_bytes, open_freed, log_pos)) = self
                .write_batch_to_pool(
                    &self.log_streams,
                    "logs",
                    &dest_key,
                    &self.logs_policy,
                    pull_gap && dest_key.as_ref() == "journald",
                    lines,
                    pinned_writers.remove(&dest_key),
                )
            {
                // Atomically transfer committed stream bytes (and any recovery deletions) (R9#9, R17#14).
                commit.commit_delta_releasing(
                    written_bytes,
                    open_freed,
                    stream_res.max(written_bytes),
                    &mut disk_guard,
                );
                let mut all_group_accepted = true;
                for (record, item_out) in records.into_iter().zip(outcomes) {
                    match item_out {
                        WriteOutcome::Accepted => {
                            self.logs_accepted.fetch_add(1, Ordering::Relaxed);
                            outcome.accepted += 1;
                            if let Some((service, def, record)) = record
                                && !self.observer_closed.load(Ordering::Acquire)
                            {
                                observer_events.push((service, stream_dir.clone(), def, record));
                            }
                        }
                        WriteOutcome::TooLarge | WriteOutcome::Invalid => {
                            all_group_accepted = false;
                            self.logs_dropped.fetch_add(1, Ordering::Relaxed);
                            outcome.rejected += 1;
                            outcome.set_error("log record exceeded writer size or validity limits");
                        }
                        WriteOutcome::QueueFull
                        | WriteOutcome::WriteError
                        | WriteOutcome::Closed => {
                            all_group_accepted = false;
                            self.logs_dropped.fetch_add(1, Ordering::Relaxed);
                            outcome.storage_failed += 1;
                            outcome.set_error("local log append failed or writer queue full");
                        }
                    }
                }
                if all_group_accepted
                    && let Some(ref stream) = single_dedicated_dest
                    && stream == dest_key.as_ref()
                    && let Some(pos) = log_pos
                    && self.log_streams.lock().ok().is_some_and(|pool| {
                        stream_in_bounded_proof_set(&pool.known, stream, self.max_streams)
                    })
                {
                    outcome.log_position = Some(StreamSyncPosition {
                        stream: stream.clone(),
                        epoch: pos.epoch,
                        generation: pos.generation,
                        end_byte: pos.end_byte,
                    });
                }
            } else {
                drop(commit);
                disk_guard.release(stream_res);
                self.logs_dropped.fetch_add(count, Ordering::Relaxed);
                outcome.storage_failed += count;
                outcome.set_error("failed to open local log stream");
            }
        }
        // Release any remaining reservation & failed provisional slots BEFORE observer callbacks (R9#9, R9#13).
        drop(disk_guard);
        self.release_provisional_stream_slots(&self.log_streams, "logs", &provisional_slugs);
        if !observer_events.is_empty() && !self.observer_closed.load(Ordering::Acquire) {
            let _gate = self
                .observer_gate
                .read()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if !self.observer_closed.load(Ordering::Acquire) {
                for (service, stream_dir, def, record) in observer_events {
                    let rec_arc = Arc::new(record);
                    if let Some(worker) = &self.compute {
                        worker.send(vela_compute::Signal::Log, def.clone(), rec_arc.clone());
                    }
                    if let Some(obs) = &self.observer {
                        obs.on_log(&service, &stream_dir, &def, &rec_arc);
                    }
                }
            }
        }
        vela_meta::emit(vela_meta::Event::Stored(outcome.accepted));
        vela_meta::emit(vela_meta::Event::Ingest(outcome.accepted));
        vela_meta::emit(vela_meta::Event::Drop(
            outcome.rejected + outcome.dropped_by_policy + outcome.storage_failed,
        ));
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

        let mut spans = spans;
        let def_cache = scrub_definitions(&mut spans);
        let batch_size = spans.len();
        let mut keep = Vec::with_capacity(batch_size);
        let mut tiers = Vec::with_capacity(batch_size);
        let mut updates = self.red.as_ref().map(|_| Vec::with_capacity(batch_size));
        for (def, s) in &spans {
            if let Some(batch) = &mut updates {
                batch.push(crate::red::Update::new(def, s));
            }
            let diagnostic = s.is_failure()
                || s.events.iter().any(|e| e.name == "exception")
                || s.attributes
                    .get("error.type")
                    .and_then(serde_json::Value::as_str)
                    .is_some_and(|v| !v.trim().is_empty());
            let threshold = self
                .traces
                .slow_threshold_by_kind
                .get(s.kind.as_str())
                .unwrap_or(&self.traces.slow_threshold_ms);
            keep.push(
                self.pending.is_none()
                    || diagnostic
                    || s.duration_ms() >= *threshold as f64
                    || self
                        .traces
                        .keep_if
                        .as_ref()
                        .zip(self.keep_if.as_ref())
                        .is_some_and(|(spec, p)| {
                            let mut full = s.to_log_record(SpanProjection::Full);
                            full.attributes
                                .insert("batch.span_count".into(), batch_size.into());
                            spec.matches(p, &full.to_row(Some(def)), full.event_name.as_deref())
                        }),
            );
            tiers.push(match self.traces_mode {
                TraceMode::Full => SpanProjection::Full,
                TraceMode::ErrorsSlow if diagnostic => SpanProjection::Diagnostic,
                _ => SpanProjection::Summary,
            });
        }
        let elapsed_ms = || self.started_at.elapsed().as_millis() as u64;
        let plan = self.pending.as_ref().map(|pending| {
            let changes = pending
                .lock()
                .unwrap()
                .plan(&spans, &mut keep, elapsed_ms());
            (pending, changes)
        });
        let outcome = self.store_trace_batch(spans, &def_cache, keep, tiers);
        if !outcome.should_retry() {
            if let Some((pending, changes)) = plan {
                pending.lock().unwrap().commit(changes, elapsed_ms());
            }
            if let (Some(red), Some(updates)) = (&self.red, updates) {
                for update in updates {
                    red.offer(update);
                }
            }
        }
        vela_meta::emit(vela_meta::Event::Stored(outcome.accepted));
        vela_meta::emit(vela_meta::Event::Ingest(outcome.accepted));
        vela_meta::emit(vela_meta::Event::Drop(
            outcome.rejected + outcome.dropped_by_policy + outcome.storage_failed,
        ));
        outcome
    }

    fn store_trace_batch(
        &self,
        spans: Vec<(Arc<Definition>, OtlpSpan)>,
        def_cache: &ServiceCache,
        keep: Vec<bool>,
        tiers: Vec<SpanProjection>,
    ) -> IngestOutcome {
        let mut outcome = IngestOutcome::default();
        let batch_size = spans.len();
        let max_record_bytes = WriterOptions::default().max_record_bytes;
        let max_def_bytes = max_record_bytes as u64;
        let seg_bytes = self.traces_policy.segment_bytes.max(1);
        let mut dest_cache: HashMap<Arc<str>, Arc<str>> = HashMap::new();
        let mut provisional_slugs: Vec<String> = Vec::new();
        let mut def_len_cache: HashMap<usize, (u64, u64)> = HashMap::new();
        let mut stream_def_uses: HashMap<(Arc<str>, usize), (u64, u64)> = HashMap::new();
        let mut stream_bytes: HashMap<Arc<str>, (u64, u64, u64)> = HashMap::new();
        let mut stream_def_counts: HashMap<Arc<str>, usize> = HashMap::new();
        let mut grouped: GroupedSpans = BTreeMap::new();
        let mut kept_count = 0_u64;
        let mut exact_growth = 0_u64;

        for (((def, span), keep), tier) in spans.into_iter().zip(keep).zip(tiers) {
            let marker =
                !keep && self.traces.ended_markers && self.traces_mode == TraceMode::ErrorsSlow;
            if !keep && !marker
                || self.retention.as_ref().is_some_and(|(spec, p)| {
                    let mut full = span.to_log_record(SpanProjection::Full);
                    full.attributes
                        .insert("batch.span_count".into(), batch_size.into());
                    !spec.matches(p, &full.to_row(Some(&def)), full.event_name.as_deref())
                })
            {
                self.traces_dropped_by_policy
                    .fetch_add(1, Ordering::Relaxed);
                outcome.dropped_by_policy += 1;
                continue;
            }
            if self.writers_closed.load(Ordering::Acquire) {
                self.traces_dropped_overflow.fetch_add(1, Ordering::Relaxed);
                outcome.storage_failed += 1;
                outcome.set_error("local trace writer closed");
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
            let mut record = if marker {
                LogRecord {
                    event_name: Some("span.ended".into()),
                    trace_id: Some(span.trace_id.clone()),
                    span_id: Some(span.span_id.clone()),
                    time_unix_nano: Some(span.end_time_unix_nano),
                    received_unix_nano: span.received_unix_nano,
                    ..Default::default()
                }
            } else {
                span.project(tier, Some((&def, sha256)), self.diagnostic_limit)
            };
            let (_, slug, edits) = &def_cache[&def_ptr];
            let slug = slug.clone();
            if let Some(e) = edits {
                e.attach(&mut record);
            }
            match self.prepare_stream_record(
                &self.trace_streams,
                &mut dest_cache,
                &mut provisional_slugs,
                &slug,
                &mut record,
                max_record_bytes,
            ) {
                Ok((dest_key, line)) => {
                    let rec_bytes = line.max_disk_bytes();
                    let entry = stream_bytes
                        .entry(Arc::clone(&dest_key))
                        .or_insert((0, 0, 0));
                    let def_use = stream_def_uses
                        .entry((Arc::clone(&dest_key), def_ptr))
                        .or_insert_with(|| {
                            exact_growth = exact_growth.saturating_add(def_bytes);
                            entry.1 = entry.1.saturating_add(def_bytes);
                            *stream_def_counts.entry(Arc::clone(&dest_key)).or_insert(0) += 1;
                            (def_bytes, 0)
                        });
                    def_use.1 = def_use.1.saturating_add(1);
                    exact_growth = exact_growth.saturating_add(rec_bytes);
                    entry.0 = entry.0.saturating_add(rec_bytes);
                    entry.2 = entry.2.saturating_add(1);
                    grouped.entry(dest_key).or_default().push((
                        def,
                        line,
                        self.compute.is_some().then_some(record),
                    ));
                    kept_count += 1;
                }
                Err(RecordPrepError::Rejected) => {
                    self.traces_dropped_overflow.fetch_add(1, Ordering::Relaxed);
                    outcome.rejected += 1;
                    outcome.set_error("span record exceeded writer size or validity limits");
                }
                Err(RecordPrepError::Closed) => {
                    self.traces_dropped_overflow.fetch_add(1, Ordering::Relaxed);
                    outcome.storage_failed += 1;
                    outcome.set_error("local trace writer closed");
                }
            }
        }

        let mut per_stream_reserved: HashMap<Arc<str>, u64> = HashMap::new();
        for (dest_key, (rec_sum, unique_def_sum, rec_count)) in &stream_bytes {
            let byte_rots = rec_sum.saturating_add(*unique_def_sum) / seg_bytes;
            let def_rots = (*stream_def_counts.get(dest_key).unwrap_or(&0) / 256) as u64;
            let max_mid_rotations = rec_count
                .saturating_sub(1)
                .min(byte_rots.max(def_rots).saturating_add(1));
            let reemit_def_bytes: u64 = if max_mid_rotations == 0 {
                0
            } else {
                stream_def_uses
                    .iter()
                    .filter(|((dk, _), _)| dk == dest_key)
                    .map(|(_, &(db, uses))| {
                        db.saturating_mul(uses.saturating_sub(1).min(max_mid_rotations))
                    })
                    .sum()
            };
            let sidecar_rots = max_mid_rotations.saturating_add(1);
            let overhead = reemit_def_bytes
                .saturating_add(82_u64.saturating_mul(sidecar_rots))
                .saturating_add(512);
            exact_growth = exact_growth.saturating_add(overhead);
            per_stream_reserved.insert(
                Arc::clone(dest_key),
                rec_sum
                    .saturating_add(*unique_def_sum)
                    .saturating_add(overhead),
            );
        }

        if kept_count == 0 {
            self.release_provisional_stream_slots(
                &self.trace_streams,
                "traces",
                &provisional_slugs,
            );
            return outcome;
        }
        let mut pinned_writers: HashMap<Arc<str>, (Arc<AsyncLogWriter>, bool)> = HashMap::new();
        let disk_guard_opt = if let Some(fast) = self.try_reserve_disk_fast(exact_growth) {
            Some(fast)
        } else {
            // Slow/evicting path: pin healthy destination writers before eviction (R14#2, R15#2).
            let mut unwritable: Vec<(Arc<str>, String)> = Vec::new();
            for dest_key in grouped.keys() {
                match self.pin_stream_dest_writer(
                    &self.trace_streams,
                    "traces",
                    dest_key,
                    &self.traces_policy,
                ) {
                    Ok(Some(pinned)) => {
                        pinned_writers.insert(Arc::clone(dest_key), pinned);
                    }
                    Ok(None) => {}
                    Err(err) => unwritable.push((Arc::clone(dest_key), err)),
                }
            }
            for (bad_key, err) in unwritable {
                if let Some(bad_group) = grouped.remove(&bad_key) {
                    let n = bad_group.len() as u64;
                    kept_count = kept_count.saturating_sub(n);
                    let freed_res = per_stream_reserved.remove(&bad_key).unwrap_or(0);
                    exact_growth = exact_growth.saturating_sub(freed_res);
                    if let Some(pos) = provisional_slugs.iter().position(|x| x == bad_key.as_ref())
                    {
                        let slug = provisional_slugs.swap_remove(pos);
                        self.release_provisional_stream_slots(
                            &self.trace_streams,
                            "traces",
                            &[slug],
                        );
                    }
                    self.write_errors.fetch_add(1, Ordering::Relaxed);
                    self.traces_dropped_overflow.fetch_add(n, Ordering::Relaxed);
                    outcome.storage_failed += n;
                    outcome.set_error(err);
                }
            }
            if kept_count == 0 {
                self.release_provisional_stream_slots(
                    &self.trace_streams,
                    "traces",
                    &provisional_slugs,
                );
                return outcome;
            }
            self.try_reserve_disk_for_writers(exact_growth)
        };
        let Some(mut disk_guard) = disk_guard_opt else {
            Self::cleanup_uncommitted_pinned_writers(&self.trace_streams, pinned_writers);
            self.release_provisional_stream_slots(
                &self.trace_streams,
                "traces",
                &provisional_slugs,
            );
            self.traces_dropped_overflow
                .fetch_add(kept_count, Ordering::Relaxed);
            outcome.storage_failed += kept_count;
            if self.writers_closed.load(Ordering::Acquire) {
                outcome.set_error("local trace writer closed");
            } else {
                outcome.set_error("local storage global_max_bytes cap exceeded");
            }
            return outcome;
        };

        for (dest_key, group) in grouped {
            let (records, lines): (Vec<_>, Vec<_>) = group
                .into_iter()
                .map(|(def, line, record)| {
                    let record = record.map(|record| (Arc::clone(&def), record));
                    (record, (def, line))
                })
                .unzip();
            let count = records.len() as u64;
            let stream_res = per_stream_reserved.get(&dest_key).copied().unwrap_or(0);
            let commit = CommitGuard::enter(&self.disk_acct);
            if let Ok((_, outcomes, written_bytes, open_freed, _)) = self.write_batch_to_pool(
                &self.trace_streams,
                "traces",
                &dest_key,
                &self.traces_policy,
                false,
                lines,
                pinned_writers.remove(&dest_key),
            ) {
                commit.commit_delta_releasing(
                    written_bytes,
                    open_freed,
                    stream_res.max(written_bytes),
                    &mut disk_guard,
                );
                for (item_out, record) in outcomes.into_iter().zip(records) {
                    match item_out {
                        WriteOutcome::Accepted => {
                            if let (Some(worker), Some((def, record))) = (&self.compute, record) {
                                worker.send(vela_compute::Signal::Span, def, Arc::new(record));
                            }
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
                disk_guard.release(stream_res);
                self.traces_dropped_overflow
                    .fetch_add(count, Ordering::Relaxed);
                outcome.storage_failed += count;
                outcome.set_error("failed to open local trace stream");
            }
        }
        drop(disk_guard);
        self.release_provisional_stream_slots(&self.trace_streams, "traces", &provisional_slugs);
        outcome
    }

    pub fn ingest_metrics(&self, points: Vec<OtlpMetricPoint>) -> IngestOutcome {
        self.ingest_raw(points, vec![])
    }
    pub fn ingest_metrics_with_rejects(
        &self,
        points: Vec<OtlpMetricPoint>,
        rejects: Vec<(Arc<str>, u64)>,
    ) -> IngestOutcome {
        self.ingest_metrics_with_rejects_full(points, rejects, false)
    }
    pub fn ingest_metrics_with_rejects_full(
        &self,
        points: Vec<OtlpMetricPoint>,
        rejects: Vec<(Arc<str>, u64)>,
        overflow: bool,
    ) -> IngestOutcome {
        let mut losses = rejects
            .into_iter()
            .map(|(service, ts)| decode_loss(&service, ts, 1))
            .collect::<Vec<_>>();
        if overflow {
            losses.push(unknown_decode_loss(
                0,
                now_epoch_ms().saturating_mul(1_000_000),
                self.metrics_max_age_ms,
            ));
        }
        self.ingest_raw(points, losses)
    }
    pub(crate) fn record_malformed_metrics(&self, received_ns: u64) -> IngestOutcome {
        self.ingest_raw(
            vec![],
            vec![unknown_decode_loss(0, received_ns, self.metrics_max_age_ms)],
        )
    }

    pub(crate) fn ingest_decoded_metrics(
        &self,
        decoded: vela_otlp::DecodedMetrics,
        received_ns: u64,
    ) -> IngestOutcome {
        let mut missing = decoded.rejected;
        let mut losses = Vec::new();
        for ((service, ts), count) in decoded
            .rejected_meta
            .into_iter()
            .zip(decoded.rejected_counts)
        {
            missing = missing.saturating_sub(count);
            losses.push(decode_loss(&service, ts, count));
        }
        if missing > 0 || decoded.rejected_meta_overflow {
            losses.push(unknown_decode_loss(
                missing,
                received_ns,
                self.metrics_max_age_ms,
            ));
        }
        self.ingest_raw(decoded.points, losses)
    }

    pub fn raw_position(&self) -> Option<raw::Position> {
        self.raw_watermark.get()
    }

    // Reserve publication workspace before mutating any file. The global
    // reservation includes the old generation until CURRENT is durable.
    fn with_raw_budget<T>(
        &self,
        promotion: bool,
        work: impl FnOnce(&mut raw::Writer, raw::Budget) -> Result<T, raw::WriteError>,
    ) -> Result<T, raw::WriteError> {
        let mut writer = self
            .raw
            .lock()
            .map_err(|_| std::io::Error::other("raw writer unavailable"))?;
        let before = writer.used()?;
        let legacy = dir_bytes(&self.data_dir.join("metrics"))?;
        let cap = self.metrics_max_bytes.saturating_sub(legacy);
        let workspace = if promotion {
            writer.workspace(now_epoch_ms().saturating_mul(1_000_000))
        } else {
            raw::Writer::WAL_WORKSPACE
        };
        let mut space = cap.saturating_sub(before).min(workspace);
        let reservation = loop {
            if let Some(r) = self.try_reserve_disk_fast(space) {
                break r;
            }
            if space <= 65536 {
                break self.try_reserve_disk_for_writers(space).ok_or_else(|| {
                    std::io::Error::new(std::io::ErrorKind::StorageFull, "raw storage full")
                })?;
            }
            space /= 2;
        };
        let guard = CommitGuard::enter(&self.disk_acct);
        let now = now_epoch_ms();
        let _ = raw::take_written();
        let result = work(
            &mut writer,
            raw::Budget {
                cap,
                peak: before.saturating_add(space).min(cap),
                max_services: self.max_streams,
                now_ns: now.saturating_mul(1_000_000),
                cutoff_ns: now
                    .saturating_sub(self.metrics_max_age_ms)
                    .saturating_mul(1_000_000),
            },
        );
        self.limits.wrote(raw::take_written());
        let after = match writer.used() {
            Ok(bytes) => bytes,
            Err(error) => {
                self.mark_disk_acct_dirty();
                return result.and(Err(raw::WriteError::Visible(error)));
            }
        };
        guard.commit_delta(after, before);
        drop(reservation);
        result
    }
    pub(crate) fn count_red_drops(&self, n: u64) {
        self.metrics_dropped.fetch_add(n, Ordering::Relaxed);
    }
    pub(crate) fn flush_red(&self) {
        if let Some(r) = &self.red {
            r.flush(self);
        }
    }
    /// Commit one request's points together with the requests waiting
    /// beside it (req-g7c4m2). The first waiter leads: it commits a group in
    /// one transaction and answers each member. Nobody waits for more
    /// requests to arrive; a lone request commits at once.
    fn commit_raw(
        &self,
        points: Vec<OtlpMetricPoint>,
        losses: Vec<raw::Loss>,
    ) -> (Vec<OtlpMetricPoint>, Result<raw::Outcome, Failure>) {
        let queue = &self.metric_queue;
        let lock = || {
            queue
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
        };
        let mut state = lock();
        let id = state.next;
        state.next += 1;
        state.waiting.push_back(Request { id, points, losses });
        loop {
            if let Some(answer) = state.answers.remove(&id) {
                return answer;
            }
            if !state.leading && state.waiting.front().is_some_and(|r| r.id == id) {
                break;
            }
            state = queue
                .ready
                .wait(state)
                .unwrap_or_else(std::sync::PoisonError::into_inner);
        }
        state.leading = true;
        let n = state.waiting.len().min(raw::MAX_GROUP);
        let mut group: Vec<Request> = state.waiting.drain(..n).collect();
        drop(state);
        // Waiting requests are concurrent, so no order among them is owed.
        // Earliest samples first keeps the samples of each series in order
        // when producers send consecutive batches at once.
        group.sort_by_cached_key(|r| r.points.iter().map(|p| p.time_unix_nano).min());
        let mut lead = Lead {
            queue,
            ids: group.iter().map(|r| r.id).collect(),
        };
        let (answers, rest) = self.commit_group(group);
        let mut state = lock();
        for request in rest.into_iter().rev() {
            state.waiting.push_front(request);
        }
        state.answers.extend(answers);
        state.leading = false;
        lead.ids.clear();
        drop(lead);
        queue.ready.notify_all();
        state
            .answers
            .remove(&id)
            .unwrap_or_else(|| (vec![], Err(Failure::Visible)))
    }

    /// Commit as many requests of `group` as one transaction takes; return
    /// their answers and the requests left for the next group.
    fn commit_group(&self, group: Vec<Request>) -> (Vec<(u64, Answer)>, Vec<Request>) {
        #[cfg(test)]
        if group.iter().any(|r| {
            r.losses
                .iter()
                .any(|l| l.cause == "test: panic while leading")
        }) {
            panic!("injected group leader panic");
        }
        let taken = std::cell::Cell::new(0usize);
        let result = self.with_raw_budget(false, |writer, budget| {
            let mut series = self
                .series
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let samples = std::cell::RefCell::new(Points::new(&mut series));
            let samples = &samples;
            let mut members = group.iter().map(|request| {
                taken.set(taken.get() + 1);
                let input = request.points.iter().map(move |point| {
                    let time = point.time_unix_nano;
                    let reject = |cause: &str| raw::Loss {
                        cause: cause.into(),
                        source: sanitize_service_slug(&point.service),
                        from_ns: time,
                        through_ns: time,
                        count: 1,
                    };
                    if time < budget.cutoff_ns {
                        return Err(reject("expired raw metric"));
                    }
                    if time > budget.now_ns.saturating_add(300_000_000_000) {
                        return Err(reject("future raw metric"));
                    }
                    samples.borrow_mut().sample(point).ok_or_else(|| {
                        reject("expected gauge, delta or cumulative sum, explicit or exponential histogram")
                    })
                });
                (input, request.losses.clone())
            });
            writer.append_group(&mut members, budget)
        });
        let taken = taken.get().max(1).min(group.len());
        let mut group = group.into_iter();
        let members: Vec<Request> = group.by_ref().take(taken).collect();
        let rest = group.collect();
        let answers = match result {
            Ok(outcomes) => members
                .into_iter()
                .zip(outcomes.into_iter().map(Ok))
                .map(|(r, outcome)| (r.id, (r.points, outcome)))
                .collect(),
            // Nothing became visible: commit each member alone, so that
            // one request cannot fail another.
            Err(raw::WriteError::Retryable(_)) if members.len() > 1 => members
                .into_iter()
                .map(|r| {
                    let (mut answers, _) = self.commit_group(vec![r]);
                    answers.pop().expect("one member")
                })
                .collect(),
            Err(e) => {
                let failure = match e {
                    raw::WriteError::Retryable(_) => Failure::Retryable,
                    raw::WriteError::Visible(_) => Failure::Visible,
                };
                members
                    .into_iter()
                    .map(|r| (r.id, (r.points, Err(failure))))
                    .collect()
            }
        };
        (answers, rest)
    }

    pub(crate) fn ingest_raw(
        &self,
        points: Vec<OtlpMetricPoint>,
        losses: Vec<raw::Loss>,
    ) -> IngestOutcome {
        let mut out = IngestOutcome::default();
        if !self.metrics_enabled || (points.is_empty() && losses.is_empty()) {
            out.dropped_by_policy = points.len() as u64;
            return out;
        }
        if self.writers_closed.load(Ordering::Acquire) {
            out.storage_failed = (points.len() as u64).max(1);
            out.retryable_storage_failure = true;
            return out;
        }
        let (points, result) = self.commit_raw(points, losses);
        if let Ok(r) = result {
            out.accepted = r.accepted.len() as u64;
            out.rejected = r.rejected;
            out.error_message = r.reason;
            out.metric_position = r.position;
            self.metrics_accepted
                .fetch_add(out.accepted, Ordering::Relaxed);
            self.metrics_dropped
                .fetch_add(out.rejected, Ordering::Relaxed);
            if let Some(worker) = &self.compute {
                for &i in &r.accepted {
                    worker.metric_committed(
                        points[i].time_unix_nano.div_ceil(60_000_000_000) * 60_000,
                    );
                }
            }
            if let Some(observer) = &self.observer {
                let _gate = self
                    .observer_gate
                    .read()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                if self.observer_closed.load(Ordering::Acquire) {
                    return out;
                }
                let mut accepted = r.accepted.into_iter().peekable();
                for (i, p) in points.into_iter().enumerate() {
                    if accepted.next_if_eq(&i).is_some() {
                        observer.on_metric(&Arc::new(p));
                    }
                }
            }
        } else {
            self.write_errors.fetch_add(1, Ordering::Relaxed);
            self.metrics_dropped
                .fetch_add(points.len() as u64, Ordering::Relaxed);
            out.storage_failed = (points.len() as u64).max(1);
            if matches!(result, Err(Failure::Visible)) {
                out.nonretryable_storage_failure = true;
                out.set_error("raw metric publication uncertain");
            } else {
                out.retryable_storage_failure = true;
                out.set_error("raw metric storage unavailable");
            }
        }
        out
    }

    /// Pre-cutover fixture. Ingest decoded OTLP metric points into `vela metrics`-compatible delta interval files.
    #[cfg(test)]
    pub fn legacy_ingest_metrics(&self, points: Vec<OtlpMetricPoint>) -> IngestOutcome {
        self.legacy_ingest_metrics_with_rejects(points, Vec::new())
    }

    /// Ingest decoded OTLP metric points along with attributable decode rejections `(service, time_unix_nano)`
    /// so any interval with decode-time losses persists `IntervalStatus::Partial` (#22).
    #[cfg(test)]
    pub fn legacy_ingest_metrics_with_rejects(
        &self,
        points: Vec<OtlpMetricPoint>,
        decode_rejects: Vec<(Arc<str>, u64)>,
    ) -> IngestOutcome {
        self.legacy_ingest_metrics_with_rejects_full(points, decode_rejects, false)
    }

    #[cfg(test)]
    fn release_provisional_metric_emitters(&self, provisional: &HashSet<String>) {
        if provisional.is_empty() {
            return;
        }
        let mut state = self
            .metrics_state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        for emitter in provisional {
            if let Some(cnt) = state.provisional_refs.get_mut(emitter) {
                *cnt = cnt.saturating_sub(1);
                if *cnt == 0 {
                    state.provisional_refs.remove(emitter);
                    let created_here = state.created_dirs.remove(emitter);
                    let edir = self.data_dir.join("metrics").join(emitter);
                    if !dir_has_committed_metric_data(&edir) {
                        // Never unlink `owner.lock` in a directory this attempt did not create (R17#1).
                        if created_here {
                            let _ = fs::remove_file(edir.join("owner.lock"));
                            let _ = fs::remove_dir(&edir);
                            let _ = fs_security::sync_dir(&self.data_dir.join("metrics"));
                        }
                        state.emitters.remove(emitter);
                    }
                }
            }
        }
    }

    /// Ingest decoded OTLP metric points with decode rejection attribution and overflow flag (#17, #18).
    #[allow(clippy::too_many_lines)]
    #[cfg(test)]
    pub fn legacy_ingest_metrics_with_rejects_full(
        &self,
        points: Vec<OtlpMetricPoint>,
        decode_rejects: Vec<(Arc<str>, u64)>,
        decode_rejects_overflow: bool,
    ) -> IngestOutcome {
        let mut outcome = IngestOutcome::default();
        if !self.metrics_enabled
            || (points.is_empty() && decode_rejects.is_empty() && !decode_rejects_overflow)
        {
            outcome.dropped_by_policy = points.len() as u64;
            return outcome;
        }
        if self.writers_closed.load(Ordering::Acquire) {
            let n = points.len() as u64;
            self.metrics_dropped.fetch_add(n, Ordering::Relaxed);
            outcome.storage_failed += n.max(1);
            outcome.retryable_storage_failure = true;
            outcome.set_error("local metric writer closed");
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
            let valid_num = |n: &vela_core::Number| -> bool {
                match (n.as_int, n.as_double) {
                    (Some(_), None) => true,
                    (None, Some(d)) => d.is_finite(),
                    _ => false,
                }
            };
            let supported = match &pt.data {
                OtlpMetricData::Gauge(n) => valid_num(n),
                OtlpMetricData::Sum {
                    value, temporality, ..
                } => *temporality == AggregationTemporality::Delta && valid_num(value),
                OtlpMetricData::ExpHistogram {
                    histogram,
                    temporality,
                } => *temporality == AggregationTemporality::Delta && histogram.is_valid(),
                OtlpMetricData::Histogram {
                    histogram,
                    temporality,
                } => *temporality == AggregationTemporality::Delta && histogram.is_valid(),
            };
            if !supported {
                let reason = "only gauge and delta-temporality sum/explicit-bucket histogram/exponential-histogram data points are supported";
                self.metrics_dropped.fetch_add(1, Ordering::Relaxed);
                outcome.rejected += 1;
                outcome.set_error(reason);
                pending_point_rejects.push((slug, k, reason));
                continue;
            }
            pending_points.push((slug, k, pt));
        }

        // Phase 1b: map validated slugs to emitters under `metrics_state` ONLY (fast O(1) lookup, #6).
        // Only writable points may provisionally claim new `max_streams` slots; rejection-only
        // services without a committed emitter record conservative time-range loss markers so
        // rejected traffic cannot exhaust `max_streams` or miss `otlp-_other` overflow (R9#6, R9#14).
        let mut grouped: BTreeMap<(String, u64), Vec<OtlpMetricPoint>> = BTreeMap::new();
        let mut pre_rejections: BTreeMap<(String, u64), String> = BTreeMap::new();
        let mut provisional_emitters: HashSet<String> = HashSet::new();
        let mut tentative_overflow_buckets: HashSet<(String, u64)> = HashSet::new();
        let mut uncommitted_loss_ranges: Vec<(u64, u64)> = Vec::new();
        {
            let mut state = self
                .metrics_state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let mut slug_to_emitter: HashMap<String, (String, bool)> = HashMap::new();
            for (slug, k, pt) in pending_points {
                let (emitter, is_tentative_overflow) =
                    if let Some(entry) = slug_to_emitter.get(&slug) {
                        entry.clone()
                    } else {
                        let candidate = format!("otlp-{slug}");
                        let entry = if state.emitters.contains(&candidate) {
                            if state.provisional_refs.contains_key(&candidate)
                                && provisional_emitters.insert(candidate.clone())
                            {
                                *state.provisional_refs.entry(candidate.clone()).or_insert(0) += 1;
                            }
                            (candidate, false)
                        } else if state.emitters.len() < self.max_streams {
                            state.emitters.insert(candidate.clone());
                            if provisional_emitters.insert(candidate.clone()) {
                                *state.provisional_refs.entry(candidate.clone()).or_insert(0) += 1;
                            }
                            (candidate, false)
                        } else {
                            // Overflow while provisional slots are in-flight is tentative: a failed
                            // provisional claim can later free a dedicated slot for this service (R10#13).
                            ("otlp-_other".to_owned(), !state.provisional_refs.is_empty())
                        };
                        slug_to_emitter.insert(slug, entry.clone());
                        entry
                    };
                if is_tentative_overflow {
                    tentative_overflow_buckets.insert((emitter.clone(), k));
                }
                grouped.entry((emitter, k)).or_default().push(pt);
            }
            for (slug, k) in pending_rejects {
                let candidate = format!("otlp-{slug}");
                let resolved = slug_to_emitter
                    .get(&slug)
                    .and_then(|(em, tent)| (!*tent).then(|| em.clone()))
                    .or_else(|| {
                        (state.emitters.contains(&candidate)
                            && !state.provisional_refs.contains_key(&candidate))
                        .then_some(candidate)
                    });
                if let Some(emitter) = resolved {
                    pre_rejections.entry((emitter, k)).or_insert_with(|| {
                        "one or more metric points in interval were rejected during OTLP decode"
                            .into()
                    });
                } else {
                    uncommitted_loss_ranges.push((
                        k.saturating_mul(METRIC_INTERVAL_MS),
                        k.saturating_add(1).saturating_mul(METRIC_INTERVAL_MS),
                    ));
                }
            }
            for (slug, k, reason) in pending_point_rejects {
                let candidate = format!("otlp-{slug}");
                let resolved = slug_to_emitter
                    .get(&slug)
                    .and_then(|(em, tent)| (!*tent).then(|| em.clone()))
                    .or_else(|| {
                        (state.emitters.contains(&candidate)
                            && !state.provisional_refs.contains_key(&candidate))
                        .then_some(candidate)
                    });
                if let Some(emitter) = resolved {
                    pre_rejections
                        .entry((emitter, k))
                        .or_insert_with(|| reason.to_owned());
                } else {
                    uncommitted_loss_ranges.push((
                        k.saturating_mul(METRIC_INTERVAL_MS),
                        k.saturating_add(1).saturating_mul(METRIC_INTERVAL_MS),
                    ));
                }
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
        // dropped buckets / overflow ranges into `metrics_loss.json` BEFORE writing any sibling
        // bucket so already-complete intervals are never falsely reported as Complete (R7#12, R9#4, R9#6).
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
        let mut pre_loss_buckets: Vec<(String, u64)> = Vec::new();
        let mut exact_uncommitted_ranges: Vec<(u64, u64)> = uncommitted_loss_ranges;
        for (em, bk) in &dropped_loss_buckets {
            if !tentative_overflow_buckets.contains(&(em.clone(), *bk))
                && self
                    .data_dir
                    .join("metrics")
                    .join(em)
                    .join("job.json")
                    .exists()
            {
                pre_loss_buckets.push((em.clone(), *bk));
            } else {
                exact_uncommitted_ranges.push((
                    bk.saturating_mul(METRIC_INTERVAL_MS),
                    bk.saturating_add(1).saturating_mul(METRIC_INTERVAL_MS),
                ));
            }
        }
        let mut unattributed_ranges: Vec<(u64, u64)> = Vec::new();
        if decode_rejects_overflow {
            let mut lo = current_ms.saturating_sub(self.metrics_max_age_ms);
            let mut hi = current_ms.saturating_add(MAX_METRIC_FUTURE_SKEW_MS);
            for &(_, bk) in all_buckets_vec.iter().chain(dropped_loss_buckets.iter()) {
                lo = lo.min(bk.saturating_mul(METRIC_INTERVAL_MS));
                hi = hi.max(bk.saturating_add(1).saturating_mul(METRIC_INTERVAL_MS));
            }
            unattributed_ranges.push((lo, hi));
        }
        let pre_loss_buckets: Vec<(String, u64)> = pre_loss_buckets
            .into_iter()
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect();
        let pre_loss_ranges: Vec<(u64, u64)> = {
            let mut sorted = exact_uncommitted_ranges.clone();
            sorted.extend_from_slice(&unattributed_ranges);
            sorted.sort_unstable();
            let mut merged: Vec<(u64, u64)> = Vec::new();
            for (lo, hi) in sorted {
                if let Some(last) = merged.last_mut()
                    && lo <= last.1
                {
                    last.1 = last.1.max(hi);
                } else {
                    merged.push((lo, hi));
                }
            }
            merged
        };
        if all_buckets_vec.is_empty() && pre_loss_buckets.is_empty() && pre_loss_ranges.is_empty() {
            self.release_provisional_metric_emitters(&provisional_emitters);
            return outcome;
        }

        let metrics_root = self.data_dir.join("metrics");
        let durable_ledger = match read_metric_loss_ledger(&metrics_root) {
            Ok(l) => l,
            Err(err) => {
                self.release_provisional_metric_emitters(&provisional_emitters);
                let remaining: u64 = grouped.values().map(|v| v.len() as u64).sum();
                self.write_errors.fetch_add(1, Ordering::Relaxed);
                self.metrics_dropped.fetch_add(remaining, Ordering::Relaxed);
                outcome.storage_failed += remaining.max(1);
                outcome.retryable_storage_failure = true;
                outcome.set_error(format!("read metric loss ledger: {err}"));
                return outcome;
            }
        };
        let mut pre_merged_ledger = durable_ledger.clone().unwrap_or_default();
        for (em, bk) in &pre_loss_buckets {
            pre_merged_ledger.record_bucket(em, *bk, METRIC_INTERVAL_MS);
        }
        for &(lo, hi) in &pre_loss_ranges {
            pre_merged_ledger.record_range(lo, hi);
        }
        let loss_sync_dirty = self
            .metrics_state
            .lock()
            .map_or(true, |g| g.loss_ledger_sync_dirty);
        let pre_loss_has_entries = !pre_loss_buckets.is_empty() || !pre_loss_ranges.is_empty();
        let pre_loss_ledger_unchanged = pre_loss_has_entries
            && durable_ledger
                .as_ref()
                .is_some_and(|d| *d == pre_merged_ledger);
        let pre_loss_sync_only = pre_loss_ledger_unchanged && loss_sync_dirty;
        let pre_loss_is_noop =
            !pre_loss_has_entries || (pre_loss_ledger_unchanged && !loss_sync_dirty);
        if all_buckets_vec.is_empty() && pre_loss_is_noop {
            self.release_provisional_metric_emitters(&provisional_emitters);
            return outcome;
        }
        let (pre_loss_buckets, pre_loss_ranges) = if pre_loss_is_noop {
            (Vec::new(), Vec::new())
        } else {
            (pre_loss_buckets, pre_loss_ranges)
        };

        let earliest_end_ms = all_buckets_vec
            .iter()
            .map(|(_, k)| k.saturating_add(1).saturating_mul(METRIC_INTERVAL_MS))
            .chain(
                pre_loss_buckets
                    .iter()
                    .map(|(_, k)| k.saturating_add(1).saturating_mul(METRIC_INTERVAL_MS)),
            )
            .chain(exact_uncommitted_ranges.iter().map(|&(_, hi)| hi))
            .chain(unattributed_ranges.iter().map(|&(lo, _)| lo))
            .min();

        let pre_encoded_len = serde_json::to_vec(&pre_merged_ledger).map_or(0, |v| v.len() as u64);
        let mut worst_case_ledger = pre_merged_ledger;
        for (em, bk) in &all_buckets_vec {
            worst_case_ledger.record_bucket(em, *bk, METRIC_INTERVAL_MS);
        }
        let worst_encoded_len =
            serde_json::to_vec(&worst_case_ledger).map_or(0, |v| v.len() as u64);
        let existing_loss_len =
            fs::symlink_metadata(metrics_root.join(METRICS_LOSS_FILE)).map_or(0, |m| m.len());
        let has_pre_loss = !pre_loss_buckets.is_empty() || !pre_loss_ranges.is_empty();
        let need_loss_headroom = has_pre_loss || !all_buckets_vec.is_empty();
        let loss_headroom_bytes = if need_loss_headroom {
            let net_growth = worst_encoded_len.saturating_sub(existing_loss_len);
            worst_encoded_len
                .saturating_add(net_growth)
                .saturating_add(1024)
        } else {
            0
        };
        let pre_protected_paths: HashSet<PathBuf> = all_buckets_vec
            .iter()
            .map(|(em, k)| {
                self.data_dir
                    .join("metrics")
                    .join(em)
                    .join(format!("{k:020}.json"))
            })
            .collect();
        // Register pending paths & earliest cutoff in `MetricsState` for concurrent eviction safety (R15#5).
        let mut pending_metrics_guard = PendingMetricsGuard::register(
            &self.metrics_state,
            pre_protected_paths.iter().cloned().collect(),
            earliest_end_ms,
        );
        // Reserve upfront ONLY for the actual `pre_merged_ledger` (never unvalidated sibling
        // buckets, R16#4), and require ZERO disk reservation for a sync-only equal-ledger retry (R16#10).
        let mut pre_loss_reservation: Option<DiskReservation> = if has_pre_loss
            && !pre_loss_sync_only
        {
            let pre_need = pre_encoded_len
                .saturating_add(pre_encoded_len.saturating_sub(existing_loss_len))
                .saturating_add(512);
            let Some(res) = self.try_reserve_disk_fast(pre_need).or_else(|| {
                self.try_reserve_disk_evict(pre_need, &pre_protected_paths, earliest_end_ms, None)
            }) else {
                drop(pending_metrics_guard);
                self.release_provisional_metric_emitters(&provisional_emitters);
                let remaining: u64 = grouped.values().map(|v| v.len() as u64).sum();
                self.write_errors.fetch_add(1, Ordering::Relaxed);
                self.metrics_dropped.fetch_add(remaining, Ordering::Relaxed);
                outcome.storage_failed += remaining.max(1);
                outcome.retryable_storage_failure = true;
                outcome.set_error("insufficient disk headroom for metric loss ledger");
                return outcome;
            };
            Some(res)
        } else if loss_headroom_bytes > 0 {
            self.try_reserve_disk_fast(loss_headroom_bytes)
        } else {
            None
        };
        if (!pre_loss_buckets.is_empty() || !pre_loss_ranges.is_empty())
            && let Err(err) = self.record_metric_loss(
                &pre_loss_buckets,
                &pre_loss_ranges,
                Some(&mut pre_loss_reservation),
            )
        {
            drop(pre_loss_reservation);
            self.release_provisional_metric_emitters(&provisional_emitters);
            let remaining: u64 = grouped.values().map(|v| v.len() as u64).sum();
            self.metrics_dropped.fetch_add(remaining, Ordering::Relaxed);
            outcome.storage_failed += remaining.max(1);
            outcome.retryable_storage_failure = true;
            outcome.set_error(err);
            return outcome;
        }

        let mut succeeded_for_observer: Vec<Arc<OtlpMetricPoint>> = Vec::new();
        let mut any_replay_sensitive_commit = false;
        let mut pending_bucket_paths: HashSet<PathBuf> = all_buckets_vec
            .iter()
            .map(|(em, k)| {
                self.data_dir
                    .join("metrics")
                    .join(em)
                    .join(format!("{k:020}.json"))
            })
            .collect();
        let mut pending_bucket_ends: BTreeMap<(String, u64), u64> = all_buckets_vec
            .iter()
            .map(|(em, k)| {
                (
                    (em.clone(), *k),
                    k.saturating_add(1).saturating_mul(METRIC_INTERVAL_MS),
                )
            })
            .collect();
        let mut remaining_buckets: BTreeSet<(String, u64)> =
            all_buckets_vec.iter().cloned().collect();
        for (emitter, k) in all_buckets_vec {
            remaining_buckets.remove(&(emitter.clone(), k));
            let bucket = grouped.remove(&(emitter.clone(), k)).unwrap_or_default();
            let pre_reason = pre_rejections.remove(&(emitter.clone(), k));
            let dir = self.data_dir.join("metrics").join(&emitter);
            let path = dir.join(format!("{k:020}.json"));
            let job_path = dir.join("job.json");
            let start_ns = k.saturating_mul(interval_ns);
            let interval_end_ms = k.saturating_add(1).saturating_mul(METRIC_INTERVAL_MS);

            let bucket_has_points = !bucket.is_empty();
            let is_tentative_bucket = tentative_overflow_buckets.contains(&(emitter.clone(), k));
            let mut bucket_needs_loss = pre_reason.is_some();
            let mut bucket_had_rejected = pre_reason.is_some();
            let mut tentative_loss_published = false;
            let mut bucket_synced = false;
            let mut bucket_wrote = false;
            let storage_failed_before = outcome.storage_failed;

            let inproc_emitter_mutex = self.emitter_inproc_lock(&emitter);
            let _inproc_guard = inproc_emitter_mutex
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);

            'bucket: {
                let dir_exists = match fs::symlink_metadata(&dir) {
                    Ok(_) => true,
                    Err(err) if err.kind() == std::io::ErrorKind::NotFound => false,
                    Err(err) => {
                        let n = bucket.len() as u64;
                        if n > 0 {
                            self.write_errors.fetch_add(1, Ordering::Relaxed);
                            self.metrics_dropped.fetch_add(n, Ordering::Relaxed);
                            outcome.storage_failed += n;
                            outcome.set_error(format!(
                                "inspect metric emitter directory `{}`: {err}",
                                dir.display()
                            ));
                        }
                        break 'bucket;
                    }
                };

                if !dir_exists && bucket.is_empty() {
                    break 'bucket;
                }

                let mut emitter_lock: Option<File> = if dir_exists {
                    if let Err(err) = validate_otlp_job_record(&dir, &emitter, METRIC_INTERVAL_MS) {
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
                        break 'bucket;
                    }
                    match lock_metrics_emitter_with_access(&dir, self.evidence_access) {
                        Ok(guard) => Some(guard),
                        Err(err) => {
                            let n = bucket.len() as u64;
                            if n > 0 {
                                self.write_errors.fetch_add(1, Ordering::Relaxed);
                                self.metrics_dropped.fetch_add(n, Ordering::Relaxed);
                                outcome.storage_failed += n;
                                outcome.set_error(format!(
                                    "lock OTLP metric emitter `{emitter}`: {err}"
                                ));
                            }
                            break 'bucket;
                        }
                    }
                } else {
                    None
                };

                let mut pre_reservation: Option<DiskReservation> = None;
                let mut retries = 0_u8;

                loop {
                    let mut state = self
                        .metrics_state
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner);
                    if self.writers_closed.load(Ordering::Acquire) {
                        let n = bucket.len() as u64;
                        self.metrics_dropped.fetch_add(n, Ordering::Relaxed);
                        outcome.storage_failed += n.max(1);
                        outcome.retryable_storage_failure = true;
                        outcome.set_error("local metric writer closed");
                        break;
                    }

                    // Revalidate `job.json` under the emitter lock (#14, #16).
                    let job_exists = match validate_otlp_job_record(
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
                            break;
                        }
                    };

                    let interval_start_ms = k.saturating_mul(METRIC_INTERVAL_MS);
                    let fresh_interval_state = || match self.read_metrics_pruned_watermark() {
                        Err(_) => (
                            0_u64,
                            Vec::new(),
                            IntervalStatus::Partial,
                            Coverage {
                                complete: false,
                                unreadable_files: 1,
                                retention_gap: true,
                                pruned_until_ms: None,
                            },
                            Some("metrics pruned watermark is unreadable".into()),
                        ),
                        Ok(on_disk_wm) => {
                            let cached_wm = self.synced_metrics_pruned_wm.load(Ordering::Acquire);
                            let pruned_wm = match (on_disk_wm, cached_wm) {
                                (Some(a), b) if b > 0 => Some(a.max(b)),
                                (Some(a), _) => Some(a),
                                (None, b) if b > 0 => Some(b),
                                (None, _) => None,
                            };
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
                        match read_private_file_bounded(&path, MAX_INTERVAL_FILE_BYTES) {
                            Ok(bytes) => {
                                let len = bytes.len() as u64;
                                match serde_json::from_slice::<IntervalFile>(&bytes) {
                                    Ok(mut existing) => {
                                        if !valid_interval(&existing, &expected_job, k) {
                                            let n = bucket.len() as u64;
                                            if n > 0 {
                                                self.write_errors.fetch_add(1, Ordering::Relaxed);
                                                self.metrics_dropped
                                                    .fetch_add(n, Ordering::Relaxed);
                                                outcome.storage_failed += n;
                                                outcome.set_error(format!(
                                                "existing metric interval `{}` failed interval validation; preserving for recovery",
                                                path.display()
                                            ));
                                            }
                                            break;
                                        }
                                        let allow_legacy = existing.schema != INTERVAL_SCHEMA_V2
                                            && existing
                                                .points
                                                .iter()
                                                .all(|p| p.stream_meta.is_empty());
                                        let mut legacy_ambiguous = false;
                                        if allow_legacy {
                                            let schema = existing.schema.clone();
                                            for dp in &mut existing.points {
                                                if normalize_legacy_otlp_point(
                                                    &schema, &emitter, dp,
                                                ) {
                                                    legacy_ambiguous = true;
                                                }
                                            }
                                        }
                                        if legacy_ambiguous {
                                            existing.status = IntervalStatus::Partial;
                                            existing.coverage.complete = false;
                                            if existing.stale_reason.is_none() {
                                                existing.stale_reason = Some(
                                                "legacy v1 interval contains ambiguous vela.unit attribute"
                                                    .into(),
                                            );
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
                    let mut existing_merge_failed: Option<&'static str> = None;
                    for dp in existing_points {
                        let key = series_merge_key(&dp);
                        if let Err(err) = merge_data_point(&mut series_map, key.clone(), dp) {
                            existing_merge_failed = Some(err);
                            break;
                        }
                        if let Some(cur) = series_map.get(&key) {
                            let len = serde_json::to_vec(cur).map_or(0, |b| b.len() + 1);
                            let prev = series_json_lens.insert(key, len).unwrap_or(0);
                            points_json_bytes =
                                points_json_bytes.saturating_sub(prev).saturating_add(len);
                        }
                    }
                    if let Some(merge_err) = existing_merge_failed {
                        let n = bucket.len() as u64;
                        self.write_errors.fetch_add(1, Ordering::Relaxed);
                        self.metrics_dropped.fetch_add(n, Ordering::Relaxed);
                        outcome.storage_failed += n.max(1);
                        outcome.set_error(format!(
                            "existing metric interval `{}` merge failed ({merge_err}); preserving original file",
                            path.display()
                        ));
                        if self
                            .record_metric_loss_locked(
                                &mut state,
                                &[(emitter.clone(), k)],
                                &[],
                                Some(&mut pre_loss_reservation),
                            )
                            .is_err()
                        {
                            bucket_needs_loss = true;
                        }
                        break;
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
                            OtlpMetricData::Histogram { histogram, .. } => {
                                (PointValue::Histogram(histogram.clone()), false)
                            }
                        };

                        let attrs: serde_json::Map<String, Value> = pt
                            .attributes
                            .iter()
                            .map(|(k, v)| (k.clone(), v.clone()))
                            .collect();
                        let mut stream_meta = serde_json::Map::new();
                        if is_other_emitter {
                            stream_meta
                                .insert("service".into(), Value::String(pt.service.to_string()));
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
                                        local_error = Some(
                                            "metric interval serialized byte cap exceeded".into(),
                                        );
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

                    if lost_in_interval || local_rejected > 0 {
                        bucket_needs_loss = true;
                        bucket_had_rejected = true;
                    }
                    if lost_in_interval {
                        interval_status = IntervalStatus::Partial;
                        interval_coverage.complete = false;
                        if stale_reason.is_none() {
                            stale_reason =
                                Some("some series or points in interval were rejected".into());
                        }
                    }

                    if bucket_accepted.is_empty() && (!lost_in_interval || !job_exists) {
                        if local_rejected > 0 {
                            self.metrics_dropped
                                .fetch_add(local_rejected, Ordering::Relaxed);
                            outcome.rejected += local_rejected;
                            if let Some(e) = local_error {
                                outcome.set_error(e);
                            }
                        }
                        // Uncommitted emitter with zero admitted points must not create `job.json`
                        // or claim a permanent `max_streams` slot; fall through to conservative
                        // time-range loss marker (R10#14).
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

                    // Create and pin new metric emitter directory BEFORE any destructive eviction
                    // so read-only parents or racing external owners fail before evicting history (R16#5).
                    if emitter_lock.is_none() {
                        let existed_before_create = !matches!(
                            fs::symlink_metadata(&dir),
                            Err(ref e) if e.kind() == std::io::ErrorKind::NotFound
                        );
                        if let Err(err) =
                            ensure_evidence_dir(&dir, self.evidence_access).and_then(|()| {
                                fs_security::sync_dir(&self.data_dir.join("metrics")).map_err(|e| {
                                    format!(
                                        "sync metrics root after creating emitter `{emitter}`: {e}"
                                    )
                                })
                            })
                        {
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
                        if !existed_before_create {
                            state.created_dirs.insert(emitter.clone());
                        }
                        match lock_metrics_emitter_with_access(&dir, self.evidence_access) {
                            Ok(guard) => {
                                emitter_lock = Some(guard);
                            }
                            Err(err) => {
                                let n = bucket_accepted.len() as u64;
                                self.write_errors.fetch_add(1, Ordering::Relaxed);
                                self.metrics_dropped
                                    .fetch_add(n + local_rejected, Ordering::Relaxed);
                                outcome.rejected += local_rejected;
                                outcome.storage_failed += n;
                                outcome.set_error(format!(
                                    "lock OTLP metric emitter `{emitter}`: {err}"
                                ));
                                drop(pre_reservation);
                                break;
                            }
                        }
                        if validate_otlp_job_record(&dir, &emitter, METRIC_INTERVAL_MS).is_err()
                            || !matches!(
                                fs::symlink_metadata(&path),
                                Err(ref e) if e.kind() == std::io::ErrorKind::NotFound
                            )
                        {
                            let n = bucket_accepted.len() as u64;
                            self.write_errors.fetch_add(1, Ordering::Relaxed);
                            self.metrics_dropped
                                .fetch_add(n + local_rejected, Ordering::Relaxed);
                            outcome.rejected += local_rejected;
                            outcome.storage_failed += n;
                            outcome.set_error(format!(
                                "metric emitter `{emitter}` changed concurrently during creation"
                            ));
                            drop(pre_reservation);
                            break;
                        }
                    }

                    let locked_dest_ref = emitter_lock.as_ref().map(|_| dir.as_path());
                    let effective_cutoff_end_ms = pending_bucket_ends
                        .values()
                        .copied()
                        .min()
                        .unwrap_or(interval_end_ms)
                        .min(interval_end_ms);
                    let Some((metric_victims, plan_victim_locks)) = self
                        .plan_metric_headroom_locked(
                            &mut state,
                            current_ms,
                            &pending_bucket_paths,
                            effective_cutoff_end_ms,
                            workspace_bytes,
                            locked_dest_ref,
                        )
                    else {
                        let n = bucket_accepted.len() as u64;
                        self.metrics_dropped
                            .fetch_add(n + local_rejected, Ordering::Relaxed);
                        outcome.rejected += local_rejected;
                        outcome.storage_failed += n;
                        outcome.set_error("signals.metrics.max_bytes cap exceeded");
                        break;
                    };

                    let held_loss_res = pre_loss_reservation.as_ref().map_or(0, |r| r.bytes);
                    let missing_loss_res = loss_headroom_bytes.saturating_sub(held_loss_res);
                    let have_global_res = missing_loss_res == 0
                        && pre_reservation
                            .as_ref()
                            .is_some_and(|r| r.bytes >= workspace_bytes);
                    if !have_global_res {
                        let total_needed = workspace_bytes.saturating_add(missing_loss_res);
                        if let Some(mut guard) = self.try_reserve_disk_fast(total_needed) {
                            if missing_loss_res > 0 {
                                let mut extra = guard.split(missing_loss_res);
                                if let Some(existing) = pre_loss_reservation.as_mut() {
                                    existing.bytes = existing.bytes.saturating_add(extra.bytes);
                                    extra.bytes = 0;
                                } else {
                                    pre_loss_reservation = Some(extra);
                                }
                            }
                            pre_reservation = Some(guard);
                        } else if retries < 2 {
                            drop(plan_victim_locks);
                            drop(pre_reservation.take());
                            drop(state);
                            let Some(mut guard) = self.try_reserve_disk_evict(
                                total_needed,
                                &pending_bucket_paths,
                                Some(effective_cutoff_end_ms),
                                locked_dest_ref,
                            ) else {
                                let n = bucket_accepted.len() as u64;
                                self.metrics_dropped
                                    .fetch_add(n + local_rejected, Ordering::Relaxed);
                                outcome.rejected += local_rejected;
                                outcome.storage_failed += n;
                                outcome.set_error("local storage global_max_bytes cap exceeded");
                                break;
                            };
                            if missing_loss_res > 0 {
                                let mut extra = guard.split(missing_loss_res);
                                if let Some(existing) = pre_loss_reservation.as_mut() {
                                    existing.bytes = existing.bytes.saturating_add(extra.bytes);
                                    extra.bytes = 0;
                                } else {
                                    pre_loss_reservation = Some(extra);
                                }
                            }
                            pre_reservation = Some(guard);
                            retries += 1;
                            continue;
                        } else {
                            drop(plan_victim_locks);
                            let n = bucket_accepted.len() as u64;
                            self.metrics_dropped
                                .fetch_add(n + local_rejected, Ordering::Relaxed);
                            outcome.rejected += local_rejected;
                            outcome.storage_failed += n;
                            outcome.set_error("local storage global_max_bytes cap exceeded");
                            break;
                        }
                    }

                    let commit = CommitGuard::enter(&self.disk_acct);
                    let (_reclaimed, wm_ok) = self.apply_metric_victims_locked(
                        &mut state,
                        &metric_victims,
                        &pending_bucket_paths,
                        Some(effective_cutoff_end_ms),
                        Some(&dir),
                        &plan_victim_locks,
                        false,
                    );
                    drop(plan_victim_locks);
                    if !wm_ok
                        || (!metric_victims.is_empty()
                            && self
                                .estimated_metrics_bytes
                                .load(Ordering::Acquire)
                                .saturating_add(workspace_bytes)
                                > self.metrics_max_bytes)
                    {
                        drop(commit);
                        let n = bucket_accepted.len() as u64;
                        self.write_errors.fetch_add(1, Ordering::Relaxed);
                        self.metrics_dropped
                            .fetch_add(n + local_rejected, Ordering::Relaxed);
                        outcome.rejected += local_rejected;
                        outcome.storage_failed += n;
                        outcome.set_error(if wm_ok {
                        "failed to reclaim enough metric headroom under signals.metrics.max_bytes"
                    } else {
                        "failed to publish durable metrics pruned watermark"
                    });
                        drop(pre_reservation);
                        break;
                    }

                    let mut extra_job_bytes = 0_u64;
                    if !job_exists {
                        match ensure_otlp_job_record_locked_with_access(
                            &dir,
                            &emitter,
                            METRIC_INTERVAL_MS,
                            self.evidence_access,
                        ) {
                            Ok(fs_security::AtomicWriteOutcome::Synced) => {
                                extra_job_bytes = job_path.metadata().map_or(0, |m| m.len());
                            }
                            Ok(fs_security::AtomicWriteOutcome::PublishedUnsynced(sync_err)) => {
                                // `job.json` is visible on disk; charge its visible bytes explicitly
                                // and do NOT promote the emitter slot (no interval committed, R11#14).
                                let job_len = job_path.metadata().map_or(0, |m| m.len());
                                if job_len > 0 {
                                    commit.commit_add(job_len);
                                } else {
                                    drop(commit);
                                }
                                let n = bucket_accepted.len() as u64;
                                self.write_errors.fetch_add(1, Ordering::Relaxed);
                                self.metrics_dropped
                                    .fetch_add(n + local_rejected, Ordering::Relaxed);
                                outcome.rejected += local_rejected;
                                outcome.storage_failed += n;
                                outcome.set_error(format!(
                                    "sync OTLP metric job directory `{}`: {sync_err}",
                                    dir.display()
                                ));
                                drop(pre_reservation);
                                break;
                            }
                            Err(err) => {
                                drop(commit);
                                let n = bucket_accepted.len() as u64;
                                self.write_errors.fetch_add(1, Ordering::Relaxed);
                                self.metrics_dropped
                                    .fetch_add(n + local_rejected, Ordering::Relaxed);
                                outcome.rejected += local_rejected;
                                outcome.storage_failed += n;
                                outcome.set_error(format!(
                                    "prepare OTLP metric job `{emitter}`: {err}"
                                ));
                                drop(pre_reservation);
                                break;
                            }
                        }
                    }

                    if local_rejected > 0 {
                        bucket_had_rejected = true;
                        self.metrics_dropped
                            .fetch_add(local_rejected, Ordering::Relaxed);
                        outcome.rejected += local_rejected;
                        if let Some(e) = local_error {
                            outcome.set_error(e);
                        }
                    }

                    // For tentative overflow (`otlp-_other` while provisional slots exist) with
                    // rejected points, durably publish the cross-emitter conservative loss marker
                    // BEFORE publishing the `_other` interval so no crash/failure gap can leave a
                    // later dedicated emitter interval falsely Complete (R12#7).
                    if is_tentative_bucket && bucket_had_rejected {
                        let range = [(
                            k.saturating_mul(METRIC_INTERVAL_MS),
                            k.saturating_add(1).saturating_mul(METRIC_INTERVAL_MS),
                        )];
                        if let Err(loss_err) = self.record_metric_loss_locked(
                            &mut state,
                            &[],
                            &range,
                            Some(&mut pre_loss_reservation),
                        ) {
                            if !job_exists && extra_job_bytes > 0 {
                                let _ = fs::remove_file(&job_path);
                                let _ = fs_security::sync_dir(&dir);
                                if job_path.exists() {
                                    commit.commit_add(extra_job_bytes);
                                } else {
                                    drop(commit);
                                }
                            } else {
                                drop(commit);
                            }
                            let n = bucket_accepted.len() as u64;
                            self.write_errors.fetch_add(1, Ordering::Relaxed);
                            self.metrics_dropped.fetch_add(n, Ordering::Relaxed);
                            outcome.storage_failed += n.max(1);
                            if any_replay_sensitive_commit {
                                outcome.nonretryable_storage_failure = true;
                            } else {
                                outcome.retryable_storage_failure = true;
                            }
                            outcome.set_error(loss_err);
                            drop(pre_reservation);
                            break;
                        }
                        tentative_loss_published = true;
                    }

                    match fs_security::atomic_write_evidence_checked(
                        &path,
                        &encoded,
                        self.evidence_access,
                    ) {
                        Ok(fs_security::AtomicWriteOutcome::Synced) => {
                            bucket_synced = true;
                            bucket_wrote = true;
                            if bucket_accepted.iter().any(|p| {
                                !matches!(p.data, OtlpMetricData::Gauge(_)) || !p.has_explicit_time
                            }) {
                                any_replay_sensitive_commit = true;
                            }
                            state.index.upsert(MetricIntervalEntry {
                                end_ms: interval_end_ms,
                                k,
                                path: path.clone(),
                                len: new_len,
                                evictable: true,
                            });
                            if new_len >= existing_file_len {
                                self.estimated_metrics_bytes
                                    .fetch_add(new_len - existing_file_len, Ordering::AcqRel);
                            } else {
                                saturating_sub_atomic(
                                    &self.estimated_metrics_bytes,
                                    existing_file_len - new_len,
                                );
                            }
                            commit.commit_replace_releasing(
                                new_len,
                                existing_file_len,
                                extra_job_bytes,
                                pre_reservation.as_mut(),
                            );
                            if provisional_emitters.remove(&emitter) {
                                state.provisional_refs.remove(&emitter);
                                state.created_dirs.remove(&emitter);
                                state.emitters.insert(emitter.clone());
                            }
                            let n = bucket_accepted.len() as u64;
                            self.metrics_accepted.fetch_add(n, Ordering::Relaxed);
                            outcome.accepted += n;
                            if let Some(worker) = &self.compute {
                                worker.metric_committed(interval_end_ms);
                            }
                            succeeded_for_observer.extend(bucket_accepted);
                        }
                        Ok(fs_security::AtomicWriteOutcome::PublishedUnsynced(sync_err)) => {
                            // Directory sync failed after rename: merged deltas are already visible
                            // on disk! Account visible bytes, mark nonretryable (HTTP 500) so an
                            // OTLP retry cannot double-count sums/histograms, and record durable
                            // loss so crash-lost updates never appear Complete (R10#3, R11#1).
                            bucket_wrote = true;
                            bucket_needs_loss = true;
                            if bucket_accepted.iter().any(|p| {
                                !matches!(p.data, OtlpMetricData::Gauge(_)) || !p.has_explicit_time
                            }) {
                                any_replay_sensitive_commit = true;
                                outcome.nonretryable_storage_failure = true;
                            } else if any_replay_sensitive_commit {
                                outcome.nonretryable_storage_failure = true;
                            } else {
                                outcome.retryable_storage_failure = true;
                            }
                            state.index.upsert(MetricIntervalEntry {
                                end_ms: interval_end_ms,
                                k,
                                path: path.clone(),
                                len: new_len,
                                evictable: true,
                            });
                            if new_len >= existing_file_len {
                                self.estimated_metrics_bytes
                                    .fetch_add(new_len - existing_file_len, Ordering::AcqRel);
                            } else {
                                saturating_sub_atomic(
                                    &self.estimated_metrics_bytes,
                                    existing_file_len - new_len,
                                );
                            }
                            commit.commit_replace_releasing(
                                new_len,
                                existing_file_len,
                                extra_job_bytes,
                                pre_reservation.as_mut(),
                            );
                            if provisional_emitters.remove(&emitter) {
                                state.provisional_refs.remove(&emitter);
                                state.created_dirs.remove(&emitter);
                                state.emitters.insert(emitter.clone());
                            }
                            let n = bucket_accepted.len() as u64;
                            self.write_errors.fetch_add(1, Ordering::Relaxed);
                            self.metrics_dropped.fetch_add(n, Ordering::Relaxed);
                            outcome.storage_failed += n.max(1);
                            outcome.set_error(format!(
                                "sync metric interval directory `{}`: {sync_err}",
                                dir.display()
                            ));
                        }
                        Err(err) => {
                            if !job_exists && extra_job_bytes > 0 {
                                let _ = fs::remove_file(&job_path);
                                let _ = fs_security::sync_dir(&dir);
                                if job_path.exists() {
                                    commit.commit_add(extra_job_bytes);
                                } else {
                                    drop(commit);
                                }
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
            } // end 'bucket
            if bucket_has_points && !bucket_wrote {
                bucket_needs_loss = true;
            }
            // Persist durable loss when a bucket failed to sync OR when a tentative overflow bucket
            // had rejected points not yet published before commit (R10#13, R11#12, R12#7).
            if ((bucket_needs_loss && !bucket_synced)
                || (is_tentative_bucket && bucket_had_rejected))
                && !tentative_loss_published
            {
                let loss_res = if !is_tentative_bucket && dir_has_committed_metric_data(&dir) {
                    self.record_metric_loss(
                        &[(emitter.clone(), k)],
                        &[],
                        Some(&mut pre_loss_reservation),
                    )
                } else {
                    self.record_metric_loss(
                        &[],
                        &[(
                            k.saturating_mul(METRIC_INTERVAL_MS),
                            k.saturating_add(1).saturating_mul(METRIC_INTERVAL_MS),
                        )],
                        Some(&mut pre_loss_reservation),
                    )
                };
                if let Err(loss_err) = loss_res {
                    if outcome.storage_failed == storage_failed_before {
                        outcome.storage_failed += 1;
                    }
                    if any_replay_sensitive_commit {
                        outcome.nonretryable_storage_failure = true;
                    } else {
                        outcome.retryable_storage_failure = true;
                    }
                    outcome.set_error(loss_err);
                }
            }
            // Classify any bucket storage failure (including pre-rename write errors where the
            // loss marker succeeded) at the bucket boundary so a later bucket cannot turn a
            // pre-visible retryable 503 into 200 partialSuccess (R12#1, R13#6).
            pending_bucket_paths.remove(&path);
            pending_bucket_ends.remove(&(emitter.clone(), k));
            pending_metrics_guard.release_path(&path);
            if outcome.storage_failed > storage_failed_before {
                if any_replay_sensitive_commit {
                    outcome.nonretryable_storage_failure = true;
                } else {
                    outcome.retryable_storage_failure = true;
                    break;
                }
            }
            if outcome.retryable_storage_failure && !any_replay_sensitive_commit {
                break;
            }
        }
        // Count points in unvisited buckets after an early retryable break and persist durable
        // coverage loss markers for EVERY outstanding bucket from the original union (including
        // rejection-only buckets), using conservative time ranges when emitter routing is
        // provisional (R15#32, R16#25, R17#8).
        if !grouped.is_empty() || !remaining_buckets.is_empty() {
            let unvisited: u64 = grouped.values().map(|v| v.len() as u64).sum();
            if unvisited > 0 {
                self.metrics_dropped.fetch_add(unvisited, Ordering::Relaxed);
                outcome.storage_failed += unvisited;
            }
            for key in grouped.keys() {
                remaining_buckets.insert(key.clone());
            }
            if !remaining_buckets.is_empty() {
                let mut committed_buckets = Vec::new();
                let mut provisional_ranges = Vec::new();
                for (em, bk) in &remaining_buckets {
                    let edir = self.data_dir.join("metrics").join(em);
                    let is_provisional = tentative_overflow_buckets.contains(&(em.clone(), *bk))
                        || provisional_emitters.contains(em)
                        || !dir_has_committed_metric_data(&edir);
                    if is_provisional {
                        provisional_ranges.push((
                            bk.saturating_mul(METRIC_INTERVAL_MS),
                            bk.saturating_add(1).saturating_mul(METRIC_INTERVAL_MS),
                        ));
                    } else {
                        committed_buckets.push((em.clone(), *bk));
                    }
                }
                let loss_res = self.record_metric_loss(
                    &committed_buckets,
                    &provisional_ranges,
                    Some(&mut pre_loss_reservation),
                );
                if loss_res.is_err() {
                    let min_start = remaining_buckets
                        .iter()
                        .map(|(_, bk)| bk.saturating_mul(METRIC_INTERVAL_MS))
                        .min()
                        .unwrap_or(0);
                    let max_end = remaining_buckets
                        .iter()
                        .map(|(_, bk)| bk.saturating_add(1).saturating_mul(METRIC_INTERVAL_MS))
                        .max()
                        .unwrap_or(min_start);
                    let _ = self.record_metric_loss(
                        &[],
                        &[(min_start, max_end)],
                        Some(&mut pre_loss_reservation),
                    );
                }
            }
        }
        // Final request-wide invariant: NEVER return retryable 503 if ANY replay-sensitive delta committed (R12#1, R14#11).
        if any_replay_sensitive_commit && outcome.retryable_storage_failure {
            outcome.retryable_storage_failure = false;
            outcome.nonretryable_storage_failure = true;
        }
        drop(pre_loss_reservation);
        self.release_provisional_metric_emitters(&provisional_emitters);

        // Never forward points to remote observers when returning a storage failure (R10#5, R11#1).
        if !outcome.retryable_storage_failure
            && !outcome.nonretryable_storage_failure
            && let Some(obs) = &self.observer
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
    /// Weak-referenced per-emitter in-process lock cache so failed admissions cannot grow
    /// heap memory independently of `max_streams` (R10#10).
    #[cfg(test)]
    fn emitter_inproc_lock(&self, emitter: &str) -> Arc<Mutex<()>> {
        let mut map = self
            .metric_emitter_locks
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(existing) = map.get(emitter).and_then(Weak::upgrade) {
            return existing;
        }
        if map.len() > self.max_streams.saturating_mul(2).max(16) {
            map.retain(|_, w| w.strong_count() > 0);
        }
        let lock = Arc::new(Mutex::new(()));
        map.insert(emitter.to_owned(), Arc::downgrade(&lock));
        lock
    }

    /// Read the durable metrics pruned watermark. Returns `Ok(None)` only when absent;
    /// unreadable or malformed watermark files fail closed with `Err` (R9#10).
    fn read_metrics_pruned_watermark(&self) -> Result<Option<u64>, String> {
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct MetricsPrunedFile {
            pruned_until_ms: u64,
        }
        let wm_path = self.data_dir.join("metrics").join(METRICS_PRUNED_FILE);
        match fs_security::read_private_file_bounded(&wm_path, 64 * 1024) {
            Ok(bytes) => {
                let parsed: MetricsPrunedFile = serde_json::from_slice(&bytes)
                    .map_err(|e| format!("parse metrics pruned watermark: {e}"))?;
                Ok(Some(parsed.pruned_until_ms))
            }
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(err) => Err(format!("read metrics pruned watermark: {err}")),
        }
    }

    /// Serialize durable `pruned_metrics.json` validation + monotonic publication across
    /// every caller so concurrent evictions never regress the watermark and cached values
    /// never bypass on-disk durability validation (R10#6, R10#7).
    fn record_metrics_pruned_watermark(&self, evicted_end_ms: u64) -> Result<(), String> {
        if evicted_end_ms == 0 {
            return Ok(());
        }
        let _wm_guard = self
            .watermark_lock
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let metrics_root = self.data_dir.join("metrics");
        ensure_evidence_dir(&metrics_root, self.evidence_access)?;
        let wm_path = metrics_root.join(METRICS_PRUNED_FILE);
        let cached = self.synced_metrics_pruned_wm.load(Ordering::Acquire);
        let on_disk = self.read_metrics_pruned_watermark()?;
        if let Some(current) = on_disk
            && current >= evicted_end_ms
            && current >= cached
        {
            let file = fs_security::open_private_file_read(&wm_path)
                .map_err(|e| format!("open metrics pruned watermark for sync: {e}"))?;
            file.sync_all()
                .map_err(|e| format!("sync metrics pruned watermark file: {e}"))?;
            fs_security::sync_dir(&metrics_root)
                .map_err(|e| format!("sync metrics pruned watermark dir: {e}"))?;
            self.synced_metrics_pruned_wm
                .fetch_max(current, Ordering::AcqRel);
            return Ok(());
        }
        let current = on_disk.unwrap_or(0);
        let next = evicted_end_ms.max(current).max(cached);
        let old_len = fs::symlink_metadata(&wm_path).map_or(0, |m| m.len());
        let bytes = serde_json::to_vec(&serde_json::json!({
            "pruned_until_ms": next,
        }))
        .map_err(|e| format!("serialize metrics pruned watermark: {e}"))?;
        let new_len = bytes.len() as u64;
        let mut wm_res = self
            .try_reserve_watermark_workspace(new_len)
            .ok_or_else(|| {
                "metrics pruned watermark workspace exceeds global_max_bytes".to_string()
            })?;
        let commit = CommitGuard::enter(&self.disk_acct);
        match fs_security::atomic_write_evidence_checked(&wm_path, &bytes, self.evidence_access) {
            Ok(fs_security::AtomicWriteOutcome::Synced) => {
                commit.commit_replace_releasing(new_len, old_len, 0, Some(&mut wm_res));
                self.synced_metrics_pruned_wm
                    .fetch_max(next, Ordering::AcqRel);
                Ok(())
            }
            Ok(fs_security::AtomicWriteOutcome::PublishedUnsynced(sync_err)) => {
                commit.commit_replace_releasing(new_len, old_len, 0, Some(&mut wm_res));
                Err(format!("sync metrics pruned watermark dir: {sync_err}"))
            }
            Err(err) => {
                drop(commit);
                drop(wm_res);
                Err(format!("write metrics pruned watermark: {err}"))
            }
        }
    }

    /// Persist `metrics_loss.json` with bounded disk reservation and checked publication
    /// accounting (visible bytes are always charged even when dir sync fails, R9#15, R10#17).
    #[cfg(test)]
    fn record_metric_loss(
        &self,
        dropped_buckets: &[(String, u64)],
        overflow_ranges: &[(u64, u64)],
        mut pre_res: Option<&mut Option<DiskReservation>>,
    ) -> Result<(), String> {
        for attempt in 0..2_u8 {
            let mut guard = self
                .metrics_state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            match self.record_metric_loss_locked(
                &mut guard,
                dropped_buckets,
                overflow_ranges,
                pre_res.as_deref_mut(),
            ) {
                Ok(()) => return Ok(()),
                Err(err)
                    if attempt == 0 && err.contains("global_max_bytes") && pre_res.is_some() =>
                {
                    drop(guard);
                    let metrics_root = self.data_dir.join("metrics");
                    let mut ledger = read_metric_loss_ledger(&metrics_root)
                        .ok()
                        .flatten()
                        .unwrap_or_default();
                    for (emitter, k) in dropped_buckets {
                        ledger.record_bucket(emitter, *k, METRIC_INTERVAL_MS);
                    }
                    for &(from_ms, to_ms) in overflow_ranges {
                        ledger.record_range(from_ms, to_ms);
                    }
                    let needed = serde_json::to_vec(&ledger).map_or(0, |v| v.len() as u64);
                    let held = pre_res
                        .as_deref()
                        .and_then(Option::as_ref)
                        .map_or(0, |r| r.bytes);
                    let shortfall = needed.saturating_sub(held);
                    if shortfall == 0 {
                        return Err(err);
                    }
                    let Some(mut extra) =
                        self.try_reserve_disk_evict(shortfall, &HashSet::new(), None, None)
                    else {
                        return Err(err);
                    };
                    if let Some(slot) = pre_res.as_deref_mut() {
                        if let Some(existing) = slot.as_mut() {
                            existing.bytes = existing.bytes.saturating_add(extra.bytes);
                            extra.bytes = 0;
                        } else {
                            *slot = Some(extra);
                        }
                    }
                }
                Err(err) => return Err(err),
            }
        }
        Err("local storage global_max_bytes cap exceeded for metrics loss ledger".into())
    }

    /// Same as [`Self::record_metric_loss`] when the caller already holds `metrics_state` (R13#1).
    #[cfg(test)]
    fn record_metric_loss_locked(
        &self,
        state_guard: &mut MetricsState,
        dropped_buckets: &[(String, u64)],
        overflow_ranges: &[(u64, u64)],
        mut pre_res: Option<&mut Option<DiskReservation>>,
    ) -> Result<(), String> {
        if self.writers_closed.load(Ordering::Acquire) {
            return Err("local metric writer closed".into());
        }
        let metrics_root = self.data_dir.join("metrics");
        let existing_opt = match read_metric_loss_ledger(&metrics_root) {
            Ok(l) => l,
            Err(err) => {
                self.write_errors.fetch_add(1, Ordering::Relaxed);
                return Err(format!("read metric loss ledger: {err}"));
            }
        };
        let mut ledger = existing_opt.clone().unwrap_or_default();
        for (emitter, k) in dropped_buckets {
            ledger.record_bucket(emitter, *k, METRIC_INTERVAL_MS);
        }
        for &(from_ms, to_ms) in overflow_ranges {
            ledger.record_range(from_ms, to_ms);
        }
        if existing_opt.as_ref().is_some_and(|cur| *cur == ledger) {
            if state_guard.loss_ledger_sync_dirty {
                match fs_security::sync_dir(&metrics_root) {
                    Ok(()) => {
                        state_guard.loss_ledger_sync_dirty = false;
                        return Ok(());
                    }
                    Err(sync_err) => {
                        self.write_errors.fetch_add(1, Ordering::Relaxed);
                        return Err(format!("sync metric loss ledger dir: {sync_err}"));
                    }
                }
            }
            return Ok(());
        }
        let encoded = serde_json::to_vec(&ledger).map_err(|err| {
            self.write_errors.fetch_add(1, Ordering::Relaxed);
            format!("serialize metric loss ledger: {err}")
        })?;
        let loss_path = metrics_root.join(METRICS_LOSS_FILE);
        let old_len = fs::symlink_metadata(&loss_path).map_or(0, |m| m.len());
        let new_len = encoded.len() as u64;
        let mut local_res: Option<DiskReservation> = None;
        let has_pre = pre_res.as_deref().is_some_and(Option::is_some);
        let use_pre = if let Some(Some(r)) = pre_res.as_deref_mut() {
            if r.bytes >= new_len {
                true
            } else {
                let shortfall = new_len.saturating_sub(r.bytes);
                self.try_top_up_reservation_fast(r, shortfall)
            }
        } else {
            false
        };
        if !use_pre {
            if has_pre {
                self.write_errors.fetch_add(1, Ordering::Relaxed);
                return Err(
                    "local storage global_max_bytes cap exceeded for metrics loss ledger".into(),
                );
            }
            let Some(res) = self.try_reserve_disk_fast(new_len) else {
                self.write_errors.fetch_add(1, Ordering::Relaxed);
                return Err(
                    "local storage global_max_bytes cap exceeded for metrics loss ledger".into(),
                );
            };
            local_res = Some(res);
        }
        ensure_evidence_dir(&metrics_root, self.evidence_access).inspect_err(|_| {
            self.write_errors.fetch_add(1, Ordering::Relaxed);
        })?;
        let commit = CommitGuard::enter(&self.disk_acct);
        let release_res = |commit: CommitGuard<'_>,
                           pre: Option<&mut Option<DiskReservation>>,
                           mut local: Option<DiskReservation>| {
            if use_pre && let Some(Some(r)) = pre {
                // Only release the net growth from the shared pre-reservation so remaining
                // buckets in the same request keep their reserved headroom.
                let mut g = commit
                    .acct
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                if new_len >= old_len {
                    let growth = new_len - old_len;
                    g.total_bytes = g.total_bytes.saturating_add(growth);
                    r.release_locked(&mut g, growth);
                } else {
                    g.total_bytes = g.total_bytes.saturating_sub(old_len - new_len);
                }
                g.write_gen = g.write_gen.wrapping_add(1);
                g.in_flight_commits = g.in_flight_commits.saturating_sub(1);
                let mut c = commit;
                c.finished = true;
                return;
            }
            commit.commit_replace_releasing(new_len, old_len, 0, local.as_mut());
        };
        match fs_security::atomic_write_evidence_checked(&loss_path, &encoded, self.evidence_access)
        {
            Ok(fs_security::AtomicWriteOutcome::Synced) => {
                state_guard.loss_ledger_sync_dirty = false;
                release_res(commit, pre_res, local_res);
                Ok(())
            }
            Ok(fs_security::AtomicWriteOutcome::PublishedUnsynced(sync_err)) => {
                // Account visible bytes and require a subsequent dir sync before any no-op ack (R10#17, R15#6).
                state_guard.loss_ledger_sync_dirty = true;
                release_res(commit, pre_res, local_res);
                self.write_errors.fetch_add(1, Ordering::Relaxed);
                Err(format!("sync metric loss ledger dir: {sync_err}"))
            }
            Err(err) => {
                drop(commit);
                self.write_errors.fetch_add(1, Ordering::Relaxed);
                Err(format!("write metric loss ledger: {err}"))
            }
        }
    }

    #[cfg(test)]
    fn metric_loss_affects(&self, emitter: &str, k: u64, start_ms: u64, end_ms: u64) -> bool {
        let metrics_root = self.data_dir.join("metrics");
        match read_metric_loss_ledger(&metrics_root) {
            Ok(Some(ledger)) => ledger.affects(emitter, k, start_ms, end_ms),
            Ok(None) => false,
            Err(_) => true,
        }
    }

    fn unlink_metric_victim(
        &self,
        end_ms: u64,
        path: &Path,
        locked_dest_dir: Option<&Path>,
        held_emitter_locks: &HashMap<PathBuf, File>,
    ) -> MetricVictimUnlink {
        let Some(victim_dir) = path.parent() else {
            return MetricVictimUnlink::Skipped;
        };
        let Some(victim_emitter) = victim_dir.file_name().and_then(|n| n.to_str()) else {
            return MetricVictimUnlink::Skipped;
        };
        let Some(k) = parse_interval_k(path) else {
            return MetricVictimUnlink::Skipped;
        };
        let _victim_lock =
            if locked_dest_dir == Some(victim_dir) || held_emitter_locks.contains_key(victim_dir) {
                None
            } else {
                let Ok(lock) = lock_metrics_emitter_with_access(victim_dir, self.evidence_access)
                else {
                    return MetricVictimUnlink::Skipped;
                };
                Some(lock)
            };
        let Some(actual_len) =
            validate_otlp_interval_file_for_eviction(victim_dir, victim_emitter, path, k)
        else {
            return MetricVictimUnlink::Skipped;
        };
        if self.record_metrics_pruned_watermark(end_ms).is_err() {
            self.write_errors.fetch_add(1, Ordering::Relaxed);
            return MetricVictimUnlink::WatermarkFailed;
        }
        if fs::remove_file(path).is_err() {
            return MetricVictimUnlink::Skipped;
        }
        if fs_security::sync_dir(victim_dir).is_err() {
            self.write_errors.fetch_add(1, Ordering::Relaxed);
            self.mark_unlink_sync_dirty(victim_dir);
            return MetricVictimUnlink::SyncFailed;
        }
        MetricVictimUnlink::Reclaimed(actual_len)
    }

    #[cfg(test)]
    fn plan_metric_headroom_locked(
        &self,
        state: &mut MetricsState,
        now_ms: u64,
        protected_paths: &HashSet<PathBuf>,
        incoming_end_ms: u64,
        workspace_bytes: u64,
        locked_dest_dir: Option<&Path>,
    ) -> Option<PlannedMetricHeadroom> {
        if self.writers_closed.load(Ordering::Acquire) {
            return None;
        }
        let metrics_root = self.data_dir.join("metrics");
        if !state.index.ensure_fresh(&metrics_root) {
            return None;
        }
        let cutoff_ms = now_ms.saturating_sub(self.metrics_max_age_ms);

        let has_expired = state
            .index
            .oldest_end_ms()
            .is_some_and(|oldest| oldest < cutoff_ms);
        if !has_expired
            && state.index.total_bytes.saturating_add(workspace_bytes) <= self.metrics_max_bytes
        {
            self.estimated_metrics_bytes
                .store(state.index.total_bytes, Ordering::Release);
            return Some((Vec::new(), HashMap::new()));
        }

        let no_locks: HashMap<PathBuf, File> = HashMap::new();
        let mut watermark_failed = false;
        if has_expired {
            let expired_keys: Vec<(u64, PathBuf)> = state
                .index
                .by_end
                .iter()
                .take_while(|(end_ms, _)| *end_ms < cutoff_ms)
                .cloned()
                .collect();
            for (end_ms, ep) in expired_keys {
                if watermark_failed {
                    break;
                }
                let Some(entry) = state.index.entries.get(&ep) else {
                    continue;
                };
                if !entry.evictable || state.is_path_protected(&ep, protected_paths) {
                    continue;
                }
                let commit = CommitGuard::enter(&self.disk_acct);
                match self.unlink_metric_victim(end_ms, &ep, locked_dest_dir, &no_locks) {
                    MetricVictimUnlink::Reclaimed(actual_len) => {
                        state.index.remove(&ep);
                        commit.commit_remove(actual_len);
                    }
                    MetricVictimUnlink::WatermarkFailed => {
                        drop(commit);
                        watermark_failed = true;
                    }
                    MetricVictimUnlink::SyncFailed => {
                        state.index.dirty = true;
                        drop(commit);
                        watermark_failed = true;
                    }
                    MetricVictimUnlink::Skipped => {
                        drop(commit);
                    }
                }
            }
        }
        let total_bytes = state.index.total_bytes;
        self.estimated_metrics_bytes
            .store(total_bytes, Ordering::Release);

        if total_bytes.saturating_add(workspace_bytes) <= self.metrics_max_bytes {
            return Some((Vec::new(), HashMap::new()));
        }
        if watermark_failed {
            return None;
        }
        let target = self.metrics_max_bytes.saturating_sub(workspace_bytes);
        let mut planned_total = total_bytes;
        let mut victims = Vec::new();
        let mut held_locks: HashMap<PathBuf, File> = HashMap::new();
        let effective_cap = state
            .effective_max_evict_end_ms(Some(incoming_end_ms))
            .unwrap_or(incoming_end_ms);
        let ordered_paths: Vec<PathBuf> = state
            .index
            .by_end
            .iter()
            .take_while(|(end_ms, _)| *end_ms < effective_cap)
            .map(|(_, p)| p.clone())
            .collect();
        for ep in ordered_paths {
            if planned_total <= target {
                break;
            }
            let Some(entry) = state.index.entries.get(&ep) else {
                continue;
            };
            if !entry.evictable
                || state.is_path_protected(&ep, protected_paths)
                || entry.end_ms >= effective_cap
            {
                continue;
            }
            let Some(vdir) = ep.parent() else {
                continue;
            };
            let Some(vemitter) = vdir.file_name().and_then(|n| n.to_str()) else {
                continue;
            };
            if locked_dest_dir != Some(vdir) && !held_locks.contains_key(vdir) {
                let Ok(lock) = lock_metrics_emitter_with_access(vdir, self.evidence_access) else {
                    continue;
                };
                held_locks.insert(vdir.to_path_buf(), lock);
            }
            let Some(actual_len) =
                validate_otlp_interval_file_for_eviction(vdir, vemitter, &ep, entry.k)
            else {
                continue;
            };
            planned_total = planned_total.saturating_sub(actual_len);
            victims.push((entry.end_ms, ep, actual_len));
        }
        (planned_total.saturating_add(workspace_bytes) <= self.metrics_max_bytes)
            .then_some((victims, held_locks))
    }

    #[allow(clippy::too_many_arguments)]
    fn apply_metric_victims_locked(
        &self,
        state: &mut MetricsState,
        victims: &[(u64, PathBuf, u64)],
        protected_metrics: &HashSet<PathBuf>,
        max_metric_evict_end_ms: Option<u64>,
        locked_dest_dir: Option<&Path>,
        held_emitter_locks: &HashMap<PathBuf, File>,
        stop_when_under_global_target: bool,
    ) -> (u64, bool) {
        if self.writers_closed.load(Ordering::Acquire) {
            return (0, false);
        }
        let eff_cutoff = state.effective_max_evict_end_ms(max_metric_evict_end_ms);
        let eligible: Vec<&(u64, PathBuf, u64)> = victims
            .iter()
            .filter(|(end_ms, path, _)| {
                !state.is_path_protected(path, protected_metrics)
                    && eff_cutoff.is_none_or(|cut| *end_ms < cut)
            })
            .collect();
        if eligible.is_empty() {
            return (0, true);
        }
        // Sort ascending and let `unlink_metric_victim` advance `pruned_metrics.json` for each
        // victim immediately before unlinking it so early-stop or skipped victims never publish
        // phantom loss watermarks (R17#18).
        let mut eligible = eligible;
        eligible.sort_by_key(|(end_ms, path, _)| (*end_ms, path.clone()));
        let mut reclaimed = 0_u64;
        for (end_ms, path, _planned_len) in eligible {
            if stop_when_under_global_target {
                match self.coherent_committed_and_target() {
                    Some((cur_total, cur_target)) if cur_total <= cur_target => break,
                    None => break,
                    Some(_) => {}
                }
            }
            let commit = CommitGuard::enter(&self.disk_acct);
            match self.unlink_metric_victim(*end_ms, path, locked_dest_dir, held_emitter_locks) {
                MetricVictimUnlink::Reclaimed(actual_len) => {
                    state.index.remove(path);
                    saturating_sub_atomic(&self.estimated_metrics_bytes, actual_len);
                    commit.commit_remove(actual_len);
                    reclaimed = reclaimed.saturating_add(actual_len);
                }
                MetricVictimUnlink::WatermarkFailed => {
                    drop(commit);
                    return (reclaimed, false);
                }
                MetricVictimUnlink::SyncFailed => {
                    state.index.dirty = true;
                    drop(commit);
                    return (reclaimed, false);
                }
                MetricVictimUnlink::Skipped => {
                    drop(commit);
                }
            }
        }
        (reclaimed, true)
    }

    /// Flush all open log and trace writers to disk (used in tests and graceful shutdown).
    pub fn flush_all(&self) {
        self.flush_red();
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
    /// Capture a coherent `(committed_total_bytes, target_bytes)` snapshot from the EXACT same
    /// `disk_acct` lock acquisition (after briefly waiting for `in_flight_commits == 0`), so a
    /// settled reservation can never be double-counted in both `total` and `reserved_bytes` (R11#9, R12#5).
    fn coherent_committed_and_target(&self) -> Option<(u64, u64)> {
        if !self.drain_pending_unlink_syncs() {
            return None;
        }
        // O(1) guarded fast path when accounting is clean, quiescent, and all unlink dir syncs
        // succeeded, avoiding O(N^2) recursive directory walks during bulk eviction (R16#29).
        {
            let g = self
                .disk_acct
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if !g.needs_reconcile
                && g.in_flight_commits == 0
                && g.pending_unlink_sync_dirs.is_empty()
            {
                let write_cap = write_admission_cap(self.global_max_bytes);
                let target = write_cap
                    .saturating_sub(g.reserved_bytes.saturating_add(g.evict_pending_bytes));
                return Some((g.total_bytes, target));
            }
        }
        for _ in 0..25_u8 {
            let (gen_before, in_flight, has_pending_sync) = {
                let g = self
                    .disk_acct
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                (
                    g.write_gen,
                    g.in_flight_commits,
                    !g.pending_unlink_sync_dirs.is_empty(),
                )
            };
            if has_pending_sync && !self.drain_pending_unlink_syncs() {
                return None;
            }
            if in_flight == 0 {
                let Ok(scanned) = storage_bytes(&self.data_dir) else {
                    let mut g = self
                        .disk_acct
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner);
                    g.needs_reconcile = true;
                    return None;
                };
                let mut g = self
                    .disk_acct
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                if g.in_flight_commits == 0
                    && g.write_gen == gen_before
                    && g.pending_unlink_sync_dirs.is_empty()
                {
                    g.total_bytes = scanned;
                    g.needs_reconcile = false;
                    let write_cap = write_admission_cap(self.global_max_bytes);
                    let target = write_cap
                        .saturating_sub(g.reserved_bytes.saturating_add(g.evict_pending_bytes));
                    return Some((scanned, target));
                }
            }
            std::thread::sleep(Duration::from_millis(2));
        }
        let g = self
            .disk_acct
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if g.needs_reconcile || !g.pending_unlink_sync_dirs.is_empty() {
            return None;
        }
        let write_cap = write_admission_cap(self.global_max_bytes);
        Some((
            g.total_bytes,
            write_cap.saturating_sub(g.reserved_bytes.saturating_add(g.evict_pending_bytes)),
        ))
    }

    /// Give an idle owner time to drain pending daily work between WAL
    /// commits, releasing the writer and disk reservation after each slice.
    pub(crate) fn drain_raw_slice(&self, waited: Duration) -> Slice {
        if !self
            .raw
            .try_lock()
            .is_ok_and(|w| w.pending_promotion(now_epoch_ms().saturating_mul(1_000_000)))
        {
            return Slice::Done(Duration::ZERO);
        }
        let Some(_turn) = self.limits.start_background(waited) else {
            return Slice::Waits;
        };
        let cpu = vela_compute::cpu_time(true);
        if self
            .with_raw_budget(true, |w, b| Ok(w.maintain(b)?))
            .is_err()
        {
            return Slice::Failed;
        }
        let cpu = vela_compute::cpu_time(true).saturating_sub(cpu);
        Slice::Done(self.limits.rest(0, cpu))
    }

    /// Count what queues, caches and indexes hold, for `limits.max_memory_bytes`.
    /// Records in the queue of a writer belong to a request, which holds memory
    /// for them until they are stored.
    pub(crate) fn measure_memory(&self) {
        // An unavailable part keeps its last value through `resident`.
        let mut sizes = self
            .resident
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Ok(raw) = self.raw.try_lock() {
            sizes[0] = raw.resident_bytes() as u64;
        }
        if let Ok(metrics) = self.metrics_state.try_lock() {
            sizes[1] = metrics.index.memory() as u64;
        }
        for (size, pool) in [(2, &self.log_streams), (3, &self.trace_streams)] {
            if let Ok(pool) = pool.try_lock() {
                sizes[size] = pool.open.len() as u64 * WRITER_MEMORY;
            }
        }
        sizes[4] = self.observer.as_ref().map_or(0, |o| o.queued_bytes());
        self.limits.measured(sizes.iter().sum());
    }

    pub fn enforce_global_cap(&self) -> bool {
        if self
            .with_raw_budget(true, |w, b| Ok(w.maintain(b)?))
            .is_err()
        {
            self.write_errors.fetch_add(1, Ordering::Relaxed);
        }
        let _evict_guard = self
            .evict_lock
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        self.enforce_global_cap_locked(&HashSet::new(), None, None, false)
    }

    /// Evict down to a coherent committed+reserved target under `evict_lock` (Level 1), obeying
    /// `max_metric_evict_end_ms` so backfills never evict newer metric intervals (#11), reclaiming
    /// open/unopened raw files (#12), and reconciling disk totals atomically with `disk_acct` (#7, R12#5).
    /// Run a bounded, owner-coordinated age sweep over dormant unopened log/trace streams so
    /// expired telemetry ages out after restart even below `global_max_bytes` (R14#31).
    fn sweep_dormant_unopened_streams(&self, now_ms: u64) {
        const MAX_DORMANT_SWEEP_DIRS: usize = 64;
        let open_logs: HashSet<String> = self
            .log_streams
            .lock()
            .map(|g| g.open.keys().cloned().collect())
            .unwrap_or_default();
        let open_traces: HashSet<String> = self
            .trace_streams
            .lock()
            .map(|g| g.open.keys().cloned().collect())
            .unwrap_or_default();
        let mut candidates: Vec<(PathBuf, u64)> = Vec::new();
        for (sub, open_slugs, retain_secs) in [
            ("logs", &open_logs, self.logs_policy.retain_seconds),
            ("traces", &open_traces, self.traces_policy.retain_seconds),
        ] {
            let mut dirs = Self::list_stream_dirs(&self.data_dir.join(sub));
            dirs.sort();
            for dir in dirs {
                if let Some(name) = dir.file_name().and_then(|n| n.to_str())
                    && open_slugs.contains(name)
                {
                    continue;
                }
                if is_legacy_stream_dir(&dir).unwrap_or(true) {
                    continue;
                }
                candidates.push((dir, retain_secs));
            }
        }
        if candidates.is_empty() {
            return;
        }
        let total = candidates.len();
        let start = self.dormant_sweep_cursor.load(Ordering::Relaxed) % total;
        let limit = MAX_DORMANT_SWEEP_DIRS.min(total);
        let mut visited = 0_usize;
        for step in 0..limit {
            if self.writers_closed.load(Ordering::Acquire) {
                break;
            }
            let Some(wm_res) = self.try_reserve_watermark_workspace(STREAM_WM_TEMP_BYTES) else {
                break;
            };
            let (dir, retain_secs) = &candidates[(start + step) % total];
            visited += 1;
            let commit = CommitGuard::enter(&self.disk_acct);
            if let Ok((_, added, freed)) = retain_unopened_age_only_with_access(
                dir,
                *retain_secs,
                now_ms,
                self.evidence_access,
            ) {
                commit.commit_delta(added, freed);
            } else {
                drop(commit);
                self.mark_unlink_sync_dirty(dir);
            }
            drop(wm_res);
        }
        if visited > 0 {
            self.dormant_sweep_cursor
                .store((start + visited) % total, Ordering::Relaxed);
        }
    }

    /// Every log and trace stream that this version writes to.
    pub(crate) fn verifiable_streams(&self) -> Vec<(&'static str, PathBuf)> {
        ["logs", "traces"]
            .into_iter()
            .flat_map(|kind| {
                Self::list_stream_dirs(&self.data_dir.join(kind))
                    .into_iter()
                    .filter(|dir| !is_legacy_stream_dir(dir).unwrap_or(true))
                    .map(move |dir| (kind, dir))
            })
            .collect()
    }

    /// Save the results of a verification as the owner of its stream. `false`
    /// means to try again later.
    pub(crate) fn save_verification(
        &self,
        kind: &str,
        verification: &mut vela_fs::Verification,
    ) -> bool {
        let dir = verification.dir().to_path_buf();
        let Some(slug) = dir.file_name().and_then(|name| name.to_str()) else {
            return false;
        };
        let pool = if kind == "logs" {
            &self.log_streams
        } else {
            &self.trace_streams
        };
        // An open writer owns the stream until it is dropped. Keep a closed
        // stream closed meanwhile, so that its next writer finds it unlocked.
        let mut _writer = None;
        let mut opening = None;
        match Self::acquire_dest_open_lock(pool, slug) {
            Err(()) => return false,
            Ok(Ok(writer)) => _writer = Some(writer),
            Ok(Err(lock)) => opening = Some(lock),
        }
        let saved = (|| {
            let _opening = opening.as_ref().map(|lock| {
                lock.lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
            });
            let _owner = match &opening {
                Some(_) => Some(vela_fs::try_lock_stream_dir(&dir).ok()?),
                None => None,
            };
            let space =
                self.try_reserve_watermark_workspace_mode(verification.save_bytes(), false)?;
            let commit = CommitGuard::enter(&self.disk_acct);
            if let Ok((added, removed)) = verification.save(self.evidence_access) {
                commit.commit_delta(added, removed);
            } else {
                drop(commit);
                self.mark_disk_acct_dirty();
                return None;
            }
            drop(space);
            Some(())
        })();
        if let Some(lock) = &opening {
            Self::release_dest_open_lock(pool, slug, lock);
        }
        saved.is_some()
    }

    fn enforce_global_cap_locked(
        &self,
        protected_metrics: &HashSet<PathBuf>,
        max_metric_evict_end_ms: Option<u64>,
        locked_dest_dir: Option<&Path>,
        require_feasible: bool,
    ) -> bool {
        if self.writers_closed.load(Ordering::Acquire) {
            return false;
        }
        let now_ms = now_epoch_ms();
        self.last_cap_check_ms.store(now_ms, Ordering::Relaxed);

        let mut held_emitter_locks: HashMap<PathBuf, File> = HashMap::new();
        let mut held_stream_locks: HashMap<PathBuf, File> = HashMap::new();

        // Always sweep expired metrics and (on periodic/startup maintenance) dormant unopened
        // log/trace streams BEFORE non-expired byte eviction (R14#31).
        if !require_feasible {
            self.sweep_dormant_unopened_streams(now_ms);
        }
        let mut metrics_evict_blocked = !self.prune_expired_metrics_only(
            now_ms,
            protected_metrics,
            locked_dest_dir,
            &held_emitter_locks,
        );

        let Some((mut total, mut target_bytes)) = self.coherent_committed_and_target() else {
            return false;
        };
        let mut excluded: HashSet<PathBuf> = HashSet::new();
        let mut rotated_dirs: HashSet<PathBuf> = HashSet::new();
        for p in protected_metrics {
            excluded.insert(p.clone());
        }

        let wm_growth_headroom: u64 = 128;
        let mut preflight_stream_reclaimable = 0_u64;
        let mut planned_backfill_metrics: Vec<(u64, PathBuf, u64)> = Vec::new();
        // Run feasibility + lock preflight for EVERY slow-path admission (logs, traces, AND
        // metrics), never unlinking non-expired history when net reclaimable bytes cannot satisfy
        // the admission (R14#2, R14#23).
        let mut skip_eviction = if require_feasible && total > target_bytes {
            let shortfall = total.saturating_sub(target_bytes);
            let (stream_reclaimable, stream_wm_workspace, metric_victims) = self
                .preflight_reclaimable_and_lock(
                    protected_metrics,
                    max_metric_evict_end_ms,
                    locked_dest_dir,
                    metrics_evict_blocked,
                    shortfall,
                    wm_growth_headroom,
                    &mut held_emitter_locks,
                    &mut held_stream_locks,
                );
            preflight_stream_reclaimable = stream_reclaimable;
            let metric_reclaimable: u64 = metric_victims.iter().map(|(_, _, l)| *l).sum();
            let wm_cost = stream_wm_workspace.saturating_add(if metric_victims.is_empty() {
                0
            } else {
                wm_growth_headroom
            });
            // Account for net stream watermark growth AND temporary watermark workspace (R10#8, R14#23).
            let mut abort = total
                .saturating_add(wm_cost)
                .saturating_sub(stream_reclaimable.saturating_add(metric_reclaimable))
                > target_bytes;
            // Do NOT advance `pruned_metrics.json` upfront in preflight before eligibility and
            // early-stop checks; each victim publishes its watermark immediately before unlink
            // under `metrics_state` (R17#18).
            if !abort && !metric_victims.is_empty() {
                if let Some((fresh_total, fresh_target)) = self.coherent_committed_and_target() {
                    total = fresh_total;
                    target_bytes = fresh_target;
                    if total
                        .saturating_add(wm_cost)
                        .saturating_sub(stream_reclaimable.saturating_add(metric_reclaimable))
                        > target_bytes
                    {
                        abort = true;
                    } else {
                        planned_backfill_metrics = metric_victims;
                    }
                } else {
                    abort = true;
                }
            }
            if abort {
                held_emitter_locks.clear();
                held_stream_locks.clear();
            }
            abort
        } else {
            false
        };

        // Execute the exact pre-validated, watermark-published backfill metric victims first (R10#8).
        if !skip_eviction && !planned_backfill_metrics.is_empty() {
            let mut mstate = self
                .metrics_state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let (reclaimed, wm_ok) = self.apply_metric_victims_locked(
                &mut mstate,
                &planned_backfill_metrics,
                protected_metrics,
                max_metric_evict_end_ms,
                locked_dest_dir,
                &held_emitter_locks,
                true,
            );
            total = total.saturating_sub(reclaimed);
            if !wm_ok {
                metrics_evict_blocked = true;
            }
            // Recheck feasibility unconditionally using actual reclaimed bytes so a `Skipped`
            // metric victim stops eviction BEFORE deleting additional log/trace history (R12#8).
            if total.saturating_sub(preflight_stream_reclaimable) > target_bytes {
                skip_eviction = true;
            }
        }
        // In backfill mode (`max_metric_evict_end_ms.is_some()`), NEVER delete unplanned metric
        // intervals outside the locked, watermark-budgeted preflight plan (R11#10).
        if max_metric_evict_end_ms.is_some() {
            metrics_evict_blocked = true;
        }

        if !skip_eviction && !metrics_evict_blocked {
            let (freed_m, wm_ok) = self.prune_metrics_size_cap(
                protected_metrics,
                max_metric_evict_end_ms,
                locked_dest_dir,
                &held_emitter_locks,
            );
            if !wm_ok {
                metrics_evict_blocked = true;
                if max_metric_evict_end_ms.is_some()
                    && total
                        .saturating_sub(freed_m)
                        .saturating_sub(preflight_stream_reclaimable)
                        > target_bytes
                {
                    skip_eviction = true;
                }
            }
            if freed_m > 0 {
                total = total.saturating_sub(freed_m);
            }
        }

        let mut stream_seg_plan: Vec<EvictVictim> = Vec::new();
        let mut plan_built = false;
        let mut open_log_slugs = HashSet::new();
        let mut open_trace_slugs = HashSet::new();
        let build_stream_plan = |excluded: &HashSet<PathBuf>,
                                 open_log_slugs: &mut HashSet<String>,
                                 open_trace_slugs: &mut HashSet<String>,
                                 plan: &mut Vec<EvictVictim>| {
            plan.clear();
            open_log_slugs.clear();
            open_trace_slugs.clear();
            let open_log_snap: Vec<(String, Arc<AsyncLogWriter>)> = self
                .log_streams
                .lock()
                .map(|guard| {
                    guard
                        .open
                        .iter()
                        .map(|(slug, w)| (slug.clone(), Arc::clone(w)))
                        .collect()
                })
                .unwrap_or_default();
            for (slug, w) in open_log_snap {
                open_log_slugs.insert(slug.clone());
                let sdir = w.dir().to_path_buf();
                if excluded.contains(&sdir) {
                    continue;
                }
                for (max_ts, _, filename) in w.list_evictable_segments() {
                    plan.push(EvictVictim::OpenLog(
                        max_ts,
                        slug.clone(),
                        sdir.clone(),
                        filename,
                    ));
                }
            }
            for dir in list_subdir_paths(&self.data_dir.join("logs")) {
                if excluded.contains(&dir) {
                    continue;
                }
                if let Some(name) = dir.file_name().and_then(|n| n.to_str())
                    && !open_log_slugs.contains(name)
                    && let Ok(segs) = list_evictable_segments_dir(&dir)
                {
                    for (max_ts, _, filename) in segs {
                        plan.push(EvictVictim::UnopenedStream(max_ts, dir.clone(), filename));
                    }
                }
            }
            let open_trace_snap: Vec<(String, Arc<AsyncLogWriter>)> = self
                .trace_streams
                .lock()
                .map(|guard| {
                    guard
                        .open
                        .iter()
                        .map(|(slug, w)| (slug.clone(), Arc::clone(w)))
                        .collect()
                })
                .unwrap_or_default();
            for (slug, w) in open_trace_snap {
                open_trace_slugs.insert(slug.clone());
                let sdir = w.dir().to_path_buf();
                if excluded.contains(&sdir) {
                    continue;
                }
                for (max_ts, _, filename) in w.list_evictable_segments() {
                    plan.push(EvictVictim::OpenTrace(
                        max_ts,
                        slug.clone(),
                        sdir.clone(),
                        filename,
                    ));
                }
            }
            for dir in list_subdir_paths(&self.data_dir.join("traces")) {
                if excluded.contains(&dir) {
                    continue;
                }
                if let Some(name) = dir.file_name().and_then(|n| n.to_str())
                    && !open_trace_slugs.contains(name)
                    && let Ok(segs) = list_evictable_segments_dir(&dir)
                {
                    for (max_ts, _, filename) in segs {
                        plan.push(EvictVictim::UnopenedStream(max_ts, dir.clone(), filename));
                    }
                }
            }
            plan.sort_by(|a, b| {
                b.ts_ms()
                    .cmp(&a.ts_ms())
                    .then_with(|| b.key_path().cmp(a.key_path()))
            });
        };

        while !skip_eviction && total > target_bytes && !self.writers_closed.load(Ordering::Acquire)
        {
            if !plan_built {
                build_stream_plan(
                    &excluded,
                    &mut open_log_slugs,
                    &mut open_trace_slugs,
                    &mut stream_seg_plan,
                );
                plan_built = true;
            }
            while stream_seg_plan
                .last()
                .is_some_and(|v| excluded.contains(v.key_path()))
            {
                stream_seg_plan.pop();
            }

            let mut metric_victim: Option<EvictVictim> = None;
            if !metrics_evict_blocked {
                let metric_candidate = {
                    let mut guard = self
                        .metrics_state
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner);
                    let metrics_root = self.data_dir.join("metrics");
                    if guard.index.ensure_fresh(&metrics_root) {
                        let effective_cap =
                            guard.effective_max_evict_end_ms(max_metric_evict_end_ms);
                        guard.index.by_end.iter().find_map(|&(end_ms, ref path)| {
                            if effective_cap.is_some_and(|cap| end_ms >= cap) {
                                return None;
                            }
                            if excluded.contains(path)
                                || guard.is_path_protected(path, protected_metrics)
                            {
                                return None;
                            }
                            let entry = guard.index.entries.get(path)?;
                            if !entry.evictable {
                                return None;
                            }
                            Some((entry.end_ms, entry.path.clone(), entry.len))
                        })
                    } else {
                        metrics_evict_blocked = true;
                        None
                    }
                };
                if let Some((t, path, sz)) = metric_candidate {
                    metric_victim = Some(EvictVictim::Metric(t, path, sz));
                }
            }

            let chosen = match (stream_seg_plan.last(), metric_victim) {
                (Some(sv), Some(mv)) => {
                    if mv.ts_ms() < sv.ts_ms() {
                        Some(mv)
                    } else {
                        stream_seg_plan.pop()
                    }
                }
                (Some(_), None) => stream_seg_plan.pop(),
                (None, Some(mv)) => Some(mv),
                (None, None) => None,
            };

            let Some(chosen) = chosen else {
                let Some((fresh_total, fresh_target)) = self.coherent_committed_and_target() else {
                    break;
                };
                total = fresh_total;
                target_bytes = fresh_target;
                if total <= target_bytes {
                    break;
                }
                let raw_step = self
                    .try_evict_oldest_sealed_raw(
                        &open_log_slugs,
                        &open_trace_slugs,
                        &mut excluded,
                        &held_stream_locks,
                    )
                    .or_else(|| self.try_force_rotate_open_streams(&excluded, &mut rotated_dirs));
                if let Some((added, freed)) = raw_step {
                    plan_built = false;
                    if let Some((post_total, post_target)) = self.coherent_committed_and_target() {
                        total = post_total;
                        target_bytes = post_target;
                    } else {
                        total = total.saturating_add(added).saturating_sub(freed);
                    }
                    continue;
                }
                break;
            };
            let Some((fresh_total, fresh_target)) = self.coherent_committed_and_target() else {
                break;
            };
            total = fresh_total;
            target_bytes = fresh_target;
            if total <= target_bytes {
                break;
            }
            let candidate_key = chosen.key_path().to_path_buf();
            let chosen_ts = chosen.ts_ms();
            let is_stream_victim = !matches!(chosen, EvictVictim::Metric(..));
            let _stream_wm_res = if is_stream_victim {
                let need_wm = if stream_watermark_covers(&candidate_key, chosen_ts) {
                    0
                } else {
                    STREAM_WM_TEMP_BYTES
                };
                let Some(wm) = self.try_reserve_watermark_workspace(need_wm) else {
                    break;
                };
                Some(wm)
            } else {
                None
            };

            let commit = CommitGuard::enter(&self.disk_acct);
            let mut evict_failed = false;
            let mut failed_stream_dir: Option<PathBuf> = None;
            let (added, freed) = match chosen {
                EvictVictim::OpenLog(_, slug, sdir, filename) => {
                    let writer = self
                        .log_streams
                        .lock()
                        .ok()
                        .and_then(|g| g.open.get(&slug).cloned());
                    match writer.map(|w| w.evict_segment_if_oldest_with_delta(&filename)) {
                        Some(Ok(delta)) => delta,
                        Some(Err(_)) => {
                            evict_failed = true;
                            failed_stream_dir = Some(sdir);
                            (0, 0)
                        }
                        None => (0, 0),
                    }
                }
                EvictVictim::OpenTrace(_, slug, sdir, filename) => {
                    let writer = self
                        .trace_streams
                        .lock()
                        .ok()
                        .and_then(|g| g.open.get(&slug).cloned());
                    match writer.map(|w| w.evict_segment_if_oldest_with_delta(&filename)) {
                        Some(Ok(delta)) => delta,
                        Some(Err(_)) => {
                            evict_failed = true;
                            failed_stream_dir = Some(sdir);
                            (0, 0)
                        }
                        None => (0, 0),
                    }
                }
                EvictVictim::UnopenedStream(_, dir, filename) => {
                    let res = if let Some(lock) = held_stream_locks.get(&dir) {
                        Some(evict_oldest_segment_with_delta_and_lock_access(
                            &dir,
                            &filename,
                            lock,
                            self.evidence_access,
                        ))
                    } else if let Ok(lock) = try_lock_stream_dir(&dir) {
                        Some(evict_oldest_segment_with_delta_and_lock_access(
                            &dir,
                            &filename,
                            &lock,
                            self.evidence_access,
                        ))
                    } else {
                        None
                    };
                    match res {
                        Some(Ok(delta)) => delta,
                        Some(Err(_)) => {
                            evict_failed = true;
                            failed_stream_dir = Some(dir);
                            (0, 0)
                        }
                        None => (0, 0),
                    }
                }
                EvictVictim::Metric(end_ms, path, _sz) => {
                    let mut mstate = self
                        .metrics_state
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner);
                    let eff_cutoff = mstate.effective_max_evict_end_ms(max_metric_evict_end_ms);
                    if mstate.is_path_protected(&path, protected_metrics)
                        || eff_cutoff.is_some_and(|cut| end_ms >= cut)
                    {
                        excluded.insert(path.clone());
                        (0, 0)
                    } else {
                        match self.unlink_metric_victim(
                            end_ms,
                            &path,
                            locked_dest_dir,
                            &held_emitter_locks,
                        ) {
                            MetricVictimUnlink::Reclaimed(actual_len) => {
                                mstate.index.remove(&path);
                                saturating_sub_atomic(&self.estimated_metrics_bytes, actual_len);
                                (0, actual_len)
                            }
                            MetricVictimUnlink::WatermarkFailed => {
                                metrics_evict_blocked = true;
                                (0, 0)
                            }
                            MetricVictimUnlink::SyncFailed => {
                                mstate.index.dirty = true;
                                metrics_evict_blocked = true;
                                evict_failed = true;
                                (0, 0)
                            }
                            MetricVictimUnlink::Skipped => (0, 0),
                        }
                    }
                }
            };
            if evict_failed {
                drop(commit);
                self.write_errors.fetch_add(1, Ordering::Relaxed);
                if let Some(sdir) = failed_stream_dir {
                    self.mark_unlink_sync_dirty(&sdir);
                } else {
                    self.mark_disk_acct_dirty();
                }
            } else {
                commit.commit_delta(added, freed);
            }

            if freed == 0 {
                excluded.insert(candidate_key);
                if let Some((post_total, post_target)) = self.coherent_committed_and_target() {
                    total = post_total;
                    target_bytes = post_target;
                }
            } else if let Some((post_total, post_target)) = self.coherent_committed_and_target() {
                total = post_total;
                target_bytes = post_target;
            } else {
                total = total.saturating_add(added).saturating_sub(freed);
            }
        }

        drop(held_emitter_locks);
        drop(held_stream_locks);

        // Atomic generation + in-flight reconciliation with CommitGuard (#7, #10, R7#11).
        // Only overwrite `disk_acct.total_bytes` from a quiescent directory scan; if all
        // attempts overlapped an in-flight commit, retain the delta-adjusted total (avoiding
        // double-counting the overlapping commit) and flag `needs_reconcile` for a fresh scan.
        let _ = self.drain_pending_unlink_syncs();
        let mut effective_total = 0_u64;
        for attempt in 0..3_u8 {
            let (gen_before, in_flight_before, has_pending_syncs) = {
                let g = self
                    .disk_acct
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                (
                    g.write_gen,
                    g.in_flight_commits,
                    !g.pending_unlink_sync_dirs.is_empty(),
                )
            };
            if has_pending_syncs && !self.drain_pending_unlink_syncs() {
                let mut g = self
                    .disk_acct
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                g.needs_reconcile = true;
                effective_total = g.total_bytes;
                break;
            }
            let final_scan = storage_bytes(&self.data_dir);
            let mut g = self
                .disk_acct
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if let Ok(final_total) = final_scan
                && in_flight_before == 0
                && g.in_flight_commits == 0
                && g.write_gen == gen_before
                && g.pending_unlink_sync_dirs.is_empty()
            {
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

    #[allow(clippy::too_many_arguments)]
    fn preflight_reclaimable_and_lock(
        &self,
        protected_metrics: &HashSet<PathBuf>,
        max_metric_evict_end_ms: Option<u64>,
        locked_dest_dir: Option<&Path>,
        metrics_evict_blocked: bool,
        shortfall: u64,
        wm_growth_headroom: u64,
        held_emitter_locks: &mut HashMap<PathBuf, File>,
        held_stream_locks: &mut HashMap<PathBuf, File>,
    ) -> (u64, u64, Vec<(u64, PathBuf, u64)>) {
        // Compute NET reclaimable bytes per stream (deducting initial `pruned.json` creation
        // growth for previously unpruned streams) and bounded watermark temp workspace (R14#23),
        // while excluding read-only legacy 0.1 streams before taking any write lock (R14#4).
        const STREAM_WM_CREATE_BYTES: u64 = 96;
        const STREAM_WM_TEMP_BYTES: u64 = 128;
        let mut stream_reclaimable = 0_u64;
        let mut stream_wm_workspace = 0_u64;
        let mut account_stream = |sdir: &Path| -> bool {
            let gross = reclaimable_stream_bytes(sdir, false);
            if gross == 0 {
                return false;
            }
            let wm_growth = if stream_has_watermark(sdir) {
                0
            } else {
                STREAM_WM_CREATE_BYTES
            };
            let net = gross.saturating_sub(wm_growth);
            if net == 0 {
                return false;
            }
            stream_reclaimable = stream_reclaimable.saturating_add(net);
            stream_wm_workspace = stream_wm_workspace.max(STREAM_WM_TEMP_BYTES);
            true
        };

        // Snapshot open log/trace dirs and drop pool locks BEFORE running filesystem I/O (R15#30).
        let open_log_dirs: HashSet<PathBuf> = self
            .log_streams
            .lock()
            .map(|guard| guard.open.values().map(|w| w.dir().to_path_buf()).collect())
            .unwrap_or_default();
        for d in &open_log_dirs {
            account_stream(d);
        }
        for sdir in Self::list_stream_dirs(&self.data_dir.join("logs")) {
            if !open_log_dirs.contains(&sdir)
                && !is_legacy_stream_dir(&sdir).unwrap_or(true)
                && reclaimable_stream_bytes(&sdir, false) > 0
                && let Ok(lock) = try_lock_stream_dir(&sdir)
                && account_stream(&sdir)
            {
                held_stream_locks.insert(sdir, lock);
            }
        }

        let open_trace_dirs: HashSet<PathBuf> = self
            .trace_streams
            .lock()
            .map(|guard| guard.open.values().map(|w| w.dir().to_path_buf()).collect())
            .unwrap_or_default();
        for d in &open_trace_dirs {
            account_stream(d);
        }
        for sdir in Self::list_stream_dirs(&self.data_dir.join("traces")) {
            if !open_trace_dirs.contains(&sdir)
                && !is_legacy_stream_dir(&sdir).unwrap_or(true)
                && reclaimable_stream_bytes(&sdir, false) > 0
                && let Ok(lock) = try_lock_stream_dir(&sdir)
                && account_stream(&sdir)
            {
                held_stream_locks.insert(sdir, lock);
            }
        }

        let mut metric_victims: Vec<(u64, PathBuf, u64)> = Vec::new();
        if metrics_evict_blocked
            || stream_reclaimable >= shortfall.saturating_add(stream_wm_workspace)
        {
            return (stream_reclaimable, stream_wm_workspace, metric_victims);
        }

        let needed_metric_bytes = shortfall
            .saturating_add(stream_wm_workspace)
            .saturating_sub(stream_reclaimable)
            .saturating_add(wm_growth_headroom);
        let mut metric_covered = 0_u64;

        let mut guard = self
            .metrics_state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let metrics_root = self.data_dir.join("metrics");
        if !guard.index.ensure_fresh(&metrics_root) {
            return (stream_reclaimable, stream_wm_workspace, metric_victims);
        }
        let effective_cap = guard.effective_max_evict_end_ms(max_metric_evict_end_ms);
        let mut busy_emitters: HashSet<PathBuf> = HashSet::new();
        // Scan indexed candidates without a fixed 64-entry cutoff (R15#28).
        let candidates: Vec<MetricIntervalEntry> = guard
            .index
            .by_end
            .iter()
            .filter_map(|&(end_ms, ref p)| {
                if effective_cap.is_some_and(|cap| end_ms >= cap) {
                    return None;
                }
                if guard.is_path_protected(p, protected_metrics) {
                    return None;
                }
                guard.index.entries.get(p).cloned()
            })
            .collect();
        for entry in candidates {
            if metric_covered >= needed_metric_bytes {
                break;
            }
            if !entry.evictable {
                continue;
            }
            let Some(edir) = entry.path.parent() else {
                continue;
            };
            let Some(emitter) = edir.file_name().and_then(|n| n.to_str()) else {
                continue;
            };
            if busy_emitters.contains(edir) {
                continue;
            }
            if locked_dest_dir != Some(edir) && !held_emitter_locks.contains_key(edir) {
                if let Ok(lock) = lock_metrics_emitter_with_access(edir, self.evidence_access) {
                    held_emitter_locks.insert(edir.to_path_buf(), lock);
                } else {
                    busy_emitters.insert(edir.to_path_buf());
                    continue;
                }
            }
            if let Some(actual_len) =
                validate_otlp_interval_file_for_eviction(edir, emitter, &entry.path, entry.k)
            {
                metric_covered = metric_covered.saturating_add(actual_len);
                metric_victims.push((entry.end_ms, entry.path, actual_len));
            }
        }
        (stream_reclaimable, stream_wm_workspace, metric_victims)
    }

    /// Evict the globally oldest cold/sealed raw generation across BOTH open and unopened log/trace
    /// streams ranked by validated timestamp WITHOUT forcing any live active rotation (R14#22, R16#27).
    fn try_evict_oldest_sealed_raw(
        &self,
        open_log_slugs: &HashSet<String>,
        open_trace_slugs: &HashSet<String>,
        excluded: &mut HashSet<PathBuf>,
        held_stream_locks: &HashMap<PathBuf, File>,
    ) -> Option<(u64, u64)> {
        enum RawCandidate {
            Open(Arc<AsyncLogWriter>, PathBuf, String),
            Unopened(PathBuf, String),
        }
        loop {
            let mut best: Option<(u64, RawCandidate)> = None;
            let mut writers: Vec<Arc<AsyncLogWriter>> = Vec::new();
            for pool in [&self.log_streams, &self.trace_streams] {
                if let Ok(g) = pool.lock() {
                    for w in g.open.values() {
                        if !excluded.contains(w.dir()) {
                            writers.push(Arc::clone(w));
                        }
                    }
                }
            }
            for w in writers {
                let sdir = w.dir().to_path_buf();
                if let Some((eff_ts, filename)) = w.oldest_evictable_sealed_raw()
                    && best.as_ref().is_none_or(|(t, _)| eff_ts < *t)
                {
                    best = Some((eff_ts, RawCandidate::Open(w, sdir, filename)));
                }
            }
            for (sub, open_slugs) in [("logs", open_log_slugs), ("traces", open_trace_slugs)] {
                for dir in list_subdir_paths(&self.data_dir.join(sub)) {
                    if excluded.contains(&dir) || is_legacy_stream_dir(&dir).unwrap_or(true) {
                        continue;
                    }
                    if let Some(name) = dir.file_name().and_then(|n| n.to_str())
                        && !open_slugs.contains(name)
                        && let Ok(Some((eff_ts, _, filename))) =
                            oldest_evictable_raw_dir(&dir, true)
                        && best.as_ref().is_none_or(|(t, _)| eff_ts < *t)
                    {
                        best = Some((eff_ts, RawCandidate::Unopened(dir, filename)));
                    }
                }
            }
            let (eff_ts, candidate) = best?;
            let target_dir = match &candidate {
                RawCandidate::Open(_, sdir, _) => sdir.as_path(),
                RawCandidate::Unopened(dir, _) => dir.as_path(),
            };
            let need_wm = if stream_watermark_covers(target_dir, eff_ts) {
                0
            } else {
                STREAM_WM_TEMP_BYTES
            };
            let _wm_res = self.try_reserve_watermark_workspace(need_wm)?;
            match candidate {
                RawCandidate::Open(w, sdir, filename) => {
                    let commit = CommitGuard::enter(&self.disk_acct);
                    match w.evict_sealed_raw_if_oldest_with_delta(&filename) {
                        Ok((added, freed)) if freed > 0 => {
                            commit.commit_delta(added, freed);
                            return Some((added, freed));
                        }
                        Ok(_) => {
                            drop(commit);
                            excluded.insert(sdir);
                        }
                        Err(_) => {
                            drop(commit);
                            self.write_errors.fetch_add(1, Ordering::Relaxed);
                            self.mark_unlink_sync_dirty(&sdir);
                            excluded.insert(sdir);
                        }
                    }
                }
                RawCandidate::Unopened(dir, filename) => {
                    let commit = CommitGuard::enter(&self.disk_acct);
                    let res = if let Some(lock) = held_stream_locks.get(&dir) {
                        evict_oldest_raw_with_delta_and_lock_access(
                            &dir,
                            &filename,
                            lock,
                            self.evidence_access,
                        )
                    } else {
                        try_lock_stream_dir(&dir).and_then(|lock| {
                            evict_oldest_raw_with_delta_and_lock_access(
                                &dir,
                                &filename,
                                &lock,
                                self.evidence_access,
                            )
                        })
                    };
                    match res {
                        Ok((added, freed)) if freed > 0 => {
                            commit.commit_delta(added, freed);
                            return Some((added, freed));
                        }
                        Ok(_) => {
                            drop(commit);
                            excluded.insert(dir);
                        }
                        Err(_) => {
                            drop(commit);
                            self.write_errors.fetch_add(1, Ordering::Relaxed);
                            self.mark_unlink_sync_dirty(&dir);
                            excluded.insert(dir);
                        }
                    }
                }
            }
        }
    }

    /// Seal and compress (or directly reclaim if compression cannot fit) ONE open active log/trace
    /// file ONLY after all cold/sealed raw files across open and unopened streams have been drained,
    /// entering `CommitGuard` before mutating and marking accounting dirty on any error (R14#3, R16#24).
    fn try_force_rotate_open_streams(
        &self,
        excluded: &HashSet<PathBuf>,
        rotated_dirs: &mut HashSet<PathBuf>,
    ) -> Option<(u64, u64)> {
        let mut snapshot: Vec<(Arc<AsyncLogWriter>, PathBuf)> = Vec::new();
        for pool in [&self.log_streams, &self.trace_streams] {
            if let Ok(guard) = pool.lock() {
                for w in guard.open.values() {
                    let sdir = w.dir().to_path_buf();
                    if excluded.contains(&sdir) || rotated_dirs.contains(&sdir) {
                        continue;
                    }
                    snapshot.push((Arc::clone(w), sdir));
                }
            }
        }
        let mut candidates: Vec<(u64, Arc<AsyncLogWriter>, PathBuf)> = Vec::new();
        for (w, sdir) in snapshot {
            let sz = dir_bytes(&sdir).unwrap_or(0);
            if sz > 0 {
                candidates.push((sz, w, sdir));
            }
        }
        candidates.sort_by_key(|b| std::cmp::Reverse(b.0));
        for (_, w, sdir) in candidates {
            let _wm_res = self.try_reserve_watermark_workspace(STREAM_WM_TEMP_BYTES)?;
            rotated_dirs.insert(sdir.clone());
            let commit = CommitGuard::enter(&self.disk_acct);
            match w.force_rotate_and_reclaim_with_delta() {
                Ok((true, _)) => {
                    commit.commit_delta(0, 0);
                    return Some((0, 0));
                }
                Ok((false, (added, freed))) if freed > 0 => {
                    commit.commit_delta(added, freed);
                    return Some((added, freed));
                }
                Ok((false, _)) => {
                    drop(commit);
                }
                Err(_) => {
                    drop(commit);
                    self.write_errors.fetch_add(1, Ordering::Relaxed);
                    self.mark_unlink_sync_dirty(&sdir);
                    continue;
                }
            }
            let commit2 = CommitGuard::enter(&self.disk_acct);
            match w.evict_oldest_sealed_raw_with_delta() {
                Ok((a2, f2)) if f2 > 0 => {
                    commit2.commit_delta(a2, f2);
                    return Some((a2, f2));
                }
                Ok(_) => drop(commit2),
                Err(_) => {
                    drop(commit2);
                    self.write_errors.fetch_add(1, Ordering::Relaxed);
                    self.mark_unlink_sync_dirty(&sdir);
                }
            }
        }
        None
    }

    fn prune_expired_metrics_only(
        &self,
        now_ms: u64,
        protected_metrics: &HashSet<PathBuf>,
        locked_dest_dir: Option<&Path>,
        held_emitter_locks: &HashMap<PathBuf, File>,
    ) -> bool {
        let mut mstate = self
            .metrics_state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let metrics_root = self.data_dir.join("metrics");
        let index_complete = mstate.index.ensure_fresh(&metrics_root);
        let cutoff_ms = now_ms.saturating_sub(self.metrics_max_age_ms);
        let expired_keys: Vec<(u64, PathBuf)> = mstate
            .index
            .by_end
            .iter()
            .take_while(|(end_ms, _)| *end_ms < cutoff_ms)
            .cloned()
            .collect();
        let mut watermark_ok = true;
        for (end_ms, ep) in expired_keys {
            if !watermark_ok || mstate.is_path_protected(&ep, protected_metrics) {
                continue;
            }
            let Some(entry) = mstate.index.entries.get(&ep) else {
                continue;
            };
            if !entry.evictable {
                continue;
            }
            let commit = CommitGuard::enter(&self.disk_acct);
            match self.unlink_metric_victim(end_ms, &ep, locked_dest_dir, held_emitter_locks) {
                MetricVictimUnlink::Reclaimed(actual_len) => {
                    mstate.index.remove(&ep);
                    commit.commit_remove(actual_len);
                }
                MetricVictimUnlink::WatermarkFailed => {
                    drop(commit);
                    watermark_ok = false;
                }
                MetricVictimUnlink::SyncFailed => {
                    mstate.index.dirty = true;
                    drop(commit);
                    watermark_ok = false;
                }
                MetricVictimUnlink::Skipped => {
                    drop(commit);
                }
            }
        }
        self.estimated_metrics_bytes
            .store(mstate.index.total_bytes, Ordering::Release);
        watermark_ok && index_complete
    }

    fn prune_metrics_size_cap(
        &self,
        protected_metrics: &HashSet<PathBuf>,
        max_metric_evict_end_ms: Option<u64>,
        locked_dest_dir: Option<&Path>,
        held_emitter_locks: &HashMap<PathBuf, File>,
    ) -> (u64, bool) {
        let mut mstate = self
            .metrics_state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let metrics_root = self.data_dir.join("metrics");
        if !mstate.index.ensure_fresh(&metrics_root) {
            return (0, false);
        }
        if mstate.index.total_bytes <= self.metrics_max_bytes {
            self.estimated_metrics_bytes
                .store(mstate.index.total_bytes, Ordering::Release);
            return (0, true);
        }
        let ordered_paths: Vec<PathBuf> =
            mstate.index.by_end.iter().map(|(_, p)| p.clone()).collect();
        let mut freed_total = 0_u64;
        let mut watermark_ok = true;
        for ep in ordered_paths {
            if mstate.index.total_bytes <= self.metrics_max_bytes {
                break;
            }
            let Some(entry) = mstate.index.entries.get(&ep).cloned() else {
                continue;
            };
            let effective_cap = mstate.effective_max_evict_end_ms(max_metric_evict_end_ms);
            if !entry.evictable || mstate.is_path_protected(&ep, protected_metrics) {
                continue;
            }
            if effective_cap.is_some_and(|cap| entry.end_ms >= cap) {
                continue;
            }
            let commit = CommitGuard::enter(&self.disk_acct);
            match self.unlink_metric_victim(entry.end_ms, &ep, locked_dest_dir, held_emitter_locks)
            {
                MetricVictimUnlink::Reclaimed(actual_len) => {
                    mstate.index.remove(&ep);
                    commit.commit_remove(actual_len);
                    freed_total = freed_total.saturating_add(actual_len);
                }
                MetricVictimUnlink::WatermarkFailed => {
                    drop(commit);
                    watermark_ok = false;
                    break;
                }
                MetricVictimUnlink::SyncFailed => {
                    mstate.index.dirty = true;
                    drop(commit);
                    watermark_ok = false;
                    break;
                }
                MetricVictimUnlink::Skipped => {
                    drop(commit);
                }
            }
        }
        self.estimated_metrics_bytes
            .store(mstate.index.total_bytes, Ordering::Release);
        (freed_total, watermark_ok)
    }

    #[must_use]
    pub fn health(&self) -> HealthResponse {
        HealthResponse {
            status: "ok".into(),
            version: env!("CARGO_PKG_VERSION").into(),
            uptime_seconds: self.uptime_seconds(),
        }
    }

    /// Snapshot per-stream durable `synced_through` watermarks for open admitted log streams
    /// within the deterministic `max_streams` proof set (excluding `_other`).
    #[must_use]
    pub fn synced_through_snapshot(&self) -> Vec<StreamSyncPosition> {
        let Ok(guard) = self.log_streams.lock() else {
            return Vec::new();
        };
        let mut out = Vec::new();
        for stream in guard.known.iter().take(self.max_streams) {
            if stream == "_other" {
                continue;
            }
            if let Some(writer) = guard.open.get(stream)
                && let Some(pos) = writer.synced_through()
            {
                out.push(StreamSyncPosition {
                    stream: stream.clone(),
                    epoch: pos.epoch,
                    generation: pos.generation,
                    end_byte: pos.end_byte,
                });
            }
        }
        out
    }

    /// Force an ordered durability sync (`data -> len -> dir`) on all currently open log streams.
    pub fn sync_all_logs(&self) -> Result<(), String> {
        let writers: Vec<Arc<AsyncLogWriter>> = self
            .log_streams
            .lock()
            .map(|g| g.open.values().cloned().collect())
            .unwrap_or_default();
        for w in writers {
            w.sync_now()
                .map_err(|e| format!("sync log stream `{}`: {e}", w.dir().display()))?;
        }
        Ok(())
    }

    /// Scan the store for the [`StorageStats`] values that have no in-memory source.
    /// Verifies every segment payload, so the cost grows with the retained bytes.
    #[must_use]
    pub(crate) fn scan_disk_stats(&self) -> DiskStats {
        DiskStats {
            total_bytes: storage_bytes(&self.data_dir).unwrap_or_else(|_| {
                self.disk_acct
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .total_bytes
            }),
            oldest_record_unix_ms: oldest_record_ms_in_dir(&self.data_dir),
        }
    }

    #[must_use]
    pub fn stats(&self) -> StatsResponse {
        self.stats_with_disk(self.scan_disk_stats())
    }

    /// Live counters and durable watermarks combined with an earlier disk scan.
    #[must_use]
    pub(crate) fn stats_with_disk(&self, disk: DiskStats) -> StatsResponse {
        let mut streams = 0_usize;
        let mut writer_errors = self.write_errors.load(Ordering::Relaxed);
        let mut synced_through = Vec::new();
        if let Ok(guard) = self.log_streams.lock() {
            streams += guard.known.len() + usize::from(guard.open.contains_key("_other"));
            for w in guard.open.values() {
                writer_errors += w.stats().dropped_write_error.load(Ordering::Relaxed);
                writer_errors += w.stats().sync_errors.load(Ordering::Relaxed);
            }
            for stream in guard.known.iter().take(self.max_streams) {
                if stream == "_other" {
                    continue;
                }
                if let Some(w) = guard.open.get(stream)
                    && let Some(pos) = w.synced_through()
                {
                    synced_through.push(StreamSyncPosition {
                        stream: stream.clone(),
                        epoch: pos.epoch,
                        generation: pos.generation,
                        end_byte: pos.end_byte,
                    });
                }
            }
        }
        if let Ok(guard) = self.trace_streams.lock() {
            streams += guard.known.len() + usize::from(guard.open.contains_key("_other"));
            for w in guard.open.values() {
                writer_errors += w.stats().dropped_write_error.load(Ordering::Relaxed);
                writer_errors += w.stats().sync_errors.load(Ordering::Relaxed);
            }
        }
        let DiskStats {
            total_bytes,
            oldest_record_unix_ms: oldest,
        } = disk;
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
                synced_through,
                raw_synced_through: self.raw_position(),
            },
            limits: {
                self.measure_memory();
                self.limits.stats()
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

    fn stream_writer_options(&self) -> WriterOptions {
        WriterOptions {
            flush_interval: Duration::from_secs(1),
            maintain_interval: Duration::from_mins(1),
            // Server writers use synchronous batches; a small channel avoids hundreds of MiB
            // of permanent idle queue allocation across 64 streams (R14#18).
            channel_capacity: 64,
            evidence_access: self.evidence_access,
            disk_budget: Some(Arc::new(ManagerDiskHook {
                limits: Arc::clone(&self.limits),
                acct: Arc::clone(&self.disk_acct),
                global_max_bytes: self.global_max_bytes,
                global_cap_exceeded: Arc::clone(&self.global_cap_exceeded),
                writers_closed: Arc::clone(&self.writers_closed),
            })),
            ..WriterOptions::default()
        }
    }

    /// Pin an already-open healthy writer or open and pin an existing writable v2 directory
    /// BEFORE any non-expired history eviction so locked/halted/legacy targets never evict history
    /// or suffer a lock-drop TOCTOU gap (R14#2, R15#2).
    fn cleanup_uncommitted_pinned_writers(
        pool_mutex: &Mutex<StreamPool>,
        pinned: HashMap<Arc<str>, (Arc<AsyncLogWriter>, bool)>,
    ) {
        let mut to_drop: Vec<Arc<AsyncLogWriter>> = Vec::new();
        {
            let mut pool = pool_mutex
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            for (dest_key, (w, opened_fresh)) in pinned {
                if opened_fresh
                    && pool.provisional_refs.contains_key(dest_key.as_ref())
                    && pool
                        .open
                        .get(dest_key.as_ref())
                        .is_some_and(|cur| Arc::ptr_eq(cur, &w))
                    && let Some(removed) = pool.open.remove(dest_key.as_ref())
                {
                    to_drop.push(removed);
                }
                to_drop.push(w);
            }
        }
        drop(to_drop);
    }

    /// Obtain or create a per-destination open lock outside the global `StreamPool` mutex so
    /// slow cold recovery on one stream never stalls hot-path writes on other streams (R16#28).
    fn acquire_dest_open_lock(
        pool_mutex: &Mutex<StreamPool>,
        dest_key: &str,
    ) -> Result<Result<Arc<AsyncLogWriter>, Arc<Mutex<()>>>, ()> {
        let mut pool = pool_mutex
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if pool.closed {
            return Err(());
        }
        if let Some(w) = pool.open.get(dest_key) {
            return Ok(Ok(Arc::clone(w)));
        }
        let dest_lock = Arc::clone(
            pool.opening
                .entry(dest_key.to_owned())
                .or_insert_with(|| Arc::new(Mutex::new(()))),
        );
        Ok(Err(dest_lock))
    }

    fn release_dest_open_lock(
        pool_mutex: &Mutex<StreamPool>,
        dest_key: &str,
        dest_lock: &Arc<Mutex<()>>,
    ) {
        let mut pool = pool_mutex
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if pool
            .opening
            .get(dest_key)
            .is_some_and(|cur| Arc::ptr_eq(cur, dest_lock) && Arc::strong_count(cur) == 2)
        {
            pool.opening.remove(dest_key);
        }
    }

    fn pin_stream_dest_writer(
        &self,
        pool_mutex: &Mutex<StreamPool>,
        kind: &str,
        dest_key: &str,
        policy: &Policy,
    ) -> Result<Option<(Arc<AsyncLogWriter>, bool)>, String> {
        let dest_lock = match Self::acquire_dest_open_lock(pool_mutex, dest_key) {
            Err(()) => return Err(format!("local {kind} writer closed")),
            Ok(Ok(w)) => {
                if !w.is_healthy() {
                    return Err(format!(
                        "{kind} stream `{dest_key}` writer is halted or closed"
                    ));
                }
                return Ok(Some((w, false)));
            }
            Ok(Err(l)) => l,
        };
        let dest_guard = dest_lock
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let res = (|| -> Result<Option<(Arc<AsyncLogWriter>, bool)>, String> {
            {
                let pool = pool_mutex
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                if pool.closed {
                    return Err(format!("local {kind} writer closed"));
                }
                if let Some(w) = pool.open.get(dest_key) {
                    if !w.is_healthy() {
                        return Err(format!(
                            "{kind} stream `{dest_key}` writer is halted or closed"
                        ));
                    }
                    return Ok(Some((Arc::clone(w), false)));
                }
            }
            let dir = self.stream_dir_for(kind, dest_key);
            let mut created_dir_here = false;
            let _meta_res = match fs::symlink_metadata(&dir) {
                Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
                    let Some(meta_res) =
                        self.try_reserve_watermark_workspace_mode(STREAM_WM_TEMP_BYTES, false)
                    else {
                        return Err(format!(
                            "no metadata workspace available to create {kind} stream `{dest_key}`"
                        ));
                    };
                    created_dir_here = true;
                    Some(meta_res)
                }
                Err(err) => return Err(format!("stat {kind} stream `{dest_key}`: {err}")),
                Ok(meta) => {
                    if !meta.is_dir() {
                        return Err(format!(
                            "{kind} stream `{dest_key}` is not a regular directory"
                        ));
                    }
                    if is_legacy_stream_dir(&dir)
                        .map_err(|err| format!("inspect {kind} stream `{dest_key}`: {err}"))?
                    {
                        return Err(format!(
                            "{kind} stream `{dest_key}` uses read-only legacy 0.1 layout"
                        ));
                    }
                    if dir.join("stream.halted").exists() {
                        return Err(format!("{kind} stream `{dest_key}` is halted"));
                    }
                    None
                }
            };
            let opts = self.stream_writer_options();
            let commit = CommitGuard::enter(&self.disk_acct);
            let w = match open_writer(&dir, policy, &opts) {
                Ok(w) => {
                    let (open_added, open_freed) = w.open_delta_bytes();
                    if open_added > 0 || open_freed > 0 {
                        commit.commit_delta(open_added, open_freed);
                    } else {
                        drop(commit);
                    }
                    if created_dir_here {
                        let mut pool = pool_mutex
                            .lock()
                            .unwrap_or_else(std::sync::PoisonError::into_inner);
                        pool.created_dirs.insert(dest_key.to_owned());
                    }
                    Arc::new(w)
                }
                Err(err) => {
                    drop(commit);
                    self.mark_disk_acct_dirty();
                    return Err(format!("open {kind} stream `{dest_key}`: {err}"));
                }
            };
            if !w.is_healthy() {
                return Err(format!("{kind} stream `{dest_key}` is halted"));
            }
            let mut pool = pool_mutex
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if pool.closed {
                drop(pool);
                drop(w);
                return Err(format!("local {kind} writer closed"));
            }
            pool.open.insert(dest_key.to_owned(), Arc::clone(&w));
            Ok(Some((w, true)))
        })();
        drop(dest_guard);
        Self::release_dest_open_lock(pool_mutex, dest_key, &dest_lock);
        res
    }

    #[allow(clippy::too_many_arguments)]
    fn write_batch_to_pool(
        &self,
        pool_mutex: &Mutex<StreamPool>,
        kind: &str,
        dest_key: &str,
        policy: &Policy,
        pull_gap: bool,
        items: Vec<(Arc<Definition>, StoredLine)>,
        pinned_writer: Option<(Arc<AsyncLogWriter>, bool)>,
    ) -> Result<PoolBatchWriteResult, ()> {
        let mut open_added = 0_u64;
        let mut open_freed = 0_u64;
        let (writer, opened_fresh) = if let Some((w, was_fresh)) = pinned_writer {
            if !w.is_healthy() {
                self.write_errors.fetch_add(1, Ordering::Relaxed);
                return Err(());
            }
            (w, was_fresh)
        } else {
            let open_res = match Self::acquire_dest_open_lock(pool_mutex, dest_key) {
                Err(()) => return Err(()),
                Ok(Ok(w)) => Ok((w, false)),
                Ok(Err(dest_lock)) => {
                    let dest_guard = dest_lock
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner);
                    let r = (|| -> Result<(Arc<AsyncLogWriter>, bool), ()> {
                        {
                            let pool = pool_mutex
                                .lock()
                                .unwrap_or_else(std::sync::PoisonError::into_inner);
                            if pool.closed {
                                return Err(());
                            }
                            if let Some(w) = pool.open.get(dest_key) {
                                return Ok((Arc::clone(w), false));
                            }
                        }
                        let dir = self.stream_dir_for(kind, dest_key);
                        let created_dir_here = matches!(
                            fs::symlink_metadata(&dir),
                            Err(ref e) if e.kind() == std::io::ErrorKind::NotFound
                        );
                        if !created_dir_here && is_legacy_stream_dir(&dir).unwrap_or(true) {
                            self.write_errors.fetch_add(1, Ordering::Relaxed);
                            return Err(());
                        }
                        if ensure_evidence_dir(&dir, self.evidence_access).is_err() {
                            self.write_errors.fetch_add(1, Ordering::Relaxed);
                            return Err(());
                        }
                        let opts = self.stream_writer_options();
                        let Ok(w) = open_writer(&dir, policy, &opts) else {
                            self.mark_disk_acct_dirty();
                            self.write_errors.fetch_add(1, Ordering::Relaxed);
                            return Err(());
                        };
                        (open_added, open_freed) = w.open_delta_bytes();
                        let arc = Arc::new(w);
                        let mut pool = pool_mutex
                            .lock()
                            .unwrap_or_else(std::sync::PoisonError::into_inner);
                        if pool.closed {
                            drop(pool);
                            drop(arc);
                            return Err(());
                        }
                        if created_dir_here {
                            pool.created_dirs.insert(dest_key.to_owned());
                        }
                        pool.open.insert(dest_key.to_owned(), Arc::clone(&arc));
                        Ok((arc, true))
                    })();
                    drop(dest_guard);
                    Self::release_dest_open_lock(pool_mutex, dest_key, &dest_lock);
                    r
                }
            };
            let (writer, fresh) = open_res?;
            if !writer.is_healthy() {
                self.write_errors.fetch_add(1, Ordering::Relaxed);
                return Err(());
            }
            (writer, fresh)
        };
        let stream_dir = writer.dir().to_path_buf();
        // Publish before the row can become visible. An interrupted append may
        // leave a conservative warning, never an unwarned gap. No time bound
        // can be trusted after vacuum or loss of the original cursor.
        let (outcomes, written_bytes, log_pos) = if pull_gap
            && fs_security::atomic_write_evidence(
                &stream_dir.join(vela_fs::PULL_GAP_FILE),
                b"",
                self.evidence_access,
            )
            .is_err()
        {
            (vec![WriteOutcome::WriteError; items.len()], 0, None)
        } else {
            writer.write_lines_sync(items)
        };
        let mut uncommitted: Option<Arc<AsyncLogWriter>> = None;
        {
            let mut pool = pool_mutex
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if outcomes.iter().any(|o| matches!(o, WriteOutcome::Accepted)) {
                pool.provisional_refs.remove(dest_key);
                pool.created_dirs.remove(dest_key);
            } else if opened_fresh
                && pool.provisional_refs.contains_key(dest_key)
                && pool
                    .open
                    .get(dest_key)
                    .is_some_and(|cur| Arc::ptr_eq(cur, &writer))
            {
                // Failed first append on a newly opened provisional stream: remove and close the
                // writer outside the pool lock so the provisional slot can be released cleanly (R11#15).
                uncommitted = pool.open.remove(dest_key);
            }
        }
        drop(writer);
        drop(uncommitted);
        Ok((
            stream_dir,
            outcomes,
            written_bytes.saturating_add(open_added),
            open_freed,
            log_pos,
        ))
    }
}

type PoolBatchWriteResult = (PathBuf, Vec<WriteOutcome>, u64, u64, Option<LogPosition>);

enum RecordPrepError {
    Rejected,
    Closed,
}

#[cfg(test)]
type PlannedMetricHeadroom = (Vec<(u64, PathBuf, u64)>, HashMap<PathBuf, File>);

enum MetricVictimUnlink {
    Reclaimed(u64),
    Skipped,
    WatermarkFailed,
    SyncFailed,
}

#[derive(Clone)]
struct MetricIntervalEntry {
    end_ms: u64,
    k: u64,
    path: PathBuf,
    len: u64,
    evictable: bool,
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

/// Exact serialized NDJSON disk byte length for a `Definition` line (#8).
fn exact_def_disk_bytes(def: &Definition) -> u64 {
    def.to_line(u32::MAX).len() as u64 + 1
}

/// (name, kind, canonical attributes JSON, canonical `stream_meta` JSON, histogram `zero_threshold` bits)
#[cfg(test)]
type SeriesMergeKey = (String, &'static str, String, String, u64);

#[cfg(test)]
fn series_merge_key(dp: &DataPoint) -> SeriesMergeKey {
    let (kind, thresh) = match &dp.value {
        PointValue::Sum(_) => ("sum", 0),
        PointValue::Gauge(_) => ("gauge", 0),
        PointValue::ExpHistogram(h) => ("exp_histogram", h.zero_threshold.to_bits()),
        PointValue::Histogram(h) => ("histogram", h.bounds_hash()),
    };
    let attrs = Value::Object(dp.attributes.clone()).to_string();
    let meta = Value::Object(dp.stream_meta.clone()).to_string();
    (dp.name.clone(), kind, attrs, meta, thresh)
}

#[cfg(test)]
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
                    if dp.time_unix_nano > cur.time_unix_nano
                        || (dp.time_unix_nano == cur.time_unix_nano
                            && vela_core::compare_numbers_total(*cur_n, new_n)
                                == std::cmp::Ordering::Less)
                    {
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
                (PointValue::Histogram(cur_h), PointValue::Histogram(new_h)) => {
                    if !cur_h.merge(&new_h) {
                        return Err("incompatible explicit histogram merge");
                    }
                    cur.time_unix_nano = cur.time_unix_nano.max(dp.time_unix_nano);
                    Ok(())
                }
                _ => Err("conflicting metric point kind"),
            }
        }
    }
}

fn open_writer(
    dir: &Path,
    policy: &Policy,
    opts: &WriterOptions,
) -> Result<AsyncLogWriter, FsError> {
    AsyncLogWriter::open(dir, Some(policy.clone()), opts)
}

fn ensure_evidence_dir(path: &Path, access: EvidenceAccess) -> Result<(), String> {
    fs_security::ensure_dir_with_access(path, access)
        .map_err(|e| format!("prepare storage directory `{}`: {e}", path.display()))
}

fn lock_metrics_emitter_with_access(
    emitter_dir: &Path,
    access: EvidenceAccess,
) -> Result<File, FsError> {
    fs_security::ensure_dir_with_access(emitter_dir, access)?;
    // `owner.lock` ALWAYS remains strictly private (`0600`).
    let lock = fs_security::open_private_file_rw(&emitter_dir.join("owner.lock"), true)?;
    match lock.try_lock() {
        Ok(()) => Ok(lock),
        Err(fs::TryLockError::WouldBlock) => Err(FsError::StreamBusy),
        Err(fs::TryLockError::Error(err)) => Err(err.into()),
    }
}

#[cfg(test)]
fn ensure_otlp_job_record_locked_with_access(
    emitter_dir: &Path,
    emitter: &str,
    interval_ms: u64,
    access: EvidenceAccess,
) -> Result<fs_security::AtomicWriteOutcome, FsError> {
    if !emitter.starts_with("otlp-") {
        return Err(FsError::InvalidJob(format!(
            "OTLP metric emitter `{emitter}` must start with `otlp-`"
        )));
    }
    if interval_ms < 10_000 {
        return Err(FsError::InvalidJob("interval must be at least 10s".into()));
    }
    let path = emitter_dir.join("job.json");
    let record = JobRecord {
        emitter: emitter.to_owned(),
        job_hash: OTLP_INGEST_JOB_HASH.to_owned(),
        interval_ms,
    };
    let encoded = serde_json::to_vec_pretty(&record)?;
    match fs_security::write_new_evidence_excl_checked(&path, &encoded, access) {
        Ok(outcome) => Ok(outcome),
        Err(err) if err.kind() == std::io::ErrorKind::AlreadyExists => {
            let existing: JobRecord =
                serde_json::from_slice(&fs_security::read_private_file(&path)?)?;
            if existing.emitter == emitter
                && existing.job_hash == OTLP_INGEST_JOB_HASH
                && existing.interval_ms == interval_ms
            {
                Ok(fs_security::AtomicWriteOutcome::Synced)
            } else {
                Err(FsError::InvalidJob(format!(
                    "emitter `{emitter}` already has a conflicting job.json (job_hash={}, interval_ms={})",
                    existing.job_hash, existing.interval_ms
                )))
            }
        }
        Err(err) => Err(err.into()),
    }
}

/// Reuse `vela_fs::has_committed_stream_data` so dual-slot checksummed `.len` sidecars and
/// published `(seg, idx)` pairs are validated identically to readers (R11#15, R12#13, R13#11).
fn dir_has_committed_stream_data(dir: &Path) -> bool {
    has_committed_stream_data(dir)
}

/// Return `true` only when an OTLP metric emitter directory has a valid `job.json` AND at least
/// one regular file containing a valid committed `IntervalFile` (R11#14, R14#32).
#[cfg(test)]
fn dir_has_committed_metric_data(dir: &Path) -> bool {
    let Some(emitter) = dir.file_name().and_then(|n| n.to_str()) else {
        return false;
    };
    if !is_otlp_emitter_dir(dir)
        || validate_otlp_job_record(dir, emitter, METRIC_INTERVAL_MS).is_err()
    {
        return false;
    }
    let expected_job = JobRecord {
        emitter: emitter.to_owned(),
        job_hash: OTLP_INGEST_JOB_HASH.into(),
        interval_ms: METRIC_INTERVAL_MS,
    };
    let Ok(entries) = fs::read_dir(dir) else {
        return false;
    };
    entries.flatten().any(|e| {
        let path = e.path();
        if !fs::symlink_metadata(&path).is_ok_and(|m| m.is_file() && m.len() > 0) {
            return false;
        }
        let Some(k) = parse_interval_k(&path) else {
            return false;
        };
        read_private_file_bounded(&path, MAX_INTERVAL_FILE_BYTES)
            .ok()
            .and_then(|b| serde_json::from_slice::<IntervalFile>(&b).ok())
            .is_some_and(|f| valid_interval(&f, &expected_job, k))
    })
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

fn parse_interval_k(path: &Path) -> Option<u64> {
    let name_str = path.file_name()?.to_str()?;
    let stem = name_str.strip_suffix(".json")?;
    if stem.len() != 20 {
        return None;
    }
    stem.parse::<u64>().ok()
}

fn validate_otlp_interval_file_for_eviction(
    victim_dir: &Path,
    victim_emitter: &str,
    path: &Path,
    k: u64,
) -> Option<u64> {
    if !victim_emitter.starts_with("otlp-") {
        return None;
    }
    if validate_otlp_job_record(victim_dir, victim_emitter, METRIC_INTERVAL_MS).ok() != Some(true) {
        return None;
    }
    let meta = fs::symlink_metadata(path).ok()?;
    if meta.file_type().is_symlink()
        || !meta.is_file()
        || meta.len() > MAX_INTERVAL_FILE_BYTES as u64
    {
        return None;
    }
    let file_handle = fs_security::open_private_file_read(path).ok()?;
    let mut bytes = Vec::with_capacity(meta.len().min(MAX_INTERVAL_FILE_BYTES as u64) as usize);
    file_handle
        .take(MAX_INTERVAL_FILE_BYTES as u64 + 1)
        .read_to_end(&mut bytes)
        .ok()?;
    if bytes.len() > MAX_INTERVAL_FILE_BYTES {
        return None;
    }
    let file: IntervalFile = serde_json::from_slice(&bytes).ok()?;
    let expected_job = JobRecord {
        emitter: victim_emitter.to_owned(),
        job_hash: OTLP_INGEST_JOB_HASH.into(),
        interval_ms: METRIC_INTERVAL_MS,
    };
    if !valid_interval(&file, &expected_job, k) {
        return None;
    }
    Some(bytes.len() as u64)
}

/// Metadata-only listing of OTLP metric interval files so normal writes and cap checks do not
/// read or parse every retained JSON interval file; eviction candidates are validated with
/// bounded reads under their emitter lock only when actually selected for eviction (R9#3).
fn list_otlp_metric_interval_files_checked(
    metrics_root: &Path,
) -> (Vec<MetricIntervalEntry>, bool) {
    let mut out = Vec::new();
    let mut complete = true;
    let emitters = match fs::read_dir(metrics_root) {
        Ok(it) => it,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => return (out, true),
        Err(_) => return (out, false),
    };
    for emitter_res in emitters {
        let Ok(emitter) = emitter_res else {
            complete = false;
            continue;
        };
        let Ok(ft) = emitter.file_type() else {
            complete = false;
            continue;
        };
        if !ft.is_dir() {
            continue;
        }
        let Some(ename) = emitter.file_name().to_str().map(ToOwned::to_owned) else {
            continue;
        };
        let edir = emitter.path();
        if !ename.starts_with("otlp-") {
            continue;
        }
        let job_path = edir.join("job.json");
        let job_valid = match fs_security::read_regular_file_bounded(&job_path, 64 * 1024) {
            Ok(bytes) => match serde_json::from_slice::<JobRecord>(&bytes) {
                Ok(job) if job.job_hash != OTLP_INGEST_JOB_HASH => continue,
                Ok(job) if job.emitter == ename && job.interval_ms == METRIC_INTERVAL_MS => true,
                Ok(_) | Err(_) => false,
            },
            Err(_) => false,
        };
        let files = match fs::read_dir(&edir) {
            Ok(it) => it,
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => continue,
            Err(_) => {
                complete = false;
                continue;
            }
        };
        for file_res in files {
            let Ok(file) = file_res else {
                complete = false;
                continue;
            };
            let fpath = file.path();
            let Some(k) = parse_interval_k(&fpath) else {
                continue;
            };
            let (len, is_regular) = match fs::symlink_metadata(&fpath) {
                Ok(meta) => (meta.len(), !meta.file_type().is_symlink() && meta.is_file()),
                Err(err) if err.kind() == std::io::ErrorKind::NotFound => continue,
                Err(_) => {
                    complete = false;
                    (0, false)
                }
            };
            if !job_valid {
                complete = false;
            }
            let evictable = job_valid && is_regular;
            let end_ms = (k + 1).saturating_mul(METRIC_INTERVAL_MS);
            out.push(MetricIntervalEntry {
                end_ms,
                k,
                path: fpath,
                len,
                evictable,
            });
        }
    }
    (out, complete)
}

fn reap_dir_tmp_files(dir: &Path) -> bool {
    let Ok(entries) = fs::read_dir(dir) else {
        return false;
    };
    let mut removed_any = false;
    for entry in entries.flatten() {
        let Some(name) = entry.file_name().to_str().map(ToOwned::to_owned) else {
            continue;
        };
        if !fs_security::is_vela_crash_tmp_filename(&name) {
            continue;
        }
        let path = entry.path();
        if fs::symlink_metadata(&path)
            .ok()
            .is_some_and(|m| !m.file_type().is_symlink() && m.is_file())
            && fs::remove_file(&path).is_ok()
        {
            removed_any = true;
        }
    }
    removed_any
}

/// Reap leftover `.tmp*` crash-debris files and orphan `.len`/`.idx.json` sidecars under owner
/// locks at startup so abandoned temp files never permanently consume `global_max_bytes` (R15#15).
fn reap_crash_debris(
    data_dir: &Path,
    logs_root: &Path,
    traces_root: &Path,
    metrics_root: &Path,
    access: EvidenceAccess,
) {
    if reap_dir_tmp_files(data_dir) {
        let _ = fs_security::sync_dir(data_dir);
    }
    for root in [logs_root, traces_root] {
        if reap_dir_tmp_files(root) {
            let _ = fs_security::sync_dir(root);
        }
    }
    if reap_dir_tmp_files(metrics_root) {
        let _ = fs_security::sync_dir(metrics_root);
    }
    if let Ok(emitters) = fs::read_dir(metrics_root) {
        for entry in emitters.flatten() {
            if !entry.file_type().ok().is_some_and(|ft| ft.is_dir()) {
                continue;
            }
            let Some(ename) = entry.file_name().to_str().map(ToOwned::to_owned) else {
                continue;
            };
            if !ename.starts_with("otlp-") {
                continue;
            }
            let edir = entry.path();
            let Ok(_lock) = lock_metrics_emitter_with_access(&edir, access) else {
                continue;
            };
            if reap_dir_tmp_files(&edir) {
                let _ = fs_security::sync_dir(&edir);
            }
        }
    }
    for root in [logs_root, traces_root] {
        for sdir in list_subdir_paths(root) {
            if is_legacy_stream_dir(&sdir).unwrap_or(true) {
                continue;
            }
            let Ok(lock) = try_lock_stream_dir(&sdir) else {
                continue;
            };
            let mut removed_any = reap_dir_tmp_files(&sdir);
            if reconcile_dormant_indexless_segments(&sdir, &lock) {
                removed_any = true;
            }
            if let Ok(entries) = fs::read_dir(&sdir) {
                for entry in entries.flatten() {
                    let Some(name) = entry.file_name().to_str().map(ToOwned::to_owned) else {
                        continue;
                    };
                    let path = entry.path();
                    if !fs::symlink_metadata(&path)
                        .ok()
                        .is_some_and(|m| !m.file_type().is_symlink() && m.is_file())
                    {
                        continue;
                    }
                    let orphan = if let Some(stem) = name.strip_suffix(".len") {
                        stem.starts_with("active-")
                            && Path::new(stem)
                                .extension()
                                .is_some_and(|ext| ext.eq_ignore_ascii_case("jsonl"))
                            && !sdir.join(stem).exists()
                    } else if let Some(stem) = name.strip_suffix(".idx.json") {
                        // Remove an orphan `.idx.json` ONLY when a surviving `active-<n>.jsonl`
                        // copy exists OR `pruned.json` durably covers the segment's `max_ts_ms`;
                        // otherwise preserve it so offline queries report missing payload loss (R17#15).
                        if let Some(gen_str) = stem.strip_prefix("seg-")
                            && !gen_str.is_empty()
                            && gen_str.bytes().all(|b| b.is_ascii_digit())
                            && !sdir.join(format!("{stem}.jsonl.zst")).exists()
                        {
                            sdir.join(format!("active-{gen_str}.jsonl")).exists()
                                || fs_security::read_regular_file_bounded(&path, 256 * 1024)
                                    .ok()
                                    .and_then(|b| serde_json::from_slice::<SegmentMeta>(&b).ok())
                                    .is_some_and(|meta| {
                                        stream_watermark_covers(&sdir, meta.max_ts_ms)
                                    })
                        } else {
                            false
                        }
                    } else {
                        false
                    };
                    if orphan && fs::remove_file(&path).is_ok() {
                        removed_any = true;
                    }
                }
            }
            if removed_any {
                let _ = fs_security::sync_dir(&sdir);
            }
        }
    }
}

/// Measure total on-disk bytes under `path` fail-closed: any unreadable directory, entry, or
/// metadata read returns `Err` so accounting never clears `needs_reconcile` on a partial scan (R14#28).
fn storage_bytes(path: &Path) -> std::io::Result<u64> {
    count_bytes(path, true)
}
fn dir_bytes(path: &Path) -> std::io::Result<u64> {
    count_bytes(path, false)
}
fn count_bytes(path: &Path, root: bool) -> std::io::Result<u64> {
    let mut sum = 0_u64;
    for entry in fs::read_dir(path)? {
        if root
            && entry
                .as_ref()
                .is_ok_and(|e| e.file_name() == "assertions-v1")
        {
            continue;
        }
        let entry = entry?;
        let ep = entry.path();
        let meta = fs::symlink_metadata(&ep)?;
        if meta.file_type().is_dir() {
            sum = sum.saturating_add(dir_bytes(&ep)?);
        } else {
            sum = sum.saturating_add(meta.len());
        }
    }
    Ok(sum)
}

/// Read a private regular file with a hard byte bound BEFORE JSON deserialization (R14#36).
#[cfg(test)]
fn read_private_file_bounded(path: &Path, max_bytes: usize) -> std::io::Result<Vec<u8>> {
    use std::io::Read as _;
    let file = fs_security::open_private_file_read(path)?;
    let mut buf = Vec::new();
    file.take((max_bytes + 1) as u64).read_to_end(&mut buf)?;
    if buf.len() > max_bytes {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            "file exceeds configured byte cap",
        ));
    }
    Ok(buf)
}

fn oldest_record_ms_in_dir(data_dir: &Path) -> Option<u64> {
    let mut oldest: Option<u64> = None;
    for sub in ["logs", "traces"] {
        let Ok(entries) = fs::read_dir(data_dir.join(sub)) else {
            continue;
        };
        for entry in entries.flatten() {
            if entry.path().is_dir()
                && let Ok(st) = vela_fs::stats_dir(entry.path())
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
    use vela_fs::ensure_otlp_job_record;

    fn test_cfg(dir: &Path) -> VelaConfig {
        VelaConfig {
            limits: crate::limits::LimitsConfig::default(),
            compute: vela_compute::ComputeConfig::default(),
            query_api: None,
            artifacts_api: None,
            artifacts: None,
            assertions_api: None,
            pins_api: None,
            assertions: None,
            hub: None,
            relay: None,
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

    fn diagnostic_span(n: u64, parent: u64) -> (Arc<Definition>, OtlpSpan) {
        let raw = r#"{"resourceSpans":[{"scopeSpans":[{"spans":[{"traceId":"01010101010101010101010101010101","spanId":"0202020202020202","name":"call","kind":2}]}]}]}"#;
        let mut s = vela_otlp::decode_traces_json(raw, now_epoch_ms() * 1_000_000)
            .unwrap()
            .spans
            .pop()
            .unwrap()
            .1;
        s.span_id = format!("{n:016x}");
        s.flags = 0x100;
        s.parent_span_id = (parent != 0).then(|| format!("{parent:016x}"));
        s.start_time_unix_nano = s.received_unix_nano - 5_000_000;
        s.end_time_unix_nano = s.received_unix_nano;
        (Arc::new(Definition::service("shop")), s)
    }

    #[test]
    fn sealed_segments_are_read_again_once_they_are_due() {
        use vela_core::LocalSink;
        let dir = std::env::temp_dir().join(format!("vela-verify-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        let now = now_epoch_ms();
        let record = LogRecord {
            received_unix_nano: now * 1_000_000,
            body: Some("pool".into()),
            ..LogRecord::default()
        };
        let mut segments = Vec::new();
        for (stream, damage) in [("open", false), ("dormant", true)] {
            let path = dir.join("logs").join(stream);
            let mut store = vela_fs::LogFsStore::open(&path, None).unwrap();
            let def = Arc::new(Definition::service(stream));
            store.write(&record, Some(&def)).unwrap();
            store.flush().unwrap();
            store.rotate_now(now).unwrap();
            drop(store);
            let (segment, _) = vela_fs::list_dir(&path).unwrap().segments.remove(0);
            if damage {
                let mut bytes = fs::read(&segment).unwrap();
                let middle = bytes.len() / 2;
                bytes[middle] ^= 1;
                fs::write(&segment, bytes).unwrap();
            }
            // Verified two days ago.
            let old = now - 2 * 24 * 3_600_000;
            let file = format!(r#"{{"version":1,"checked":[[1,1,{old}]],"damaged":[]}}"#);
            fs::write(path.join("checks.json"), file).unwrap();
            segments.push(path);
        }
        let mgr = Arc::new(StreamManager::open(&test_cfg(&dir), None).unwrap());
        let def = Arc::new(Definition::service("open"));
        assert_eq!(mgr.ingest_logs(vec![(def, record)]).accepted, 1);
        let pass = |mgr: &Arc<StreamManager>| {
            let mut verifier = crate::verify::Verifier::new(Arc::clone(mgr));
            let mut wait = verifier.step();
            for _ in 0..100 {
                let next = verifier.step();
                if next == wait {
                    return;
                }
                if next > Duration::ZERO {
                    assert!(next < Duration::from_secs(1), "{next:?}");
                }
                wait = wait.max(next);
            }
            panic!("the pass does not end");
        };
        pass(&mgr);
        let checks = |path: &Path| -> serde_json::Value {
            serde_json::from_slice(&fs::read(path.join("checks.json")).unwrap()).unwrap()
        };
        for (path, key, other) in [
            (&segments[0], "checked", "damaged"),
            (&segments[1], "damaged", "checked"),
        ] {
            let checks = checks(path);
            let found = checks[key][0].as_array().unwrap();
            assert!(found.last().unwrap().as_u64().unwrap() >= now, "{checks}");
            assert_eq!(checks[other], serde_json::json!([]), "{checks}");
        }
        let total = mgr.disk_acct.lock().unwrap().total_bytes;
        assert_eq!(total, mgr.scan_disk_stats().total_bytes);

        // Nothing is due any more.
        let before = fs::read(segments[0].join("checks.json")).unwrap();
        pass(&mgr);
        assert_eq!(before, fs::read(segments[0].join("checks.json")).unwrap());
        mgr.close_writers();
        fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn error_logs_keep_body_and_plain_attributes_on_disk() {
        let dir = std::env::temp_dir().join(format!("vela-log-budgets-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        let mgr = StreamManager::open(&test_cfg(&dir), None).unwrap();
        let def = Arc::new(Definition::service("shop"));
        let records = [
            (17, 4096, None),
            (21, 4096, None),
            (17, 20000, Some("exception.type")),
            (17, 4096, Some("error.type")),
        ];
        for (severity, len, exception) in records {
            let mut r = LogRecord {
                received_unix_nano: now_epoch_ms() * 1_000_000,
                severity_number: Some(severity),
                body: Some("x".repeat(len).into()),
                ..Default::default()
            };
            for i in 0..20 {
                r.attributes
                    .insert(format!("field.{i}"), "value".repeat(30).into());
            }
            r.attributes.insert("authorization".into(), "secret".into());
            if let Some(key) = exception {
                r.attributes.insert(key.into(), "Fault".into());
            }
            assert_eq!(mgr.ingest_logs(vec![(def.clone(), r)]).accepted, 1);
        }
        mgr.flush_all();
        let rows = vela_fs::tail_dir(dir.join("logs/shop"), 10, &vela_fs::interactive())
            .unwrap()
            .records;
        assert_eq!(rows.len(), records.len());
        for row in rows {
            let a = row.fields;
            assert_eq!(a["vela.error.is_failure"], true);
            assert_eq!(a["vela.error.group_version"], "v1");
            assert!(!a.contains_key("authorization"));
            assert_eq!(
                row.msg,
                "x".repeat(if a.contains_key("exception.type") {
                    20000
                } else {
                    4096
                })
            );
            if a.contains_key("exception.type") || a.contains_key("error.type") {
                assert_eq!(a["vela.diagnostic"]["attrs_truncated"], true);
                assert!(a.keys().filter(|k| k.starts_with("field.")).count() <= 16);
            } else {
                assert!(!a.contains_key("vela.diagnostic"));
                for i in 0..20 {
                    assert_eq!(a[&format!("field.{i}")], "value".repeat(30));
                }
            }
        }
        drop(mgr);
        fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn errors_slow_terminal_marker_survives_policy_drop() {
        let dir = std::env::temp_dir().join(format!("vela-terminal-{}", std::process::id()));
        let mut cfg = test_cfg(&dir);
        cfg.signals.traces.mode = TraceMode::ErrorsSlow;
        cfg.signals.traces.ended_markers = true;
        let mgr = StreamManager::open(&cfg, None).unwrap();
        let out = mgr.ingest_traces(vec![diagnostic_span(1, 0)]);
        assert_eq!(out.accepted, 1);
        mgr.flush_all();
        let rows = vela_fs::tail_dir(dir.join("traces/shop"), 2, &vela_fs::interactive())
            .unwrap()
            .records;
        assert_eq!(rows[0].fields["event_name"], "span.ended");
        drop(mgr);
        fs::remove_dir_all(dir).unwrap();
    }
    #[test]
    fn trace_http_retry_commits_ancestors_and_red_once() {
        use serde_json::json;
        use vela_core::raw::SampleValue;
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        let dir = std::env::temp_dir().join(format!("vela-trace-retry-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        let mut cfg = test_cfg(&dir);
        cfg.server.http_listen = Some("127.0.0.1:0".into());
        cfg.signals.traces.mode = TraceMode::ErrorsSlow;
        cfg.signals.traces.red_metrics.enabled = true;
        cfg.signals.traces.red_metrics.flush_interval = "1h".into();
        let srv = rt.block_on(crate::start_server(&cfg, None)).unwrap();
        let url = format!("http://{}/v1/traces", srv.http_addr.unwrap());
        let mgr = &srv.manager;
        let post = |spans: &Value| {
            let body = json!({"resourceSpans":[{
                "resource":{"attributes":[{"key":"service.name","value":{"stringValue":"shop"}}]},
                "scopeSpans":[{"spans":spans}]
            }]});
            ureq::post(&url)
                .header("Content-Type", "application/json")
                .send(body.to_string().as_str())
        };
        let trace = "01".repeat(16);
        let leaf = json!([{
            "traceId":trace, "spanId":"03".repeat(8), "parentSpanId":"02".repeat(8),
            "name":"leaf", "status":{"code":2}, "flags":256
        }]);
        let retry = json!([
            {"traceId":trace,"spanId":"02".repeat(8),"parentSpanId":"01".repeat(8),
                "name":"GET /checkout","flags":256},
            {"traceId":trace,"spanId":"04".repeat(8),"name":"sibling"}
        ]);
        assert_eq!(post(&leaf).unwrap().status(), 200);
        // Force a genuine pre-append storage failure without closing the writer.
        let available =
            write_admission_cap(mgr.global_max_bytes) - mgr.disk_acct.lock().unwrap().total_bytes;
        let hold = mgr.try_reserve_disk_fast(available).unwrap();
        assert!(matches!(post(&retry), Err(ureq::Error::StatusCode(503))));
        drop(hold);
        // The failed attempt must not publish a pending grandparent either.
        let root = |name: &str| json!([{"traceId":trace,"spanId":"01".repeat(8),"name":name}]);
        assert_eq!(post(&root("probe")).unwrap().status(), 200);
        assert_eq!(mgr.stats().ingest.traces_accepted, 1);
        assert_eq!(post(&retry).unwrap().status(), 200);
        assert_eq!(post(&root("root")).unwrap().status(), 200);
        assert!(rt.block_on(srv.shutdown()).drained_cleanly);
        let rows = vela_fs::tail_dir(dir.join("traces/shop"), 10, &vela_fs::interactive())
            .unwrap()
            .records;
        assert_eq!(rows.len(), 3);
        for name in ["leaf", "GET /checkout", "root"] {
            assert!(rows.iter().any(|r| r.msg == name));
        }
        let snap = raw::read_raw(&dir, 0, u64::MAX);
        assert_eq!(snap.records.len(), 10);
        for name in ["leaf", "GET /checkout", "sibling", "root", "probe"] {
            let samples: Vec<_> = snap
                .records
                .iter()
                .map(|r| &r.sample)
                .filter(|s| s.series.labels["span_name"] == name)
                .collect();
            assert_eq!(samples.len(), 2, "{name}");
            assert!(samples.iter().any(|s| s.value == SampleValue::Int(1)));
            assert!(
                samples
                    .iter()
                    .any(|s| { matches!(&s.value, SampleValue::Explicit(h) if h.count==1) })
            );
        }
        fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn grouping_v1_golden_vectors() {
        let vectors: Vec<Value> = serde_json::from_str(include_str!(
            "../../../../spec/vectors/error-grouping-v1.json"
        ))
        .unwrap();
        for case in vectors {
            let mut attrs = case["attributes"].as_object().unwrap().clone();
            for release in ["a", "b"] {
                attrs.insert("service.version".into(), release.into());
                let (g, c) = vela_core::diagnostics::group(
                    case["service"].as_str().unwrap(),
                    &attrs,
                    case["operation"].as_str().unwrap(),
                    case["message"].as_str().unwrap(),
                    sha256,
                );
                assert_eq!(case["group"], g, "{case}");
                assert_eq!(case["confidence"], c);
            }
        }
    }

    #[test]
    fn errors_slow_exact_ancestors_boundaries_and_predicates() {
        let dir = std::env::temp_dir().join(format!("vela-chain-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        let mut cfg = test_cfg(&dir);
        cfg.signals.traces.mode = TraceMode::ErrorsSlow;
        let mgr = StreamManager::open(&cfg, None).unwrap();
        let mut leaf = diagnostic_span(6, 5);
        leaf.1
            .attributes
            .insert("error.type".into(), "Fault".into());
        let mut batch = (1..6)
            .map(|i| diagnostic_span(i, i - 1))
            .collect::<Vec<_>>();
        batch.push(leaf.clone());
        batch.push(diagnostic_span(7, 5));
        let out = mgr.ingest_traces(batch);
        assert_eq!((out.accepted, out.dropped_by_policy), (5, 2));
        assert_eq!(mgr.ingest_traces(vec![leaf.clone()]).accepted, 1);
        let (_, other) = diagnostic_span(5, 4);
        assert_eq!(
            mgr.ingest_traces(vec![
                (Arc::new(Definition::service("other")), other),
                diagnostic_span(7, 5)
            ])
            .accepted,
            0
        );
        for i in (1..=5).rev() {
            assert_eq!(
                mgr.ingest_traces(vec![diagnostic_span(i, i - 1)]).accepted,
                u64::from(i > 1)
            );
        }
        for flags in [0, 0x300] {
            leaf.1.flags = flags;
            assert_eq!(mgr.ingest_traces(vec![leaf.clone()]).accepted, 1);
            assert_eq!(mgr.ingest_traces(vec![diagnostic_span(5, 4)]).accepted, 0);
        }
        assert_eq!(
            mgr.ingest_traces(vec![leaf, diagnostic_span(5, 4)])
                .accepted,
            1
        );
        drop(mgr);
        cfg.signals
            .traces
            .slow_threshold_by_kind
            .insert("server".into(), 5);
        let mgr = StreamManager::open(&cfg, None).unwrap();
        assert_eq!(mgr.ingest_traces(vec![diagnostic_span(1, 0)]).accepted, 1);
        drop(mgr);
        cfg.signals.traces.slow_threshold_by_kind.clear();
        let predicate = |select: &str| {
            Some(vela_compute::Retention {
                select: select.into(),
                fields: BTreeMap::new(),
            })
        };
        cfg.signals.traces.keep_if = predicate("true");
        let mgr = StreamManager::open(&cfg, None).unwrap();
        assert_eq!(mgr.ingest_traces(vec![diagnostic_span(1, 0)]).accepted, 1);
        drop(mgr);
        cfg.signals.traces.retain_if = predicate("false");
        let mgr = StreamManager::open(&cfg, None).unwrap();
        assert_eq!(mgr.ingest_traces(vec![diagnostic_span(1, 0)]).accepted, 0);
        drop(mgr);
        fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn disk_scrubs_full_diagnostic_and_independent_logs() {
        use serde_json::json;
        let dir = std::env::temp_dir().join(format!("vela-scrub-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        let mut cfg = test_cfg(&dir);
        let secret =
            "Bearer LEAK 192.0.2.22 eyJhbGciOiJIUzI1NiJ9.LEAK.sig AKIA0000000000000000 /?key=LEAK";
        let mut def = Definition::service("shop");
        def.resource.as_mut().unwrap()["attributes"]["service.version"] = json!("v3");
        def.resource.as_mut().unwrap()["attributes"]["cookie"] = json!("LEAK");
        let def = Arc::new(def);
        let attrs=json!({"exception.type":"Timeout","exception.message":secret,"exception.stacktrace":secret,"vela.breadcrumbs":[{"message":secret,"locals":"LEAK"}],"http.request.body":"LEAK","authorization":"LEAK","http.response.body":"LEAK","proxy-authorization":"LEAK"}).as_object().unwrap().clone();
        let mgr = StreamManager::open(&cfg, None).unwrap();
        assert_eq!(
            mgr.ingest_logs(vec![(
                def.clone(),
                LogRecord {
                    attributes: attrs.clone(),
                    body: Some(secret.into()),
                    received_unix_nano: now_epoch_ms() * 1_000_000,
                    severity_number: Some(17),
                    ..LogRecord::default()
                }
            )])
            .accepted,
            1
        );
        mgr.flush_all();
        drop(mgr);
        for mode in [TraceMode::ErrorsSlow, TraceMode::Full] {
            cfg.signals.traces.mode = mode;
            let mgr = StreamManager::open(&cfg, None).unwrap();
            let (_, mut span) = diagnostic_span(1, 0);
            span.status_message = Some(secret.into());
            span.events.push(vela_otlp::SpanEvent {
                name: "exception".into(),
                attributes: attrs.clone(),
                time_unix_nano: span.received_unix_nano,
                dropped_attributes_count: 0,
            });
            span.attributes.insert("sample".into(), secret.into());
            assert_eq!(mgr.ingest_traces(vec![(def.clone(), span)]).accepted, 1);
            mgr.flush_all();
        }
        for signal in ["logs", "traces"] {
            let mut content = String::new();
            for f in fs::read_dir(dir.join(signal).join("shop"))
                .unwrap()
                .flatten()
            {
                if f.path().extension().is_some_and(|e| e == "jsonl") {
                    content.push_str(&fs::read_to_string(f.path()).unwrap());
                }
            }
            let stream = dir.join(signal).join("shop");
            assert!(
                vela_fs::maintain_dir(&stream, None, now_epoch_ms(), true)
                    .unwrap()
                    .rotated
            );
            let rows = vela_fs::tail_dir(&stream, 10, &vela_fs::interactive())
                .unwrap()
                .records;
            assert_eq!(rows.len(), if signal == "logs" { 1 } else { 2 });
            let compressed = serde_json::to_string(&rows).unwrap();
            assert!(compressed.contains("Timeout"));
            content.push_str(&compressed);
            for forbidden in ["LEAK", "192.0.2", "AKIA", "eyJ"] {
                assert!(!content.contains(forbidden), "{content}");
            }
            assert!(
                content.contains("vela.error.group")
                    && content.contains("Timeout")
                    && content.contains("v3"),
                "{content}"
            );
            if signal == "traces" {
                for expected in [
                    "diagnostic",
                    "full",
                    "events",
                    "\"vela.error.is_failure\":false",
                ] {
                    assert!(content.contains(expected), "{content}");
                }
            }
        }
        fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn red_pre_drop_raw_identity_monotonic_restart_and_fault() {
        use vela_core::raw::SampleValue;
        let dir = std::env::temp_dir().join(format!("vela-red-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        let mut cfg = test_cfg(&dir);
        cfg.signals.traces.mode = TraceMode::ErrorsSlow;
        cfg.signals.traces.red_metrics.enabled = true;
        for run in 0..2 {
            let mgr = StreamManager::open(&cfg, None).unwrap();
            for n in 1..=2 {
                let (mut def, s) = diagnostic_span(n, 0);
                Arc::make_mut(&mut def).resource.as_mut().unwrap()["attributes"]["service.instance.id"] =
                    n.into();
                let out = mgr.ingest_traces(vec![(def, s)]);
                assert_eq!((out.dropped_by_policy, out.storage_failed), (1, 0));
                mgr.flush_red();
            }
            if run == 1 {
                let available = write_admission_cap(mgr.global_max_bytes)
                    - mgr.disk_acct.lock().unwrap().total_bytes;
                let hold = mgr.try_reserve_disk_fast(available).unwrap();
                let out = mgr.ingest_traces(vec![diagnostic_span(3, 0)]);
                mgr.flush_red();
                assert_eq!((out.storage_failed, out.rejected), (0, 0));
                assert!(mgr.stats().storage.write_errors > 0);
                drop(hold);
                mgr.flush_red();
            }
        }
        let snap = raw::read_raw(&dir, 0, u64::MAX);
        assert!(
            snap.losses.iter().any(|l| l.cause.contains("RED")),
            "{snap:?}"
        );
        let mut calls = vec![];
        for r in &snap.records {
            let s = &r.sample;
            assert!(s.series.resource.is_empty());
            assert_eq!(s.series.scope, "vela.span_red");
            assert_eq!(s.series.scope_version, "1");
            assert_eq!(
                s.series
                    .labels
                    .keys()
                    .map(String::as_str)
                    .collect::<Vec<_>>(),
                ["kind", "service", "span_name", "status"]
            );
            match &s.value {
                SampleValue::Int(n) => calls.push((s.event_ns, s.start_ns, *n)),
                SampleValue::Explicit(h) => {
                    assert_eq!(h.bounds.len(), 11);
                    assert_eq!(h.bucket_counts[0], h.count);
                    assert!(h.quantile(0.95).unwrap() <= 0.005);
                }
                _ => panic!("unexpected sample"),
            }
        }
        calls.sort_unstable();
        assert_eq!(
            calls.iter().map(|v| v.2).collect::<Vec<_>>(),
            [1, 2, 1, 2, 3]
        );
        assert!(calls.windows(2).all(|w| w[0].0 < w[1].0));
        assert_eq!(calls[0].1, calls[1].1);
        assert!(calls[2].1 > calls[1].1);
        fs::remove_dir_all(dir).unwrap();
    }
    fn raw_batch() -> Vec<OtlpMetricPoint> {
        let json = r#"{"resourceMetrics":[{"scopeMetrics":[{"metrics":[
            {"name":"temperature","gauge":{"dataPoints":[{"asInt":"7"}]}}
        ]}]}]}"#;
        vela_otlp::decode_metrics_json(json, now_epoch_ms() * 1_000_000)
            .unwrap()
            .points
    }

    #[test]
    fn raw_reservation_failure_is_retryable() {
        let dir = std::env::temp_dir().join(format!("vela-raw-space-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        let cfg = test_cfg(&dir);
        let mgr = StreamManager::open(&cfg, None).unwrap();
        let available =
            write_admission_cap(mgr.global_max_bytes) - mgr.disk_acct.lock().unwrap().total_bytes;
        let hold = mgr.try_reserve_disk_fast(available).unwrap();
        let result = mgr.ingest_metrics(raw_batch());
        assert!(result.retryable_storage_failure);
        assert!(!result.nonretryable_storage_failure);
        assert!(!dir.join(raw::ROOT).join("UNCERTAIN").exists());
        drop(hold);
        assert_eq!(mgr.ingest_metrics(raw_batch()).accepted, 1);
        drop(mgr);
        fs::remove_dir_all(dir).unwrap();
    }

    fn raw_generation(dir: &Path) -> u64 {
        let current = fs::read(dir.join(raw::ROOT).join("CURRENT")).unwrap();
        serde_json::from_slice::<(u64, serde_json::Value)>(&current)
            .unwrap()
            .0
    }

    /// Wait until `n` requests are queued behind a leader.
    fn wait_for_queue(mgr: &StreamManager, n: usize) {
        let deadline = Instant::now() + Duration::from_secs(10);
        while mgr.metric_queue.state.lock().unwrap().waiting.len() < n {
            assert!(Instant::now() < deadline, "requests did not queue");
            std::thread::sleep(Duration::from_millis(1));
        }
    }

    #[test]
    fn concurrent_metric_requests_share_publication() {
        let dir = std::env::temp_dir().join(format!("vela-raw-group-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        let mgr = Arc::new(StreamManager::open(&test_cfg(&dir), None).unwrap());
        assert_eq!(mgr.ingest_metrics(raw_batch()).accepted, 1);
        let generation = raw_generation(&dir);
        // The first request leads alone and waits for the writer; the
        // others arrive meanwhile and are committed together after it.
        let writer = mgr.raw.lock().unwrap();
        let spawn = |mgr: &Arc<StreamManager>| {
            let mgr = Arc::clone(mgr);
            std::thread::spawn(move || mgr.ingest_metrics(raw_batch()))
        };
        let first = spawn(&mgr);
        while !mgr.metric_queue.state.lock().unwrap().leading {
            std::thread::sleep(Duration::from_millis(1));
        }
        let others: Vec<_> = (0..8).map(|_| spawn(&mgr)).collect();
        wait_for_queue(&mgr, 8);
        drop(writer);
        let first = first.join().unwrap();
        let others: Vec<_> = others.into_iter().map(|t| t.join().unwrap()).collect();
        assert_eq!(first.accepted, 1);
        assert_eq!(first.metric_position.unwrap().sequence, 2);
        for out in &others {
            assert_eq!(out.accepted, 1);
            assert_eq!(out.storage_failed, 0);
            assert_eq!(out.metric_position.as_ref().unwrap().sequence, 10);
        }
        // Two publications for nine requests.
        assert_eq!(raw_generation(&dir), generation + 2);
        assert_eq!(raw::read_raw(&dir, 0, u64::MAX).records.len(), 10);
        let state = mgr.metric_queue.state.lock().unwrap();
        assert!(!state.leading && state.waiting.is_empty() && state.answers.is_empty());
        drop(state);
        drop(mgr);
        fs::remove_dir_all(dir).unwrap();
    }

    fn raw_batch_at(time_ns: u64) -> Vec<OtlpMetricPoint> {
        let json = format!(
            r#"{{"resourceMetrics":[{{"scopeMetrics":[{{"metrics":[
            {{"name":"temperature","gauge":{{"dataPoints":[{{"asInt":"7","timeUnixNano":"{time_ns}"}}]}}}}
        ]}}]}}]}}"#
        );
        vela_otlp::decode_metrics_json(&json, now_epoch_ms() * 1_000_000)
            .unwrap()
            .points
    }

    #[test]
    fn group_commit_orders_members_by_earliest_sample() {
        let dir = std::env::temp_dir().join(format!("vela-raw-order-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        let mut cfg = test_cfg(&dir);
        cfg.signals.metrics.raw.overlap_chunks = Some(1);
        let mgr = Arc::new(StreamManager::open(&cfg, None).unwrap());
        let now = now_epoch_ms() * 1_000_000;
        let writer = mgr.raw.lock().unwrap();
        let ingest = |mgr: &Arc<StreamManager>, time: u64| {
            let mgr = Arc::clone(mgr);
            std::thread::spawn(move || mgr.ingest_metrics(raw_batch_at(time)))
        };
        let first = ingest(&mgr, now - 60_000_000_000);
        while !mgr.metric_queue.state.lock().unwrap().leading {
            std::thread::sleep(Duration::from_millis(1));
        }
        // Concurrent batches of one series arrive newest first.
        let mut later = vec![];
        for (n, minutes) in [3u64, 2, 1].into_iter().enumerate() {
            later.push(ingest(
                &mgr,
                now - 60_000_000_000 + minutes * 10_000_000_000,
            ));
            wait_for_queue(&mgr, n + 1);
        }
        drop(writer);
        assert_eq!(first.join().unwrap().accepted, 1);
        for out in later {
            let out = out.join().unwrap();
            assert_eq!((out.accepted, out.rejected), (1, 0));
        }
        let view = raw::read_raw(&dir, 0, u64::MAX);
        assert!(view.losses.is_empty(), "{:?}", view.losses);
        drop(mgr);
        fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn group_leader_panic_answers_followers() {
        let dir = std::env::temp_dir().join(format!("vela-raw-panic-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        let mgr = Arc::new(StreamManager::open(&test_cfg(&dir), None).unwrap());
        let writer = mgr.raw.lock().unwrap();
        let ingest = |mgr: &Arc<StreamManager>, panic: bool| {
            let mgr = Arc::clone(mgr);
            let losses = if panic {
                vec![raw::Loss {
                    source: "test".into(),
                    cause: "test: panic while leading".into(),
                    from_ns: 1,
                    through_ns: 1,
                    count: 1,
                }]
            } else {
                vec![]
            };
            std::thread::spawn(move || mgr.ingest_raw(raw_batch(), losses))
        };
        let first = ingest(&mgr, false);
        while !mgr.metric_queue.state.lock().unwrap().leading {
            std::thread::sleep(Duration::from_millis(1));
        }
        let leader = ingest(&mgr, true);
        wait_for_queue(&mgr, 1);
        let follower = ingest(&mgr, false);
        wait_for_queue(&mgr, 2);
        drop(writer);
        assert_eq!(first.join().unwrap().accepted, 1);
        // The next leader panics; its follower must not wait forever and
        // must not be told to retry.
        assert!(leader.join().is_err());
        let follower = follower.join().unwrap();
        assert!(follower.nonretryable_storage_failure);
        assert!(!follower.retryable_storage_failure);
        // Later requests commit normally.
        let after = mgr.ingest_metrics(raw_batch());
        assert_eq!(after.accepted, 1);
        let state = mgr.metric_queue.state.lock().unwrap();
        assert!(!state.leading && state.waiting.is_empty() && state.answers.is_empty());
        drop(state);
        drop(mgr);
        fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn malformed_metric_loss_has_finite_receive_window() {
        let dir = std::env::temp_dir().join(format!("vela-raw-malformed-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        let cfg = test_cfg(&dir);
        let mgr = StreamManager::open(&cfg, None).unwrap();
        let received = now_epoch_ms() * 1_000_000;
        let end = received + 300_000_000_000;
        assert_eq!(mgr.record_malformed_metrics(received).storage_failed, 0);
        let view = raw::read_raw(&dir, received, end);
        assert_eq!(view.coverage, vela_core::Coverage::Partial);
        assert_eq!(
            view.losses[0].from_ns,
            received - mgr.metrics_max_age_ms * 1_000_000
        );
        assert_eq!(view.losses[0].through_ns, end);
        assert_eq!(
            raw::read_raw(&dir, end + 1, end + 10).coverage,
            vela_core::Coverage::Complete
        );
        drop(mgr);
        fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn missing_raw_frame_keeps_log_and_metric_ingest_available() {
        let dir = std::env::temp_dir().join(format!("vela-raw-missing-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        let cfg = test_cfg(&dir);
        let mgr = StreamManager::open(&cfg, None).unwrap();
        let receipt = mgr.ingest_metrics(raw_batch()).metric_position.unwrap();
        drop(mgr);
        let root = dir.join(raw::ROOT);
        let wal = fs::read_dir(&root)
            .unwrap()
            .flatten()
            .find(|e| e.file_name().to_string_lossy().starts_with("wal-"))
            .unwrap();
        fs::remove_file(wal.path()).unwrap();
        let mgr = StreamManager::open(&cfg, None).unwrap();
        let now = now_epoch_ms() * 1_000_000;
        let log = LogRecord {
            time_unix_nano: Some(now),
            received_unix_nano: now,
            body: Some("ok".into()),
            ..LogRecord::default()
        };
        let def = Arc::new(vela_core::Resource::service("example").definition());
        assert_eq!(mgr.ingest_logs(vec![(def, log)]).accepted, 1);
        assert_eq!(
            mgr.ingest_metrics(raw_batch())
                .metric_position
                .unwrap()
                .sequence,
            receipt.sequence + 1
        );
        drop(mgr);
        let view = raw::read_raw(&dir, 0, u64::MAX);
        assert_eq!(view.records.len(), 1);
        assert!(
            view.losses
                .iter()
                .any(|l| l.cause == "damaged raw frame" && l.count == 1)
        );
        let mgr = StreamManager::open(&cfg, None).unwrap();
        assert_eq!(mgr.raw_position().unwrap().sequence, 2);
        drop(mgr);
        fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn stats_keep_durable_position_while_writer_is_locked() {
        let dir = std::env::temp_dir().join(format!("vela-raw-stats-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        let cfg = test_cfg(&dir);
        let mgr = StreamManager::open(&cfg, None).unwrap();
        let receipt = mgr.ingest_metrics(raw_batch()).metric_position.unwrap();
        let lock = mgr.raw.lock().unwrap();
        assert_eq!(
            mgr.stats().storage.raw_synced_through.as_ref(),
            Some(&receipt)
        );
        assert_eq!(mgr.raw_position(), Some(receipt));
        drop(lock);
        drop(mgr);
        fs::remove_dir_all(dir).unwrap();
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
    fn unsupported_metric_diagnostic_lists_supported_histograms() {
        let dir =
            std::env::temp_dir().join(format!("vela-sm-metric-diagnostic-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        let cfg = test_cfg(&dir);
        let mgr = StreamManager::open(&cfg, None).unwrap();
        let ts_ns = now_epoch_ms() * 1_000_000;
        let out = mgr.legacy_ingest_metrics(vec![OtlpMetricPoint {
            service: Arc::from("svc"),
            stream_fingerprint: Arc::from(""),
            stream_identity: Arc::default(),
            name: Arc::from("metric"),
            unit: Arc::from("1"),
            attributes: vela_otlp::Attributes::default(),
            start_time_unix_nano: ts_ns - 1_000_000,
            has_explicit_time: true,
            flags: 0,
            received_unix_nano: 0,
            time_unix_nano: ts_ns,
            data: OtlpMetricData::Histogram {
                histogram: vela_core::ExplicitHistogram {
                    bounds: vec![10.0],
                    bucket_counts: vec![1, 0],
                    count: 1,
                    sum: Some(5.0),
                    min: Some(5.0),
                    max: Some(5.0),
                },
                temporality: AggregationTemporality::Cumulative,
            },
        }]);
        assert_eq!(out.rejected, 1);
        assert_eq!(out.accepted, 0);
        let message = out.error_message.unwrap();
        for supported in [
            "gauge",
            "delta-temporality sum",
            "explicit-bucket histogram",
            "exponential-histogram",
        ] {
            assert!(message.contains(supported), "{message}");
        }
        drop(mgr);
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn expired_metric_points_are_rejected_without_creating_emitter_dir() {
        let dir = std::env::temp_dir().join(format!("vela-sm-exp-{}", std::process::id()));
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
            attributes: vela_otlp::Attributes::default(),
            start_time_unix_nano: 0,
            has_explicit_time: true,
            flags: 0,
            received_unix_nano: 0,
            time_unix_nano: 1_700_000_000_000_000_000, // years old
            data: OtlpMetricData::Gauge(Number::int(1)),
        };
        let out = mgr.legacy_ingest_metrics(vec![expired_pt]);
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
        let dir = std::env::temp_dir().join(format!("vela-sm-v1v2-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let cfg = test_cfg(&dir);
        let mgr = StreamManager::open(&cfg, None).expect("open manager");

        let now_ms = now_epoch_ms();
        let k = (now_ms / METRIC_INTERVAL_MS).saturating_sub(1);
        let start_ns = k * METRIC_INTERVAL_MS * 1_000_000;
        let ts_ns = start_ns + 5_000_000_000;

        // Seed a legacy v1 interval file storing `vela.stream` inside `attributes`.
        let emitter_dir = dir.join("metrics/otlp-billing");
        fs_security::ensure_private_dir(&emitter_dir).unwrap();
        ensure_otlp_job_record(&emitter_dir, "otlp-billing", METRIC_INTERVAL_MS).unwrap();
        let mut legacy_attrs = serde_json::Map::new();
        legacy_attrs.insert(
            "vela.stream".into(),
            Value::String("0123456789abcdef".into()),
        );
        legacy_attrs.insert("vela.unit".into(), Value::String("1".into()));
        legacy_attrs.insert("route".into(), Value::String("/pay".into()));
        let legacy = IntervalFile {
            schema: "vela-metric-interval".into(),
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
            attributes: vela_otlp::Attributes::from([(
                "route".into(),
                Value::String("/pay".into()),
            )]),
            start_time_unix_nano: start_ns,
            has_explicit_time: true,
            flags: 0,
            received_unix_nano: 0,
            time_unix_nano: ts_ns + 1_000_000_000,
            data: OtlpMetricData::Sum {
                value: Number::int(5),
                temporality: AggregationTemporality::Delta,
                is_monotonic: true,
            },
        };
        let out =
            mgr.legacy_ingest_metrics_with_rejects(vec![pt], vec![(Arc::from("billing"), ts_ns)]);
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
        // Cut over without mutating the legacy interval or manufacturing samples.
        let before = fs::read(&path).unwrap();
        let mut newer=vela_otlp::decode_metrics_json(r#"{"resourceMetrics":[{"scopeMetrics":[{"metrics":[{"name":"new","gauge":{"dataPoints":[{"asInt":"22"}]}}]}]}]}"#,ts_ns).unwrap();
        let accepted = mgr.ingest_metrics(std::mem::take(&mut newer.points));
        assert_eq!(accepted.accepted, 1);
        assert_eq!(fs::read(&path).unwrap(), before);
        let report = vela_fs::read_metrics(
            &dir,
            &vela_fs::MetricsQuery {
                from_ms: k * METRIC_INTERVAL_MS,
                to_ms: (k + 1) * METRIC_INTERVAL_MS,
                emitter: None,
                names: vec![],
                combine_emitters: false,
            },
        )
        .unwrap();
        assert_eq!(report.series.len(), 1);
        assert_eq!(report.series[0].value, Some(Value::from(15)));
        let raw = report.raw.unwrap();
        assert_eq!(raw.records.len(), 1);
        assert_eq!(raw.coverage, vela_core::Coverage::Partial);
        assert!(raw.reasons.iter().any(|reason| reason.contains("cutover")));
        drop(mgr);
        let reopened = StreamManager::open(&cfg, None).unwrap();
        assert_eq!(reopened.raw_position(), accepted.metric_position);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn oversized_log_record_is_rejected_without_evicting_history() {
        let dir = std::env::temp_dir().join(format!("vela-sm-oversize-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let mut cfg = test_cfg(&dir);
        cfg.storage.global_max_bytes = "1 MiB".into();
        let mgr = StreamManager::open(&cfg, None).expect("open manager");

        let def = Arc::new(vela_core::Resource::service("api").definition());
        let good = LogRecord {
            redaction: None,
            time_unix_nano: Some(now_epoch_ms() * 1_000_000),
            observed_time_unix_nano: None,
            received_unix_nano: now_epoch_ms() * 1_000_000,
            res: None,
            vela_service_id: None,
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
            redaction: None,
            time_unix_nano: Some(now_epoch_ms() * 1_000_000),
            observed_time_unix_nano: None,
            received_unix_nano: now_epoch_ms() * 1_000_000,
            res: None,
            vela_service_id: None,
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
            vela_fs::query_dir(dir.join("logs/api"), &vela_core::QuerySpec::default()).unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].msg, "important retained log");
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn concurrent_metric_ingestion_and_global_eviction_do_not_deadlock() {
        let dir = std::env::temp_dir().join(format!("vela-sm-lockorder-{}", std::process::id()));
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
                    attributes: vela_otlp::Attributes::default(),
                    start_time_unix_nano: now_ns,
                    has_explicit_time: true,
                    flags: 0,
                    received_unix_nano: 0,
                    time_unix_nano: now_ns + i * 60_000_000_000,
                    data: OtlpMetricData::Gauge(Number::int(i.cast_signed())),
                };
                let _ = m1.legacy_ingest_metrics(vec![pt]);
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
            "vela-r6-metrics-bounds-{}-{}",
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
            attributes: vela_otlp::Attributes::default(),
            start_time_unix_nano: 0,
            has_explicit_time: true,
            flags: 0,
            received_unix_nano: 0,
            time_unix_nano: (now_ms + 3_600_000) * 1_000_000,
            data: OtlpMetricData::Gauge(vela_core::Number::int(1)),
        };
        let out_future = mgr.legacy_ingest_metrics(vec![future_pt]);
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
                attributes: vela_otlp::Attributes::default(),
                start_time_unix_nano: 0,
                has_explicit_time: true,
                flags: 0,
                received_unix_nano: 0,
                time_unix_nano: ts_ms * 1_000_000,
                data: OtlpMetricData::Gauge(vela_core::Number::int(i64::try_from(i).unwrap())),
            });
        }
        let out_fanout = mgr.legacy_ingest_metrics(pts);
        assert_eq!(out_fanout.accepted as usize, MAX_METRIC_BUCKETS_PER_REQUEST);
        assert_eq!(out_fanout.rejected, 10);

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn round7_shutdown_orphan_loss_ledger_and_lock_guards() {
        let dir = std::env::temp_dir().join(format!(
            "vela-r7-sm-{}-{}",
            std::process::id(),
            now_epoch_ms()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        let cfg: VelaConfig = toml::from_str(&format!(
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
        let out_orphan = mgr.legacy_ingest_metrics(vec![OtlpMetricPoint {
            service: Arc::from("orphan-svc"),
            stream_fingerprint: Arc::from(""),
            stream_identity: Arc::default(),
            name: Arc::from("cpu"),
            unit: Arc::from("1"),
            attributes: vela_otlp::Attributes::default(),
            start_time_unix_nano: 0,
            has_explicit_time: true,
            flags: 0,
            received_unix_nano: 0,
            time_unix_nano: (k * METRIC_INTERVAL_MS + 1000) * 1_000_000,
            data: OtlpMetricData::Gauge(vela_core::Number::int(7)),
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
        let first_out = mgr.legacy_ingest_metrics(vec![OtlpMetricPoint {
            service: Arc::from("loss-svc"),
            stream_fingerprint: Arc::from(""),
            stream_identity: Arc::default(),
            name: Arc::from("req"),
            unit: Arc::from("1"),
            attributes: vela_otlp::Attributes::default(),
            start_time_unix_nano: 0,
            has_explicit_time: true,
            flags: 0,
            received_unix_nano: 0,
            time_unix_nano: (base_k * METRIC_INTERVAL_MS + 1000) * 1_000_000,
            data: OtlpMetricData::Gauge(vela_core::Number::int(1)),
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
                attributes: vela_otlp::Attributes::default(),
                start_time_unix_nano: 0,
                has_explicit_time: true,
                flags: 0,
                received_unix_nano: 0,
                time_unix_nano: (bk * METRIC_INTERVAL_MS + 2000) * 1_000_000,
                data: OtlpMetricData::Gauge(vela_core::Number::int(2)),
            });
        }
        let _ = mgr.legacy_ingest_metrics(fanout_pts);
        let report = vela_fs::read_metrics(
            &dir,
            &vela_fs::MetricsQuery {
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

    #[test]
    fn round8_overflow_tag_validation_loss_ledger_invalid_interval_and_shutdown_guards() {
        let dir = std::env::temp_dir().join(format!("vela-sm-r8-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let mut cfg = test_cfg(&dir);
        cfg.storage.max_streams = 1;
        cfg.storage.global_max_bytes = "2 MiB".into();
        cfg.signals.metrics.max_bytes = "512 KiB".into();
        let mgr = StreamManager::open(&cfg, None).expect("open manager");
        let now_ms = now_epoch_ms();
        let k = now_ms / METRIC_INTERVAL_MS;
        let ts_ns = k * METRIC_INTERVAL_MS * 1_000_000 + 5_000_000_000;

        // Fill max_streams=1 so subsequent redacted service routes to `_other`.
        let d_base = Arc::new(Definition::service("base-svc"));
        assert_eq!(
            mgr.ingest_logs(vec![(
                Arc::clone(&d_base),
                LogRecord {
                    received_unix_nano: ts_ns,
                    body: Some(Value::String("keep-me".into())),
                    ..LogRecord::default()
                },
            )])
            .accepted,
            1
        );

        // R8#6: overflowed redacted log record that fits bare but exceeds max_record_bytes once
        // `vela_service_id` is attached must be rejected BEFORE reservation/eviction.
        let max_rec = WriterOptions::default().max_record_bytes;
        let d_redacted = Arc::new(Definition::service("https://u:pw@overflow.example/v1"));
        let mut probe = LogRecord {
            received_unix_nano: ts_ns,
            body: Some(Value::String(String::new())),
            ..LogRecord::default()
        };
        let bare_overhead = serde_json::to_vec(&probe).unwrap().len();
        probe.body = Some(Value::String(
            "a".repeat(max_rec.saturating_sub(bare_overhead) - 10),
        ));
        assert!(serde_json::to_vec(&probe).unwrap().len() <= max_rec);
        let rej_out = mgr.ingest_logs(vec![(Arc::clone(&d_redacted), probe)]);
        assert_eq!(rej_out.accepted, 0);
        assert_eq!(rej_out.rejected, 1);

        // R8#12: overflow-only metric rejection (empty points & empty decode_rejects) persists
        // `metrics_loss.json` so existing Complete intervals read back as Partial.
        let pt = OtlpMetricPoint {
            service: Arc::from("svc-m"),
            stream_fingerprint: Arc::from("fp1"),
            stream_identity: Arc::default(),
            name: Arc::from("req"),
            unit: Arc::from("1"),
            attributes: vela_otlp::Attributes::default(),
            start_time_unix_nano: k * METRIC_INTERVAL_MS * 1_000_000,
            has_explicit_time: true,
            flags: 0,
            received_unix_nano: 0,
            time_unix_nano: ts_ns,
            data: OtlpMetricData::Gauge(Number::int(1)),
        };
        assert_eq!(mgr.legacy_ingest_metrics(vec![pt]).accepted, 1);
        let ov = mgr.legacy_ingest_metrics_with_rejects_full(Vec::new(), Vec::new(), true);
        assert_eq!(ov.storage_failed, 0);
        let mrep = vela_fs::read_metrics(
            &dir,
            &vela_fs::MetricsQuery {
                from_ms: k * METRIC_INTERVAL_MS,
                to_ms: (k + 1) * METRIC_INTERVAL_MS,
                ..vela_fs::MetricsQuery::default()
            },
        )
        .expect("read metrics");
        assert_eq!(mrep.intervals_incomplete.len(), 1);
        assert_eq!(mrep.intervals_incomplete[0].status, IntervalStatus::Partial);

        // R8#9: invalid/corrupt metric interval file must NOT be deleted by age/size/global retention.
        let em_dir = dir.join("metrics").join("otlp-svc-m");
        let corrupt_path = em_dir.join(format!("{:020}.json", 1_u64));
        fs::write(
            &corrupt_path,
            br#"{"schema":"vela-metric-interval-v2","emitter":"wrong"}"#,
        )
        .unwrap();
        let _ = mgr.enforce_global_cap();
        assert!(
            corrupt_path.exists(),
            "corrupt interval must be preserved by retention"
        );

        // R8#15: decode-rejection-only for brand-new emitter must not create phantom emitter dir.
        let _ = mgr
            .legacy_ingest_metrics_with_rejects(Vec::new(), vec![(Arc::from("brand-new"), ts_ns)]);
        assert!(
            !dir.join("metrics").join("otlp-brand-new").exists(),
            "brand-new rejected emitter must not create phantom dir"
        );

        // R8#10: after close_writers, late log/trace requests must not evict retained files.
        mgr.close_writers();
        let before_files: Vec<_> = fs::read_dir(dir.join("logs").join("base-svc"))
            .unwrap()
            .flatten()
            .map(|e| e.file_name())
            .collect();
        let late = mgr.ingest_logs(vec![(
            Arc::clone(&d_base),
            LogRecord {
                received_unix_nano: ts_ns,
                body: Some(Value::String("after-close".into())),
                ..LogRecord::default()
            },
        )]);
        assert_eq!(late.accepted, 0);
        assert_eq!(late.storage_failed, 1);
        let after_files: Vec<_> = fs::read_dir(dir.join("logs").join("base-svc"))
            .unwrap()
            .flatten()
            .map(|e| e.file_name())
            .collect();
        assert_eq!(before_files, after_files);

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn round9_metric_loss_provisional_slots_corrupt_watermark_and_shutdown() {
        let dir = std::env::temp_dir().join(format!(
            "vela-store-r9-{}-{}",
            std::process::id(),
            now_epoch_ms()
        ));
        let _ = fs::remove_dir_all(&dir);
        let mut cfg = test_cfg(&dir);
        cfg.storage.max_streams = 1;
        cfg.storage.global_max_bytes = "512KiB".into();
        let mgr = StreamManager::open(&cfg, None).expect("open");

        let now_ms = now_epoch_ms();
        let cur_k = now_ms / METRIC_INTERVAL_MS;
        let ts_ns = cur_k * METRIC_INTERVAL_MS * 1_000_000 + 5_000_000;

        // R9#14 & R9#6: rejection-only request for a brand-new service must NOT consume a
        // `max_streams` slot and must record a conservative time-range loss marker that affects
        // future writes even if the service later overflows into `otlp-_other`.
        let rej_only =
            mgr.legacy_ingest_metrics_with_rejects(vec![], vec![(Arc::from("ghost-svc"), ts_ns)]);
        assert_eq!(rej_only.accepted, 0);
        assert_eq!(rej_only.storage_failed, 0);
        assert!(
            !dir.join("metrics").join("otlp-ghost-svc").exists(),
            "rejection-only request must not create emitter dir"
        );
        // Real service "real-a" can still claim the sole dedicated max_streams=1 slot.
        let ok_a = mgr.legacy_ingest_metrics(vec![OtlpMetricPoint {
            service: Arc::from("real-a"),
            stream_fingerprint: Arc::from(""),
            stream_identity: Arc::default(),
            name: Arc::from("cpu"),
            unit: Arc::from(""),
            attributes: vela_otlp::Attributes::default(),
            start_time_unix_nano: 0,
            has_explicit_time: true,
            flags: 0,
            received_unix_nano: 0,
            time_unix_nano: ts_ns,
            data: OtlpMetricData::Gauge(Number::int(1)),
        }]);
        assert_eq!(ok_a.accepted, 1);
        assert!(
            dir.join("metrics")
                .join("otlp-real-a")
                .join("job.json")
                .exists()
        );
        // Now "ghost-svc" overflows to `otlp-_other` and inherits Partial from the range marker!
        let ok_ghost = mgr.legacy_ingest_metrics(vec![OtlpMetricPoint {
            service: Arc::from("ghost-svc"),
            stream_fingerprint: Arc::from(""),
            stream_identity: Arc::default(),
            name: Arc::from("cpu"),
            unit: Arc::from(""),
            attributes: vela_otlp::Attributes::default(),
            start_time_unix_nano: 0,
            has_explicit_time: true,
            flags: 0,
            received_unix_nano: 0,
            time_unix_nano: ts_ns,
            data: OtlpMetricData::Gauge(Number::int(2)),
        }]);
        assert_eq!(ok_ghost.accepted, 1);
        let ghost_iv_bytes = fs::read(
            dir.join("metrics")
                .join("otlp-_other")
                .join(format!("{cur_k:020}.json")),
        )
        .expect("ghost overflow interval");
        let ghost_iv: IntervalFile = serde_json::from_slice(&ghost_iv_bytes).expect("parse iv");
        assert_eq!(
            ghost_iv.status,
            IntervalStatus::Partial,
            "conservative range loss marker must mark future otlp-_other interval Partial"
        );

        // R9#13: rejected log batch for a new service must release its provisional `max_streams` slot.
        let mut big_cfg = test_cfg(&dir.join("logs-slot"));
        big_cfg.storage.max_streams = 1;
        big_cfg.storage.global_max_bytes = "32KiB".into();
        let log_mgr = StreamManager::open(&big_cfg, None).expect("open log_mgr");
        let d_fail = Arc::new(Definition::service("svc-fail"));
        let fail_batch: Vec<_> = (0..10)
            .map(|_| {
                (
                    Arc::clone(&d_fail),
                    LogRecord {
                        received_unix_nano: ts_ns,
                        body: Some(Value::String("z".repeat(4_000))),
                        ..LogRecord::default()
                    },
                )
            })
            .collect();
        let fail_out = log_mgr.ingest_logs(fail_batch);
        assert_eq!(fail_out.accepted, 0);
        assert!(fail_out.storage_failed > 0 || fail_out.rejected > 0);
        let d_win = Arc::new(Definition::service("svc-win"));
        let win_out = log_mgr.ingest_logs(vec![(
            Arc::clone(&d_win),
            LogRecord {
                received_unix_nano: ts_ns,
                body: Some(Value::String("ok".into())),
                ..LogRecord::default()
            },
        )]);
        assert_eq!(win_out.accepted, 1);
        assert!(
            dir.join("logs-slot").join("logs").join("svc-win").exists(),
            "released provisional slot must allow svc-win to take dedicated stream"
        );

        // R9#10: corrupt `pruned_metrics.json` must fail closed (never silently overwritten and
        // marks fresh intervals Partial).
        let wm_path = dir.join("metrics").join(METRICS_PRUNED_FILE);
        fs::write(&wm_path, b"{corrupt-json").expect("corrupt watermark");
        assert!(
            mgr.read_metrics_pruned_watermark().is_err(),
            "corrupt watermark must return Err"
        );
        assert!(
            mgr.record_metrics_pruned_watermark(now_ms + 60_000)
                .is_err(),
            "corrupt watermark must refuse overwrite"
        );
        let prev_k = cur_k - 1;
        let prev_ts_ns = prev_k * METRIC_INTERVAL_MS * 1_000_000 + 5_000_000;
        let ok_prev = mgr.legacy_ingest_metrics(vec![OtlpMetricPoint {
            service: Arc::from("real-a"),
            stream_fingerprint: Arc::from(""),
            stream_identity: Arc::default(),
            name: Arc::from("cpu"),
            unit: Arc::from(""),
            attributes: vela_otlp::Attributes::default(),
            start_time_unix_nano: 0,
            has_explicit_time: true,
            flags: 0,
            received_unix_nano: 0,
            time_unix_nano: prev_ts_ns,
            data: OtlpMetricData::Gauge(Number::int(3)),
        }]);
        assert_eq!(ok_prev.accepted, 1);
        let prev_iv: IntervalFile = serde_json::from_slice(
            &fs::read(
                dir.join("metrics")
                    .join("otlp-real-a")
                    .join(format!("{prev_k:020}.json")),
            )
            .expect("prev iv"),
        )
        .expect("parse prev iv");
        assert_eq!(
            prev_iv.status,
            IntervalStatus::Partial,
            "unreadable pruned watermark must mark fresh interval Partial"
        );

        // R9#4 & R9#11: after close_writers, metric ingestion returns retryable_storage_failure.
        mgr.close_writers();
        let closed_out = mgr.legacy_ingest_metrics(vec![OtlpMetricPoint {
            service: Arc::from("real-a"),
            stream_fingerprint: Arc::from(""),
            stream_identity: Arc::default(),
            name: Arc::from("cpu"),
            unit: Arc::from(""),
            attributes: vela_otlp::Attributes::default(),
            start_time_unix_nano: 0,
            has_explicit_time: true,
            flags: 0,
            received_unix_nano: 0,
            time_unix_nano: ts_ns,
            data: OtlpMetricData::Gauge(Number::int(9)),
        }]);
        assert_eq!(closed_out.accepted, 0);
        assert!(closed_out.retryable_storage_failure);

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn round10_watermark_republish_empty_stream_and_uncommitted_emitter() {
        let dir = std::env::temp_dir().join(format!("vela-r10-store-mgr-{}", now_epoch_ms()));
        let _ = fs::remove_dir_all(&dir);

        // R10#16 & R11#15: pre-existing empty or `policy.json`-only stream directory on disk must
        // NOT consume a max_streams slot at startup.
        let stale_log = dir.join("logs").join("stale-empty");
        fs::create_dir_all(&stale_log).expect("empty stream dir");
        fs::write(stale_log.join("policy.json"), b"{}").expect("policy-only stream dir");
        // R12#13: torn first append (non-empty active file whose `.len` boundary is still 0) must
        // NOT claim a dedicated stream slot at startup.
        fs::write(
            stale_log.join("active-00000000000000000001.jsonl"),
            b"{\"uncommitted\":1}\n",
        )
        .expect("torn active");
        fs::write(
            stale_log.join("active-00000000000000000001.jsonl.len"),
            b"0\n",
        )
        .expect("zero len sidecar");
        // R11#14: pre-existing `job.json`-only metric emitter dir (no committed intervals) must
        // NOT consume a max_streams metric slot at startup.
        let stale_metric = dir.join("metrics").join("otlp-stale-job-only");
        fs::create_dir_all(&stale_metric).expect("job-only metric dir");
        vela_fs::ensure_otlp_job_record(&stale_metric, "otlp-stale-job-only", METRIC_INTERVAL_MS)
            .expect("write job-only");
        let mut cfg = test_cfg(&dir);
        cfg.storage.max_streams = 1;
        cfg.storage.global_max_bytes = "32MiB".into();
        let mgr = StreamManager::open(&cfg, None).expect("manager");

        let now_ms = now_epoch_ms();
        let ts_ns = now_ms * 1_000_000;
        let def_real = Arc::new(Definition::service("real-svc"));
        let log_out = mgr.ingest_logs(vec![(
            def_real,
            LogRecord {
                received_unix_nano: ts_ns,
                body: Some(Value::String("hello".into())),
                ..LogRecord::default()
            },
        )]);
        assert_eq!(log_out.accepted, 1);
        assert!(
            dir.join("logs").join("real-svc").exists(),
            "empty stream dir must not steal dedicated max_streams slot"
        );

        // R10#7: deleting or regressing pruned_metrics.json must NOT be short-circuited by
        // cached metrics_pruned_floor_ms; the watermark must be republished on disk.
        let wm_path = dir.join("metrics").join(METRICS_PRUNED_FILE);
        mgr.record_metrics_pruned_watermark(1_000_000)
            .expect("initial watermark");
        assert_eq!(
            mgr.read_metrics_pruned_watermark().unwrap(),
            Some(1_000_000)
        );
        fs::remove_file(&wm_path).expect("delete watermark");
        mgr.record_metrics_pruned_watermark(500_000)
            .expect("republish after deletion");
        assert_eq!(
            mgr.read_metrics_pruned_watermark().unwrap(),
            Some(1_000_000),
            "republished watermark must preserve cached floor"
        );

        // R10#14: an uncommitted metric emitter whose points are all rejected (e.g. exceeding
        // MAX_INTERVAL_FILE_BYTES) must NOT create job.json or claim a permanent slot.
        let mut huge_attrs = BTreeMap::new();
        huge_attrs.insert(
            "blob".to_string(),
            Value::String("x".repeat(MAX_INTERVAL_FILE_BYTES + 1024)),
        );
        let bad_out = mgr.legacy_ingest_metrics(vec![OtlpMetricPoint {
            service: Arc::from("ghost-svc"),
            stream_fingerprint: Arc::from(""),
            stream_identity: Arc::default(),
            name: Arc::from("bad_gauge"),
            unit: Arc::from(""),
            attributes: huge_attrs.into(),
            start_time_unix_nano: 0,
            has_explicit_time: true,
            flags: 0,
            received_unix_nano: 0,
            time_unix_nano: ts_ns,
            data: OtlpMetricData::Gauge(Number::int(1)),
        }]);
        assert_eq!(bad_out.accepted, 0);
        assert!(
            !dir.join("metrics")
                .join("otlp-ghost-svc")
                .join("job.json")
                .exists(),
            "zero-accepted uncommitted emitter must not write job.json"
        );
        let good_out = mgr.legacy_ingest_metrics(vec![OtlpMetricPoint {
            service: Arc::from("real-metric-svc"),
            stream_fingerprint: Arc::from(""),
            stream_identity: Arc::default(),
            name: Arc::from("ok_gauge"),
            unit: Arc::from(""),
            attributes: vela_otlp::Attributes::default(),
            start_time_unix_nano: 0,
            has_explicit_time: true,
            flags: 0,
            received_unix_nano: 0,
            time_unix_nano: ts_ns,
            data: OtlpMetricData::Gauge(Number::int(42)),
        }]);
        assert_eq!(good_out.accepted, 1);
        assert!(
            dir.join("metrics")
                .join("otlp-real-metric-svc")
                .join("job.json")
                .exists(),
            "real-metric-svc must claim the dedicated metric emitter slot"
        );

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn round13_restart_seeding_and_tentative_overflow_loss_no_deadlock() {
        let dir = std::env::temp_dir().join(format!("vela-r13-store-mgr-{}", now_epoch_ms()));
        let _ = fs::remove_dir_all(&dir);

        // R13#11: committed stream with dual-slot checksummed `.len` sidecar must still claim
        // its max_streams slot after StreamManager restarts, forcing a second service to `_other`.
        let mut cfg = test_cfg(&dir);
        cfg.storage.max_streams = 1;
        cfg.storage.global_max_bytes = "32MiB".into();
        let now_ms = now_epoch_ms();
        let ts_ns = now_ms * 1_000_000;
        {
            let mgr = StreamManager::open(&cfg, None).expect("initial manager");
            let out = mgr.ingest_logs(vec![(
                Arc::new(Definition::service("real-svc")),
                LogRecord {
                    received_unix_nano: ts_ns,
                    body: Some(Value::String("committed".into())),
                    ..LogRecord::default()
                },
            )]);
            assert_eq!(out.accepted, 1);
            assert!(dir.join("logs").join("real-svc").exists());
        }
        {
            let mgr = StreamManager::open(&cfg, None).expect("reopened manager");
            let out = mgr.ingest_logs(vec![(
                Arc::new(Definition::service("second-svc")),
                LogRecord {
                    received_unix_nano: ts_ns,
                    body: Some(Value::String("overflowed".into())),
                    ..LogRecord::default()
                },
            )]);
            assert_eq!(out.accepted, 1);
            assert!(
                !dir.join("logs").join("second-svc").exists(),
                "second-svc must overflow to _other because real-svc's dual-slot .len sidecar is committed"
            );
            assert!(
                dir.join("logs").join("_other").exists(),
                "_other stream must receive overflowed second-svc logs"
            );

            // R13#1: tentative overflow metric bucket with both an accepted point and a rejected
            // point while a provisional emitter holds the sole max_streams slot must record the
            // metric loss ledger entry without deadlocking on metrics_state.
            let mut huge_attrs = BTreeMap::new();
            huge_attrs.insert(
                "blob".to_string(),
                Value::String("x".repeat(MAX_INTERVAL_FILE_BYTES + 1024)),
            );
            let m_out = mgr.legacy_ingest_metrics(vec![
                OtlpMetricPoint {
                    service: Arc::from("provisional-svc"),
                    stream_fingerprint: Arc::from(""),
                    stream_identity: Arc::default(),
                    name: Arc::from("ok_gauge"),
                    unit: Arc::from(""),
                    attributes: vela_otlp::Attributes::default(),
                    start_time_unix_nano: 0,
                    has_explicit_time: true,
                    flags: 0,
                    received_unix_nano: 0,
                    time_unix_nano: ts_ns,
                    data: OtlpMetricData::Gauge(Number::int(1)),
                },
                OtlpMetricPoint {
                    service: Arc::from("overflow-svc"),
                    stream_fingerprint: Arc::from(""),
                    stream_identity: Arc::default(),
                    name: Arc::from("ok_overflow_gauge"),
                    unit: Arc::from(""),
                    attributes: vela_otlp::Attributes::default(),
                    start_time_unix_nano: 0,
                    has_explicit_time: true,
                    flags: 0,
                    received_unix_nano: 0,
                    time_unix_nano: ts_ns,
                    data: OtlpMetricData::Gauge(Number::int(2)),
                },
                OtlpMetricPoint {
                    service: Arc::from("overflow-svc"),
                    stream_fingerprint: Arc::from(""),
                    stream_identity: Arc::default(),
                    name: Arc::from("oversized_overflow_gauge"),
                    unit: Arc::from(""),
                    attributes: huge_attrs.into(),
                    start_time_unix_nano: 0,
                    has_explicit_time: true,
                    flags: 0,
                    received_unix_nano: 0,
                    time_unix_nano: ts_ns,
                    data: OtlpMetricData::Gauge(Number::int(3)),
                },
            ]);
            assert_eq!(m_out.accepted, 2);
            assert_eq!(m_out.rejected, 1);
            assert_eq!(m_out.storage_failed, 0);
        }

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn round14_legacy_exclusion_infeasible_no_evict_and_invalid_number_rejection() {
        let dir = std::env::temp_dir().join(format!("vela-sm-r14-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();

        // R14#4: pre-existing legacy 0.1 stream dir (`active.jsonl` + legacy `seg-*-*.meta.json`)
        // must never have `owner.lock` created or segments evicted by global eviction.
        let legacy_dir = dir.join("logs").join("legacy-svc");
        fs::create_dir_all(&legacy_dir).unwrap();
        let legacy_file = legacy_dir.join("active.jsonl");
        fs::write(&legacy_file, vec![b'x'; 2048]).unwrap();

        let cfg = VelaConfig {
            limits: crate::limits::LimitsConfig::default(),
            compute: vela_compute::ComputeConfig::default(),
            query_api: None,
            artifacts_api: None,
            artifacts: None,
            assertions_api: None,
            pins_api: None,
            assertions: None,
            hub: None,
            relay: None,
            machine: "node-r14".into(),
            storage: crate::config::StorageConfig {
                data_dir: dir.clone(),
                global_max_bytes: "24 KiB".into(),
                max_streams: 16,
                max_pin_ttl: "30d".into(),
                max_pinned_bytes: None,
                reader_group: None,
            },
            signals: crate::config::SignalsConfig {
                logs: crate::config::LogsSignalConfig {
                    segment_bytes: "4 KiB".into(),
                    max_bytes_per_stream: "16 KiB".into(),
                    ..crate::config::LogsSignalConfig::default()
                },
                ..crate::config::SignalsConfig::default()
            },
            server: crate::config::ServerConfig::default(),
            remote: crate::config::RemoteConfig::default(),
        };
        let mgr = StreamManager::open(&cfg, None).expect("manager");

        // R14#35: invalid empty / NaN Number on Gauge and Sum is rejected at admission.
        let now_ns = now_epoch_ms().saturating_mul(1_000_000);
        let bad_num_out = mgr.legacy_ingest_metrics(vec![
            OtlpMetricPoint {
                service: Arc::from("num-svc"),
                stream_fingerprint: Arc::from(""),
                stream_identity: Arc::default(),
                name: Arc::from("bad_nan_gauge"),
                unit: Arc::from(""),
                attributes: vela_otlp::Attributes::default(),
                start_time_unix_nano: 0,
                has_explicit_time: true,
                flags: 0,
                received_unix_nano: 0,
                time_unix_nano: now_ns,
                data: OtlpMetricData::Gauge(Number {
                    as_int: None,
                    as_double: Some(f64::NAN),
                }),
            },
            OtlpMetricPoint {
                service: Arc::from("num-svc"),
                stream_fingerprint: Arc::from(""),
                stream_identity: Arc::default(),
                name: Arc::from("bad_both_sum"),
                unit: Arc::from(""),
                attributes: vela_otlp::Attributes::default(),
                start_time_unix_nano: 0,
                has_explicit_time: true,
                flags: 0,
                received_unix_nano: 0,
                time_unix_nano: now_ns,
                data: OtlpMetricData::Sum {
                    value: Number {
                        as_int: Some(1),
                        as_double: Some(1.0),
                    },
                    temporality: AggregationTemporality::Delta,
                    is_monotonic: true,
                },
            },
        ]);
        assert_eq!(bad_num_out.accepted, 0);
        assert_eq!(bad_num_out.rejected, 2);

        // R14#2: locked destination stream on slow path must NOT evict another stream's history.
        let def_hist = Arc::new(Definition::service("hist-svc"));
        for i in 0..8 {
            let r = LogRecord {
                received_unix_nano: now_ns + i * 1_000_000,
                body: Some(serde_json::Value::String(format!(
                    "hist-{i}-{}",
                    "a".repeat(256)
                ))),
                ..LogRecord::default()
            };
            let _ = mgr.ingest_logs(vec![(Arc::clone(&def_hist), r)]);
        }
        let hist_before = vela_fs::query_dir_report(
            dir.join("logs").join("hist-svc"),
            &vela_core::QuerySpec::default(),
        )
        .expect("query hist before")
        .records
        .len();
        assert!(hist_before >= 1);

        let locked_dir = dir.join("logs").join("locked-svc");
        fs::create_dir_all(&locked_dir).unwrap();
        let ext_lock = try_lock_stream_dir(&locked_dir).expect("external owner lock");
        let def_locked = Arc::new(Definition::service("locked-svc"));
        let big_rec = LogRecord {
            received_unix_nano: now_ns + 10_000_000,
            body: Some(serde_json::Value::String("b".repeat(18_000))),
            ..LogRecord::default()
        };
        let locked_out = mgr.ingest_logs(vec![(def_locked, big_rec)]);
        assert_eq!(locked_out.accepted, 0);
        assert_eq!(locked_out.storage_failed, 1);
        drop(ext_lock);

        let hist_after = vela_fs::query_dir_report(
            dir.join("logs").join("hist-svc"),
            &vela_core::QuerySpec::default(),
        )
        .expect("query hist after")
        .records
        .len();
        assert_eq!(
            hist_after, hist_before,
            "locked destination must not evict sibling history"
        );
        assert!(
            legacy_file.exists(),
            "legacy 0.1 file must remain untouched"
        );
        assert!(
            !legacy_dir.join("owner.lock").exists(),
            "legacy 0.1 dir must never get owner.lock"
        );

        drop(mgr);
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn round15_histogram_ingest_crash_debris_and_gauge_replay_safety() {
        let dir = std::env::temp_dir().join(format!(
            "vela-sm-r15-{}",
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(dir.join("metrics/otlp-svc")).unwrap();
        fs::create_dir_all(dir.join("logs/svc")).unwrap();

        // R15#15 + R16#26: leftover Vela crash-debris temp files and orphan sidecars are reaped
        // at startup while unrelated third-party `.tmp` files are preserved.
        let m_tmp = dir.join("metrics/otlp-svc/.00000000000000000001.json.0123456789abcdef.tmp");
        let l_tmp = dir.join("logs/svc/.policy.json.0123456789abcdef.tmp");
        let foreign_tmp = dir.join("logs/svc/user-backup.tmp");
        fs::write(&foreign_tmp, b"keep-me").unwrap();
        let orphan_len = dir.join("logs/svc/active-00000000000000000099.jsonl.len");
        let orphan_idx_unpruned = dir.join("logs/svc/seg-00000000000000000099.idx.json");
        let covered_active = dir.join("logs/svc/active-00000000000000000098.jsonl");
        let orphan_idx_covered = dir.join("logs/svc/seg-00000000000000000098.idx.json");
        let wm_tmp = dir.join("metrics/.pruned_metrics.json.0123456789abcdef.tmp");
        fs::write(&m_tmp, b"junk").unwrap();
        fs::write(&wm_tmp, b"junk").unwrap();
        fs::write(&l_tmp, b"junk").unwrap();
        fs::write(&orphan_len, b"12\n").unwrap();
        fs::write(&orphan_idx_unpruned, b"{}").unwrap();
        fs::write(&covered_active, b"").unwrap();
        fs::write(&orphan_idx_covered, b"{}").unwrap();

        let mut cfg = test_cfg(&dir);
        cfg.storage.global_max_bytes = "4 MiB".into();
        let mgr = StreamManager::open(&cfg, None).expect("open manager");
        assert!(
            !m_tmp.exists(),
            "metric tmp debris should be reaped at startup"
        );
        assert!(
            !wm_tmp.exists(),
            "pruned_metrics.json tmp debris should be reaped at startup (R17#23)"
        );
        assert!(
            !l_tmp.exists(),
            "log tmp debris should be reaped at startup"
        );
        assert!(
            !orphan_len.exists(),
            "orphan .len sidecar should be reaped at startup"
        );
        assert!(
            orphan_idx_unpruned.exists(),
            "unpruned orphan .idx.json without active copy must be preserved to report missing payload (R17#15)"
        );
        assert!(
            !orphan_idx_covered.exists(),
            "orphan .idx.json covered by surviving active copy should be reaped"
        );
        assert!(
            foreign_tmp.exists(),
            "unrelated third-party .tmp file must NOT be deleted by startup debris reaping"
        );

        // R15#39: explicit-bucket Histogram ingest merges cleanly and is readable offline via read_metrics.
        let now_ms = now_epoch_ms();
        let ts_ns = now_ms.saturating_mul(1_000_000);
        let h1 = vela_core::ExplicitHistogram {
            bounds: vec![10.0, 50.0],
            bucket_counts: vec![1, 2, 0],
            count: 3,
            sum: Some(65.0),
            min: Some(5.0),
            max: Some(40.0),
        };
        let h2 = vela_core::ExplicitHistogram {
            bounds: vec![10.0, 50.0],
            bucket_counts: vec![0, 1, 1],
            count: 2,
            sum: Some(85.0),
            min: Some(25.0),
            max: Some(60.0),
        };
        let out = mgr.legacy_ingest_metrics(vec![
            OtlpMetricPoint {
                service: Arc::from("hist-app"),
                stream_fingerprint: Arc::from(""),
                stream_identity: Arc::default(),
                name: Arc::from("http_latency_ms"),
                unit: Arc::from("ms"),
                attributes: vela_otlp::Attributes::default(),
                start_time_unix_nano: ts_ns.saturating_sub(1_000_000),
                has_explicit_time: true,
                flags: 0,
                received_unix_nano: 0,
                time_unix_nano: ts_ns,
                data: OtlpMetricData::Histogram {
                    histogram: h1,
                    temporality: AggregationTemporality::Delta,
                },
            },
            OtlpMetricPoint {
                service: Arc::from("hist-app"),
                stream_fingerprint: Arc::from(""),
                stream_identity: Arc::default(),
                name: Arc::from("http_latency_ms"),
                unit: Arc::from("ms"),
                attributes: vela_otlp::Attributes::default(),
                start_time_unix_nano: ts_ns.saturating_sub(500_000),
                has_explicit_time: true,
                flags: 0,
                received_unix_nano: 0,
                time_unix_nano: ts_ns + 1_000,
                data: OtlpMetricData::Histogram {
                    histogram: h2,
                    temporality: AggregationTemporality::Delta,
                },
            },
        ]);
        assert_eq!(out.accepted, 2);
        assert_eq!(out.rejected, 0);
        assert_eq!(out.storage_failed, 0);

        let read_out = vela_fs::read_metrics(
            &dir,
            &vela_fs::MetricsQuery {
                emitter: Some("otlp-hist-app".into()),
                names: vec!["http_latency_ms".into()],
                from_ms: now_ms.saturating_sub(120_000),
                to_ms: now_ms.saturating_add(120_000),
                combine_emitters: false,
            },
        )
        .expect("read_metrics histogram");
        assert_eq!(read_out.series.len(), 1);
        assert_eq!(read_out.series[0].kind, "histogram");
        let hs = read_out.series[0]
            .histogram
            .as_ref()
            .expect("histogram summary");
        assert_eq!(hs.count, 5);
        assert!((hs.sum.expect("sum") - 150.0).abs() < 1e-6);
        assert!((hs.min.expect("min") - 5.0).abs() < 1e-6);
        assert!((hs.max.expect("max") - 60.0).abs() < 1e-6);
        assert!(hs.relative_error.is_none());

        // R15#31 & R15#32: Gauge-only commit in bucket 0 followed by pre-commit failure in bucket 1
        // stays retryable (503) AND counts unvisited bucket 2 in storage_failed.
        let b1_dir = dir.join("metrics/otlp-gauge-b1");
        fs::create_dir_all(&b1_dir).unwrap();
        let b1_lock = vela_fs::lock_metrics_emitter(&b1_dir).expect("external lock on b1");
        let gauge_out = mgr.legacy_ingest_metrics(vec![
            OtlpMetricPoint {
                service: Arc::from("gauge-b0"),
                stream_fingerprint: Arc::from(""),
                stream_identity: Arc::default(),
                name: Arc::from("cpu_pct"),
                unit: Arc::from("%"),
                attributes: vela_otlp::Attributes::default(),
                start_time_unix_nano: 0,
                has_explicit_time: true,
                flags: 0,
                received_unix_nano: 0,
                time_unix_nano: ts_ns,
                data: OtlpMetricData::Gauge(Number::int(42)),
            },
            OtlpMetricPoint {
                service: Arc::from("gauge-b1"),
                stream_fingerprint: Arc::from(""),
                stream_identity: Arc::default(),
                name: Arc::from("cpu_pct"),
                unit: Arc::from("%"),
                attributes: vela_otlp::Attributes::default(),
                start_time_unix_nano: 0,
                has_explicit_time: true,
                flags: 0,
                received_unix_nano: 0,
                time_unix_nano: ts_ns,
                data: OtlpMetricData::Gauge(Number::int(43)),
            },
            OtlpMetricPoint {
                service: Arc::from("gauge-b2"),
                stream_fingerprint: Arc::from(""),
                stream_identity: Arc::default(),
                name: Arc::from("cpu_pct"),
                unit: Arc::from("%"),
                attributes: vela_otlp::Attributes::default(),
                start_time_unix_nano: 0,
                has_explicit_time: true,
                flags: 0,
                received_unix_nano: 0,
                time_unix_nano: ts_ns,
                data: OtlpMetricData::Gauge(Number::int(44)),
            },
        ]);
        drop(b1_lock);
        assert_eq!(gauge_out.accepted, 1, "bucket 0 gauge commits");
        assert!(
            gauge_out.retryable_storage_failure && !gauge_out.nonretryable_storage_failure,
            "gauge-only commit followed by pre-commit lock failure must remain retryable"
        );
        assert_eq!(
            gauge_out.storage_failed, 2,
            "both failed bucket 1 and unvisited bucket 2 must be accounted in storage_failed"
        );

        drop(mgr);
        let _ = fs::remove_dir_all(&dir);
    }
    #[test]
    fn round16_gauge_equal_ts_commutativity_corrupt_otlp_job_and_dormant_zst_reconcile() {
        // R16#6: equal-timestamp gauge merge is commutative and idempotent across replays.
        let make_dp = |v: i64| DataPoint {
            name: "g".into(),
            attributes: serde_json::Map::new(),
            stream_meta: serde_json::Map::new(),
            start_time_unix_nano: 0,
            time_unix_nano: 1_700_000_000_000_000_000,
            value: PointValue::Gauge(Number::int(v)),
        };
        let key: SeriesMergeKey = ("g".into(), "gauge", String::new(), String::new(), 0);
        let mut m1 = BTreeMap::new();
        merge_data_point(&mut m1, key.clone(), make_dp(10)).unwrap();
        merge_data_point(&mut m1, key.clone(), make_dp(25)).unwrap();
        // Replay older value 10 at the same timestamp must NOT clobber 25.
        merge_data_point(&mut m1, key.clone(), make_dp(10)).unwrap();

        let mut m2 = BTreeMap::new();
        merge_data_point(&mut m2, key.clone(), make_dp(25)).unwrap();
        merge_data_point(&mut m2, key.clone(), make_dp(10)).unwrap();
        assert_eq!(m1.get(&key).unwrap().value, m2.get(&key).unwrap().value);

        // R16#20: corrupt job.json in an otlp-* dir containing intervals marks listing incomplete.
        let dir = std::env::temp_dir().join(format!(
            "vela-sm-r16-{}",
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let _ = fs::remove_dir_all(&dir);
        let mroot = dir.join("metrics");
        let bad_em = mroot.join("otlp-broken");
        fs::create_dir_all(&bad_em).unwrap();
        fs::write(bad_em.join("job.json"), b"{not-json").unwrap();
        fs::write(bad_em.join("00000000000000000001.json"), b"{}").unwrap();
        let (entries, complete) = list_otlp_metric_interval_files_checked(&mroot);
        assert!(
            !complete,
            "corrupt job.json with intervals must fail closed"
        );
        assert_eq!(entries.len(), 1);
        assert!(
            !entries[0].evictable,
            "uncertain interval must not be evictable"
        );

        // R16#26 + R17#3: reconcile_dormant_indexless_segments deletes indexless .zst ONLY when
        // byte-for-byte equivalent to active (or durably covered by pruned.json); non-equivalent
        // and sole indexless .zst copies are preserved.
        let sdir = dir.join("logs/dormant");
        {
            let mut st = vela_fs::LogFsStore::open(&sdir, None).expect("open store");
            let row = vela_core::LogRecord {
                time_unix_nano: Some(1_700_000_000_000_000_000),
                received_unix_nano: 1_700_000_000_000_000_000,
                body: Some(serde_json::json!("ok")),
                ..Default::default()
            };
            let def = Arc::new(vela_core::Definition::service("dormant"));
            st.write(&row, Some(&def)).unwrap();
            vela_core::LocalSink::flush(&mut st).unwrap();
            let raw_copy = fs::read(sdir.join("active-00000000000000000001.jsonl")).unwrap();
            st.rotate_now(1_700_000_000_000).unwrap();
            drop(st);
            fs::remove_file(sdir.join("seg-00000000000000000001.idx.json")).unwrap();
            fs_security::atomic_write_private(
                &sdir.join("active-00000000000000000001.jsonl"),
                &raw_copy,
            )
            .unwrap();
            fs_security::atomic_write_private(
                &sdir.join("seg-00000000000000000002.jsonl.zst"),
                b"sole",
            )
            .unwrap();
            fs_security::atomic_write_private(
                &sdir.join("active-00000000000000000003.jsonl"),
                &raw_copy,
            )
            .unwrap();
            fs_security::atomic_write_private(
                &sdir.join("seg-00000000000000000003.jsonl.zst"),
                b"mismatch",
            )
            .unwrap();
        }
        let lock = vela_fs::try_lock_stream_dir(&sdir).expect("lock");
        assert!(reconcile_dormant_indexless_segments(&sdir, &lock));
        assert!(!sdir.join("seg-00000000000000000001.jsonl.zst").exists());
        assert!(sdir.join("seg-00000000000000000002.jsonl.zst").exists());
        assert!(sdir.join("seg-00000000000000000003.jsonl.zst").exists());
        drop(lock);
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn round17_rollback_preserves_external_lock_and_lowered_cap_reclaims() {
        let dir = std::env::temp_dir().join(format!(
            "vela-sm-r17-{}",
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let _ = fs::remove_dir_all(&dir);

        // R17#1: external writer holding owner.lock in an uncommitted stream dir must NOT have
        // its lock file unlinked when daemon ingest fails to open that stream.
        let ext_dir = dir.join("logs/extsvc");
        fs_security::ensure_private_dir(&ext_dir).unwrap();
        let ext_lock_path = ext_dir.join("owner.lock");
        let ext_lock = vela_fs::try_lock_stream_dir(&ext_dir).expect("external lock");
        let cfg = test_cfg(&dir);
        let mgr = StreamManager::open(&cfg, None).expect("open mgr");
        let def = Arc::new(vela_core::Definition::service("extsvc"));
        let rec = LogRecord {
            received_unix_nano: now_epoch_ms().saturating_mul(1_000_000),
            body: Some(serde_json::json!("hello")),
            ..Default::default()
        };
        let out = mgr.ingest_logs(vec![(def, rec)]);
        assert_eq!(out.accepted, 0);
        assert!(
            ext_lock_path.exists(),
            "rollback must NOT unlink external writer's live owner.lock"
        );
        drop(mgr);
        drop(ext_lock);

        // R17#9: reopening an existing logs-only store under a lowered global_max_bytes cap
        // must still be able to advance pruned.json and reclaim segments below the new cap.
        let dir2 = dir.join("lowered");
        let seg_dir = dir2.join("logs/bigsvc");
        {
            let pol = Policy {
                segment_bytes: 4096,
                max_bytes: 1024 * 1024,
                ..Policy::default()
            };
            let mut st = vela_fs::LogFsStore::open(&seg_dir, Some(pol)).expect("open st");
            let def = Arc::new(vela_core::Definition::service("bigsvc"));
            let base_ms = now_epoch_ms().saturating_sub(120_000);
            for g in 0..6_u64 {
                for i in 0..20_u64 {
                    let ts_ns = (base_ms + g * 10_000 + i).saturating_mul(1_000_000);
                    let r = LogRecord {
                        time_unix_nano: Some(ts_ns),
                        received_unix_nano: ts_ns,
                        body: Some(serde_json::json!(format!(
                            "payload-{g}-{i}-{}",
                            "a".repeat(256)
                        ))),
                        ..Default::default()
                    };
                    st.write(&r, Some(&def)).unwrap();
                }
                st.rotate_now(base_ms + g * 10_000).unwrap();
            }
        }
        let before = dir_bytes(&dir2).unwrap();
        let mut cfg2 = test_cfg(&dir2);
        // Set cap strictly below current disk usage so store starts over quota with no pruned.json.
        cfg2.storage.global_max_bytes = format!("{} B", (before / 2).max(2048));
        let mgr2 = StreamManager::open(&cfg2, None).expect("open lowered cap mgr");
        let _ = mgr2.enforce_global_cap();
        let after = dir_bytes(&dir2).unwrap();
        assert!(
            after < before,
            "reclamation under lowered global_max_bytes must free bytes (before={before}, after={after})"
        );
        drop(mgr2);
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn lowered_max_streams_withholds_receipts_for_streams_outside_proof_set() {
        let dir = std::env::temp_dir().join(format!(
            "vela-lowered-max-streams-{}-{}",
            std::process::id(),
            now_epoch_ms()
        ));
        let _ = fs::remove_dir_all(&dir);

        // Phase 1: seed 3 dedicated streams (`alpha`, `beta`, `gamma`) with max_streams = 3.
        let mut cfg = test_cfg(&dir);
        cfg.storage.max_streams = 3;
        {
            let mgr = StreamManager::open(&cfg, None).expect("open phase 1");
            for svc in ["alpha", "beta", "gamma"] {
                let def = Arc::new(Definition::service(svc));
                let rec = LogRecord {
                    body: Some(serde_json::json!(format!("seed-{svc}"))),
                    ..Default::default()
                };
                let out = mgr.ingest_logs(vec![(def, rec)]);
                assert_eq!(out.accepted, 1);
                assert!(out.log_position.is_some());
            }
            mgr.sync_all_logs().unwrap();
            mgr.flush_all();
            mgr.close_writers();
        }

        // Phase 2: restart with lowered `max_streams = 2`. Only the deterministic first 2 streams
        // (`alpha`, `beta`) may receive `Vela-Log-Position` receipts; `gamma` MUST have its
        // receipt withheld so no stream ever receives a receipt omitted from `/stats` (#5).
        cfg.storage.max_streams = 2;
        let mgr2 = StreamManager::open(&cfg, None).expect("open phase 2");
        let ingest_one = |svc: &str| {
            let def = Arc::new(Definition::service(svc));
            let rec = LogRecord {
                body: Some(serde_json::json!(format!("phase2-{svc}"))),
                ..Default::default()
            };
            mgr2.ingest_logs(vec![(def, rec)])
        };

        let out_gamma = ingest_one("gamma");
        assert_eq!(out_gamma.accepted, 1);
        assert!(
            out_gamma.log_position.is_none(),
            "stream outside bounded max_streams proof set must withhold Vela-Log-Position receipt"
        );
        let out_alpha = ingest_one("alpha");
        let out_beta = ingest_one("beta");
        let pos_alpha = out_alpha
            .log_position
            .expect("alpha inside bounded proof set gets receipt");
        let pos_beta = out_beta
            .log_position
            .expect("beta inside bounded proof set gets receipt");
        mgr2.sync_all_logs().unwrap();

        let snap = mgr2.synced_through_snapshot();
        let stats = mgr2.stats();
        assert_eq!(snap.len(), 2);
        assert_eq!(stats.storage.synced_through.len(), 2);
        assert!(snap.iter().any(|w| w.covers(&pos_alpha)));
        assert!(snap.iter().any(|w| w.covers(&pos_beta)));
        assert!(
            snap.iter().all(|w| w.stream != "gamma"),
            "gamma must not appear/disappear inconsistently in synced_through"
        );
        assert!(
            stats
                .storage
                .synced_through
                .iter()
                .all(|w| w.stream != "gamma")
        );

        mgr2.close_writers();
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn stream_sync_position_validates_deserialization_and_covers() {
        let valid_epoch = "0123456789abcdef0123456789abcdef";

        // 1. JSON deserialization rejects every schema violation and unknown fields (#13).
        let invalid_jsons = [
            format!(
                r#"{{"stream":"_other","epoch":"{valid_epoch}","generation":1,"end_byte":64}}"#
            ),
            format!(r#"{{"stream":"","epoch":"{valid_epoch}","generation":1,"end_byte":64}}"#),
            r#"{"stream":"journal","epoch":"short","generation":1,"end_byte":64}"#.to_owned(),
            r#"{"stream":"journal","epoch":"NOTHEX0123456789abcdef0123456789","generation":1,"end_byte":64}"#.to_owned(),
            format!(
                r#"{{"stream":"journal","epoch":"{valid_epoch}","generation":0,"end_byte":64}}"#
            ),
            format!(
                r#"{{"stream":"journal","epoch":"{valid_epoch}","generation":1,"end_byte":0}}"#
            ),
            format!(
                r#"{{"stream":"journal","epoch":"{valid_epoch}","generation":1,"end_byte":64,"extra":true}}"#
            ),
        ];
        for raw in &invalid_jsons {
            assert!(
                serde_json::from_str::<StreamSyncPosition>(raw).is_err(),
                "invalid StreamSyncPosition JSON must fail deserialization: {raw}"
            );
        }

        // 2. Manually constructed invalid StreamSyncPosition never satisfies `covers()` (#13).
        let bad_cases = [
            StreamSyncPosition {
                stream: "_other".into(),
                epoch: valid_epoch.into(),
                generation: 1,
                end_byte: 64,
            },
            StreamSyncPosition {
                stream: "journal".into(),
                epoch: "bad-epoch".into(),
                generation: 1,
                end_byte: 64,
            },
            StreamSyncPosition {
                stream: "journal".into(),
                epoch: valid_epoch.into(),
                generation: 0,
                end_byte: 64,
            },
            StreamSyncPosition {
                stream: "journal".into(),
                epoch: valid_epoch.into(),
                generation: 1,
                end_byte: 0,
            },
        ];
        for bad in &bad_cases {
            assert!(bad.validate().is_err());
            assert!(
                !bad.covers(bad),
                "invalid position {bad:?} must never cover even itself"
            );
        }
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn reader_group_audit_and_startup_reap_private_crash_remnants() {
        use std::ffi::CStr;
        use std::os::unix::fs::PermissionsExt;

        let gid = unsafe { libc::getegid() };
        let mut grp: libc::group = unsafe { std::mem::zeroed() };
        let mut buf = vec![0u8; 4096];
        let mut res: *mut libc::group = std::ptr::null_mut();
        assert_eq!(
            unsafe {
                libc::getgrgid_r(
                    gid,
                    &raw mut grp,
                    buf.as_mut_ptr().cast::<libc::c_char>(),
                    buf.len(),
                    &raw mut res,
                )
            },
            0
        );
        assert!(!res.is_null());
        let group_name = unsafe { CStr::from_ptr(grp.gr_name) }
            .to_str()
            .unwrap()
            .to_owned();

        let dir = std::env::temp_dir().join(format!(
            "vela-reader-crash-remnants-{}-{}",
            std::process::id(),
            now_epoch_ms()
        ));
        let _ = fs::remove_dir_all(&dir);
        let access = EvidenceAccess::ReaderGroup(gid);
        fs_security::ensure_dir_with_access(&dir, access).unwrap();
        for sub in ["logs", "traces", "metrics"] {
            fs_security::ensure_dir_with_access(&dir.join(sub), access).unwrap();
        }

        // Simulate private 0600 crash remnants from atomic compute writes and preflight probes (#3/#9).
        let remnants = [
            dir.join(".compute.checkpoint.0123456789abcdef.tmp"),
            dir.join(".compute.decisions.fedcba9876543210.tmp"),
            dir.join(".vela-preflight-probe-4242-7.tmp"),
        ];
        for p in &remnants {
            fs_security::atomic_write_private(p, b"remnant\n").unwrap();
        }

        // Read-only audit accepts those exact private 0600 crash remnants...
        fs_security::audit_existing_tree_read_only(&dir, access)
            .expect("private compute/probe crash remnants must pass reader_group audit");

        // ...while rejecting an unknown 0600 file!
        let unknown_tmp = dir.join(".rogue-other.0123456789abcdef.tmp");
        fs_security::atomic_write_private(&unknown_tmp, b"rogue\n").unwrap();
        assert!(
            fs_security::audit_existing_tree_read_only(&dir, access).is_err(),
            "unknown 0600 temp file must still fail reader_group audit"
        );
        fs::remove_file(&unknown_tmp).unwrap();

        // Startup under reader_group succeeds and cleans all 3 private crash remnants under lock.
        let mut cfg = test_cfg(&dir);
        cfg.storage.reader_group = Some(group_name);
        let mgr = StreamManager::open(&cfg, None)
            .expect("startup with reader_group succeeds despite private crash remnants");
        for p in &remnants {
            assert!(
                !p.exists(),
                "startup crash-debris reap must remove private remnant `{}`",
                p.display()
            );
        }
        // Keep a private compute.checkpoint at 0600 and ensure restart still passes audit.
        let cp = dir.join("compute.checkpoint");
        fs_security::atomic_write_private(&cp, b"{}\n").unwrap();
        fs::set_permissions(&cp, fs::Permissions::from_mode(0o600)).unwrap();
        fs_security::audit_existing_tree_read_only(&dir, access).unwrap();

        mgr.close_writers();
        let _ = fs::remove_dir_all(&dir);
    }
}
