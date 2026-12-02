//! Non-blocking writer for applications: the caller only serializes and enqueues.
//!
//! A writer thread appends queued records at least every `flush_interval` (no
//! `fsync` on that path); a background thread compresses finished files and
//! applies retention at low impact. If the queue is full, records are dropped and
//! counted — logging never slows the application.

use crate::store::{
    DefCharge, DefRef, Pending, StreamCore, compress_with_delta_budgeted,
    evict_segment_if_oldest_with_delta, oldest_evictable_segment, pending_raw, retain_with_delta,
};
use crate::{FsError, Policy, now_epoch_ms};
use clio_core::{Attr, AttrMap, Definition, LogEvent, Resource, Severity, severity_number};
#[cfg(test)]
use clio_core::{LegacyRowView, Row};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::mpsc::{self, Receiver, RecvTimeoutError, SyncSender, TryRecvError, TrySendError};
use std::sync::{Arc, Mutex};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

/// Tunables for [`AsyncLogWriter`].
/// Active disk-budget/mutation guard entered BEFORE filesystem changes and settled atomically (R10#19, R11#7).
pub trait DiskBudgetGuard: Send + Sync {
    /// Atomically record exact `(added, removed)` net bytes, bump write generation, decrement
    /// in-flight mutations, and release any reserved workspace bytes.
    fn settle(self: Box<Self>, added: u64, removed: u64);
    /// Force reconciliation on partial/failed filesystem mutations while releasing any reservation.
    fn mark_dirty(self: Box<Self>);
}

/// Optional global disk-cap coordination hook for compression & per-stream retention (R10#19, R11#7, R11#8).
pub trait DiskBudgetHook: Send + Sync {
    /// Reserve temporary workspace bytes AND enter an in-flight mutation before writing any output.
    /// Returning `None` defers compression until global cap headroom is available.
    fn try_reserve(&self, bytes: u64) -> Option<Box<dyn DiskBudgetGuard>>;
    /// Enter an in-flight mutation guard reserving `workspace_bytes` (e.g. for `pruned.json`
    /// replacement) BEFORE performing retention unlinks so concurrent reconciliations cannot
    /// double-debit reclaimed bytes and watermark temp writes are accounted for (R11#7, R12#10).
    fn begin_mutation(&self, workspace_bytes: u64) -> Option<Box<dyn DiskBudgetGuard>>;
}

#[derive(Clone)]
pub struct WriterOptions {
    /// Longest time a queued record waits before it is appended.
    pub flush_interval: Duration,
    /// Approximate memory bound for queued records; beyond it records are dropped.
    pub max_queued_bytes: u64,
    /// Largest single record accepted (serialized bytes).
    pub max_record_bytes: usize,
    /// How often retention and catch-up compression run in the background.
    pub maintain_interval: Duration,
    /// Background compression rate limit, in bytes of raw input per second.
    pub compress_bytes_per_sec: u64,
    /// Optional global disk budget coordinator for background compression & retention (R10#19).
    pub disk_budget: Option<Arc<dyn DiskBudgetHook>>,
    /// Bounded queue slot count for the writer channel (default 65,536 for embedded async apps;
    /// servers using synchronous batches should set a small value like 64 to avoid idle RAM bloat, R14#18).
    pub channel_capacity: usize,
}

impl std::fmt::Debug for WriterOptions {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("WriterOptions")
            .field("flush_interval", &self.flush_interval)
            .field("max_queued_bytes", &self.max_queued_bytes)
            .field("max_record_bytes", &self.max_record_bytes)
            .field("maintain_interval", &self.maintain_interval)
            .field("compress_bytes_per_sec", &self.compress_bytes_per_sec)
            .field("has_disk_budget", &self.disk_budget.is_some())
            .field("channel_capacity", &self.channel_capacity)
            .finish()
    }
}

impl Default for WriterOptions {
    fn default() -> Self {
        Self {
            flush_interval: Duration::from_secs(1),
            max_queued_bytes: 32 * 1024 * 1024,
            max_record_bytes: 1024 * 1024,
            maintain_interval: Duration::from_mins(1),
            compress_bytes_per_sec: 32 * 1024 * 1024,
            disk_budget: None,
            channel_capacity: 65_536,
        }
    }
}

/// Counters shared by all handles.
#[derive(Debug, Default)]
pub struct WriterStats {
    pub enqueued: AtomicU64,
    pub dropped_queue_full: AtomicU64,
    pub dropped_too_large: AtomicU64,
    pub dropped_closed: AtomicU64,
    pub dropped_write_error: AtomicU64,
    /// Calls rejected for invalid input (empty service or event name, arrays
    /// nested deeper than [`clio_core::MAX_ATTR_DEPTH`]).
    pub dropped_invalid: AtomicU64,
    pub queued_bytes: AtomicU64,
    closed: AtomicBool,
    halted: AtomicBool,
}

/// Per-record admission and append outcome for synchronous OTLP batch ingestion.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WriteOutcome {
    Accepted,
    TooLarge,
    Invalid,
    QueueFull,
    WriteError,
    Closed,
}

type ForceRotateAck = Result<Option<(u64, i32, Vec<u64>)>, FsError>;

enum Msg {
    Line(Pending),
    SyncBatch(Vec<Pending>, u64, SyncSender<(usize, u64)>),
    Flush(SyncSender<()>),
    ForceRotate(SyncSender<ForceRotateAck>),
    SealedRawGens(SyncSender<Vec<u64>>),
    Shutdown,
}

/// Internal queue handle; applications log through [`Logger`].
#[derive(Clone)]
pub(crate) struct LogHandle {
    tx: SyncSender<Msg>,
    stats: Arc<WriterStats>,
    max_queued_bytes: u64,
    max_record_bytes: usize,
}

impl LogHandle {
    /// Enqueue a legacy (0.1) row, stored as a record with a service-only
    /// definition. Prefer [`Logger`] for new code.
    #[must_use = "a `false` result means the record was dropped"]
    #[cfg(test)]
    pub(crate) fn write_legacy_row(&self, row: &Row) -> bool {
        // Check admission before converting, so dropped records cost no copy.
        if !self.admit() {
            return false;
        }
        let view = LegacyRowView {
            record: row,
            received_unix_nano: now_epoch_ms().saturating_mul(1_000_000),
        };
        self.enqueue(DefRef::Service(row.service.clone()), &view)
    }

    /// Cheap rejection when closed or already full.
    fn admit(&self) -> bool {
        let stats = &self.stats;
        if stats.closed.load(Ordering::Acquire) {
            stats.dropped_closed.fetch_add(1, Ordering::Relaxed);
            return false;
        }
        if stats.queued_bytes.load(Ordering::Relaxed) >= self.max_queued_bytes {
            stats.dropped_queue_full.fetch_add(1, Ordering::Relaxed);
            return false;
        }
        true
    }

    fn enqueue(&self, def: DefRef, record: &impl serde::Serialize) -> bool {
        self.enqueue_with_def_bytes(def, None, record)
    }

    fn enqueue_with_def_bytes(
        &self,
        def: DefRef,
        precomputed_def_bytes: Option<u64>,
        record: &impl serde::Serialize,
    ) -> bool {
        let stats = &self.stats;
        // Serialize into a buffer that refuses to grow past the record limit, so
        // an oversized payload costs at most `max_record_bytes` of work.
        let mut out = Bounded {
            buf: Vec::with_capacity(512),
            cap: self.max_record_bytes.saturating_sub(1),
            overflowed: false,
        };
        if serde_json::to_writer(&mut out, record).is_err() {
            if out.overflowed {
                stats.dropped_too_large.fetch_add(1, Ordering::Relaxed);
            }
            return false;
        }
        let line = out.buf;
        let len = line.len() as u64 + 1;
        // Reserve before publishing so concurrent producers cannot overshoot.
        let before = stats.queued_bytes.fetch_add(len, Ordering::AcqRel);
        if before + len > self.max_queued_bytes {
            stats.queued_bytes.fetch_sub(len, Ordering::AcqRel);
            stats.dropped_queue_full.fetch_add(1, Ordering::Relaxed);
            return false;
        }
        let def_charge = match &def {
            DefRef::Def(d) => {
                let dbytes = precomputed_def_bytes.unwrap_or_else(|| estimate_def_bytes(d));
                if dbytes > self.max_record_bytes as u64 {
                    stats.queued_bytes.fetch_sub(len, Ordering::AcqRel);
                    stats.dropped_too_large.fetch_add(1, Ordering::Relaxed);
                    return false;
                }
                let prev = stats.queued_bytes.fetch_add(dbytes, Ordering::AcqRel);
                if prev + dbytes > self.max_queued_bytes {
                    stats.queued_bytes.fetch_sub(dbytes + len, Ordering::AcqRel);
                    stats.dropped_queue_full.fetch_add(1, Ordering::Relaxed);
                    return false;
                }
                Some(Arc::new(DefCharge {
                    bytes: dbytes,
                    stats: Arc::clone(stats),
                }))
            }
            DefRef::None | DefRef::Service(_) => None,
        };
        match self.tx.try_send(Msg::Line(Pending {
            def,
            line,
            _def_charge: def_charge,
        })) {
            Ok(()) => {
                stats.enqueued.fetch_add(1, Ordering::Relaxed);
                true
            }
            Err(TrySendError::Full(_) | TrySendError::Disconnected(_)) => {
                stats.queued_bytes.fetch_sub(len, Ordering::AcqRel);
                stats.dropped_queue_full.fetch_add(1, Ordering::Relaxed);
                false
            }
        }
    }

    #[must_use]
    pub(crate) fn stats(&self) -> &WriterStats {
        &self.stats
    }
}

fn estimate_def_bytes(def: &Definition) -> u64 {
    serde_json::to_vec(def).map_or(256, |v| v.len() as u64)
}

struct Bounded {
    buf: Vec<u8>,
    cap: usize,
    overflowed: bool,
}

impl std::io::Write for Bounded {
    fn write(&mut self, data: &[u8]) -> std::io::Result<usize> {
        if self.buf.len() + data.len() > self.cap {
            self.overflowed = true;
            return Err(std::io::Error::other("record too large"));
        }
        self.buf.extend_from_slice(data);
        Ok(data.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// Logs on behalf of one registered resource (service, resource attributes,
/// optional scope). Cheap to clone; every call is non-blocking and returns
/// `false` when the record was dropped (counted in [`WriterStats`]).
#[derive(Clone)]
pub struct Logger {
    handle: LogHandle,
    resource: Arc<Resource>,
    def: Arc<Definition>,
    def_bytes: u64,
    /// Non-empty service and resource values within the nesting depth.
    valid: bool,
}

fn new_logger(handle: LogHandle, resource: Resource) -> Logger {
    let valid =
        !resource.service.is_empty() && resource.attributes.iter().all(|a| a.value.depth_ok());
    // An invalid resource is never serialized (deep values could exhaust the
    // stack); its logger drops every call.
    let def = if valid {
        resource.definition()
    } else {
        Definition::default()
    };
    let def_bytes = if valid { estimate_def_bytes(&def) } else { 0 };
    Logger {
        handle,
        def: Arc::new(def),
        def_bytes,
        resource: Arc::new(resource),
        valid,
    }
}

/// One log call serialized directly as a stored record (no intermediate copy).
struct Call<'a> {
    time_unix_nano: u64,
    severity: Severity,
    body: Option<&'a str>,
    attrs: &'a [Attr],
    event_name: Option<&'a str>,
}

impl serde::Serialize for Call<'_> {
    fn serialize<S: serde::Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        use serde::ser::SerializeMap;
        let mut m = s.serialize_map(None)?;
        m.serialize_entry("time_unix_nano", &self.time_unix_nano)?;
        m.serialize_entry("received_unix_nano", &self.time_unix_nano)?;
        m.serialize_entry("severity_number", &severity_number(self.severity))?;
        if let Some(body) = self.body {
            m.serialize_entry("body", body)?;
        }
        if !self.attrs.is_empty() {
            m.serialize_entry("attributes", &AttrMap(self.attrs))?;
        }
        if let Some(name) = self.event_name {
            m.serialize_entry("event_name", name)?;
        }
        m.end()
    }
}

fn now_unix_nano() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| u64::try_from(d.as_nanos()).unwrap_or(u64::MAX))
}

impl Logger {
    /// Log with an explicit severity.
    #[must_use = "a `false` result means the record was dropped"]
    pub fn log(&self, severity: Severity, body: &str, attrs: &[Attr]) -> bool {
        self.emit(severity, Some(body), attrs, None)
    }
    #[must_use = "a `false` result means the record was dropped"]
    pub fn trace(&self, body: &str, attrs: &[Attr]) -> bool {
        self.log(Severity::Trace, body, attrs)
    }
    #[must_use = "a `false` result means the record was dropped"]
    pub fn debug(&self, body: &str, attrs: &[Attr]) -> bool {
        self.log(Severity::Debug, body, attrs)
    }
    #[must_use = "a `false` result means the record was dropped"]
    pub fn info(&self, body: &str, attrs: &[Attr]) -> bool {
        self.log(Severity::Info, body, attrs)
    }
    #[must_use = "a `false` result means the record was dropped"]
    pub fn warn(&self, body: &str, attrs: &[Attr]) -> bool {
        self.log(Severity::Warning, body, attrs)
    }
    #[must_use = "a `false` result means the record was dropped"]
    pub fn error(&self, body: &str, attrs: &[Attr]) -> bool {
        self.log(Severity::Error, body, attrs)
    }
    #[must_use = "a `false` result means the record was dropped"]
    pub fn fatal(&self, body: &str, attrs: &[Attr]) -> bool {
        self.log(Severity::Critical, body, attrs)
    }

    /// Log a typed event (its name, severity, and attributes come from `E`).
    #[must_use = "a `false` result means the record was dropped"]
    pub fn event<E: LogEvent>(&self, event: &E) -> bool {
        if !self.handle.admit() {
            return false;
        }
        self.emit(E::SEVERITY, None, &event.attrs(), Some(E::NAME))
    }

    /// A logger for the same resource with an instrumentation scope (for
    /// example a module or library name).
    #[must_use]
    pub fn scope(&self, name: &str) -> Logger {
        new_logger(self.handle.clone(), (*self.resource).clone().scope(name))
    }

    /// Delivery counters of the underlying writer.
    #[must_use]
    pub fn stats(&self) -> &WriterStats {
        self.handle.stats()
    }

    fn emit(
        &self,
        severity: Severity,
        body: Option<&str>,
        attrs: &[Attr],
        event: Option<&str>,
    ) -> bool {
        if !self.handle.admit() {
            return false;
        }
        // A registered resource must be valid, an event must have a name, and
        // values must stay within the readable nesting depth.
        if !self.valid
            || event.is_some_and(str::is_empty)
            || !attrs.iter().all(|a| a.value.depth_ok())
        {
            self.handle
                .stats
                .dropped_invalid
                .fetch_add(1, Ordering::Relaxed);
            return false;
        }
        let call = Call {
            time_unix_nano: now_unix_nano(),
            severity,
            body,
            attrs,
            event_name: event,
        };
        self.handle.enqueue_with_def_bytes(
            DefRef::Def(Arc::clone(&self.def)),
            Some(self.def_bytes),
            &call,
        )
    }
}

/// Owns a stream directory and its writer and background threads.
pub struct AsyncLogWriter {
    dir: PathBuf,
    open_added_bytes: u64,
    open_freed_bytes: u64,
    handle: LogHandle,
    retain_lock: Arc<Mutex<()>>,
    disk_budget: Option<Arc<dyn DiskBudgetHook>>,
    writer: Option<JoinHandle<StreamCore>>,
    background: Option<JoinHandle<()>>,
    stop_background: Arc<AtomicBool>,
}

impl AsyncLogWriter {
    /// Become the owner of `dir` (fails with [`FsError::StreamBusy`] if another
    /// process owns it) and start the threads.
    pub fn open(
        dir: impl AsRef<Path>,
        policy: Option<Policy>,
        options: &WriterOptions,
    ) -> Result<Self, FsError> {
        let core = StreamCore::open(dir.as_ref(), policy)?;
        let open_added_bytes = core.open_added_bytes;
        let open_freed_bytes = core.open_freed_bytes;
        let stats = Arc::new(WriterStats::default());
        if core.is_halted() {
            stats.halted.store(true, Ordering::Release);
        }
        // Why a count bound as well: it caps per-message overhead for tiny records.
        let (tx, rx) = mpsc::sync_channel::<Msg>(options.channel_capacity.max(1));
        let (bg_tx, bg_rx) = mpsc::channel::<u64>();
        let dir: PathBuf = core.dir().to_path_buf();
        let policy = core.policy().clone();
        let w_stats = Arc::clone(&stats);
        let flush_interval = options.flush_interval;
        let writer = std::thread::Builder::new()
            .name("clio-writer".into())
            .spawn(move || writer_loop(core, &rx, &bg_tx, &w_stats, flush_interval))?;
        let stop_background = Arc::new(AtomicBool::new(false));
        let retain_lock = Arc::new(Mutex::new(()));
        let bg = Background {
            dir: dir.clone(),
            policy,
            interval: options.maintain_interval,
            rate: options.compress_bytes_per_sec.max(1),
            queue_limit: options.max_queued_bytes,
            stats: Arc::clone(&stats),
            stop: Arc::clone(&stop_background),
            retain_lock: Arc::clone(&retain_lock),
            disk_budget: options.disk_budget.clone(),
        };
        let background = std::thread::Builder::new()
            .name("clio-background".into())
            .spawn(move || bg.run(&bg_rx))?;
        let max_record_bytes = options
            .max_record_bytes
            .min(crate::MAX_RECORD_LINE_BYTES.saturating_sub(64));
        Ok(Self {
            dir,
            open_added_bytes,
            open_freed_bytes,
            handle: LogHandle {
                tx,
                stats,
                max_queued_bytes: options.max_queued_bytes,
                max_record_bytes,
            },
            retain_lock,
            disk_budget: options.disk_budget.clone(),
            writer: Some(writer),
            background: Some(background),
            stop_background,
        })
    }

    #[cfg(test)]
    #[must_use]
    pub(crate) fn handle(&self) -> LogHandle {
        self.handle.clone()
    }

    /// Register a resource once and get a logger for it.
    #[must_use]
    pub fn logger(&self, resource: Resource) -> Logger {
        new_logger(self.handle.clone(), resource)
    }

    /// Enqueue a pre-decoded OTLP `LogRecord` with its `Definition` (non-blocking).
    #[must_use = "a `false` result means the record was dropped"]
    pub fn write_record(&self, def: Arc<Definition>, record: &clio_core::LogRecord) -> bool {
        if !self.handle.admit() {
            return false;
        }
        self.handle.enqueue(DefRef::Def(def), record)
    }

    /// Live admission and drop counters for this writer.
    #[must_use]
    pub fn stats(&self) -> &WriterStats {
        self.handle.stats()
    }

    /// Stream directory owned by this writer.
    #[must_use]
    pub fn dir(&self) -> &Path {
        &self.dir
    }

    /// Net metadata bytes written during `open` (e.g. policy creation or `.len` migration, R9#12).
    #[must_use]
    pub fn open_added_bytes(&self) -> u64 {
        self.open_added_bytes
    }

    /// Full `(added_bytes, freed_bytes)` recovery delta observed during `open` (R17#14).
    #[must_use]
    pub fn open_delta_bytes(&self) -> (u64, u64) {
        (self.open_added_bytes, self.open_freed_bytes)
    }

    /// True when the writer is neither closed nor halted due to an unrecoverable append error (R15#2).
    #[must_use]
    pub fn is_healthy(&self) -> bool {
        !self.handle.stats.closed.load(Ordering::Acquire)
            && !self.handle.stats.halted.load(Ordering::Acquire)
            && !self.dir.join(crate::layout::HALTED_FILE).exists()
    }

    /// Synchronously validate, enqueue, and append a batch of OTLP records, returning per-item
    /// outcomes (distinguishing permanent `TooLarge`/`Invalid` from transient `QueueFull`/`WriteError`)
    /// and total serialized bytes written on success.
    #[must_use]
    pub fn write_batch_sync(
        &self,
        items: &[(Arc<Definition>, clio_core::LogRecord)],
    ) -> (Vec<WriteOutcome>, u64) {
        let stats = &self.handle.stats;
        let mut outcomes = vec![WriteOutcome::QueueFull; items.len()];
        if stats.closed.load(Ordering::Acquire) {
            stats
                .dropped_closed
                .fetch_add(items.len() as u64, Ordering::Relaxed);
            outcomes.fill(WriteOutcome::Closed);
            return (outcomes, 0);
        }

        // Deduplicate definition byte accounting across records sharing the same Arc<Definition>.
        let mut def_charges: std::collections::HashMap<
            usize,
            Result<Arc<DefCharge>, WriteOutcome>,
        > = std::collections::HashMap::new();
        let mut pending: Vec<Pending> = Vec::with_capacity(items.len());
        let mut pending_indices: Vec<usize> = Vec::with_capacity(items.len());
        let mut batch_line_bytes = 0_u64;

        for (idx, (def, record)) in items.iter().enumerate() {
            let ptr = Arc::as_ptr(def) as usize;
            let charge_res = def_charges.entry(ptr).or_insert_with(|| {
                let dbytes = estimate_def_bytes(def);
                if dbytes > self.handle.max_record_bytes as u64 {
                    stats.dropped_too_large.fetch_add(1, Ordering::Relaxed);
                    return Err(WriteOutcome::TooLarge);
                }
                let prev = stats.queued_bytes.fetch_add(dbytes, Ordering::AcqRel);
                if prev + dbytes > self.handle.max_queued_bytes {
                    stats.queued_bytes.fetch_sub(dbytes, Ordering::AcqRel);
                    stats.dropped_queue_full.fetch_add(1, Ordering::Relaxed);
                    return Err(WriteOutcome::QueueFull);
                }
                Ok(Arc::new(DefCharge {
                    bytes: dbytes,
                    stats: Arc::clone(stats),
                }))
            });
            let def_charge = match charge_res {
                Ok(c) => Arc::clone(c),
                Err(outcome) => {
                    outcomes[idx] = *outcome;
                    continue;
                }
            };

            let mut out = Bounded {
                buf: Vec::with_capacity(256),
                cap: self.handle.max_record_bytes,
                overflowed: false,
            };
            if serde_json::to_writer(&mut out, record).is_err() {
                if out.overflowed {
                    stats.dropped_too_large.fetch_add(1, Ordering::Relaxed);
                    outcomes[idx] = WriteOutcome::TooLarge;
                } else {
                    stats.dropped_invalid.fetch_add(1, Ordering::Relaxed);
                    outcomes[idx] = WriteOutcome::Invalid;
                }
                continue;
            }
            let line = out.buf;
            let len = line.len() as u64 + 1;
            let before = stats.queued_bytes.fetch_add(len, Ordering::AcqRel);
            if before + len > self.handle.max_queued_bytes {
                stats.queued_bytes.fetch_sub(len, Ordering::AcqRel);
                stats.dropped_queue_full.fetch_add(1, Ordering::Relaxed);
                outcomes[idx] = WriteOutcome::QueueFull;
                continue;
            }
            batch_line_bytes = batch_line_bytes.saturating_add(len);
            pending.push(Pending {
                def: DefRef::Def(Arc::clone(def)),
                line,
                _def_charge: Some(def_charge),
            });
            pending_indices.push(idx);
        }
        // Release local HashMap refs so queued Pending items own the only remaining DefCharge refs.
        drop(def_charges);

        if pending.is_empty() {
            return (outcomes, 0);
        }

        let (ack_tx, ack_rx) = mpsc::sync_channel(1);
        match self
            .handle
            .tx
            .try_send(Msg::SyncBatch(pending, batch_line_bytes, ack_tx))
        {
            Ok(()) => {
                stats
                    .enqueued
                    .fetch_add(pending_indices.len() as u64, Ordering::Relaxed);
                self.wake_writer();
                if let Ok((committed, written_bytes)) = ack_rx.recv() {
                    let committed = committed.min(pending_indices.len());
                    for &idx in &pending_indices[..committed] {
                        outcomes[idx] = WriteOutcome::Accepted;
                    }
                    for &idx in &pending_indices[committed..] {
                        outcomes[idx] = WriteOutcome::WriteError;
                    }
                    (outcomes, written_bytes)
                } else {
                    for idx in pending_indices {
                        outcomes[idx] = WriteOutcome::Closed;
                    }
                    (outcomes, 0)
                }
            }
            Err(TrySendError::Full(_) | TrySendError::Disconnected(_)) => {
                stats
                    .queued_bytes
                    .fetch_sub(batch_line_bytes, Ordering::AcqRel);
                stats
                    .dropped_queue_full
                    .fetch_add(pending_indices.len() as u64, Ordering::Relaxed);
                for idx in pending_indices {
                    outcomes[idx] = WriteOutcome::QueueFull;
                }
                (outcomes, 0)
            }
        }
    }

    /// Return `(max_ts_ms, compressed_bytes, filename)` for the oldest finalized segment in this stream.
    #[must_use]
    pub fn oldest_evictable_segment(&self) -> Option<(u64, u64, String)> {
        if self.handle.stats.closed.load(Ordering::Acquire) {
            return None;
        }
        let _guard = self
            .retain_lock
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        oldest_evictable_segment(&self.dir).ok().flatten()
    }

    /// List all valid finalized segments ranked ascending by `(validated_max_ts, filename)` (R17#25).
    pub fn list_evictable_segments(&self) -> Vec<(u64, u64, String)> {
        if self.handle.stats.closed.load(Ordering::Acquire) {
            return Vec::new();
        }
        let _guard = self
            .retain_lock
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        crate::store::list_evictable_segments_dir(&self.dir).unwrap_or_default()
    }

    /// Evict the oldest finalized segment in this stream under owner coordination only if its
    /// filename still equals `expected_name`, returning `(added_bytes, reclaimed_bytes)`.
    pub fn evict_segment_if_oldest_with_delta(
        &self,
        expected_name: &str,
    ) -> Result<(u64, u64), FsError> {
        if self.handle.stats.closed.load(Ordering::Acquire) {
            return Ok((0, 0));
        }
        let _guard = self
            .retain_lock
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        evict_segment_if_oldest_with_delta(&self.dir, expected_name)
    }

    /// Evict the oldest finalized segment in this stream under owner coordination only if its
    /// filename still equals `expected_name`.
    pub fn evict_segment_if_oldest(&self, expected_name: &str) -> Result<u64, FsError> {
        Ok(self.evict_segment_if_oldest_with_delta(expected_name)?.1)
    }

    /// Flush, seal/rotate the current active file, and compress it so global cap pressure
    /// can reclaim active bytes even when `global_max_bytes < segment_bytes` (#11).
    pub fn force_rotate_and_compress(&self) -> bool {
        if self.handle.stats.closed.load(Ordering::Acquire) {
            return false;
        }
        let (tx, rx) = mpsc::sync_channel(1);
        if self.handle.tx.send(Msg::ForceRotate(tx)).is_err() {
            return false;
        }
        self.wake_writer();
        let Ok(Ok(Some((n, zstd_level, sealed_gens)))) = rx.recv() else {
            return false;
        };
        let _guard = self
            .retain_lock
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        // Always reserve a checked upper bound for both compressed payload and index sidecar
        // BEFORE creating temporary files, even on forced rotation under cap pressure (R11#8).
        if compress_with_delta_budgeted(&self.dir, n, zstd_level, self.disk_budget.as_deref())
            .is_ok_and(|did| did)
        {
            return true;
        }
        // If compression was deferred or failed (tight global cap / ENOSPC), directly evict only
        // from the writer-pinned sealed generations (never a newer active generation, R7#2, R11#8).
        crate::store::evict_oldest_sealed_raw_in_with_delta(&self.dir, &sealed_gens)
            .is_ok_and(|(_, freed)| freed > 0)
    }

    /// Force-rotate the active file and either compress it (accounting via `disk_budget`) or
    /// directly evict the oldest sealed raw generation, returning `(compressed, (added, freed))` (R14#3).
    pub fn force_rotate_and_reclaim_with_delta(&self) -> Result<(bool, (u64, u64)), FsError> {
        if self.handle.stats.closed.load(Ordering::Acquire) {
            return Ok((false, (0, 0)));
        }
        let (tx, rx) = mpsc::sync_channel(1);
        if self.handle.tx.send(Msg::ForceRotate(tx)).is_err() {
            return Ok((false, (0, 0)));
        }
        self.wake_writer();
        let (n, zstd_level, sealed_gens) = match rx.recv() {
            Ok(Ok(Some(v))) => v,
            Ok(Ok(None)) => return Ok((false, (0, 0))),
            Ok(Err(err)) => return Err(err),
            Err(_) => {
                return if self.handle.stats.closed.load(Ordering::Acquire) {
                    Ok((false, (0, 0)))
                } else {
                    Err(FsError::Io(std::io::Error::other(
                        "writer thread exited during force rotate",
                    )))
                };
            }
        };
        let _guard = self
            .retain_lock
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let compress_res =
            compress_with_delta_budgeted(&self.dir, n, zstd_level, self.disk_budget.as_deref());
        if matches!(compress_res, Ok(true)) {
            return Ok((true, (0, 0)));
        }
        let evict_res =
            crate::store::evict_oldest_sealed_raw_in_with_delta(&self.dir, &sealed_gens);
        match (evict_res, compress_res) {
            (Ok(delta), _) if delta.1 > 0 => Ok((false, delta)),
            (Err(err), _) | (Ok(_), Err(err)) => Err(err),
            (Ok(delta), Ok(_)) => Ok((false, delta)),
        }
    }

    /// Inspect the oldest writer-pinned sealed raw generation `(eff_ts_ms, filename)` without
    /// modifying disk state so global eviction ranks open and unopened raw files together (R16#27).
    pub fn oldest_evictable_sealed_raw(&self) -> Option<(u64, String)> {
        if self.handle.stats.closed.load(Ordering::Acquire) {
            return None;
        }
        let (tx, rx) = mpsc::sync_channel(1);
        if self.handle.tx.send(Msg::SealedRawGens(tx)).is_err() {
            return None;
        }
        self.wake_writer();
        let Ok(sealed_gens) = rx.recv() else {
            return None;
        };
        if sealed_gens.is_empty() {
            return None;
        }
        let _guard = self
            .retain_lock
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        crate::store::oldest_evictable_sealed_raw_in(&self.dir, &sealed_gens)
    }

    /// Directly evict the oldest writer-pinned sealed raw file in this open stream without
    /// creating temporary compression workspace or unlinking the live active file, returning
    /// `(added_bytes, freed_bytes)` (#13, R7#2, R14#3).
    /// Directly evict `expected_name` from writer-pinned sealed raw generations ONLY if it still
    /// ranks oldest by `(eff_ts_ms, filename)` under the retention lock (R17#13).
    pub fn evict_sealed_raw_if_oldest_with_delta(
        &self,
        expected_name: &str,
    ) -> Result<(u64, u64), FsError> {
        if self.handle.stats.closed.load(Ordering::Acquire) {
            return Ok((0, 0));
        }
        let (tx, rx) = mpsc::sync_channel(1);
        if self.handle.tx.send(Msg::SealedRawGens(tx)).is_err() {
            return Ok((0, 0));
        }
        self.wake_writer();
        let Ok(sealed_gens) = rx.recv() else {
            return Ok((0, 0));
        };
        if sealed_gens.is_empty() {
            return Ok((0, 0));
        }
        let _guard = self
            .retain_lock
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        crate::store::evict_sealed_raw_if_oldest_in_with_delta(
            &self.dir,
            &sealed_gens,
            Some(expected_name),
        )
    }

    pub fn evict_oldest_sealed_raw_with_delta(&self) -> Result<(u64, u64), FsError> {
        if self.handle.stats.closed.load(Ordering::Acquire) {
            return Ok((0, 0));
        }
        let (tx, rx) = mpsc::sync_channel(1);
        if self.handle.tx.send(Msg::SealedRawGens(tx)).is_err() {
            return Ok((0, 0));
        }
        self.wake_writer();
        let Ok(sealed_gens) = rx.recv() else {
            return Ok((0, 0));
        };
        if sealed_gens.is_empty() {
            return Ok((0, 0));
        }
        let _guard = self
            .retain_lock
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        crate::store::evict_oldest_sealed_raw_in_with_delta(&self.dir, &sealed_gens)
    }

    pub fn evict_oldest_sealed_raw(&self) -> Result<u64, FsError> {
        Ok(self.evict_oldest_sealed_raw_with_delta()?.1)
    }

    /// Append everything queued so far (blocks until the writer thread did it).
    pub fn flush(&self) {
        let (ack_tx, ack_rx) = mpsc::sync_channel(1);
        if self.handle.tx.send(Msg::Flush(ack_tx)).is_ok() {
            self.wake_writer();
            let _ = ack_rx.recv();
        }
    }

    fn wake_writer(&self) {
        if let Some(w) = &self.writer {
            w.thread().unpark();
        }
    }
}

impl Drop for AsyncLogWriter {
    fn drop(&mut self) {
        // 1. Close admission: records logged from now on are dropped and counted.
        self.handle.stats.closed.store(true, Ordering::Release);
        // 2. The writer appends everything already queued, then returns the core
        //    (which still holds owner.lock).
        let _ = self.handle.tx.send(Msg::Shutdown);
        self.wake_writer();
        let core = self.writer.take().and_then(|w| w.join().ok());
        // 3. Background work stops after its current job.
        self.stop_background.store(true, Ordering::Release);
        if let Some(b) = self.background.take() {
            let _ = b.join();
        }
        // 4. Only now release ownership.
        drop(core);
    }
}

/// Cap for one batch so a sustained burst is still appended in bounded steps.
const MAX_BATCH_BYTES: usize = 1024 * 1024;

fn writer_loop(
    mut core: StreamCore,
    rx: &Receiver<Msg>,
    bg_tx: &mpsc::Sender<u64>,
    stats: &WriterStats,
    flush_interval: Duration,
) -> StreamCore {
    let mut buf: Vec<Pending> = Vec::with_capacity(1024);
    let mut buf_bytes = 0_usize;
    let mut deadline = Instant::now() + flush_interval;
    let flush = |core: &mut StreamCore, buf: &mut Vec<Pending>, buf_bytes: &mut usize| {
        let now_ms = now_epoch_ms();
        if !buf.is_empty() {
            if core.append_records(buf, now_ms).is_err() {
                // Disk full or similar: drop this batch, keep running.
                stats
                    .dropped_write_error
                    .fetch_add(buf.len() as u64, Ordering::Relaxed);
            }
            if core.is_halted() {
                stats.halted.store(true, Ordering::Release);
            }
            stats
                .queued_bytes
                .fetch_sub(*buf_bytes as u64, Ordering::AcqRel);
            buf.clear();
            *buf_bytes = 0;
        }
        if core.rotation_due(now_ms)
            && let Ok(Some(n)) = core.rotate()
        {
            let _ = bg_tx.send(n);
        }
        if core.is_halted() {
            stats.halted.store(true, Ordering::Release);
        }
    };
    // Why poll instead of blocking on the channel: a receiver blocked in
    // `recv` makes every `log` call wake it (a futex syscall and a context
    // switch per record). Parked between polls, the writer is woken only by
    // `flush` and shutdown, and producers never make a syscall.
    let poll = flush_interval.min(Duration::from_millis(50));
    loop {
        loop {
            match rx.try_recv() {
                Ok(Msg::Line(rec)) => {
                    buf_bytes += rec.line.len() + 1;
                    buf.push(rec);
                    // A queue that never empties still flushes on time.
                    if buf_bytes >= MAX_BATCH_BYTES
                        || (buf.len().is_multiple_of(256) && Instant::now() >= deadline)
                    {
                        flush(&mut core, &mut buf, &mut buf_bytes);
                        deadline = Instant::now() + flush_interval;
                    }
                }
                Ok(Msg::SyncBatch(batch, batch_bytes, ack)) => {
                    flush(&mut core, &mut buf, &mut buf_bytes);
                    let now_ms = now_epoch_ms();
                    let total_batch = batch.len();
                    let (committed, written_bytes, _res) =
                        core.append_records_counted(&batch, now_ms);
                    if core.is_halted() {
                        stats.halted.store(true, Ordering::Release);
                    }
                    let failed = total_batch.saturating_sub(committed);
                    if failed > 0 {
                        stats
                            .dropped_write_error
                            .fetch_add(failed as u64, Ordering::Relaxed);
                    }
                    stats.queued_bytes.fetch_sub(batch_bytes, Ordering::AcqRel);
                    drop(batch);
                    if core.rotation_due(now_ms)
                        && let Ok(Some(n)) = core.rotate()
                    {
                        let _ = bg_tx.send(n);
                    }
                    let _ = ack.send((committed, written_bytes));
                }
                Ok(Msg::Flush(ack)) => {
                    flush(&mut core, &mut buf, &mut buf_bytes);
                    let _ = ack.send(());
                }
                Ok(Msg::ForceRotate(ack)) => {
                    flush(&mut core, &mut buf, &mut buf_bytes);
                    let zstd_level = core.policy().zstd_level;
                    let rotated = core.rotate().map(|opt| {
                        opt.map(|n| {
                            let sealed = core.sealed_raw_gens();
                            (n, zstd_level, sealed)
                        })
                    });
                    if core.is_halted() {
                        stats.halted.store(true, Ordering::Release);
                    }
                    let _ = ack.send(rotated);
                }
                Ok(Msg::SealedRawGens(ack)) => {
                    let _ = ack.send(core.sealed_raw_gens());
                }
                Err(TryRecvError::Empty) => break,
                Ok(Msg::Shutdown) | Err(TryRecvError::Disconnected) => {
                    // Drain what was accepted before the shutdown request.
                    while let Ok(msg) = rx.try_recv() {
                        match msg {
                            Msg::Line(rec) => {
                                buf_bytes += rec.line.len() + 1;
                                buf.push(rec);
                            }
                            Msg::SyncBatch(batch, batch_bytes, ack) => {
                                flush(&mut core, &mut buf, &mut buf_bytes);
                                let now_ms = now_epoch_ms();
                                let total_batch = batch.len();
                                let (committed, written_bytes, _res) =
                                    core.append_records_counted(&batch, now_ms);
                                let failed = total_batch.saturating_sub(committed);
                                if failed > 0 {
                                    stats
                                        .dropped_write_error
                                        .fetch_add(failed as u64, Ordering::Relaxed);
                                }
                                stats.queued_bytes.fetch_sub(batch_bytes, Ordering::AcqRel);
                                drop(batch);
                                let _ = ack.send((committed, written_bytes));
                            }
                            Msg::Flush(ack) => {
                                flush(&mut core, &mut buf, &mut buf_bytes);
                                let _ = ack.send(());
                            }
                            Msg::ForceRotate(ack) => {
                                flush(&mut core, &mut buf, &mut buf_bytes);
                                let _ = ack.send(Ok(None));
                            }
                            Msg::SealedRawGens(ack) => {
                                let _ = ack.send(Vec::new());
                            }
                            Msg::Shutdown => {}
                        }
                    }
                    flush(&mut core, &mut buf, &mut buf_bytes);
                    return core;
                }
            }
        }
        if Instant::now() >= deadline {
            flush(&mut core, &mut buf, &mut buf_bytes);
            deadline = Instant::now() + flush_interval;
        }
        std::thread::park_timeout(poll.min(deadline.saturating_duration_since(Instant::now())));
    }
}

struct Background {
    dir: PathBuf,
    policy: Policy,
    interval: Duration,
    rate: u64,
    queue_limit: u64,
    stats: Arc<WriterStats>,
    stop: Arc<AtomicBool>,
    retain_lock: Arc<Mutex<()>>,
    disk_budget: Option<Arc<dyn DiskBudgetHook>>,
}

impl Background {
    fn stopping(&self) -> bool {
        self.stop.load(Ordering::Acquire)
    }

    fn run_retain(&self) {
        // Require the full watermark replacement workspace inside `global_max_bytes` before
        // publishing temporary watermark files; defer if the global cap cannot fit it (R11#7, R14#20).
        let mut_guard = if let Some(h) = self.disk_budget.as_deref() {
            let Some(g) = h.begin_mutation(512) else {
                return;
            };
            Some(g)
        } else {
            None
        };
        match retain_with_delta(&self.dir, &self.policy, now_epoch_ms()) {
            Ok((_, _, added, removed)) => {
                if let Some(g) = mut_guard {
                    g.settle(added, removed);
                }
            }
            Err(_) => {
                if let Some(g) = mut_guard {
                    g.mark_dirty();
                }
            }
        }
    }

    /// Compress one file, reserving a checked upper bound for both compressed output and sidecar
    /// index BEFORE touching disk and settling net deltas atomically (R10#19, R11#7, R11#8).
    fn compress_throttled(&self, n: u64) {
        let mut next_retain = Instant::now();
        while self.stats.queued_bytes.load(Ordering::Relaxed) > self.queue_limit / 2
            && !self.stopping()
        {
            // Compression waits, but space reclamation must not.
            if Instant::now() >= next_retain {
                let _guard = self
                    .retain_lock
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                self.run_retain();
                next_retain = Instant::now() + Duration::from_secs(5);
            }
            std::thread::sleep(Duration::from_millis(50));
        }
        let raw = self
            .dir
            .join(crate::layout::active_name(n))
            .metadata()
            .map_or(0, |m| m.len());
        {
            let _guard = self
                .retain_lock
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let _ = compress_with_delta_budgeted(
                &self.dir,
                n,
                self.policy.zstd_level,
                self.disk_budget.as_deref(),
            );
            self.run_retain();
        }
        let pause = Duration::from_secs_f64(raw as f64 / self.rate as f64);
        let until = Instant::now() + pause;
        while Instant::now() < until && !self.stopping() {
            std::thread::sleep(Duration::from_millis(50).min(pause));
        }
    }

    fn run(&self, rx: &Receiver<u64>) {
        // Catch up on files left by a previous owner or by a failed compression.
        let mut next_sweep = Instant::now();
        loop {
            if self.stopping() {
                return;
            }
            match rx.recv_timeout(Duration::from_millis(200)) {
                Ok(n) => self.compress_throttled(n),
                Err(RecvTimeoutError::Timeout | RecvTimeoutError::Disconnected) => {}
            }
            if Instant::now() >= next_sweep {
                for n in pending_raw(&self.dir) {
                    if self.stopping() {
                        return;
                    }
                    self.compress_throttled(n);
                }
                {
                    let _guard = self
                        .retain_lock
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner);
                    self.run_retain();
                }
                next_sweep = Instant::now() + self.interval;
            }
        }
    }
}
