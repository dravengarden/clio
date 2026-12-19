//! Non-blocking writer for applications: the caller only serializes and enqueues.
//!
//! A writer thread appends queued records at least every `flush_interval` (no
//! `fsync` on that path); a background thread compresses finished files and
//! applies retention at low impact. If the queue is full, records are dropped and
//! counted — logging never slows the application.

use crate::fs_security::EvidenceAccess;
use crate::store::{
    DefCharge, DefRef, LogPosition, Pending, StreamCore, compress_with_delta_budgeted_with_access,
    evict_segment_if_oldest_with_delta_access, oldest_evictable_segment, pending_raw,
    retain_with_delta_with_access,
};
use crate::{FsError, Policy, now_epoch_ms};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::mpsc::{self, Receiver, RecvTimeoutError, SyncSender, TryRecvError, TrySendError};
use std::sync::{Arc, Mutex};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};
use vela_core::{Attr, AttrMap, Definition, LogEvent, Resource, Severity, severity_number};
#[cfg(test)]
use vela_core::{LegacyRowView, Row};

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
    /// Start compressing one file, if it is its turn after `waited`. The turn
    /// ends when the result is dropped. Retention never asks.
    fn start_background(&self, _waited: Duration) -> Option<Box<dyn std::any::Any + Send>> {
        Some(Box::new(()))
    }
    /// How long to rest after compressing `bytes`, which took `cpu`. `None`
    /// means to use [`WriterOptions::compress_bytes_per_sec`].
    fn rest(&self, _bytes: u64, _cpu: Duration) -> Option<Duration> {
        None
    }
}

#[derive(Clone)]
pub struct WriterOptions {
    /// Longest time a queued record waits before it is appended.
    pub flush_interval: Duration,
    /// Bounded timer for grouped durability syncs (`data -> len -> dir`), even when idle.
    pub sync_interval: Duration,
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
    /// Evidence permission policy (`Private` `0700`/`0600` default or opt-in `ReaderGroup(gid)`).
    pub evidence_access: EvidenceAccess,
    /// Clamp `received_unix_nano` monotonically on the writer thread so concurrent live writes to
    /// the same stream never invert `received_unix_nano` on disk. Defaults to `false` so offline
    /// and replay tests with explicit timestamps remain unchanged; `vela serve` enables it.
    pub monotonic_received: bool,
    #[cfg(test)]
    pub(crate) sync_hook: Option<crate::store::SyncHook>,
}

impl std::fmt::Debug for WriterOptions {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("WriterOptions")
            .field("flush_interval", &self.flush_interval)
            .field("sync_interval", &self.sync_interval)
            .field("max_queued_bytes", &self.max_queued_bytes)
            .field("max_record_bytes", &self.max_record_bytes)
            .field("maintain_interval", &self.maintain_interval)
            .field("compress_bytes_per_sec", &self.compress_bytes_per_sec)
            .field("has_disk_budget", &self.disk_budget.is_some())
            .field("channel_capacity", &self.channel_capacity)
            .field("evidence_access", &self.evidence_access)
            .field("monotonic_received", &self.monotonic_received)
            .finish_non_exhaustive()
    }
}

impl Default for WriterOptions {
    fn default() -> Self {
        Self {
            flush_interval: Duration::from_secs(1),
            sync_interval: Duration::from_millis(250),
            max_queued_bytes: 32 * 1024 * 1024,
            max_record_bytes: 1024 * 1024,
            maintain_interval: Duration::from_mins(1),
            compress_bytes_per_sec: 32 * 1024 * 1024,
            disk_budget: None,
            channel_capacity: 65_536,
            evidence_access: EvidenceAccess::Private,
            monotonic_received: false,
            #[cfg(test)]
            sync_hook: None,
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
    /// Failed durability sync barriers (`data -> len -> dir`).
    pub sync_errors: AtomicU64,
    /// Calls rejected for invalid input (empty service or event name, arrays
    /// nested deeper than [`vela_core::MAX_ATTR_DEPTH`]).
    pub dropped_invalid: AtomicU64,
    pub queued_bytes: AtomicU64,
    closed: AtomicBool,
    /// Producers between their last look at `closed` and their send.
    sending: AtomicUsize,
    halted: AtomicBool,
}

/// While this is held, what is sent is in the queue before closing goes on.
pub(crate) struct Sending<'a>(&'a AtomicUsize);

impl Drop for Sending<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::SeqCst);
    }
}

impl WriterStats {
    /// `None` when closed. Never waits.
    pub(crate) fn sending(&self) -> Option<Sending<'_>> {
        // One of this and `close` sees what the other wrote.
        self.sending.fetch_add(1, Ordering::SeqCst);
        let sending = Sending(&self.sending);
        (!self.closed.load(Ordering::SeqCst)).then_some(sending)
    }

    /// Take no more records, and wait for those that are being sent.
    fn close(&self) {
        self.closed.store(true, Ordering::SeqCst);
        while self.sending.load(Ordering::SeqCst) > 0 {
            std::thread::sleep(Duration::from_micros(20));
        }
    }
}

#[derive(Debug, Clone, Default)]
struct SyncState {
    epoch: String,
    synced_through: Option<LogPosition>,
    last_sync_error: Option<String>,
}

/// Per-record admission and append outcome for synchronous OTLP batch ingestion.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WriteOutcome {
    Accepted,
    /// Appended, so readers see it, but the sync that its stream needs before
    /// the answer failed. Sending it again would store it twice.
    Unsynced,
    TooLarge,
    Invalid,
    QueueFull,
    WriteError,
    Closed,
}

type ForceRotateAck = Result<Option<(u64, i32, Vec<u64>)>, FsError>;

/// What became of a batch: the records committed, the bytes written, the
/// receipt, and whether a stream that syncs every batch did so.
struct SyncBatchAck {
    committed: usize,
    written: u64,
    position: Option<LogPosition>,
    synced: bool,
}
type SyncNowAck = Result<Option<LogPosition>, FsError>;

enum Msg {
    Line(Pending),
    SyncBatch(Vec<Pending>, u64, SyncSender<SyncBatchAck>),
    Flush(SyncSender<()>),
    SyncNow(SyncSender<SyncNowAck>),
    SealIfIdle(u64, SyncSender<Result<bool, FsError>>),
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
        let Some(_sending) = stats.sending() else {
            stats.queued_bytes.fetch_sub(len, Ordering::AcqRel);
            stats.dropped_closed.fetch_add(1, Ordering::Relaxed);
            return false;
        };
        match self.tx.try_send(Msg::Line(Pending {
            def,
            line,
            received_span: None,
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

/// A record as it is stored, apart from the reference to its definition.
#[derive(Debug)]
pub struct StoredLine {
    line: Vec<u8>,
    received_unix_nano: u64,
    received_span: std::ops::Range<usize>,
}
impl From<vela_core::LogLine> for StoredLine {
    fn from(line: vela_core::LogLine) -> Self {
        Self {
            line: line.line,
            received_unix_nano: line.received_unix_nano,
            received_span: line.received_span,
        }
    }
}
impl StoredLine {
    /// Fails with [`WriteOutcome::TooLarge`] after at most `max_bytes`.
    pub fn new(record: &vela_core::LogRecord, max_bytes: usize) -> Result<Self, WriteOutcome> {
        thread_local! {
            static BUFFER: std::cell::RefCell<Vec<u8>> = const { std::cell::RefCell::new(Vec::new()) };
        }
        BUFFER.with_borrow_mut(|buffer| {
            buffer.clear();
            let received_span = record.write_compact_json_with_received_span(buffer, max_bytes);
            let line = received_span.map(|received_span| Self {
                line: buffer.as_slice().into(),
                received_unix_nano: record.received_unix_nano,
                received_span,
            });
            // A thread need not keep the space for a rare large record.
            buffer.shrink_to(64 * 1024);
            line.ok_or(WriteOutcome::TooLarge)
        })
    }

    /// The most that it takes in a store, with `,"res":4294967295` and a newline.
    #[must_use]
    pub fn max_disk_bytes(&self) -> u64 {
        self.line.len() as u64 + 20
    }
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
    evidence_access: EvidenceAccess,
    open_added_bytes: u64,
    open_freed_bytes: u64,
    handle: LogHandle,
    sync_state: Arc<Mutex<SyncState>>,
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
        #[cfg(test)]
        let mut core = StreamCore::open_with_access_and_hook(
            dir.as_ref(),
            policy,
            options.evidence_access,
            options.sync_hook.clone(),
        )?;
        #[cfg(not(test))]
        let mut core = StreamCore::open_with_access(dir.as_ref(), policy, options.evidence_access)?;
        let open_added_bytes = core.open_added_bytes;
        let open_freed_bytes = core.open_freed_bytes;
        let open_sync_error = core.open_sync_error.take();
        let stats = Arc::new(WriterStats::default());
        if core.is_halted() {
            stats.halted.store(true, Ordering::Release);
        }
        if open_sync_error.is_some() {
            stats.sync_errors.fetch_add(1, Ordering::Relaxed);
        }
        let sync_state = Arc::new(Mutex::new(SyncState {
            epoch: core.epoch().to_owned(),
            synced_through: core.synced_through(),
            last_sync_error: open_sync_error,
        }));
        // Why a count bound as well: it caps per-message overhead for tiny records.
        let (tx, rx) = mpsc::sync_channel::<Msg>(options.channel_capacity.max(1));
        let (bg_tx, bg_rx) = mpsc::channel::<u64>();
        let dir: PathBuf = core.dir().to_path_buf();
        let policy = core.policy().clone();
        let w_stats = Arc::clone(&stats);
        let w_sync_state = Arc::clone(&sync_state);
        let flush_interval = options.flush_interval;
        let sync_interval = if options.sync_interval.is_zero() {
            Duration::ZERO
        } else {
            options.sync_interval.max(Duration::from_millis(10))
        };
        let monotonic_received = options.monotonic_received;
        let writer = std::thread::Builder::new()
            .name("vela-writer".into())
            .spawn(move || {
                writer_loop(
                    core,
                    &rx,
                    &bg_tx,
                    &w_stats,
                    &w_sync_state,
                    flush_interval,
                    sync_interval,
                    monotonic_received,
                )
            })?;
        let stop_background = Arc::new(AtomicBool::new(false));
        let retain_lock = Arc::new(Mutex::new(()));
        let bg = Background {
            dir: dir.clone(),
            policy,
            evidence_access: options.evidence_access,
            interval: options.maintain_interval,
            rate: options.compress_bytes_per_sec.max(1),
            queue_limit: options.max_queued_bytes,
            stats: Arc::clone(&stats),
            stop: Arc::clone(&stop_background),
            retain_lock: Arc::clone(&retain_lock),
            disk_budget: options.disk_budget.clone(),
        };
        let background = std::thread::Builder::new()
            .name("vela-background".into())
            .spawn(move || bg.run(&bg_rx))?;
        let max_record_bytes = options
            .max_record_bytes
            .min(crate::MAX_RECORD_LINE_BYTES.saturating_sub(64));
        Ok(Self {
            dir,
            evidence_access: options.evidence_access,
            open_added_bytes,
            open_freed_bytes,
            handle: LogHandle {
                tx,
                stats,
                max_queued_bytes: options.max_queued_bytes,
                max_record_bytes,
            },
            sync_state,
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
    pub fn write_record(&self, def: Arc<Definition>, record: &vela_core::LogRecord) -> bool {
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

    /// Current writer epoch identifier (rotates on open, restart, rollback, or recreation).
    #[must_use]
    pub fn epoch(&self) -> String {
        self.sync_state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .epoch
            .clone()
    }

    /// Durable watermark proven after ordered `data -> len -> dir` `fsync` in the current epoch.
    #[must_use]
    pub fn synced_through(&self) -> Option<LogPosition> {
        self.sync_state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .synced_through
            .clone()
    }

    /// Last durability sync error surfaced by this writer, if any.
    #[must_use]
    pub fn last_sync_error(&self) -> Option<String> {
        self.sync_state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .last_sync_error
            .clone()
    }

    /// Trigger an immediate ordered durability sync (`data -> len -> dir`) on the writer thread.
    pub fn sync_now(&self) -> Result<Option<LogPosition>, FsError> {
        if self.handle.stats.closed.load(Ordering::Acquire) {
            return Ok(self.synced_through());
        }
        self.sync_writer()
    }

    fn sync_writer(&self) -> Result<Option<LogPosition>, FsError> {
        let (ack_tx, ack_rx) = mpsc::sync_channel(1);
        if self.handle.tx.send(Msg::SyncNow(ack_tx)).is_err() {
            return Err(FsError::Io(std::io::Error::other(
                "writer thread exited during sync",
            )));
        }
        self.wake_writer();
        ack_rx
            .recv()
            .map_err(|_| FsError::Io(std::io::Error::other("writer thread exited during sync")))?
    }

    /// Take no more records, and sync those taken before.
    ///
    /// # Errors
    ///
    /// When records that were taken may not be durable.
    pub fn close(&self) -> Result<(), FsError> {
        self.handle.stats.close();
        self.sync_writer().map(|_| ())
    }

    /// Seal the active generation if it has been idle for `seal_idle_seconds` (>= 64 KiB,
    /// `seal_idle_seconds > 0`), queuing the sealed generation for background compression.
    pub fn seal_if_idle(&self) -> Result<bool, FsError> {
        if self.handle.stats.closed.load(Ordering::Acquire) {
            return Ok(false);
        }
        let (ack_tx, ack_rx) = mpsc::sync_channel(1);
        if self
            .handle
            .tx
            .send(Msg::SealIfIdle(now_epoch_ms(), ack_tx))
            .is_err()
        {
            return Ok(false);
        }
        self.wake_writer();
        ack_rx.recv().unwrap_or(Ok(false))
    }

    /// Synchronously validate, enqueue, and append a batch of OTLP records, returning per-item
    /// outcomes (distinguishing permanent `TooLarge`/`Invalid` from transient `QueueFull`/`WriteError`)
    /// and total serialized bytes written on success.
    #[must_use]
    pub fn write_batch_sync(
        &self,
        items: &[(Arc<Definition>, vela_core::LogRecord)],
    ) -> (Vec<WriteOutcome>, u64) {
        let (outcomes, bytes, _) = self.write_batch_sync_with_position(items);
        (outcomes, bytes)
    }

    /// Synchronously validate, enqueue, and append a batch of OTLP records, returning per-item
    /// outcomes, total serialized bytes written, and — ONLY when every item in `items` was
    /// cleanly accepted and appended — the bound writer-serialized [`LogPosition`] receipt.
    #[must_use]
    pub fn write_batch_sync_with_position(
        &self,
        items: &[(Arc<Definition>, vela_core::LogRecord)],
    ) -> (Vec<WriteOutcome>, u64, Option<LogPosition>) {
        let max_bytes = self.handle.max_record_bytes;
        self.write_lines(items.iter().map(|(def, record)| {
            let line = || StoredLine::new(record, max_bytes);
            (Arc::clone(def), line)
        }))
    }

    /// [`Self::write_batch_sync_with_position`] for records that are serialized
    /// already.
    #[must_use]
    pub fn write_lines_sync(
        &self,
        items: Vec<(Arc<Definition>, StoredLine)>,
    ) -> (Vec<WriteOutcome>, u64, Option<LogPosition>) {
        let max_bytes = self.handle.max_record_bytes;
        self.write_lines(items.into_iter().map(|(def, line)| {
            let fits = line.line.len() <= max_bytes;
            let line = move || fits.then_some(line).ok_or(WriteOutcome::TooLarge);
            (def, line)
        }))
    }

    fn write_lines<L: FnOnce() -> Result<StoredLine, WriteOutcome>>(
        &self,
        items: impl ExactSizeIterator<Item = (Arc<Definition>, L)>,
    ) -> (Vec<WriteOutcome>, u64, Option<LogPosition>) {
        let count = items.len();
        let stats = &self.handle.stats;
        let mut outcomes = vec![WriteOutcome::QueueFull; count];
        if stats.closed.load(Ordering::Acquire) {
            stats
                .dropped_closed
                .fetch_add(count as u64, Ordering::Relaxed);
            outcomes.fill(WriteOutcome::Closed);
            return (outcomes, 0, None);
        }

        // Deduplicate definition byte accounting across records sharing the same Arc<Definition>.
        let mut def_charges: std::collections::HashMap<
            usize,
            Result<Arc<DefCharge>, WriteOutcome>,
        > = std::collections::HashMap::new();
        let mut pending: Vec<Pending> = Vec::with_capacity(count);
        let mut pending_indices: Vec<usize> = Vec::with_capacity(count);
        let mut batch_line_bytes = 0_u64;

        for (idx, (def, line)) in items.enumerate() {
            let ptr = Arc::as_ptr(&def) as usize;
            let charge_res = def_charges.entry(ptr).or_insert_with(|| {
                let dbytes = estimate_def_bytes(&def);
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

            let stored = match line() {
                Ok(stored) => stored,
                Err(outcome) => {
                    let dropped = match outcome {
                        WriteOutcome::TooLarge => &stats.dropped_too_large,
                        _ => &stats.dropped_invalid,
                    };
                    dropped.fetch_add(1, Ordering::Relaxed);
                    outcomes[idx] = outcome;
                    continue;
                }
            };
            let len = stored.line.len() as u64 + 1;
            let before = stats.queued_bytes.fetch_add(len, Ordering::AcqRel);
            if before + len > self.handle.max_queued_bytes {
                stats.queued_bytes.fetch_sub(len, Ordering::AcqRel);
                stats.dropped_queue_full.fetch_add(1, Ordering::Relaxed);
                outcomes[idx] = WriteOutcome::QueueFull;
                continue;
            }
            batch_line_bytes = batch_line_bytes.saturating_add(len);
            pending.push(Pending {
                def: DefRef::Def(def),
                line: stored.line,
                received_span: Some((
                    stored.received_unix_nano,
                    stored.received_span.start,
                    stored.received_span.end,
                )),
                _def_charge: Some(def_charge),
            });
            pending_indices.push(idx);
        }
        // Release local HashMap refs so queued Pending items own the only remaining DefCharge refs.
        drop(def_charges);

        if pending.is_empty() {
            return (outcomes, 0, None);
        }

        let all_admitted = pending_indices.len() == count;
        let (ack_tx, ack_rx) = mpsc::sync_channel(1);
        let Some(sending) = stats.sending() else {
            stats
                .queued_bytes
                .fetch_sub(batch_line_bytes, Ordering::AcqRel);
            stats
                .dropped_closed
                .fetch_add(pending_indices.len() as u64, Ordering::Relaxed);
            for idx in pending_indices {
                outcomes[idx] = WriteOutcome::Closed;
            }
            return (outcomes, 0, None);
        };
        let sent = self
            .handle
            .tx
            .try_send(Msg::SyncBatch(pending, batch_line_bytes, ack_tx));
        drop(sending);
        match sent {
            Ok(()) => {
                stats
                    .enqueued
                    .fetch_add(pending_indices.len() as u64, Ordering::Relaxed);
                self.wake_writer();
                if let Ok(ack) = ack_rx.recv() {
                    let committed = ack.committed.min(pending_indices.len());
                    for &idx in &pending_indices[..committed] {
                        outcomes[idx] = if ack.synced {
                            WriteOutcome::Accepted
                        } else {
                            WriteOutcome::Unsynced
                        };
                    }
                    for &idx in &pending_indices[committed..] {
                        outcomes[idx] = WriteOutcome::WriteError;
                    }
                    let receipt =
                        if ack.synced && all_admitted && committed == pending_indices.len() {
                            ack.position
                        } else {
                            None
                        };
                    (outcomes, ack.written, receipt)
                } else {
                    for idx in pending_indices {
                        outcomes[idx] = WriteOutcome::Closed;
                    }
                    (outcomes, 0, None)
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
                (outcomes, 0, None)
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
        evict_segment_if_oldest_with_delta_access(&self.dir, expected_name, self.evidence_access)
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
        if compress_with_delta_budgeted_with_access(
            &self.dir,
            n,
            zstd_level,
            self.disk_budget.as_deref(),
            self.evidence_access,
        )
        .is_ok_and(|did| did)
        {
            return true;
        }
        // If compression was deferred or failed (tight global cap / ENOSPC), directly evict only
        // from the writer-pinned sealed generations (never a newer active generation, R7#2, R11#8).
        crate::store::evict_oldest_sealed_raw_in_with_delta_access(
            &self.dir,
            &sealed_gens,
            self.evidence_access,
        )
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
        let compress_res = compress_with_delta_budgeted_with_access(
            &self.dir,
            n,
            zstd_level,
            self.disk_budget.as_deref(),
            self.evidence_access,
        );
        if matches!(compress_res, Ok(true)) {
            return Ok((true, (0, 0)));
        }
        let evict_res = crate::store::evict_oldest_sealed_raw_in_with_delta_access(
            &self.dir,
            &sealed_gens,
            self.evidence_access,
        );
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
        crate::store::evict_sealed_raw_if_oldest_in_with_delta_access(
            &self.dir,
            &sealed_gens,
            Some(expected_name),
            self.evidence_access,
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
        crate::store::evict_oldest_sealed_raw_in_with_delta_access(
            &self.dir,
            &sealed_gens,
            self.evidence_access,
        )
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
        self.handle.stats.close();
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

enum SyncErrorUpdate {
    Keep,
    Clear,
    Set(String),
}

fn publish_sync_state(sync_state: &Mutex<SyncState>, core: &StreamCore, sync_err: SyncErrorUpdate) {
    let mut g = sync_state
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    core.epoch().clone_into(&mut g.epoch);
    g.synced_through = core.synced_through();
    match sync_err {
        SyncErrorUpdate::Keep => {}
        SyncErrorUpdate::Clear => g.last_sync_error = None,
        SyncErrorUpdate::Set(msg) => g.last_sync_error = Some(msg),
    }
}

fn clamp_pending_received(recs: &mut [Pending], last_received_ns: &mut u64) {
    use std::fmt::Write as _;
    let mut digits = String::new();
    for rec in recs {
        let Some((received, start, end)) = rec.received_span else {
            continue;
        };
        if received < *last_received_ns {
            digits.clear();
            let _ = write!(&mut digits, "{last_received_ns}");
            rec.line
                .splice(start..end, digits.as_bytes().iter().copied());
            rec.received_span = Some((*last_received_ns, start, start + digits.len()));
        } else {
            *last_received_ns = received;
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn writer_loop(
    mut core: StreamCore,
    rx: &Receiver<Msg>,
    bg_tx: &mpsc::Sender<u64>,
    stats: &WriterStats,
    sync_state: &Mutex<SyncState>,
    flush_interval: Duration,
    sync_interval: Duration,
    monotonic_received: bool,
) -> StreamCore {
    let mut buf: Vec<Pending> = Vec::with_capacity(1024);
    let mut buf_bytes = 0_usize;
    let mut deadline = Instant::now() + flush_interval;
    let mut sync_deadline: Option<Instant> = None;
    let mut last_received_ns = 0_u64;

    let per_batch_sync = sync_interval.is_zero();
    let arm_sync_deadline = |core: &StreamCore, sync_deadline: &mut Option<Instant>| {
        if core.has_unsynced_data() {
            if per_batch_sync {
                *sync_deadline = Some(Instant::now());
            } else if sync_deadline.is_none() {
                *sync_deadline = Some(Instant::now() + sync_interval);
            }
        } else {
            *sync_deadline = None;
        }
    };

    let flush = |core: &mut StreamCore,
                 buf: &mut Vec<Pending>,
                 buf_bytes: &mut usize,
                 sync_deadline: &mut Option<Instant>,
                 last_received_ns: &mut u64| {
        let now_ms = now_epoch_ms();
        if !buf.is_empty() {
            if monotonic_received {
                clamp_pending_received(buf, last_received_ns);
            }
            let prev_epoch = core.epoch().to_owned();
            if core.append_records(buf, now_ms).is_err() {
                // Disk full or similar: drop this batch, keep running.
                stats
                    .dropped_write_error
                    .fetch_add(buf.len() as u64, Ordering::Relaxed);
                publish_sync_state(sync_state, core, SyncErrorUpdate::Keep);
            } else if core.epoch() != prev_epoch {
                publish_sync_state(sync_state, core, SyncErrorUpdate::Keep);
            }
            for n in core.drain_finished() {
                let _ = bg_tx.send(n);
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
        if core.rotation_due(now_ms) {
            match core.rotate() {
                Ok(Some(n)) => {
                    publish_sync_state(sync_state, core, SyncErrorUpdate::Clear);
                    let _ = bg_tx.send(n);
                }
                Ok(None) => {}
                Err(err) => {
                    stats.sync_errors.fetch_add(1, Ordering::Relaxed);
                    publish_sync_state(sync_state, core, SyncErrorUpdate::Set(err.to_string()));
                }
            }
        }
        if core.is_halted() {
            stats.halted.store(true, Ordering::Release);
        }
        arm_sync_deadline(core, sync_deadline);
    };

    let run_grouped_sync = |core: &mut StreamCore,
                            sync_deadline: &mut Option<Instant>|
     -> Result<Option<LogPosition>, FsError> {
        match core.sync_active() {
            Ok(pos) => {
                publish_sync_state(sync_state, core, SyncErrorUpdate::Clear);
                *sync_deadline = None;
                Ok(pos)
            }
            Err(err) => {
                stats.sync_errors.fetch_add(1, Ordering::Relaxed);
                publish_sync_state(sync_state, core, SyncErrorUpdate::Set(err.to_string()));
                *sync_deadline = if core.has_unsynced_data() {
                    Some(Instant::now() + sync_interval)
                } else {
                    None
                };
                Err(err)
            }
        }
    };

    // Why poll instead of blocking on the channel: a receiver blocked in
    // `recv` makes every `log` call wake it (a futex syscall and a context
    // switch per record). Parked between polls, the writer is woken only by
    // `flush` and shutdown, and producers never make a syscall.
    let poll = if per_batch_sync {
        flush_interval.min(Duration::from_millis(50))
    } else {
        flush_interval
            .min(sync_interval)
            .min(Duration::from_millis(50))
    };
    loop {
        loop {
            // Never allow continuous ingestion traffic to starve `sync_deadline` (#4).
            if sync_deadline.is_some_and(|dl| Instant::now() >= dl) {
                flush(
                    &mut core,
                    &mut buf,
                    &mut buf_bytes,
                    &mut sync_deadline,
                    &mut last_received_ns,
                );
                let _ = run_grouped_sync(&mut core, &mut sync_deadline);
                deadline = Instant::now() + flush_interval;
            }
            match rx.try_recv() {
                Ok(Msg::Line(rec)) => {
                    buf_bytes += rec.line.len() + 1;
                    buf.push(rec);
                    // A queue that never empties still flushes and syncs on time.
                    let now = Instant::now();
                    let sync_due = sync_deadline.is_some_and(|dl| now >= dl);
                    if buf_bytes >= MAX_BATCH_BYTES
                        || sync_due
                        || (buf.len().is_multiple_of(256) && now >= deadline)
                    {
                        flush(
                            &mut core,
                            &mut buf,
                            &mut buf_bytes,
                            &mut sync_deadline,
                            &mut last_received_ns,
                        );
                        deadline = Instant::now() + flush_interval;
                        if sync_deadline.is_some_and(|dl| Instant::now() >= dl) {
                            let _ = run_grouped_sync(&mut core, &mut sync_deadline);
                        }
                    }
                }
                Ok(Msg::SyncBatch(mut batch, batch_bytes, ack)) => {
                    flush(
                        &mut core,
                        &mut buf,
                        &mut buf_bytes,
                        &mut sync_deadline,
                        &mut last_received_ns,
                    );
                    if monotonic_received {
                        clamp_pending_received(&mut batch, &mut last_received_ns);
                    }
                    let now_ms = now_epoch_ms();
                    let prev_epoch = core.epoch().to_owned();
                    let total_batch = batch.len();
                    let (committed, written, position, res) =
                        core.append_records_counted_with_pos(&batch, now_ms);
                    if core.is_halted() {
                        stats.halted.store(true, Ordering::Release);
                    }
                    if res.is_err() || core.epoch() != prev_epoch {
                        publish_sync_state(sync_state, &core, SyncErrorUpdate::Keep);
                    }
                    for n in core.drain_finished() {
                        let _ = bg_tx.send(n);
                    }
                    let failed = total_batch.saturating_sub(committed);
                    if failed > 0 {
                        stats
                            .dropped_write_error
                            .fetch_add(failed as u64, Ordering::Relaxed);
                    }
                    stats.queued_bytes.fetch_sub(batch_bytes, Ordering::AcqRel);
                    drop(batch);
                    if core.rotation_due(now_ms) {
                        match core.rotate() {
                            Ok(Some(n)) => {
                                publish_sync_state(sync_state, &core, SyncErrorUpdate::Clear);
                                let _ = bg_tx.send(n);
                            }
                            Ok(None) => {}
                            Err(err) => {
                                stats.sync_errors.fetch_add(1, Ordering::Relaxed);
                                publish_sync_state(
                                    sync_state,
                                    &core,
                                    SyncErrorUpdate::Set(err.to_string()),
                                );
                            }
                        }
                    }
                    arm_sync_deadline(&core, &mut sync_deadline);
                    let synced = !per_batch_sync
                        || !core.has_unsynced_data()
                        || run_grouped_sync(&mut core, &mut sync_deadline).is_ok();
                    let _ = ack.send(SyncBatchAck {
                        committed,
                        written,
                        position,
                        synced,
                    });
                    if !per_batch_sync && sync_deadline.is_some_and(|dl| Instant::now() >= dl) {
                        let _ = run_grouped_sync(&mut core, &mut sync_deadline);
                    }
                }
                Ok(Msg::Flush(ack)) => {
                    flush(
                        &mut core,
                        &mut buf,
                        &mut buf_bytes,
                        &mut sync_deadline,
                        &mut last_received_ns,
                    );
                    let _ = ack.send(());
                }
                Ok(Msg::SyncNow(ack)) => {
                    flush(
                        &mut core,
                        &mut buf,
                        &mut buf_bytes,
                        &mut sync_deadline,
                        &mut last_received_ns,
                    );
                    let res = run_grouped_sync(&mut core, &mut sync_deadline);
                    let _ = ack.send(res);
                }
                Ok(Msg::SealIfIdle(now_ms, ack)) => {
                    if buf.is_empty() {
                        let res = match core.seal_if_idle(now_ms) {
                            Ok(Some(n)) => {
                                publish_sync_state(sync_state, &core, SyncErrorUpdate::Clear);
                                arm_sync_deadline(&core, &mut sync_deadline);
                                let _ = bg_tx.send(n);
                                Ok(true)
                            }
                            Ok(None) => Ok(false),
                            Err(err) => {
                                stats.sync_errors.fetch_add(1, Ordering::Relaxed);
                                publish_sync_state(
                                    sync_state,
                                    &core,
                                    SyncErrorUpdate::Set(err.to_string()),
                                );
                                Err(err)
                            }
                        };
                        if core.is_halted() {
                            stats.halted.store(true, Ordering::Release);
                        }
                        let _ = ack.send(res);
                    } else {
                        let _ = ack.send(Ok(false));
                    }
                }
                Ok(Msg::ForceRotate(ack)) => {
                    flush(
                        &mut core,
                        &mut buf,
                        &mut buf_bytes,
                        &mut sync_deadline,
                        &mut last_received_ns,
                    );
                    let zstd_level = core.policy().zstd_level;
                    let rotated = match core.rotate() {
                        Ok(opt) => {
                            publish_sync_state(sync_state, &core, SyncErrorUpdate::Clear);
                            arm_sync_deadline(&core, &mut sync_deadline);
                            Ok(opt.map(|n| {
                                let sealed = core.sealed_raw_gens();
                                (n, zstd_level, sealed)
                            }))
                        }
                        Err(err) => {
                            stats.sync_errors.fetch_add(1, Ordering::Relaxed);
                            publish_sync_state(
                                sync_state,
                                &core,
                                SyncErrorUpdate::Set(err.to_string()),
                            );
                            Err(err)
                        }
                    };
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
                            Msg::SyncBatch(mut batch, batch_bytes, ack) => {
                                flush(
                                    &mut core,
                                    &mut buf,
                                    &mut buf_bytes,
                                    &mut sync_deadline,
                                    &mut last_received_ns,
                                );
                                if monotonic_received {
                                    clamp_pending_received(&mut batch, &mut last_received_ns);
                                }
                                let now_ms = now_epoch_ms();
                                let total_batch = batch.len();
                                let (committed, written, position, res) =
                                    core.append_records_counted_with_pos(&batch, now_ms);
                                if res.is_err() {
                                    publish_sync_state(sync_state, &core, SyncErrorUpdate::Keep);
                                }
                                let failed = total_batch.saturating_sub(committed);
                                if failed > 0 {
                                    stats
                                        .dropped_write_error
                                        .fetch_add(failed as u64, Ordering::Relaxed);
                                }
                                stats.queued_bytes.fetch_sub(batch_bytes, Ordering::AcqRel);
                                drop(batch);
                                arm_sync_deadline(&core, &mut sync_deadline);
                                let synced = !per_batch_sync
                                    || !core.has_unsynced_data()
                                    || run_grouped_sync(&mut core, &mut sync_deadline).is_ok();
                                let _ = ack.send(SyncBatchAck {
                                    committed,
                                    written,
                                    position,
                                    synced,
                                });
                            }
                            Msg::Flush(ack) => {
                                flush(
                                    &mut core,
                                    &mut buf,
                                    &mut buf_bytes,
                                    &mut sync_deadline,
                                    &mut last_received_ns,
                                );
                                let _ = ack.send(());
                            }
                            Msg::SyncNow(ack) => {
                                flush(
                                    &mut core,
                                    &mut buf,
                                    &mut buf_bytes,
                                    &mut sync_deadline,
                                    &mut last_received_ns,
                                );
                                let res = run_grouped_sync(&mut core, &mut sync_deadline);
                                let _ = ack.send(res);
                            }
                            Msg::SealIfIdle(_, ack) => {
                                let _ = ack.send(Ok(false));
                            }
                            Msg::ForceRotate(ack) => {
                                flush(
                                    &mut core,
                                    &mut buf,
                                    &mut buf_bytes,
                                    &mut sync_deadline,
                                    &mut last_received_ns,
                                );
                                let _ = ack.send(Ok(None));
                            }
                            Msg::SealedRawGens(ack) => {
                                let _ = ack.send(Vec::new());
                            }
                            Msg::Shutdown => {}
                        }
                    }
                    flush(
                        &mut core,
                        &mut buf,
                        &mut buf_bytes,
                        &mut sync_deadline,
                        &mut last_received_ns,
                    );
                    let _ = run_grouped_sync(&mut core, &mut sync_deadline);
                    return core;
                }
            }
        }
        let now = Instant::now();
        if now >= deadline {
            flush(
                &mut core,
                &mut buf,
                &mut buf_bytes,
                &mut sync_deadline,
                &mut last_received_ns,
            );
            deadline = Instant::now() + flush_interval;
        }
        if let Some(sd) = sync_deadline
            && Instant::now() >= sd
        {
            let _ = run_grouped_sync(&mut core, &mut sync_deadline);
        }
        let mut wait = poll.min(deadline.saturating_duration_since(Instant::now()));
        if let Some(sd) = sync_deadline {
            wait = wait.min(sd.saturating_duration_since(Instant::now()));
        }
        std::thread::park_timeout(wait);
    }
}

struct Background {
    dir: PathBuf,
    policy: Policy,
    evidence_access: EvidenceAccess,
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
        match retain_with_delta_with_access(
            &self.dir,
            &self.policy,
            now_epoch_ms(),
            self.evidence_access,
        ) {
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
        let mut asked = None;
        let mut turn = None;
        while !self.stopping() {
            if self.stats.queued_bytes.load(Ordering::Relaxed) <= self.queue_limit / 2 {
                let waited = asked.get_or_insert_with(Instant::now).elapsed();
                turn = match &self.disk_budget {
                    Some(hook) => hook.start_background(waited),
                    None => Some(Box::new(()) as Box<_>),
                };
                if turn.is_some() {
                    break;
                }
            }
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
        if self.stopping() {
            return;
        }
        let cpu = vela_compute::cpu_time(true);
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
            let _ = compress_with_delta_budgeted_with_access(
                &self.dir,
                n,
                self.policy.zstd_level,
                self.disk_budget.as_deref(),
                self.evidence_access,
            );
            self.run_retain();
        }
        drop(turn);
        let cpu = vela_compute::cpu_time(true).saturating_sub(cpu);
        let pause = self
            .disk_budget
            .as_ref()
            .and_then(|hook| hook.rest(raw, cpu))
            .unwrap_or_else(|| Duration::from_secs_f64(raw as f64 / self.rate as f64));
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
