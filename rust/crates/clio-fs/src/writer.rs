//! Non-blocking writer for applications: the caller only serializes and enqueues.
//!
//! A writer thread appends queued records once per `flush_interval` (no `fsync`
//! on that path); a background thread compresses finished files and applies
//! retention. If the queue is full, records are dropped and counted — logging
//! never slows the application.

use crate::store::{StreamCore, compress, retain};
use crate::{FsError, Policy, now_epoch_ms};
use clio_core::Record;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::mpsc::{self, Receiver, RecvTimeoutError, SyncSender, TrySendError};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

/// Tunables for [`AsyncLogWriter`].
#[derive(Debug, Clone)]
pub struct WriterOptions {
    /// How often queued records are appended to the active file.
    pub flush_interval: Duration,
    /// Approximate memory bound for queued records; beyond it records are dropped.
    pub max_queued_bytes: u64,
    /// How often retention runs in the background.
    pub maintain_interval: Duration,
}

impl Default for WriterOptions {
    fn default() -> Self {
        Self {
            flush_interval: Duration::from_secs(1),
            max_queued_bytes: 32 * 1024 * 1024,
            maintain_interval: Duration::from_mins(1),
        }
    }
}

/// Counters shared by all handles.
#[derive(Debug, Default)]
pub struct WriterStats {
    pub enqueued: AtomicU64,
    pub dropped_queue_full: AtomicU64,
    pub dropped_write_error: AtomicU64,
    pub queued_bytes: AtomicU64,
}

enum Msg {
    Line(Vec<u8>),
    Flush(SyncSender<()>),
    Shutdown,
}

/// Cheap, cloneable handle used by application threads.
#[derive(Clone)]
pub struct LogHandle {
    tx: SyncSender<Msg>,
    stats: Arc<WriterStats>,
    max_queued_bytes: u64,
}

impl LogHandle {
    /// Enqueue one record. Never blocks and never performs I/O; returns `false`
    /// if the record was dropped because the queue is full or the writer stopped.
    #[must_use = "a `false` result means the record was dropped"]
    pub fn log(&self, record: &Record) -> bool {
        let Ok(mut line) = serde_json::to_vec(record) else {
            return false;
        };
        line.push(b'\n');
        let len = line.len() as u64;
        if self.stats.queued_bytes.load(Ordering::Relaxed) + len > self.max_queued_bytes {
            self.stats
                .dropped_queue_full
                .fetch_add(1, Ordering::Relaxed);
            return false;
        }
        match self.tx.try_send(Msg::Line(line)) {
            Ok(()) => {
                self.stats.queued_bytes.fetch_add(len, Ordering::Relaxed);
                self.stats.enqueued.fetch_add(1, Ordering::Relaxed);
                true
            }
            Err(TrySendError::Full(_) | TrySendError::Disconnected(_)) => {
                self.stats
                    .dropped_queue_full
                    .fetch_add(1, Ordering::Relaxed);
                false
            }
        }
    }

    #[must_use]
    pub fn stats(&self) -> &WriterStats {
        &self.stats
    }
}

/// Owns a stream directory and its writer and background threads.
pub struct AsyncLogWriter {
    handle: LogHandle,
    writer: Option<JoinHandle<()>>,
    background: Option<JoinHandle<()>>,
}

impl AsyncLogWriter {
    /// Become the owner of `dir` (fails with [`FsError::StreamBusy`] if another
    /// process owns it) and start the threads.
    pub fn open(
        dir: impl AsRef<Path>,
        policy: Option<Policy>,
        options: &WriterOptions,
    ) -> Result<Self, FsError> {
        let mut core = StreamCore::open(dir.as_ref(), policy)?;
        let stats = Arc::new(WriterStats::default());
        // Why a count bound as well: it caps per-message overhead for tiny records.
        let (tx, rx) = mpsc::sync_channel::<Msg>(65_536);
        let (bg_tx, bg_rx) = mpsc::channel::<u64>();
        for n in std::mem::take(&mut core.finished) {
            let _ = bg_tx.send(n);
        }
        let dir: PathBuf = core.dir().to_path_buf();
        let policy = core.policy().clone();
        let w_stats = Arc::clone(&stats);
        let flush_interval = options.flush_interval;
        let writer = std::thread::Builder::new()
            .name("clio-writer".into())
            .spawn(move || writer_loop(core, &rx, &bg_tx, &w_stats, flush_interval))?;
        let maintain_interval = options.maintain_interval;
        let background = std::thread::Builder::new()
            .name("clio-background".into())
            .spawn(move || background_loop(&dir, &policy, &bg_rx, maintain_interval))?;
        Ok(Self {
            handle: LogHandle {
                tx,
                stats,
                max_queued_bytes: options.max_queued_bytes,
            },
            writer: Some(writer),
            background: Some(background),
        })
    }

    #[must_use]
    pub fn handle(&self) -> LogHandle {
        self.handle.clone()
    }

    /// Append everything queued so far (blocks until the writer thread did it).
    pub fn flush(&self) {
        let (ack_tx, ack_rx) = mpsc::sync_channel(1);
        if self.handle.tx.send(Msg::Flush(ack_tx)).is_ok() {
            let _ = ack_rx.recv();
        }
    }
}

impl Drop for AsyncLogWriter {
    fn drop(&mut self) {
        // Why an explicit message: cloned handles keep the channel open, so the
        // writer cannot rely on disconnection to stop. It flushes, then exits;
        // dropping its end of the background channel stops the background thread.
        let _ = self.handle.tx.send(Msg::Shutdown);
        if let Some(w) = self.writer.take() {
            let _ = w.join();
        }
        if let Some(b) = self.background.take() {
            let _ = b.join();
        }
    }
}

fn writer_loop(
    mut core: StreamCore,
    rx: &Receiver<Msg>,
    bg_tx: &mpsc::Sender<u64>,
    stats: &WriterStats,
    flush_interval: Duration,
) {
    let mut buf: Vec<u8> = Vec::with_capacity(64 * 1024);
    let mut pending = 0_u64;
    let mut deadline = Instant::now() + flush_interval;
    let flush = |core: &mut StreamCore, buf: &mut Vec<u8>, pending: &mut u64| {
        let now_ms = now_epoch_ms();
        if !buf.is_empty() {
            if core.append(buf, now_ms).is_err() {
                // Disk full or similar: drop this batch, keep running.
                stats
                    .dropped_write_error
                    .fetch_add(*pending, Ordering::Relaxed);
            }
            stats
                .queued_bytes
                .fetch_sub(buf.len() as u64, Ordering::Relaxed);
            buf.clear();
            *pending = 0;
        }
        if core.rotation_due(now_ms)
            && let Ok(Some(n)) = core.rotate()
        {
            let _ = bg_tx.send(n);
        }
    };
    loop {
        let timeout = deadline.saturating_duration_since(Instant::now());
        match rx.recv_timeout(timeout) {
            Ok(Msg::Line(line)) => {
                buf.extend_from_slice(&line);
                pending += 1;
            }
            Ok(Msg::Flush(ack)) => {
                flush(&mut core, &mut buf, &mut pending);
                let _ = ack.send(());
            }
            Err(RecvTimeoutError::Timeout) => {
                flush(&mut core, &mut buf, &mut pending);
                deadline = Instant::now() + flush_interval;
            }
            Ok(Msg::Shutdown) | Err(RecvTimeoutError::Disconnected) => {
                flush(&mut core, &mut buf, &mut pending);
                // The active file stays as is; the next owner compresses it.
                return;
            }
        }
    }
}

fn background_loop(dir: &Path, policy: &Policy, rx: &Receiver<u64>, interval: Duration) {
    let mut next_retain = Instant::now();
    loop {
        match rx.recv_timeout(Duration::from_secs(1)) {
            Ok(n) => {
                let _ = compress(dir, n, policy.zstd_level);
                // Reclaim space right away so a burst cannot outrun retention.
                let _ = retain(dir, policy, now_epoch_ms());
            }
            Err(RecvTimeoutError::Timeout) => {}
            Err(RecvTimeoutError::Disconnected) => return,
        }
        if Instant::now() >= next_retain {
            let _ = retain(dir, policy, now_epoch_ms());
            next_retain = Instant::now() + interval;
        }
    }
}
