//! The single-owner stream: append, rotate, compress, recover, retain.
//!
//! Why a single owner: the legacy (0.1) store let `vela maintain` rename `active.jsonl` while a
//! writer still held a buffered handle, so later writes went into a file that was
//! then compressed and deleted. Now only the process holding `owner.lock`
//! creates, renames, or deletes files, and the active file is never renamed.

use crate::blocks::BlocksBuilder;
use crate::col::file::{Target, Writer};
use crate::fs_security;
#[cfg(any(test, feature = "legacy-writer"))]
use crate::layout::seg_name;
use crate::layout::{self, LOCK_FILE, StoreName, active_name, idx_name, parse_store_name};
use crate::summary::SummaryBuilder;
use crate::summary::Written;
use crate::{FsError, MaintainReport, POLICY_FILE, Policy, SegmentMeta, now_epoch_ms};
use sha2::{Digest, Sha256};
use std::collections::{BTreeSet, HashMap, HashSet};
use std::fs::{self, File};
use std::io::{self, BufRead, BufReader, Read, Write};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, OnceLock, Weak};
use vela_core::{DecodedLine, Definition, LineDecoder, LocalSink, LogRecord, Row, SinkHealth};

/// Maximum serialized NDJSON line length (including `"res":<id>` and trailing newline) accepted
/// on admission, matching the bounded streaming reader and compressor limit (R17#12).
pub const MAX_RECORD_LINE_BYTES: usize = 2 * 1024 * 1024;
const MAX_RES_SUFFIX_BYTES: usize = 32;

/// Durable or committed append position within a single stream and writer epoch.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct LogPosition {
    pub epoch: String,
    pub generation: u64,
    pub end_byte: u64,
}

impl LogPosition {
    /// Return `true` iff `self` (a synced watermark) proves durability of `receipt`
    /// within the same writer epoch. Never compares across epochs.
    #[must_use]
    pub fn covers(&self, receipt: &Self) -> bool {
        self.epoch == receipt.epoch
            && (self.generation, self.end_byte) >= (receipt.generation, receipt.end_byte)
    }
}

static WRITER_EPOCH_SEQ: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);

pub(crate) fn generate_writer_epoch() -> String {
    let seq = WRITER_EPOCH_SEQ.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let pid = u64::from(std::process::id());
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_nanos() as u64);
    let mut rand_bytes = [0u8; 16];
    #[cfg(target_os = "linux")]
    {
        let _ = unsafe {
            libc::getrandom(
                rand_bytes.as_mut_ptr().cast::<libc::c_void>(),
                rand_bytes.len(),
                0,
            )
        };
    }
    let r0 = u64::from_le_bytes(rand_bytes[..8].try_into().expect("8 bytes"));
    let r1 = u64::from_le_bytes(rand_bytes[8..16].try_into().expect("8 bytes"));
    let mix = |mut x: u64| -> u64 {
        x = (x ^ (x >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        x = (x ^ (x >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        x ^ (x >> 31)
    };
    let hi = mix(r0 ^ seq.wrapping_mul(0x9e37_79b9_7f4a_7c15) ^ nanos);
    let lo = mix(r1 ^ pid.wrapping_mul(0xbf58_476d_1ce4_e5b9) ^ seq.rotate_left(17));
    format!("{hi:016x}{lo:016x}")
}

#[cfg(test)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum SyncStage {
    Data,
    Len,
    Dir,
}

#[cfg(test)]
pub(crate) type SyncHook = Arc<dyn Fn(SyncStage) -> io::Result<()> + Send + Sync>;

/// Owner state of one stream directory. Holds the `owner.lock` for its lifetime.
pub(crate) struct StreamCore {
    dir: PathBuf,
    policy: Policy,
    access: fs_security::EvidenceAccess,
    _lock: File,
    active: Option<Active>,
    next_n: Option<u64>,
    /// Unique writer epoch; rotates on open, restart, rollback, or stream recreation.
    epoch: String,
    marker_pending: bool,
    next_ordinal: u64,
    /// Monotonic durable `(generation, end_byte)` proven after `data -> len -> dir` sync in `epoch`.
    synced_through: Option<(u64, u64)>,
    /// True whenever committed bytes exist in the current `active` file beyond `synced_through`.
    dirty_since_sync: bool,
    #[cfg(test)]
    sync_hook: Option<SyncHook>,
    /// Finished active files (rotated, or left by a crashed owner) awaiting compression.
    pub(crate) finished: Vec<u64>,
    /// Definition ids by canonical definition JSON.
    def_ids: HashMap<String, u32>,
    /// Bytes held by `def_ids` keys (canonical definition JSON).
    def_key_bytes: usize,
    /// Weak pointer cache by `Arc` address; drops automatically when caller releases `Arc`.
    ptr_ids: HashMap<usize, (Weak<Definition>, u32)>,
    /// Ids of the service-only definitions of the legacy-row write API.
    service_ids: HashMap<String, u32>,
    next_def_id: u64,
    /// Definitions already written into the current active file.
    file_defs: HashSet<u32>,
    /// Set true if a failed append could neither truncate nor persist a `.len` boundary (#1).
    halted: bool,
    /// Net metadata bytes added during `open` (e.g. policy file or `.len` sidecar migration, R9#12).
    pub(crate) open_added_bytes: u64,
    /// Bytes freed during `open` recovery (e.g. crash temps, duplicate raw copies, R17#14).
    pub(crate) open_freed_bytes: u64,
    /// Diagnostic error recorded if the startup reopen durability sync barrier failed (#6 / #2).
    pub(crate) open_sync_error: Option<String>,
}

/// Which resource/scope a pending record belongs to.
#[derive(Debug, Clone)]
pub(crate) enum DefRef {
    None,
    /// Only `service.name` (the legacy-row API); resolved by the owner.
    Service(String),
    Def(Arc<Definition>),
}

/// RAII accounting token for a queued definition's byte footprint.
/// Decrements `WriterStats::queued_bytes` when the last queued reference drops.
#[derive(Debug)]
pub(crate) struct DefCharge {
    pub(crate) bytes: u64,
    pub(crate) stats: Arc<crate::writer::WriterStats>,
}

impl Drop for DefCharge {
    fn drop(&mut self) {
        self.stats
            .queued_bytes
            .fetch_sub(self.bytes, std::sync::atomic::Ordering::AcqRel);
    }
}

/// A serialized `record` JSON object (no `res`, no newline) and its definition.
#[derive(Debug, Clone)]
pub(crate) struct Pending {
    pub(crate) def: DefRef,
    pub(crate) line: Vec<u8>,
    /// Optional `(received_unix_nano, digits_start, digits_end)` byte range inside `line`
    /// used by `AsyncLogWriter` when `monotonic_received` clamping is enabled.
    pub(crate) received_span: Option<(u64, usize, usize)>,
    pub(crate) _def_charge: Option<Arc<DefCharge>>,
}

use crate::layout::HALTED_FILE;

struct Active {
    n: u64,
    file: File,
    len_file: File,
    len_slot: u8,
    /// Slot holding the last durably fsynced committed length (`synced_len`).
    /// Never overwritten until a newer length is durably synced in the opposite slot.
    synced_slot: u8,
    synced_len: u64,
    bytes: u64,
    opened_ms: u64,
    /// When a record was last appended, for idle sealing.
    last_append_ms: u64,
    /// Set if any durability sync barrier fails on this active generation; prevents retrying
    /// `sync_all` after kernel writeback discards dirty pages and falsely certifying lost writes.
    sync_poisoned: bool,
}

impl Active {
    fn persist_committed_len(&mut self, new_len: u64) -> io::Result<()> {
        // Always write unsynced updates into the slot opposite `synced_slot` so the
        // durably synced boundary in `synced_slot` is preserved across repeated unsynced
        // appends and slot reuse.
        let target_slot = 1 - self.synced_slot;
        let offset = u64::from(target_slot) * (layout::LEN_SLOT_BYTES as u64);
        let slot = layout::encode_committed_len_slot(new_len);
        std::io::Seek::seek(&mut self.len_file, std::io::SeekFrom::Start(offset))?;
        self.len_file.write_all(&slot)?;
        self.len_slot = target_slot;
        Ok(())
    }
}

pub(crate) fn create_dir_with_access(
    dir: &Path,
    access: fs_security::EvidenceAccess,
) -> io::Result<()> {
    fs_security::ensure_dir_with_access(dir, access)
}

pub(crate) fn sync_dir_checked(dir: &Path) -> Result<(), FsError> {
    fs_security::sync_dir(dir)?;
    Ok(())
}

pub(crate) fn sync_dir(dir: &Path) {
    let _ = fs_security::sync_dir(dir);
}

/// A legacy (0.1) directory (shared `active.jsonl` or legacy segment sidecars).
pub fn is_legacy_stream_dir(dir: &Path) -> Result<bool, FsError> {
    is_legacy_dir(dir)
}

fn is_legacy_dir(dir: &Path) -> Result<bool, FsError> {
    for entry in fs::read_dir(dir)? {
        let Ok(name) = entry?.file_name().into_string() else {
            continue;
        };
        if name == layout::LEGACY_ACTIVE || layout::legacy_payload_for_meta(&name).is_some() {
            return Ok(true);
        }
    }
    Ok(false)
}

fn load_or_store_policy(
    dir: &Path,
    policy: Option<Policy>,
    access: fs_security::EvidenceAccess,
) -> Result<Policy, FsError> {
    let path = dir.join(POLICY_FILE);
    match policy {
        Some(p) => {
            p.validate()?;
            crate::atomic_write_json_with_access(&path, &p, access)?;
            Ok(p)
        }
        None if path.exists() => {
            let p: Policy = serde_json::from_slice(&fs_security::read_private_file(&path)?)?;
            p.validate()?;
            Ok(p)
        }
        None => {
            let p = Policy::default();
            crate::atomic_write_json_with_access(&path, &p, access)?;
            Ok(p)
        }
    }
}

impl StreamCore {
    /// Become the owner of `dir` and run startup recovery (private `0700`/`0600` default).
    #[cfg(test)]
    pub(crate) fn open(dir: &Path, policy: Option<Policy>) -> Result<Self, FsError> {
        Self::open_with_access(dir, policy, fs_security::EvidenceAccess::Private)
    }

    /// Become the owner of `dir` with the specified [`fs_security::EvidenceAccess`] policy.
    pub(crate) fn open_with_access(
        dir: &Path,
        policy: Option<Policy>,
        access: fs_security::EvidenceAccess,
    ) -> Result<Self, FsError> {
        #[cfg(test)]
        {
            Self::open_with_access_and_hook(dir, policy, access, None)
        }
        #[cfg(not(test))]
        {
            Self::open_with_access_inner(dir, policy, access)
        }
    }

    #[cfg(test)]
    pub(crate) fn open_with_access_and_hook(
        dir: &Path,
        policy: Option<Policy>,
        access: fs_security::EvidenceAccess,
        sync_hook: Option<SyncHook>,
    ) -> Result<Self, FsError> {
        Self::open_with_access_inner(dir, policy, access, sync_hook)
    }

    fn open_with_access_inner(
        dir: &Path,
        policy: Option<Policy>,
        access: fs_security::EvidenceAccess,
        #[cfg(test)] sync_hook: Option<SyncHook>,
    ) -> Result<Self, FsError> {
        // Inspect existing directories read-only BEFORE lock creation or permission changes
        // so read-only legacy 0.1 stream directories are never modified (R15#24) and live
        // streams owned by another process never have their permissions revoked (#7).
        let dir_exists = fs_security::validate_dir_read_only(dir)?;
        if dir_exists && is_legacy_dir(dir)? {
            return Err(FsError::LegacyLayout);
        }
        let lock = if dir_exists {
            // Verify ancestors read-only (non-mutating), acquire `owner.lock` FIRST, and only
            // verify/apply directory access AFTER holding the exclusive owner lock (#7).
            let _ = fs_security::validate_ancestor_chain_read_only(dir, false)?;
            let lock = fs_security::open_private_file_rw(&dir.join(LOCK_FILE), true)?;
            match lock.try_lock() {
                Ok(()) => {}
                Err(fs::TryLockError::WouldBlock) => return Err(FsError::StreamBusy),
                Err(fs::TryLockError::Error(err)) => return Err(err.into()),
            }
            create_dir_with_access(dir, access)?;
            lock
        } else {
            create_dir_with_access(dir, access)?;
            // Writer lock ALWAYS remains strictly private (`0600`).
            let lock = fs_security::open_private_file_rw(&dir.join(LOCK_FILE), true)?;
            match lock.try_lock() {
                Ok(()) => {}
                Err(fs::TryLockError::WouldBlock) => return Err(FsError::StreamBusy),
                Err(fs::TryLockError::Error(err)) => return Err(err.into()),
            }
            lock
        };
        if is_legacy_dir(dir)? {
            return Err(FsError::LegacyLayout);
        }
        let old_policy_len = fs::symlink_metadata(dir.join(POLICY_FILE)).map_or(0, |m| m.len());
        let policy = load_or_store_policy(dir, policy, access)?;
        let new_policy_len = fs::symlink_metadata(dir.join(POLICY_FILE)).map_or(0, |m| m.len());
        let mut core = Self {
            dir: dir.to_path_buf(),
            policy,
            access,
            _lock: lock,
            active: None,
            next_n: Some(1),
            epoch: generate_writer_epoch(),
            marker_pending: true,
            next_ordinal: 0,
            synced_through: None,
            dirty_since_sync: false,
            #[cfg(test)]
            sync_hook,
            finished: Vec::new(),
            def_ids: HashMap::new(),
            def_key_bytes: 0,
            ptr_ids: HashMap::new(),
            service_ids: HashMap::new(),
            next_def_id: 1,
            file_defs: HashSet::new(),
            halted: false,
            open_added_bytes: new_policy_len.saturating_sub(old_policy_len),
            open_freed_bytes: old_policy_len.saturating_sub(new_policy_len),
            open_sync_error: None,
        };
        // Earlier versions remembered their daily checks here.
        let checks = dir.join(crate::checks::CHECKS_FILE);
        if let Ok(file) = fs::symlink_metadata(&checks)
            && file.is_file()
            && fs::remove_file(&checks).is_ok()
        {
            core.open_freed_bytes = core.open_freed_bytes.saturating_add(file.len());
        }
        core.recover()?;
        Ok(core)
    }

    #[must_use]
    pub(crate) fn epoch(&self) -> &str {
        &self.epoch
    }

    #[must_use]
    pub(crate) fn synced_through(&self) -> Option<LogPosition> {
        self.synced_through
            .map(|(generation, end_byte)| LogPosition {
                epoch: self.epoch.clone(),
                generation,
                end_byte,
            })
    }

    #[must_use]
    pub(crate) fn current_position(&self) -> Option<LogPosition> {
        self.active
            .as_ref()
            .filter(|a| a.bytes > 0)
            .map(|a| LogPosition {
                epoch: self.epoch.clone(),
                generation: a.n,
                end_byte: a.bytes,
            })
    }

    #[must_use]
    pub(crate) fn has_unsynced_data(&self) -> bool {
        self.dirty_since_sync && self.active.as_ref().is_some_and(|a| a.bytes > 0)
    }

    /// Rotate writer epoch on rollback / torn-active recovery so reused offsets can never
    /// confirm lost writes from a previous epoch.
    fn rotate_epoch(&mut self) {
        self.epoch = generate_writer_epoch();
        self.marker_pending = true;
        self.synced_through = None;
    }

    fn run_sync_barrier_fds(&self, data_file: &File, len_file: &File) -> Result<(), FsError> {
        #[cfg(test)]
        if let Some(hook) = &self.sync_hook {
            hook(SyncStage::Data)?;
        }
        data_file.sync_all()?;
        #[cfg(test)]
        if let Some(hook) = &self.sync_hook {
            hook(SyncStage::Len)?;
        }
        len_file.sync_all()?;
        #[cfg(test)]
        if let Some(hook) = &self.sync_hook {
            hook(SyncStage::Dir)?;
        }
        fs_security::sync_dir(&self.dir)?;
        Ok(())
    }

    fn run_sync_barrier(&self, active: &Active) -> Result<(), FsError> {
        self.run_sync_barrier_fds(&active.file, &active.len_file)
    }

    /// Perform the ordered grouped durability barrier (`data -> len -> dir`) for the current
    /// active file and advance `synced_through` ONLY after all three succeed.
    /// Once a durability barrier fails on an active generation, that generation is poisoned so
    /// retrying `sync_all` after kernel writeback clears dirty-page errors can never falsely
    /// certify lost writes (#3).
    pub(crate) fn sync_active(&mut self) -> Result<Option<LogPosition>, FsError> {
        let Some(active) = self.active.as_ref() else {
            self.dirty_since_sync = false;
            return Ok(self.synced_through());
        };
        if active.sync_poisoned {
            return Err(FsError::Io(io::Error::other(
                "active generation poisoned by prior sync failure; refusing to advance synced_through",
            )));
        }
        if !self.dirty_since_sync || active.bytes == 0 {
            return Ok(self.synced_through());
        }
        if let Err(err) = self.run_sync_barrier(active) {
            if let Some(active) = self.active.as_mut() {
                active.sync_poisoned = true;
            }
            return Err(err);
        }
        let active = self.active.as_mut().expect("active checked above");
        active.synced_slot = active.len_slot;
        active.synced_len = active.bytes;
        let pos = (active.n, active.bytes);
        self.dirty_since_sync = false;
        self.synced_through = Some(match self.synced_through {
            Some(prev) if prev > pos => prev,
            _ => pos,
        });
        Ok(self.synced_through())
    }

    /// Retire a sync-poisoned active generation without certifying its unsynced tail, rotating
    /// the writer epoch so subsequent writes start cleanly on a fresh generation and epoch.
    fn retire_poisoned_active(&mut self) {
        if let Some(active) = self.active.take() {
            drop(active.file);
            drop(active.len_file);
            if active.bytes > 0 {
                self.finished.push(active.n);
            }
            self.dirty_since_sync = false;
            self.file_defs.clear();
            self.rotate_epoch();
        }
    }

    pub(crate) fn dir(&self) -> &Path {
        &self.dir
    }

    pub(crate) fn policy(&self) -> &Policy {
        &self.policy
    }

    pub(crate) fn is_halted(&self) -> bool {
        self.halted
    }

    /// Startup recovery, `VictoriaMetrics` style: only incomplete work is removed.
    fn recover(&mut self) -> Result<(), FsError> {
        let mut actives = BTreeSet::new();
        let mut segments = BTreeSet::new();
        let mut indexes = BTreeSet::new();
        let mut blocks = Vec::new();
        let mut max_n = 0_u64;
        for entry in fs::read_dir(&self.dir)? {
            let entry = entry?;
            let Ok(name) = entry.file_name().into_string() else {
                continue;
            };
            if fs_security::is_vela_crash_tmp_filename(&name) {
                let len = fs::symlink_metadata(entry.path()).map_or(0, |m| m.len());
                if fs::remove_file(entry.path()).is_ok() {
                    self.open_freed_bytes = self.open_freed_bytes.saturating_add(len);
                }
                continue;
            }
            match parse_store_name(&name) {
                Some(StoreName::Active(n)) => {
                    actives.insert(n);
                    max_n = max_n.max(n);
                }
                Some(StoreName::Segment(n)) => {
                    segments.insert(n);
                    max_n = max_n.max(n);
                }
                Some(StoreName::Index(n)) => {
                    indexes.insert(n);
                    max_n = max_n.max(n);
                }
                None => {
                    if name == HALTED_FILE {
                        self.halted = true;
                    } else if let Some(n) = layout::parse_blocks_name(&name) {
                        blocks.push(n);
                    } else if let Some(n) = layout::parse_quarantine_name(&name) {
                        max_n = max_n.max(n);
                    } else if let Some(stem) = name.strip_suffix(".len")
                        && let Some(StoreName::Active(n)) = parse_store_name(stem)
                    {
                        max_n = max_n.max(n);
                    }
                }
            }
        }
        let pruned_watermark = read_pruned_checked(&self.dir).ok().flatten();
        let mut ambiguous_gens = BTreeSet::new();
        for &n in &segments {
            if indexes.contains(&n) {
                continue;
            }
            let seg_path = layout::payload(&self.dir, n);
            let active_path = self.dir.join(active_name(n));
            let disposable = (actives.contains(&n)
                && compressed_matches_committed_raw(&seg_path, &active_path))
                || pruned_watermark.is_some_and(|wm| {
                    validated_segment_max_ts(&seg_path, &SegmentMeta::untrusted(String::new()))
                        .is_some_and(|max_ts| max_ts <= wm)
                });
            if disposable {
                let len = fs::symlink_metadata(&seg_path).map_or(0, |m| m.len());
                if fs::remove_file(&seg_path).is_ok() {
                    self.open_freed_bytes = self.open_freed_bytes.saturating_add(len);
                }
            } else {
                ambiguous_gens.insert(n);
            }
        }
        for n in blocks {
            self.open_freed_bytes = self
                .open_freed_bytes
                .saturating_add(remove_orphan_blocks(&self.dir, n));
        }
        let mut open_raw = Vec::new();
        for &n in &actives {
            if ambiguous_gens.contains(&n) {
                continue;
            }
            let active_path = self.dir.join(active_name(n));
            let seg_path = layout::payload(&self.dir, n);
            let idx_path = self.dir.join(idx_name(n));
            if indexes.contains(&n) && seg_path.exists() {
                let idx_meta = layout::read_meta(&idx_path);
                let trusted_seal = idx_meta
                    .as_ref()
                    .is_some_and(|meta| crate::checks::replaces_raw(&seg_path, meta, None));
                let exact_match =
                    trusted_seal && compressed_matches_committed_raw(&seg_path, &active_path);
                if exact_match && let Ok(freed) = remove_active_and_sidecar(&active_path) {
                    self.open_freed_bytes = self.open_freed_bytes.saturating_add(freed);
                }
            } else {
                open_raw.push(n);
            }
        }
        sync_dir(&self.dir);
        self.next_n = max_n.checked_add(1);
        // Keep appending to the newest raw file if it ends cleanly and is small,
        // so short-lived owners (one `vela emit` per call) do not create one
        // segment per run.
        // Retention keeps only the newest raw file for its writer, so one that is
        // older than a conflicting copy is finished instead.
        if let Some(&last) = open_raw.last()
            && actives.last() == Some(&last)
            && let Some((active, migration_delta)) = self.reopen(last)
        {
            open_raw.pop();
            self.active = Some(active);
            self.open_added_bytes = self.open_added_bytes.saturating_add(migration_delta);
        }
        self.finished = open_raw;
        Ok(())
    }

    fn reopen(&mut self, n: u64) -> Option<(Active, u64)> {
        const MAX_REOPEN_SCAN_BYTES: u64 = 2 * 1024 * 1024;
        if self.halted {
            return None;
        }
        let path = self.dir.join(active_name(n));
        let meta = fs::symlink_metadata(&path).ok()?;
        if meta.file_type().is_symlink() || !meta.is_file() {
            return None;
        }
        let len = meta.len();
        if len == 0 || len >= self.policy.segment_bytes {
            return None;
        }
        // If a `.len` sidecar exists, refuse to reopen whenever physical length differs
        // from the committed boundary (torn/sealed file) or the sidecar is corrupt (#2, R7#3).
        let committed = layout::read_committed_len(&path, true).ok()?;
        if let Some(c) = committed
            && c != len
        {
            return None;
        }
        let mut file = fs_security::open_private_file_read(&path).ok()?;
        let mut last = [0_u8; 1];
        std::io::Seek::seek(&mut file, std::io::SeekFrom::End(-1)).ok()?;
        file.read_exact(&mut last).ok()?;
        if last[0] != b'\n' {
            return None;
        }
        // The rotation clock starts when the file was created, not at its last
        // write, so repeated short-lived appends cannot keep it open forever.
        // Without birth time (some filesystems) the last write is a fallback.
        let born = meta.created().or_else(|_| meta.modified()).ok()?;
        let age_ms = born.elapsed().map_or(0, |d| d.as_millis() as u64);
        let now = now_epoch_ms();
        let opened_ms = now.saturating_sub(age_ms);
        if now.saturating_sub(opened_ms) >= self.policy.rotate_seconds * 1000 {
            return None;
        }
        // A generation that has been idle for long is sealed rather than continued.
        let modified = meta.modified().ok()?;
        let idle_ms = modified.elapsed().map_or(0, |d| d.as_millis() as u64);
        let last_append_ms = now.saturating_sub(idle_ms);
        if self.policy.idle_due(len, idle_ms) {
            return None;
        }
        // Reuse an existing valid 2-slot `.len` sidecar in place without truncating it;
        // if migrating a legacy or missing sidecar, publish the 2-slot pair atomically so a
        // crash can never leave an unreadable zero-byte `.len` file (R7#3, R8#1).
        let len_path = layout::committed_len_path(&path);
        let old_sidecar_len = fs::symlink_metadata(&len_path).map_or(0, |m| m.len());
        let (len_slot, migration_delta) = match fs_security::read_private_file(&len_path) {
            Ok(raw) if raw.len() == layout::LEN_FILE_BYTES => {
                let s0 = layout::parse_committed_len_slot(&raw[..layout::LEN_SLOT_BYTES]);
                let s1 = layout::parse_committed_len_slot(&raw[layout::LEN_SLOT_BYTES..]);
                let slot = match (s0, s1) {
                    (Some(a), Some(b)) if a.max(b) == len => u8::from(b > a),
                    (Some(a), None) if a == len => 0,
                    (None, Some(b)) if b == len => 1,
                    _ => return None,
                };
                (slot, 0_u64)
            }
            Ok(_) | Err(_) => {
                let pair = layout::encode_committed_len_pair(len);
                fs_security::atomic_write_evidence(&len_path, &pair, self.access).ok()?;
                (
                    0,
                    (layout::LEN_FILE_BYTES as u64).saturating_sub(old_sidecar_len),
                )
            }
        };
        // Restore existing definition IDs from the active file before appending more records;
        // if scanning exceeds budget, has corrupt lines, or already holds many definitions, refuse
        // reopen so recovery rotates to a fresh generation without risking MAX_FILE_DEFS overflow (R15#22).
        if len > MAX_REOPEN_SCAN_BYTES {
            return None;
        }
        let mut scan_file = fs_security::open_private_file_read(&path).ok()?;
        let mut raw_bytes = Vec::with_capacity(usize::try_from(len).ok()?);
        (&mut scan_file)
            .take(len)
            .read_to_end(&mut raw_bytes)
            .ok()?;
        if raw_bytes.len() as u64 != len {
            return None;
        }
        let mut ordinal = 0_u64;
        let mut restored_def_ids: HashMap<String, u32> = HashMap::new();
        let mut restored_id_to_key: HashMap<u32, String> = HashMap::new();
        let mut restored_file_defs: HashSet<u32> = HashSet::new();
        let mut restored_def_key_bytes = 0_usize;
        let mut max_def_id = 0_u32;
        let mut line_decoder = LineDecoder::default();
        for slice in raw_bytes.split(|&b| b == b'\n') {
            if slice.is_empty() {
                continue;
            }
            let s = std::str::from_utf8(slice).ok()?;
            let s = s.trim_end_matches('\r');
            if s.is_empty() {
                continue;
            }
            match line_decoder.decode_classified(s) {
                DecodedLine::Definition => {
                    let v: serde_json::Value = serde_json::from_str(s).ok()?;
                    let id_u64 = v.get("id").and_then(serde_json::Value::as_u64)?;
                    let id = u32::try_from(id_u64).ok()?;
                    if id == 0 {
                        return None;
                    }
                    let def: Definition = serde_json::from_value(v).ok()?;
                    let key = serde_json::to_string(&def).ok()?;
                    if let Some(prev_key) = restored_id_to_key.get(&id)
                        && prev_key != &key
                    {
                        return None;
                    }
                    restored_id_to_key.insert(id, key.clone());
                    restored_file_defs.insert(id);
                    if restored_file_defs.len() >= vela_core::MAX_FILE_DEFS / 2 {
                        return None;
                    }
                    if restored_def_ids.insert(key.clone(), id).is_none() {
                        restored_def_key_bytes = restored_def_key_bytes.saturating_add(key.len());
                    }
                    max_def_id = max_def_id.max(id);
                }
                DecodedLine::Empty => {
                    if let Some(vela_core::Line::Epoch(_, start)) = vela_core::classify(s) {
                        ordinal = start;
                    }
                }
                DecodedLine::Row(_) => ordinal = ordinal.checked_add(1)?,
                DecodedLine::UnresolvedRow(_) | DecodedLine::Corrupt => return None,
            }
        }
        if max_def_id == u32::MAX {
            return None;
        }
        let next_def_id = u64::from(max_def_id) + 1;
        let len_file = fs_security::open_evidence_file_rw(&len_path, false, self.access).ok()?;
        let file = fs_security::open_evidence_file_append(&path, false, self.access).ok()?;
        // Durably sync recovered data + selected `.len` boundary + directory BEFORE pinning
        // `synced_slot = len_slot`, so later appends reusing the opposite `.len` slot can never
        // overwrite the only durably synced pre-crash boundary (#2). If sync fails, record and
        // surface the sync error in startup diagnostics/stats and refuse to reuse this generation (#6).
        if let Err(err) = self.run_sync_barrier_fds(&file, &len_file) {
            self.open_sync_error = Some(format!(
                "reopen durability sync failed for generation {n}: {err}"
            ));
            return None;
        }
        self.next_ordinal = ordinal;
        self.def_ids = restored_def_ids;
        self.def_key_bytes = restored_def_key_bytes;
        self.file_defs = restored_file_defs;
        self.next_def_id = next_def_id;
        Some((
            Active {
                n,
                file,
                len_file,
                len_slot,
                synced_slot: len_slot,
                synced_len: len,
                bytes: len,
                opened_ms,
                last_append_ms,
                sync_poisoned: false,
            },
            migration_delta,
        ))
    }

    /// Append records, writing each resource/scope definition into the current
    /// file before the first record that references it.
    pub(crate) fn append_records(&mut self, recs: &[Pending], now_ms: u64) -> Result<(), FsError> {
        let (_, _, outcome) = self.append_records_counted(recs, now_ms);
        outcome
    }

    /// Append records and return `(committed_prefix_count, bytes_written, receipt_pos, result)`.
    /// `receipt_pos` is `Some(...)` ONLY when all `recs` committed cleanly in writer order.
    pub(crate) fn append_records_counted_with_pos(
        &mut self,
        recs: &[Pending],
        now_ms: u64,
    ) -> (usize, u64, Option<LogPosition>, Result<(), FsError>) {
        let (committed, written, outcome) = self.append_records_counted(recs, now_ms);
        let pos = if outcome.is_ok() && !recs.is_empty() && committed == recs.len() {
            self.current_position()
        } else {
            None
        };
        (committed, written, pos, outcome)
    }

    /// Append records and return `(committed_prefix_count, bytes_written, result)`.
    /// Failed appends roll back uncommitted trailing bytes so partial writes are never readable,
    /// while any leading prefix committed before a mid-batch rotation failure is accounted accurately.
    pub(crate) fn append_records_counted(
        &mut self,
        recs: &[Pending],
        now_ms: u64,
    ) -> (usize, u64, Result<(), FsError>) {
        if recs.is_empty() {
            return (0, 0, Ok(()));
        }
        // Never append new records onto a sync-poisoned generation; retire it without certifying
        // its uncertain tail and rotate to a fresh generation and writer epoch first (#3).
        if self.active.as_ref().is_some_and(|a| a.sync_poisoned) {
            self.retire_poisoned_active();
        }
        let mut total_written = match self.ensure_active(now_ms) {
            Ok(sidecar_bytes) => sidecar_bytes,
            Err(err) => return (0, 0, Err(err)),
        };
        let mut buf = Vec::with_capacity(recs.iter().map(|r| r.line.len() + 16).sum());
        let mut committed = 0_usize;
        let mut saved_file_defs = self.file_defs.clone();
        for (idx, rec) in recs.iter().enumerate() {
            // Readers keep at most `MAX_FILE_DEFS` definitions per file, and definition IDs are
            // 32-bit unsigned. Rotate with fresh definition maps before exceeding either limit
            // so definition IDs can never alias within an active file (R17#21).
            let def_id_exhausted = self.next_def_id > u64::from(u32::MAX);
            if !matches!(rec.def, DefRef::None)
                && (self.file_defs.len() >= vela_core::MAX_FILE_DEFS - 1 || def_id_exhausted)
            {
                match self.append_with_def_rollback(&buf, now_ms, &saved_file_defs) {
                    Ok(extra_sidecar) => {
                        self.next_ordinal += (idx - committed) as u64;
                        total_written = total_written
                            .saturating_add(buf.len() as u64)
                            .saturating_add(extra_sidecar);
                    }
                    Err(err) => return (committed, total_written, Err(err)),
                }
                committed = idx;
                buf.clear();
                if let Err(err) = self.rotate() {
                    return (committed, total_written, Err(err));
                }
                if def_id_exhausted {
                    self.def_key_bytes = 0;
                    self.def_ids.clear();
                    self.ptr_ids.clear();
                    self.service_ids.clear();
                    self.next_def_id = 1;
                }
                match self.ensure_active(now_ms) {
                    Ok(sidecar_bytes) => {
                        total_written = total_written.saturating_add(sidecar_bytes);
                    }
                    Err(err) => return (committed, total_written, Err(err)),
                }
                saved_file_defs = self.file_defs.clone();
            }
            let def_id = match &rec.def {
                DefRef::None => None,
                DefRef::Def(def) => Some(self.def_id(def, &mut buf)),
                DefRef::Service(name) => Some(self.service_id(name, &mut buf)),
            };
            let line = &rec.line;
            match (def_id, line.last()) {
                (Some(id), Some(b'}')) => {
                    buf.extend_from_slice(&line[..line.len() - 1]);
                    if line.len() > 2 {
                        buf.push(b',');
                    }
                    buf.extend_from_slice(format!("\"res\":{id}}}").as_bytes());
                }
                _ => buf.extend_from_slice(line),
            }
            buf.push(b'\n');
        }
        match self.append_with_def_rollback(&buf, now_ms, &saved_file_defs) {
            Ok(extra_sidecar) => {
                self.next_ordinal += (recs.len() - committed) as u64;
                total_written = total_written
                    .saturating_add(buf.len() as u64)
                    .saturating_add(extra_sidecar);
            }
            Err(err) => return (committed, total_written, Err(err)),
        }
        (recs.len(), total_written, Ok(()))
    }

    /// Id of a shared definition, writing its definition line into the current
    /// file on first use. Lookups check a `Weak` pointer cache (retaining zero
    /// strong `Arc` memory once callers drop their batch), then canonical content.
    fn def_id(&mut self, def: &Arc<Definition>, buf: &mut Vec<u8>) -> u32 {
        let ptr = Arc::as_ptr(def) as usize;
        let cached = self.ptr_ids.get(&ptr).and_then(|(weak, id)| {
            weak.upgrade()
                .filter(|live| Arc::ptr_eq(live, def))
                .map(|_| *id)
        });
        let id = if let Some(id) = cached {
            id
        } else {
            self.ptr_ids.remove(&ptr);
            self.bound_def_maps();
            let key = serde_json::to_string(&**def).unwrap_or_default();
            let id = if let Some(id) = self.def_ids.get(&key) {
                *id
            } else {
                let id = self.alloc_def_id();
                self.def_key_bytes = self.def_key_bytes.saturating_add(key.len());
                self.def_ids.insert(key, id);
                id
            };
            self.ptr_ids.insert(ptr, (Arc::downgrade(def), id));
            id
        };
        self.emit_def(id, def, buf);
        id
    }

    /// Id of the service-only definition used by the legacy-row write API.
    fn service_id(&mut self, name: &str, buf: &mut Vec<u8>) -> u32 {
        if let Some(id) = self.service_ids.get(name).copied() {
            if !self.file_defs.contains(&id) {
                self.emit_def(id, &Definition::service(name), buf);
            }
            return id;
        }
        self.bound_def_maps();
        let def = Definition::service(name);
        let id = self.alloc_def_id();
        self.service_ids.insert(name.to_owned(), id);
        self.emit_def(id, &def, buf);
        id
    }

    fn emit_def(&mut self, id: u32, def: &Definition, buf: &mut Vec<u8>) {
        if self.file_defs.insert(id) {
            buf.extend_from_slice(def.to_line(id).as_bytes());
            buf.push(b'\n');
        }
    }

    /// Ids are never reused within a store, so forgetting the maps only costs a
    /// re-emitted definition line with a fresh id.
    fn bound_def_maps(&mut self) {
        const MAX_DEFS: usize = 4096;
        const MAX_DEF_BYTES: usize = 8 * 1024 * 1024;
        if self.ptr_ids.len() >= 1024 {
            self.ptr_ids.retain(|_, (weak, _)| weak.strong_count() > 0);
        }
        if self.def_ids.len() + self.service_ids.len() >= MAX_DEFS
            || self.ptr_ids.len() >= MAX_DEFS
            || self.def_key_bytes >= MAX_DEF_BYTES
        {
            self.def_key_bytes = 0;
            self.def_ids.clear();
            self.ptr_ids.clear();
            self.service_ids.clear();
        }
    }

    fn alloc_def_id(&mut self) -> u32 {
        debug_assert!(u32::try_from(self.next_def_id).is_ok());
        let id = u32::try_from(self.next_def_id).expect("definition ID checked before allocation");
        self.next_def_id += 1;
        id
    }

    /// Ensure a live active file exists, returning persistent `.len` sidecar bytes newly
    /// created on disk (`LEN_FILE_BYTES` when opening a new generation, `0` otherwise, R8#11).
    fn ensure_active(&mut self, now_ms: u64) -> Result<u64, FsError> {
        if self.halted {
            return Err(FsError::Io(io::Error::other(
                "stream halted after unrecoverable write rollback",
            )));
        }
        if self.active.is_none() {
            let n = self.next_n.ok_or_else(|| {
                FsError::Io(io::Error::other("stream generation number exhausted"))
            })?;
            let active_path = self.dir.join(active_name(n));
            let len_path = layout::committed_len_path(&active_path);
            // Exclusively create & durably sync the 2-slot `.len` boundary BEFORE creating
            // `active-<n>.jsonl` so generation collisions fail closed without truncating any
            // existing boundary sidecar (R7#3, R17#22).
            let mut len_file = fs_security::open_evidence_file_rw_excl(&len_path, self.access)?;
            if let Err(err) = (|| -> io::Result<()> {
                len_file.set_len(0)?;
                len_file.write_all(&layout::encode_committed_len_pair(0))?;
                len_file.sync_all()?;
                fs_security::sync_dir(&self.dir)
            })() {
                drop(len_file);
                let _ = fs::remove_file(&len_path);
                return Err(err.into());
            }
            let file = match fs_security::open_evidence_file_append(&active_path, true, self.access)
            {
                Ok(f) => f,
                Err(err) => {
                    drop(len_file);
                    let _ = fs::remove_file(&len_path);
                    return Err(err.into());
                }
            };
            if let Err(err) = fs_security::sync_dir(&self.dir) {
                drop(file);
                drop(len_file);
                let _ = remove_active_and_sidecar(&active_path);
                return Err(err.into());
            }
            self.next_n = n.checked_add(1);
            self.next_ordinal = 0;
            self.active = Some(Active {
                n,
                file,
                len_file,
                len_slot: 0,
                synced_slot: 0,
                synced_len: 0,
                bytes: 0,
                opened_ms: now_ms,
                last_append_ms: now_ms,
                sync_poisoned: false,
            });
            self.file_defs.clear();
            return Ok(layout::LEN_FILE_BYTES as u64);
        }
        Ok(0)
    }

    fn seal_or_quarantine_torn(&mut self, torn: Active, start_len: u64) {
        self.rotate_epoch();
        self.dirty_since_sync = false;
        self.file_defs.clear();
        let torn_n = torn.n;
        drop(torn.file);
        drop(torn.len_file);
        let torn_path = self.dir.join(active_name(torn_n));
        // Because `.len` was pre-allocated and synced to `start_len` BEFORE the append,
        // verify it still equals `start_len`. If so, `[0..start_len]` remains durably
        // readable and any rejected tail beyond `start_len` is invisible to readers/compression (R7#3).
        if layout::read_committed_len(&torn_path, true).ok() == Some(Some(start_len)) {
            if start_len == 0 {
                let _ = remove_active_and_sidecar(&torn_path);
            } else {
                self.finished.push(torn_n);
            }
            return;
        }
        // Fallback if `.len` was externally damaged: quarantine with checked rename + dir sync
        // and persist a durable halt marker so recovery never reuses `torn_n` or ignores the fault.
        let quarantine = self.dir.join(layout::quarantine_name(torn_n));
        let _ = fs::rename(&torn_path, &quarantine);
        let _ = fs_security::sync_dir(&self.dir);
        let _ =
            fs_security::atomic_write_evidence(&self.dir.join(HALTED_FILE), b"1\n", self.access);
        self.halted = true;
    }

    /// Append complete NDJSON lines (each ending in `\n`) to the active file.
    /// The committed boundary `.len` holds `start_len` before the write and advances only
    /// after `write_all` succeeds. On short write, truncates back to `start_len` and
    /// restores `saved_file_defs`; if truncation fails, seals the file at `start_len`
    /// without hiding acknowledged records or exposing rejected ones (#6, R7#3).
    fn append_with_def_rollback(
        &mut self,
        lines: &[u8],
        now_ms: u64,
        saved_file_defs: &HashSet<u32>,
    ) -> Result<u64, FsError> {
        if lines.is_empty() {
            return Ok(0);
        }
        let sidecar_bytes = self.ensure_active(now_ms)?;
        let active = self.active.as_mut().expect("active file");
        let start_len = active.bytes;
        // Commit marker and first payload atomically under the same length slot.
        let marker = if self.marker_pending || start_len == 0 {
            format!(
                "{{\"vela_def\":\"epoch\",\"epoch\":\"{}\",\"start_ordinal\":{}}}\n",
                self.epoch, self.next_ordinal
            )
        } else {
            String::new()
        };
        if let Err(err) = active
            .file
            .write_all(marker.as_bytes())
            .and_then(|()| active.file.write_all(lines))
        {
            if active.file.set_len(start_len).is_ok() {
                self.file_defs.clone_from(saved_file_defs);
                self.rotate_epoch();
            } else if let Some(torn) = self.active.take() {
                self.seal_or_quarantine_torn(torn, start_len);
            }
            return Err(err.into());
        }
        let new_len = start_len + marker.len() as u64 + lines.len() as u64;
        if let Err(err) = active.persist_committed_len(new_len) {
            let restored = active.file.set_len(start_len).is_ok()
                && (start_len == active.synced_len
                    || active.persist_committed_len(start_len).is_ok());
            if restored {
                self.file_defs.clone_from(saved_file_defs);
                self.rotate_epoch();
            } else if let Some(torn) = self.active.take() {
                self.seal_or_quarantine_torn(torn, start_len);
            }
            return Err(err.into());
        }
        active.bytes = new_len;
        active.last_append_ms = now_ms;
        self.dirty_since_sync = true;
        self.marker_pending = false;
        Ok(sidecar_bytes + marker.len() as u64)
    }

    #[must_use]
    pub(crate) fn rotation_due(&self, now_ms: u64) -> bool {
        self.active.as_ref().is_some_and(|a| {
            a.bytes >= self.policy.segment_bytes
                || now_ms.saturating_sub(a.opened_ms) >= self.policy.rotate_seconds * 1000
                || self
                    .policy
                    .idle_due(a.bytes, now_ms.saturating_sub(a.last_append_ms))
        })
    }

    /// Seal the active generation when it meets the idle sealing policy
    /// (`seal_idle_seconds > 0`, `>= 64 KiB`, idle for `>= seal_idle_seconds`).
    pub(crate) fn seal_if_idle(&mut self, now_ms: u64) -> Result<Option<u64>, FsError> {
        let due = self.active.as_ref().is_some_and(|a| {
            self.policy
                .idle_due(a.bytes, now_ms.saturating_sub(a.last_append_ms))
        });
        if due { self.rotate() } else { Ok(None) }
    }

    /// Close the active file (after ordered `data -> len -> dir` `fsync`) and queue it for compression.
    /// Syncs data, `.len` boundary, and directory BEFORE clearing `self.active` / `self.file_defs`
    /// or advancing `synced_through`, so a transient barrier failure retains the live generation
    /// and only proven progress (R17#20, req-8n5r3x).
    pub(crate) fn rotate(&mut self) -> Result<Option<u64>, FsError> {
        {
            let Some(active) = self.active.as_ref() else {
                return Ok(None);
            };
            if active.sync_poisoned {
                return Err(FsError::Io(io::Error::other(
                    "active generation poisoned by prior sync failure; refusing to certify on rotate",
                )));
            }
            if let Err(err) = self.run_sync_barrier(active) {
                if let Some(active) = self.active.as_mut() {
                    active.sync_poisoned = true;
                }
                return Err(err);
            }
        }
        let active = self.active.take().expect("active checked above");
        if active.bytes > 0 {
            let pos = (active.n, active.bytes);
            self.synced_through = Some(match self.synced_through {
                Some(prev) if prev > pos => prev,
                _ => pos,
            });
        }
        self.dirty_since_sync = false;
        self.file_defs.clear();
        drop(active.file);
        drop(active.len_file);
        self.finished.push(active.n);
        Ok(Some(active.n))
    }

    #[must_use]
    pub(crate) fn active_gen(&self) -> Option<u64> {
        self.active.as_ref().map(|a| a.n)
    }

    /// Snapshot the exact set of raw `active-<n>.jsonl` generations currently on disk
    /// that are sealed (not the live active file and `< next_n`) so eviction can never
    /// unlink a live or newly-opened writer file (R7#2).
    #[must_use]
    pub(crate) fn sealed_raw_gens(&self) -> Vec<u64> {
        let Ok(listing) = layout::list(&self.dir) else {
            return Vec::new();
        };
        let active_n = self.active_gen();
        let next_n = self.next_n;
        let mut gens: Vec<u64> = listing
            .actives
            .iter()
            .filter_map(|p| p.file_name()?.to_str().and_then(parse_store_name))
            .filter_map(|sn| match sn {
                StoreName::Active(n)
                    if Some(n) != active_n && next_n.is_none_or(|limit| n < limit) =>
                {
                    Some(n)
                }
                _ => None,
            })
            .collect();
        gens.sort_unstable();
        gens
    }

    #[must_use]
    pub(crate) fn active_bytes(&self) -> u64 {
        self.active.as_ref().map_or(0, |a| a.bytes)
    }

    pub(crate) fn drain_finished(&mut self) -> Vec<u64> {
        std::mem::take(&mut self.finished)
    }
}

/// Compress a finished `active-<n>` into a complete segment. Safe to run from a
/// background thread of the owner process; only touches generation `n`.
/// Return the validated committed byte prefix of an on-disk `active-<n>.jsonl` file.
/// Streams in O(1) RAM so pre-existing generations larger than the 256 MiB policy cap remain
/// readable and compressible during migration (R16#18, R17#12).
fn committed_active_prefix_len(path: &Path) -> io::Result<u64> {
    let limit = layout::read_committed_len(path, true)?;
    let mut f = fs_security::open_private_file_read(path)?;
    let actual_len = f.metadata()?.len();
    if let Some(max_len) = limit {
        if actual_len < max_len {
            return Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "active file shorter than committed .len boundary",
            ));
        }
        if max_len > 0 {
            use std::io::Seek as _;
            f.seek(std::io::SeekFrom::Start(max_len - 1))?;
            let mut last = [0u8; 1];
            f.read_exact(&mut last)?;
            if last[0] != b'\n' {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "committed active prefix does not end on newline",
                ));
            }
        }
        return Ok(max_len);
    }
    let mut last_nl_end = 0_u64;
    let mut off = 0_u64;
    let mut chunk = [0u8; 8192];
    loop {
        let n = f.read(&mut chunk)?;
        if n == 0 {
            break;
        }
        if let Some(pos) = chunk[..n].iter().rposition(|&b| b == b'\n') {
            last_nl_end = off + (pos as u64) + 1;
        }
        off += n as u64;
    }
    Ok(last_nl_end)
}

/// Stream-compare decompressed bytes of `seg_path` against the committed prefix of `active_path` (R16#1).
fn compressed_matches_committed_raw(seg_path: &Path, active_path: &Path) -> bool {
    let Ok(prefix_len) = committed_active_prefix_len(active_path) else {
        return false;
    };
    let Ok(raw_f) = fs_security::open_private_file_read(active_path) else {
        return false;
    };
    same_text(seg_path, raw_f.take(prefix_len), prefix_len)
}

/// Whether a segment has the text of `raw`, which has `prefix_len` bytes, and
/// is intact.
pub(crate) fn same_text(seg_path: &Path, mut raw: impl Read, prefix_len: u64) -> bool {
    let Ok(mut dec) = crate::unverified_text(seg_path, |file| Box::new(file)) else {
        return false;
    };
    let mut rbuf = [0u8; 8192];
    let mut dbuf = [0u8; 8192];
    let mut total = 0_u64;
    loop {
        let Ok(rn) = raw.read(&mut rbuf) else {
            return false;
        };
        if rn == 0 {
            let Ok(extra) = dec.read(&mut dbuf[..1]) else {
                return false;
            };
            return extra == 0 && total == prefix_len && crate::extras_intact(seg_path);
        }
        let mut filled = 0;
        while filled < rn {
            match dec.read(&mut dbuf[filled..rn]) {
                Ok(0) | Err(_) => return false,
                Ok(dn) => filled += dn,
            }
        }
        if rbuf[..rn] != dbuf[..rn] {
            return false;
        }
        total += rn as u64;
    }
}

/// Stream-validate and summarize the committed prefix of `active-<n>.jsonl` in O(1) RAM (R16#18).
fn summarize_active_file_checked(path: &Path) -> io::Result<(u64, SegmentMeta, BlocksBuilder)> {
    let prefix_len = committed_active_prefix_len(path)?;
    let mut builder = SummaryBuilder::new(prefix_len);
    if prefix_len > 0 {
        summarize_prefix(path, prefix_len, &mut builder)?;
    }
    let (meta, blocks) = builder.finish();
    Ok((prefix_len, meta, blocks))
}

/// Show `builder` the first `prefix_len` bytes of a raw file, and return their
/// SHA-256.
fn summarize_prefix(
    path: &Path,
    prefix_len: u64,
    builder: &mut SummaryBuilder,
) -> io::Result<[u8; 32]> {
    let mut hash = Sha256::new();
    let f = fs_security::open_private_file_read(path)?;
    let mut reader = BufReader::new(f.take(prefix_len));
    let mut line_buf = Vec::with_capacity(4096);
    let mut read_total = 0_u64;
    loop {
        line_buf.clear();
        let cap = (MAX_VALIDATE_LINE_BYTES + 1) as u64;
        let n = (&mut reader).take(cap).read_until(b'\n', &mut line_buf)?;
        if n == 0 {
            break;
        }
        read_total += n as u64;
        hash.update(&line_buf);
        if line_buf.len() > MAX_VALIDATE_LINE_BYTES || line_buf.last() != Some(&b'\n') {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "active file contains oversized or unterminated line",
            ));
        }
        let line = std::str::from_utf8(&line_buf)
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "non-UTF-8 active line"))?
            .trim_end_matches(['\r', '\n']);
        builder.line(line, &line_buf).map_err(|()| {
            builder.take_error().unwrap_or_else(|| {
                io::Error::new(
                    io::ErrorKind::InvalidData,
                    "active file contains corrupt or unresolved line",
                )
            })
        })?;
    }
    if read_total != prefix_len {
        return Err(io::Error::new(
            io::ErrorKind::UnexpectedEof,
            "active file truncated during streaming summary",
        ));
    }
    Ok(hash.finalize().into())
}

/// Unlink raw active file FIRST, sync directory (propagating any error!), and only then
/// retire its `.len` boundary sidecar so concurrent readers or crashes can never observe
/// the raw file without its committed-length bound (#3, R7#4).
fn remove_active_and_sidecar(path: &Path) -> io::Result<u64> {
    let mut freed = 0_u64;
    let raw_len = fs::symlink_metadata(path).map_or(0, |m| m.len());
    match fs::remove_file(path) {
        Ok(()) => freed = freed.saturating_add(raw_len),
        Err(err) if err.kind() == io::ErrorKind::NotFound => {}
        Err(err) => return Err(err),
    }
    if let Some(parent) = path.parent() {
        fs_security::sync_dir(parent)?;
    }
    let len_path = layout::committed_len_path(path);
    let sidecar_len = fs::symlink_metadata(&len_path).map_or(0, |m| m.len());
    match fs::remove_file(&len_path) {
        Ok(()) => freed = freed.saturating_add(sidecar_len),
        Err(err) if err.kind() == io::ErrorKind::NotFound => {}
        Err(err) => return Err(err),
    }
    Ok(freed)
}

/// Up to this much raw text, a segment is written to memory first.
const MAX_SEALED_IN_MEMORY: u64 = 64 * 1024 * 1024;

/// How many generations are sealed at once. Each takes some blocks of memory,
/// and those of many streams often fill up together.
const MAX_SEALING: usize = 4;

/// One of a few places to seal a generation, until it is dropped.
struct Sealing;
static SEALING: (std::sync::Mutex<usize>, std::sync::Condvar) =
    (std::sync::Mutex::new(0), std::sync::Condvar::new());
impl Sealing {
    fn wait() -> Self {
        static PLACES: std::sync::OnceLock<usize> = std::sync::OnceLock::new();
        let places = *PLACES.get_or_init(|| {
            std::thread::available_parallelism().map_or(1, |n| n.get().min(MAX_SEALING))
        });
        let busy = SEALING
            .0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let mut busy = SEALING
            .1
            .wait_while(busy, |busy| *busy >= places)
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        *busy += 1;
        Self
    }
}
impl Drop for Sealing {
    fn drop(&mut self) {
        *SEALING
            .0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) -= 1;
        SEALING.1.notify_one();
    }
}

/// Seal `active-<n>.jsonl` as `seg-<n>.col` and `seg-<n>.idx.json`. The bytes
/// of both are known and reserved before any file is created when a global
/// [`crate::DiskBudgetHook`] is attached (R10#19, R11#7, R11#8). `false` keeps
/// the raw file, as does any error.
pub(crate) fn compress_with_delta_budgeted_with_access(
    dir: &Path,
    n: u64,
    zstd_level: i32,
    disk_budget: Option<&dyn crate::DiskBudgetHook>,
    access: fs_security::EvidenceAccess,
) -> Result<bool, FsError> {
    let active = dir.join(active_name(n));
    let prefix_len = match committed_active_prefix_len(&active) {
        Ok(len) => len,
        Err(err) if err.kind() == io::ErrorKind::NotFound => return Ok(false),
        Err(err) => return Err(err.into()),
    };
    if prefix_len == 0 {
        return remove_empty(dir, &active, disk_budget);
    }
    if !may_replace_segment(dir, n, &active, prefix_len) {
        return Ok(false);
    }
    let _place = Sealing::wait();
    let seal = || seal_prefix(dir, n, &active, prefix_len, zstd_level, disk_budget, access);
    // A thread of its own gives its memory back when it ends. The caller is one
    // of many that live as long as their streams.
    std::thread::scope(|scope| {
        let thread = std::thread::Builder::new().name("vela-seal".into());
        match thread.spawn_scoped(scope, seal) {
            Ok(thread) => thread
                .join()
                .unwrap_or_else(|panic| std::panic::resume_unwind(panic)),
            Err(_) => seal(),
        }
    })
}

/// Whether sealing the raw file `active` again loses nothing that a segment of the
/// same generation has: there is none, it says the same, or it was made from the
/// same bytes. Anything else is a conflict, and both are kept.
fn may_replace_segment(dir: &Path, n: u64, active: &Path, prefix_len: u64) -> bool {
    let seg = layout::payload(dir, n);
    if seg.symlink_metadata().is_err() || compressed_matches_committed_raw(&seg, active) {
        return true;
    }
    let Some(meta) = layout::read_meta(&dir.join(idx_name(n))) else {
        return false;
    };
    let raw = || -> io::Result<String> {
        let mut raw = fs_security::open_private_file_read(active)?.take(prefix_len);
        let mut hash = Sha256::new();
        io::copy(&mut raw, &mut hash)?;
        Ok(crate::seal::hex(&hash.finalize()))
    };
    // The index has to be that of this segment, and not of one that it replaced.
    meta.is_trusted_for(&seg)
        && meta.raw_prefix_len == Some(prefix_len)
        && meta.raw_prefix_sha256.is_some()
        && meta.raw_prefix_sha256 == raw().ok()
}

fn seal_prefix(
    dir: &Path,
    n: u64,
    active: &Path,
    prefix_len: u64,
    zstd_level: i32,
    disk_budget: Option<&dyn crate::DiskBudgetHook>,
    access: fs_security::EvidenceAccess,
) -> Result<bool, FsError> {
    let mut id = [0; 16];
    getrandom::getrandom(&mut id).map_err(|e| io::Error::other(e.to_string()))?;
    // Both passes over a large generation write the same bytes.
    let write = |target: Target| -> io::Result<(SegmentMeta, Written)> {
        let writer = Writer::new(target, n, id, zstd_level)?;
        let mut builder = SummaryBuilder::with_columns(prefix_len, writer);
        let raw = summarize_prefix(active, prefix_len, &mut builder)?;
        let (mut meta, written) = builder.finish_columns()?;
        meta.file = layout::col_name(n);
        meta.compressed_bytes = written.len;
        meta.seal = Some(crate::seal::hex(&id));
        meta.footer_sha256 = Some(crate::seal::hex(&written.footer_sha256));
        meta.raw_prefix_sha256 = Some(crate::seal::hex(&raw));
        meta.raw_prefix_len = Some(prefix_len);
        meta.meta_checksum = Some(meta.compute_meta_checksum());
        Ok((meta, written))
    };
    let (meta, written) = match write(if prefix_len <= MAX_SEALED_IN_MEMORY {
        Target::Memory(Vec::new())
    } else {
        Target::Nowhere
    }) {
        Ok(written) => written,
        Err(err) if err.kind() == io::ErrorKind::NotFound => return Ok(false),
        Err(err) => return Err(err.into()),
    };
    // As it is written below.
    let idx_len = serde_json::to_vec_pretty(&meta)?.len() as u64;
    let budget_guard = if let Some(hook) = disk_budget {
        let Some(guard) = hook.try_reserve(written.len.saturating_add(idx_len)) else {
            return Ok(false);
        };
        Some(guard)
    } else {
        None
    };
    let res = (|| -> Result<(u64, u64), FsError> {
        let seg = dir.join(layout::col_name(n));
        let mut pinned = fs_security::create_pinned_evidence_temp_file(&seg, access)?;
        let mut out = pinned
            .file
            .take()
            .ok_or_else(|| FsError::Io(io::Error::other("missing pinned temp file handle")))?;
        if let Target::Memory(bytes) = written.target {
            out.write_all(&bytes)?;
        } else {
            let (again, _) = write(Target::File(out.try_clone()?))?;
            if again.meta_checksum != meta.meta_checksum {
                return Err(FsError::Io(io::Error::other("raw generation changed")));
            }
        }
        out.sync_all()?;
        drop(out);
        // Every chunk has to be intact, and the lines the same as the raw ones (R16#18).
        if !compressed_matches_committed_raw(&pinned.path, active) {
            return Err(FsError::Io(io::Error::other("columnar segment mismatch")));
        }
        match pinned.sync_and_publish(&seg)? {
            fs_security::AtomicWriteOutcome::Synced => {}
            fs_security::AtomicWriteOutcome::PublishedUnsynced(err) => return Err(err.into()),
        }
        let idx = dir.join(idx_name(n));
        // The index completes the segment.
        if meta.columns_of(&seg).is_none() {
            let _ = fs::remove_file(&seg);
            return Err(FsError::Io(io::Error::other("columnar segment mismatch")));
        }
        if let Err(err) = crate::atomic_write_json_with_access(&idx, &meta, access) {
            let _ = fs::remove_file(&seg);
            return Err(err);
        }
        let idx_len = idx.metadata().map_or(0, |m| m.len());
        let removed_raw = remove_active_and_sidecar(active)?;
        sync_dir(dir);
        Ok((meta.compressed_bytes.saturating_add(idx_len), removed_raw))
    })();
    settle(res, budget_guard)
}

fn settle(
    result: Result<(u64, u64), FsError>,
    guard: Option<Box<dyn crate::DiskBudgetGuard>>,
) -> Result<bool, FsError> {
    match result {
        Ok((added, removed)) => {
            if let Some(g) = guard {
                g.settle(added, removed);
            }
            Ok(true)
        }
        Err(err) => {
            if let Some(g) = guard {
                g.mark_dirty();
            }
            Err(err)
        }
    }
}

/// Remove a raw file without any committed line.
fn remove_empty(
    dir: &Path,
    active: &Path,
    disk_budget: Option<&dyn crate::DiskBudgetHook>,
) -> Result<bool, FsError> {
    let mut_guard = disk_budget.and_then(|h| h.begin_mutation(0));
    let res = (|| -> Result<u64, FsError> {
        let removed = remove_active_and_sidecar(active)?;
        sync_dir_checked(dir)?;
        Ok(removed)
    })();
    match res {
        Ok(removed) => {
            if let Some(g) = mut_guard {
                g.settle(0, removed);
            }
            Ok(false)
        }
        Err(err) => {
            if let Some(g) = mut_guard {
                g.mark_dirty();
            }
            Err(err)
        }
    }
}

#[cfg(test)]
pub(crate) fn compress_with_delta_budgeted(
    dir: &Path,
    n: u64,
    zstd_level: i32,
    disk_budget: Option<&dyn crate::DiskBudgetHook>,
) -> Result<bool, FsError> {
    compress_with_delta_budgeted_with_access(
        dir,
        n,
        zstd_level,
        disk_budget,
        fs_security::EvidenceAccess::Private,
    )
}

/// As the writer of version 7 did: compressed lines in `seg-<n>.jsonl.zst` with
/// `seg-<n>.idx.json` and `seg-<n>.blocks`. Only tests of reading them need it.
#[cfg(any(test, feature = "legacy-writer"))]
pub(crate) fn compress_lines(
    dir: &Path,
    n: u64,
    zstd_level: i32,
    disk_budget: Option<&dyn crate::DiskBudgetHook>,
    access: fs_security::EvidenceAccess,
) -> Result<bool, FsError> {
    let active = dir.join(active_name(n));
    let (prefix_len, mut meta, mut blocks) = match summarize_active_file_checked(&active) {
        Ok(summary) => summary,
        Err(err) if err.kind() == io::ErrorKind::NotFound => return Ok(false),
        Err(err) => return Err(err.into()),
    };
    if prefix_len == 0 {
        return remove_empty(dir, &active, disk_budget);
    }
    meta.file = seg_name(n);
    meta.compressed_bytes = u64::MAX;
    meta.seal = Some("0".repeat(32));
    meta.frames = Some(u64::MAX);
    meta.meta_checksum = Some(u64::MAX);
    let idx_upper = serde_json::to_vec_pretty(&meta)
        .map_or(64 * 1024, |v| v.len() as u64)
        .saturating_add(256);
    let raw_len = prefix_len;
    let cuts = blocks.finish();
    let zstd_upper = raw_len
        .saturating_add(raw_len / 64)
        .saturating_add(4096 + 64 * cuts.len() as u64 + crate::seal::LEN);
    let workspace_upper = zstd_upper.saturating_add(idx_upper);
    let mut blocks = Some(blocks);
    let budget_guard = if let Some(hook) = disk_budget {
        let with_blocks = blocks.as_ref().map_or(0, BlocksBuilder::upper_bound);
        let guard = hook
            .try_reserve(workspace_upper.saturating_add(with_blocks))
            .or_else(|| {
                // The block index is optional. The segment is not.
                blocks = None;
                hook.try_reserve(workspace_upper)
            });
        let Some(g) = guard else {
            return Ok(false);
        };
        Some(g)
    } else {
        None
    };

    let res = (|| -> Result<(u64, u64), FsError> {
        let seg = dir.join(seg_name(n));
        let mut pinned = fs_security::create_pinned_evidence_temp_file(&seg, access)?;
        let mut out = pinned
            .file
            .take()
            .ok_or_else(|| FsError::Io(io::Error::other("missing pinned temp file handle")))?;
        // An active file that became shorter fails as an unexpected end. The
        // comparison below catches any other change.
        let src = fs_security::open_private_file_read(&active)?;
        let frames = crate::blocks::compress(src.take(prefix_len), &cuts, zstd_level, &mut out)?;
        let data_len = frames.iter().map(|f| f.len).sum();
        let trailer = crate::seal::Trailer::new(n, frames.len() as u64, data_len)?;
        out.write_all(&trailer.encode())?;
        out.sync_all()?;
        drop(out);
        // Stream-verify the compressed copy byte-for-byte against the committed raw prefix (R16#18).
        if !compressed_matches_committed_raw(&pinned.path, &active) {
            return Err(FsError::Io(io::Error::other("compressed segment mismatch")));
        }
        match pinned.sync_and_publish(&seg)? {
            fs_security::AtomicWriteOutcome::Synced => {}
            fs_security::AtomicWriteOutcome::PublishedUnsynced(err) => return Err(err.into()),
        }
        let sealed_ms = now_epoch_ms();
        meta.seal_for_segment(&seg)?;
        let idx = dir.join(idx_name(n));
        // Before the index, which completes the segment. A crash in between
        // leaves a file that no later segment matches.
        let blocks_path = dir.join(layout::blocks_name(n));
        let blocks_len = blocks
            .and_then(|blocks| blocks.encode(&meta, &frames, &trailer, sealed_ms))
            .filter(|bytes| fs_security::atomic_write_evidence(&blocks_path, bytes, access).is_ok())
            .map_or(0, |bytes| bytes.len() as u64);
        if let Err(err) = crate::atomic_write_json_with_access(&idx, &meta, access) {
            let _ = fs::remove_file(&blocks_path);
            let _ = fs::remove_file(&seg);
            return Err(err);
        }
        let idx_len = idx.metadata().map_or(0, |m| m.len());
        let removed_raw = remove_active_and_sidecar(&active)?;
        sync_dir(dir);
        Ok((
            meta.compressed_bytes
                .saturating_add(idx_len)
                .saturating_add(blocks_len),
            removed_raw,
        ))
    })();

    settle(res, budget_guard)
}

/// Seal all segments of `dir` again as the writer of version 7 did. It has no
/// owner meanwhile.
#[cfg(feature = "legacy-writer")]
pub fn seal_as_version_7(dir: &Path) -> Result<(), FsError> {
    for (path, _) in layout::list(dir)?.segments {
        let name = path.file_name().and_then(|name| name.to_str());
        let Some(StoreName::Segment(n)) = name.and_then(parse_store_name) else {
            continue;
        };
        let mut raw = Vec::new();
        crate::unverified_text(&path, |file| Box::new(file))?.read_to_end(&mut raw)?;
        fs_security::atomic_write_private(&dir.join(active_name(n)), &raw)?;
        fs::remove_file(dir.join(idx_name(n)))?;
        fs::remove_file(&path)?;
        let access = fs_security::EvidenceAccess::Private;
        if !compress_lines(dir, n, 3, None, access)? {
            return Err(FsError::Io(io::Error::other("nothing to seal")));
        }
    }
    Ok(())
}

#[cfg(test)]
pub(crate) fn compress_old(dir: &Path, n: u64, zstd_level: i32) -> Result<bool, FsError> {
    compress_lines(
        dir,
        n,
        zstd_level,
        None,
        fs_security::EvidenceAccess::Private,
    )
}

#[cfg(test)]
pub(crate) fn compress(dir: &Path, n: u64, zstd_level: i32) -> Result<bool, FsError> {
    compress_with_delta_budgeted(dir, n, zstd_level, None)
}

pub(crate) fn compress_with_access(
    dir: &Path,
    n: u64,
    zstd_level: i32,
    access: fs_security::EvidenceAccess,
) -> Result<bool, FsError> {
    compress_with_delta_budgeted_with_access(dir, n, zstd_level, None, access)
}

/// Summarize complete lines of a raw file using the unified typed `DecodedLine` classifier,
/// populating v4 Bloom indexes for O(1) cold-segment pruning on `trace_id`, `span_id`, and `code`.
#[cfg(test)]
fn summarize_checked(bytes: &[u8]) -> Result<SegmentMeta, ()> {
    let mut builder = SummaryBuilder::new(bytes.len() as u64);
    for raw_line in bytes.split(|&b| b == b'\n') {
        if raw_line.is_empty() {
            continue;
        }
        let line = std::str::from_utf8(raw_line).map_err(|_| ())?;
        builder.line(line, &[raw_line, b"\n"].concat())?;
    }
    Ok(builder.finish().0)
}

/// Retire any duplicate raw `active-<n>.jsonl` for generation `n`, unlink the finalized
/// segment payload first, then its sidecar index, propagating non-`NotFound` errors.
/// Returns total reclaimed bytes on disk.
fn remove_segment_checked(dir: &Path, payload: &Path) -> Result<u64, FsError> {
    let Some(name) = payload.file_name().and_then(|n| n.to_str()) else {
        return Ok(0);
    };
    let mut freed = 0_u64;

    if let Some(StoreName::Segment(n)) = parse_store_name(name) {
        let dup_raw = dir.join(active_name(n));
        if dup_raw.exists() && compressed_matches_committed_raw(payload, &dup_raw) {
            freed = freed.saturating_add(remove_active_and_sidecar(&dup_raw)?);
        }
    }

    let payload_len = match fs::symlink_metadata(payload) {
        Ok(m) => m.len(),
        Err(err) if err.kind() == io::ErrorKind::NotFound => 0,
        Err(err) => return Err(err.into()),
    };
    crate::cache::forget(payload);
    match fs::remove_file(payload) {
        Ok(()) => freed = freed.saturating_add(payload_len),
        Err(err) if err.kind() == io::ErrorKind::NotFound => {}
        Err(err) => return Err(err.into()),
    }

    let sidecars = if let Some(StoreName::Segment(n)) = parse_store_name(name) {
        vec![idx_name(n), layout::blocks_name(n)]
    } else {
        name.strip_suffix(".jsonl.zst")
            .map(|stem| format!("{stem}.meta.json"))
            .into_iter()
            .collect()
    };
    for sc in sidecars {
        let sc = payload.with_file_name(sc);
        // Measure strictly with `symlink_metadata` so unlinking a symlink sidecar never credits
        // its referent's size toward the global cap (R15#12).
        let sc_len = match fs::symlink_metadata(&sc) {
            Ok(m) => m.len(),
            Err(err) if err.kind() == io::ErrorKind::NotFound => 0,
            Err(err) => return Err(err.into()),
        };
        match fs::remove_file(&sc) {
            Ok(()) => freed = freed.saturating_add(sc_len),
            Err(err) if err.kind() == io::ErrorKind::NotFound => {}
            Err(err) => return Err(err.into()),
        }
    }
    Ok(freed)
}

/// Remove the block index of a segment that is gone or was never completed, such
/// as one reclaimed by an older version. The caller owns the stream.
pub(crate) fn remove_orphan_blocks(dir: &Path, n: u64) -> u64 {
    let path = dir.join(layout::blocks_name(n));
    let exists = |name: String| dir.join(name).symlink_metadata().is_ok();
    let Ok(file) = fs::symlink_metadata(&path) else {
        return 0;
    };
    if layout::payload(dir, n).symlink_metadata().is_ok() && exists(idx_name(n))
        || fs::remove_file(&path).is_err()
    {
        return 0;
    }
    file.len()
}

/// Delete the oldest segments past `retain_seconds` or while over `max_bytes`.
/// Durably publishes and syncs `pruned.json` before removing any segment or raw file,
/// and propagates directory sync and unlink failures.
#[cfg(test)]
pub(crate) fn retain(dir: &Path, policy: &Policy, now_ms: u64) -> Result<(usize, usize), FsError> {
    retain_with_delta(dir, policy, now_ms).map(|(age, bytes, _, _)| (age, bytes))
}

pub(crate) fn retain_with_access(
    dir: &Path,
    policy: &Policy,
    now_ms: u64,
    access: fs_security::EvidenceAccess,
) -> Result<(usize, usize), FsError> {
    retain_with_delta_with_access(dir, policy, now_ms, access)
        .map(|(age, bytes, _, _)| (age, bytes))
}

#[cfg(test)]
pub(crate) fn retain_with_delta(
    dir: &Path,
    policy: &Policy,
    now_ms: u64,
) -> Result<(usize, usize, u64, u64), FsError> {
    retain_with_delta_with_access(dir, policy, now_ms, fs_security::EvidenceAccess::Private)
}

pub(crate) fn retain_with_delta_with_access(
    dir: &Path,
    policy: &Policy,
    now_ms: u64,
    access: fs_security::EvidenceAccess,
) -> Result<(usize, usize, u64, u64), FsError> {
    let listing = layout::list_files(dir)?;
    let mut to_remove_segs: Vec<(PathBuf, u64, bool)> = Vec::new();
    let mut remaining = Vec::new();
    let mut pruned_max = None::<u64>;

    if policy.retain_seconds > 0 {
        let cutoff = now_ms.saturating_sub(policy.retain_seconds.saturating_mul(1000));
        for (path, meta) in listing.segments {
            // Trust sidecar `max_ts_ms` only when the full index checksum + payload tag verify;
            // otherwise stream-validate the payload (R13#12, R14#10, R14#17). Retention runs after
            // every seal, so a file that has not changed is not read again just to keep it. The
            // payload is always checked again before it is removed.
            let expired = |max: &u64| *max < cutoff;
            if validated_segment_max_ts_cached(dir, &path, &meta)
                .as_ref()
                .is_some_and(expired)
                && let Some(valid_max) = validated_segment_max_ts(&path, &meta).filter(expired)
            {
                let obs_len = segment_generation_bytes(dir, &path);
                pruned_max = Some(pruned_max.map_or(valid_max, |m: u64| m.max(valid_max)));
                to_remove_segs.push((path, obs_len, true));
                continue;
            }
            remaining.push((path, meta));
        }
    } else {
        remaining = listing.segments;
    }
    // Include observed payload + sidecar (`.idx.json`, `.meta.json`, `.len`) sizes in both
    // starting totals and planned debits so Bloom indexes cannot push a stream over `max_bytes` (R13#13, R14#30).
    let active_bytes: u64 = listing
        .actives
        .iter()
        .map(|p| active_generation_bytes(p))
        .sum();
    let mut total: u64 = active_bytes
        + remaining
            .iter()
            .map(|(p, _)| segment_generation_bytes(dir, p))
            .sum::<u64>();
    if total > policy.max_bytes {
        // Rank size-eviction candidates by validated payload timestamps so a pre-upgrade or
        // untrusted segment with a stale sidecar timestamp is ordered accurately (R12#11, R13#12, R14#10).
        let mut ranked: Vec<(u64, &PathBuf, &SegmentMeta)> = remaining
            .iter()
            .filter_map(|(path, meta)| {
                let valid_max = validated_segment_max_ts_cached(dir, path, meta)?;
                Some((valid_max, path, meta))
            })
            .collect();
        ranked.sort_by(|a, b| a.0.cmp(&b.0).then_with(|| a.1.cmp(b.1)));
        for (_, path, meta) in ranked {
            if total <= policy.max_bytes {
                break;
            }
            let Some(valid_max) = validated_segment_max_ts(path, meta) else {
                continue;
            };
            let (path, obs_bytes) = (path.clone(), segment_generation_bytes(dir, path));
            pruned_max = Some(pruned_max.map_or(valid_max, |m: u64| m.max(valid_max)));
            to_remove_segs.push((path, obs_bytes, false));
            total = total.saturating_sub(obs_bytes);
        }
    }
    let mut raw: Vec<&PathBuf> = listing
        .actives
        .iter()
        .filter(|p| {
            p.file_name()
                .and_then(|n| n.to_str())
                .is_some_and(|n| n.starts_with("active-"))
        })
        .collect();
    raw.pop();
    let mut to_remove_raw: Vec<PathBuf> = Vec::new();
    for path in raw {
        if total <= policy.max_bytes {
            break;
        }
        let len = active_generation_bytes(path);
        let Ok((_, checked_meta, _)) = summarize_active_file_checked(path) else {
            // Corrupt complete line in raw file: keep file so readers report unreadable (#23).
            continue;
        };
        let effective_max = checked_meta.max_ts_ms;
        pruned_max = Some(pruned_max.map_or(effective_max, |m: u64| m.max(effective_max)));
        to_remove_raw.push(path.clone());
        total = total.saturating_sub(len);
    }

    if to_remove_segs.is_empty() && to_remove_raw.is_empty() {
        return Ok((0, 0, 0, 0));
    }
    let mut added_bytes = 0_u64;
    let mut freed_bytes = 0_u64;
    if let Some(max) = pruned_max {
        let pruned_path = dir.join(PRUNED_FILE);
        let old_len = fs::symlink_metadata(&pruned_path).map_or(0, |m| m.len());
        record_pruned_with_access(dir, max, access)?;
        sync_dir_checked(dir)?;
        let new_len = fs::symlink_metadata(&pruned_path).map_or(0, |m| m.len());
        if new_len >= old_len {
            added_bytes = added_bytes.saturating_add(new_len - old_len);
        } else {
            freed_bytes = freed_bytes.saturating_add(old_len - new_len);
        }
    }

    let mut by_age = 0;
    let mut by_bytes = 0;
    for (path, _, is_age) in to_remove_segs {
        freed_bytes = freed_bytes.saturating_add(remove_segment_checked(dir, &path)?);
        if is_age {
            by_age += 1;
        } else {
            by_bytes += 1;
        }
    }
    for path in to_remove_raw {
        freed_bytes = freed_bytes.saturating_add(remove_active_and_sidecar(&path)?);
        by_bytes += 1;
    }
    if by_age + by_bytes > 0 {
        sync_dir_checked(dir)?;
    }
    Ok((by_age, by_bytes, added_bytes, freed_bytes))
}

/// Observed total on-disk bytes for a finalized segment generation (payload + index/meta sidecar) (R14#30).
pub(crate) fn segment_generation_bytes(dir: &Path, seg_path: &Path) -> u64 {
    let mut total = fs::symlink_metadata(seg_path).map_or(0, |m| m.len());
    if let Some(name) = seg_path.file_name().and_then(|n| n.to_str()) {
        if let Some(StoreName::Segment(n)) = parse_store_name(name) {
            for sidecar in [idx_name(n), layout::blocks_name(n)] {
                total = total
                    .saturating_add(fs::symlink_metadata(dir.join(sidecar)).map_or(0, |m| m.len()));
            }
        } else if let Some(stem) = name.strip_suffix(".jsonl.zst") {
            let meta_path = dir.join(format!("{stem}.meta.json"));
            total = total.saturating_add(fs::symlink_metadata(meta_path).map_or(0, |m| m.len()));
        }
    }
    total
}

/// Observed total on-disk bytes for an active file generation (payload + `.len` sidecar) (R14#30).
pub(crate) fn active_generation_bytes(active_path: &Path) -> u64 {
    let payload = fs::symlink_metadata(active_path).map_or(0, |m| m.len());
    let sidecar =
        fs::symlink_metadata(layout::committed_len_path(active_path)).map_or(0, |m| m.len());
    payload.saturating_add(sidecar)
}

/// Baseline decompressed byte budget for small untrusted/pre-upgrade segments (blocks tiny zstd bombs).
const MAX_VALIDATE_DECOMPRESSED_BYTES: u64 = 512 * 1024 * 1024;
/// Upper decompressed byte bound for legitimately large pre-existing segments (R17#12).
const MAX_LEGACY_VALIDATE_DECOMPRESSED_BYTES: u64 = 4 * 1024 * 1024 * 1024;
/// Maximum single line length accepted during bounded streaming segment validation (R14#17).
const MAX_VALIDATE_LINE_BYTES: usize = MAX_RECORD_LINE_BYTES;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
struct FileIdentity {
    dev: u64,
    ino: u64,
    len: u64,
    mtime_sec: i64,
    mtime_nsec: i64,
    ctime_sec: i64,
    ctime_nsec: i64,
}

fn file_identity(path: &Path) -> Option<FileIdentity> {
    let md = fs::symlink_metadata(path).ok()?;
    if md.file_type().is_symlink() || !md.is_file() {
        return None;
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        Some(FileIdentity {
            dev: md.dev(),
            ino: md.ino(),
            len: md.len(),
            mtime_sec: md.mtime(),
            mtime_nsec: md.mtime_nsec(),
            ctime_sec: md.ctime(),
            ctime_nsec: md.ctime_nsec(),
        })
    }
    #[cfg(not(unix))]
    {
        let mtime = md
            .modified()
            .ok()
            .and_then(|t| t.duration_since(std::time::UNIX_EPOCH).ok())
            .unwrap_or_default();
        Some(FileIdentity {
            dev: 0,
            ino: 0,
            len: md.len(),
            mtime_sec: mtime.as_secs() as i64,
            mtime_nsec: i64::from(mtime.subsec_nanos()),
            ctime_sec: 0,
            ctime_nsec: 0,
        })
    }
}

fn sidecar_identity(dir: &Path, seg_path: &Path) -> Option<FileIdentity> {
    let name = seg_path.file_name()?.to_str()?;
    let sc = if let Some(StoreName::Segment(n)) = parse_store_name(name) {
        dir.join(idx_name(n))
    } else {
        let stem = name.strip_suffix(".jsonl.zst")?;
        dir.join(format!("{stem}.meta.json"))
    };
    file_identity(&sc)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
struct SegmentCacheKey {
    seg: FileIdentity,
    sidecar: Option<FileIdentity>,
}

fn validated_segment_cache() -> &'static Mutex<HashMap<SegmentCacheKey, Option<u64>>> {
    static CACHE: OnceLock<Mutex<HashMap<SegmentCacheKey, Option<u64>>>> = OnceLock::new();
    CACHE.get_or_init(|| Mutex::new(HashMap::new()))
}

/// Stream-validate a compressed segment directly from disk with bounded line and decompressed-byte
/// budgets, retaining only definition state and the maximum validated record timestamp (R13#12, R14#10, R17#12).
fn validated_segment_max_ts(path: &Path, meta: &SegmentMeta) -> Option<u64> {
    if meta.is_trusted_for(path) {
        return Some(meta.max_ts_ms);
    }
    let f = fs_security::open_private_file_read(path).ok()?;
    let compressed_len = f.metadata().ok()?.len();
    let max_decompressed = MAX_VALIDATE_DECOMPRESSED_BYTES.max(
        compressed_len
            .saturating_mul(256)
            .min(MAX_LEGACY_VALIDATE_DECOMPRESSED_BYTES),
    );
    drop(f);
    let dec = crate::unverified_text(path, |file| Box::new(file)).ok()?;
    let mut reader = BufReader::new(dec);
    let mut decoder = LineDecoder::default();
    let mut buf = Vec::with_capacity(4096);
    let mut total_bytes = 0_u64;
    let mut max_ts_ms = 0_u64;
    loop {
        buf.clear();
        let remaining = max_decompressed.saturating_sub(total_bytes);
        let cap = ((MAX_VALIDATE_LINE_BYTES + 1) as u64).min(remaining.saturating_add(1));
        let n = (&mut reader).take(cap).read_until(b'\n', &mut buf).ok()?;
        if n == 0 {
            break;
        }
        total_bytes = total_bytes.saturating_add(n as u64);
        if total_bytes > max_decompressed {
            return None;
        }
        if buf.len() > MAX_VALIDATE_LINE_BYTES && !buf.ends_with(b"\n") {
            return None;
        }
        let no_lf = buf.strip_suffix(b"\n").unwrap_or(&buf);
        let raw_line = no_lf.strip_suffix(b"\r").unwrap_or(no_lf);
        if raw_line.is_empty() {
            continue;
        }
        let line = std::str::from_utf8(raw_line).ok()?;
        match decoder.decode_classified(line) {
            DecodedLine::Empty | DecodedLine::Definition => {}
            DecodedLine::Row(rec) => {
                max_ts_ms = max_ts_ms.max(rec.ts_ms);
            }
            DecodedLine::UnresolvedRow(_) | DecodedLine::Corrupt => return None,
        }
    }
    Some(max_ts_ms)
}

fn validated_segment_max_ts_cached(dir: &Path, path: &Path, meta: &SegmentMeta) -> Option<u64> {
    // Enough for 50 GiB of segments. A store above the limit is read again in full.
    const MAX_CACHE_ENTRIES: usize = 64 * 1024;
    let Some(seg_id) = file_identity(path) else {
        return validated_segment_max_ts(path, meta);
    };
    let key = SegmentCacheKey {
        seg: seg_id,
        sidecar: sidecar_identity(dir, path),
    };
    if let Ok(cache) = validated_segment_cache().lock()
        && let Some(&cached) = cache.get(&key)
    {
        return cached;
    }
    let val = validated_segment_max_ts(path, meta);
    if let Ok(mut cache) = validated_segment_cache().lock() {
        if cache.len() >= MAX_CACHE_ENTRIES {
            cache.clear();
        }
        cache.insert(key, val);
    }
    val
}

fn segment_payload_valid(path: &Path, meta: &SegmentMeta) -> bool {
    validated_segment_max_ts(path, meta).is_some()
}

/// Return all valid finalized segments in `dir` ranked ascending by `(validated_max_ts, filename)`
/// using identity-verified caching to avoid quadratic re-hashing during bulk eviction (R17#25).
pub fn list_evictable_segments_dir(dir: &Path) -> Result<Vec<(u64, u64, String)>, FsError> {
    if is_legacy_dir(dir)? {
        return Ok(Vec::new());
    }
    let listing = layout::list_files(dir)?;
    let mut out = Vec::with_capacity(listing.segments.len());
    for (path, meta) in listing.segments {
        let Some(max_ts) = validated_segment_max_ts_cached(dir, &path, &meta) else {
            continue;
        };
        let Some(name) = path
            .file_name()
            .and_then(|n| n.to_str())
            .map(ToOwned::to_owned)
        else {
            continue;
        };
        let gen_bytes = segment_generation_bytes(dir, &path);
        out.push((max_ts, gen_bytes, name));
    }
    out.sort_by(|a, b| (a.0, &a.2).cmp(&(b.0, &b.2)));
    Ok(out)
}

fn pick_oldest_validated_segment(
    dir: &Path,
) -> Result<Option<(u64, u64, PathBuf, String)>, FsError> {
    if is_legacy_dir(dir)? {
        return Ok(None);
    }
    let listing = layout::list_files(dir)?;
    let mut best: Option<(u64, u64, PathBuf, String)> = None;
    for (path, meta) in listing.segments {
        let Some(max_ts) = validated_segment_max_ts_cached(dir, &path, &meta) else {
            continue;
        };
        let Some(name) = path
            .file_name()
            .and_then(|n| n.to_str())
            .map(ToOwned::to_owned)
        else {
            continue;
        };
        let gen_bytes = segment_generation_bytes(dir, &path);
        let is_older = best
            .as_ref()
            .is_none_or(|(b_ts, _, _, b_name)| (max_ts, &name) < (*b_ts, b_name));
        if is_older {
            best = Some((max_ts, gen_bytes, path, name));
        }
    }
    Ok(best)
}

/// Verify that a regular segment file contains at least one committed record (bounded read) (R14#32).
fn segment_has_committed_record(dir: &Path, seg_path: &Path, n: u64) -> bool {
    let idx_path = dir.join(idx_name(n));
    let Ok(seg_md) = fs::symlink_metadata(seg_path) else {
        return false;
    };
    let Ok(idx_md) = fs::symlink_metadata(&idx_path) else {
        return false;
    };
    if !seg_md.is_file() || seg_md.len() == 0 || !idx_md.is_file() || idx_md.len() == 0 {
        return false;
    }
    if let Some(meta) = layout::read_meta(&idx_path)
        && meta.is_trusted_for(seg_path)
    {
        return meta.record_count > 0;
    }
    let Ok(f) = fs_security::open_regular_file_read(seg_path) else {
        return false;
    };
    let Ok(dec) = zstd::stream::read::Decoder::new(f) else {
        return false;
    };
    let mut reader = BufReader::new(dec);
    let mut decoder = LineDecoder::default();
    let mut buf = Vec::with_capacity(4096);
    let mut scanned = 0_usize;
    while scanned < MAX_SEED_SCAN {
        buf.clear();
        let cap = (MAX_VALIDATE_LINE_BYTES + 1).min(MAX_SEED_SCAN - scanned + 1) as u64;
        let Ok(read_n) = (&mut reader).take(cap).read_until(b'\n', &mut buf) else {
            return false;
        };
        if read_n == 0 {
            break;
        }
        scanned = scanned.saturating_add(read_n);
        if !buf.ends_with(b"\n") {
            return false;
        }
        if let Ok(s) = std::str::from_utf8(&buf) {
            let line = s.trim_end_matches(['\r', '\n']);
            if matches!(decoder.decode_classified(line), DecodedLine::Row(_)) {
                return true;
            }
        }
    }
    false
}

/// Verify that a regular active file contains at least one complete committed record within its
/// committed `.len` boundary (bounded read) (R14#32).
const MAX_SEED_SCAN: usize = 4 * 1024 * 1024;

fn active_has_committed_record(path: &Path) -> bool {
    let Ok(md) = fs::symlink_metadata(path) else {
        return false;
    };
    if !md.is_file() || md.len() == 0 {
        return false;
    }
    let Ok((bounded, limit)) = layout::open_active_bounded(path) else {
        return false;
    };
    // Verify that the committed prefix ends on a newline before scanning rows
    // (R15#25). After a power loss, it can be shorter than the newest length.
    if limit.is_some() {
        let Some(last) = bounded.limit().checked_sub(1) else {
            return false;
        };
        let Ok(mut check_f) = fs_security::open_regular_file_read(path) else {
            return false;
        };
        let mut last_b = [0_u8; 1];
        if std::io::Seek::seek(&mut check_f, std::io::SeekFrom::Start(last)).is_err()
            || check_f.read_exact(&mut last_b).is_err()
            || last_b[0] != b'\n'
        {
            return false;
        }
    }
    let mut reader = BufReader::new(bounded);
    let mut decoder = LineDecoder::default();
    let mut buf = Vec::with_capacity(4096);
    let mut scanned = 0_usize;
    while scanned < MAX_SEED_SCAN {
        buf.clear();
        let cap = (MAX_VALIDATE_LINE_BYTES + 1).min(MAX_SEED_SCAN - scanned + 1) as u64;
        let Ok(read_n) = (&mut reader).take(cap).read_until(b'\n', &mut buf) else {
            return false;
        };
        if read_n == 0 {
            break;
        }
        scanned = scanned.saturating_add(read_n);
        if !buf.ends_with(b"\n") {
            return false;
        }
        if let Ok(s) = std::str::from_utf8(&buf) {
            let line = s.trim_end_matches(['\r', '\n']);
            if matches!(decoder.decode_classified(line), DecodedLine::Row(_)) {
                return true;
            }
        }
    }
    false
}

/// Return `true` only when `dir` holds actual committed stream payload: a regular finalized segment
/// pair containing a committed record, or a regular active file containing at least one complete
/// committed record within its verified `.len` boundary (R11#15, R12#13, R13#11, R14#32).
#[must_use]
pub fn has_committed_stream_data(dir: &Path) -> bool {
    let Ok(entries) = fs::read_dir(dir) else {
        return false;
    };
    entries.flatten().any(|e| {
        let path = e.path();
        let Some(name) = e.file_name().to_str().map(ToOwned::to_owned) else {
            return false;
        };
        if let Some(StoreName::Segment(n)) = parse_store_name(&name) {
            return segment_has_committed_record(dir, &path, n);
        }
        if let Some(StoreName::Active(_)) = parse_store_name(&name) {
            return active_has_committed_record(&path);
        }
        false
    })
}

/// Return `(validated_max_ts_ms, generation_bytes, filename)` for the oldest finalized segment in `dir`.
pub fn oldest_evictable_segment_dir(dir: &Path) -> Result<Option<(u64, u64, String)>, FsError> {
    Ok(pick_oldest_validated_segment(dir)?
        .map(|(max_ts, gen_bytes, _, name)| (max_ts, gen_bytes, name)))
}

pub(crate) fn oldest_evictable_segment(dir: &Path) -> Result<Option<(u64, u64, String)>, FsError> {
    oldest_evictable_segment_dir(dir)
}

/// Advance `pruned.json` and return `(added_bytes, freed_bytes)` delta of the watermark file.
/// Performs zero disk writes when the existing durable watermark already covers `max` (R17#9).
fn record_pruned_with_delta_with_access(
    dir: &Path,
    max: u64,
    access: fs_security::EvidenceAccess,
) -> Result<(u64, u64), FsError> {
    let current = read_pruned_checked(dir)?;
    if current.is_some_and(|cur| cur >= max) {
        return Ok((0, 0));
    }
    let pruned_path = dir.join(PRUNED_FILE);
    let old_len = fs::symlink_metadata(&pruned_path).map_or(0, |m| m.len());
    crate::atomic_write_json_with_access(
        &pruned_path,
        &Pruned {
            pruned_effective_max_ms: max,
        },
        access,
    )?;
    sync_dir_checked(dir)?;
    let new_len = fs::symlink_metadata(&pruned_path).map_or(0, |m| m.len());
    if new_len >= old_len {
        Ok((new_len - old_len, 0))
    } else {
        Ok((0, old_len - new_len))
    }
}

/// Return `true` when `dir` already has a valid `pruned.json` watermark file on disk.
#[must_use]
pub fn stream_has_watermark(dir: &Path) -> bool {
    matches!(read_pruned_checked(dir), Ok(Some(_)))
}

/// Return `true` when `dir` already has a valid `pruned.json` watermark `>= ts_ms`, so evicting
/// a victim at `ts_ms` requires zero watermark temporary workspace (R17#9).
#[must_use]
pub fn stream_watermark_covers(dir: &Path, ts_ms: u64) -> bool {
    matches!(read_pruned_checked(dir), Ok(Some(cur)) if cur >= ts_ms)
}

/// Evict the oldest finalized segment in `dir` only if its filename still equals `expected_name`
/// under the same validated-timestamp ranking, revalidating the selected victim directly from
/// disk before advancing `pruned.json` and unlinking (R11#11, R12#11, R14#3, R17#25).
pub(crate) fn evict_segment_if_oldest_with_delta(
    dir: &Path,
    expected_name: &str,
) -> Result<(u64, u64), FsError> {
    evict_segment_if_oldest_with_delta_access(
        dir,
        expected_name,
        fs_security::EvidenceAccess::Private,
    )
}

pub(crate) fn evict_segment_if_oldest_with_delta_access(
    dir: &Path,
    expected_name: &str,
    access: fs_security::EvidenceAccess,
) -> Result<(u64, u64), FsError> {
    let Some((_, _, path, name)) = pick_oldest_validated_segment(dir)? else {
        return Ok((0, 0));
    };
    if name != expected_name {
        return Ok((0, 0));
    }
    let fresh_meta = match parse_store_name(&name) {
        Some(StoreName::Segment(n)) => layout::read_meta(&dir.join(idx_name(n))),
        _ => name
            .strip_suffix(".jsonl.zst")
            .and_then(|stem| layout::read_meta(&dir.join(format!("{stem}.meta.json")))),
    }
    .unwrap_or_else(|| SegmentMeta::untrusted(name.clone()));
    let Some(max_ts) = validated_segment_max_ts(&path, &fresh_meta) else {
        return Ok((0, 0));
    };
    let (added, wm_freed) = record_pruned_with_delta_with_access(dir, max_ts, access)?;
    let freed = remove_segment_checked(dir, &path)?;
    sync_dir_checked(dir)?;
    Ok((added, freed.saturating_add(wm_freed)))
}

pub(crate) fn evict_segment_if_oldest(dir: &Path, expected_name: &str) -> Result<u64, FsError> {
    Ok(evict_segment_if_oldest_with_delta(dir, expected_name)?.1)
}

/// Return `(effective_max_ts_ms, raw_generation_bytes, filename)` for the oldest reclaimable
/// raw `active-*.jsonl` file in `dir`, excluding legacy 0.1 stream dirs (#12, #13, R14#4, R14#30).
pub fn oldest_evictable_raw_dir(
    dir: &Path,
    include_newest: bool,
) -> Result<Option<(u64, u64, String)>, FsError> {
    if is_legacy_dir(dir)? {
        return Ok(None);
    }
    let listing = layout::list(dir)?;
    let mut raws: Vec<&PathBuf> = listing
        .actives
        .iter()
        .filter(|p| {
            p.file_name()
                .and_then(|n| n.to_str())
                .is_some_and(|n| n.starts_with("active-"))
        })
        .collect();
    if !include_newest {
        raws.pop();
    }
    let mut best: Option<(u64, u64, String)> = None;
    for path in raws {
        let Ok((_, checked_meta, _)) = summarize_active_file_checked(path) else {
            continue;
        };
        let len = active_generation_bytes(path);
        let eff_max = checked_meta.max_ts_ms;
        let Some(name) = path.file_name().and_then(|n| n.to_str()) else {
            continue;
        };
        if best
            .as_ref()
            .is_none_or(|(b_ts, _, b_name)| (eff_max, name) < (*b_ts, b_name.as_str()))
        {
            best = Some((eff_max, len, name.to_owned()));
        }
    }
    Ok(best)
}

pub(crate) fn evict_raw_if_oldest_with_delta(
    dir: &Path,
    expected_name: &str,
    include_newest: bool,
) -> Result<(u64, u64), FsError> {
    evict_raw_if_oldest_with_delta_access(
        dir,
        expected_name,
        include_newest,
        fs_security::EvidenceAccess::Private,
    )
}

pub(crate) fn evict_raw_if_oldest_with_delta_access(
    dir: &Path,
    expected_name: &str,
    include_newest: bool,
    access: fs_security::EvidenceAccess,
) -> Result<(u64, u64), FsError> {
    let Some((eff_max, _, name)) = oldest_evictable_raw_dir(dir, include_newest)? else {
        return Ok((0, 0));
    };
    if name != expected_name {
        return Ok((0, 0));
    }
    let (added, wm_freed) = record_pruned_with_delta_with_access(dir, eff_max, access)?;
    let freed = remove_active_and_sidecar(&dir.join(&name))?;
    sync_dir_checked(dir)?;
    Ok((added, freed.saturating_add(wm_freed)))
}

pub(crate) fn evict_raw_if_oldest(
    dir: &Path,
    expected_name: &str,
    include_newest: bool,
) -> Result<u64, FsError> {
    Ok(evict_raw_if_oldest_with_delta(dir, expected_name, include_newest)?.1)
}

pub(crate) fn oldest_evictable_sealed_raw_in(
    dir: &Path,
    allowed_sealed_gens: &[u64],
) -> Option<(u64, String)> {
    let mut best: Option<(u64, String)> = None;
    for &n in allowed_sealed_gens {
        let name = active_name(n);
        let path = dir.join(&name);
        let Ok((_, checked_meta, _)) = summarize_active_file_checked(&path) else {
            continue;
        };
        let eff_max = checked_meta.max_ts_ms;
        if best
            .as_ref()
            .is_none_or(|(b_ts, b_name)| (eff_max, name.as_str()) < (*b_ts, b_name.as_str()))
        {
            best = Some((eff_max, name));
        }
    }
    best
}

pub fn reconcile_dormant_indexless_segments(dir: &Path, _lock: &File) -> bool {
    let Ok(entries) = fs::read_dir(dir) else {
        return false;
    };
    let pruned_watermark = read_pruned_checked(dir).ok().flatten();
    let mut removed_any = false;
    for entry in entries.flatten() {
        let Some(name) = entry.file_name().to_str().map(ToOwned::to_owned) else {
            continue;
        };
        let Some(StoreName::Segment(n)) = parse_store_name(&name) else {
            continue;
        };
        if dir.join(idx_name(n)).exists() {
            continue;
        }
        let seg_path = entry.path();
        if !fs::symlink_metadata(&seg_path)
            .ok()
            .is_some_and(|m| !m.file_type().is_symlink() && m.is_file())
        {
            continue;
        }
        let active_path = dir.join(active_name(n));
        let disposable = (active_path.exists()
            && compressed_matches_committed_raw(&seg_path, &active_path))
            || pruned_watermark.is_some_and(|wm| {
                validated_segment_max_ts(&seg_path, &SegmentMeta::untrusted(String::new()))
                    .is_some_and(|max_ts| max_ts <= wm)
            });
        if disposable && fs::remove_file(&seg_path).is_ok() {
            removed_any = true;
        }
    }
    removed_any
}

pub(crate) fn evict_sealed_raw_if_oldest_in_with_delta_access(
    dir: &Path,
    allowed_sealed_gens: &[u64],
    expected_name: Option<&str>,
    access: fs_security::EvidenceAccess,
) -> Result<(u64, u64), FsError> {
    let Some((eff_max, name)) = oldest_evictable_sealed_raw_in(dir, allowed_sealed_gens) else {
        return Ok((0, 0));
    };
    if let Some(exp) = expected_name
        && name != exp
    {
        return Ok((0, 0));
    }
    let path = dir.join(&name);
    let (added, wm_freed) = record_pruned_with_delta_with_access(dir, eff_max, access)?;
    let freed = remove_active_and_sidecar(&path)?;
    sync_dir_checked(dir)?;
    Ok((added, freed.saturating_add(wm_freed)))
}

pub(crate) fn evict_oldest_sealed_raw_in_with_delta_access(
    dir: &Path,
    allowed_sealed_gens: &[u64],
    access: fs_security::EvidenceAccess,
) -> Result<(u64, u64), FsError> {
    evict_sealed_raw_if_oldest_in_with_delta_access(dir, allowed_sealed_gens, None, access)
}

/// Non-blockingly validate and acquire the exclusive `owner.lock` for a writable v2 stream directory.
/// Excludes read-only legacy 0.1 directories BEFORE creating or opening `owner.lock` (R14#4).
pub fn try_lock_stream_dir(dir: &Path) -> Result<File, FsError> {
    fs_security::validate_dir_read_only(dir)?;
    if is_legacy_dir(dir)? {
        return Err(FsError::LegacyLayout);
    }
    let lock = fs_security::open_private_file_rw(&dir.join(LOCK_FILE), true)?;
    match lock.try_lock() {
        Ok(()) => Ok(lock),
        Err(fs::TryLockError::WouldBlock) => Err(FsError::StreamBusy),
        Err(fs::TryLockError::Error(err)) => Err(err.into()),
    }
}

/// Evict `expected_name` raw file when the caller already holds the stream's `owner.lock`,
/// returning `(added_bytes, freed_bytes)`.
pub fn evict_oldest_raw_with_delta_and_lock(
    dir: &Path,
    expected_name: &str,
    _lock: &File,
) -> Result<(u64, u64), FsError> {
    evict_raw_if_oldest_with_delta(dir, expected_name, true)
}

/// Evict `expected_name` raw file under `owner.lock` while preserving `access` on `pruned.json`.
pub fn evict_oldest_raw_with_delta_and_lock_access(
    dir: &Path,
    expected_name: &str,
    _lock: &File,
    access: fs_security::EvidenceAccess,
) -> Result<(u64, u64), FsError> {
    evict_raw_if_oldest_with_delta_access(dir, expected_name, true, access)
}

/// Evict `expected_name` raw file when the caller already holds the stream's `owner.lock`.
pub fn evict_oldest_raw_with_lock(
    dir: &Path,
    expected_name: &str,
    _lock: &File,
) -> Result<u64, FsError> {
    evict_raw_if_oldest(dir, expected_name, true)
}

pub fn evict_oldest_raw_locked(dir: &Path, expected_name: &str) -> Result<u64, FsError> {
    let lock = try_lock_stream_dir(dir)?;
    let res = evict_raw_if_oldest(dir, expected_name, true);
    drop(lock);
    res
}

/// Sum bytes in `dir` that are genuinely evictable (finalized segments + their index
/// sidecars, plus valid non-corrupt `active-*.jsonl` files + `.len` sidecars). Excludes
/// legacy 0.1 streams (without creating `owner.lock`), corrupt-watermark streams, policy files,
/// locks, watermarks, quarantined files, corrupt raw files, and busy streams (R7#5, R14#4, R14#34).
#[must_use]
pub fn reclaimable_stream_bytes(dir: &Path, check_lock: bool) -> u64 {
    if is_legacy_dir(dir).unwrap_or(true) {
        return 0;
    }
    if read_pruned_checked(dir).is_err() {
        return 0;
    }
    if check_lock {
        if fs_security::validate_dir_read_only(dir).is_err() {
            return 0;
        }
        let Ok(lock) = fs_security::open_private_file_rw(&dir.join(LOCK_FILE), true) else {
            return 0;
        };
        if lock.try_lock().is_err() {
            return 0;
        }
    }
    let Ok(listing) = layout::list_files(dir) else {
        return 0;
    };
    let mut bytes = 0_u64;
    for (seg_path, seg_meta) in &listing.segments {
        if !segment_payload_valid(seg_path, seg_meta) {
            continue;
        }
        bytes = bytes.saturating_add(segment_generation_bytes(dir, seg_path));
    }
    for raw_path in &listing.actives {
        let is_store_raw = raw_path
            .file_name()
            .and_then(|n| n.to_str())
            .and_then(parse_store_name)
            .is_some_and(|sn| matches!(sn, StoreName::Active(_)));
        if !is_store_raw {
            continue;
        }
        if summarize_active_file_checked(raw_path).is_ok() {
            bytes = bytes.saturating_add(active_generation_bytes(raw_path));
        }
    }
    bytes
}

/// Evict `expected_name` finalized segment when the caller already holds the stream's `owner.lock`,
/// returning `(added_bytes, freed_bytes)`.
pub fn evict_oldest_segment_with_delta_and_lock(
    dir: &Path,
    expected_name: &str,
    _lock: &File,
) -> Result<(u64, u64), FsError> {
    evict_segment_if_oldest_with_delta(dir, expected_name)
}

/// Evict `expected_name` finalized segment under `owner.lock` while preserving `access` on `pruned.json`.
pub fn evict_oldest_segment_with_delta_and_lock_access(
    dir: &Path,
    expected_name: &str,
    _lock: &File,
    access: fs_security::EvidenceAccess,
) -> Result<(u64, u64), FsError> {
    evict_segment_if_oldest_with_delta_access(dir, expected_name, access)
}

/// Evict `expected_name` finalized segment when the caller already holds the stream's `owner.lock`.
pub fn evict_oldest_segment_with_lock(
    dir: &Path,
    expected_name: &str,
    _lock: &File,
) -> Result<u64, FsError> {
    evict_segment_if_oldest(dir, expected_name)
}

pub fn evict_oldest_segment_locked(dir: &Path, expected_name: &str) -> Result<u64, FsError> {
    let lock = try_lock_stream_dir(dir)?;
    let res = evict_segment_if_oldest(dir, expected_name);
    drop(lock);
    res
}

/// Owner-coordinated age-only retention sweep for a dormant unopened stream directory (R14#31).
/// Skips legacy 0.1 directories and busy streams without blocking; returns
/// `(removed_segments, added_bytes, freed_bytes)`.
pub fn retain_unopened_age_only(
    dir: &Path,
    retain_seconds: u64,
    now_ms: u64,
) -> Result<(usize, u64, u64), FsError> {
    retain_unopened_age_only_with_access(
        dir,
        retain_seconds,
        now_ms,
        fs_security::EvidenceAccess::Private,
    )
}

/// Read-only, lock-free estimate of on-disk bytes in `dir` that would immediately
/// become eligible for age-based reclamation under `retain_seconds` at `now_ms`.
/// Returns `0` when `retain_seconds == 0` (age-unlimited) or when the directory is unreadable.
#[must_use]
pub fn estimate_age_reclaimable_bytes(dir: &Path, retain_seconds: u64, now_ms: u64) -> u64 {
    if retain_seconds == 0 {
        return 0;
    }
    let Ok(listing) = layout::list_files(dir) else {
        return 0;
    };
    let cutoff = now_ms.saturating_sub(retain_seconds.saturating_mul(1000));
    let mut eligible = 0_u64;
    for (path, meta) in &listing.segments {
        let max_ts = validated_segment_max_ts_cached(dir, path, meta).unwrap_or(meta.max_ts_ms);
        if max_ts > 0 && max_ts < cutoff {
            eligible = eligible.saturating_add(segment_generation_bytes(dir, path));
        }
    }
    for raw_path in &listing.actives {
        let Some(fname) = raw_path.file_name().and_then(|n| n.to_str()) else {
            continue;
        };
        if !matches!(layout::parse_store_name(fname), Some(StoreName::Active(_))) {
            continue;
        }
        if let Ok((_, summary, _)) = summarize_active_file_checked(raw_path)
            && summary.record_count > 0
            && summary.max_ts_ms < cutoff
        {
            eligible = eligible.saturating_add(active_generation_bytes(raw_path));
        }
    }
    eligible
}

pub fn retain_unopened_age_only_with_access(
    dir: &Path,
    retain_seconds: u64,
    now_ms: u64,
    access: fs_security::EvidenceAccess,
) -> Result<(usize, u64, u64), FsError> {
    if retain_seconds == 0 {
        return Ok((0, 0, 0));
    }
    if is_legacy_dir(dir)? {
        return Ok((0, 0, 0));
    }
    let has_store_files = fs::read_dir(dir).ok().is_some_and(|entries| {
        entries.flatten().any(|e| {
            e.file_name().to_str().is_some_and(|n| {
                matches!(
                    layout::parse_store_name(n),
                    Some(StoreName::Segment(_) | StoreName::Active(_))
                )
            })
        })
    });
    if !has_store_files {
        return Ok((0, 0, 0));
    }
    let lock = match try_lock_stream_dir(dir) {
        Ok(l) => l,
        Err(FsError::StreamBusy | FsError::LegacyLayout) => return Ok((0, 0, 0)),
        Err(err) => return Err(err),
    };
    let policy = Policy {
        retain_seconds,
        max_bytes: u64::MAX,
        ..Policy::default()
    };
    let (mut by_age, _, mut added, mut freed) =
        retain_with_delta_with_access(dir, &policy, now_ms, access)?;

    // Also age-prune dormant v2 raw active files whose validated max_ts < cutoff (R15#29).
    let cutoff = now_ms.saturating_sub(retain_seconds.saturating_mul(1000));
    if let Ok(listing) = layout::list(dir) {
        for raw_path in listing.actives {
            let Some(fname) = raw_path.file_name().and_then(|n| n.to_str()) else {
                continue;
            };
            if !matches!(layout::parse_store_name(fname), Some(StoreName::Active(_))) {
                continue;
            }
            let Ok((_, summary, _)) = summarize_active_file_checked(&raw_path) else {
                continue;
            };
            let max_ts = summary.max_ts_ms;
            if summary.record_count == 0 {
                continue;
            }
            if max_ts < cutoff {
                // Always complete a durable watermark barrier before unlinking dormant raw files (R16#9).
                let (wm_added, wm_freed) =
                    record_pruned_with_delta_with_access(dir, max_ts, access)?;
                added = added.saturating_add(wm_added);
                freed = freed.saturating_add(wm_freed);
                freed = freed.saturating_add(remove_active_and_sidecar(&raw_path)?);
                sync_dir_checked(dir)?;
                by_age += 1;
            }
        }
    }
    drop(lock);
    Ok((by_age, added, freed))
}

/// Raw store files that are finished (every active file except the newest) and not
/// yet compressed — including files sealed after a failed append.
pub(crate) fn pending_raw(dir: &Path) -> Vec<u64> {
    let Ok(listing) = layout::list(dir) else {
        return Vec::new();
    };
    let mut ns: Vec<u64> = listing
        .actives
        .iter()
        .filter_map(|p| p.file_name()?.to_str().and_then(parse_store_name))
        .filter_map(|v| match v {
            StoreName::Active(n) => Some(n),
            _ => None,
        })
        .collect();
    ns.sort_unstable();
    ns.pop();
    ns
}

/// `pruned.json`: the newest effective time ever removed by retention. Queries
/// whose window starts at or before it are reported as partial.
#[derive(serde::Serialize, serde::Deserialize, Default)]
pub(crate) struct Pruned {
    pub(crate) pruned_effective_max_ms: u64,
}

pub(crate) const PRUNED_FILE: &str = "pruned.json";

pub(crate) fn read_pruned_checked(dir: &Path) -> Result<Option<u64>, FsError> {
    match fs_security::read_regular_file_bounded(&dir.join(PRUNED_FILE), 64 * 1024) {
        Ok(bytes) => {
            let p: Pruned = serde_json::from_slice(&bytes)?;
            Ok(Some(p.pruned_effective_max_ms))
        }
        Err(err) if err.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(err) => Err(err.into()),
    }
}

pub(crate) fn read_pruned(dir: &Path) -> Option<u64> {
    read_pruned_checked(dir).ok().flatten()
}

/// Persist a monotonic `pruned.json` watermark. Distinguishes absence from read/parse corruption
/// and refuses destructive eviction whenever an existing watermark cannot be read (R14#34).
fn record_pruned_with_access(
    dir: &Path,
    max: u64,
    access: fs_security::EvidenceAccess,
) -> Result<(), FsError> {
    let current = read_pruned_checked(dir)?;
    if current.is_none_or(|cur| max > cur) {
        crate::atomic_write_json_with_access(
            &dir.join(PRUNED_FILE),
            &Pruned {
                pruned_effective_max_ms: max,
            },
            access,
        )?;
    }
    Ok(())
}

/// Synchronous owner API, used by the CLI and by simple embedders. Records are
/// buffered in memory and appended in batches; `flush`, `rotate_now`, and drop
/// write the buffer. For applications that must never block, use
/// [`crate::AsyncLogWriter`].
pub struct LogFsStore {
    pub(crate) core: StreamCore,
    buffer: Vec<Pending>,
    buffered_bytes: usize,
    written_records: u64,
    dropped_records: u64,
    store_errors: u64,
}

const SYNC_BUFFER_BYTES: usize = 64 * 1024;

impl LogFsStore {
    /// Become the owner of `dir`. Fails with [`FsError::StreamBusy`] if another
    /// process owns it.
    pub fn open(dir: impl AsRef<Path>, policy: Option<Policy>) -> Result<Self, FsError> {
        Self::open_with_access(dir, policy, fs_security::EvidenceAccess::Private)
    }

    /// Become the owner of `dir` with the specified [`fs_security::EvidenceAccess`] policy.
    pub fn open_with_access(
        dir: impl AsRef<Path>,
        policy: Option<Policy>,
        access: fs_security::EvidenceAccess,
    ) -> Result<Self, FsError> {
        let core = StreamCore::open_with_access(dir.as_ref(), policy, access)?;
        let initial_errors = u64::from(core.open_sync_error.is_some());
        Ok(Self {
            core,
            buffer: Vec::new(),
            buffered_bytes: 0,
            written_records: 0,
            dropped_records: 0,
            store_errors: initial_errors,
        })
    }

    #[must_use]
    pub fn dir(&self) -> &Path {
        self.core.dir()
    }

    #[must_use]
    pub fn policy(&self) -> &Policy {
        self.core.policy()
    }

    /// Write a legacy (0.1) row; it is stored as a record.
    pub fn write_legacy_row(&mut self, record: &Row) -> Result<(), FsError> {
        let view = vela_core::LegacyRowView {
            record,
            received_unix_nano: now_epoch_ms().saturating_mul(1_000_000),
        };
        self.push(DefRef::Service(record.service.clone()), &view)
    }

    /// Write a record with its resource/scope definition (`res` is ignored
    /// and assigned by the store).
    pub fn write(
        &mut self,
        record: &LogRecord,
        def: Option<&Arc<Definition>>,
    ) -> Result<(), FsError> {
        let mut record = record.clone();
        record.res = None;
        let mut line = Vec::with_capacity(512);
        // A line too long for the store is refused below.
        let _ = record.write_compact_json(&mut line, MAX_RECORD_LINE_BYTES);
        self.push_line(
            def.map_or(DefRef::None, |d| DefRef::Def(Arc::clone(d))),
            line,
        )
    }

    fn push(&mut self, def: DefRef, record: &impl serde::Serialize) -> Result<(), FsError> {
        self.push_line(def, serde_json::to_vec(record)?)
    }

    fn push_line(&mut self, def: DefRef, line: Vec<u8>) -> Result<(), FsError> {
        let def_too_large = match &def {
            DefRef::None => false,
            DefRef::Service(svc) => {
                Definition::service(svc).to_line(u32::MAX).len() + 1 > MAX_RECORD_LINE_BYTES
            }
            DefRef::Def(d) => d.to_line(u32::MAX).len() + 1 > MAX_RECORD_LINE_BYTES,
        };
        if def_too_large || line.len().saturating_add(MAX_RES_SUFFIX_BYTES) > MAX_RECORD_LINE_BYTES
        {
            self.dropped_records += 1;
            return Err(FsError::Io(io::Error::new(
                io::ErrorKind::InvalidInput,
                "serialized record or definition exceeds maximum on-disk line size",
            )));
        }
        self.buffered_bytes += line.len();
        self.buffer.push(Pending {
            def,
            line,
            received_span: None,
            _def_charge: None,
        });
        self.written_records += 1;
        if self.buffered_bytes >= SYNC_BUFFER_BYTES {
            self.flush_buffer(now_epoch_ms())?;
        }
        Ok(())
    }

    fn flush_buffer(&mut self, now_ms: u64) -> Result<(), FsError> {
        let buf = std::mem::take(&mut self.buffer);
        self.buffered_bytes = 0;
        if let Err(err) = self.core.append_records(&buf, now_ms) {
            self.store_errors += 1;
            self.dropped_records += buf.len() as u64;
            return Err(err);
        }
        if self.core.rotation_due(now_ms) {
            self.core.rotate()?;
        }
        Ok(())
    }

    /// Close the active file and compress every finished file now.
    pub fn rotate_now(&mut self, now_ms: u64) -> Result<bool, FsError> {
        self.flush_buffer(now_ms)?;
        let rotated = self.core.rotate()?.is_some();
        self.compress_finished();
        Ok(rotated)
    }

    /// Compress every finished raw file. Failures (disk full) are counted and the
    /// file stays queued for the next attempt.
    fn compress_finished(&mut self) {
        let level = self.core.policy().zstd_level;
        let access = self.core.access;
        let mut retry = Vec::new();
        for n in std::mem::take(&mut self.core.finished) {
            if compress_with_access(self.core.dir(), n, level, access).is_err() {
                self.store_errors += 1;
                retry.push(n);
            }
        }
        self.core.finished = retry;
    }

    pub fn maintain_report(
        &mut self,
        now_ms: u64,
        force_rotate: bool,
    ) -> Result<MaintainReport, FsError> {
        self.flush_buffer(now_ms)?;
        let rotated = if force_rotate || self.core.rotation_due(now_ms) {
            self.core.rotate()?.is_some()
        } else {
            false
        };
        // Free space first so a full disk cannot block compression, then compress,
        // then apply retention to the new segments.
        let access = self.core.access;
        let (a1, b1) = retain_with_access(self.core.dir(), self.core.policy(), now_ms, access)?;
        self.compress_finished();
        let (a2, b2) = retain_with_access(self.core.dir(), self.core.policy(), now_ms, access)?;
        let (pruned_by_age, pruned_by_bytes) = (a1 + a2, b1 + b2);
        Ok(MaintainReport {
            rotated,
            pruned_by_age,
            pruned_by_bytes,
            owner_busy: false,
            health: self.health()?,
        })
    }

    #[must_use]
    pub fn active_bytes(&self) -> u64 {
        self.core.active_bytes()
    }

    /// Records accepted by `write`/`write_legacy_row`, and those of them lost to store
    /// errors.
    #[must_use]
    pub fn counters(&self) -> (u64, u64) {
        (self.written_records, self.dropped_records)
    }
}

impl Drop for LogFsStore {
    fn drop(&mut self) {
        let _ = self.flush_buffer(now_epoch_ms());
    }
}

impl LocalSink for LogFsStore {
    type Error = FsError;
    fn write(
        &mut self,
        record: &LogRecord,
        definition: Option<&Arc<Definition>>,
    ) -> Result<(), Self::Error> {
        LogFsStore::write(self, record, definition)
    }
    fn flush(&mut self) -> Result<(), Self::Error> {
        self.flush_buffer(now_epoch_ms())
    }
    fn maintain(&mut self, now_ms: u64) -> Result<(), Self::Error> {
        self.maintain_report(now_ms, false).map(|_| ())
    }
    fn health(&self) -> Result<SinkHealth, Self::Error> {
        let mut h = crate::dir_health(self.core.dir())?;
        h.written_records = self.written_records;
        h.dropped_records = self.dropped_records;
        h.store_errors = self.store_errors;
        Ok(h)
    }
}

/// Count complete NDJSON lines in a reader (used by tests and stats).
#[allow(dead_code)]
pub(crate) fn count_lines<R: Read>(r: R) -> usize {
    BufReader::new(r).lines().map_while(Result::ok).count()
}

#[cfg(test)]
pub(crate) fn tests_summarize(raw: &[u8], seg: &Path) -> SegmentMeta {
    let mut meta = summarize_checked(raw).expect("valid test raw");
    meta.file = seg
        .file_name()
        .and_then(|n| n.to_str())
        .unwrap_or_default()
        .to_owned();
    if seg.exists() {
        if meta.seal_for_segment(seg).is_err() {
            // A payload without a seal trailer has a version 6 index.
            meta.version = 6;
            let _ = meta.seal_for_segment(seg);
        }
    } else {
        meta.compressed_bytes = 0;
    }
    meta
}
