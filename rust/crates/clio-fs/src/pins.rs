//! Owner-managed durable retention pins for `LogFs` streams.
//!
//! `<stream_dir>/pins.json` is written only under the stream's ownership.
//! Admission is serialized store-wide by `<data_dir>/pins.lock`, always taken
//! before a stream's `owner.lock`, so concurrent pins cannot overrun the budget.
use crate::{
    POLICY_FILE, Policy,
    fs_security::{self, EvidenceAccess},
    layout::{self, StoreName},
    store::{self, sync_dir_checked},
};
use clio_core::batch::safe_id;
use serde::{Deserialize, Serialize};
use std::{
    collections::BTreeSet,
    fs::{self, File},
    io::{Error, ErrorKind, Result},
    path::{Path, PathBuf},
    time::{Duration, Instant},
};

pub const PINS_FILE: &str = "pins.json";
pub const PINS_LOCK_FILE: &str = "pins.lock";
pub const MAX_PINS_PER_STREAM: usize = 256;
pub const MAX_PINS_BYTES: usize = 256 * 1024;
const DAY_MS: u64 = 86_400_000;
pub const DEFAULT_MAX_PIN_TTL_MS: u64 = 30 * DAY_MS;
pub const HARD_MAX_PIN_TTL_MS: u64 = 365 * DAY_MS;

pub const INVALID: &str = "invalid_argument";
pub const NOT_FOUND: &str = "pin_not_found";
pub const GENERATION_NOT_FOUND: &str = "pin_generation_not_found";
pub const BUDGET: &str = "pin_budget_exceeded";
pub const LIMIT: &str = "pin_limit_exceeded";
pub const EXISTS: &str = "pin_exists";
pub const BUSY: &str = "pins_busy";

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StreamPin {
    pub pin_id: String,
    pub min_generation: u64,
    pub max_generation: u64,
    pub created_ms: u64,
    pub expires_ms: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub snapshot_id: Option<String>,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StreamPinsV1 {
    pub v: u8,
    pub pins: Vec<StreamPin>,
}
impl Default for StreamPinsV1 {
    fn default() -> Self {
        Self { v: 1, pins: vec![] }
    }
}
/// A requested pin. The owner assigns times, and an ID when absent.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Request {
    pub min_generation: u64,
    pub max_generation: u64,
    pub ttl_ms: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pin_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub snapshot_id: Option<String>,
}
#[derive(Clone, Copy, Debug)]
pub struct Limits {
    pub max_ttl_ms: u64,
    /// `0` disables pinning.
    pub max_pinned_bytes: u64,
    pub global_max_bytes: u64,
}
impl Limits {
    /// Documented defaults for a store with the given global cap.
    #[must_use]
    pub const fn new(global_max_bytes: u64) -> Self {
        Self {
            max_ttl_ms: DEFAULT_MAX_PIN_TTL_MS,
            max_pinned_bytes: global_max_bytes / 4,
            global_max_bytes,
        }
    }
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ListedPin {
    pub kind: String,
    pub stream: String,
    #[serde(flatten)]
    pub pin: StreamPin,
}

fn fail<T>(code: &'static str) -> Result<T> {
    Err(Error::other(code))
}
fn fs_error(e: crate::FsError) -> Error {
    match e {
        crate::FsError::Io(e) => e,
        crate::FsError::StreamBusy => Error::other("stream_busy"),
        e => Error::other(e.to_string()),
    }
}
fn label(s: &str, max: usize) -> bool {
    !s.is_empty() && s.len() <= max && !s.chars().any(char::is_control)
}
impl StreamPin {
    fn valid(&self) -> bool {
        safe_id(&self.pin_id)
            && self.min_generation <= self.max_generation
            && self.expires_ms > self.created_ms
            && self.reason.as_deref().is_none_or(|r| label(r, 256))
            && self.snapshot_id.as_deref().is_none_or(safe_id)
    }
    #[must_use]
    pub const fn live(&self, now_ms: u64) -> bool {
        self.expires_ms > now_ms
    }
}

/// Read and validate one stream's pins. Absence is empty; damage is an error.
pub fn read(dir: &Path) -> Result<StreamPinsV1> {
    let bytes = match fs_security::read_regular_file_bounded(&dir.join(PINS_FILE), MAX_PINS_BYTES) {
        Ok(b) => b,
        Err(e) if e.kind() == ErrorKind::NotFound => return Ok(StreamPinsV1::default()),
        Err(e) => return Err(e),
    };
    let pins: StreamPinsV1 = serde_json::from_slice(&bytes)?;
    let ids: BTreeSet<_> = pins.pins.iter().map(|p| &p.pin_id).collect();
    if pins.v != 1
        || pins.pins.len() > MAX_PINS_PER_STREAM
        || ids.len() != pins.pins.len()
        || !pins.pins.iter().all(StreamPin::valid)
    {
        return fail("corrupt pins.json");
    }
    Ok(pins)
}

/// Generations retention must keep right now.
#[derive(Default)]
pub(crate) struct Protected(Vec<(u64, u64)>);
impl Protected {
    pub(crate) fn load(dir: &Path, now_ms: u64) -> Result<Self> {
        Ok(Self(
            read(dir)?
                .pins
                .iter()
                .filter(|p| p.live(now_ms))
                .map(|p| (p.min_generation, p.max_generation))
                .collect(),
        ))
    }
    pub(crate) fn contains(&self, generation: u64) -> bool {
        self.0.iter().any(|(a, b)| (*a..=*b).contains(&generation))
    }
    /// Does any live pin cover this store file?
    pub(crate) fn covers(&self, path: &Path) -> bool {
        !self.0.is_empty()
            && path
                .file_name()
                .and_then(|n| n.to_str())
                .and_then(layout::parse_store_name)
                .is_some_and(|name| match name {
                    StoreName::Active(n) | StoreName::Segment(n) | StoreName::Index(n) => {
                        self.contains(n)
                    }
                })
    }
}

/// Held for the whole admission of one pin mutation.
pub struct StoreLock(#[allow(dead_code)] File);
/// Take `<data_dir>/pins.lock`, waiting briefly for another operator.
pub fn lock_store(root: &Path) -> Result<StoreLock> {
    let file = fs_security::open_private_file_rw(&root.join(PINS_LOCK_FILE), true)?;
    let start = Instant::now();
    loop {
        match file.try_lock() {
            Ok(()) => return Ok(StoreLock(file)),
            Err(fs::TryLockError::WouldBlock) if start.elapsed() < Duration::from_secs(5) => {
                std::thread::sleep(Duration::from_millis(20));
            }
            Err(fs::TryLockError::WouldBlock) => return fail(BUSY),
            Err(fs::TryLockError::Error(e)) => return Err(e),
        }
    }
}

/// Resolve `<data_dir>/<kind>/<stream>` without following caller-made paths.
pub fn stream_dir(root: &Path, kind: &str, stream: &str) -> Result<PathBuf> {
    if !matches!(kind, "logs" | "traces") || !safe_id(stream) {
        return fail(INVALID);
    }
    Ok(root.join(kind).join(stream))
}

fn tree_bytes(path: &Path) -> Result<u64> {
    let m = match fs::symlink_metadata(path) {
        Ok(m) => m,
        Err(e) if e.kind() == ErrorKind::NotFound => return Ok(0),
        Err(e) => return Err(e),
    };
    if !m.is_dir() {
        return Ok(if m.is_file() { m.len() } else { 0 });
    }
    let entries = match fs::read_dir(path) {
        Ok(e) => e,
        Err(e) if e.kind() == ErrorKind::NotFound => return Ok(0),
        Err(e) => return Err(e),
    };
    entries
        .into_iter()
        .try_fold(0_u64, |n, e| Ok(n.saturating_add(tree_bytes(&e?.path())?)))
}
fn streams(root: &Path) -> Result<Vec<(&'static str, String, PathBuf)>> {
    let mut out = vec![];
    for kind in ["logs", "traces"] {
        let entries = match fs::read_dir(root.join(kind)) {
            Ok(e) => e,
            Err(e) if e.kind() == ErrorKind::NotFound => continue,
            Err(e) => return Err(e),
        };
        for e in entries {
            let e = e?;
            if e.file_type()?.is_dir()
                && let Ok(name) = e.file_name().into_string()
            {
                out.push((kind, name, e.path()));
            }
        }
    }
    out.sort();
    Ok(out)
}
fn policy(dir: &Path) -> Policy {
    fs_security::read_regular_file_bounded(&dir.join(POLICY_FILE), 64 * 1024)
        .ok()
        .and_then(|b| serde_json::from_slice(&b).ok())
        .unwrap_or_default()
}
/// Existing generations: number, evictable bytes, and whether still appendable.
fn generations(dir: &Path) -> Result<Vec<(u64, u64, bool)>> {
    let listing = layout::list(dir).map_err(fs_error)?;
    let number = |p: &Path| {
        p.file_name()
            .and_then(|n| n.to_str())
            .and_then(layout::parse_store_name)
            .map(|n| match n {
                StoreName::Active(n) | StoreName::Segment(n) | StoreName::Index(n) => n,
            })
    };
    let mut out = vec![];
    for (path, _) in &listing.segments {
        if let Some(n) = number(path) {
            out.push((n, store::segment_generation_bytes(dir, path), false));
        }
    }
    for path in &listing.actives {
        if let Some(n) = number(path) {
            out.push((n, store::active_generation_bytes(path), true));
        }
    }
    out.sort_unstable();
    Ok(out)
}
/// Bytes a pin set holds. An active file is charged at its rotation size, so
/// later appends cannot grow a granted pin past the budget.
fn charge(dir: &Path, pins: &[StreamPin]) -> Result<u64> {
    if pins.is_empty() {
        return Ok(0);
    }
    let segment = policy(dir).segment_bytes;
    Ok(generations(dir)?
        .into_iter()
        .filter(|(n, _, _)| {
            pins.iter()
                .any(|p| (p.min_generation..=p.max_generation).contains(n))
        })
        .fold(0, |total: u64, (_, bytes, active)| {
            total.saturating_add(if active { bytes.max(segment) } else { bytes })
        }))
}
/// Bytes under the global cap that log retention can never reclaim: artifact,
/// assertion and metric stores, plus stream metadata.
fn non_reclaimable(root: &Path) -> Result<u64> {
    let mut logs = 0_u64;
    for (_, _, dir) in streams(root)? {
        for (_, bytes, _) in generations(&dir)? {
            logs = logs.saturating_add(bytes);
        }
    }
    Ok(tree_bytes(root)?.saturating_sub(logs))
}
/// At least half of what log retention can reclaim stays free for live writes.
pub fn effective_cap(root: &Path, limits: Limits) -> Result<u64> {
    if limits.max_pinned_bytes == 0 {
        return Ok(0);
    }
    Ok(limits.max_pinned_bytes.min(
        limits
            .global_max_bytes
            .saturating_sub(non_reclaimable(root)?)
            / 2,
    ))
}

fn save(dir: &Path, pins: &StreamPinsV1, access: EvidenceAccess) -> Result<()> {
    let bytes = serde_json::to_vec(pins)?;
    if bytes.len() > MAX_PINS_BYTES {
        return fail(LIMIT);
    }
    fs_security::atomic_write_evidence(&dir.join(PINS_FILE), &bytes, access)?;
    sync_dir_checked(dir).map_err(fs_error)
}

/// Admit one pin. The caller owns the stream and passes the store lock it took
/// first. The pin is durable when this returns.
pub fn create(
    root: &Path,
    dir: &Path,
    request: Request,
    limits: Limits,
    access: EvidenceAccess,
    _store: &StoreLock,
) -> Result<StreamPin> {
    let now = crate::now_epoch_ms();
    if limits.max_pinned_bytes == 0 {
        return fail(BUDGET);
    }
    if request.ttl_ms == 0 {
        return fail(INVALID);
    }
    if request.ttl_ms > limits.max_ttl_ms.min(HARD_MAX_PIN_TTL_MS) {
        return fail(LIMIT);
    }
    let pin = StreamPin {
        pin_id: match request.pin_id {
            Some(id) => id,
            None => new_id()?,
        },
        min_generation: request.min_generation,
        max_generation: request.max_generation,
        created_ms: now,
        expires_ms: now.saturating_add(request.ttl_ms),
        reason: request.reason,
        snapshot_id: request.snapshot_id,
    };
    if !pin.valid() {
        return fail(INVALID);
    }
    let mut current = read(dir)?;
    current.pins.retain(|p| p.live(now));
    if current.pins.iter().any(|p| p.pin_id == pin.pin_id) {
        return fail(EXISTS);
    }
    if current.pins.len() >= MAX_PINS_PER_STREAM {
        return fail(LIMIT);
    }
    // Every named generation must exist. Widths are never expanded.
    let found = generations(dir)?
        .iter()
        .filter(|(n, _, _)| (pin.min_generation..=pin.max_generation).contains(n))
        .count() as u64;
    if Some(found)
        != pin
            .max_generation
            .checked_sub(pin.min_generation)
            .and_then(|n| n.checked_add(1))
    {
        return fail(GENERATION_NOT_FOUND);
    }
    current.pins.push(pin.clone());
    let mut total = charge(dir, &current.pins)?;
    for (_, _, other) in streams(root)? {
        if other != dir {
            let mut pins = read(&other)?.pins;
            pins.retain(|p| p.live(now));
            total = total.saturating_add(charge(&other, &pins)?);
        }
    }
    if total > effective_cap(root, limits)? {
        return fail(BUDGET);
    }
    save(dir, &current, access)?;
    Ok(pin)
}
/// Release one pin. Expired entries are dropped with it.
pub fn release(dir: &Path, pin_id: &str, access: EvidenceAccess, _store: &StoreLock) -> Result<()> {
    let now = crate::now_epoch_ms();
    let mut current = read(dir)?;
    let before = current.pins.len();
    current.pins.retain(|p| p.pin_id != pin_id);
    if current.pins.len() == before {
        return fail(NOT_FOUND);
    }
    current.pins.retain(|p| p.live(now));
    save(dir, &current, access)
}
/// Live pins, lock-free. `None` filters match everything.
pub fn list(root: &Path, kind: Option<&str>, stream: Option<&str>) -> Result<Vec<ListedPin>> {
    if kind.is_some_and(|k| !matches!(k, "logs" | "traces")) || stream.is_some_and(|s| !safe_id(s))
    {
        return fail(INVALID);
    }
    let now = crate::now_epoch_ms();
    let mut out = vec![];
    for (k, name, dir) in streams(root)? {
        if kind.is_some_and(|x| x != k) || stream.is_some_and(|x| x != name) {
            continue;
        }
        out.extend(
            read(&dir)?
                .pins
                .into_iter()
                .filter(|p| p.live(now))
                .map(|pin| ListedPin {
                    kind: k.into(),
                    stream: name.clone(),
                    pin,
                }),
        );
    }
    Ok(out)
}
fn new_id() -> Result<String> {
    use std::fmt::Write;
    let mut b = [0; 16];
    getrandom::getrandom(&mut b).map_err(|e| Error::other(e.to_string()))?;
    Ok(b.iter().fold("pin-".to_string(), |mut s, b| {
        let _ = write!(s, "{b:02x}");
        s
    }))
}

/// Run `f` on a stream that no writer owns, holding both locks in order.
fn offline<T>(
    root: &Path,
    kind: &str,
    stream: &str,
    f: impl FnOnce(&Path, EvidenceAccess, &StoreLock) -> Result<T>,
) -> Result<T> {
    let dir = stream_dir(root, kind, stream)?;
    if !dir.is_dir() {
        return fail(NOT_FOUND);
    }
    let store = lock_store(root)?;
    let owner = store::try_lock_stream_dir(&dir).map_err(fs_error)?;
    let access = fs_security::detect_existing_dir_evidence_access(&dir)?;
    let out = f(&dir, access, &store);
    drop(owner);
    out
}
/// Pin without a running owner. Reports `stream_busy` while one is alive.
pub fn create_offline(
    root: &Path,
    kind: &str,
    stream: &str,
    request: Request,
    limits: Limits,
) -> Result<StreamPin> {
    offline(root, kind, stream, |dir, access, lock| {
        create(root, dir, request, limits, access, lock)
    })
}
pub fn release_offline(root: &Path, kind: &str, stream: &str, pin_id: &str) -> Result<()> {
    offline(root, kind, stream, |dir, access, lock| {
        release(dir, pin_id, access, lock)
    })
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use crate::{LogFsStore, now_epoch_ms};
    use clio_core::{Definition, LocalSink, LogRecord};
    use std::sync::Arc;

    pub(crate) struct Root(pub PathBuf);
    impl Drop for Root {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }
    impl Root {
        pub(crate) fn new(label: &str) -> Self {
            let p = std::env::temp_dir().join(format!("clio-{label}-{}", std::process::id()));
            let _ = fs::remove_dir_all(&p);
            fs::create_dir_all(&p).unwrap();
            Self(p)
        }
        pub(crate) fn dir(&self, stream: &str) -> PathBuf {
            self.0.join("logs").join(stream)
        }
        /// One sealed generation per timestamp, then an active file with `tail`.
        pub(crate) fn fill(&self, stream: &str, sealed: &[u64], tail: &[u64]) -> PathBuf {
            let dir = self.dir(stream);
            let mut store = LogFsStore::open(&dir, Some(small())).unwrap();
            for &ts in sealed {
                store
                    .write(&record(ts), Some(&Arc::new(Definition::service("app"))))
                    .unwrap();
                store.flush().unwrap();
                assert!(store.rotate_now(now_epoch_ms()).unwrap());
            }
            for &ts in tail {
                store
                    .write(&record(ts), Some(&Arc::new(Definition::service("app"))))
                    .unwrap();
            }
            store.flush().unwrap();
            dir
        }
    }
    pub(crate) fn small() -> Policy {
        Policy {
            segment_bytes: 1 << 20,
            ..Policy::default()
        }
    }
    pub(crate) fn record(ms: u64) -> LogRecord {
        LogRecord {
            time_unix_nano: Some(ms * 1_000_000),
            received_unix_nano: ms * 1_000_000,
            body: Some(format!("at {ms}").into()),
            ..Default::default()
        }
    }
    pub(crate) fn numbers(dir: &Path) -> Vec<u64> {
        generations(dir).unwrap().iter().map(|g| g.0).collect()
    }
    fn request(min: u64, max: u64, id: &str) -> Request {
        Request {
            min_generation: min,
            max_generation: max,
            ttl_ms: 3_600_000,
            pin_id: Some(id.into()),
            ..Default::default()
        }
    }
    fn code<T: std::fmt::Debug>(r: Result<T>) -> String {
        r.unwrap_err().to_string()
    }
    const ROOMY: Limits = Limits::new(1 << 30);

    #[test]
    fn pinned_generations_survive_every_eviction_path() {
        let root = Root::new("pins-evict");
        let old = now_epoch_ms() - 100 * DAY_MS;
        let dir = root.fill("app", &[old, old + 1, old + 2], &[]);
        let gens = numbers(&dir);
        let (first, last) = (gens[0], gens[2]);
        create_offline(&root.0, "logs", "app", request(first, first, "keep"), ROOMY).unwrap();

        // Candidate pickers and reclaim accounting skip the pinned segment.
        let names = store::list_evictable_segments_dir(&dir).unwrap();
        assert_eq!(names.len(), 2);
        let oldest = store::oldest_evictable_segment_dir(&dir).unwrap().unwrap();
        assert_ne!(oldest.2, layout::seg_name(first));
        assert_eq!(
            store::evict_oldest_segment_locked(&dir, &layout::seg_name(first)).unwrap(),
            0
        );
        let free = store::reclaimable_stream_bytes(&dir, true);
        let all: u64 = generations(&dir).unwrap().iter().map(|g| g.1).sum();
        assert!(free > 0 && free < all);

        // Age retention and the size cap both drop only unpinned generations.
        let (aged, _, _) = store::retain_unopened_age_only(&dir, 3600, now_epoch_ms()).unwrap();
        assert_eq!(aged, 2);
        assert_eq!(numbers(&dir), [first]);
        let tiny = Policy {
            max_bytes: 1,
            retain_seconds: u64::MAX / 1000,
            ..Policy::default()
        };
        assert_eq!(store::retain(&dir, &tiny, now_epoch_ms()).unwrap(), (0, 0));

        // Release restores ordinary retention.
        release_offline(&root.0, "logs", "app", "keep").unwrap();
        let (aged, _, _) = store::retain_unopened_age_only(&dir, 3600, now_epoch_ms()).unwrap();
        assert_eq!(aged, 1);
        assert!(!numbers(&dir).contains(&last));
    }

    #[test]
    fn pinned_raw_generations_survive_and_still_compress() {
        let root = Root::new("pins-raw");
        let old = now_epoch_ms() - 100 * DAY_MS;
        let dir = root.fill("app", &[], &[old]);
        let g = numbers(&dir)[0];
        assert!(
            store::oldest_evictable_raw_dir(&dir, true)
                .unwrap()
                .is_some()
        );
        create_offline(&root.0, "logs", "app", request(g, g, "raw"), ROOMY).unwrap();
        assert!(
            store::oldest_evictable_raw_dir(&dir, true)
                .unwrap()
                .is_none()
        );
        assert_eq!(store::oldest_evictable_sealed_raw_in(&dir, &[g]), None);
        assert_eq!(
            store::evict_oldest_raw_locked(&dir, &layout::active_name(g)).unwrap(),
            0
        );
        assert_eq!(store::reclaimable_stream_bytes(&dir, true), 0);
        store::retain_unopened_age_only(&dir, 3600, now_epoch_ms()).unwrap();
        assert_eq!(numbers(&dir), [g]);
        let mut store = LogFsStore::open(&dir, Some(small())).unwrap();
        assert!(store.rotate_now(now_epoch_ms()).unwrap());
        drop(store);
        assert!(dir.join(layout::seg_name(g)).exists(), "lossless seal");
        assert!(!dir.join(layout::active_name(g)).exists());
    }

    #[test]
    fn expired_pins_stop_protecting_and_corrupt_pins_fail_closed() {
        let root = Root::new("pins-corrupt");
        let old = now_epoch_ms() - 100 * DAY_MS;
        let dir = root.fill("app", &[old, old + 1], &[]);
        let g = numbers(&dir)[0];
        let past = StreamPinsV1 {
            v: 1,
            pins: vec![StreamPin {
                pin_id: "old".into(),
                min_generation: g,
                max_generation: g,
                created_ms: 1,
                expires_ms: 2,
                reason: None,
                snapshot_id: None,
            }],
        };
        save(&dir, &past, EvidenceAccess::Private).unwrap();
        assert_eq!(store::list_evictable_segments_dir(&dir).unwrap().len(), 2);
        assert!(list(&root.0, None, None).unwrap().is_empty());
        create_offline(&root.0, "logs", "app", request(g, g, "new"), ROOMY).unwrap();
        assert_eq!(read(&dir).unwrap().pins.len(), 1, "expired entries drop");

        for bad in [
            &b"{"[..],
            br#"{"v":2,"pins":[]}"#,
            br#"{"v":1,"pins":[],"x":1}"#,
        ] {
            fs::write(dir.join(PINS_FILE), bad).unwrap();
            assert!(store::list_evictable_segments_dir(&dir).unwrap().is_empty());
            assert!(
                store::oldest_evictable_raw_dir(&dir, true)
                    .unwrap()
                    .is_none()
            );
            assert_eq!(store::reclaimable_stream_bytes(&dir, true), 0);
            assert!(store::retain_unopened_age_only(&dir, 3600, now_epoch_ms()).is_err());
            assert_eq!(numbers(&dir).len(), 2);
            assert!(create_offline(&root.0, "logs", "app", request(g, g, "x"), ROOMY).is_err());
        }
    }

    #[test]
    fn pin_admission_rejects_missing_generations_and_excess() {
        let root = Root::new("pins-admit");
        let now = now_epoch_ms();
        let dir = root.fill("app", &[now, now, now], &[now]);
        let gens = numbers(&dir);
        let (first, last) = (gens[0], *gens.last().unwrap());
        let pin = |r: Request, l: Limits| create_offline(&root.0, "logs", "app", r, l);
        // A pin cannot reserve a future generation, however wide.
        for max in [last + 1, u64::MAX] {
            assert_eq!(
                code(pin(request(first, max, "a"), ROOMY)),
                GENERATION_NOT_FOUND
            );
        }
        assert_eq!(
            code(pin(request(0, u64::MAX, "a"), ROOMY)),
            GENERATION_NOT_FOUND
        );
        assert_eq!(code(pin(request(last, first, "a"), ROOMY)), INVALID);
        assert_eq!(code(pin(request(first, first, "../a"), ROOMY)), INVALID);
        let mut forever = request(first, first, "a");
        forever.ttl_ms = 0;
        assert_eq!(code(pin(forever.clone(), ROOMY)), INVALID);
        forever.ttl_ms = DEFAULT_MAX_PIN_TTL_MS + 1;
        assert_eq!(code(pin(forever, ROOMY)), LIMIT);

        // The active generation is charged at its rotation size.
        let tight = Limits {
            max_pinned_bytes: (1 << 20) - 1,
            ..ROOMY
        };
        assert_eq!(code(pin(request(last, last, "a"), tight)), BUDGET);
        pin(request(first, first, "a"), tight).unwrap();
        assert_eq!(code(pin(request(first, first, "a"), tight)), EXISTS);
        pin(request(last, last, "tail"), ROOMY).unwrap();
        // A lowered or zero cap keeps granted pins and refuses new ones.
        for cap in [
            tight,
            Limits {
                max_pinned_bytes: 0,
                ..ROOMY
            },
        ] {
            assert_eq!(code(pin(request(first, first, "b"), cap)), BUDGET);
        }
        assert_eq!(list(&root.0, Some("logs"), Some("app")).unwrap().len(), 2);

        // A hole inside the range is also a missing generation.
        assert!(store::evict_oldest_segment_locked(&dir, &layout::seg_name(gens[1])).unwrap() > 0);
        assert_eq!(
            code(create_offline(
                &root.0,
                "logs",
                "app",
                request(first, last, "c"),
                ROOMY
            )),
            GENERATION_NOT_FOUND
        );

        let owner = LogFsStore::open(&dir, None).unwrap();
        assert_eq!(
            code(create_offline(
                &root.0,
                "logs",
                "app",
                request(first, first, "d"),
                ROOMY
            )),
            "stream_busy"
        );
        drop(owner);
    }

    #[test]
    fn pin_budget_is_store_wide_and_excludes_other_stores() {
        let root = Root::new("pins-budget");
        let now = now_epoch_ms();
        for stream in ["a", "b"] {
            root.fill(stream, &[], &[now]);
        }
        let g = numbers(&root.dir("a"))[0];
        let limits = Limits {
            max_ttl_ms: DEFAULT_MAX_PIN_TTL_MS,
            max_pinned_bytes: 8 << 20,
            global_max_bytes: 4 << 20,
        };
        // Half of the reclaimable 4 MiB admits one 1 MiB rotation, not two.
        assert!(effective_cap(&root.0, limits).unwrap() <= 2 << 20);
        fs::create_dir_all(root.0.join("assertions-v1")).unwrap();
        fs::write(root.0.join("assertions-v1/wal"), vec![0; 1 << 20]).unwrap();
        assert!(effective_cap(&root.0, limits).unwrap() < 2 << 20);
        create_offline(&root.0, "logs", "a", request(g, g, "one"), limits).unwrap();
        assert_eq!(
            code(create_offline(
                &root.0,
                "logs",
                "b",
                request(g, g, "two"),
                limits
            )),
            BUDGET
        );
        // Concurrent admissions on distinct streams never both win.
        release_offline(&root.0, "logs", "a", "one").unwrap();
        let granted = std::thread::scope(|s| {
            ["a", "b"]
                .map(|stream| {
                    let root = &root.0;
                    s.spawn(move || {
                        create_offline(root, "logs", stream, request(g, g, "race"), limits).is_ok()
                    })
                })
                .map(|h| h.join().unwrap())
        });
        assert_eq!(granted.iter().filter(|ok| **ok).count(), 1);
    }

    #[test]
    fn pinned_bytes_do_not_starve_newly_sealed_generations_under_stream_cap() {
        let root = Root::new("pins-stream-cap");
        let now = now_epoch_ms();
        let dir = root.fill("app", &[now - 4_000, now - 3_000], &[]);
        let initial_gens = numbers(&dir);
        let pinned_bytes: u64 = initial_gens
            .iter()
            .map(|g| {
                let p = dir.join(layout::seg_name(*g));
                store::segment_generation_bytes(&dir, &p)
            })
            .sum();
        // Pin all existing generations, then set per-stream max_bytes right around pinned_bytes.
        create_offline(
            &root.0,
            "logs",
            "app",
            request(initial_gens[0], *initial_gens.last().unwrap(), "hold"),
            ROOMY,
        )
        .unwrap();
        // Seal two brand-new unpinned generations.
        let mut s = LogFsStore::open(&dir, None).unwrap();
        for ts in [now - 2_000, now - 1_000] {
            let rec = LogRecord {
                time_unix_nano: Some(ts * 1_000_000),
                received_unix_nano: ts * 1_000_000,
                body: Some(serde_json::json!("fresh")),
                ..Default::default()
            };
            s.write(&rec, Some(&Arc::new(Definition::service("app"))))
                .unwrap();
            s.flush().unwrap();
            s.rotate_now(now).unwrap();
            s.maintain(now).unwrap();
        }
        drop(s);
        let after_seal = numbers(&dir);
        assert!(after_seal.len() >= initial_gens.len() + 2, "{after_seal:?}");
        let new_bytes: u64 = after_seal
            .iter()
            .filter(|g| !initial_gens.contains(g))
            .filter_map(|g| {
                let p = dir.join(layout::seg_name(*g));
                p.exists()
                    .then(|| store::segment_generation_bytes(&dir, &p))
            })
            .sum();
        // Cap per-stream max_bytes below pinned_bytes + new_bytes, but above new_bytes alone.
        let cap = new_bytes.saturating_add(4096).max(pinned_bytes);
        let policy = Policy {
            retain_seconds: 86_400,
            max_bytes: cap,
            ..Policy::default()
        };
        let (_, by_size, _, _) = store::retain_with_delta_with_access(
            &dir,
            &policy,
            now,
            crate::EvidenceAccess::Private,
        )
        .unwrap();
        assert_eq!(
            by_size, 0,
            "pinned bytes must not force eviction of fresh unpinned segments"
        );
        assert_eq!(numbers(&dir), after_seal);
    }
}
