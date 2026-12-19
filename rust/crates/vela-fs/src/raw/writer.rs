#[cfg(test)]
pub(super) mod density;
mod merge;
use super::{
    ActiveWal, BTreeMap, BTreeSet, Deserialize, Digest, EvidenceAccess, File, Frame, Hash, Loss,
    MAX_FRAME, MAX_MANIFEST, Manifest, Path, PathBuf, Position, ROOT, Record, Sample, Serialize,
    Sha256, codec,
    fold::{self, Map},
    fs, hash,
    identity::{Identity, Incoming},
    invalid, io, secure, small, wal2,
};
pub use merge::Deferral;
use std::cell::Cell;
use std::hash::{BuildHasher, Hash as _, Hasher as _};
use std::sync::{Arc, RwLock};
use std::time::{Duration, Instant};
use vela_core::raw::{Kind, Labels, Series};

#[derive(Debug, thiserror::Error)]
pub enum WriteError {
    #[error("raw write not published: {0}")]
    Retryable(#[from] io::Error),
    #[error("raw publication may be visible: {0}")]
    Visible(io::Error),
}

/// Readers of /stats never wait on the storage transaction.
#[derive(Clone, Default)]
pub struct Watermark(Arc<RwLock<Option<Position>>>);
impl Watermark {
    #[must_use]
    pub fn get(&self) -> Option<Position> {
        self.0
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }
    fn set(&self, m: &Manifest) {
        *self
            .0
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner) =
            (m.high > 0).then(|| m.position());
    }
    fn set_position(&self, pos: Option<Position>) {
        *self
            .0
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = pos;
    }
}

use std::io::{Seek, SeekFrom, Write};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Limits {
    pub max_series: usize,
    pub max_labels: usize,
    pub resident_bytes: usize,
    /// Unset: what the resident budget leaves after series and labels,
    /// at least 2 MiB and at most 8 MiB.
    pub overlap_bytes: Option<usize>,
    /// Unset: 8,192, but no more than [`Self::overlap_bytes`].
    pub overlap_chunks: Option<usize>,
    pub late_window_ms: u64,
    pub block_width_ms: u64,
}
impl Default for Limits {
    fn default() -> Self {
        Self {
            max_series: 30_000,
            max_labels: 100_000,
            resident_bytes: 32 << 20,
            overlap_bytes: None,
            overlap_chunks: None,
            late_window_ms: 3_600_000,
            block_width_ms: 3_600_000,
        }
    }
}
impl Limits {
    fn fixed(&self) -> usize {
        self.max_series
            .saturating_mul(256)
            .saturating_add(self.max_labels.saturating_mul(80))
    }
    /// Bytes of samples overlapping sealed blocks, per partition, until the next seal.
    #[must_use]
    pub fn overlap_bytes(&self) -> usize {
        self.overlap_bytes.unwrap_or_else(|| {
            self.resident_bytes
                .saturating_sub(self.fixed())
                .clamp(2 << 20, 8 << 20)
        })
    }
    /// Samples overlapping sealed blocks, per partition, until the next seal.
    #[must_use]
    pub fn overlap_chunks(&self) -> usize {
        self.overlap_chunks
            .unwrap_or_else(|| self.overlap_bytes().min(8192))
    }
    pub fn validate(&self) -> io::Result<()> {
        let (overlap_bytes, overlap_chunks) = (self.overlap_bytes(), self.overlap_chunks());
        if !(3_600_000..=7_200_000).contains(&self.block_width_ms)
            || self.max_series == 0
            || self.max_labels == 0
            || overlap_bytes == 0
            || overlap_chunks == 0
            || self.late_window_ms == 0
            || self.late_window_ms.checked_mul(1_000_000).is_none()
            || overlap_bytes > self.resident_bytes
            || self.resident_bytes < 4096
            || self.fixed().saturating_add(overlap_bytes) > self.resident_bytes
            || overlap_chunks > overlap_bytes
        {
            return Err(io::Error::other("inconsistent raw metric limits"));
        }
        Ok(())
    }
}
/// A frame written by the current transaction and not yet synced.
struct Written {
    file: File,
    path: PathBuf,
    offset: u64,
    bytes: Vec<u8>,
}

/// The most requests that one transaction commits together.
pub const MAX_GROUP: usize = 16;
/// Unsealed WAL frames at which the WAL is sealed.
const SEAL_FRAMES: usize = 64;

#[derive(Default)]
pub struct Outcome {
    pub accepted: Vec<usize>,
    pub rejected: u64,
    pub reason: Option<String>,
    pub position: Option<Position>,
}

// Charge tree nodes, the pending record and the temporary postings separately
// from the serialized bytes.
fn charge(series: &Series, sample_len: usize) -> usize {
    let pairs = series.resource.len() + series.labels.len() + series.scope_labels.len();
    sample_len
        .saturating_add(512)
        .saturating_add(pairs.saturating_mul(128))
}

/// The latest event time of a series, and the latest one in sealed blocks.
/// Only a sample before `sealed` overlaps blocks; one that is late
/// only within the WAL is sorted when the WAL is sealed.
#[derive(Clone, Copy, Default)]
struct Head {
    last: u64,
    sealed: u64,
}

#[derive(Default)]
struct Catalog {
    saturated: bool,
    heads: Map<Hash, Head>,
    labels: BTreeSet<Hash>,
    services: BTreeSet<Hash>,
    // Bound pending samples that overlap sealed blocks, for each time partition.
    late: BTreeMap<u64, (usize, usize)>,
}
impl Catalog {
    fn bytes(&self) -> usize {
        128 * (self.heads.len() + self.services.len() + self.late.len()) + 80 * self.labels.len()
    }
}

// Record the old values only for keys changed by this WAL transaction.
// Seals and promotions never mutate the catalog before publication.
#[derive(Default)]
struct Undo {
    heads: Map<Hash, Option<Head>>,
    late: BTreeMap<u64, Option<(usize, usize)>>,
    labels: Vec<Hash>,
    services: Vec<Hash>,
}
impl Undo {
    fn restore(self, c: &mut Catalog) {
        for (key, old) in self.heads {
            if let Some(t) = old {
                c.heads.insert(key, t);
            } else {
                c.heads.remove(&key);
            }
        }
        for (key, old) in self.late {
            if let Some(value) = old {
                c.late.insert(key, value);
            } else {
                c.late.remove(&key);
            }
        }
        for key in self.labels {
            c.labels.remove(&key);
        }
        for key in self.services {
            c.services.remove(&key);
        }
    }
}

const WAL2_ACTIVE_MARKER: &str = "WAL2_ACTIVE";
const POWER_LOSS_GAP: &str = "power_loss_gap";

fn hash_json_value(v: &serde_json::Value, h: &mut fold::Folding) {
    match v {
        serde_json::Value::Null => 0u8.hash(h),
        serde_json::Value::Bool(b) => {
            1u8.hash(h);
            b.hash(h);
        }
        serde_json::Value::Number(n) => {
            2u8.hash(h);
            n.to_string().hash(h);
        }
        serde_json::Value::String(s) => {
            3u8.hash(h);
            s.hash(h);
        }
        serde_json::Value::Array(arr) => {
            4u8.hash(h);
            arr.len().hash(h);
            for item in arr {
                hash_json_value(item, h);
            }
        }
        serde_json::Value::Object(map) => {
            5u8.hash(h);
            map.len().hash(h);
            for (k, val) in map {
                k.hash(h);
                hash_json_value(val, h);
            }
        }
    }
}

fn hash_labels(map: &Labels, h: &mut fold::Folding) {
    map.len().hash(h);
    for (k, v) in map {
        k.hash(h);
        hash_json_value(v, h);
    }
}

fn hash_series(s: &Series) -> u64 {
    let mut h = fold::State.build_hasher();
    s.service.hash(&mut h);
    s.name.hash(&mut h);
    s.unit.hash(&mut h);
    s.resource_schema.hash(&mut h);
    s.scope.hash(&mut h);
    s.scope_version.hash(&mut h);
    s.scope_schema.hash(&mut h);
    match s.kind {
        Kind::Gauge => 0u8.hash(&mut h),
        Kind::Sum {
            temporality,
            monotonic,
        } => {
            1u8.hash(&mut h);
            (temporality as u8).hash(&mut h);
            monotonic.hash(&mut h);
        }
        Kind::Explicit(t) => {
            2u8.hash(&mut h);
            (t as u8).hash(&mut h);
        }
        Kind::Exponential(t) => {
            3u8.hash(&mut h);
            (t as u8).hash(&mut h);
        }
    }
    hash_labels(s.resource.as_ref(), &mut h);
    hash_labels(&s.scope_labels, &mut h);
    hash_labels(&s.labels, &mut h);
    h.finish()
}

/// Bounded in-memory series interning table avoiding per-sample JSON serialization
/// and SHA-256 on repeated series.
struct SeriesInterner {
    buckets: Map<u64, Vec<Arc<Identity>>>,
    count: usize,
    cap: usize,
}

impl SeriesInterner {
    fn new(cap: usize) -> Self {
        Self {
            buckets: Map::default(),
            count: 0,
            cap: cap.max(64),
        }
    }

    fn clear(&mut self) {
        self.buckets.clear();
        self.count = 0;
    }

    fn resolve(&mut self, incoming: Incoming) -> io::Result<(Sample, Arc<Identity>)> {
        if incoming.has_identity() {
            return incoming.identified();
        }
        let sample = incoming.into_sample();
        let h = hash_series(&sample.series);
        if let Some(bucket) = self.buckets.get(&h)
            && let Some(found) = bucket.iter().find(|id| **id.series() == *sample.series)
        {
            let mut s = sample;
            s.series = Arc::clone(found.series());
            return Ok((s, Arc::clone(found)));
        }
        let identity = Arc::new(Identity::new(Arc::clone(&sample.series))?);
        if self.count < self.cap {
            self.buckets
                .entry(h)
                .or_default()
                .push(Arc::clone(&identity));
            self.count += 1;
        }
        let mut s = sample;
        s.series = Arc::clone(identity.series());
        Ok((s, identity))
    }
}

struct Wal2State {
    file_id: u64,
    file: File,
    #[allow(dead_code)]
    path: PathBuf,
    offset: u64,
    file_len: u64,
    base_sequence: u64,
    written_high: u64,
    synced_high: u64,
    min_ns: u64,
    max_ns: u64,
    count: u64,
    mem_bytes: usize,
    last_sync: Instant,
    encoder: wal2::Encoder,
    losses: Vec<Loss>,
}

fn has_legacy_interval_metrics(data_dir: &Path) -> bool {
    let Ok(entries) = fs::read_dir(data_dir.join("metrics")) else {
        return false;
    };
    entries.flatten().any(|e| e.file_name() != "owner.lock")
}

pub struct Writer {
    data_dir: PathBuf,
    root: PathBuf,
    access: EvidenceAccess,
    promotion: Option<merge::Promotion>,
    deferred: Option<Deferral>,
    undo: Undo,
    _owner: File,
    m: Manifest,
    /// The records of the WAL frames (or active WAL2 head buffer), unless they have to be read.
    wal: Vec<Record>,
    /// Active binary WAL2 segment under grouped sync (`sync_interval > 0`).
    wal2: Option<Wal2State>,
    /// Configured grouped sync interval (`0` = strict per-batch sync).
    sync_interval: Duration,
    /// Fast bounded series interning table.
    interned: SeriesInterner,
    /// When records last arrived for an event partition, for a short time.
    touched: BTreeMap<u64, u64>,
    pub(super) quiet_ns: u64,
    limits: Limits,
    catalog: Catalog,
    needs_reload: bool,
    watermark: Watermark,
    /// Bytes in the directory, if nothing changed it since they were counted.
    used: Cell<Option<u64>>,
    /// The length of the encoded manifest, unless it changed since.
    encoded: Cell<Option<usize>>,
    /// What to reserve for the text of a frame.
    text: usize,
}

thread_local! {
    static WRITTEN: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}
pub(super) fn wrote(bytes: usize) {
    WRITTEN.set(WRITTEN.get() + bytes as u64);
}
/// Bytes that this thread wrote to metric stores since the last call.
#[must_use]
pub fn take_written() -> u64 {
    WRITTEN.take()
}

#[cfg(test)]
thread_local! {
 pub(super) static STOP:std::cell::Cell<usize>=const {std::cell::Cell::new(0)};

    pub(super) static FAIL: std::cell::Cell<&'static str> = const { std::cell::Cell::new("") };
    pub(super) static CRASH: std::cell::Cell<&'static str> = const { std::cell::Cell::new("") };
}
#[cfg_attr(not(test), allow(clippy::unnecessary_wraps, unused_variables))]
pub(crate) fn boundary(point: &str) -> io::Result<()> {
    #[cfg(test)]
    if STOP.get() > 0 {
        STOP.set(STOP.get() - 1);
        assert_ne!(STOP.get(), 0, "interrupted at {point}");
    }
    #[cfg(test)]
    assert_ne!(CRASH.get(), point, "simulated interruption");
    #[cfg(test)]
    if FAIL.get() == point {
        return Err(io::Error::other("injected raw publication failure"));
    }
    Ok(())
}
fn epoch() -> String {
    let random = || std::collections::hash_map::RandomState::new().hash_one(0u64);
    format!("{:016x}{:016x}", random(), random())
}
const UNCERTAIN_LOSS: &str = "uncertain OTLP loss on recovery";
impl Manifest {
    fn loss(&mut self, mut l: Loss) {
        if self.losses.len() >= 254 && l.cause != UNCERTAIN_LOSS {
            // A single conservative catch-all prevents unbounded source churn.
            l.source = "*".into();
            l.cause = "coalesced OTLP loss".into();
        }
        if let Some(old) = self
            .losses
            .iter_mut()
            .find(|x| x.source == l.source && x.cause == l.cause)
        {
            old.from_ns = old.from_ns.min(l.from_ns);
            old.through_ns = old.through_ns.max(l.through_ns);
            old.count = old.count.saturating_add(l.count);
        } else {
            self.losses.push(l);
        }
    }
    fn wal_bytes(&self) -> usize {
        self.frames
            .iter()
            .filter(|f| !f.block)
            .map(|f| f.decoded)
            .sum()
    }
}
impl Writer {
    pub fn open(
        dir: &Path,
        access: EvidenceAccess,
        limits: Limits,
        now_ns: u64,
    ) -> io::Result<Self> {
        limits.validate()?;
        let root = dir.join(ROOT);
        secure::ensure_dir_with_access(&root, access)?;
        secure::sync_dir(dir)?;
        let owner = secure::open_private_file_rw(&root.join("owner.lock"), true)?;
        owner.try_lock().map_err(io::Error::other)?;
        let width_ns = limits.block_width_ms * 1_000_000;
        let m = if root.join("CURRENT").try_exists()? {
            Manifest::load(&root)?
        } else {
            // A missing pointer after an established incarnation must never reset high.
            if root.join("ESTABLISHED").try_exists()?
                || root.join("UNCERTAIN").try_exists()?
                    && small(&root.join("UNCERTAIN"), 1)? == b"E"
            {
                return Err(invalid());
            }
            let cutover_ns = if has_legacy_interval_metrics(dir) {
                now_ns
            } else {
                0
            };
            Manifest {
                version: 1,
                width_ns,
                epoch: epoch(),
                cutover_ns,
                ..Manifest::default()
            }
        };
        if m.width_ns != width_ns {
            return Err(io::Error::other(
                "raw block width differs from published width",
            ));
        }
        let intern_cap = limits.max_series;
        let mut w = Self {
            data_dir: dir.to_path_buf(),
            root,
            access,
            promotion: None,
            deferred: None,
            undo: Undo::default(),
            _owner: owner,
            m,
            wal: vec![],
            wal2: None,
            sync_interval: Duration::ZERO,
            interned: SeriesInterner::new(intern_cap),
            touched: BTreeMap::new(),
            quiet_ns: QUIET_NS,
            limits,
            catalog: Catalog::default(),
            needs_reload: false,
            watermark: Watermark::default(),
            used: Cell::new(None),
            encoded: Cell::new(None),
            text: 0,
        };
        w.restore(now_ns, true)?;
        Ok(w)
    }

    /// Configure grouped `fdatasync` cadence (`Duration::ZERO` enforces strict per-batch sync).
    pub fn set_sync_interval(&mut self, interval: Duration) {
        self.sync_interval = interval;
    }

    #[must_use]
    pub fn sync_interval(&self) -> Duration {
        self.sync_interval
    }

    #[cfg(test)]
    pub(super) fn simulate_crash(mut self) {
        // Drop without flushing WAL2 or clearing WAL2_ACTIVE, simulating SIGKILL / power loss.
        self.wal2 = None;
    }

    #[must_use]
    pub fn watermark(&self) -> Watermark {
        self.watermark.clone()
    }
    #[must_use]
    pub fn position(&self) -> Option<Position> {
        self.watermark.get()
    }

    // Reconcile the pointer under the original owner lock. A failed directory
    // sync must be retried before advancing proof or unlinking old files.
    fn reload(&mut self, now_ns: u64) -> io::Result<()> {
        self.promotion = None;
        self.encoded.set(None);
        self.wal.clear();
        self.wal2 = None;
        self.interned.clear();
        self.m = if self.root.join("CURRENT").try_exists()? {
            Manifest::load(&self.root)?
        } else if self.watermark.get().is_none() && !self.root.join("ESTABLISHED").try_exists()? {
            Manifest {
                version: 1,
                width_ns: self.m.width_ns,
                epoch: self.m.epoch.clone(),
                cutover_ns: self.m.cutover_ns,
                ..Manifest::default()
            }
        } else {
            return Err(invalid());
        };
        self.restore(now_ns, false)
    }

    fn restore(&mut self, now_ns: u64, reopening: bool) -> io::Result<()> {
        secure::sync_dir(&self.root)?;
        let marker = self.root.join("UNCERTAIN");
        let pending = marker.try_exists()?;
        let wal2_marker = self.root.join(WAL2_ACTIVE_MARKER);
        let wal2_dirty = wal2_marker.try_exists()?;
        let mut repair = self.rebuild()?;
        let through = now_ns.saturating_add(300_000_000_000);
        let mut from = self
            .m
            .frames
            .iter()
            .map(|f| f.max_ns)
            .max()
            .unwrap_or(self.m.cutover_ns)
            .min(through);
        if let Some(active) = self.m.active_wal.take() {
            let wal_path = self.root.join(active.name());
            let scanned = secure::open_regular_file_read(&wal_path).and_then(|file| {
                wal2::scan(
                    &file,
                    active.file,
                    &self.m.epoch,
                    active.base_sequence,
                    None,
                    None,
                    None,
                )
            });
            if let Ok(scanned) = scanned {
                if scanned.total_count > 0 {
                    from = scanned.max_ns.min(through);
                    self.m.high = self.m.high.max(scanned.last_seq);
                    // Seal recovered WAL2 rows into L0 CLB3 blocks directly under the next generation.
                    let next_gen = self.m.generation.checked_add(1).ok_or_else(invalid)?;
                    let mut parts = BTreeMap::<u64, Vec<Record>>::new();
                    for r in scanned.rows {
                        parts
                            .entry(r.sample.event_ns / self.m.width_ns)
                            .or_default()
                            .push(r);
                    }
                    for (i, rows) in parts.into_values().enumerate() {
                        let sorted = merge::sort_records(rows)?;
                        let frame = super::block::write(
                            &self.root,
                            self.access,
                            next_gen,
                            i as u64 + 1,
                            0,
                            u64::MAX / 2,
                            sorted.into_iter().map(Ok),
                        )?
                        .ok_or_else(invalid)?;
                        self.m.frames.push(frame);
                    }
                }
                for loss in scanned.losses {
                    self.m.loss(loss);
                }
                let lost_synced = self
                    .m
                    .synced_high
                    .is_some_and(|sh| scanned.last_seq < sh && sh >= active.base_sequence);
                if scanned.saw_torn_tail || (reopening && wal2_dirty) || lost_synced {
                    self.m.loss(Loss {
                        source: "*".into(),
                        cause: POWER_LOSS_GAP.into(),
                        from_ns: from,
                        through_ns: through,
                        count: 0,
                    });
                }
                self.m.synced_high = Some(self.m.high);
                repair = true;
            } else {
                self.m.loss(Loss {
                    source: "*".into(),
                    cause: POWER_LOSS_GAP.into(),
                    from_ns: from,
                    through_ns: through,
                    count: 0,
                });
                self.m.synced_high = Some(self.m.high);
                repair = true;
            }
            // Rebuild catalog so recovered L0 blocks are reflected in heads/labels.
            let _ = self.rebuild()?;
        }
        // Migrate the original open-ended loss entries on the first reopen.
        for loss in &mut self.m.losses {
            if loss.through_ns == u64::MAX {
                loss.through_ns = through;
                loss.from_ns = loss.from_ns.min(through);
                repair = true;
            }
        }
        if pending && reopening {
            self.m.loss(Loss {
                source: "*".into(),
                cause: UNCERTAIN_LOSS.into(),
                from_ns: from,
                through_ns: through,
                count: 0,
            });
            repair = true;
        }
        if repair {
            // Publish damage accounting before retiring any damaged frame.
            if !pending {
                secure::atomic_write_evidence(&marker, b"1", self.access)?;
            }
            self.m.generation = self.m.generation.checked_add(1).ok_or_else(invalid)?;
            self.publish(u64::MAX).map_err(io::Error::other)?;
        } else {
            self.reclaim()?;
            if pending {
                fs::remove_file(marker)?;
                secure::sync_dir(&self.root)?;
            }
            self.watermark.set(&self.m);
        }
        if wal2_dirty && wal2_marker.try_exists()? {
            let _ = fs::remove_file(&wal2_marker);
            let _ = secure::sync_dir(&self.root);
        }
        self.needs_reload = false;
        Ok(())
    }

    fn rebuild(&mut self) -> io::Result<bool> {
        boundary("catalog_rebuild")?;
        let mut c = Catalog::default();
        let mut count = 0u64;
        let mut damaged = false;
        // Blocks first, so that WAL samples are compared with sealed heads.
        let frames = std::mem::take(&mut self.m.frames);
        let order = (0..frames.len())
            .filter(|&i| frames[i].block)
            .chain((0..frames.len()).filter(|&i| !frames[i].block));
        let mut kept = vec![false; frames.len()];
        for index in order {
            let frame = &frames[index];
            let result = (|| -> io::Result<()> {
                let mut cached: Option<(Arc<vela_core::raw::Series>, Hash)> = None;
                for r in frame.rows(&self.root)? {
                    let r = r?;

                    let s = &r.sample;
                    let key = if let Some((series, h)) = &cached
                        && Arc::ptr_eq(series, &s.series)
                    {
                        *h
                    } else {
                        let h = hash(&serde_json::to_vec(&s.series)?);
                        cached = Some((s.series.clone(), h));
                        h
                    };
                    if !c.heads.contains_key(&key) {
                        if c.saturated {
                            continue;
                        }
                        let labels = codec::labels(&s.series)?;
                        let extra = labels.difference(&c.labels).count();
                        if c.heads.len() >= self.limits.max_series
                            || c.labels.len() + extra > self.limits.max_labels
                            || c.bytes() + 384 + extra * 80 > self.limits.resident_bytes
                        {
                            // Lowering limits never invalidates published history. Keep a
                            // bounded subset of heads and freeze cardinality until pruning.
                            c.saturated = true;
                            continue;
                        }
                        c.services.insert(hash(s.series.service.as_bytes()));
                        c.labels.extend(labels);
                    }
                    let head = c.heads.entry(key).or_default();
                    if frame.block {
                        head.sealed = head.sealed.max(s.event_ns);
                    } else if s.event_ns < head.sealed {
                        let late = c.late.entry(s.event_ns / self.m.width_ns).or_default();
                        late.0 += 1;
                        late.1 += charge(&s.series, encoded_len(s)?);
                    }
                    head.last = head.last.max(s.event_ns);
                }
                Ok(())
            })();
            match result {
                Ok(()) => (),
                Err(e)
                    if matches!(
                        e.kind(),
                        io::ErrorKind::InvalidData
                            | io::ErrorKind::UnexpectedEof
                            | io::ErrorKind::NotFound
                    ) =>
                {
                    self.m.damaged = self
                        .m
                        .damaged
                        .checked_add(frame.count)
                        .ok_or_else(invalid)?;
                    self.m.loss(Loss {
                        source: "*".into(),
                        cause: "damaged raw frame".into(),
                        from_ns: frame.min_ns,
                        through_ns: frame.max_ns,
                        count: frame.count,
                    });
                    damaged = true;
                    continue;
                }
                Err(e) => return Err(e),
            }
            kept[index] = true;
            count = count.checked_add(frame.count).ok_or_else(invalid)?;
        }
        self.m.frames = frames
            .into_iter()
            .zip(kept)
            .filter_map(|(f, kept)| kept.then_some(f))
            .collect();
        if count > self.m.retained().ok_or_else(invalid)? {
            count = self.unique(&[])?.0;
        }
        if Some(count) != self.m.retained() {
            return Err(invalid());
        }
        if damaged {
            // A streaming cursor can discover damage after yielding a prefix.
            // Reconstruct heads from the remaining complete frames only.
            drop(c);
            self.rebuild()?;
            return Ok(true);
        }
        self.catalog = c;
        Ok(damaged)
    }
    fn reclaim(&self) -> io::Result<()> {
        self.remove_old()?;
        boundary("reclaim_sync")?;
        secure::sync_dir(&self.root)
    }
    fn remove_old(&self) -> io::Result<()> {
        self.used.set(None);
        let mut used = Some(0u64);
        let mut live: BTreeSet<_> = self.m.frames.iter().map(Frame::name).collect();
        if let Some(active) = &self.m.active_wal {
            live.insert(active.name());
        }
        for entry in fs::read_dir(&self.root)? {
            let entry = entry?;
            let name = entry.file_name();
            let name = name.to_string_lossy();
            let keep = |used: &mut Option<u64>| -> io::Result<()> {
                if name != "UNCERTAIN" && name != WAL2_ACTIVE_MARKER {
                    let len = entry.metadata()?.len();
                    *used = used.map(|n| n.saturating_add(len));
                }
                Ok(())
            };
            if self.promotion.as_ref().is_some_and(|p| p.owns(&name)) {
                keep(&mut used)?;
                continue;
            }
            let generated = ["wal-", "wal2-", "block-", "manifest-"].iter().any(|p| {
                name.strip_prefix(p)
                    .is_some_and(|n| n.split('-').all(|s| s.parse::<u64>().is_ok()))
            });
            if generated && name != self.m.name() && !live.contains(name.as_ref())
                || name.starts_with('.') && name.ends_with(".tmp")
            {
                if generated
                    && super::Pin::slot(&entry.path()).load(std::sync::atomic::Ordering::SeqCst)
                        != 0
                {
                    keep(&mut used)?;
                    continue;
                }
                boundary("unlink")?;
                fs::remove_file(entry.path())?;
                boundary("unlinked")?;
            } else {
                keep(&mut used)?;
            }
        }
        if let Some(f) = self.m.frames.iter().rev().find(|f| !f.block) {
            let wal = secure::open_evidence_file_rw(&self.root.join(f.name()), false, self.access)?;
            let len = f.offset.checked_add(f.len).ok_or_else(invalid)?;
            if wal.metadata()?.len() > len {
                wal.set_len(len)?;
                wal.sync_all()?;
                used = None;
            }
        }
        self.used.set(used);
        Ok(())
    }
    #[allow(clippy::too_many_arguments)]
    fn admit(
        &mut self,
        sample: &Sample,
        identity: &Identity,
        sample_len: usize,
        wal2_binary: bool,
        parts: &mut BTreeSet<(Hash, u64)>,
        pending: usize,
        b: Budget,
    ) -> Result<usize, &'static str> {
        if !sample.valid()
            || sample.series.name.is_empty()
            || sample.series.name.len() > 256
            || sample.series.unit.len() > 64
            || sample.series.service.len() > 128
        {
            return Err("invalid raw metric");
        }
        let service = identity.service;
        let partition = sample.event_ns / self.m.width_ns;
        let catalog = &mut self.catalog;
        let limits = &self.limits;
        if parts.len() >= 128 && !parts.contains(&(service, partition)) {
            return Err("metric partition fanout");
        }
        if catalog.services.len() >= b.max_services && !catalog.services.contains(&service) {
            return Err("metric service limit");
        }
        let mem = "raw resident byte limit";
        let bytes = if wal2_binary {
            let extra_val = match &sample.value {
                vela_core::raw::SampleValue::Explicit(h) => {
                    64 + (h.bounds.len() + h.bucket_counts.len()) * 8
                }
                vela_core::raw::SampleValue::Exponential(h) => {
                    96 + (h.positive.bucket_counts.len() + h.negative.bucket_counts.len()) * 8
                }
                _ => 0,
            };
            size_of::<Record>().saturating_add(extra_val)
        } else {
            charge(&sample.series, sample_len)
        };
        let wal_limit = usize::try_from(b.cap / 8).unwrap_or(usize::MAX);
        if pending.saturating_add(bytes) > wal_limit {
            return Err("raw WAL workspace limit");
        }
        if pending + bytes > MAX_FRAME / 2
            || catalog.bytes() + pending + bytes > limits.resident_bytes
        {
            return Err(mem);
        }
        let id = identity.id;
        let last = catalog.heads.get(&id);
        if last.is_none()
            && (catalog.saturated
                || catalog.heads.len() >= limits.max_series
                || catalog.labels.len() > limits.max_labels)
        {
            return Err("raw series limit");
        }
        // The labels of a known series are in the catalog already.
        let labels = if last.is_some() {
            BTreeSet::new()
        } else {
            codec::labels(&sample.series).map_err(|_| mem)?
        };
        let extra = labels.difference(&catalog.labels).count();
        if extra > 0 && catalog.labels.len() + extra > limits.max_labels {
            return Err("raw label limit");
        }
        if catalog.bytes() + pending + bytes + 384 + 80 * extra > limits.resident_bytes {
            return Err(mem);
        }
        if let Some(head) = last
            && sample.event_ns < head.last
            && head.last - sample.event_ns > limits.late_window_ms * 1_000_000
        {
            return Err("raw lateness limit");
        }
        if let Some(head) = last
            && sample.event_ns < head.sealed
        {
            let (n, b) = catalog.late.get(&partition).copied().unwrap_or_default();
            if n >= limits.overlap_chunks() || b + bytes > limits.overlap_bytes() {
                return Err("raw overlap limit");
            }
            self.undo
                .late
                .entry(partition)
                .or_insert_with(|| catalog.late.get(&partition).copied());
            catalog.late.insert(partition, (n + 1, b + bytes));
        }
        self.undo.heads.entry(id).or_insert(last.copied());
        for key in labels {
            if catalog.labels.insert(key) {
                self.undo.labels.push(key);
            }
        }
        if catalog.services.insert(service) {
            self.undo.services.push(service);
        }
        parts.insert((service, partition));
        let head = catalog.heads.entry(id).or_default();
        head.last = head.last.max(sample.event_ns);
        Ok(bytes)
    }
}

/// How long a past partition waits for more records before it is sealed and
/// merged, unless there is enough to do so anyway.
const QUIET_NS: u64 = if cfg!(test) { 0 } else { 30_000_000_000 };

/// Maximum total bytes in this root during publication (including old files).
/// The caller reserves the difference from current usage in the global budget.
#[derive(Clone, Copy)]
pub struct Budget {
    pub peak: u64,
    /// Configured metric capacity after accounting for legacy evidence.
    /// Independent of the space temporarily available for this transaction.
    pub cap: u64,
    pub max_services: usize,
    pub now_ns: u64,
    pub cutoff_ns: u64,
}

impl Budget {
    // Keep space for a replacement partition and both manifests, even while
    // a reader holds the previous generation. The global reservation may be
    // smaller than the metric cap, so bound the reserve on larger stores.
    fn retained(self) -> u64 {
        self.cap - self.cap.div_ceil(3).min(16 << 20)
    }
}

impl Writer {
    /// Memory of the index of series and of the manifest, roughly.
    #[must_use]
    pub fn resident_bytes(&self) -> usize {
        let wal = if let Some(w2) = &self.wal2 {
            w2.mem_bytes
        } else if self.wal.is_empty() {
            0
        } else {
            // The text is larger than the records.
            self.m.wal_bytes()
        };
        self.catalog.bytes() + self.m.frames.len() * size_of::<Frame>() + wal
    }
    /// Bytes in the directory. Counts them only if they are not known.
    pub fn used(&self) -> io::Result<u64> {
        if let Some(used) = self.used.get() {
            return Ok(used);
        }
        let used = self.bytes()?;
        self.used.set(Some(used));
        Ok(used)
    }
    /// A file of this length was added. What it replaces still counts.
    fn added(&self, len: usize) {
        let used = self.used.get();
        self.used
            .set(used.map(|used| used.saturating_add(len as u64)));
    }
    pub fn bytes(&self) -> io::Result<u64> {
        fs::read_dir(&self.root)?.try_fold(0u64, |n, e| Ok(n.saturating_add(e?.metadata()?.len())))
    }
    fn under_pressure(&self, b: Budget) -> io::Result<bool> {
        // Unpublished scratch and pinned files consume real peak space but
        // cannot justify eviction of otherwise retained observations.
        let live = self
            .m
            .frames
            .iter()
            .fold(0u64, |n, f| n.saturating_add(f.len));
        Ok(live.saturating_add(self.manifest_len()? as u64 + 256) > b.retained())
    }
    /// Only until a transaction changes the manifest.
    fn manifest_len(&self) -> io::Result<usize> {
        if let Some(len) = self.encoded.get() {
            return Ok(len);
        }
        let len = encoded_len(&self.m)?;
        self.encoded.set(Some(len));
        Ok(len)
    }
    fn room(&self, peak: u64, extra: usize) -> io::Result<()> {
        #[cfg(test)]
        density::reserve(extra as u64);
        if self.used()?.saturating_add(extra as u64) > peak {
            return Err(io::Error::new(
                io::ErrorKind::StorageFull,
                "raw metric disk budget",
            ));
        }
        Ok(())
    }
    fn transaction<T>(
        &mut self,
        b: Budget,
        stage: impl FnOnce(&mut Self) -> io::Result<T>,
    ) -> Result<T, WriteError> {
        if self.needs_reload {
            self.reload(b.now_ns)?;
        }
        let b = Budget {
            peak: b.peak.min(b.cap),
            ..b
        };
        // The stable retention cap is never substituted for the actual
        // reservation. Leave the old pointer untouched on insufficient room.
        self.room(b.peak, self.manifest_len()? + 256)?;
        self.encoded.set(None);
        let generation = self.m.generation.checked_add(1).ok_or_else(invalid)?;
        self.mark_uncertain()?;
        let pinned = self.m.clone();
        let wal = self.wal.len();
        self.needs_reload = true;
        self.m.generation = generation;
        if generation == 1 && self.m.cutover_ns == 0 && has_legacy_interval_metrics(&self.data_dir)
        {
            self.m.cutover_ns = b.now_ns;
        }
        let result = stage(self).map_err(WriteError::from).and_then(|value| {
            if generation > 1 && Manifest::pointer(&self.root)?.0 != generation - 1 {
                return Err(invalid().into());
            }
            self.publish(b.peak)?;
            Ok(value)
        });
        let undo = std::mem::take(&mut self.undo);
        if result.is_err() {
            self.used.set(None);
            self.encoded.set(None);
        }
        match &result {
            Ok(_) => {}
            Err(WriteError::Retryable(_)) => {
                self.m = pinned;
                self.wal.truncate(wal);
                undo.restore(&mut self.catalog);
                // Only unlink if CURRENT still points at the pinned generation.
                // Failed cleanup leaves needs_reload set for recovery.
                if self.rollback().is_ok() {
                    self.needs_reload = false;
                }
            }
            Err(WriteError::Visible(_)) => {
                let _ = self.reload(b.now_ns);
            }
        }
        result
    }
    /// That the file exists is all that counts, also if it is there already.
    fn mark_uncertain(&self) -> io::Result<()> {
        match secure::create_evidence_file_excl(&self.root.join("UNCERTAIN"), self.access) {
            Ok(mut file) => file.write_all(b"1")?,
            Err(e) if e.kind() == io::ErrorKind::AlreadyExists => {}
            Err(e) => return Err(e),
        }
        self.added(1);
        secure::sync_dir(&self.root)
    }
    fn rollback(&self) -> io::Result<()> {
        let current = self.root.join("CURRENT");
        if self.m.generation == 0 {
            if current.try_exists()? {
                return Err(invalid());
            }
        } else {
            let m = Manifest::load(&self.root)?;
            if m.generation != self.m.generation || m.epoch != self.m.epoch {
                return Err(invalid());
            }
        }
        self.reclaim()?;
        fs::remove_file(self.root.join("UNCERTAIN"))?;
        secure::sync_dir(&self.root)
    }
    fn publish(&mut self, peak: u64) -> Result<(), WriteError> {
        let data = serde_json::to_vec(&self.m).map_err(io::Error::from)?;
        if data.len() > MAX_MANIFEST {
            return Err(
                io::Error::new(io::ErrorKind::StorageFull, "raw manifest size limit").into(),
            );
        }
        let pointer =
            serde_json::to_vec(&(self.m.generation, hash(&data))).map_err(io::Error::from)?;
        self.room(peak, data.len() + pointer.len() + 1)?;
        boundary("manifest")?;
        self.added(data.len() + pointer.len());
        secure::atomic_write_evidence(&self.root.join(self.m.name()), &data, self.access)?;
        wrote(data.len() + pointer.len());
        if small(&self.root.join(self.m.name()), MAX_MANIFEST)? != data {
            return Err(invalid().into());
        }
        boundary("manifest_synced")?;
        match secure::atomic_write_evidence_checked(
            &self.root.join("CURRENT"),
            &pointer,
            self.access,
        )? {
            secure::AtomicWriteOutcome::PublishedUnsynced(e) => return Err(WriteError::Visible(e)),
            secure::AtomicWriteOutcome::Synced => self.watermark.set(&self.m),
        }
        self.encoded.set(Some(data.len()));
        self.finish_publication().map_err(WriteError::Visible)
    }

    fn finish_publication(&mut self) -> io::Result<()> {
        boundary("current_synced")?;
        if !self.root.join("ESTABLISHED").try_exists()? {
            secure::atomic_write_evidence(&self.root.join("ESTABLISHED"), b"E", self.access)?;
        }
        boundary("reclaim")?;
        self.remove_old()?;
        boundary("reclaimed")?;
        boundary("marker_remove")?;
        fs::remove_file(self.root.join("UNCERTAIN"))?;
        boundary("marker_removed")?;
        secure::sync_dir(&self.root)?;
        self.needs_reload = false;
        Ok(())
    }
    /// Append a frame without syncing it; [`Self::sync_frames`] syncs and verifies.
    fn write_frame(&mut self, rows: &[Record], data: &[u8], peak: u64) -> io::Result<Written> {
        let first = rows.iter().map(|r| r.sequence).min().ok_or_else(invalid)?;
        let last = rows.iter().map(|r| r.sequence).max().ok_or_else(invalid)?;
        let (file, offset) = self
            .m
            .frames
            .iter()
            .rev()
            .find(|f| !f.block)
            .map_or(Ok((self.m.generation, 0)), |f| {
                Ok::<_, io::Error>((f.file, f.offset.checked_add(f.len).ok_or_else(invalid)?))
            })?;
        let bytes = zstd::bulk::compress(data, 1)?;
        if zstd::bulk::decompress(&bytes, data.len())? != data {
            return Err(invalid());
        }
        let f = Frame {
            block: false,
            format: 1,
            level: None,
            generation: self.m.generation,
            file,
            offset,
            len: bytes.len() as u64,
            decoded: data.len(),
            digest: hash(&bytes),
            first,
            last,
            count: rows.len() as u64,
            min_ns: rows
                .iter()
                .map(|r| r.sample.event_ns)
                .min()
                .ok_or_else(invalid)?,
            max_ns: rows
                .iter()
                .map(|r| r.sample.event_ns)
                .max()
                .ok_or_else(invalid)?,
        };
        let path = self.root.join(f.name());
        // Leave space for the replacement metadata as well as this frame.
        // Earlier frames of this transaction are included in bytes().
        let metadata = encoded_len(&self.m)? + encoded_len(&f)? + 256;
        self.room(peak, bytes.len() + metadata)?;
        let mut wal = secure::open_evidence_file_rw(&path, true, self.access)?;
        {
            if wal.metadata()?.len() != offset {
                return Err(invalid());
            }
            wal.seek(SeekFrom::Start(offset))?;
            boundary("wal")?;
            let (head, tail) = bytes.split_at(bytes.len() / 2);
            wal.write_all(head)?;
            boundary("short_wal")?;
            wal.write_all(tail)?;
            wrote(bytes.len());
            self.added(bytes.len());
            boundary("wal_written")?;
        }
        let written = Written {
            file: wal,
            path,
            offset,
            bytes,
        };
        self.m.frames.push(f);
        Ok(written)
    }

    /// Sync the frames of a transaction once, then read each back. Equal
    /// bytes hold equal records. Frames of one file follow on each other.
    fn sync_frames(frames: &[Written]) -> io::Result<()> {
        for (i, w) in frames.iter().enumerate() {
            if frames.get(i + 1).is_none_or(|next| next.path != w.path) {
                w.file.sync_all()?;
            }
        }
        // The directory is synced with the manifest, before CURRENT refers to it.
        boundary("wal_synced")?;
        for w in frames {
            if super::pread(&w.file, w.offset, w.bytes.len())? != w.bytes {
                return Err(invalid());
            }
        }
        Ok(())
    }

    /// Seal a pending WAL or advance one owner promotion slice.
    pub fn compact(&mut self, b: Budget) -> io::Result<()> {
        if self.needs_reload {
            self.reload(b.now_ns)?;
        }
        // A maintenance error cannot have published the caller's new batch.
        let previous = self.m.pruned;
        let over_cap = self.under_pressure(b)?;
        let seal = self.wal2.is_some()
            || self.m.active_wal.is_some()
            || self.m.frames.iter().any(|f| !f.block);
        let expired = self.m.frames.iter().any(|f| f.max_ns < b.cutoff_ns);
        let job = if seal || over_cap || expired {
            None
        } else {
            self.job(b.now_ns)
        };
        if let Some(job) = job {
            return self.promote(b, job);
        }
        if over_cap || expired {
            self.promotion = None;
            self.reclaim()?;
        }
        if let Some(w2) = &mut self.wal2
            && w2.written_high > w2.synced_high
        {
            w2.file.sync_data()?;
            w2.synced_high = w2.written_high;
            w2.last_sync = Instant::now();
        }
        self.transaction(b, |w| w.seal(b, over_cap))
            .map_err(maintenance_error)?;
        if seal {
            self.wal2 = None;
            let marker = self.root.join(WAL2_ACTIVE_MARKER);
            if marker.try_exists()? {
                let _ = fs::remove_file(&marker);
                let _ = secure::sync_dir(&self.root);
            }
        }
        if previous == self.m.pruned {
            if seal {
                self.catalog.late.clear();
                for head in self.catalog.heads.values_mut() {
                    head.sealed = head.last;
                }
            }
        } else {
            self.needs_reload = true;
            self.reload(b.now_ns)?;
        }
        Ok(())
    }

    fn prune(&mut self, b: Budget, over_cap: bool) -> io::Result<()> {
        self.m
            .frames
            .sort_by_key(|f| (!f.block, if f.block { f.max_ns } else { f.first }));
        let mut used = self.m.frames.iter().map(|f| f.len).sum::<u64>()
            + encoded_len(&self.m).map_or(u64::MAX / 2, |len| len as u64)
            + 256;
        let mut removed = vec![];
        let overlap = self
            .m
            .frames
            .iter()
            .map(|f| u128::from(f.count))
            .sum::<u128>()
            > u128::from(self.m.retained().ok_or_else(invalid)?);
        self.m.frames.retain(|f| {
            if f.block && (f.max_ns < b.cutoff_ns || over_cap && used > b.retained()) {
                used -= f.len;
                removed.push(f.clone());
                false
            } else {
                true
            }
        });
        if !removed.is_empty() {
            let (lost, through) = if overlap {
                let (total, lost, through) = self.unique(&removed)?;
                if Some(total) != self.m.retained() {
                    return Err(invalid());
                }
                (lost, through)
            } else {
                (
                    removed.iter().map(|f| f.count).sum(),
                    removed.iter().map(|f| f.max_ns).max().unwrap(),
                )
            };
            if lost > 0 {
                self.m.pruned = self.m.pruned.checked_add(lost).ok_or_else(invalid)?;
                self.m.pruned_through =
                    Some(self.m.pruned_through.unwrap_or_default().max(through));
            }
        }
        self.m.losses.retain(|l| l.through_ns >= b.cutoff_ns);
        Ok(())
    }

    fn maintain_wal(&mut self, b: Budget) -> io::Result<bool> {
        if self.needs_reload {
            self.reload(b.now_ns)?;
        }
        let wal2_seal = if let Some(w2) = &self.wal2 {
            let mem_limit = self
                .limits
                .resident_bytes
                .saturating_sub(self.catalog.bytes())
                .min(24 << 20)
                / 2;
            let disk_limit = (b.cap / 8).clamp(256 << 10, 32 << 20);
            w2.count > 0
                && (w2.mem_bytes >= mem_limit.max(256 << 10)
                    || w2.offset >= disk_limit
                    || w2.count >= 210_000
                    || w2.max_ns < b.cutoff_ns
                    || (self.quiet(w2.min_ns / self.m.width_ns, b.now_ns)
                        && (w2.min_ns / self.m.width_ns < b.now_ns / self.m.width_ns
                            || w2.min_ns / merge::DAY
                                < b.now_ns
                                    .saturating_sub(self.limits.late_window_ms * 1_000_000)
                                    / merge::DAY)))
        } else {
            false
        };
        let seal = wal2_seal
            || self.m.frames.iter().any(|f| {
                f.max_ns < b.cutoff_ns
                    || (!f.block
                        && self.quiet(f.min_ns / self.m.width_ns, b.now_ns)
                        && (f.min_ns / self.m.width_ns < b.now_ns / self.m.width_ns
                            || f.min_ns / merge::DAY
                                < b.now_ns
                                    .saturating_sub(self.limits.late_window_ms * 1_000_000)
                                    / merge::DAY))
            })
            || self.m.wal_bytes() >= self.limits.resident_bytes.min(16 << 20) / 4
            || self.m.wal_bytes() as u64 > b.cap / 16
            || self.m.frames.iter().filter(|f| !f.block).count() >= SEAL_FRAMES
            || self.under_pressure(b)?;
        if seal {
            self.compact(b)?;
        }
        Ok(seal)
    }

    /// Periodic grouped `fdatasync` advancing `synced_through` at `sync_interval` cadence.
    pub fn sync_wal(&mut self) -> io::Result<bool> {
        if self.needs_reload {
            return Ok(false);
        }
        let Some(w2) = &mut self.wal2 else {
            return Ok(false);
        };
        if w2.written_high <= w2.synced_high || w2.last_sync.elapsed() < self.sync_interval {
            return Ok(false);
        }
        w2.file.sync_data()?;
        w2.synced_high = w2.written_high;
        w2.last_sync = Instant::now();
        self.watermark.set_position(Some(Position {
            epoch: self.m.epoch.clone(),
            sequence: w2.synced_high,
        }));
        Ok(true)
    }

    /// Force an immediate `fdatasync` on an active `WAL2` segment (used on clean shutdown or strict sync).
    pub fn force_sync_wal(&mut self) -> io::Result<bool> {
        if self.needs_reload {
            return Ok(false);
        }
        let Some(w2) = &mut self.wal2 else {
            return Ok(false);
        };
        if w2.written_high <= w2.synced_high {
            return Ok(false);
        }
        w2.file.sync_data()?;
        w2.synced_high = w2.written_high;
        w2.last_sync = Instant::now();
        self.watermark.set_position(Some(Position {
            epoch: self.m.epoch.clone(),
            sequence: w2.synced_high,
        }));
        Ok(true)
    }

    /// Clean shutdown hook: seal any pending `WAL2` into compact `CLB3` blocks and sync cleanly.
    pub fn flush_on_shutdown(&mut self, b: Budget) -> io::Result<()> {
        if (self.wal2.is_some() || self.m.active_wal.is_some()) && self.compact(b).is_err() {
            let _ = self.force_sync_wal();
            if let Some(w2) = &mut self.wal2
                && w2.file.sync_data().is_ok()
            {
                let _ = fs::remove_file(self.root.join(WAL2_ACTIVE_MARKER));
                let _ = secure::sync_dir(&self.root);
            }
        }
        Ok(())
    }

    /// Whether a past partition no longer receives records. Those that arrive
    /// late or all at once would otherwise be merged after every request.
    fn quiet(&self, partition: u64, now_ns: u64) -> bool {
        self.touched
            .get(&partition)
            .is_none_or(|t| !(*t..t.saturating_add(self.quiet_ns)).contains(&now_ns))
    }

    pub fn maintain(&mut self, b: Budget) -> io::Result<()> {
        if self.maintain_wal(b)? {
            return Ok(());
        }
        if let Some(job) = self.job(b.now_ns) {
            let reserved = b.cap.div_ceil(16).min(2 << 20);
            let stage = Budget {
                peak: b.peak.min(b.cap).saturating_sub(reserved),
                ..b
            };
            self.promote(stage, job)?;
        } else if self.m.losses.iter().any(|l| l.through_ns < b.cutoff_ns) {
            // Expiring loss metadata alone must not clear pending overlaps.
            self.transaction(b, |w| {
                w.m.losses.retain(|l| l.through_ns >= b.cutoff_ns);
                Ok(())
            })
            .map_err(maintenance_error)?;
        }
        Ok(())
    }

    /// Inputs are streamed to avoid expanding shared request metadata before admission.
    pub fn append<P: Into<Incoming>>(
        &mut self,
        points: impl IntoIterator<Item = Result<P, Loss>>,
        losses: impl IntoIterator<Item = Loss>,
        b: Budget,
    ) -> Result<Outcome, WriteError> {
        let mut one = Some((points, losses));
        let mut outcomes = self.append_group(&mut std::iter::from_fn(|| one.take()), b)?;
        outcomes.pop().ok_or_else(|| invalid().into())
    }

    /// Commit the requests of `members` in one transaction with one WAL sync
    /// and one publication. Each request gets its own frame and outcome, as
    /// if they had been appended one after another. Members are taken only
    /// while the group has room; the others stay in `members`. The first is
    /// always taken.
    pub fn append_group<I, L, P>(
        &mut self,
        members: &mut impl Iterator<Item = (I, L)>,
        b: Budget,
    ) -> Result<Vec<Outcome>, WriteError>
    where
        I: IntoIterator<Item = Result<P, Loss>>,
        L: IntoIterator<Item = Loss>,
        P: Into<Incoming>,
    {
        let sync = self.sync_interval;
        self.append_group_with_sync(members, b, sync)
    }

    /// Commit `members` honoring `effective_sync_interval` (`Duration::ZERO` awaits
    /// immediate durability; non-zero uses binary `WAL2` with grouped `fdatasync`).
    pub fn append_group_with_sync<I, L, P>(
        &mut self,
        members: &mut impl Iterator<Item = (I, L)>,
        b: Budget,
        effective_sync_interval: Duration,
    ) -> Result<Vec<Outcome>, WriteError>
    where
        I: IntoIterator<Item = Result<P, Loss>>,
        L: IntoIterator<Item = Loss>,
        P: Into<Incoming>,
    {
        // Never open promotion inputs or poll a paused merge on the ingest path.
        if let Err(e) = self.maintain_wal(b)
            && (self.needs_reload
                || !matches!(
                    e.kind(),
                    io::ErrorKind::StorageFull | io::ErrorKind::OutOfMemory
                ))
        {
            return Err(e.into());
        }
        if effective_sync_interval.is_zero() && self.sync_interval.is_zero() && self.wal2.is_none()
        {
            return self.transaction(b, |w| w.stage_group(members, b));
        }
        self.append_group_wal2(members, b, effective_sync_interval)
    }

    fn ensure_wal2(&mut self, b: Budget) -> Result<(), WriteError> {
        if self.wal2.is_some() {
            return Ok(());
        }
        if self.needs_reload {
            self.reload(b.now_ns)?;
        }
        let peak = b.peak.min(b.cap);
        let available = peak.saturating_sub(self.used()?);
        let prealloc = if available >= 256 << 10 {
            (available / 4).min(8 << 20)
        } else {
            0
        };
        let wal_id = self.m.generation.checked_add(1).ok_or_else(invalid)?;
        let active = ActiveWal {
            file: wal_id,
            base_sequence: self.m.high.checked_add(1).ok_or_else(invalid)?,
        };
        let path = self.root.join(active.name());
        let header = wal2::encode_header(wal_id, &self.m.epoch)?;
        self.room(peak, (header.len() as u64).max(prealloc) as usize)?;
        let mut file = secure::open_evidence_file_rw(&path, true, self.access)?;
        wal2::preallocate(&file, prealloc);
        file.seek(SeekFrom::Start(0))?;
        file.write_all(&header)?;
        file.sync_data()?;
        wrote(header.len());
        let file_len = file.metadata()?.len();
        self.used.set(None);
        // Mark active grouped-sync WAL2 for power-loss gap detection on unclean restart.
        let marker = self.root.join(WAL2_ACTIVE_MARKER);
        let _ = secure::atomic_write_evidence(&marker, b"1", self.access);
        let synced_high = self.m.high;
        self.transaction(b, |w| {
            w.m.active_wal = Some(active.clone());
            w.m.synced_high = Some(synced_high);
            Ok(())
        })?;
        self.wal2 = Some(Wal2State {
            file_id: wal_id,
            file,
            path,
            offset: wal2::HEADER_LEN as u64,
            file_len,
            base_sequence: active.base_sequence,
            written_high: synced_high,
            synced_high,
            min_ns: u64::MAX,
            max_ns: 0,
            count: 0,
            mem_bytes: 0,
            last_sync: Instant::now(),
            encoder: wal2::Encoder::new(),
            losses: Vec::new(),
        });
        Ok(())
    }

    fn append_group_wal2<I, L, P>(
        &mut self,
        members: &mut impl Iterator<Item = (I, L)>,
        b: Budget,
        effective_sync_interval: Duration,
    ) -> Result<Vec<Outcome>, WriteError>
    where
        I: IntoIterator<Item = Result<P, Loss>>,
        L: IntoIterator<Item = Loss>,
        P: Into<Incoming>,
    {
        self.ensure_wal2(b)?;
        let peak = b.peak.min(b.cap);
        let pinned_high = self.m.high;
        let mut outcomes = Vec::new();
        let mut batch_rows: Vec<Record> = Vec::new();
        let mut batch_identities: Vec<Arc<Identity>> = Vec::new();
        let mut batch_losses: Vec<Loss> = Vec::new();
        let mut member_highs: Vec<Option<u64>> = Vec::new();
        let mut partitions = BTreeSet::new();
        let mut pending = self.wal2.as_ref().map_or(0, |w| w.mem_bytes);

        let stage_res = (|| -> io::Result<()> {
            let mem_soft_cap = self
                .limits
                .resident_bytes
                .saturating_sub(self.catalog.bytes())
                .min(24 << 20)
                / 2;
            while outcomes.len() < MAX_GROUP && (outcomes.is_empty() || pending < mem_soft_cap) {
                let Some((points, losses)) = members.next() else {
                    break;
                };
                for loss in losses {
                    batch_losses.push(loss);
                }
                let mut result = Outcome::default();
                let mut accepted_any = false;
                for (i, item) in points.into_iter().enumerate() {
                    let loss = match item {
                        Err(loss) => loss,
                        Ok(point) => {
                            let point: Incoming = point.into();
                            let s = point.sample();
                            let (service, time) = (Arc::clone(&s.series.service), s.event_ns);
                            let cause = if time < b.cutoff_ns {
                                "expired raw metric"
                            } else if time > b.now_ns.saturating_add(300_000_000_000) {
                                "future raw metric"
                            } else {
                                let sequence = self.m.high.checked_add(1).ok_or_else(invalid)?;
                                let (sample, identity) = self.interned.resolve(point)?;
                                let est_sample_len = identity.text.len() + 96;
                                match self.admit(
                                    &sample,
                                    &identity,
                                    est_sample_len,
                                    true,
                                    &mut partitions,
                                    pending,
                                    b,
                                ) {
                                    Ok(bytes) => {
                                        pending = pending.saturating_add(bytes);
                                        self.m.high = sequence;
                                        batch_rows.push(Record { sequence, sample });
                                        batch_identities.push(identity);
                                        result.accepted.push(i);
                                        accepted_any = true;
                                        continue;
                                    }
                                    Err(cause) => cause,
                                }
                            };
                            Loss {
                                source: format!("{:x}", Sha256::digest(service.as_bytes())),
                                cause: cause.into(),
                                from_ns: time,
                                through_ns: time,
                                count: 1,
                            }
                        }
                    };
                    result.rejected += loss.count;
                    result.reason.get_or_insert_with(|| loss.cause.clone());
                    batch_losses.push(loss);
                }
                member_highs.push(accepted_any.then_some(self.m.high));
                outcomes.push(result);
            }
            Ok(())
        })();

        if let Err(e) = stage_res {
            self.m.high = pinned_high;
            std::mem::take(&mut self.undo).restore(&mut self.catalog);
            return Err(WriteError::Retryable(e));
        }

        if batch_rows.is_empty() && batch_losses.is_empty() {
            let _ = std::mem::take(&mut self.undo);
            return Ok(outcomes);
        }

        // Encode binary WAL2 frames (SeriesDef strictly before SampleBatch, plus LossRecord).
        let enc_res = (|| -> io::Result<()> {
            let w2 = self.wal2.as_mut().ok_or_else(invalid)?;
            w2.encoder.clear_frames();
            if !batch_rows.is_empty() {
                let id_refs: Vec<(Hash, &[u8])> = batch_identities
                    .iter()
                    .map(|id| (id.id, id.text.as_ref()))
                    .collect();
                w2.encoder.encode_batch(&batch_rows, &id_refs)?;
            }
            if !batch_losses.is_empty() {
                w2.encoder.encode_losses(&batch_losses)?;
            }
            Ok(())
        })();

        if let Err(e) = enc_res {
            self.m.high = pinned_high;
            std::mem::take(&mut self.undo).restore(&mut self.catalog);
            return Err(WriteError::Retryable(e));
        }

        let (frame_len, grow_bytes, write_offset) = {
            let w2 = self.wal2.as_ref().unwrap();
            let frame_len = w2.encoder.frame_bytes().len();
            let end = w2.offset.saturating_add(frame_len as u64);
            let grow = end.saturating_sub(w2.file_len) as usize;
            (frame_len, grow, w2.offset)
        };
        if grow_bytes > 0
            && let Err(e) = self.room(peak, grow_bytes)
        {
            self.m.high = pinned_high;
            std::mem::take(&mut self.undo).restore(&mut self.catalog);
            return Err(WriteError::Retryable(e));
        }

        // Write SeriesDef + SampleBatch atomically into WAL2 at `write_offset`.
        // Any failure during/after write or fdatasync is classified as `Visible` (HTTP 500)
        // because frames may already be visible to lock-free readers (ADR-0003).
        let write_result = (|| -> io::Result<()> {
            boundary("wal")?;
            let w2 = self.wal2.as_mut().ok_or_else(invalid)?;
            let bytes = w2.encoder.frame_bytes();
            w2.file.seek(SeekFrom::Start(write_offset))?;
            w2.file.write_all(bytes)?;
            wrote(frame_len);
            boundary("wal_written")?;
            Ok(())
        })();
        if let Err(e) = write_result {
            self.needs_reload = true;
            let _ = std::mem::take(&mut self.undo);
            let _ = self.reload(b.now_ns);
            return Err(WriteError::Visible(e));
        }

        // Commit catalog state & in-memory head buffer.
        let _ = std::mem::take(&mut self.undo);
        let quiet = self.quiet_ns;
        self.touched
            .retain(|_, t| (*t..t.saturating_add(quiet)).contains(&b.now_ns));
        for (_, partition) in partitions {
            self.touched.insert(partition, b.now_ns);
        }

        let new_offset = write_offset + frame_len as u64;
        let mut added_delta = 0usize;
        let mut sync_failed: Option<io::Error> = None;
        let mut new_watermark: Option<Option<Position>> = None;
        if let Some(w2) = self.wal2.as_mut() {
            w2.encoder.commit_defs();
            w2.offset = new_offset;
            if new_offset > w2.file_len {
                added_delta = (new_offset - w2.file_len) as usize;
                w2.file_len = new_offset;
            }
            for r in &batch_rows {
                w2.min_ns = w2.min_ns.min(r.sample.event_ns);
                w2.max_ns = w2.max_ns.max(r.sample.event_ns);
            }
            w2.count = w2.count.saturating_add(batch_rows.len() as u64);
            w2.mem_bytes = pending;
            w2.written_high = self.m.high;
            w2.losses.extend(batch_losses);

            let should_sync = effective_sync_interval.is_zero()
                || w2.last_sync.elapsed() >= effective_sync_interval;
            if should_sync {
                if let Err(e) = w2.file.sync_data() {
                    sync_failed = Some(e);
                } else {
                    w2.synced_high = w2.written_high;
                    w2.last_sync = Instant::now();
                    new_watermark = Some((w2.synced_high > 0).then(|| Position {
                        epoch: self.m.epoch.clone(),
                        sequence: w2.synced_high,
                    }));
                }
            }
        }
        if added_delta > 0 {
            self.added(added_delta);
        }
        if let Some(e) = sync_failed {
            self.needs_reload = true;
            let _ = self.reload(b.now_ns);
            return Err(WriteError::Visible(e));
        }
        if let Some(pos) = new_watermark {
            self.watermark.set_position(pos);
        }
        self.wal.append(&mut batch_rows);

        for (outcome, mhigh) in outcomes.iter_mut().zip(member_highs) {
            if let Some(seq) = mhigh {
                outcome.position = Some(Position {
                    epoch: self.m.epoch.clone(),
                    sequence: seq,
                });
            }
        }
        Ok(outcomes)
    }

    fn stage_group<I, L, P>(
        &mut self,
        members: &mut impl Iterator<Item = (I, L)>,
        b: Budget,
    ) -> io::Result<Vec<Outcome>>
    where
        I: IntoIterator<Item = Result<P, Loss>>,
        L: IntoIterator<Item = Loss>,
        P: Into<Incoming>,
    {
        let unsealed = self.m.frames.iter().filter(|f| !f.block).count();
        let room = MAX_GROUP.min(SEAL_FRAMES.saturating_sub(unsealed)).max(1);
        let start = self.used()?;
        let half = start.saturating_add(b.peak.min(b.cap).saturating_sub(start) / 2);
        let mut outcomes = Vec::new();
        let mut frames = Vec::new();
        while outcomes.len() < room && (outcomes.is_empty() || self.used()? <= half) {
            let Some((points, losses)) = members.next() else {
                break;
            };
            outcomes.push(self.stage_member(points, losses, &mut frames, b)?);
        }
        if !frames.is_empty() {
            Self::sync_frames(&frames)?;
            let position = Some(self.m.position());
            for outcome in &mut outcomes {
                if !outcome.accepted.is_empty() {
                    outcome.position.clone_from(&position);
                }
            }
        }
        Ok(outcomes)
    }

    fn stage_member<P: Into<Incoming>>(
        &mut self,
        points: impl IntoIterator<Item = Result<P, Loss>>,
        losses: impl IntoIterator<Item = Loss>,
        frames: &mut Vec<Written>,
        b: Budget,
    ) -> io::Result<Outcome> {
        for loss in losses {
            self.m.loss(loss);
        }
        let mut result = Outcome::default();
        let mut rows = vec![];
        // Requests mostly resemble each other.
        let mut text = super::wal::Text::with_capacity(self.text);
        let mut pending = self.m.wal_bytes();
        let mut partitions = BTreeSet::new();
        for (i, item) in points.into_iter().enumerate() {
            let loss = match item {
                Err(loss) => loss,
                Ok(point) => {
                    let point: Incoming = point.into();
                    let s = point.sample();
                    let (service, time) = (Arc::clone(&s.series.service), s.event_ns);
                    let cause = if time < b.cutoff_ns {
                        "expired raw metric"
                    } else if time > b.now_ns.saturating_add(300_000_000_000) {
                        "future raw metric"
                    } else {
                        let sequence = self.m.high.checked_add(1).ok_or_else(invalid)?;
                        let (sample, identity) = self.interned.resolve(point)?;
                        text.push(sequence, &sample, &identity.text)?;
                        match self.admit(
                            &sample,
                            &identity,
                            text.sample_len(),
                            false,
                            &mut partitions,
                            pending,
                            b,
                        ) {
                            Ok(bytes) => {
                                pending += bytes;
                                self.m.high = sequence;
                                rows.push(Record { sequence, sample });
                                result.accepted.push(i);
                                continue;
                            }
                            Err(cause) => {
                                text.pop();
                                cause
                            }
                        }
                    };
                    Loss {
                        source: format!("{:x}", Sha256::digest(service.as_bytes())),
                        cause: cause.into(),
                        from_ns: time,
                        through_ns: time,
                        count: 1,
                    }
                }
            };
            result.rejected += loss.count;
            result.reason.get_or_insert_with(|| loss.cause.clone());
            self.m.loss(loss);
        }
        if !rows.is_empty() {
            let quiet = self.quiet_ns;
            self.touched
                .retain(|_, t| (*t..t.saturating_add(quiet)).contains(&b.now_ns));
            for (_, partition) in partitions {
                self.touched.insert(partition, b.now_ns);
            }
            let text = text.finish();
            self.text = (text.len() + text.len() / 8).min(1 << 20);
            frames.push(self.write_frame(&rows, &text, b.peak.min(b.cap))?);
            self.wal.append(&mut rows);
        }
        Ok(result)
    }
}

/// The length of `value` as JSON, without keeping the text.
fn encoded_len(value: &impl Serialize) -> io::Result<usize> {
    struct Count(usize);
    impl Write for Count {
        fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
            self.0 += bytes.len();
            Ok(bytes.len())
        }
        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }
    let mut count = Count(0);
    serde_json::to_writer(&mut count, value)?;
    Ok(count.0)
}

fn maintenance_error(e: WriteError) -> io::Error {
    match e {
        WriteError::Visible(e) | WriteError::Retryable(e) => e,
    }
}

impl Drop for Writer {
    fn drop(&mut self) {
        if let Some(w2) = &mut self.wal2
            && w2.file.sync_data().is_ok()
        {
            let _ = fs::remove_file(self.root.join(WAL2_ACTIVE_MARKER));
            let _ = secure::sync_dir(&self.root);
        }
    }
}
