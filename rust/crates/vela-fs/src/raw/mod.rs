//! Single-owner raw metrics. CURRENT authenticates one immutable manifest.
//! Each WAL frame is addressed by offset, length and digest. A reader never
//! follows EOF or directory listings to discover committed data.
mod block;
mod codec;
pub(crate) mod crc32c;
pub(crate) mod fold;
mod identity;
mod inflate;
mod read_plan;
mod segments;
mod selector;
mod wal;
mod wal2;
use segments::Segments;
use selector::Filter;
mod writer;
use crate::{EvidenceAccess, fs_security as secure};
pub use identity::{Identity, Incoming};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, BTreeSet},
    fs::{self, File},
    io,
    ops::ControlFlow,
    path::{Path, PathBuf},
    sync::{Arc, atomic::AtomicU64},
};
use vela_compute::{
    EXHAUSTED, Pacer,
    metric::{Bounds, Checked, Cost, Error, Grid, SAMPLE_BYTES, SeriesData},
};
use vela_core::{
    Coverage,
    raw::{Sample, Series},
};
#[cfg(test)]
pub(crate) use writer::boundary;
pub use writer::{
    Budget, Compaction, Deferral, Limits, MAX_GROUP, Outcome, Watermark, WriteError, Writer,
    take_written,
};

pub const ROOT: &str = "raw-metrics-v1";
type Hash = [u8; 32];
const MAX_FRAME: usize = 32 << 20;
const MAX_MANIFEST: usize = 4 << 20;
fn hash(b: &[u8]) -> Hash {
    Sha256::digest(b).into()
}
fn invalid() -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, "invalid raw metric evidence")
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Record {
    pub sequence: u64,
    pub sample: Sample,
}
impl Record {
    fn fingerprint(&self) -> io::Result<Hash> {
        let mut h = Sha256::new().chain_update(serde_json::to_vec(self)?);
        // Legacy serde maps nonfinite exponential statistics to null.
        if let vela_core::raw::SampleValue::Exponential(x) = &self.sample.value {
            for value in [x.sum, x.min, x.max] {
                h.update(value.to_le_bytes());
            }
        }
        Ok(h.finalize().into())
    }
    fn key(&self) -> (u64, u64) {
        (self.sample.event_ns, self.sequence)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct Position {
    pub epoch: String,
    pub sequence: u64,
}
impl std::fmt::Display for Position {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}:{}", self.epoch, self.sequence)
    }
}
impl std::str::FromStr for Position {
    type Err = io::Error;
    fn from_str(s: &str) -> io::Result<Self> {
        let (epoch, n) = s.split_once(':').ok_or_else(invalid)?;
        let pos = Self {
            epoch: epoch.into(),
            sequence: n.parse().map_err(|_| invalid())?,
        };
        if !pos.covers(&pos) || pos.to_string() != s {
            return Err(invalid());
        }
        Ok(pos)
    }
}
impl Position {
    #[must_use]
    pub fn covers(&self, other: &Self) -> bool {
        self.epoch.len() == 32
            && self
                .epoch
                .bytes()
                .all(|c| c.is_ascii_hexdigit() && !c.is_ascii_uppercase())
            && self.epoch == other.epoch
            && other.sequence > 0
            && self.sequence >= other.sequence
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Loss {
    pub source: String,
    pub cause: String,
    pub from_ns: u64,
    pub through_ns: u64,
    pub count: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
struct Frame {
    #[serde(default = "legacy")]
    format: u8,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    level: Option<u8>,
    // A block has its own file. WAL frames share the generation's file.
    block: bool,
    generation: u64,
    file: u64,
    offset: u64,
    len: u64,
    decoded: usize,
    digest: Hash,
    first: u64,
    last: u64,
    count: u64,
    min_ns: u64,
    max_ns: u64,
}
// Keep retired in-process evidence visible to directory byte accounting
// until its last cursor closes. Collisions only postpone reclamation.
struct Pin(&'static std::sync::atomic::AtomicUsize);
impl Pin {
    fn slot(path: &Path) -> &'static std::sync::atomic::AtomicUsize {
        use std::hash::{DefaultHasher, Hash as _, Hasher};
        use std::sync::atomic::AtomicUsize;
        static ACTIVE: [AtomicUsize; 4096] = [const { AtomicUsize::new(0) }; 4096];
        let mut h = DefaultHasher::new();
        path.hash(&mut h);
        &ACTIVE[h.finish() as usize % ACTIVE.len()]
    }
    fn new(path: &Path) -> Self {
        let slot = Self::slot(path);
        slot.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        Self(slot)
    }
}
impl Drop for Pin {
    fn drop(&mut self) {
        self.0.fetch_sub(1, std::sync::atomic::Ordering::SeqCst);
    }
}
fn legacy() -> u8 {
    1
}
impl Frame {
    #[inline]
    fn is_columnar(&self) -> bool {
        self.format == 2 || self.format == 3
    }
    fn name(&self) -> String {
        if self.block {
            format!("block-{}-{}", self.generation, self.file)
        } else {
            format!("wal-{}", self.file)
        }
    }
    fn rows(&self, root: &Path) -> io::Result<Box<dyn Iterator<Item = io::Result<Record>> + Send>> {
        if self.is_columnar() {
            let pin = Pin::new(&root.join(self.name()));
            let mut cur = block::Cursor::open(
                secure::open_regular_file_read(&root.join(self.name()))?,
                self,
            )?;
            Ok(Box::new(std::iter::from_fn(move || {
                let _hold = &pin;
                cur.next().transpose()
            })))
        } else {
            Ok(Box::new(self.read(root)?.into_iter().map(Ok)))
        }
    }
    fn read(&self, root: &Path) -> io::Result<Vec<Record>> {
        if self.format != 1 {
            return Err(invalid());
        }
        let _pin = Pin::new(&root.join(self.name()));
        let file = secure::open_regular_file_read(&root.join(self.name()))?;
        self.read_file(&file)
    }
    /// The authenticated content of the frame.
    fn read_data(&self, file: &File) -> io::Result<inflate::Lease> {
        if self.decoded > MAX_FRAME
            || self.len > MAX_FRAME as u64
            || self.block && file.metadata()?.len() != self.len
        {
            return Err(invalid());
        }
        let mut frame = inflate::lease()?;
        frame.read(file, self.offset, self.len as usize)?;
        if hash(&frame.compressed) != self.digest {
            return Err(invalid());
        }
        frame.run(self.decoded)?;
        Ok(frame)
    }
    /// The records of a WAL frame that a query selects, and their series.
    /// Returns nothing if the frame has to be read in full.
    fn select(
        &self,
        file: &File,
        (from, to): (u64, u64),
        filter: Option<&Filter>,
        known: &block::Known,
    ) -> Option<(Vec<Record>, Vec<Arc<Series>>)> {
        let frame = self.read_data(file).ok()?;
        let found = wal::select(&frame.data, (from, to), |text, parts| {
            let Some(filter) = filter else {
                return Some(Some(block::series(text.as_bytes()).ok()?));
            };
            let possible = match parts {
                Some(parts) => filter.possible(parts.name, parts.service),
                None => filter.possible_text(text)?,
            };
            if !possible {
                return Some(None);
            }
            // What is known was selected before.
            if let Some(series) = known.get(&fold::fingerprint(text.as_bytes())) {
                return Some(Some(Arc::clone(series)));
            }
            let series = block::series(text.as_bytes()).ok()?;
            Some(filter.matches(&series).then_some(series))
        })?;
        (found.count == self.count
            && found.sequences == (self.first, self.last)
            && found.times == (self.min_ns, self.max_ns))
            .then_some((found.rows, found.series))
    }
    fn read_file(&self, file: &File) -> io::Result<Vec<Record>> {
        let frame = self.read_data(file)?;
        let rows: Vec<Record> = if self.block {
            codec::unpack(&frame.data)?
        } else {
            wal::parse(&frame.data)?
        };
        if rows.len() as u64 != self.count
            || rows.iter().any(|r| !r.sample.valid())
            || self.block
                && rows
                    .iter()
                    .map(|r| r.sequence)
                    .collect::<BTreeSet<_>>()
                    .len()
                    != rows.len()
            || rows.iter().map(|r| r.sequence).min() != Some(self.first)
            || rows.iter().map(|r| r.sequence).max() != Some(self.last)
            || rows.iter().map(|r| r.sample.event_ns).min() != Some(self.min_ns)
            || rows.iter().map(|r| r.sample.event_ns).max() != Some(self.max_ns)
            || (!self.block
                && !rows
                    .windows(2)
                    .all(|p| p[0].sequence.checked_add(1) == Some(p[1].sequence)))
        {
            return Err(invalid());
        }
        Ok(rows)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
struct ActiveWal {
    file: u64,
    base_sequence: u64,
    /// Original WAL2 header epoch when `manifest.epoch` rotated on an unclean
    /// recovery that could not seal due to `StorageFull`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    epoch: Option<String>,
}
impl ActiveWal {
    fn name(&self) -> String {
        format!("wal2-{}", self.file)
    }
    fn header_epoch<'a>(&'a self, manifest_epoch: &'a str) -> &'a str {
        self.epoch.as_deref().unwrap_or(manifest_epoch)
    }
}

#[derive(Default, Clone, Serialize, Deserialize)]
struct Manifest {
    version: u32,
    epoch: String,
    generation: u64,
    high: u64,
    cutover_ns: u64,
    width_ns: u64,
    pruned: u64,
    // Damaged ranges have their own bounded loss entries, not a time prefix.
    #[serde(default)]
    damaged: u64,
    pruned_through: Option<u64>,
    losses: Vec<Loss>,
    frames: Vec<Frame>,
    /// Active binary WAL2 segment appended under grouped sync; readers scan
    /// valid CRC32C-framed records forward without requiring per-batch manifest writes.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    active_wal: Option<ActiveWal>,
    /// Last durable sequence confirmed by `fdatasync` on `active_wal` (if any).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    synced_high: Option<u64>,
}
impl Manifest {
    fn retained(&self) -> Option<u64> {
        self.high
            .checked_sub(self.pruned)?
            .checked_sub(self.damaged)
    }
    fn name(&self) -> String {
        format!("manifest-{}", self.generation)
    }
    fn position(&self) -> Position {
        Position {
            epoch: self.epoch.clone(),
            sequence: self.high,
        }
    }
    /// The published generation and the digest of its manifest.
    fn pointer(root: &Path) -> io::Result<(u64, Hash)> {
        Ok(serde_json::from_slice(&small(&root.join("CURRENT"), 512)?)?)
    }
    /// The published generation and its verified bytes.
    fn current(root: &Path) -> io::Result<(u64, Vec<u8>)> {
        let (generation, digest) = Self::pointer(root)?;
        let data = small(&root.join(format!("manifest-{generation}")), MAX_MANIFEST)?;
        if hash(&data) != digest {
            return Err(invalid());
        }
        Ok((generation, data))
    }
    fn load(root: &Path) -> io::Result<Self> {
        let (generation, data) = Self::current(root)?;
        let m: Self = serde_json::from_slice(&data)?;
        if m.version != 1
            || m.generation != generation
            || m.retained().is_none()
            || !(3_600_000_000_000..=7_200_000_000_000).contains(&m.width_ns)
            || m.epoch.len() != 32
            || !m
                .epoch
                .bytes()
                .all(|c| c.is_ascii_hexdigit() && !c.is_ascii_uppercase())
            || m.active_wal
                .as_ref()
                .and_then(|a| a.epoch.as_deref())
                .is_some_and(|e| {
                    e.len() != 32
                        || !e
                            .bytes()
                            .all(|c| c.is_ascii_hexdigit() && !c.is_ascii_uppercase())
                })
            || m.pruned > 0 && m.pruned_through.is_none()
            || m.frames.iter().any(|f| {
                f.first == 0
                    || match f.format {
                        1 => {
                            f.level.is_some()
                                || f.len > MAX_FRAME as u64
                                || f.decoded > MAX_FRAME
                                || f.offset.checked_add(f.len).is_none()
                        }
                        2 | 3 => !f.block || f.offset != 0 || !matches!(f.level, Some(0..=2)),
                        _ => true,
                    }
                    || f.last > m.high
                    || f.first > f.last
                    || f.count == 0
                    || f.count > f.last - f.first + 1
                    || !f.block && f.count != f.last - f.first + 1
                    || f.min_ns > f.max_ns
            })
        {
            return Err(invalid());
        }
        Ok(m)
    }
}
fn small(path: &Path, max: usize) -> io::Result<Vec<u8>> {
    let file = secure::open_regular_file_read(path)?;
    let n = file.metadata()?.len();
    if n > max as u64 {
        return Err(invalid());
    }
    pread(&file, 0, n as usize)
}
thread_local! {static IO_BYTES:std::cell::Cell<u64>=const{std::cell::Cell::new(0)};}
fn account_read(n: usize) {
    IO_BYTES.set(IO_BYTES.get().saturating_add(n as u64));
}
fn pread(file: &File, offset: u64, n: usize) -> io::Result<Vec<u8>> {
    let mut data = vec![];
    pread_into(file, offset, n, &mut data)?;
    Ok(data)
}
fn pread_into(file: &File, offset: u64, n: usize, data: &mut Vec<u8>) -> io::Result<()> {
    account_read(n);
    data.clear();
    data.resize(n, 0);
    #[cfg(unix)]
    std::os::unix::fs::FileExt::read_exact_at(file, data, offset)?;
    #[cfg(not(unix))]
    {
        use std::io::Seek;
        let mut f = file.try_clone()?;
        let saved = f.stream_position()?;
        f.seek(io::SeekFrom::Start(offset))?;
        let result = f.read_exact(data);
        f.seek(io::SeekFrom::Start(saved))?;
        result?;
    }
    Ok(())
}

#[derive(Clone, Debug, Serialize)]
pub struct Snapshot {
    pub records: Vec<Record>,
    pub coverage: Coverage,
    pub reasons: Vec<String>,
    pub sources_tried: Vec<String>,
    pub cutover_ns: Option<u64>,
    pub synced_through: Option<Position>,
    pub losses: Vec<Loss>,
}
impl Snapshot {
    fn damage(&mut self, f: &Frame, query: bool) {
        self.gap("missing or damaged raw frame");
        if query {
            self.losses.push(Loss {
                source: "*".into(),
                cause: "missing or damaged raw frame".into(),
                from_ns: f.min_ns,
                through_ns: f.max_ns,
                count: f.count,
            });
        }
    }
    /// Preserve localized gaps when evaluating multiple ticks on one snapshot.
    #[must_use]
    pub fn evidence(&self) -> vela_compute::metric::Dataset {
        use vela_compute::metric::{Dataset, Gap};
        let mut data = Dataset::default();
        data.unavailable = self.coverage == Coverage::Unavailable;
        data.sources_tried.clone_from(&self.sources_tried);
        for loss in &self.losses {
            data.gaps.push(Gap {
                source: loss.source.clone(),
                from_ns: loss.from_ns,
                through_ns: loss.through_ns,
                cause: loss.cause.clone(),
                count: loss.count,
            });
        }
        if let Some(cut) = self.cutover_ns
            && cut > 0
        {
            data.gaps.push(Gap {
                source: ROOT.into(),
                cause: "raw history before cutover unavailable".into(),
                from_ns: 0,
                through_ns: cut - 1,
                count: 0,
            });
        }
        for reason in self.reasons.iter().cloned() {
            if reason == EXHAUSTED {
                data.exhausted = true;
            }
            if !(data.gaps.iter().any(|g| g.cause == reason)
                || (reason == "missing raw sequences"
                    && data
                        .gaps
                        .iter()
                        .any(|g| g.cause == "missing or damaged raw frame")))
            {
                data.gaps.push(Gap {
                    source: ROOT.into(),
                    cause: reason,
                    from_ns: 0,
                    through_ns: u64::MAX,
                    count: 0,
                });
            }
        }

        data
    }

    fn gap(&mut self, reason: &str) {
        self.coverage = Coverage::Partial;
        if !self.reasons.iter().any(|r| r == reason) {
            self.reasons.push(reason.to_owned());
        }
    }
}

/// Inclusive event-time bounds. Keep interval evidence separate, even across cutover.
#[must_use]
pub fn read_raw(data_dir: &Path, from_ns: u64, through_ns: u64) -> Snapshot {
    scoped(data_dir, from_ns, through_ns, &[], None)
}
pub(crate) fn scoped(
    data_dir: &Path,
    from_ns: u64,
    through_ns: u64,
    names: &[String],
    slug: Option<&str>,
) -> Snapshot {
    let filter = (!names.is_empty() || slug.is_some()).then(|| {
        Filter::new(
            names
                .iter()
                .map(|n| vec![("__name__", n.as_str())])
                .collect(),
            slug,
            false,
        )
    });
    scan(
        data_dir,
        from_ns,
        through_ns,
        None,
        filter.as_ref(),
        None,
        None,
    )
    .expect("no admission without plan")
    .0
}

/// Admission and execution share the same authenticated manifest, including on retries.
pub fn metric_snapshot(
    data_dir: &Path,
    plan: &Checked,
    grid: Grid,
    pace: &Pacer,
    explain: bool,
) -> Result<(Snapshot, Option<Cost>), Error> {
    snapshot(data_dir, plan, grid, pace, explain, None)
}
/// As [`metric_snapshot`], but the samples come apart from the snapshot and
/// by series.
pub fn metric_series(
    data_dir: &Path,
    plan: &Checked,
    grid: Grid,
    pace: &Pacer,
    explain: bool,
) -> Result<(Snapshot, Vec<SeriesData>, Option<Cost>), Error> {
    let mut segments = Segments::default();
    let (view, cost) = snapshot(data_dir, plan, grid, pace, explain, Some(&mut segments))?;
    Ok((view, segments.series(), cost))
}
fn snapshot(
    data_dir: &Path,
    plan: &Checked,
    grid: Grid,
    pace: &Pacer,
    explain: bool,
    segments: Option<&mut Segments>,
) -> Result<(Snapshot, Option<Cost>), Error> {
    plan.admit(grid, Bounds::default(), pace.limits.max_memory_bytes)?;
    let mut filter = Filter::new(plan.equalities(), None, true);
    filter.memory = pace
        .limits
        .max_memory_bytes
        .min(usize::try_from(plan.plan.limits.max_intermediate_bytes).unwrap_or(usize::MAX));
    let before = IO_BYTES.get();
    let (snapshot, mut cost) = scan(
        data_dir,
        grid.from_ms.saturating_sub(plan.lookbehind()) * 1_000_000,
        grid.to_ms * 1_000_000,
        Some((plan, grid, pace, explain)),
        Some(&filter),
        None,
        segments,
    )?;
    if let Some(c) = &mut cost {
        c.bytes_read = IO_BYTES.get() - before;
    }
    Ok((snapshot, cost))
}
/// Fold a diagnostic window without materializing its observations. The
/// callback's state is provisional until the entire scan succeeds. Discard
/// it on None and use the sorted snapshot path for late or overlapping rows.
pub fn visit_diagnostic(
    data_dir: &Path,
    plan: &Checked,
    grid: Grid,
    pace: &Pacer,
    evidence_only: bool,
    mut visit: impl FnMut(Sample, usize) -> bool,
) -> Result<Option<Snapshot>, Error> {
    let mut filter = Filter::new(plan.equalities(), None, true);
    filter.memory = pace
        .limits
        .max_memory_bytes
        .min(plan.plan.limits.max_intermediate_bytes as usize);
    filter.evidence_only = evidence_only;
    plan.admit(grid, Bounds::default(), filter.memory)?;
    match scan(
        data_dir,
        grid.from_ms * 1_000_000,
        grid.to_ms * 1_000_000,
        Some((plan, grid, pace, false)),
        Some(&filter),
        Some(&mut visit),
        None,
    ) {
        Ok((view, _)) => Ok(Some(view)),
        Err(e) if e.code == "METRIC_REORDER" => Ok(None),
        Err(e) => Err(e),
    }
}

// CLB2 streams excluded rows without retaining them. The initial
// whole-frame admission checks scan, byte and execution limits. If only
// intermediate memory fails, find the maximum materialized row count
// before reading payloads. Keep the full compressed and decoded charges.
struct WindowBudget {
    scan: Bounds,
    /// As `scan`, but without what is not kept in memory.
    held: Bounds,
    limit: u64,
    live: u64,
    rejected: Error,
}
impl WindowBudget {
    fn reserve(
        plan: &Checked,
        grid: Grid,
        scan: Bounds,
        live: Bounds,
        memory: usize,
        rejected: Error,
    ) -> Result<(Self, Cost), Error> {
        let held = Bounds {
            decoded_bytes: live.decoded_bytes,
            workspace_bytes: live.workspace_bytes,
            ..scan
        };
        let admit = |samples| plan.admit(grid, Bounds { samples, ..held }, memory);
        let Ok(mut cost) = admit(live.samples) else {
            return Err(rejected);
        };
        let (mut lo, mut hi) = (live.samples, scan.samples);
        while hi - lo > 1 {
            let mid = lo + (hi - lo) / 2;
            if let Ok(next) = admit(mid) {
                cost = next;
                lo = mid;
            } else {
                hi = mid;
            }
        }
        cost.bounds = scan;
        Ok((
            Self {
                scan,
                held,
                limit: lo,
                live: live.samples,
                rejected,
            },
            cost,
        ))
    }
    fn settle(&self, plan: &Checked, grid: Grid, memory: usize) -> Result<Cost, Error> {
        let samples = self.live;
        let mut actual = plan.admit(
            grid,
            Bounds {
                samples,
                ..self.held
            },
            memory,
        )?;
        actual.bounds = self.scan;
        Ok(actual)
    }
}
fn scan(
    data_dir: &Path,
    from_ns: u64,
    through_ns: u64,
    query: Option<(&Checked, Grid, &Pacer, bool)>,
    filter: Option<&Filter>,
    mut visit: Option<&mut dyn FnMut(Sample, usize) -> bool>,
    mut segments: Option<&mut Segments>,
) -> Result<(Snapshot, Option<Cost>), Error> {
    let mut cost = None;
    let root = data_dir.join(ROOT);
    let mut answer = Snapshot {
        records: vec![],
        coverage: Coverage::Unavailable,
        reasons: vec!["no valid raw manifest".into()],
        sources_tried: vec![ROOT.into()],
        cutover_ns: None,
        synced_through: None,
        losses: vec![],
    };
    for attempt in 0..3 {
        let Ok(mut m) = Manifest::load(&root) else {
            continue;
        };
        if let Some(s) = &mut segments {
            s.clear();
        }
        let mut view = Snapshot {
            records: vec![],
            coverage: Coverage::Complete,
            reasons: vec![],
            sources_tried: vec![ROOT.into()],
            cutover_ns: Some(m.cutover_ns),
            synced_through: (m.high > 0).then(|| m.position()),
            losses: vec![],
        };
        m.frames.sort_unstable_by_key(|f| f.first);
        let Some(mut read_plan) = read_plan::Plan::prepare(
            &root,
            &m.frames,
            from_ns,
            through_ns,
            query.map(|(_, _, p, _)| p),
            filter,
            query.map(|(c, ..)| c.plan.limits.max_selected_series),
        ) else {
            view.gap(EXHAUSTED);
            return Ok((view, None));
        };
        if let Some((plan, _, pace, _)) = query {
            // Narrow candidate WAL frames by time range (including lookbehind) and exact
            // label selectors before checking scan bounds, including in visit_diagnostic.
            read_plan.select_wal(
                &m.frames,
                (from_ns, through_ns),
                filter,
                pace.limits.max_threads,
            );
            if visit.is_none() {
                plan.check_scan(read_plan.scan_bounds())?;
            }
        }
        let read_plan::Plan {
            mut reads,
            duplicates,
            union,
            mut series,
            mut evidence,
            workspace_bytes,
            mut identities,
        } = read_plan;
        let overlap = !duplicates.is_empty();
        let mut damaged = reads.iter().any(|r| r.broken);
        let mut wal2_rows: Vec<Record> = Vec::new();
        let mut wal2_bounds = Bounds::default();
        let mut wal2_torn_tail = false;
        let mut wal2_last_seq = 0u64;
        let mut wal2_valid_end = 0u64;
        if let Some(active) = &m.active_wal {
            let wal_path = root.join(active.name());
            let _wal_pin = Pin::new(&wal_path);
            let mut scan_budget = query.map(|(plan, _, pace, _)| {
                let mem_lim = pace
                    .limits
                    .max_memory_bytes
                    .min(plan.plan.limits.max_intermediate_bytes as usize);
                let lim = (mem_lim as u64 / SAMPLE_BYTES).max(1);
                wal2::ScanBudget::new(Some(pace), Some(lim), Some(mem_lim))
            });
            let scanned = secure::open_regular_file_read(&wal_path).and_then(|file| {
                wal2::scan(
                    &file,
                    active.file,
                    active.header_epoch(&m.epoch),
                    active.base_sequence,
                    Some((from_ns, through_ns)),
                    filter,
                    Some(&identities),
                    scan_budget.as_mut(),
                )
            });
            if let Ok(scanned) = scanned {
                if scanned.exhausted {
                    view.gap(EXHAUSTED);
                    return Ok((view, cost));
                }
                if scanned.saw_torn_tail {
                    wal2_torn_tail = true;
                    damaged = true;
                    view.gap(writer::POWER_LOSS_GAP);
                    if query.is_some() {
                        view.losses.push(Loss {
                            source: "*".into(),
                            cause: writer::POWER_LOSS_GAP.into(),
                            from_ns: m.cutover_ns.min(through_ns),
                            through_ns,
                            count: 0,
                        });
                    }
                }
                for s in scanned.selected_series {
                    if let Ok(text) = serde_json::to_vec(s.as_ref()) {
                        let fp = fold::fingerprint(&text);
                        if let std::collections::hash_map::Entry::Vacant(new) = identities.entry(fp)
                        {
                            new.insert(Arc::clone(&s));
                            series = series.saturating_add(1);
                            evidence = evidence.saturating_add(u64::from(
                                filter.is_some_and(|f| f.only_evidence(&s)),
                            ));
                        }
                    }
                }
                for l in scanned.losses {
                    if l.from_ns <= through_ns && l.through_ns >= from_ns {
                        view.gap(&l.cause);
                        writer::coalesce_loss(&mut view.losses, l);
                    }
                }
                wal2_bounds.samples = scanned.rows.len() as u64;
                wal2_bounds.decoded_bytes = scanned.selected_payload_bytes;
                wal2_bounds.frame_bytes = scanned.valid_end;
                wal2_last_seq = scanned.last_seq;
                wal2_valid_end = scanned.valid_end;
                wal2_rows = scanned.rows;
            } else {
                // Concurrent seal/reclaim can retire `wal2-<file>`; retry CURRENT.
                view.gap("missing or damaged raw frame");
                if query.is_some() {
                    view.losses.push(Loss {
                        source: "*".into(),
                        cause: "missing or damaged raw frame".into(),
                        from_ns: m.cutover_ns.min(through_ns),
                        through_ns,
                        count: 0,
                    });
                }
                damaged = true;
            }
        }
        let visible_high = m.high.max(wal2_last_seq);
        // Never infer WAL2 durability from absence of `WAL2_ACTIVE`: require a
        // verified CRC32C `WAL2_SYNCED` proof matching `(m.epoch, active.file)`
        // written strictly after `fdatasync` succeeded. If a valid proof exceeds
        // the scanned valid prefix (e.g. a synced frame was cleanly truncated or
        // zeroed), surface explicit damage instead of returning complete.
        let active_proof = m
            .active_wal
            .as_ref()
            .filter(|active| active.epoch.is_none())
            .and_then(|active| {
                wal2::read_sync_proof(&root, &m.epoch, active.file)
                    .map(|(ph, po)| (active.base_sequence, ph, po))
            });
        // A crash can leave a manifest that is ahead of the proof.
        let manifest_high = m
            .active_wal
            .as_ref()
            .filter(|active| active.epoch.is_none())
            .and_then(|active| m.synced_high.filter(|high| *high >= active.base_sequence));
        let lost_proof_synced = !damaged
            && (manifest_high.is_some_and(|high| wal2_last_seq < high)
                || active_proof.is_some_and(|(base, ph, po)| {
                    (ph >= base && wal2_last_seq < ph) || wal2_valid_end < po
                }));
        if lost_proof_synced {
            wal2_torn_tail = true;
            damaged = true;
            view.gap(writer::POWER_LOSS_GAP);
            if query.is_some() {
                view.losses.push(Loss {
                    source: "*".into(),
                    cause: writer::POWER_LOSS_GAP.into(),
                    from_ns: m.cutover_ns.min(through_ns),
                    through_ns,
                    count: 0,
                });
            }
        }
        let proof_high = if damaged {
            0
        } else {
            active_proof.map_or(0, |(_, sh, _)| sh)
        };
        let durable = m
            .synced_high
            .unwrap_or(m.high)
            .max(proof_high)
            .min(visible_high);
        if durable > 0 {
            view.synced_through = Some(Position {
                epoch: m.epoch.clone(),
                sequence: durable,
            });
        }
        if wal2_torn_tail && attempt < 2 {
            // Retry snapshot discovery in case a concurrent writer was mid-append;
            // on final attempt proceed so valid prefix + partial coverage + gap are returned.
            continue;
        }
        if Some(union) != m.retained().map(u128::from) {
            view.gap("missing raw sequences");
            damaged = true;
        }
        let reorder =
            || vela_compute::metric::error("METRIC_REORDER", [0, 0], "use sorted snapshot");
        if visit.is_some() && (overlap || damaged) {
            return Err(reorder());
        }
        let mut available = 0;
        let mut window = None;
        let partial = |f: &Frame| f.is_columnar();
        if let Some((plan, grid, pace, _)) = query {
            if visit.is_none() && wal2_bounds.samples > 0 {
                plan.check_scan(wal2_bounds)?;
            }
            let mut b = Bounds {
                series,
                evidence,
                workspace_bytes,
                ..Bounds::default()
            };
            let memory = pace
                .limits
                .max_memory_bytes
                .min(plan.plan.limits.max_intermediate_bytes as usize);
            if visit.is_some() {
                // A diagnostic scan admits one frame at a time. Keep the
                // shared directory and series budget across the entire fold.
                let mut decoder = 0;
                for (read, f) in reads.iter().zip(&m.frames) {
                    let r = read.bounds;
                    plan.check_scan(r)?;
                    if f.is_columnar() {
                        decoder = decoder.max(r.workspace_bytes);
                    } else {
                        b.samples = b.samples.max(r.samples);
                        b.decoded_bytes = b.decoded_bytes.max(r.decoded_bytes);
                        b.frame_bytes = b.frame_bytes.max(r.frame_bytes);
                    }
                }
                if wal2_bounds.samples > 0 {
                    plan.check_scan(wal2_bounds)?;
                    b.samples = b.samples.max(wal2_bounds.samples);
                    b.decoded_bytes = b.decoded_bytes.max(wal2_bounds.decoded_bytes);
                    b.frame_bytes = b.frame_bytes.max(wal2_bounds.frame_bytes);
                }
                b.workspace_bytes = b.workspace_bytes.saturating_add(decoder);
                let charge = plan.admit(grid, b, memory)?;
                // The fold stores summaries in place of evaluation/output vectors.
                available = memory.saturating_sub(b.input_bytes() as usize);
                cost = Some(charge);
            } else {
                // Groups of blocks are decoded one at a time by each thread.
                let mut live = Bounds::default();
                b.samples = b.samples.saturating_add(wal2_bounds.samples);
                b.decoded_bytes = b.decoded_bytes.saturating_add(wal2_bounds.decoded_bytes);
                b.frame_bytes = b.frame_bytes.max(wal2_bounds.frame_bytes);
                live.samples = live.samples.saturating_add(wal2_bounds.samples);
                live.decoded_bytes = live.decoded_bytes.saturating_add(wal2_bounds.decoded_bytes);
                for (lo, hi) in read_plan::batches(&duplicates) {
                    for (f, read) in m.frames.iter().zip(&reads) {
                        if !read.in_batch(f, lo, hi) {
                            continue;
                        }
                        b.samples = b.samples.saturating_add(read.bounds.samples);
                        b.decoded_bytes = b.decoded_bytes.saturating_add(read.bounds.decoded_bytes);
                        b.frame_bytes = b.frame_bytes.max(read.bounds.frame_bytes);
                        if partial(f) {
                            live.workspace_bytes =
                                live.workspace_bytes.max(read.bounds.workspace_bytes);
                        } else {
                            live.samples = live.samples.saturating_add(read.bounds.samples);
                            live.decoded_bytes =
                                live.decoded_bytes.saturating_add(read.bounds.decoded_bytes);
                        }
                    }
                    // Reject a large repeated range as soon as a pass exceeds the limits.
                    if hi != u64::MAX {
                        plan.admit(grid, b, memory)?;
                    }
                }
                cost = Some(match plan.admit(grid, b, memory) {
                    Ok(cost) => cost,
                    Err(e)
                        if matches!(e.code, "max_intermediate_bytes" | "max_window_samples")
                            && !overlap
                            && live.samples < b.samples =>
                    {
                        live.workspace_bytes = live
                            .workspace_bytes
                            .saturating_mul(segments::threads(&pace.limits) as u64)
                            .saturating_add(b.workspace_bytes);
                        let (budget, cost) = WindowBudget::reserve(plan, grid, b, live, memory, e)?;
                        window = Some(budget);
                        cost
                    }
                    Err(e) => return Err(e),
                });
            }
        }
        if from_ns < m.cutover_ns {
            view.gap("raw history before cutover unavailable");
        }
        if m.pruned_through.is_some_and(|t| from_ns <= t) {
            view.gap("raw history pruned");
            if query.is_some() {
                view.losses.push(Loss {
                    source: "*".into(),
                    cause: "raw history pruned".into(),
                    from_ns: 0,
                    through_ns: m.pruned_through.unwrap(),
                    count: m.pruned,
                });
            }
        }
        for l in &m.losses {
            if l.from_ns <= through_ns && l.through_ns >= from_ns {
                view.gap(&l.cause);
                writer::coalesce_loss(&mut view.losses, l.clone());
            }
        }
        let explain = query.is_some_and(|(_, _, _, explain)| explain);
        if explain && window.is_none() && !damaged && !overlap {
            return Ok((view, cost));
        }
        let mut retained = 0u128;
        if let (Some(segments), Some((plan, grid, pace, _)), false) =
            (&mut segments, query, overlap)
        {
            let limit = window.as_ref().map_or_else(
                || pace.limits.max_memory_bytes as u64 / SAMPLE_BYTES,
                |budget| budget.limit,
            );
            let live = AtomicU64::new(wal2_rows.iter().map(segments::weight).sum());
            let units = reads
                .iter_mut()
                .map(std::mem::take)
                .zip(&m.frames)
                .collect();
            let mut exhausted = false;
            let scope = (from_ns, through_ns);
            segments::read(units, scope, filter, pace, (&live, limit), |frame, unit| {
                let Some(unit) = unit else {
                    exhausted = true;
                    return ControlFlow::Break(());
                };
                if let Ok(rows) = unit {
                    retained += u128::from(frame.count);
                    segments.add(rows);
                } else {
                    damaged = true;
                    view.damage(frame, true);
                }
                ControlFlow::Continue(())
            });
            // Append WAL2 rows AFTER immutable frame parts so newer WAL2 records win
            // timestamp ties over older sealed blocks (matching post-seal semantics).
            if !explain && !wal2_rows.is_empty() {
                segments.add_rows(std::mem::take(&mut wal2_rows));
            }
            if let Some(mut budget) = window {
                budget.live = live.into_inner();
                if budget.live > budget.limit {
                    return Err(budget.rejected);
                }
                cost = Some(budget.settle(plan, grid, pace.limits.max_memory_bytes)?);
            }
            if explain {
                segments.clear();
            }
            if exhausted {
                view.gap(EXHAUSTED);
                return Ok((view, cost));
            }
            if Some(retained) != m.retained().map(u128::from) {
                view.gap("missing raw sequences");
                damaged = true;
            }
            if !damaged {
                return Ok((view, cost));
            }
            view.synced_through = None;
            answer = view;
            continue;
        }
        for (lo, hi) in read_plan::batches(&duplicates) {
            let mut seen = BTreeMap::new();
            let mut conflicts = BTreeSet::new();
            for (read, f) in reads.iter_mut().zip(&m.frames) {
                if !read.in_batch(f, lo, hi) {
                    continue;
                }
                if !read.broken && read.bounds.samples == 0 {
                    retained += u128::from(f.count);
                    continue;
                }
                if query
                    .is_some_and(|(_, _, pace, _)| !pace.batch(read.bounds.frame_bytes as usize))
                {
                    view.records.retain(|r| !conflicts.contains(&r.sequence));
                    view.gap(EXHAUSTED);
                    return Ok((view, cost));
                }
                let read_start = IO_BYTES.get();
                let start = view.records.len();
                let before = retained;
                retained += u128::from(f.count - read.bounds.samples);
                let mut ordered = true;
                let result = (|| -> io::Result<()> {
                    let chunks = read.chunks(f, from_ns, through_ns)?;
                    for row in chunks.flat_map(read_plan::each) {
                        let row = row?;
                        let repeated = duplicates
                            .range(..=row.sequence)
                            .next_back()
                            .is_some_and(|(_, end)| row.sequence <= *end);
                        if (repeated && !(lo..=hi).contains(&row.sequence)) || (!repeated && lo > 1)
                        {
                            continue;
                        }
                        if let Some(old) = seen.get(&row.sequence) {
                            if *old != row.fingerprint()? {
                                damaged = true;
                                conflicts.insert(row.sequence);
                                view.gap("conflicting raw sequence");
                            }
                            continue;
                        }
                        retained += 1;
                        if repeated {
                            seen.insert(row.sequence, row.fingerprint()?);
                        }
                        if (from_ns..=through_ns).contains(&row.sample.event_ns)
                            && filter.is_none_or(|h| h.matches(&row.sample.series))
                        {
                            if let Some(budget) = &mut window
                                && partial(f)
                            {
                                budget.live += segments::weight(&row);
                                if budget.live > budget.limit {
                                    return Ok(());
                                }
                            }
                            if let Some(fold) = &mut visit {
                                if !fold(row.sample, available) {
                                    ordered = false;
                                    return Ok(());
                                }
                            } else if !explain {
                                view.records.push(row);
                            }
                        }
                    }
                    Ok(())
                })();
                if !ordered || (result.is_err() && visit.is_some()) {
                    return Err(reorder());
                }
                let extra = (IO_BYTES.get() - read_start).saturating_sub(read.bounds.frame_bytes);
                if query.is_some_and(|(_, _, p, _)| !p.batch(extra as usize)) {
                    view.records.truncate(start);
                    view.records.retain(|r| !conflicts.contains(&r.sequence));
                    view.gap(EXHAUSTED);
                    return Ok((view, cost));
                }
                if window
                    .as_ref()
                    .is_some_and(|budget| budget.live > budget.limit)
                {
                    return Err(window.unwrap().rejected);
                }
                if result.is_err() {
                    view.records.truncate(start);
                    retained = before;
                    damaged = true;
                    view.damage(f, query.is_some());
                }
            }
            if !conflicts.is_empty() {
                view.records.retain(|r| !conflicts.contains(&r.sequence));
            }
        }
        if Some(retained) != m.retained().map(u128::from) {
            view.gap("missing raw sequences");
            damaged = true;
        }
        if let (Some(budget), Some((plan, grid, pace, _))) = (window, query) {
            cost = Some(budget.settle(plan, grid, pace.limits.max_memory_bytes)?);
        }

        if !explain && !wal2_rows.is_empty() {
            if let Some(fold) = &mut visit {
                for row in std::mem::take(&mut wal2_rows) {
                    if !fold(row.sample, available) {
                        return Err(reorder());
                    }
                }
            } else {
                view.records.append(&mut wal2_rows);
            }
        }
        if let Some(segments) = &mut segments {
            segments.add_rows(std::mem::take(&mut view.records));
        } else {
            view.records.sort_unstable_by_key(Record::key);
        }
        if !damaged {
            return Ok((view, cost));
        }
        view.synced_through = None;
        answer = view;
    }
    Ok((answer, cost))
}

#[cfg(test)]
mod tests;
