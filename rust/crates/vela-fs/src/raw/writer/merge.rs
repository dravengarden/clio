//! One publication per slice. Extra passes are unpublished CLB2 runs.
use super::{Budget, Frame, Manifest, Record, Writer, boundary, fs, invalid, io};
use crate::raw::block;
use std::{
    cmp::Reverse,
    collections::{BTreeMap, BinaryHeap, HashMap, hash_map::Entry},
    path::PathBuf,
    sync::Arc,
    task::{Context, Poll, Waker},
};
use vela_core::raw::Series;

pub(super) const DAY: u64 = 86_400_000_000_000;
const FAN_IN: usize = 4;
/// All seals of a window and its existing block, if there is the memory.
const MAX_FAN_IN: usize = 9;
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct Job {
    start: u64,
    end: u64,
    level: u8,
}
impl Job {
    fn new(t: u64, width: u64, level: u8) -> Self {
        let start = t / width * width;
        Self {
            start,
            end: start.saturating_add(width - 1),
            level,
        }
    }
    fn includes(self, f: &Frame) -> bool {
        f.block
            && f.min_ns <= self.end
            && f.max_ns >= self.start
            && match self.level {
                1 => f.level.unwrap_or(0) <= 1,
                _ => f.level.is_some_and(|l| l >= 1),
            }
    }
}
impl Manifest {
    pub(super) fn job(&self, now: u64, late: u64, quiet: impl Fn(u64) -> bool) -> Option<Job> {
        let mut seals = BTreeMap::new();
        let mut day = None;
        for f in self.frames.iter().filter(|f| f.block) {
            match f.level.unwrap_or(0) {
                0 => {
                    let seal = seals
                        .entry(f.min_ns / self.width_ns)
                        .or_insert((0usize, u64::MAX));
                    seal.0 += 1;
                    seal.1 = seal.1.min(f.min_ns);
                }
                1 => {
                    day = Some(day.map_or(f.min_ns, |t: u64| t.min(f.min_ns)));
                }
                _ => {}
            }
        }
        let closed = |t| Job::new(t, DAY, 2).end < now.saturating_sub(late);
        let daily = day
            .filter(|&t| closed(t))
            .map(|t| Job::new(t, DAY, 2))
            .filter(|d| (d.start / self.width_ns..=d.end / self.width_ns).all(&quiet));
        for (part, (n, min)) in seals {
            let quiet = quiet(part);
            let part = Job::new(part * self.width_ns, self.width_ns, 1);
            if let Some(d) = daily
                && d.end < part.start
            {
                return Some(d);
            }
            if n >= 8 || quiet && (part.end < now || closed(min)) {
                return Some(part);
            }
        }
        daily
    }
}

/// What [`Writer::force_compact`] did.
#[derive(Debug, Default, serde::Serialize)]
pub struct Compaction {
    /// Windows and days that were merged.
    pub merged: usize,
    /// Sealed blocks that still wait for a merge.
    pub waiting: usize,
    pub bytes_before: u64,
    pub bytes_after: u64,
    /// Why it ended before all was merged. Nothing was removed for it.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub deferred: Option<String>,
}

type Key = (Arc<str>, Arc<str>, Arc<[u8]>);
fn key(r: &Record) -> io::Result<Key> {
    let s = &r.sample.series;
    Ok((
        s.name.clone(),
        s.service.clone(),
        serde_json::to_vec(s)?.into(),
    ))
}
/// By series, time and sequence. Equal series share one copy afterwards, which
/// the block writer then encodes once.
pub(super) fn sort_records(rows: Vec<Record>) -> io::Result<Vec<Record>> {
    sort(rows)
}
fn sort(mut rows: Vec<Record>) -> io::Result<Vec<Record>> {
    let mut places = HashMap::<*const Series, usize>::new();
    let mut keys = vec![];
    for r in &rows {
        if let Entry::Vacant(e) = places.entry(Arc::as_ptr(&r.sample.series)) {
            e.insert(keys.len());
            keys.push((key(r)?, keys.len(), r.sample.series.clone()));
        }
    }
    keys.sort_unstable_by(|a, b| (&a.0, a.1).cmp(&(&b.0, b.1)));
    let mut ranks = vec![0; keys.len()];
    let mut shared: Vec<&Arc<Series>> = vec![];
    for (i, (key, place, series)) in keys.iter().enumerate() {
        if i == 0 || keys[i - 1].0 != *key {
            shared.push(series);
        }
        ranks[*place] = shared.len() - 1;
    }
    let mut ranked: Vec<_> = rows
        .drain(..)
        .map(|r| (ranks[places[&Arc::as_ptr(&r.sample.series)]], r))
        .collect();
    ranked.sort_unstable_by_key(|(rank, r)| (*rank, r.key()));
    rows.extend(ranked.into_iter().map(|(rank, mut r)| {
        r.sample.series = Arc::clone(shared[rank]);
        r
    }));
    Ok(rows)
}
type HeapEntry = Reverse<(Key, (u64, u64), usize)>;
enum Input {
    Legacy(std::vec::IntoIter<Record>),
    Binary(Box<block::Cursor>),
}
impl Input {
    async fn read(&mut self, allowance: &block::Allowance) -> io::Result<Option<Record>> {
        match self {
            Self::Legacy(rows) => Ok(rows.next()),
            Self::Binary(cursor) => cursor.read_row(allowance).await,
        }
    }
}
#[derive(Default)]
struct Merge {
    inputs: Vec<Input>,
    heads: Vec<Option<Record>>,
    heap: BinaryHeap<HeapEntry>,
}
impl Merge {
    async fn push(&mut self, rows: Input, allowance: &block::Allowance) -> io::Result<()> {
        let i = self.inputs.len();
        self.inputs.push(rows);
        self.heads.push(None);
        if let Some(r) = self.inputs[i].read(allowance).await? {
            self.heap.push(Reverse((key(&r)?, r.key(), i)));
            self.heads[i] = Some(r);
        }
        Ok(())
    }
    async fn pop(&mut self, allowance: &block::Allowance) -> io::Result<Option<Record>> {
        let Some(Reverse((mut series, _, i))) = self.heap.pop() else {
            return Ok(None);
        };
        let head = self.heads[i].take().ok_or_else(invalid)?;
        if let Some(r) = self.inputs[i].read(allowance).await? {
            if !Arc::ptr_eq(&head.sample.series, &r.sample.series) {
                series = key(&r)?;
            }
            self.heap.push(Reverse((series, r.key(), i)));
            self.heads[i] = Some(r);
        }
        Ok(Some(head))
    }
}
impl block::Rows for Merge {
    async fn read_row(&mut self, allowance: &block::Allowance) -> io::Result<Option<Record>> {
        let Some(head) = self.pop(allowance).await? else {
            return Ok(None);
        };
        while self
            .heap
            .peek()
            .is_some_and(|Reverse((_, k, _))| *k == head.key())
        {
            let copy = self.pop(allowance).await?.ok_or_else(invalid)?;
            if copy.fingerprint()? != head.fingerprint()? {
                return Err(invalid());
            }
        }
        Ok(Some(head))
    }
}

// High file ordinals are disjoint from concurrent seals in the same
// generation. Intermediate runs never enter a published manifest.
pub(super) const FIRST_RUN: u64 = 1 << 63;
struct Stage {
    root: PathBuf,
    access: super::EvidenceAccess,
    generation: u64,
    serial: u64,
    width: u64,
    memory: usize,
    catalog: usize,
    slice: block::Slice,
}
impl Stage {
    async fn write(&mut self, rows: impl block::Rows, level: u8) -> io::Result<Frame> {
        self.serial += 1;
        block::stream(
            &self.root,
            self.access,
            self.generation,
            self.serial,
            level,
            &self.slice,
            rows,
        )
        .await?
        .ok_or_else(invalid)
    }
    fn estimate(&self, inputs: &[Frame]) -> usize {
        // Account for legacy whole-frame decoders separately. CLB2
        // cursors retain a group, a footer decoder and sequence pages.
        inputs
            .iter()
            .map(|f| {
                if f.format == 1 {
                    f.decoded.saturating_mul(4)
                } else {
                    let pages = (f.last / 4096 - f.first / 4096 + 1).min(8192).min(f.count);
                    (2 << 20) + pages as usize * 640
                }
            })
            .fold(self.catalog.saturating_add(6 << 20), usize::saturating_add)
    }
    async fn merge(&mut self, inputs: &[Frame], job: Job) -> io::Result<Frame> {
        if self.estimate(inputs) > self.memory {
            return Err(io::Error::new(
                io::ErrorKind::OutOfMemory,
                "raw merge workspace limit",
            ));
        }
        self.slice.range = job.start..=job.end;
        let mut merge = Merge::default();
        for f in inputs {
            let rows = if f.format == 1 {
                Input::Legacy(sort(f.read(&self.root)?)?.into_iter())
            } else {
                let file = super::secure::open_regular_file_read(&self.root.join(f.name()))?;
                Input::Binary(Box::new(block::Cursor::open(file, f)?))
            };
            merge.push(rows, &self.slice.allowance).await?;
        }
        let output = self.write(merge, job.level).await?;
        for f in inputs.iter().filter(|f| f.generation == self.generation) {
            fs::remove_file(self.root.join(f.name()))?;
        }
        Ok(output)
    }
    async fn promote(mut self, job: Job, mut inputs: Vec<Frame>) -> io::Result<Vec<Frame>> {
        let mut outputs = Vec::new();
        for f in &inputs {
            // The oldest eligible window cannot have a prefix. Preserve its suffix
            // at the original level, including legacy data crossing many windows.
            if f.min_ns < job.start {
                return Err(invalid());
            }
            if f.max_ns > job.end && f.format == 1 {
                // Legacy files may span more than two width partitions.
                let mut suffixes = BTreeMap::<u64, Vec<Record>>::new();
                for r in f.read(&self.root)? {
                    if r.sample.event_ns > job.end {
                        suffixes
                            .entry(r.sample.event_ns / self.width)
                            .or_default()
                            .push(r);
                    }
                }
                for rows in suffixes.into_values() {
                    self.slice.range = 0..=u64::MAX;
                    let suffix = self.write(sort(rows)?.into_iter().map(Ok), 0).await?;
                    outputs.push(suffix);
                }
            } else if f.max_ns > job.end {
                let suffix = Job {
                    start: job.end + 1,
                    end: u64::MAX,
                    level: f.level.unwrap_or(0),
                };
                let remainder = self.merge(std::slice::from_ref(f), suffix).await?;
                outputs.push(remainder);
            }
        }
        while inputs.len() > FAN_IN
            && (inputs.len() > MAX_FAN_IN || self.estimate(&inputs) > self.memory)
        {
            let mut runs = vec![];
            for batch in inputs.chunks(FAN_IN) {
                if batch.len() == 1 {
                    runs.push(batch[0].clone());
                } else {
                    runs.push(self.merge(batch, job).await?);
                }
            }
            inputs = runs;
        }
        let f = self.merge(&inputs, job).await?;
        outputs.push(f);
        Ok(outputs)
    }
}

type Work = std::pin::Pin<Box<dyn Future<Output = io::Result<Vec<Frame>>> + Send>>;
#[derive(Debug)]
pub struct Deferral {
    pub level: u8,
    pub start_ns: u64,
    pub through_ns: u64,
    pub reason: io::ErrorKind,
    pub retry_after_ns: u64,
    space: u64,
    memory: usize,
}

pub(super) struct Promotion {
    job: Job,
    generation: u64,
    inputs: Vec<Frame>,
    slice: Arc<block::Allowance>,
    work: std::panic::AssertUnwindSafe<Work>,
}
impl Promotion {
    fn new(owner: &Writer, job: Job) -> io::Result<Self> {
        let generation = owner.m.generation.checked_add(1).ok_or_else(invalid)?;
        let inputs: Vec<_> = owner
            .m
            .frames
            .iter()
            .filter(|f| job.includes(f))
            .cloned()
            .collect();
        let slice = Arc::new(block::Allowance::default());
        let stage = Stage {
            root: owner.root.clone(),
            access: owner.access,
            generation,
            serial: FIRST_RUN,
            width: owner.m.width_ns,
            memory: owner.limits.resident_bytes,
            catalog: owner.catalog.bytes(),
            slice: block::Slice::new(slice.clone()),
        };
        // The future owns only unpublished files. Unwinding drops the
        // staging state, leaving the owner to reload CURRENT as usual.
        let work: Work = Box::pin(stage.promote(job, inputs.clone()));
        Ok(Self {
            job,
            generation,
            inputs,
            slice,
            work: std::panic::AssertUnwindSafe(work),
        })
    }
    pub(super) fn owns(&self, name: &str) -> bool {
        if [".block-", ".sequence.", ".dictionary.", ".posting."]
            .iter()
            .any(|stem| name.starts_with(stem))
            && name.strip_suffix(".tmp").is_some()
        {
            return true;
        }
        name.strip_prefix("block-")
            .and_then(|s| s.split_once('-'))
            .is_some_and(|(gen_id, file)| {
                gen_id.parse::<u64>() == Ok(self.generation)
                    && file.parse::<u64>().is_ok_and(|n| n > FIRST_RUN)
            })
    }
}
impl Writer {
    pub(super) fn job(&self, now: u64) -> Option<Job> {
        self.m
            .job(now, self.limits.late_window_ms * 1_000_000, |part| {
                self.quiet(part, now)
            })
    }
    fn waiting(&self) -> impl Iterator<Item = &Frame> {
        let blocks = self.m.frames.iter().filter(|f| f.block);
        blocks.filter(|f| f.level.unwrap_or(0) == 0)
    }
    /// Seal what is pending, and merge every sealed block into its window, even
    /// if that is still open or has no other block, and closed days as usual.
    /// Removes no observation: it stops if there is no space.
    pub fn force_compact(&mut self, b: Budget) -> io::Result<Compaction> {
        if self.needs_reload {
            self.reload(b.now_ns)?;
        }
        let mut out = Compaction {
            bytes_before: self.bytes()?,
            ..Compaction::default()
        };
        // Retention is for the owner that runs all the time.
        let b = Budget { cutoff_ns: 0, ..b };
        let reserved = b.cap.div_ceil(16).min(2 << 20);
        let stage = Budget {
            peak: b.peak.min(b.cap).saturating_sub(reserved),
            ..b
        };
        let result = if self.under_pressure(b)? {
            Err(io::Error::new(
                io::ErrorKind::StorageFull,
                "the metric store is at its size limit",
            ))
        } else {
            self.merge_all(b, stage, &mut out)
        };
        match result {
            Err(e)
                if matches!(
                    e.kind(),
                    io::ErrorKind::StorageFull | io::ErrorKind::OutOfMemory
                ) =>
            {
                out.deferred = Some(e.to_string());
                if !self.needs_reload {
                    self.reclaim()?;
                }
            }
            result => result?,
        }
        out.waiting = self.waiting().count();
        out.bytes_after = self.bytes()?;
        Ok(out)
    }
    fn merge_all(&mut self, b: Budget, stage: Budget, out: &mut Compaction) -> io::Result<()> {
        if self.wal2.is_some()
            || self.m.active_wal.is_some()
            || self.m.frames.iter().any(|f| !f.block)
        {
            self.compact(b)?;
        }
        loop {
            // The oldest first, since a block can reach into later windows.
            let oldest = self.waiting().map(|f| f.min_ns).min();
            let late = self.limits.late_window_ms * 1_000_000;
            let job = oldest
                .map(|t| Job::new(t, self.m.width_ns, 1))
                .or_else(|| self.m.job(b.now_ns, late, |_| true));
            let Some(job) = job else { return Ok(()) };
            let generation = self.m.generation;
            self.deferred = None;
            self.promote(stage, job)?;
            while self.promotion.is_some() {
                self.promote(stage, job)?;
            }
            if self.needs_reload || self.m.generation == generation {
                return Err(invalid());
            }
            out.merged += 1;
        }
    }
    pub const WAL_WORKSPACE: u64 = 32 << 20;
    /// True when another bounded owner slice can advance compaction.
    #[must_use]
    pub fn pending_promotion(&self, now: u64) -> bool {
        self.promotion.is_some() || self.job(now).is_some()
    }
    #[must_use]
    pub fn workspace(&self, now: u64) -> u64 {
        let Some(job) = self.job(now) else {
            return Self::WAL_WORKSPACE;
        };
        self.m
            .frames
            .iter()
            .filter(|f| job.includes(f))
            .fold(Self::WAL_WORKSPACE, |n, f| {
                n.saturating_add((f.decoded as u64).saturating_mul(4))
            })
    }
    pub(super) fn seal(&mut self, b: Budget, over_cap: bool) -> io::Result<()> {
        let w = self;
        let mut parts = BTreeMap::<u64, Vec<Record>>::new();
        // Keep `w.wal` intact until transaction commits so a retryable failure
        // (e.g. StorageFull or injected block fault) never loses buffered WAL2 rows.
        let mut wal: Vec<Record> = Vec::new();
        if let Some(active) = w.m.active_wal.take() {
            let expected_count = w.wal2.as_ref().map_or(0, |w2| w2.count);
            let mem_matches = w.wal2.as_ref().is_some_and(|w2| {
                w2.file_id == active.file
                    && w.wal.len() as u64 == expected_count
                    && (expected_count == 0
                        || (w.wal.first().map(|r| r.sequence) == Some(w2.base_sequence)
                            && w.wal.last().map(|r| r.sequence) == Some(w2.written_high)))
            });
            if !mem_matches {
                let path = w.root.join(active.name());
                let file = super::secure::open_regular_file_read(&path)?;
                let scanned = super::wal2::scan(
                    &file,
                    active.file,
                    active.header_epoch(&w.m.epoch),
                    active.base_sequence,
                    None,
                    None,
                    None,
                    None,
                )?;
                wal = scanned.rows;
                for loss in scanned.losses {
                    w.m.loss(loss);
                }
                w.m.high = w.m.high.max(scanned.last_seq);
            } else if let Some(w2) = &w.wal2 {
                wal.clone_from(&w.wal);
                for loss in &w2.losses {
                    w.m.loss(loss.clone());
                }
                w.m.high = w.m.high.max(w2.written_high);
            }
            w.m.synced_high = Some(w.m.high);
            // Also drain any legacy format-1 WAL frames if mixed.
            for f in w.m.frames.iter().filter(|f| !f.block) {
                wal.append(&mut f.read(&w.root)?);
            }
        } else {
            let committed = || w.m.frames.iter().filter(|f| !f.block);
            let (first, last) = (committed().next(), committed().next_back());
            if w.wal.len() as u64 == committed().map(|f| f.count).sum::<u64>()
                && w.wal.first().map(|r| r.sequence) == first.map(|f| f.first)
                && w.wal.last().map(|r| r.sequence) == last.map(|f| f.last)
            {
                wal.clone_from(&w.wal);
            } else {
                for f in committed() {
                    wal.append(&mut f.read(&w.root)?);
                }
            }
        }
        for r in wal {
            parts
                .entry(r.sample.event_ns / w.m.width_ns)
                .or_default()
                .push(r);
        }
        w.m.frames.retain(|f| f.block);
        let start_file = w.max_block_file_for_gen(w.m.generation)?;
        for (i, rows) in parts.into_values().enumerate() {
            let file_num = start_file.checked_add(i as u64 + 1).ok_or_else(invalid)?;
            let f = w.seal_partition(b, file_num, sort(rows)?.into_iter().map(Ok))?;
            w.m.frames.push(f);
        }
        w.used.set(None);
        boundary("compacted")?;
        w.prune(b, over_cap)
    }

    pub(super) fn seal_partition(
        &self,
        b: Budget,
        file: u64,
        rows: impl Iterator<Item = io::Result<Record>>,
    ) -> io::Result<Frame> {
        block::write(
            &self.root,
            self.access,
            self.m.generation,
            file,
            0,
            self.space(b)?,
            rows,
        )?
        .ok_or_else(invalid)
    }

    fn space(&self, b: Budget) -> io::Result<u64> {
        Ok(b.peak
            .min(b.cap)
            .saturating_sub(self.bytes()?)
            .saturating_sub(super::encoded_len(&self.m)? as u64 + 768))
    }
    #[must_use]
    pub fn compaction_deferral(&self) -> Option<&Deferral> {
        self.deferred.as_ref()
    }

    pub(super) fn promote(&mut self, b: Budget, job: Job) -> io::Result<()> {
        let job = self.promotion.as_ref().map_or(job, |p| p.job);
        let memory = self
            .limits
            .resident_bytes
            .saturating_sub(self.catalog.bytes());
        if let Some(d) = &self.deferred
            && (d.level, d.start_ns, d.through_ns) == (job.level, job.start, job.end)
            && b.now_ns < d.retry_after_ns
            && match d.reason {
                io::ErrorKind::StorageFull => self.space(b)? <= d.space,
                io::ErrorKind::OutOfMemory => memory <= d.memory,
                _ => false,
            }
        {
            return Ok(());
        }
        self.deferred = None;
        // This writes files at any time.
        self.used.set(None);
        let result = self.advance(b, job);
        self.used.set(None);
        if let Err(e) = &result
            && !self.needs_reload
            && matches!(
                e.kind(),
                io::ErrorKind::StorageFull | io::ErrorKind::OutOfMemory
            )
        {
            self.deferred = Some(Deferral {
                level: job.level,
                start_ns: job.start,
                through_ns: job.end,
                reason: e.kind(),
                retry_after_ns: b.now_ns.saturating_add(60_000_000_000),
                space: self.space(b)?,
                memory,
            });
        }
        result
    }
    fn advance(&mut self, b: Budget, job: Job) -> io::Result<()> {
        let mut active = match self.promotion.take() {
            Some(work) => work,
            None => Promotion::new(self, job)?,
        };
        // Only the owner polls. A WAL commit can change the generation
        // between polls. Rebase on it only while all pinned inputs survive.
        if !active
            .inputs
            .iter()
            .all(|input| self.m.frames.contains(input))
        {
            drop(active);
            return self.reclaim();
        }
        active.slice.start(self.space(b)?);
        let mut cx = Context::from_waker(Waker::noop());
        let outputs = match active.work.0.as_mut().poll(&mut cx) {
            Poll::Pending => {
                self.promotion = Some(active);
                return Ok(());
            }
            Poll::Ready(Err(error)) => {
                drop(active);
                self.reclaim()?;
                return Err(error);
            }
            Poll::Ready(Ok(outputs)) => outputs,
        };
        let inputs = active.inputs;
        let result = self.transaction(b, |w| {
            w.m.frames.retain(|f| !inputs.contains(f));
            w.m.frames.extend(outputs);
            boundary("compacted")?;
            w.prune(b, false)
        });
        match result {
            Ok(()) => Ok(()),
            Err(super::WriteError::Retryable(e)) => {
                if !self.needs_reload {
                    self.reclaim()?;
                }
                Err(e)
            }
            Err(super::WriteError::Visible(e)) => Err(e),
        }
    }
}
impl Writer {
    // Overlapping legacy publications are exceptional. Validate identical
    // copies in bounded passes before reclaiming any part of their union.
    pub(super) fn unique(&self, removed: &[Frame]) -> io::Result<(u64, u64, u64)> {
        let (mut total, mut lost, mut through) = (0, 0, 0);
        let mut low = 1;
        loop {
            let mut page = BTreeMap::new();
            let mut next = None;
            for (frames, kept) in [(&self.m.frames[..], true), (removed, false)] {
                for f in frames {
                    if f.last < low || next.is_some_and(|n| f.first >= n) {
                        continue;
                    }
                    for r in f.rows(&self.root)? {
                        let row = r?;
                        if row.sequence < low || next.is_some_and(|n| row.sequence >= n) {
                            continue;
                        }
                        let fingerprint = row.fingerprint()?;
                        let entry = page.entry(row.sequence).or_insert((
                            fingerprint,
                            row.sample.event_ns,
                            kept,
                        ));
                        if entry.0 != fingerprint {
                            return Err(invalid());
                        }
                        if page.len() > 8192 {
                            next = Some(page.pop_last().unwrap().0);
                        }
                    }
                }
            }
            total += page.len() as u64;
            for (_, t, kept) in page.into_values() {
                if !kept {
                    lost += 1;
                    through = through.max(t);
                }
            }
            let Some(n) = next else { break };
            low = n;
        }
        Ok((total, lost, through))
    }
}
