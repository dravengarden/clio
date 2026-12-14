//! One publication per slice. Extra passes are unpublished CLB2 runs.
use super::{Budget, Frame, Manifest, Record, Writer, boundary, fs, invalid, io};
use crate::raw::block;
use std::{
    cmp::Reverse,
    collections::{BTreeMap, BinaryHeap},
    sync::Arc,
};

pub(super) const DAY: u64 = 86_400_000_000_000;
const FAN_IN: usize = 4;
#[derive(Clone, Copy)]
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
    pub(super) fn job(&self, now: u64, late: u64) -> Option<Job> {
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
        let daily = day.filter(|&t| closed(t)).map(|t| Job::new(t, DAY, 2));
        for (part, (n, min)) in seals {
            let part = Job::new(part * self.width_ns, self.width_ns, 1);
            if let Some(d) = daily
                && d.end < part.start
            {
                return Some(d);
            }
            if n >= 8 || part.end < now || closed(min) {
                return Some(part);
            }
        }
        daily
    }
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
fn sort(rows: Vec<Record>) -> io::Result<Vec<Record>> {
    let mut keyed = rows
        .into_iter()
        .map(|r| Ok((key(&r)?, r)))
        .collect::<io::Result<Vec<_>>>()?;
    keyed.sort_unstable_by(|a, b| (&a.0, a.1.key()).cmp(&(&b.0, b.1.key())));
    Ok(keyed.into_iter().map(|(_, r)| r).collect())
}
type HeapEntry = Reverse<(Key, (u64, u64), usize)>;
type Rows = Box<dyn Iterator<Item = io::Result<Record>>>;
#[derive(Default)]
struct Merge {
    inputs: Vec<Rows>,
    heads: Vec<Option<Record>>,
    heap: BinaryHeap<HeapEntry>,
}
impl Merge {
    fn push(&mut self, rows: Rows) -> io::Result<()> {
        let i = self.inputs.len();
        self.inputs.push(rows);
        self.heads.push(None);
        if let Some(r) = self.inputs[i].next().transpose()? {
            self.heap.push(Reverse((key(&r)?, r.key(), i)));
            self.heads[i] = Some(r);
        }
        Ok(())
    }
    fn unique_head(&mut self) -> io::Result<Option<Record>> {
        let Some(head) = self.pop()? else {
            return Ok(None);
        };
        while self
            .heap
            .peek()
            .is_some_and(|Reverse((_, k, _))| *k == head.key())
        {
            let copy = self.pop()?.ok_or_else(invalid)?;
            if copy.fingerprint()? != head.fingerprint()? {
                return Err(invalid());
            }
        }
        Ok(Some(head))
    }
    fn pop(&mut self) -> io::Result<Option<Record>> {
        let Some(Reverse((mut series, _, i))) = self.heap.pop() else {
            return Ok(None);
        };
        let head = self.heads[i].take().ok_or_else(invalid)?;
        if let Some(r) = self.inputs[i].next().transpose()? {
            if !Arc::ptr_eq(&head.sample.series, &r.sample.series) {
                series = key(&r)?;
            }
            self.heap.push(Reverse((series, r.key(), i)));
            self.heads[i] = Some(r);
        }
        Ok(Some(head))
    }
}
impl Iterator for Merge {
    type Item = io::Result<Record>;
    fn next(&mut self) -> Option<Self::Item> {
        self.unique_head().transpose()
    }
}

struct Stage<'a> {
    owner: &'a mut Writer,
    peak: u64,
    serial: u64,
}
impl Stage<'_> {
    fn write(
        &mut self,
        rows: impl Iterator<Item = io::Result<Record>>,
        level: u8,
    ) -> io::Result<Frame> {
        self.serial += 1;
        let w = &self.owner;
        let space = self
            .peak
            .saturating_sub(w.bytes()?)
            .saturating_sub(serde_json::to_vec(&w.m)?.len() as u64 + 768);
        block::write(
            &w.root,
            w.access,
            w.m.generation,
            self.serial,
            level,
            space,
            rows,
        )?
        .ok_or_else(invalid)
    }
    fn seal(&mut self) -> io::Result<()> {
        let w = &mut *self.owner;
        let mut parts = BTreeMap::<u64, Vec<Record>>::new();
        for f in w.m.frames.iter().filter(|f| !f.block) {
            for r in f.read(&w.root)? {
                parts
                    .entry(r.sample.event_ns / w.m.width_ns)
                    .or_default()
                    .push(r);
            }
        }
        w.m.frames.retain(|f| f.block);
        for rows in parts.into_values() {
            let f = self.write(sort(rows)?.into_iter().map(Ok), 0)?;
            self.owner.m.frames.push(f);
        }
        Ok(())
    }
    fn merge(&mut self, inputs: &[Frame], job: Job) -> io::Result<Frame> {
        // Account for legacy whole-frame decoders separately. CLB2
        // cursors retain a group, a footer decoder and sequence pages.
        let mut estimate = self.owner.catalog.bytes().saturating_add(6 << 20);
        for f in inputs {
            let charge = if f.format == 1 {
                f.decoded.saturating_mul(4)
            } else {
                let pages = (f.last / 4096 - f.first / 4096 + 1).min(8192).min(f.count);
                (2 << 20) + pages as usize * 640
            };
            estimate = estimate.saturating_add(charge);
        }
        if estimate > self.owner.limits.resident_bytes {
            return Err(io::Error::new(
                io::ErrorKind::OutOfMemory,
                "raw merge workspace limit",
            ));
        }
        let mut merge = Merge::default();
        for f in inputs {
            let rows: Rows = if f.format == 1 {
                Box::new(sort(f.read(&self.owner.root)?)?.into_iter().map(Ok))
            } else {
                f.rows(&self.owner.root)?
            };
            merge.push(Box::new(rows.filter(move |r| {
                r.as_ref()
                    .ok()
                    .is_none_or(|r| (job.start..=job.end).contains(&r.sample.event_ns))
            })))?;
        }
        let output = self.write(merge, job.level)?;
        for f in inputs
            .iter()
            .filter(|f| f.generation == self.owner.m.generation)
        {
            fs::remove_file(self.owner.root.join(f.name()))?;
        }
        Ok(output)
    }
    fn promote(&mut self, job: Job) -> io::Result<()> {
        let (mut inputs, rest): (Vec<_>, Vec<_>) = std::mem::take(&mut self.owner.m.frames)
            .into_iter()
            .partition(|f| job.includes(f));
        self.owner.m.frames = rest;
        for f in &inputs {
            // The oldest eligible window cannot have a prefix. Preserve its suffix
            // at the original level, including legacy data crossing many windows.
            if f.min_ns < job.start {
                return Err(invalid());
            }
            if f.max_ns > job.end && f.format == 1 {
                // Legacy files may span more than two width partitions.
                let mut suffixes = BTreeMap::<u64, Vec<Record>>::new();
                for r in f.read(&self.owner.root)? {
                    if r.sample.event_ns > job.end {
                        suffixes
                            .entry(r.sample.event_ns / self.owner.m.width_ns)
                            .or_default()
                            .push(r);
                    }
                }
                for rows in suffixes.into_values() {
                    let suffix = self.write(sort(rows)?.into_iter().map(Ok), 0)?;
                    self.owner.m.frames.push(suffix);
                }
            } else if f.max_ns > job.end {
                let suffix = Job {
                    start: job.end + 1,
                    end: u64::MAX,
                    level: f.level.unwrap_or(0),
                };
                let remainder = self.merge(std::slice::from_ref(f), suffix)?;
                self.owner.m.frames.push(remainder);
            }
        }
        while inputs.len() > FAN_IN {
            let mut runs = vec![];
            for batch in inputs.chunks(FAN_IN) {
                if batch.len() == 1 {
                    runs.push(batch[0].clone());
                } else {
                    runs.push(self.merge(batch, job)?);
                }
            }
            inputs = runs;
        }
        let f = self.merge(&inputs, job)?;
        self.owner.m.frames.push(f);
        Ok(())
    }
}
impl Writer {
    pub(super) fn job(&self, now: u64) -> Option<Job> {
        self.m.job(now, self.limits.late_window_ms * 1_000_000)
    }
    #[must_use]
    pub fn workspace(&self, now: u64) -> u64 {
        let Some(job) = self.job(now) else {
            return 32 << 20;
        };
        self.m
            .frames
            .iter()
            .filter(|f| job.includes(f))
            .fold(32u64 << 20, |n, f| {
                n.saturating_add((f.decoded as u64).saturating_mul(4))
            })
    }
    pub(super) fn stage_compaction(
        &mut self,
        b: Budget,
        over_cap: bool,
        job: Option<Job>,
    ) -> io::Result<()> {
        let mut stage = Stage {
            owner: self,
            peak: b.peak.min(b.cap),
            serial: 0,
        };
        if let Some(job) = job {
            stage.promote(job)?;
        } else {
            stage.seal()?;
        }
        boundary("compacted")?;
        self.prune(b, over_cap)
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
