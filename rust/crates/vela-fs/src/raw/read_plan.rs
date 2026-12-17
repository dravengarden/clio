//! Choose groups only after authenticating their directory and reconciling
//! sequence intervals. An event-time exclusion never hides a duplicate.
use super::{Bounds, Frame, Path, Record, block, invalid, io};
use crate::pool::with_pool;
use std::{
    collections::{BTreeMap, BinaryHeap, HashMap, HashSet},
    ops::ControlFlow,
    sync::Arc,
};
use vela_compute::Pacer;

// Retain the earliest runs across all candidate frames. If they don't fit,
// resume strictly after the last tuple in the next authenticated index pass.
type Span = (u64, u64, usize);
const MAX_SPANS: usize = 65536;
// SHA-256 plus hash table control bytes, spare capacity and growth.
const ID_BYTES: usize = 96;
#[derive(Default)]
struct Spans {
    after: Span,
    batch: BinaryHeap<Span>,
    more: bool,
}
impl Spans {
    fn add(&mut self, span: Span) {
        if span <= self.after {
            return;
        }
        if self.batch.len() < MAX_SPANS {
            self.batch.push(span);
        } else {
            self.more = true;
            let mut max = self.batch.peek_mut().unwrap();
            if *max > span {
                *max = span;
            }
        }
    }
}

#[derive(Default)]
pub(super) struct Read {
    pub bounds: Bounds,
    pub full: bool,
    pub broken: bool,
    candidate: bool,
    binary: Option<block::View>,
    /// Already decoded and selected.
    rows: Option<Vec<Record>>,
    pinned: Option<(super::File, super::Pin)>,
}

impl Read {
    pub fn in_batch(&self, f: &Frame, lo: u64, hi: u64) -> bool {
        lo == 1 || (self.full && f.last >= lo && f.first <= hi)
    }
    /// Records in the order of the frame, in lists that are not empty.
    pub fn chunks(
        &mut self,
        f: &Frame,
        from: u64,
        to: u64,
    ) -> io::Result<Box<dyn Iterator<Item = io::Result<Vec<Record>>> + Send>> {
        if self.broken {
            return Err(invalid());
        }
        if let Some(rows) = self.rows.take() {
            Ok(Box::new((!rows.is_empty()).then_some(Ok(rows)).into_iter()))
        } else if let Some(index) = self.binary.take() {
            Ok(Box::new(index.chunks(f, from, to, self.full)?))
        } else {
            let (file, _) = self.pinned.as_ref().ok_or_else(invalid)?;
            if f.format == 2 {
                let cursor = block::Cursor::open(file.try_clone()?, f)?;
                Ok(Box::new(cursor.chunks()))
            } else {
                Ok(Box::new(std::iter::once(f.read_file(file))))
            }
        }
    }
}

pub(super) fn each(chunk: io::Result<Vec<Record>>) -> impl Iterator<Item = io::Result<Record>> {
    let (rows, error) = match chunk {
        Ok(rows) => (rows, None),
        Err(e) => (vec![], Some(Err(e))),
    };
    rows.into_iter().map(Ok).chain(error)
}

pub(super) struct Plan {
    pub reads: Vec<Read>,
    pub duplicates: BTreeMap<u64, u64>,
    pub union: u128,
    pub series: u64,
    /// Those of them that no node of the plan selects.
    pub evidence: u64,
    pub workspace_bytes: u64,
    /// The selected series of the blocks, without those of other frames.
    identities: HashSet<super::Hash>,
}
impl Plan {
    pub fn prepare(
        root: &Path,
        frames: &[Frame],
        from: u64,
        to: u64,
        pace: Option<&Pacer>,
        filter: Option<&super::selector::Filter>,
        max_series: Option<u64>,
    ) -> Option<Self> {
        let mut held = frames.len() * (size_of::<Frame>() + size_of::<Read>());
        let limit = filter.map_or(usize::MAX, |h| h.memory);
        if held > limit {
            return None;
        }
        let mut reads = Vec::with_capacity(frames.len());
        let mut scratch = 0;
        let mut identities = HashSet::new();
        let mut evidence = 0;
        let mut high = 0;
        let mut union = 0u128;
        let mut spans = Spans::default();
        let (mut end, mut owner) = (0, 0);
        let mut duplicates = BTreeMap::new();
        for (i, f) in frames.iter().enumerate() {
            let candidate =
                f.first <= high || frames.get(i + 1).is_some_and(|next| next.first <= f.last);
            high = high.max(f.last);
            if !candidate {
                union += u128::from(f.count);
            }
            // Open the snapshot as a unit before any paced footer scans.
            // A concurrent promotion can immediately retire a WAL or seal.
            let needed =
                f.format == 2 || !f.block || candidate || (f.min_ns <= to && f.max_ns >= from);
            let pinned = if needed {
                let path = root.join(f.name());
                let pin = super::Pin::new(&path);
                super::secure::open_regular_file_read(&path)
                    .ok()
                    .map(|file| (file, pin))
            } else {
                None
            };
            reads.push(Read {
                broken: needed && pinned.is_none(),
                pinned,
                candidate,
                ..Read::default()
            });
        }
        loop {
            for (i, (f, read)) in frames.iter().zip(&mut reads).enumerate() {
                if read.broken || spans.after.0 > 0 && (!read.candidate || f.last < spans.after.0) {
                    continue;
                }
                if f.format == 2 {
                    let intersects = f.min_ns <= to && f.max_ns >= from;
                    let partial =
                        intersects && (filter.is_some() || f.min_ns < from || f.max_ns > to);
                    let visit = |a, b| {
                        if read.candidate {
                            spans.add((a, b, i));
                        }
                    };
                    if let Some(index) = &read.binary {
                        if pace.is_some_and(|p| !p.batch(index.index_bytes() as usize)) {
                            return None;
                        }
                        if index.revisit(f, visit).is_err() {
                            return None;
                        }
                    } else {
                        match block::View::open(
                            read.pinned.as_ref()?.0.try_clone().ok()?,
                            f,
                            partial,
                            intersects,
                            filter,
                            visit,
                        ) {
                            Ok(mut index) => {
                                let mut exhausted = false;
                                index.collect_series(from, to, |found| {
                                    if max_series.is_none_or(|max| identities.len() as u64 > max) {
                                        return false;
                                    }
                                    if identities.len() >= limit / ID_BYTES {
                                        exhausted = true;
                                        return false;
                                    }
                                    if identities.insert(found.id) && found.evidence {
                                        evidence += 1;
                                    }
                                    true
                                });
                                if exhausted {
                                    return None;
                                }
                                if pace.is_some_and(|p| !p.batch(index.index_bytes() as usize)) {
                                    return None;
                                }
                                let (resident, work) = index.memory();
                                scratch = scratch.max(work + resident);
                                if intersects || read.candidate {
                                    held += resident;
                                    if held > limit {
                                        return None;
                                    }
                                    read.binary = Some(index);
                                }
                            }
                            Err(e) if e.kind() == io::ErrorKind::OutOfMemory => return None,
                            Err(_) => read.broken = true,
                        }
                    }
                } else if read.candidate {
                    if f.block {
                        // v1 blocks have no authenticated run list.
                        if pace.is_some_and(|p| !p.batch(f.len as usize)) {
                            return None;
                        }
                        match f.read_file(&read.pinned.as_ref()?.0) {
                            Ok(rows) => {
                                for r in rows {
                                    spans.add((r.sequence, r.sequence, i));
                                }
                            }
                            Err(_) => read.broken = true,
                        }
                    } else {
                        spans.add((f.first, f.last, i));
                    }
                }
            }
            scratch = scratch.max(spans.batch.capacity() * size_of::<Span>());
            for (a, b, i) in std::mem::take(&mut spans.batch).into_sorted_vec() {
                spans.after = (a, b, i);
                if reads[i].broken {
                    continue;
                }
                if a <= end {
                    reads[i].full = true;
                    reads[owner].full = true;
                    let through = b.min(end);
                    if let Some(mut entry) = duplicates.last_entry()
                        && *entry.get() >= a - 1
                    {
                        *entry.get_mut() = through.max(*entry.get());
                    } else {
                        if duplicates.len() >= MAX_SPANS {
                            return None;
                        }
                        duplicates.insert(a, through);
                    }
                }
                if b > end {
                    union += u128::from(b - (a - 1).max(end));
                    end = b;
                    owner = i;
                }
            }
            if !std::mem::take(&mut spans.more) {
                break;
            }
        }
        let mut series = identities.len() as u64;
        for (read, f) in reads.iter_mut().zip(frames) {
            if let Some(index) = &read.binary {
                read.bounds = index.bounds(from, to, read.full);
            } else if f.format == 1
                && (!f.block || read.full || (f.min_ns <= to && f.max_ns >= from))
            {
                // Legacy frames have no authenticated series directory.
                if f.min_ns <= to && f.max_ns >= from {
                    series = series.saturating_add(f.count);
                }
                read.bounds = Bounds {
                    series: f.count,
                    evidence: 0,
                    workspace_bytes: 0,
                    samples: f.count,
                    decoded_bytes: f.decoded as u64,
                    frame_bytes: f.len,
                };
            }
        }
        held += duplicates.len() * 64;
        let repeated = duplicates
            .iter()
            .fold(0u64, |n, (a, b)| n.saturating_add(b - a + 1));
        held += repeated.min(8192) as usize * 128;
        Some(Self {
            series,
            evidence,
            workspace_bytes: (held + scratch + identities.len() * ID_BYTES) as u64,
            reads,
            duplicates,
            union,
            identities,
        })
    }
    /// What a single pass reads at most.
    pub fn scan_bounds(&self) -> Bounds {
        let mut all = Bounds::default();
        for read in &self.reads {
            all.samples = all.samples.saturating_add(read.bounds.samples);
            all.decoded_bytes = all.decoded_bytes.saturating_add(read.bounds.decoded_bytes);
        }
        all
    }
    /// A WAL frame has no directory of its series, so that each of its records
    /// counts as a selected one of a series of its own at first. Decode the
    /// frames, which the query does anyway, and keep what it selects.
    pub fn select_wal(
        &mut self,
        frames: &[Frame],
        (from, to): (u64, u64),
        filter: Option<&super::selector::Filter>,
        threads: usize,
    ) {
        let units: Vec<_> = self
            .reads
            .iter_mut()
            .zip(frames)
            // Overlapping frames are compared as a whole.
            .filter(|(read, f)| !f.block && f.format == 1 && !read.broken && !read.full)
            // The decoded records of a frame are in memory at once.
            .filter(|(_, f)| filter.is_none_or(|filter| f.decoded <= filter.memory / 8))
            .collect();
        let mut series = HashMap::new();
        with_pool(
            threads.clamp(1, units.len().max(1)),
            units.len().max(1),
            || (),
            |(), (read, f): (&mut Read, &Frame)| {
                let (file, _) = read.pinned.as_ref()?;
                let mut rows = f.read_file(file).ok()?;
                let mut series = HashMap::new();
                rows.retain(|r| {
                    let s = &r.sample.series;
                    (from..=to).contains(&r.sample.event_ns)
                        && series
                            .entry(Arc::as_ptr(s).addr())
                            .or_insert_with(|| (Arc::clone(s), filter.is_none_or(|f| f.matches(s))))
                            .1
                });
                rows.shrink_to_fit();
                let counted = if f.min_ns <= to && f.max_ns >= from {
                    f.count
                } else {
                    0
                };
                read.bounds.samples = rows.len() as u64;
                // Only the parts of the kept records remain.
                read.bounds.decoded_bytes =
                    (f.decoded as u64 * read.bounds.samples).div_ceil(f.count.max(1));
                read.rows = Some(rows);
                Some((counted, series))
            },
            |pool| {
                let mut accept = |found| {
                    if let Some((counted, found)) = found {
                        self.series = self.series.saturating_sub(counted);
                        series.extend(found);
                    }
                    ControlFlow::Continue(())
                };
                for unit in units {
                    let _ = pool.push(unit, &mut accept);
                }
                let _ = pool.finish(&mut accept);
            },
        );
        for (s, _) in series.values().filter(|(_, selected)| *selected) {
            if let Ok(text) = serde_json::to_vec(s.as_ref())
                && self.identities.insert(super::hash(&text))
            {
                self.series += 1;
                self.evidence += u64::from(filter.is_some_and(|f| f.only_evidence(s)));
            }
        }
    }
}

// Keep at most one batch of canonical fingerprints, including for a
// duplicate publication of a whole block. Unshared rows need only one pass.
pub(super) fn batches(duplicates: &BTreeMap<u64, u64>) -> impl Iterator<Item = (u64, u64)> + '_ {
    let mut ranges = duplicates.iter().map(|(&start, &end)| (start, end));
    let mut next = ranges.next();
    let mut low = Some(1);
    std::iter::from_fn(move || {
        let start = low.take()?;
        let mut room = 8192;
        while let Some((a, b)) = next {
            let n = b - a + 1;
            if n > room {
                let split = a + room;
                next = Some((split, b));
                low = Some(split);
                return Some((start, split - 1));
            }
            room -= n;
            next = ranges.next();
        }
        Some((start, u64::MAX))
    })
}
