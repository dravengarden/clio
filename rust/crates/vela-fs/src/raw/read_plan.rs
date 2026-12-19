//! Choose groups only after authenticating their directory and reconciling
//! sequence intervals. An event-time exclusion never hides a duplicate.
use super::{Bounds, Frame, Path, Record, block, invalid, io};
use std::{
    collections::{BTreeMap, BinaryHeap, HashMap, hash_map::Entry},
    ops::ControlFlow,
    sync::Arc,
};
use vela_compute::{
    Pacer,
    pool::{Speed, with_pool},
};
use vela_core::raw::Series;

// Retain the earliest runs across all candidate frames. If they don't fit,
// resume strictly after the last tuple in the next authenticated index pass.
type Span = (u64, u64, usize);
const MAX_SPANS: usize = 65536;
// A fingerprint and a pointer plus hash table control bytes, spare capacity and growth.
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
    pinned: Option<(super::PathBuf, super::File, super::Pin)>,
}

impl Read {
    pub fn in_batch(&self, f: &Frame, lo: u64, hi: u64) -> bool {
        lo == 1 || (self.full && f.last >= lo && f.first <= hi)
    }
    fn open(
        &self,
        f: &Frame,
        (from, to): (u64, u64),
        filter: Option<(&super::selector::Filter, &block::Known)>,
        visit: impl FnMut(u64, u64),
    ) -> io::Result<block::View> {
        let (path, file, _) = self.pinned.as_ref().ok_or_else(invalid)?;
        let intersects = f.min_ns <= to && f.max_ns >= from;
        let partial = intersects && (filter.is_some() || f.min_ns < from || f.max_ns > to);
        block::View::open(
            path,
            file.try_clone()?,
            f,
            partial,
            intersects,
            filter,
            visit,
        )
    }
    /// Split a non-overlapping indexed block read into up to `max_shards` parallel
    /// group-range reads when multiple worker threads are available.
    pub fn split_for_parallel(mut self, from: u64, to: u64, max_shards: usize) -> Vec<Self> {
        if max_shards <= 1 || self.broken || self.full || self.rows.is_some() {
            return vec![self];
        }
        let Some(view) = self.binary.take() else {
            return vec![self];
        };
        let Ok(shards) = view.split_groups(from, to, max_shards) else {
            self.broken = true;
            return vec![self];
        };
        shards
            .into_iter()
            .map(|(v, bounds)| Self {
                bounds,
                full: false,
                broken: false,
                candidate: self.candidate,
                binary: Some(v),
                rows: None,
                pinned: None,
            })
            .collect()
    }
    /// Records that the filter may select, by series. Only for frames that share
    /// no sequence with others.
    pub fn parts(
        &mut self,
        f: &Frame,
        from: u64,
        to: u64,
    ) -> io::Result<Box<dyn Iterator<Item = io::Result<block::Part>> + Send>> {
        if !self.broken
            && !self.full
            && self.rows.is_none()
            && let Some(index) = self.binary.take()
        {
            return Ok(Box::new(index.parts(f, from, to)?));
        }
        let chunks = self.chunks(f, from, to)?;
        Ok(Box::new(chunks.map(|rows| rows.map(block::Part::Rows))))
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
            let (_, file, _) = self.pinned.as_ref().ok_or_else(invalid)?;
            if f.is_columnar() {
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

/// For the bytes of blocks whose index is read, and of text in WAL frames.
static OPEN: Speed = Speed::new(3_000);
static SELECT: Speed = Speed::new(500);

pub(super) struct Plan {
    pub reads: Vec<Read>,
    pub duplicates: BTreeMap<u64, u64>,
    pub union: u128,
    pub series: u64,
    /// Those of them that no node of the plan selects.
    pub evidence: u64,
    pub workspace_bytes: u64,
    /// The selected series of the blocks, without those of other frames.
    pub identities: block::Known,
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
        let (mut scratch, mut sorting) = (0, 0);
        let mut identities = block::Known::default();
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
            // Always verify WAL file commitment (length >= offset + len) even for out-of-range
            // WAL frames so truncated/missing WAL tails still surface partial coverage, while
            // keeping out-of-range WAL frames out of scanned sample counts.
            let needed =
                f.is_columnar() || !f.block || candidate || (f.min_ns <= to && f.max_ns >= from);
            let mut broken = false;
            let pinned = if needed {
                let path = root.join(f.name());
                let pin = super::Pin::new(&path);
                if let Ok(file) = super::secure::open_regular_file_read(&path) {
                    let committed = f.block
                        || file
                            .metadata()
                            .is_ok_and(|m| m.len() >= f.offset.saturating_add(f.len));
                    if committed {
                        Some((path, file, pin))
                    } else {
                        broken = true;
                        None
                    }
                } else {
                    broken = true;
                    None
                }
            } else {
                None
            };
            reads.push(Read {
                broken,
                candidate,
                pinned,
                ..Read::default()
            });
        }
        let threads = pace.map_or(1, |p| super::segments::threads(&p.limits));
        // Keeps an index. Returns false when a limit does not permit that.
        let mut opened = |f: &Frame,
                          read: &mut Read,
                          index: io::Result<block::View>,
                          identities: &mut block::Known| {
            let mut index = match index {
                Ok(index) => index,
                Err(e) if e.kind() == io::ErrorKind::OutOfMemory => return false,
                Err(_) => {
                    read.broken = true;
                    return true;
                }
            };
            let mut exhausted = false;
            index.collect_series(from, to, |found| {
                if max_series.is_none_or(|max| identities.len() as u64 > max) {
                    return false;
                }
                if identities.len() >= limit / ID_BYTES {
                    exhausted = true;
                    return false;
                }
                match identities.entry(found.id) {
                    // Keep one copy of each series.
                    Entry::Occupied(known) => found.series = Arc::clone(known.get()),
                    Entry::Vacant(new) => {
                        new.insert(Arc::clone(&found.series));
                        evidence += u64::from(found.evidence);
                        held += super::block::parsed_bytes(found.size);
                    }
                }
                true
            });
            if exhausted || pace.is_some_and(|p| !p.batch(index.index_bytes() as usize)) {
                return false;
            }
            let (resident, work) = index.memory();
            scratch = scratch.max(threads * (work + resident));
            if read.candidate || f.min_ns <= to && f.max_ns >= from {
                held += resident;
                if held > limit {
                    return false;
                }
                read.binary = Some(index);
            }
            true
        };
        // No sequences have to be compared for most blocks, so that the order
        // in which they are opened does not matter.
        let alone: Vec<_> = reads
            .iter_mut()
            .zip(frames)
            .filter(|(read, f)| f.is_columnar() && !read.candidate && !read.broken)
            .collect();
        let mut alone = alone.into_iter();
        // Blocks mostly have the same series. The first one to be read checks
        // them for all others.
        if threads > 1
            && let Some((read, f)) = alone.next()
        {
            let index = read.open(f, (from, to), filter.map(|f| (f, &identities)), |_, _| ());
            if !opened(f, read, index, &mut identities) {
                return None;
            }
        }
        // What the first block has is enough for the others, most of the time.
        let known = identities.clone();
        let hints = filter.map(|f| (f, &known));
        let complete = with_pool(
            threads.min(alone.len().max(1)),
            2 * threads,
            &OPEN,
            || (),
            |(), (read, f): (&mut Read, &Frame)| {
                let before = super::IO_BYTES.get();
                let index = read.open(f, (from, to), hints, |_, _| ());
                let bytes = super::IO_BYTES.replace(before) - before;
                (read, f, index, bytes)
            },
            |pool| {
                let mut accept = |(read, f, index, bytes): (&mut Read, &Frame, _, u64)| {
                    super::account_read(bytes as usize);
                    if opened(f, read, index, &mut identities) {
                        ControlFlow::Continue(())
                    } else {
                        ControlFlow::Break(())
                    }
                };
                for unit in alone {
                    pool.push(unit.1.len, unit, &mut accept)?;
                }
                pool.finish(&mut accept)
            },
        );
        if complete.is_break() {
            return None;
        }
        loop {
            for (i, (f, read)) in frames.iter().zip(&mut reads).enumerate() {
                if read.broken || !read.candidate || f.last < spans.after.0 {
                    continue;
                }
                if f.is_columnar() {
                    let visit = |a, b| {
                        spans.add((a, b, i));
                    };
                    if let Some(index) = &read.binary {
                        if pace.is_some_and(|p| !p.batch(index.index_bytes() as usize)) {
                            return None;
                        }
                        if index.revisit(f, visit).is_err() {
                            return None;
                        }
                    } else {
                        let hints = filter.map(|f| (f, &identities));
                        let index = read.open(f, (from, to), hints, visit);
                        if !opened(f, read, index, &mut identities) {
                            return None;
                        }
                    }
                } else if f.block {
                    // v1 blocks have no authenticated run list.
                    if pace.is_some_and(|p| !p.batch(f.len as usize)) {
                        return None;
                    }
                    match f.read_file(&read.pinned.as_ref()?.1) {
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
            sorting = sorting.max(spans.batch.capacity() * size_of::<Span>());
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
            } else if f.format == 1 && (read.full || (f.min_ns <= to && f.max_ns >= from)) {
                // Legacy frames and WAL frames have no authenticated series directory.
                // Out-of-range non-overlapping WAL frames are excluded from scanned bounds.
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
            } else if read.broken && (read.full || (f.min_ns <= to && f.max_ns >= from)) {
                read.bounds = Bounds {
                    series: 0,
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
            workspace_bytes: (held + scratch.max(sorting) + identities.len() * ID_BYTES) as u64,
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
            // Overlapping frames are compared as a whole; out-of-range WAL frames are already excluded.
            .filter(|(read, f)| {
                !f.block
                    && f.format == 1
                    && !read.broken
                    && !read.full
                    && f.min_ns <= to
                    && f.max_ns >= from
            })
            // The decoded records of a frame are in memory at once.
            .filter(|(_, f)| filter.is_none_or(|filter| f.decoded <= filter.memory / 4))
            .collect();
        let mut series = HashMap::new();
        let known = &self.identities;
        with_pool(
            threads.clamp(1, units.len().max(1)),
            units.len().max(1),
            &SELECT,
            || (),
            |(), (read, f): (&mut Read, &Frame)| {
                let (_, file, _) = read.pinned.as_ref()?;
                let (mut rows, series) =
                    f.select(file, (from, to), filter, known).or_else(|| {
                        // In another form. This also finds out whether it is damaged.
                        let mut rows = f.read_file(file).ok()?;
                        let mut series = HashMap::new();
                        rows.retain(|r| {
                            let s = &r.sample.series;
                            (from..=to).contains(&r.sample.event_ns)
                                && series
                                    .entry(Arc::as_ptr(s).addr())
                                    .or_insert_with(|| {
                                        (Arc::clone(s), filter.is_none_or(|f| f.matches(s)))
                                    })
                                    .1
                        });
                        let series = series.into_values().filter(|(_, selected)| *selected);
                        Some((rows, series.map(|(s, _)| s).collect()))
                    })?;
                rows.shrink_to_fit();
                let counted = if f.min_ns <= to && f.max_ns >= from {
                    f.count
                } else {
                    0
                };
                read.bounds.series = series.len() as u64;
                read.bounds.samples = rows.len() as u64;
                // Only the parts of the kept records remain.
                read.bounds.decoded_bytes =
                    (f.decoded as u64 * read.bounds.samples).div_ceil(f.count.max(1));
                read.rows = Some(rows);
                Some((counted, series))
            },
            |pool| {
                let mut accept = |found: Option<(u64, Vec<Arc<Series>>)>| {
                    if let Some((counted, found)) = found {
                        self.series = self.series.saturating_sub(counted);
                        series.extend(found.into_iter().map(|s| (Arc::as_ptr(&s).addr(), s)));
                    }
                    ControlFlow::Continue(())
                };
                for unit in units {
                    let _ = pool.push(unit.1.decoded as u64, unit, &mut accept);
                }
                let _ = pool.finish(&mut accept);
            },
        );
        // Those of the blocks are counted already.
        let counted = self.identities.values().map(|s| Arc::as_ptr(s).addr());
        counted.for_each(|place| drop(series.remove(&place)));
        for s in series.values() {
            if let Ok(text) = serde_json::to_vec(s.as_ref())
                && let Entry::Vacant(new) = self.identities.entry(super::fold::fingerprint(&text))
            {
                new.insert(Arc::clone(s));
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
