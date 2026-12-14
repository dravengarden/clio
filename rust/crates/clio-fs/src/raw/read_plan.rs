//! Choose groups only after authenticating their directory and reconciling
//! sequence intervals. An event-time exclusion never hides a duplicate.
use super::{Bounds, Frame, Path, Record, block, invalid, io};
use clio_compute::Pacer;
use std::collections::{BTreeMap, BinaryHeap};

// Retain the earliest runs across all candidate frames. If they don't fit,
// resume strictly after the last tuple in the next authenticated index pass.
type Span = (u64, u64, usize);
const MAX_SPANS: usize = 65536;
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
}

impl Read {
    pub fn in_batch(&self, f: &Frame, lo: u64, hi: u64) -> bool {
        lo == 1 || (self.full && f.last >= lo && f.first <= hi)
    }
    pub fn rows(
        &mut self,
        root: &Path,
        f: &Frame,
        from: u64,
        to: u64,
    ) -> io::Result<Box<dyn Iterator<Item = io::Result<Record>> + Send>> {
        if self.broken {
            return Err(invalid());
        }
        if let Some(index) = self.binary.take() {
            let (start, end) = if self.full { (0, u64::MAX) } else { (from, to) };
            Ok(Box::new(index.rows(f, start, end)?))
        } else {
            f.rows(root)
        }
    }
}

pub(super) struct Plan {
    pub reads: Vec<Read>,
    pub duplicates: BTreeMap<u64, u64>,
    pub union: u128,
}
impl Plan {
    pub fn prepare(
        root: &Path,
        frames: &[Frame],
        from: u64,
        to: u64,
        pace: Option<&Pacer>,
    ) -> Option<Self> {
        let mut reads = Vec::with_capacity(frames.len());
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
            reads.push(Read {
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
                    let partial = intersects && (f.min_ns < from || f.max_ns > to);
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
                        match block::View::open(root, f, partial, visit) {
                            Ok(index) => {
                                if pace.is_some_and(|p| !p.batch(index.index_bytes() as usize)) {
                                    return None;
                                }
                                if intersects || read.candidate {
                                    read.binary = Some(index);
                                }
                            }
                            Err(_) => read.broken = true,
                        }
                    }
                } else if read.candidate {
                    if f.block {
                        // v1 blocks have no authenticated run list.
                        if pace.is_some_and(|p| !p.batch(f.len as usize)) {
                            return None;
                        }
                        match f.read(root) {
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
        for (read, f) in reads.iter_mut().zip(frames) {
            if let Some(index) = &read.binary {
                read.bounds = if read.full {
                    index.bounds(0, u64::MAX)
                } else {
                    index.bounds(from, to)
                };
            } else if f.format == 1
                && (!f.block || read.full || (f.min_ns <= to && f.max_ns >= from))
            {
                read.bounds = Bounds {
                    samples: f.count,
                    decoded_bytes: f.decoded as u64,
                    frame_bytes: f.len,
                };
            }
        }
        Some(Self {
            reads,
            duplicates,
            union,
        })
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
