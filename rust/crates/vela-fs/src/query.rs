//! Queries that return records: the newest ones, or all of them in turn.

use crate::blocks::{Block, Blocks};
use crate::prefilter::{LinePrefilter, Need};
use crate::scan::{self, Gaps, Visit};
use crate::{FsError, SegmentMeta, has_pull_gap, layout, pruned_watermark_checked};
use std::io;
use std::ops::ControlFlow;
use std::path::Path;
use vela_compute::{Limits, Pacer};
use vela_core::{QuerySpec, Row};

/// Records plus what the scan could not read.
#[allow(clippy::struct_excessive_bools)]
#[derive(Debug, Clone, Default)]
pub struct QueryReport {
    pub records: Vec<Row>,
    pub truncated: bool,
    /// Files that exist but could not be read or decompressed.
    pub unreadable: usize,
    /// The window reaches back into time already removed by retention.
    pub retention_gap: bool,
    pub pull_gap: bool,
    /// A time limit ended the scan.
    pub out_of_time: bool,
    /// Highest timestamp (ms) among matching rows discarded due to `limit` or `max_bytes` (R9#21).
    pub discarded_max_ts: Option<u64>,
}

impl QueryReport {
    /// Some matching records may be missing.
    #[must_use]
    pub fn incomplete(&self) -> bool {
        self.unreadable > 0 || self.retention_gap || self.pull_gap || self.out_of_time
    }

    /// Why matching records may be missing, in words.
    #[must_use]
    pub fn reasons(&self) -> Vec<String> {
        let mut reasons = Vec::new();
        if self.pull_gap {
            reasons.push(crate::PULL_GAP_REASON.into());
        }
        if self.unreadable > 0 {
            reasons.push(format!("{} unreadable or damaged files", self.unreadable));
        }
        if self.retention_gap {
            reasons.push("requested range overlaps pruned data".into());
        }
        if self.out_of_time {
            reasons.push(vela_compute::EXHAUSTED.into());
        }
        reasons
    }
}

/// Sticky stream marker independent of event-time and segment pruning.
pub const PULL_GAP_FILE: &str = "pull.gap";
pub const PULL_GAP_REASON: &str = "journal pull gap (unknown time bounds)";
pub fn query_dir(dir: impl AsRef<Path>, spec: &QuerySpec) -> Result<(Vec<Row>, bool), FsError> {
    let report = query_dir_report(dir, spec)?;
    Ok((report.records, report.truncated))
}

/// Estimate projected `Row` memory + JSON output size including expanded resource/scope fields (#9).
struct CountingWriter(usize);

impl io::Write for CountingWriter {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.0 = self.0.saturating_add(buf.len());
        Ok(buf.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

/// Exact serialized JSON byte length of a projected `Row` including JSON escaping (R7#16).
pub(crate) fn serialized_row_bytes(row: &Row) -> usize {
    let mut w = CountingWriter(0);
    let _ = serde_json::to_writer(&mut w, row);
    w.0
}

/// Total ordering key for rows independent of segment rotation boundaries (R9#20).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
struct RowRank {
    ts_ms: u64,
    file: (u8, u64),
    line: u64,
}

/// The newest matching records, within the limits of a query.
struct Newest {
    limit: usize,
    max_bytes: usize,
    rows: Vec<(RowRank, Row, usize)>,
    held_bytes: usize,
    truncated: bool,
    /// Everything up to this rank is left out.
    discarded: Option<RowRank>,
}

impl Newest {
    fn new(spec: &QuerySpec) -> Self {
        Self {
            limit: if spec.limit == 0 { 200 } else { spec.limit },
            max_bytes: if spec.max_bytes == 0 {
                256 * 1024
            } else {
                spec.max_bytes
            },
            rows: Vec::new(),
            held_bytes: 0,
            truncated: false,
            discarded: None,
        }
    }

    fn offer(&mut self, rank: RowRank, row: Row, bytes: usize) {
        if self.discarded.is_some_and(|cut| rank <= cut) {
            self.truncated = true;
            return;
        }
        self.held_bytes = self.held_bytes.saturating_add(bytes);
        self.rows.push((rank, row, bytes));
        if self.rows.len() >= self.limit.saturating_mul(2).max(64)
            || self.held_bytes > self.max_bytes.saturating_mul(2).max(64 * 1024)
        {
            self.compact();
        }
    }

    /// Keep only what still fits.
    fn compact(&mut self) {
        self.rows.sort_by_key(|(rank, _, _)| *rank);
        let mut sum = 0_usize;
        let mut keep_from = self.rows.len();
        while keep_from > self.rows.len().saturating_sub(self.limit) {
            sum = sum.saturating_add(self.rows[keep_from - 1].2.saturating_add(2));
            if sum > self.max_bytes {
                break;
            }
            keep_from -= 1;
        }
        if keep_from > 0 {
            self.truncated = true;
            self.discarded = self.discarded.max(Some(self.rows[keep_from - 1].0));
            self.rows.drain(..keep_from);
        }
        self.held_bytes = self.rows.iter().map(|(_, _, bytes)| *bytes).sum();
    }

    /// No record up to `ts_ms` can be kept, if it is older than those seen so
    /// far in the order of files and lines. Call [`Self::compact`] first.
    fn excludes(&self, ts_ms: u64) -> bool {
        self.discarded.is_some_and(|cut| ts_ms <= cut.ts_ms)
            || (self.rows.len() >= self.limit
                && self
                    .rows
                    .first()
                    .is_some_and(|(rank, _, _)| ts_ms <= rank.ts_ms))
    }
}

/// Limits for someone who is waiting for the answer.
#[must_use]
pub fn interactive() -> Pacer {
    let limits = Limits {
        profile: Some("interactive".into()),
        ..Limits::default()
    };
    Pacer::new(limits.resolve().expect("a known profile"), false)
}

/// The newest records that match `spec`.
struct FindNewest<'a> {
    spec: &'a QuerySpec,
    newest: Newest,
}

impl Visit<(Row, usize)> for FindNewest<'_> {
    fn select(&mut self, blocks: &Blocks, pace: &Pacer, damaged: &mut bool) -> Vec<usize> {
        let selected = blocks.select(self.spec, Some(pace), damaged);
        (0..selected.len()).rev().filter(|&n| selected[n]).collect()
    }

    /// Read on until it is certain that a record is left out.
    fn wants(&mut self, block: &Block) -> bool {
        self.newest.compact();
        !(self.newest.truncated && self.newest.excludes(block.max_ts_ms))
    }

    fn wants_segment(&mut self, meta: &SegmentMeta) -> bool {
        if !meta.matches_base(self.spec) {
            return false;
        }
        self.newest.compact();
        if self.newest.excludes(meta.max_ts_ms) {
            self.newest.truncated = true;
            return false;
        }
        // Keep v5 suffix truncation accounting even when v6 could
        // exclude an older generation without decoding it.
        meta.matches_search(self.spec)
    }

    fn accept(
        &mut self,
        file: (u8, u64),
        line: u64,
        (row, bytes): (Row, usize),
    ) -> ControlFlow<()> {
        let ts_ms = row.ts_ms;
        self.newest.offer(RowRank { ts_ms, file, line }, row, bytes);
        ControlFlow::Continue(())
    }
}

/// [`query_dir_paced`] with [`interactive`] limits.
pub fn query_dir_report(dir: impl AsRef<Path>, spec: &QuerySpec) -> Result<QueryReport, FsError> {
    query_dir_paced(dir, spec, &interactive())
}

pub fn query_dir_paced(
    dir: impl AsRef<Path>,
    spec: &QuerySpec,
    pace: &Pacer,
) -> Result<QueryReport, FsError> {
    let dir = dir.as_ref();
    let listing = layout::list_for_query(dir, Some(pace))?;
    let unreadable = listing.unreadable;
    let mut visitor = FindNewest {
        spec,
        newest: Newest::new(spec),
    };
    let mut gaps = scan::scan(
        &scan::newest_first(listing),
        Some(&LinePrefilter::from_query(spec)),
        pace,
        |row| {
            spec.matches(&row).then(|| {
                let bytes = serialized_row_bytes(&row);
                (row, bytes)
            })
        },
        &mut visitor,
    );
    gaps.unreadable += unreadable;
    let mut newest = visitor.newest;
    newest.compact();
    Ok(QueryReport {
        records: newest.rows.into_iter().map(|(_, r, _)| r).collect(),
        truncated: newest.truncated,
        discarded_max_ts: newest.discarded.map(|r| r.ts_ms),
        ..gap_report(dir, spec, &gaps)
    })
}

/// A report without records that says what a scan of `dir` could not see.
fn gap_report(dir: &Path, spec: &QuerySpec, gaps: &Gaps) -> QueryReport {
    let unreadable = gaps.unreadable;
    let (retention_gap, unreadable) = match pruned_watermark_checked(dir) {
        Ok(Some(pruned)) => (spec.from_ms.is_none_or(|from| from <= pruned), unreadable),
        Ok(None) => (false, unreadable),
        // Corrupt/unreadable `pruned.json` must never report complete coverage (R15#13).
        Err(_) => (false, unreadable + 1),
    };
    QueryReport {
        unreadable,
        retention_gap,
        pull_gap: has_pull_gap(dir),
        out_of_time: gaps.out_of_time,
        ..QueryReport::default()
    }
}

/// Shows every record that matches to a function.
struct Each<'a, F> {
    /// Without it, the function sees everything.
    spec: Option<&'a QuerySpec>,
    visit: F,
}

impl<F: FnMut(&Row)> Visit<Row> for Each<'_, F> {
    fn select(&mut self, blocks: &Blocks, pace: &Pacer, damaged: &mut bool) -> Vec<usize> {
        match self.spec {
            Some(spec) => {
                let selected = blocks.select(spec, Some(pace), damaged);
                (0..selected.len()).filter(|&n| selected[n]).collect()
            }
            None => (0..blocks.parts.len()).collect(),
        }
    }
    fn wants_segment(&mut self, meta: &SegmentMeta) -> bool {
        self.spec.is_none_or(|spec| meta.matches_query(spec))
    }
    fn accept(&mut self, _: (u8, u64), _: u64, row: Row) -> ControlFlow<()> {
        (self.visit)(&row);
        ControlFlow::Continue(())
    }
}

/// Show `visit` every record that matches `spec`, whatever `spec.limit` and
/// `spec.max_bytes` say, and keep none of them. Use this for rankings and
/// counts: [`query_dir_report`] only sees the newest records.
///
/// Sealed files come first, oldest first, then active files. Files can overlap
/// in time, so compare `ts_ms` where the order of records matters.
///
/// `need` lets the scan skip records that `visit` would ignore anyway.
pub fn visit_dir(
    dir: impl AsRef<Path>,
    spec: &QuerySpec,
    need: Need<'_>,
    pace: &Pacer,
    visit: impl FnMut(&Row),
) -> Result<QueryReport, FsError> {
    let dir = dir.as_ref();
    let gaps = visit_files(dir, Some(spec), need, pace, visit)?;
    Ok(gap_report(dir, spec, &gaps))
}

/// [`visit_dir`] without looking at anything but files. Shows every record if
/// there is no `spec`.
pub(crate) fn visit_files(
    dir: &Path,
    spec: Option<&QuerySpec>,
    need: Need<'_>,
    pace: &Pacer,
    visit: impl FnMut(&Row),
) -> Result<Gaps, FsError> {
    let listing = layout::list_for_query(dir, Some(pace))?;
    let unreadable = listing.unreadable;
    let prefilter = spec.map(|spec| LinePrefilter::from_query(spec).needing(need));
    let mut gaps = scan::scan(
        &scan::files(listing),
        prefilter.as_ref(),
        pace,
        |row| spec.is_none_or(|spec| spec.matches(&row)).then_some(row),
        &mut Each { spec, visit },
    );
    gaps.unreadable += unreadable;
    Ok(gaps)
}

/// The last `n` records, in the order of files and lines.
struct Tail {
    n: usize,
    rows: std::collections::VecDeque<Row>,
}

impl Visit<Row> for Tail {
    /// Only the last blocks.
    fn select(&mut self, blocks: &Blocks, _: &Pacer, _: &mut bool) -> Vec<usize> {
        let mut first = blocks.parts.len();
        let mut records = 0;
        while first > 0 && records < self.n as u64 {
            first -= 1;
            records += blocks.parts[first].records;
        }
        (first..blocks.parts.len()).collect()
    }
    fn accept(&mut self, _: (u8, u64), _: u64, row: Row) -> ControlFlow<()> {
        if self.rows.len() == self.n {
            self.rows.pop_front();
        }
        self.rows.push_back(row);
        ControlFlow::Continue(())
    }
}

/// The last `n` records, read newest file first so a small request does not
/// decompress the whole store.
pub fn tail_dir(dir: impl AsRef<Path>, n: usize, pace: &Pacer) -> Result<QueryReport, FsError> {
    let n = n.max(1);
    let listing = layout::list_for_query(dir.as_ref(), Some(pace))?;
    let mut out: Vec<Row> = Vec::new();
    let mut missed = Gaps {
        unreadable: listing.unreadable,
        // The listing may have stopped early.
        out_of_time: pace.expired(),
    };
    for file in scan::newest_first(listing) {
        if out.len() >= n {
            break;
        }
        if pace.expired() {
            missed.out_of_time = true;
            break;
        }
        let mut tail = Tail {
            n: n - out.len(),
            rows: std::collections::VecDeque::new(),
        };
        let gaps = scan::scan(&[file], None, pace, Some, &mut tail);
        missed.unreadable += gaps.unreadable;
        missed.out_of_time |= gaps.out_of_time;
        if gaps.unreadable == 0 {
            tail.rows.extend(std::mem::take(&mut out));
            out = tail.rows.into();
        }
    }
    Ok(QueryReport {
        records: out,
        unreadable: missed.unreadable,
        out_of_time: missed.out_of_time,
        ..QueryReport::default()
    })
}
