//! Records of a query by series instead of by time. Every block has the records
//! of one series together, so that nothing has to be sorted as a rule.
use super::{Frame, IO_BYTES, Record, io, read_plan::Read, selector::Filter};
use crate::pool::with_pool;
use std::{
    collections::{BTreeMap, HashMap, hash_map::Entry},
    ops::ControlFlow,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
};
use vela_compute::{Pacer, metric::SAMPLE_BYTES};
use vela_core::raw::{Sample, SampleValue, Series};

/// Lists of records. Each list has one series and is not empty.
#[derive(Default)]
pub(super) struct Segments(Vec<Vec<Record>>);
impl Segments {
    pub fn clear(&mut self) {
        self.0.clear();
    }
    pub fn add(&mut self, mut other: Segments) {
        self.0.append(&mut other.0);
    }
    pub fn add_rows(&mut self, rows: Vec<Record>) {
        let same = |a: &Record, b: &Record| Arc::ptr_eq(&a.sample.series, &b.sample.series);
        if rows.is_empty() {
        } else if rows.iter().all(|r| same(r, &rows[0])) {
            self.0.push(rows);
        } else {
            for row in rows {
                if let Some(rows) = self.0.last_mut()
                    && same(&rows[0], &row)
                {
                    rows.push(row);
                } else {
                    self.0.push(vec![row]);
                }
            }
        }
    }
    /// One ordered list for each series. The order of the lists depends on
    /// the series only and not on the blocks.
    pub fn series(self) -> Vec<Vec<Sample>> {
        let mut names = HashMap::new();
        let mut series = BTreeMap::<Arc<[u8]>, Vec<Vec<Record>>>::new();
        for rows in self.0 {
            let s = &rows[0].sample.series;
            // Equal series of two blocks are not always shared.
            let name = match names.entry(Arc::as_ptr(s)) {
                Entry::Occupied(e) => Arc::clone(e.into_mut()),
                Entry::Vacant(e) => {
                    let name = serde_json::to_vec(s.as_ref()).expect("series").into();
                    Arc::clone(e.insert(name))
                }
            };
            series.entry(name).or_default().push(rows);
        }
        series
            .into_values()
            .map(|mut parts| {
                parts.sort_by_key(|rows| rows[0].key());
                let ordered = parts.iter().all(|p| p.is_sorted_by_key(Record::key))
                    && parts
                        .windows(2)
                        .all(|p| p[0].last().map(Record::key) < p[1].first().map(Record::key));
                let mut out = Vec::with_capacity(parts.iter().map(Vec::len).sum());
                if ordered {
                    for rows in parts {
                        out.extend(rows.into_iter().map(|r| r.sample));
                    }
                } else {
                    let mut all = parts.concat();
                    all.sort_unstable_by_key(Record::key);
                    out.extend(all.into_iter().map(|r| r.sample));
                }
                out
            })
            .collect()
    }
}

/// The number of records of a frame that were not selected or not of interest,
/// and the others.
type Rows = io::Result<(u64, Segments)>;

/// Every thread that reads has the memory of a group and of a dictionary.
pub(super) fn threads(limits: &vela_compute::Budget) -> usize {
    limits
        .max_threads
        .min(limits.max_memory_bytes / (8 << 20))
        .max(1)
}
/// What a record takes in memory, in samples that have a number.
pub(super) fn weight(r: &Record) -> u64 {
    let buckets = match &r.sample.value {
        SampleValue::Explicit(h) => h.bucket_counts.len() + h.bounds.len(),
        SampleValue::Exponential(h) => {
            h.positive.bucket_counts.len() + h.negative.bucket_counts.len()
        }
        _ => return 1,
    };
    1 + (buckets as u64 * 8 + 128).div_ceil(SAMPLE_BYTES)
}

/// Read frames that share no sequences, with several threads if the limits
/// permit it. `accept` gets them in order, or nothing when the budget is spent
/// or the records in `live` weigh more than the limit.
pub(super) fn read(
    units: Vec<(Read, &Frame)>,
    (from, to): (u64, u64),
    filter: Option<&Filter>,
    pace: &Pacer,
    (live, limit): (&AtomicU64, u64),
    mut accept: impl FnMut(&Frame, Option<Rows>) -> ControlFlow<()>,
) {
    let one = |(), (mut read, f): (Read, &Frame)| {
        let before = IO_BYTES.get();
        let frame_bytes = read.bounds.frame_bytes;
        if !read.broken && read.bounds.samples == 0 {
            return Some((Ok((f.count, Segments::default())), 0));
        }
        if !pace.batch(frame_bytes as usize) {
            return None;
        }
        let mut seen = f.count - read.bounds.samples;
        let mut out = Segments::default();
        let result = (|| {
            for chunk in read.chunks(f, from, to)? {
                let mut chunk = chunk?;
                seen += chunk.len() as u64;
                // Neighbours mostly have the same series.
                let mut last: Option<(Arc<Series>, bool)> = None;
                chunk.retain(|row| {
                    if !(from..=to).contains(&row.sample.event_ns) {
                        return false;
                    }
                    let Some(filter) = filter else {
                        return true;
                    };
                    let series = &row.sample.series;
                    match &last {
                        Some((known, keep)) if Arc::ptr_eq(known, series) => *keep,
                        _ => {
                            let keep = filter.matches(series);
                            last = Some((Arc::clone(series), keep));
                            keep
                        }
                    }
                });
                let weight = chunk.iter().map(weight).sum();
                if live.fetch_add(weight, Ordering::Relaxed) + weight > limit {
                    return Ok(false);
                }
                out.add_rows(chunk);
            }
            Ok(true)
        })();
        if matches!(result, Ok(false)) {
            return None;
        }
        let bytes = IO_BYTES.get() - before;
        let extra = bytes.saturating_sub(frame_bytes);
        pace.batch(extra as usize)
            .then(|| (result.map(|_| (seen, out)), bytes))
    };
    let frames: Vec<_> = units.iter().map(|(_, f)| *f).collect();
    let mut frames = frames.into_iter();
    let threads = threads(&pace.limits).min(units.len().max(1));
    with_pool(
        threads,
        units.len(),
        || (),
        |(), unit| {
            let before = IO_BYTES.get();
            let result = one((), unit);
            IO_BYTES.set(before);
            result
        },
        |pool| {
            let mut accept = |unit: Option<(Rows, u64)>| {
                let f = frames.next().expect("one result for each frame");
                accept(
                    f,
                    unit.map(|(rows, bytes)| {
                        super::account_read(bytes as usize);
                        rows
                    }),
                )
            };
            for unit in units {
                if pool.push(unit, &mut accept).is_break() {
                    return;
                }
            }
            let _ = pool.finish(&mut accept);
        },
    );
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn series_are_complete_and_in_order_for_any_blocks() {
        let row = |name: &str, at: u64, sequence: u64| {
            let mut sample = crate::raw::tests::point(at);
            Arc::make_mut(&mut sample.series).name = name.into();
            Record { sequence, sample }
        };
        let rows = [
            ("b", 5, 1),
            ("b", 7, 2),
            ("a", 1, 3),
            ("b", 5, 4),
            ("b", 5, 5),
            ("a", 9, 6),
            ("a", 2, 7),
        ];
        let names = |series: Vec<Vec<Sample>>| -> Vec<Vec<(String, u64)>> {
            series
                .iter()
                .map(|s| {
                    s.iter()
                        .map(|s| (s.series.name.to_string(), s.event_ns))
                        .collect()
                })
                .collect()
        };
        let expected = vec![
            vec![("a".into(), 1), ("a".into(), 2), ("a".into(), 9)],
            vec![
                ("b".into(), 5),
                ("b".into(), 5),
                ("b".into(), 5),
                ("b".into(), 7),
            ],
        ];
        for size in 1..=rows.len() {
            let mut all = Segments::default();
            for block in rows.chunks(size) {
                let mut one = Segments::default();
                one.add_rows(block.iter().map(|&(n, at, s)| row(n, at, s)).collect());
                all.add(one);
            }
            assert_eq!(names(all.series()), expected);
        }
    }
}
