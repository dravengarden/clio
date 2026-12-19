//! Records of a query by series instead of by time. Every block has the records
//! of one series together, so that nothing has to be sorted as a rule.
use super::{
    Frame, IO_BYTES, Record, block::Part, fold::Map, io, read_plan::Read, selector::Filter,
};
use std::{
    collections::BTreeMap,
    ops::ControlFlow,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
};
use vela_compute::{
    Pacer,
    metric::{Distributions, Numbers, Reading, SAMPLE_BYTES, SeriesData},
    pool::{Speed, with_pool},
};
use vela_core::raw::{SampleValue, Series};

/// Lists of records. Each list has one series and is not empty.
#[derive(Default)]
pub(super) struct Segments(Vec<Part>);
impl Part {
    fn len(&self) -> usize {
        match self {
            Self::Rows(rows) => rows.len(),
            Self::Numbers { numbers, .. } => numbers.len(),
            Self::Distributions { distributions, .. } => distributions.len(),
        }
    }
    fn series(&self) -> &Arc<Series> {
        match self {
            Self::Rows(rows) => &rows[0].sample.series,
            Self::Numbers { numbers, .. } => &numbers.series,
            Self::Distributions { distributions, .. } => &distributions.series,
        }
    }
    /// The keys of the first and the last record.
    fn ends(&self) -> [(u64, u64); 2] {
        match self {
            Self::Rows(rows) => [rows[0].key(), rows[rows.len() - 1].key()],
            Self::Numbers {
                sequences,
                numbers: Numbers { at_ns, .. },
            }
            | Self::Distributions {
                sequences,
                distributions: Distributions { at_ns, .. },
            } => [
                (at_ns[0], sequences[0]),
                (at_ns[at_ns.len() - 1], sequences[1]),
            ],
        }
    }
}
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
            self.0.push(Part::Rows(rows));
        } else {
            // Requests have one or a few records of each series.
            let mut places = Map::default();
            let mut lists: Vec<Vec<Record>> = vec![];
            for row in rows {
                let place = *places
                    .entry(Arc::as_ptr(&row.sample.series).addr())
                    .or_insert(lists.len());
                if place == lists.len() {
                    lists.push(vec![]);
                }
                lists[place].push(row);
            }
            self.0.extend(lists.into_iter().map(Part::Rows));
        }
    }
    /// One ordered list for each series. The order of the lists depends on
    /// the series only and not on the blocks.
    pub fn series(self) -> Vec<SeriesData> {
        let mut places = Map::default();
        let mut shared: Vec<Vec<(usize, Part)>> = vec![];
        for (order, part) in self.0.into_iter().enumerate() {
            let place = *places
                .entry(Arc::as_ptr(part.series()).addr())
                .or_insert(shared.len());
            if place == shared.len() {
                shared.push(vec![]);
            }
            shared[place].push((order, part));
        }
        // Equal series of two blocks are not always shared.
        let mut series = BTreeMap::<Vec<u8>, Vec<(usize, Part)>>::new();
        for mut parts in shared {
            let name = serde_json::to_vec(parts[0].1.series().as_ref()).expect("series");
            let all = series.entry(name).or_default();
            let merge = !all.is_empty();
            all.append(&mut parts);
            if merge {
                all.sort_unstable_by_key(|(order, _)| *order);
            }
        }
        let parts = |all: Vec<(usize, Part)>| all.into_iter().map(|(_, part)| part).collect();
        series.into_values().map(|all| join(parts(all))).collect()
    }
}
/// All records of one series, in order. Parts are in the order of their frames
/// and of their places in them. Of two records at the same time, the one in the
/// later part has the later sequence: blocks are in order, and frames that share
/// a range of sequences were read into a single part.
fn join(mut parts: Vec<Part>) -> SeriesData {
    for part in &mut parts {
        if let Part::Rows(rows) = part
            && !rows.is_sorted_by_key(Record::key)
        {
            rows.sort_unstable_by_key(Record::key);
        }
    }
    let mut ends: Vec<_> = parts.iter().map(Part::ends).collect();
    ends.sort_unstable();
    let ordered = ends.windows(2).all(|p| p[0][1] < p[1][0]);
    if ordered {
        parts.sort_by_key(|p| p.ends()[0]);
    }
    let series = Arc::clone(parts[0].series());
    let len = parts.iter().map(Part::len).sum();
    if !Numbers::fit(&series) {
        if let Some(mut all) = distributions(&parts, len) {
            if !ordered {
                all.sort();
            }
            return SeriesData::Distributions(all);
        }
        let mut all = Vec::with_capacity(len);
        for part in parts {
            match part {
                Part::Rows(rows) => all.extend(rows.into_iter().map(|r| r.sample)),
                Part::Distributions { distributions, .. } => all.extend(distributions.samples()),
                Part::Numbers { .. } => unreachable!("the series decides"),
            }
        }
        if !ordered {
            all.sort_by_key(|s| s.event_ns);
        }
        return SeriesData::Samples(all);
    }
    let mut all = Numbers::new(series, len);
    for part in parts {
        match part {
            Part::Numbers { numbers, .. } => all.extend(&numbers),
            Part::Rows(rows) => {
                for Record { sample, .. } in rows {
                    // A valid sample of such a series has no distribution.
                    let value = Reading::of(&sample.value).unwrap_or(Reading::Stale);
                    all.push(sample.event_ns, sample.start_ns, value);
                }
            }
            Part::Distributions { .. } => unreachable!("the series decides"),
        }
    }
    if !ordered {
        all.sort();
    }
    SeriesData::Numbers(all)
}

/// The histograms of all parts, if they fit together.
fn distributions(parts: &[Part], len: usize) -> Option<Distributions> {
    let explicit = |r: &Record| match &r.sample.value {
        SampleValue::Explicit(h) => Some((h.bounds.as_slice().into(), h.bucket_counts.len())),
        _ => None,
    };
    let (bounds, width) = match &parts[0] {
        Part::Rows(rows) => explicit(&rows[0])?,
        Part::Distributions { distributions, .. } => {
            (Arc::clone(&distributions.bounds), distributions.width)
        }
        Part::Numbers { .. } => return None,
    };
    let mut all = Distributions::new(Arc::clone(parts[0].series()), bounds, width, len);
    for part in parts {
        match part {
            Part::Rows(rows) => {
                for Record { sample, .. } in rows {
                    match &sample.value {
                        SampleValue::Explicit(h) if all.fits(&h.bounds, h.bucket_counts.len()) => {
                            all.push(sample.event_ns, sample.start_ns, h);
                        }
                        _ => return None,
                    }
                }
            }
            Part::Distributions { distributions, .. }
                if all.fits(&distributions.bounds, distributions.width) =>
            {
                all.extend(distributions);
            }
            _ => return None,
        }
    }
    Some(all)
}

/// The selected records of a frame. Reading it has checked that it has as many
/// records as the manifest says.
type Rows = io::Result<Segments>;

/// Every thread that reads has the memory of a group and of a dictionary.
pub(super) fn threads(limits: &vela_compute::Budget) -> usize {
    limits
        .max_threads
        .min(limits.max_memory_bytes / (8 << 20))
        .max(1)
}
/// For records.
static SPEED: Speed = Speed::new(25_000);
/// What a record takes in memory, in samples that have a number.
pub(super) fn weight(r: &Record) -> u64 {
    let buckets = match &r.sample.value {
        SampleValue::Explicit(h) => h.bucket_counts.len() + h.bounds.len(),
        SampleValue::Exponential(h) => {
            h.positive.bucket_counts.len() + h.negative.bucket_counts.len()
        }
        _ => return 1,
    };
    buckets_weight(buckets)
}
fn buckets_weight(buckets: usize) -> u64 {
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
            return Some((Ok(Segments::default()), 0));
        }
        if !pace.batch(frame_bytes as usize) {
            return None;
        }
        let mut out = Segments::default();
        let result = (|| {
            for part in read.parts(f, from, to)? {
                let mut part = part?;
                if let Part::Rows(rows) = &mut part {
                    // Neighbours mostly have the same series.
                    let mut last: Option<(Arc<Series>, bool)> = None;
                    rows.retain(|row| {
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
                }
                let weight = match &part {
                    Part::Rows(rows) => rows.iter().map(weight).sum(),
                    Part::Numbers { numbers, .. } => numbers.len() as u64,
                    Part::Distributions {
                        distributions: d, ..
                    } => d.len() as u64 * buckets_weight(d.width + d.bounds.len()),
                };
                if live.fetch_add(weight, Ordering::Relaxed) + weight > limit {
                    return Ok(false);
                }
                match part {
                    Part::Rows(rows) => out.add_rows(rows),
                    columns => out.0.push(columns),
                }
            }
            Ok(true)
        })();
        if matches!(result, Ok(false)) {
            return None;
        }
        let bytes = IO_BYTES.get() - before;
        let extra = bytes.saturating_sub(frame_bytes);
        pace.batch(extra as usize)
            .then(|| (result.map(|_| out), bytes))
    };
    let max_threads = threads(&pace.limits);
    let mut work: Vec<(usize, usize, Read, &Frame)> = Vec::with_capacity(units.len());
    for (frame_idx, (read, f)) in units.into_iter().enumerate() {
        let shards = if max_threads > 1 {
            read.split_for_parallel(from, to, max_threads)
        } else {
            vec![read]
        };
        let n_shards = shards.len();
        for shard in shards {
            work.push((frame_idx, n_shards, shard, f));
        }
    }
    let meta: Vec<(usize, usize, &Frame)> =
        work.iter().map(|(fi, ns, _, f)| (*fi, *ns, *f)).collect();
    let mut meta = meta.into_iter();
    let pool_threads = max_threads.min(work.len().max(1));
    let mut cur_frame: Option<(usize, usize, usize, Option<io::Result<Segments>>)> = None;
    with_pool(
        pool_threads,
        work.len(),
        &SPEED,
        || (),
        |(), (_, _, read, f)| {
            let before = IO_BYTES.get();
            let result = one((), (read, f));
            IO_BYTES.set(before);
            result
        },
        |pool| {
            let mut accept_shard = |unit: Option<(Rows, u64)>| {
                let (fi, n_shards, f) = meta.next().expect("one result for each shard");
                let shard_rows = unit.map(|(rows, bytes)| {
                    super::account_read(bytes as usize);
                    rows
                });
                if n_shards == 1 {
                    return accept(f, shard_rows);
                }
                let (_, _, seen, acc) =
                    cur_frame.get_or_insert((fi, n_shards, 0, Some(Ok(Segments::default()))));
                *seen += 1;
                match shard_rows {
                    None => *acc = None,
                    Some(Err(e)) => {
                        if matches!(acc, Some(Ok(_))) {
                            *acc = Some(Err(e));
                        }
                    }
                    Some(Ok(rows)) => {
                        if let Some(Ok(merged)) = acc {
                            merged.add(rows);
                        }
                    }
                }
                if *seen == n_shards {
                    let (_, _, _, merged) = cur_frame.take().unwrap();
                    accept(f, merged)
                } else {
                    ControlFlow::Continue(())
                }
            };
            for item in work {
                let records = item.2.bounds.samples;
                if pool.push(records, item, &mut accept_shard).is_break() {
                    return;
                }
            }
            let _ = pool.finish(&mut accept_shard);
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
        let names = |series: Vec<SeriesData>| -> Vec<Vec<(String, u64)>> {
            series
                .iter()
                .map(|s| match s {
                    SeriesData::Numbers(n) => {
                        let name = n.series.name.to_string();
                        n.at_ns.iter().map(|at| (name.clone(), *at)).collect()
                    }
                    _ => panic!("numbers"),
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
