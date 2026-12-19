//! Offline scans. Index hints are necessary conditions only. No substring
//! test is sound for arbitrary escaped JSON keys or values.
mod catalog;
mod columns;
mod project;
use super::{
    FsError, MetaTrust, TaggedFile,
    blocks::{Block, Blocks},
    layout, pruned_watermark_checked,
    scan::{MAX_OFFLINE_LINE_BYTES, read_bounded_line},
};
pub use catalog::{Catalog, CatalogBuilder};
use std::io::Read;
use std::{
    io::{self, BufReader},
    path::Path,
};
pub use vela_compute::{EXHAUSTED, Limits, Pacer};
use vela_compute::{Engine, Output, PhysicalPlan, RowSlots};
use vela_core::{QuerySpec, Row};

fn reasons(dir: &Path, unreadable: usize, from: u64) -> Vec<String> {
    let mut issues = vec![];
    if super::has_pull_gap(dir) {
        issues.push(super::PULL_GAP_REASON.into());
    }
    if unreadable > 0 {
        issues.push(format!("{unreadable} unreadable or damaged files"));
    }
    match pruned_watermark_checked(dir) {
        Ok(Some(t)) if from <= t => issues.push("requested range overlaps pruned data".into()),
        Err(_) => issues.push("unreadable retention watermark".into()),
        _ => {}
    }
    issues
}
/// Preserve the structural event name separately. A query row's code can
/// originate from an arbitrary legacy.code attribute.
pub fn visit_rows(
    dir: &Path,
    visit: impl FnMut(&Row, Option<&str>),
) -> Result<Vec<String>, FsError> {
    catalog(dir, 0, visit)
}
fn catalog(
    dir: &Path,
    lower: u64,
    mut visit: impl FnMut(&Row, Option<&str>),
) -> Result<Vec<String>, FsError> {
    history(dir, lower, &fast(), |row, event, _| visit(row, event))
}
fn decode_file(
    path: &Path,
    meta: Option<&super::SegmentMeta>,
    pace: &Pacer,
    wanted: impl Fn(usize, &Block) -> bool,
    mut visit: impl FnMut(Row, Option<String>, u64),
) -> bool {
    let mut decoder = vela_core::LineDecoder::default();
    let read = |s: &str| {
        if s.trim().is_empty() {
            return true;
        }
        let Some(line) = vela_core::classify(s) else {
            return false;
        };
        let (event, received) = match &line {
            vela_core::Line::Record(r) => (r.event_name.clone(), r.received_unix_nano / 1_000_000),
            vela_core::Line::Legacy(r) => (r.code.clone(), 0),
            _ => (None, 0),
        };
        if let Some(row) = decoder.accept(line) {
            let t = if received == 0 { row.ts_ms } else { received };
            visit(row, event, t);
        }
        true
    };
    let ok = match meta.and_then(|meta| meta.blocks.as_ref()) {
        Some(blocks) => scan_blocks(blocks, pace, wanted, read),
        None => scan(path, meta, pace, read).unwrap_or(false),
    };
    ok && decoder.unresolved() == 0
}
/// Read those blocks that `wanted` accepts. Returns whether all are intact.
fn scan_blocks(
    blocks: &Blocks,
    pace: &Pacer,
    wanted: impl Fn(usize, &Block) -> bool,
    mut visit: impl FnMut(&str) -> bool,
) -> bool {
    let Ok(mut reader) = blocks.reader() else {
        return false;
    };
    let mut intact = true;
    for (number, block) in blocks.parts.iter().enumerate() {
        if !wanted(number, block) {
            continue;
        }
        if !pace.batch(block.stored_bytes()) {
            return false;
        }
        let Ok(text) = reader.read(number) else {
            intact = false;
            continue;
        };
        // They replace all that apply here, so older ones do no harm.
        for line in text.definitions {
            intact &= visit(line);
        }
        for lines in text.lines.split_inclusive('\n').enumerate() {
            // Decoding takes most of the time.
            if lines.0 % 256 == 255 && !pace.batch(0) {
                return false;
            }
            intact &= visit(lines.1);
        }
    }
    intact && pace.batch(0)
}
/// Can a plan use the counts by service and level instead of the records?
fn uses_counts(p: &PhysicalPlan, engine: &Engine<'_>) -> bool {
    engine.ignores_time()
        && p.logical
            .plan
            .fields
            .values()
            .all(|b| b.attr == "service" || b.attr == "level")
}
/// The windows of `p` that all records of `block` are in. `None` if only some
/// of them are in one, or in the wanted time.
fn windows(p: &PhysicalPlan, block: &Block, from_ms: u64, to_ms: u64) -> Option<u64> {
    if !block.within(from_ms, to_ms)? {
        return Some(0);
    }
    let mut windows = 0;
    for (i, &(from, to)) in p.logical.ranges.values().enumerate() {
        windows |= u64::from(block.within(from, to)?) << i;
    }
    Some(windows)
}
/// Push all records of those blocks whose counts suffice.
fn push_counts(
    segments: &[(std::path::PathBuf, super::SegmentMeta)],
    p: &PhysicalPlan,
    spec: &QuerySpec,
    engine: &mut Engine<'_>,
) {
    let (from_ms, to_ms) = bounds(spec);
    let mut slots = p.row();
    for blocks in segments.iter().filter_map(|(_, m)| m.blocks.as_ref()) {
        let mut counts = std::collections::BTreeMap::new();
        for block in &blocks.parts {
            if let Some(windows) = windows(p, block, from_ms, to_ms).filter(|&w| w != 0) {
                for (row, n) in blocks.count_rows(block) {
                    counts
                        .entry((windows, row.service.clone(), row.level))
                        .or_insert((row, 0))
                        .1 += n;
                }
            }
        }
        for (row, n) in counts.into_values() {
            if spec.matches(&row) {
                slots.project(p, &row, None);
                engine.push_many(row.ts_ms, &mut slots, n);
            }
        }
    }
}
fn bounds(spec: &QuerySpec) -> (u64, u64) {
    (spec.from_ms.unwrap_or(0), spec.to_ms.unwrap_or(u64::MAX))
}
fn ordered<T: Send + Sync, R: Send>(
    chunk: &[T],
    map: impl Fn(&T) -> R + Sync,
    mut accept: impl FnMut(R),
) {
    std::thread::scope(|scope| {
        let tasks: Vec<_> = chunk[1..]
            .iter()
            .map(|item| scope.spawn(|| map(item)))
            .collect();
        accept(map(&chunk[0]));
        for task in tasks {
            accept(task.join().unwrap());
        }
    });
}
fn has_filters(spec: &QuerySpec) -> bool {
    spec.service.is_some()
        || spec.contains.is_some()
        || spec.min_level.is_some()
        || spec.code.is_some()
        || !spec.field_equals.is_empty()
        || spec.filter.is_some()
}

pub fn filtered_scan(
    dir: &Path,
    p: &PhysicalPlan,
    pace: &Pacer,
    spec: &QuerySpec,
) -> Result<Output, FsError> {
    let mut engine = Engine::new(p);
    let mut issues = project_into(dir, p, pace, spec, &mut engine)?;
    pace.report(&mut issues);
    Ok(engine.finish(issues))
}

/// Share one reduction state, including Track and group admission, across services
/// in both `<data_dir>/logs/` and `<data_dir>/traces/`.
pub fn data_scan(
    dir: &Path,
    p: &PhysicalPlan,
    pace: &Pacer,
    spec: &QuerySpec,
) -> Result<Output, FsError> {
    data_scan_signal(dir, super::SignalFilter::All, p, pace, spec)
}

/// As [`data_scan`], restricting discovery to a specific [`super::SignalFilter`].
pub fn data_scan_signal(
    dir: &Path,
    signal: super::SignalFilter,
    p: &PhysicalPlan,
    pace: &Pacer,
    spec: &QuerySpec,
) -> Result<Output, FsError> {
    let mut engine = Engine::new(p);
    let mut issues = super::visit_data_streams(dir, signal, Some(pace), |path| {
        project_into(path, p, pace, spec, &mut engine)
    })?;
    pace.report(&mut issues);
    Ok(engine.finish(issues))
}

pub fn data_schema(
    dir: &Path,
    pace: &Pacer,
    spec: &QuerySpec,
) -> Result<(Catalog, Vec<String>), FsError> {
    data_schema_signal(dir, super::SignalFilter::All, pace, spec)
}

pub fn data_schema_signal(
    dir: &Path,
    signal: super::SignalFilter,
    pace: &Pacer,
    spec: &QuerySpec,
) -> Result<(Catalog, Vec<String>), FsError> {
    let mut fields = Catalog::default();
    let issues = super::visit_data_streams(dir, signal, Some(pace), |path| {
        let (catalog, issues) = filtered_schema(path, pace, spec)?;
        fields.merge(catalog);
        Ok(issues)
    })?;
    Ok((fields, issues))
}

pub fn schema(dir: &Path, pace: &Pacer) -> Result<(Catalog, Vec<String>), FsError> {
    filtered_schema(dir, pace, &QuerySpec::default())
}

pub fn filtered_schema(
    dir: &Path,
    pace: &Pacer,
    spec: &QuerySpec,
) -> Result<(Catalog, Vec<String>), FsError> {
    let lower = spec.from_ms.unwrap_or(0);
    let upper = spec.to_ms.unwrap_or(u64::MAX);
    let time_only = !has_filters(spec);
    let observe = |catalog: &mut CatalogBuilder, row: &Row, event: Option<&str>| {
        if spec.matches(row) {
            catalog.observe(row, event);
        }
    };
    dir.read_dir()?;
    let listing = layout::list_paced(dir, Some(pace))?;
    let mut unreadable = listing.unreadable;
    let mut fields = Catalog::default();
    let workers = pace
        .limits
        .max_threads
        .min((pace.limits.max_memory_bytes / (8 << 20)).max(1));
    for chunk in listing.segments.chunks(workers) {
        if pace.expired() {
            break;
        }
        ordered(
            chunk,
            |(path, m)| {
                if !m.matches_query(spec) && verified(path, m, pace) {
                    return (Catalog::default(), true);
                }
                // Whole-segment catalogs cannot describe a subset of rows.
                if time_only
                    && lower <= m.min_ts_ms
                    && m.max_ts_ms <= upper
                    && let Some(c) = Catalog::load(path, m, pace)
                    && verified(path, m, pace)
                {
                    return (c, true);
                }
                let mut c = CatalogBuilder::default();
                let ok = decode_file(
                    path,
                    Some(m),
                    pace,
                    |_, _| true,
                    |r, e, _| {
                        observe(&mut c, &r, e.as_deref());
                    },
                );
                (c.finish(), ok)
            },
            |(c, ok)| {
                fields.merge(c);
                unreadable += usize::from(!ok && !pace.expired());
            },
        );
    }
    for path in listing.actives {
        if pace.expired() {
            break;
        }
        let mut c = CatalogBuilder::default();
        let ok = decode_file(
            &path,
            None,
            pace,
            |_, _| true,
            |r, e, _| {
                observe(&mut c, &r, e.as_deref());
            },
        );
        fields.merge(c.finish());
        unreadable += usize::from(!ok && !pace.expired());
    }
    Ok((fields, reasons(dir, unreadable, lower)))
}
pub fn history(
    dir: &Path,
    lower: u64,
    pace: &Pacer,
    visit: impl FnMut(&Row, Option<&str>, u64),
) -> Result<Vec<String>, FsError> {
    filtered_history(dir, lower, pace, &QuerySpec::default(), visit)
}

/// Directory slugs cannot exclude mixed-service streams. Prune sealed
/// segments only on verified metadata, leaving active records to the caller.
pub fn filtered_history(
    dir: &Path,
    lower: u64,
    pace: &Pacer,
    spec: &QuerySpec,
    visit: impl FnMut(&Row, Option<&str>, u64),
) -> Result<Vec<String>, FsError> {
    dir.read_dir()?;
    let mut listing = layout::list_for_query(dir, Some(pace))?;
    Ok(matching_history(
        dir,
        &mut listing,
        lower,
        pace,
        spec,
        |_| true,
        visit,
    ))
}
fn matching_history(
    dir: &Path,
    listing: &mut layout::Listing,
    lower: u64,
    pace: &Pacer,
    spec: &QuerySpec,
    wanted: impl Fn(&Block) -> bool + Sync,
    mut visit: impl FnMut(&Row, Option<&str>, u64),
) -> Vec<String> {
    let mut selected = std::collections::HashMap::new();
    let mut unreadable = listing.unreadable;
    listing.segments.retain(|(path, m)| {
        if pace.expired() {
            return false;
        }
        let Some(blocks) = &m.blocks else {
            return m.matches_query(spec) || !verified(path, m, pace);
        };
        let mut damaged = false;
        let mut keep = blocks.select(spec, Some(pace), &mut damaged);
        unreadable += usize::from(damaged);
        for (keep, block) in keep.iter_mut().zip(&blocks.parts) {
            *keep = *keep && wanted(block);
        }
        let any = keep.contains(&true);
        if any {
            selected.insert(path.clone(), keep);
        }
        any
    });
    let selected = &selected;
    let wanted = |path: &Path, number: usize| selected.get(path).is_none_or(|keep| keep[number]);
    let workers = pace
        .limits
        .max_threads
        .min((pace.limits.max_memory_bytes / (16 << 20)).max(1));
    for chunk in listing.segments.chunks(workers) {
        if pace.expired() {
            break;
        }
        std::thread::scope(|scope| {
            let mut tasks = vec![];
            for (path, m) in &chunk[1..] {
                let (tx, rx) = std::sync::mpsc::sync_channel(1);
                let task = scope.spawn(move || {
                    let mut batch = Vec::new();
                    let mut size = 0;
                    let ok = decode_file(
                        path,
                        Some(m),
                        pace,
                        |n, _| wanted(path, n),
                        |r, e, t| {
                            size += 512 + crate::query::serialized_row_bytes(&r) * 4;
                            batch.push((r, e, t));
                            if size >= 131_072 {
                                let _ = tx.send(std::mem::take(&mut batch));
                                size = 0;
                            }
                        },
                    );
                    if !batch.is_empty() {
                        let _ = tx.send(batch);
                    }
                    ok
                });
                tasks.push((rx, task));
            }
            let (path, m) = &chunk[0];
            let ok = decode_file(
                path,
                Some(m),
                pace,
                |n, _| wanted(path, n),
                |r, e, t| visit(&r, e.as_deref(), t),
            );
            unreadable += usize::from(!ok && !pace.expired());
            for (rx, task) in tasks {
                for batch in rx {
                    if pace.batch(0) {
                        for (r, e, t) in batch {
                            visit(&r, e.as_deref(), t);
                        }
                    }
                }
                unreadable += usize::from(!task.join().unwrap() && !pace.expired());
            }
        });
    }
    for path in &listing.actives {
        if pace.expired() {
            break;
        }
        let ok = decode_file(
            path,
            None,
            pace,
            |_, _| true,
            |r, e, t| visit(&r, e.as_deref(), t),
        );
        unreadable += usize::from(!ok && !pace.expired());
    }
    reasons(dir, unreadable, lower)
}
pub fn reference_scan(dir: &Path, p: &PhysicalPlan) -> Result<Output, FsError> {
    dir.read_dir()?;
    let mut engine = Engine::new(p);
    let mut slots = p.row();
    // The Row compatibility view combines legacy code and event name.
    // Preserve provenance for plans that read the structural field.
    if p.logical
        .plan
        .fields
        .values()
        .any(|b| b.attr == "event_name")
    {
        let issues = catalog(dir, from(p), |row, event| {
            slots.project(p, row, event);
            engine.push(row.ts_ms, &mut slots);
        })?;
        return Ok(engine.finish(issues));
    }
    let unreadable = crate::query::visit_files(dir, None, crate::Need::Nothing, &fast(), |row| {
        slots.project(p, row, None);
        engine.push(row.ts_ms, &mut slots);
    })?
    .unreadable;
    Ok(engine.finish(reasons(dir, unreadable, from(p))))
}
fn from(p: &PhysicalPlan) -> u64 {
    p.logical.ranges.values().map(|r| r.0).min().unwrap()
}

pub fn metered<R: Read>(reader: R, pace: &Pacer, charge_bytes: bool) -> impl Read {
    Meter(reader, pace, charge_bytes)
}
pub(crate) fn bounded(path: &Path, max: usize, pace: Option<&Pacer>) -> io::Result<Vec<u8>> {
    let Some(pace) = pace else {
        return crate::fs_security::read_regular_file_bounded(path, max);
    };
    let f = crate::fs_security::open_regular_file_read(path)?;
    let mut data = Vec::new();
    let mut block = vec![0; 65536];
    let mut reader = Meter(f.take(max as u64 + 1), pace, true);
    loop {
        let n = reader.read(&mut block)?;
        if n == 0 {
            return Ok(data);
        }
        if data.len() + n > max {
            return Err(io::Error::other("compute file exceeds bound"));
        }
        data.extend_from_slice(&block[..n]);
    }
}
struct Meter<'a, R>(R, &'a Pacer, bool);
impl<R: Read> Read for Meter<'_, R> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        if self.1.expired() {
            return Err(io::Error::other(vela_compute::EXHAUSTED));
        }
        let size = buf.len().min(65536);
        let n = self.0.read(&mut buf[..size])?;
        if !self.1.batch(if self.2 { n } else { 0 }) {
            return Err(io::Error::other(vela_compute::EXHAUSTED));
        }
        Ok(n)
    }
}
fn lines(
    reader: impl Read,
    active: bool,
    expected: Option<u64>,
    mut visit: impl FnMut(&str) -> bool,
) -> io::Result<bool> {
    let mut reader = BufReader::with_capacity(65536, reader);
    let mut buf = vec![];
    let mut ok = true;
    let mut total = 0;
    while let Some((n, long)) = read_bounded_line(&mut reader, &mut buf, MAX_OFFLINE_LINE_BYTES)? {
        total += n as u64;
        if long {
            ok = false;
            continue;
        }
        if active && buf.last() != Some(&b'\n') {
            return Ok(ok && expected.is_none());
        }
        if let Ok(s) = std::str::from_utf8(&buf) {
            ok &= visit(s);
        } else {
            ok = false;
        }
    }
    Ok(ok && expected.is_none_or(|v| v == total))
}
fn scan(
    path: &Path,
    meta: Option<&super::SegmentMeta>,
    pace: &Pacer,
    visit: impl FnMut(&str) -> bool,
) -> io::Result<bool> {
    if let Some(m) = meta
        && m.version >= 7
    {
        let trust = m.trust_for(path);
        let ok = lines(
            Meter(sealed(path, m, trust, pace)?, pace, false),
            false,
            None,
            visit,
        )?;
        Ok(ok && trust != MetaTrust::IntegrityMismatch)
    } else if let Some(m) = meta {
        let mut file = TaggedFile::open(path)?;
        let z = zstd::stream::read::Decoder::with_buffer(BufReader::with_capacity(
            65536,
            Meter(&mut file, pace, true),
        ))?;
        let ok = lines(Meter(z, pace, false), false, None, visit)?;
        Ok(ok && m.trust_with(path, || file.finish()) != MetaTrust::IntegrityMismatch)
    } else {
        let (file, len) = layout::open_active_bounded(path)?;
        lines(Meter(file, pace, true), true, len, visit)
    }
}
/// The lines of a version 7 payload. When its index is trusted, every frame is
/// checked, and the payload has to end where its seal says.
fn sealed<'a>(
    path: &Path,
    m: &super::SegmentMeta,
    trust: MetaTrust,
    pace: &'a Pacer,
) -> io::Result<Box<dyn Read + 'a>> {
    let meter = |file| -> Box<dyn Read + 'a> {
        Box::new(BufReader::with_capacity(65536, Meter(file, pace, true)))
    };
    if trust == MetaTrust::Trusted {
        m.sealed_text(path, meter)
    } else {
        crate::unverified_text(path, meter)
    }
}
/// Whether the index of a segment can be trusted. Only a version 5 or 6 index
/// reads the payload for this.
pub(crate) fn verified(path: &Path, m: &super::SegmentMeta, pace: &Pacer) -> bool {
    m.trust_with(path, || {
        let mut file = TaggedFile::open(path)?;
        let mut block = vec![0; 65536];
        while Meter(&mut file, pace, true).read(&mut block)? > 0 {}
        file.finish()
    }) == MetaTrust::Trusted
}
/// One thread without a limit.
#[must_use]
pub fn fast() -> Pacer {
    Pacer::new(
        vela_compute::Limits {
            profile: Some("performance".into()),
            max_threads: Some(1),
            ..Default::default()
        }
        .resolve()
        .unwrap(),
        false,
    )
}
pub fn optimized_scan(dir: &Path, p: &PhysicalPlan) -> Result<Output, FsError> {
    limited_scan(dir, p, &fast())
}
/// Which records to project.
#[derive(Clone, Copy)]
struct Scope<'a> {
    spec: &'a QuerySpec,
    /// `spec` has more than a time.
    filters: bool,
    /// [`push_counts`] has accounted for the blocks that it can.
    counted: bool,
}
impl Scope<'_> {
    fn includes(self, p: &PhysicalPlan, block: &Block) -> bool {
        let (from_ms, to_ms) = bounds(self.spec);
        block.within(from_ms, to_ms) != Some(false)
            && p.intersects(block.min_ts_ms, block.max_ts_ms)
            && !(self.counted && windows(p, block, from_ms, to_ms).is_some())
    }
}

/// Pushes records into the state of a plan.
struct Reduce<'e, 'a>(&'e mut Engine<'a>);
impl columns::Push for Reduce<'_, '_> {
    fn one(&mut self, ts_ms: u64, row: &mut RowSlots) {
        self.0.push(ts_ms, row);
    }
    fn counts(&self) -> bool {
        self.0.ignores_time()
    }
    fn many(&mut self, ts_ms: u64, row: &mut RowSlots, count: u64) {
        self.0.push_many(ts_ms, row, count);
    }
}
/// Hands every record on.
struct Forward<F>(F);
impl<F: FnMut(u64, &mut RowSlots)> columns::Push for Forward<F> {
    fn one(&mut self, ts_ms: u64, row: &mut RowSlots) {
        (self.0)(ts_ms, row);
    }
    fn many(&mut self, ts_ms: u64, row: &mut RowSlots, count: u64) {
        for _ in 0..count {
            (self.0)(ts_ms, &mut row.clone());
        }
    }
}

/// Projects the matching records of one file, line by line.
enum ByLine<'a> {
    /// Only the time has to match.
    Projected(project::Projection<'a>),
    Filtered(Box<vela_core::LineDecoder>, RowSlots),
}
impl<'a> ByLine<'a> {
    fn new(p: &'a PhysicalPlan, what: Scope<'_>) -> Self {
        if what.filters {
            Self::Filtered(Box::default(), p.row())
        } else {
            Self::Projected(project::Projection::new(p))
        }
    }
    fn line(
        &mut self,
        line: &str,
        p: &PhysicalPlan,
        spec: &QuerySpec,
        push: &mut impl columns::Push,
    ) -> bool {
        match self {
            Self::Projected(projection) => projection.line(line, &mut |t, slots| {
                let (from_ms, to_ms) = bounds(spec);
                if (from_ms..=to_ms).contains(&t) {
                    push.one(t, slots);
                }
            }),
            Self::Filtered(decoder, slots) => {
                if line.trim().is_empty() {
                    return true;
                }
                let Some(line) = vela_core::classify(line) else {
                    return false;
                };
                let event = match &line {
                    vela_core::Line::Record(record) => record.event_name.clone(),
                    vela_core::Line::Legacy(row) => row.code.clone(),
                    _ => None,
                };
                if let Some(row) = decoder.accept(line)
                    && spec.matches(&row)
                {
                    slots.project(p, &row, event.as_deref());
                    push.one(row.ts_ms, slots);
                }
                true
            }
        }
    }
    /// Whether every record had its definition.
    fn finish(&self) -> bool {
        match self {
            Self::Projected(_) => true,
            Self::Filtered(decoder, _) => decoder.unresolved() == 0,
        }
    }
}

/// One file, and which of its blocks can have matching records.
struct Source<'a> {
    path: &'a Path,
    meta: Option<&'a super::SegmentMeta>,
    keep: &'a [bool],
}
type Kept = std::collections::HashMap<std::path::PathBuf, Vec<bool>>;
impl<'a> Source<'a> {
    fn of((path, meta): &'a (std::path::PathBuf, super::SegmentMeta), kept: &'a Kept) -> Self {
        Self {
            path,
            meta: Some(meta),
            keep: kept.get(path).map_or(&[], Vec::as_slice),
        }
    }
}

/// Returns whether all that had to be read was intact.
fn project_file(
    from: &Source<'_>,
    p: &PhysicalPlan,
    pace: &Pacer,
    what: Scope<'_>,
    push: &mut impl columns::Push,
) -> bool {
    let &Source { path, meta, keep } = from;
    let spec = what.spec;
    if let Some(m) = meta
        && !what.filters
    {
        let out_of_range = spec.from_ms.is_some_and(|lo| m.max_ts_ms < lo)
            || spec.to_ms.is_some_and(|hi| m.min_ts_ms > hi);
        // Reading a column tells as much as the catalog, and costs less.
        let by_line = m.blocks.as_ref().is_none_or(|b| b.columns.is_none());
        if (out_of_range
            || !p.intersects(m.min_ts_ms, m.max_ts_ms)
            || (by_line
                && p.track.is_none()
                && p.predicate.as_ref().is_some_and(|v| !v.tests.is_empty())
                && Catalog::load(path, m, pace).is_some_and(|c| c.excludes(p))))
            && (m.blocks.is_some() || verified(path, m, pace))
        {
            return true;
        }
    }
    let mut lines = ByLine::new(p, what);
    let Some(blocks) = meta.and_then(|m| m.blocks.as_ref()) else {
        let read = |line: &str| lines.line(line, p, spec, push);
        return scan(path, meta, pace, read).unwrap_or(false) && lines.finish();
    };
    let mut wanted: Vec<bool> = blocks
        .parts
        .iter()
        .zip(keep)
        .map(|(block, keep)| *keep && what.includes(p, block))
        .collect();
    let mut intact = true;
    if let Some(mut columns) = columns::Columnar::new(blocks, p, spec) {
        // All blocks in their order, as it can matter. Once lines have to be
        // decoded, the rest is too.
        for (number, wanted) in wanted.iter_mut().enumerate() {
            if !*wanted {
                continue;
            }
            match columns.block(number, pace, push) {
                Ok(Some(())) => {}
                Ok(None) => break,
                Err(_) if pace.expired() => return false,
                Err(_) => intact = false,
            }
            *wanted = false;
        }
    }
    let read = |line: &str| lines.line(line, p, spec, push);
    let all = !wanted.contains(&true) || scan_blocks(blocks, pace, |n, _| wanted[n], read);
    intact && all && lines.finish()
}
pub fn limited_scan(dir: &Path, p: &PhysicalPlan, pace: &Pacer) -> Result<Output, FsError> {
    limited_scan_range(dir, p, pace, None, None)
}
pub fn limited_scan_range(
    dir: &Path,
    p: &PhysicalPlan,
    pace: &Pacer,
    from_ms: Option<u64>,
    to_ms: Option<u64>,
) -> Result<Output, FsError> {
    let spec = QuerySpec {
        from_ms,
        to_ms,
        ..QuerySpec::default()
    };
    let mut engine = Engine::new(p);
    let mut issues = project_into(dir, p, pace, &spec, &mut engine)?;
    pace.report(&mut issues);
    Ok(engine.finish(issues))
}

fn project_into<'a>(
    dir: &Path,
    p: &'a PhysicalPlan,
    pace: &Pacer,
    spec: &QuerySpec,
    engine: &mut Engine<'a>,
) -> Result<Vec<String>, FsError> {
    dir.read_dir()?;
    let mut listing = layout::list_for_query(dir, Some(pace))?;
    let mut damaged = listing.unreadable;
    // A condition on anything but service, level and time needs the records.
    let counted = uses_counts(p, engine)
        && spec.contains.is_none()
        && spec.code.is_none()
        && spec.field_equals.is_empty()
        && spec.filter.is_none();
    if counted {
        push_counts(&listing.segments, p, spec, engine);
    }
    let what = Scope {
        spec,
        filters: has_filters(spec),
        counted,
    };
    // Do not spend a thread on a segment without anything to read.
    let mut kept = Kept::new();
    listing.segments.retain(|(path, m)| {
        if pace.expired() {
            return false;
        }
        let Some(blocks) = &m.blocks else {
            return !what.filters || m.matches_query(spec) || !verified(path, m, pace);
        };
        let keep = if what.filters {
            let mut broken = false;
            let keep = blocks.select(spec, Some(pace), &mut broken);
            damaged += usize::from(broken);
            keep
        } else {
            vec![true; blocks.parts.len()]
        };
        let mut parts = blocks.parts.iter().zip(&keep);
        let any = parts.any(|(block, keep)| *keep && what.includes(p, block));
        if any {
            kept.insert(path.clone(), keep);
        }
        any
    });
    let source = |segment| Source::of(segment, &kept);
    let local = engine.mergeable();
    let workers = pace.limits.max_threads.min(
        1 + pace
            .limits
            .max_memory_bytes
            .saturating_sub(p.logical.state_bytes)
            / if local {
                p.logical.state_bytes.max(6 << 20)
            } else {
                6 << 20
            },
    );
    // Ordered, bounded projected batches preserve even floating point fold
    // order and Track admission. The caller is one of the scanning threads.
    for chunk in listing.segments.chunks(workers) {
        if pace.expired() {
            break;
        }
        std::thread::scope(|scope| {
            if local {
                let tasks: Vec<_> = chunk[1..]
                    .iter()
                    .map(|segment| {
                        let from = source(segment);
                        scope.spawn(move || {
                            let mut partial = Engine::new(p);
                            let ok = project_file(&from, p, pace, what, &mut Reduce(&mut partial));
                            (partial, ok)
                        })
                    })
                    .collect();
                let from = source(&chunk[0]);
                if !project_file(&from, p, pace, what, &mut Reduce(engine)) && !pace.expired() {
                    damaged += 1;
                }
                for task in tasks {
                    let (part, ok) = task.join().unwrap();
                    damaged += usize::from(!ok && !pace.expired());
                    engine.append(part);
                }
                return;
            }
            let mut pending = vec![];
            for segment in &chunk[1..] {
                let from = source(segment);
                let (tx, rx) = std::sync::mpsc::sync_channel(1);
                let task = scope.spawn(move || {
                    let mut batch = Vec::new();
                    let mut size = 0;
                    let mut forward = Forward(|t, row: &mut RowSlots| {
                        size += 24
                            + row.0.len() * 40
                            + row
                                .0
                                .iter()
                                .map(|s| {
                                    if let vela_compute::Scalar::String(v) = s {
                                        v.len()
                                    } else {
                                        0
                                    }
                                })
                                .sum::<usize>();
                        batch.push((t, row.clone()));
                        if size >= 128 * 1024 {
                            let _ = tx.send(std::mem::take(&mut batch));
                            size = 0;
                        }
                    });
                    let ok = project_file(&from, p, pace, what, &mut forward);
                    if !batch.is_empty() {
                        let _ = tx.send(batch);
                    }
                    ok
                });
                pending.push((rx, task));
            }
            let from = source(&chunk[0]);
            if !project_file(&from, p, pace, what, &mut Reduce(engine)) && !pace.expired() {
                damaged += 1;
            }
            for (rx, task) in pending {
                for batch in rx {
                    if pace.batch(0) {
                        for (t, mut row) in batch {
                            engine.push(t, &mut row);
                        }
                    }
                }
                if !task.join().unwrap_or(false) && !pace.expired() {
                    damaged += 1;
                }
            }
        });
    }
    for path in listing.actives {
        if pace.expired() {
            break;
        }
        // It may have been sealed after it was listed, and is not counted then.
        let sealed = match path.symlink_metadata() {
            Err(err) if err.kind() == io::ErrorKind::NotFound => {
                layout::sealed_since(&path, Some(pace))
            }
            _ => None,
        };
        let (path, meta) = sealed.map_or((path, None), |(path, meta)| (path, Some(meta)));
        let all = meta.as_ref().and_then(|meta| meta.blocks.as_ref());
        let from = Source {
            path: &path,
            meta: meta.as_ref(),
            keep: &all.map_or_else(Vec::new, |blocks| vec![true; blocks.parts.len()]),
        };
        let what = Scope {
            counted: false,
            ..what
        };
        if !project_file(&from, p, pace, what, &mut Reduce(engine)) && !pace.expired() {
            damaged += 1;
        }
    }
    let lower = spec.from_ms.unwrap_or(0).max(from(p));
    Ok(reasons(dir, damaged, lower))
}

/// Physical offsets are in uncompressed bytes, unchanged by segment sealing.
#[derive(Clone, Debug, serde::Serialize, serde::Deserialize, PartialEq, Eq)]
pub struct Position {
    pub generation: u64,
    pub epoch: Option<String>,
    pub start_byte: u64,
    pub end_byte: u64,
    pub last_ordinal: u64,
    #[serde(default)]
    pub marker_byte: u64,
}
/// Stream committed canonical rows with file-local definitions. Strict mode is
/// for forwarding, where an uncommitted active tail must never escape.
pub fn visit_committed(
    dir: &Path,
    from: u64,
    strict: bool,
    pace: &Pacer,
    visit: impl FnMut(&Position, &vela_core::LogRecord, Option<&vela_core::Definition>),
) -> Result<Vec<String>, FsError> {
    visit_committed_matching(dir, from, strict, None, pace, visit)
}

/// Like [`visit_committed`], optionally leaving out sealed records that cannot
/// match `spec`. Positions need not have their bytes then.
pub fn visit_committed_matching(
    dir: &Path,
    from: u64,
    strict: bool,
    spec: Option<&QuerySpec>,
    pace: &Pacer,
    mut visit: impl FnMut(&Position, &vela_core::LogRecord, Option<&vela_core::Definition>),
) -> Result<Vec<String>, FsError> {
    use layout::StoreName;
    let listing = match spec {
        Some(_) => layout::list_for_query(dir, Some(pace))?,
        None => layout::list_paced(dir, Some(pace))?,
    };
    let mut bad = listing.unreadable;
    let mut files = listing
        .segments
        .into_iter()
        .map(|(p, m)| (p, Some(m)))
        .chain(listing.actives.into_iter().map(|p| (p, None)))
        .collect::<Vec<_>>();
    let generation = |p: &Path| match layout::parse_store_name(p.file_name()?.to_str()?)? {
        StoreName::Segment(n) | StoreName::Active(n) => Some(n),
        StoreName::Index(_) => None,
    };
    files.sort_by_key(|(p, _)| generation(p));
    for (mut path, mut meta) in files {
        if pace.expired() {
            break;
        }
        let gen_num = generation(&path).unwrap_or(0);
        if let Some(spec) = spec {
            if meta.is_none()
                && !path.exists()
                && let Some((sealed, index)) = layout::sealed_since(&path, Some(pace))
            {
                (path, meta) = (sealed, Some(index));
            }
            if let Some(blocks) = meta.as_ref().and_then(|meta| meta.blocks.clone()) {
                let mut damaged = false;
                let keep = blocks.select(spec, Some(pace), &mut damaged);
                bad += usize::from(damaged);
                if !keep.contains(&true) {
                    continue;
                }
                if let Some(records) = blocks.records_in_columns() {
                    let wanted = Wanted {
                        keep,
                        records,
                        test: crate::LinePrefilter::from_query(spec).rows,
                    };
                    bad += usize::from(
                        !visit_columns(&blocks, &wanted, gen_num, pace, &mut visit)
                            && !pace.expired(),
                    );
                    continue;
                }
                // All of it is read by its own index.
                meta = layout::read_index(dir, gen_num, Some(pace));
                if meta.is_none() {
                    bad += 1;
                    continue;
                }
            } else if let Some(m) = &meta
                && m.version >= 7
                && m.trust_for(&path) == MetaTrust::Trusted
                && !m.matches_query(spec)
            {
                continue;
            }
        }
        let ok = visit_file(&path, meta.as_ref(), gen_num, strict, pace, &mut visit);
        if pace.expired() {
            break;
        }
        bad += usize::from(!ok?);
    }
    let mut reasons = reasons(dir, bad, from);
    pace.report(&mut reasons);
    Ok(reasons)
}

/// What to read of a columnar segment.
struct Wanted {
    keep: Vec<bool>,
    /// In each block.
    records: Vec<usize>,
    test: crate::col::file::RowTest,
}

/// As [`visit_file`], but only those records that may be wanted. Returns
/// `false` if a block that was needed is damaged.
fn visit_columns(
    blocks: &Blocks,
    wanted: &Wanted,
    generation: u64,
    pace: &Pacer,
    visit: &mut impl FnMut(&Position, &vela_core::LogRecord, Option<&vela_core::Definition>),
) -> bool {
    use vela_core::Line;
    let Ok(mut reader) = blocks.reader() else {
        return false;
    };
    let mut pos = Position {
        marker_byte: 0,
        generation,
        epoch: None,
        start_byte: 0,
        end_byte: 0,
        last_ordinal: 0,
    };
    let mut defs = std::collections::BTreeMap::new();
    // The ordinal that the first record of the block has, or would have.
    let mut first = 0_u64;
    let last = wanted.keep.iter().rposition(|&keep| keep).unwrap_or(0);
    for (number, &records) in wanted.records.iter().enumerate().take(last + 1) {
        if !pace.batch(0) {
            return false;
        }
        // An epoch starts the count again, so each has to be seen.
        let mut epochs = Vec::new();
        let Ok(marks) = reader.marks(number) else {
            return false;
        };
        for (before, mark) in marks {
            if let Some(Line::Epoch(epoch, start)) = vela_core::classify(&mark) {
                epochs.push((before as u64, epoch, start));
            }
        }
        let mut epochs = epochs.into_iter().peekable();
        // Records before the current epoch in this block.
        let mut skipped = 0;
        if wanted.keep[number] {
            let Ok(text) = reader.read_matching(number, Some(&wanted.test)) else {
                return false;
            };
            if text.reset {
                defs.clear();
            }
            for line in text.definitions {
                if let Some(Line::Definition(id, def)) = vela_core::classify(line) {
                    defs.insert(id, def);
                }
            }
            let mut others = 0;
            for (at, line) in text.lines.lines().enumerate() {
                let at = text.numbers.as_ref().map_or(at, |all| all[at] as usize);
                if at % 256 == 255 && !pace.batch(0) {
                    return false;
                }
                let record = match vela_core::classify(line) {
                    Some(Line::Record(record)) => record,
                    Some(Line::Legacy(row)) => {
                        vela_core::LogRecord::from_row(&row, row.ts_ms.saturating_mul(1_000_000))
                    }
                    Some(Line::Definition(id, def)) => {
                        defs.insert(id, def);
                        others += 1;
                        continue;
                    }
                    Some(_) => {
                        others += 1;
                        continue;
                    }
                    None if line.trim().is_empty() => {
                        others += 1;
                        continue;
                    }
                    None => return false,
                };
                let row = (at - others) as u64;
                while let Some((before, epoch, start)) = epochs.next_if(|next| next.0 <= row) {
                    (skipped, first) = (before, start);
                    pos.epoch = Some(epoch);
                }
                let Some(ordinal) = first.checked_add(row - skipped) else {
                    return false;
                };
                pos.last_ordinal = ordinal;
                let def = record.res.and_then(|id| defs.get(&id));
                if record.res.is_some() && def.is_none() {
                    return false;
                }
                visit(&pos, &record, def);
            }
        }
        for (before, epoch, start) in epochs {
            (skipped, first) = (before, start);
            pos.epoch = Some(epoch);
        }
        let Some(next) = first.checked_add(records as u64 - skipped) else {
            return false;
        };
        first = next;
    }
    true
}

/// Read one generation in ordinal order. Returns `false` when it is damaged.
pub(crate) fn visit_file(
    path: &Path,
    meta: Option<&super::SegmentMeta>,
    generation: u64,
    strict: bool,
    pace: &Pacer,
    mut visit: impl FnMut(&Position, &vela_core::LogRecord, Option<&vela_core::Definition>),
) -> Result<bool, FsError> {
    use vela_core::Line;
    let mut pos = Position {
        marker_byte: 0,
        generation,
        epoch: None,
        start_byte: 0,
        end_byte: 0,
        last_ordinal: 0,
    };
    let mut defs = std::collections::BTreeMap::new();
    let mut ordinal = 0;
    let mut read = |s: &str| {
        pos.start_byte = pos.end_byte;
        pos.end_byte += s.len() as u64;
        if s.trim().is_empty() {
            return true;
        }
        let rec = match vela_core::classify(s) {
            Some(Line::Definition(id, d)) => {
                if defs.len() >= vela_core::MAX_FILE_DEFS {
                    return false;
                }
                defs.insert(id, d);
                return true;
            }
            Some(Line::Epoch(epoch, start)) => {
                pos.marker_byte = pos.start_byte;
                pos.epoch = Some(epoch);
                ordinal = start;
                return true;
            }
            Some(Line::UnknownKind) => return true,
            Some(Line::Legacy(r)) => {
                vela_core::LogRecord::from_row(&r, r.ts_ms.saturating_mul(1_000_000))
            }
            Some(Line::Record(r)) => r,
            None => return false,
        };
        pos.last_ordinal = ordinal;
        let Some(next) = ordinal.checked_add(1) else {
            return false;
        };
        ordinal = next;
        let def = rec.res.and_then(|id| defs.get(&id));
        if rec.res.is_some() && def.is_none() {
            return false;
        }
        visit(&pos, &rec, def);
        true
    };
    Ok(
        if let Some(m) = meta
            && m.version >= 7
        {
            let trust = m.trust_for(path);
            trust == MetaTrust::Trusted
                && lines(
                    Meter(sealed(path, m, trust, pace)?, pace, false),
                    false,
                    Some(m.raw_bytes),
                    &mut read,
                )?
        } else if let Some(m) = meta {
            let mut tagged = TaggedFile::open(path)?;
            let mut file = tagged.file.try_clone()?;
            io::copy(&mut Meter(&mut tagged, pace, true), &mut io::sink())?;
            if m.trust_with(path, || tagged.finish()) == MetaTrust::Trusted {
                use std::io::Seek;
                file.rewind()?;
                lines(
                    Meter(
                        zstd::stream::read::Decoder::new(Meter(file, pace, true))?,
                        pace,
                        false,
                    ),
                    false,
                    Some(m.raw_bytes),
                    &mut read,
                )?
            } else {
                false
            }
        } else {
            let (file, len) = layout::open_active_bounded(path)?;
            if strict && len.is_none() {
                false
            } else {
                lines(Meter(file, pace, true), true, len, &mut read)?
            }
        },
    )
}
