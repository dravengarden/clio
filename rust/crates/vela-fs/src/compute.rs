//! Offline scans. Index hints are necessary conditions only. No substring
//! test is sound for arbitrary escaped JSON keys or values.
mod catalog;
mod project;
use super::{
    FsError, MAX_OFFLINE_LINE_BYTES, MetaTrust, TaggedFile, layout, pruned_watermark_checked,
    read_bounded_line, scan_lines,
};
pub use catalog::Catalog;
use std::io::Read;
use std::{
    io::{self, BufReader},
    ops::ControlFlow,
    path::Path,
};
use vela_compute::{Engine, Output, PhysicalPlan};
pub use vela_compute::{Limits, Pacer};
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
/// [`crate::visit_dir`], with the gaps in words.
pub fn visit_matching(
    dir: &Path,
    spec: &QuerySpec,
    need: crate::Need<'_>,
    visit: impl FnMut(&Row),
) -> Result<Vec<String>, FsError> {
    let unreadable = crate::scan_matching(dir, spec, need, visit)?;
    Ok(reasons(dir, unreadable, spec.from_ms.unwrap_or(0)))
}
fn decode_file(
    path: &Path,
    meta: Option<&super::SegmentMeta>,
    pace: &Pacer,
    mut visit: impl FnMut(Row, Option<String>, u64),
) -> bool {
    let mut decoder = vela_core::LineDecoder::default();
    let ok = scan(path, meta, pace, |s| {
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
    })
    .unwrap_or(false);
    ok && decoder.unresolved() == 0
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
impl Catalog {
    /// Source chains expose the compatibility code as the event name.
    pub fn observe_source(&mut self, row: &Row) {
        self.observe(row, row.code.as_deref());
    }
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
    let mut issues = scan_into(dir, p, pace, spec, &mut engine)?;
    pace.report(&mut issues);
    Ok(engine.finish(issues))
}

/// Share one reduction state, including Track and group admission, across services.
pub fn data_scan(
    dir: &Path,
    p: &PhysicalPlan,
    pace: &Pacer,
    spec: &QuerySpec,
) -> Result<Output, FsError> {
    let mut engine = Engine::new(p);
    let mut issues = super::visit_log_streams(dir, Some(pace), |path| {
        scan_into(path, p, pace, spec, &mut engine)
    })?;
    pace.report(&mut issues);
    Ok(engine.finish(issues))
}

fn scan_into<'a>(
    dir: &Path,
    p: &'a PhysicalPlan,
    pace: &Pacer,
    spec: &QuerySpec,
    engine: &mut Engine<'a>,
) -> Result<Vec<String>, FsError> {
    if !has_filters(spec) {
        return project_into(dir, p, pace, spec.from_ms, spec.to_ms, engine);
    }
    let mut slots = p.row();
    let lower = spec.from_ms.unwrap_or(0).max(from(p));
    filtered_history(dir, lower, pace, spec, |row, event, _| {
        if spec.matches(row) {
            slots.project(p, row, event);
            engine.push(row.ts_ms, &mut slots);
        }
    })
}

pub fn data_schema(
    dir: &Path,
    pace: &Pacer,
    spec: &QuerySpec,
) -> Result<(Catalog, Vec<String>), FsError> {
    let mut fields = Catalog::default();
    let issues = super::visit_log_streams(dir, Some(pace), |path| {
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
    let observe = |catalog: &mut Catalog, row: &Row, event: Option<&str>| {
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
                let mut c = Catalog::default();
                let ok = decode_file(path, Some(m), pace, |r, e, _| {
                    observe(&mut c, &r, e.as_deref());
                });
                (c, ok)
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
        let ok = decode_file(&path, None, pace, |r, e, _| {
            observe(&mut fields, &r, e.as_deref());
        });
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
    mut visit: impl FnMut(&Row, Option<&str>, u64),
) -> Result<Vec<String>, FsError> {
    dir.read_dir()?;
    let mut listing = layout::list_paced(dir, Some(pace))?;
    listing
        .segments
        .retain(|(path, m)| !pace.expired() && (m.matches_query(spec) || !verified(path, m, pace)));
    let mut unreadable = listing.unreadable;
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
                    let ok = decode_file(path, Some(m), pace, |r, e, t| {
                        size += 512 + super::serialized_row_bytes(&r) * 4;
                        batch.push((r, e, t));
                        if size >= 131_072 {
                            let _ = tx.send(std::mem::take(&mut batch));
                            size = 0;
                        }
                    });
                    if !batch.is_empty() {
                        let _ = tx.send(batch);
                    }
                    ok
                });
                tasks.push((rx, task));
            }
            let (path, m) = &chunk[0];
            let ok = decode_file(path, Some(m), pace, |r, e, t| visit(&r, e.as_deref(), t));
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
    for path in listing.actives {
        if pace.expired() {
            break;
        }
        let ok = decode_file(&path, None, pace, |r, e, t| visit(&r, e.as_deref(), t));
        unreadable += usize::from(!ok && !pace.expired());
    }
    Ok(reasons(dir, unreadable, lower))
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
    let counts = scan_lines(
        dir,
        |_| true,
        |row, _| {
            slots.project(p, row, None);
            engine.push(row.ts_ms, &mut slots);
            ControlFlow::Continue(())
        },
    )?;
    Ok(engine.finish(reasons(dir, counts.unreadable, from(p))))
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
    if let Some(m) = meta {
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
pub(super) fn verified(path: &Path, m: &super::SegmentMeta, pace: &Pacer) -> bool {
    m.trust_with(path, || {
        let mut file = TaggedFile::open(path)?;
        let mut block = vec![0; 65536];
        while Meter(&mut file, pace, true).read(&mut block)? > 0 {}
        file.finish()
    }) == MetaTrust::Trusted
}
fn fast() -> Pacer {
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
fn project_file_range(
    path: &Path,
    m: Option<&super::SegmentMeta>,
    p: &PhysicalPlan,
    pace: &Pacer,
    from_ms: Option<u64>,
    to_ms: Option<u64>,
    mut push: impl FnMut(u64, &mut vela_compute::RowSlots),
) -> bool {
    if let Some(m) = m {
        let out_of_range =
            from_ms.is_some_and(|lo| m.max_ts_ms < lo) || to_ms.is_some_and(|hi| m.min_ts_ms > hi);
        if (out_of_range
            || !p.intersects(m.min_ts_ms, m.max_ts_ms)
            || (p.track.is_none()
                && p.predicate.as_ref().is_some_and(|v| !v.tests.is_empty())
                && Catalog::load(path, m, pace).is_some_and(|c| c.excludes(p))))
            && verified(path, m, pace)
        {
            return true;
        }
    }
    let mut projection = project::Projection::new(p);
    scan(path, m, pace, |s| {
        projection.line(s, &mut |t, slots| {
            if from_ms.is_some_and(|lo| t < lo) || to_ms.is_some_and(|hi| t > hi) {
                return;
            }
            push(t, slots);
        })
    })
    .unwrap_or(false)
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
    let mut engine = Engine::new(p);
    let mut issues = project_into(dir, p, pace, from_ms, to_ms, &mut engine)?;
    pace.report(&mut issues);
    Ok(engine.finish(issues))
}

fn project_into<'a>(
    dir: &Path,
    p: &'a PhysicalPlan,
    pace: &Pacer,
    from_ms: Option<u64>,
    to_ms: Option<u64>,
    engine: &mut Engine<'a>,
) -> Result<Vec<String>, FsError> {
    dir.read_dir()?;
    let listing = layout::list_paced(dir, Some(pace))?;
    let mut damaged = listing.unreadable;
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
                    .map(|(path, m)| {
                        scope.spawn(move || {
                            let mut partial = Engine::new(p);
                            let ok = project_file_range(
                                path,
                                Some(m),
                                p,
                                pace,
                                from_ms,
                                to_ms,
                                |t, row| partial.push(t, row),
                            );
                            (partial, ok)
                        })
                    })
                    .collect();
                let (path, m) = &chunk[0];
                if !project_file_range(path, Some(m), p, pace, from_ms, to_ms, |t, row| {
                    engine.push(t, row);
                }) && !pace.expired()
                {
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
            for (path, m) in &chunk[1..] {
                let (tx, rx) = std::sync::mpsc::sync_channel(1);
                let task = scope.spawn(move || {
                    let mut batch = Vec::new();
                    let mut size = 0;
                    let ok =
                        project_file_range(path, Some(m), p, pace, from_ms, to_ms, |t, row| {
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
                    if !batch.is_empty() {
                        let _ = tx.send(batch);
                    }
                    ok
                });
                pending.push((rx, task));
            }
            let (path, m) = &chunk[0];
            if !project_file_range(path, Some(m), p, pace, from_ms, to_ms, |t, row| {
                engine.push(t, row);
            }) && !pace.expired()
            {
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
        if !project_file_range(&path, None, p, pace, from_ms, to_ms, |t, row| {
            engine.push(t, row);
        }) && !pace.expired()
        {
            damaged += 1;
        }
    }
    let lower = from_ms.map_or_else(|| from(p), |lo| lo.max(from(p)));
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
    visit: impl FnMut(&Position, &vela_core::LogRecord, Option<&vela_core::Definition>),
) -> Result<Vec<String>, FsError> {
    visit_committed_from(dir, from, strict, 0, visit)
}

/// Check the stored marker rather than comparing the newest writer epoch.
/// A later reopen can append another marker without invalidating this one.
pub fn checkpoint_present(dir: &Path, pos: &Position) -> io::Result<bool> {
    use std::io::{BufRead, Seek, SeekFrom};
    let path = dir.join(layout::active_name(pos.generation));
    if !path.try_exists()? {
        return dir.join(layout::idx_name(pos.generation)).try_exists();
    }
    let (file, len) = layout::open_active_bounded(&path)?;
    if len.is_none_or(|end| end < pos.end_byte) {
        return Ok(false);
    }
    let Some(epoch) = &pos.epoch else {
        return Ok(true);
    };
    let mut f = file.into_inner();
    f.seek(SeekFrom::Start(pos.marker_byte))?;
    let mut s = String::new();
    BufReader::new(f.take(pos.end_byte.saturating_sub(pos.marker_byte).min(256)))
        .read_line(&mut s)?;
    Ok(matches!(vela_core::classify(&s),Some(vela_core::Line::Epoch(e,_)) if e==*epoch))
}
pub fn visit_committed_from(
    dir: &Path,
    from: u64,
    strict: bool,
    generation_floor: u64,
    mut visit: impl FnMut(&Position, &vela_core::LogRecord, Option<&vela_core::Definition>),
) -> Result<Vec<String>, FsError> {
    use layout::StoreName;
    let listing = layout::list(dir)?;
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
    for (path, meta) in files {
        let generation = generation(&path).unwrap_or(0);
        if generation < generation_floor {
            continue;
        }
        let ok = visit_file(&path, meta.as_ref(), generation, strict, &mut visit)?;
        bad += usize::from(!ok);
    }
    Ok(reasons(dir, bad, from))
}

/// Read one generation in ordinal order. Returns `false` when it is damaged.
pub(crate) fn visit_file(
    path: &Path,
    meta: Option<&super::SegmentMeta>,
    generation: u64,
    strict: bool,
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
    Ok(if let Some(m) = meta {
        let tagged = TaggedFile::open(path)?;
        let mut file = tagged.file.try_clone()?;
        if m.trust_with(path, || tagged.finish()) == MetaTrust::Trusted {
            use std::io::Seek;
            file.rewind()?;
            lines(
                zstd::stream::read::Decoder::new(file)?,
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
            lines(file, true, len, &mut read)?
        }
    })
}
