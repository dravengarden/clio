//! Offline scans. Index hints are necessary conditions only. No substring
//! test is sound for arbitrary escaped JSON keys or values.
mod project;
use super::{
    FsError, MAX_OFFLINE_LINE_BYTES, MetaTrust, StoreFile, TaggedFile, layout,
    pruned_watermark_checked, read_bounded_line, scan_lines, stream_store_file_lines,
};
use clio_compute::{Engine, Output, PhysicalPlan};
use clio_core::Row;
use std::{
    io::{self, BufReader},
    ops::ControlFlow,
    path::Path,
};

fn reasons(dir: &Path, unreadable: usize, from: u64) -> Vec<String> {
    let mut issues = vec![];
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
    visit_history(dir, lower, |row, event, _| visit(row, event))
}
pub fn visit_history(
    dir: &Path,
    lower: u64,
    mut visit: impl FnMut(&Row, Option<&str>, u64),
) -> Result<Vec<String>, FsError> {
    dir.read_dir()?;
    let listing = layout::list(dir)?;
    let mut unreadable = listing.unreadable;
    let files = listing
        .segments
        .into_iter()
        .map(|(path, meta)| (path, Some(meta)))
        .chain(listing.actives.into_iter().map(|p| (p, None)));
    for (path, meta) in files {
        let mut ok = meta
            .as_ref()
            .is_none_or(|m| m.trust_for(&path) != MetaTrust::IntegrityMismatch);
        let file = StoreFile {
            path,
            compressed: meta.is_some(),
            file_order: (0, 0),
            meta: None,
        };
        let mut decoder = clio_core::LineDecoder::default();
        ok &= stream_store_file_lines(&file, |s| {
            if s.trim().is_empty() {
                return;
            }
            let Some(line) = clio_core::classify(s) else {
                ok = false;
                return;
            };
            let (event, received) = if let clio_core::Line::Record(r) = &line {
                (r.event_name.clone(), r.received_unix_nano / 1_000_000)
            } else {
                (None, 0)
            };
            if let Some(row) = decoder.accept(line) {
                visit(
                    &row,
                    event.as_deref(),
                    if received == 0 { row.ts_ms } else { received },
                );
            }
        });
        if !ok || decoder.unresolved() > 0 {
            unreadable += 1;
        }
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

fn segment(
    path: &Path,
    meta: &super::SegmentMeta,
    projection: &mut project::Projection,
    engine: &mut Engine,
) -> io::Result<bool> {
    let mut file = TaggedFile::open(path)?;
    let mut ok = true;
    {
        let mut reader = BufReader::new(zstd::stream::read::Decoder::new(&mut file)?);
        let mut buf = vec![];
        while let Some((_, too_long)) =
            read_bounded_line(&mut reader, &mut buf, MAX_OFFLINE_LINE_BYTES)?
        {
            if too_long {
                ok = false;
                continue;
            }
            if let Ok(s) = std::str::from_utf8(&buf) {
                ok &= projection.line(s.trim_end_matches(['\r', '\n']), engine);
            } else {
                ok = false;
            }
        }
    }
    Ok(ok && meta.trust_with(path, || file.finish()) != MetaTrust::IntegrityMismatch)
}
pub fn optimized_scan(dir: &Path, p: &PhysicalPlan) -> Result<Output, FsError> {
    dir.read_dir()?;
    let listing = layout::list(dir)?;
    let mut engine = Engine::new(p);
    let mut damaged = listing.unreadable;
    for (path, meta) in listing.segments {
        if !p.intersects(meta.min_ts_ms, meta.max_ts_ms) && meta.is_trusted_for(&path) {
            continue;
        }
        if !segment(&path, &meta, &mut project::Projection::new(p), &mut engine).unwrap_or(false) {
            damaged += 1;
        }
    }
    for path in listing.actives {
        let mut projection = project::Projection::new(p);
        let mut ok = true;
        let file = StoreFile {
            path,
            compressed: false,
            file_order: (0, 0),
            meta: None,
        };
        if !stream_store_file_lines(&file, |s| ok &= projection.line(s, &mut engine)) || !ok {
            damaged += 1;
        }
    }
    Ok(engine.finish(reasons(dir, damaged, from(p))))
}
