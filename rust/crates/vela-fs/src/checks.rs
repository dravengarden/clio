//! `vela maintain --verify`: read sealed segments in full, on demand.
//!
//! Queries verify the checksum of every frame that they read, and a block that
//! they skip cannot change their answer. A full read therefore only finds damage
//! that no query has read yet. It records nothing, and needs no owner lock.

use crate::{FsError, MetaTrust, SegmentMeta, fs_security, layout, seal};
use serde::{Deserialize, Serialize};
use std::io::{self, BufRead, BufReader, Read};
use std::path::Path;
use vela_compute::Pacer;

/// Where earlier versions remembered their daily checks. Readers ignore it,
/// and the owner deletes it when it opens the stream.
pub(crate) const CHECKS_FILE: &str = "checks.json";

/// How long a half of a segment has to stay alone to be an orphan: sealing and
/// reclamation leave one half alone only between two file operations.
const ORPHAN_SETTLE: std::time::Duration = std::time::Duration::from_millis(500);

/// What a full read of sealed segments found.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct VerifyReport {
    pub segments: usize,
    pub bytes: u64,
    /// Generations that do not match their index.
    pub damaged: Vec<u64>,
    /// Generations with only a payload or only an index, and no raw copy,
    /// which queries count as missing input.
    #[serde(default)]
    pub orphans: Vec<u64>,
}

/// Read all sealed segments of `dir` in full, at the pace of `pace`, and
/// compare each with its index.
pub fn verify_dir(dir: &Path, pace: &Pacer) -> Result<VerifyReport, FsError> {
    let mut numbers = std::collections::BTreeSet::new();
    for entry in std::fs::read_dir(dir)? {
        if let Some(layout::StoreName::Segment(n) | layout::StoreName::Index(n)) = entry?
            .file_name()
            .to_str()
            .and_then(layout::parse_store_name)
        {
            numbers.insert(n);
        }
    }
    let mut report = VerifyReport::default();
    let mut alone = Vec::new();
    for n in numbers {
        let payload = dir.join(layout::seg_name(n));
        let index = dir.join(layout::idx_name(n));
        // The index completes a segment, and a segment can be reclaimed while
        // it is read.
        let exists = || {
            payload
                .symlink_metadata()
                .ok()
                .zip(index.symlink_metadata().ok())
        };
        if exists().is_none() {
            alone.push(n);
            continue;
        }
        let intact = layout::read_meta(&index).is_some_and(|meta| intact(&payload, &meta, pace));
        if pace.expired() {
            return Err(io::Error::other(vela_compute::EXHAUSTED).into());
        }
        let Some((file, _)) = exists() else {
            alone.push(n);
            continue;
        };
        report.segments += 1;
        report.bytes += file.len();
        if !intact {
            report.damaged.push(n);
        }
    }
    report.orphans = orphans(dir, alone);
    Ok(report)
}

/// Those of `numbers` that still have only one half of a segment and no raw
/// copy after a while, unlike a generation being sealed (whose raw copy stays
/// until its index is written) or being reclaimed (both halves go at once).
fn orphans(dir: &Path, numbers: Vec<u64>) -> Vec<u64> {
    let alone = |n: &u64| {
        let present = |name: String| dir.join(name).symlink_metadata().is_ok();
        present(layout::seg_name(*n)) != present(layout::idx_name(*n))
            && !present(layout::active_name(*n))
    };
    let numbers: Vec<_> = numbers.into_iter().filter(alone).collect();
    if numbers.is_empty() {
        return numbers;
    }
    std::thread::sleep(ORPHAN_SETTLE);
    numbers.into_iter().filter(alone).collect()
}

/// Whether the payload at `path` is the one that `meta` describes.
fn intact(path: &Path, meta: &SegmentMeta, pace: &Pacer) -> bool {
    if meta.version < 7 {
        // An index from before payload hashes has nothing to compare with.
        return meta.trust_with(path, || {
            let mut file = crate::TaggedFile::open(path)?;
            io::copy(&mut Paced(&mut file, pace), &mut io::sink())?;
            file.finish()
        }) != MetaTrust::IntegrityMismatch;
    }
    let read = || -> io::Result<bool> {
        if meta.trust_for(path) != MetaTrust::Trusted {
            return Ok(false);
        }
        let Some(expected) = meta.expected_trailer() else {
            return Ok(false);
        };
        let file = fs_security::open_regular_file_read(path)?;
        let frames = seal::Frames::new(Paced(file, pace), expected)?;
        let (bytes, records) = count(BufReader::with_capacity(65536, frames))?;
        Ok(bytes == meta.raw_bytes && records == meta.record_count)
    };
    read().unwrap_or(false)
}

/// Bytes and records of a generation.
fn count(mut reader: impl BufRead) -> io::Result<(u64, u64)> {
    let (mut bytes, mut records) = (0, 0);
    let mut line = Vec::new();
    loop {
        line.clear();
        let n = reader.read_until(b'\n', &mut line)?;
        if n == 0 {
            return Ok((bytes, records));
        }
        bytes += n as u64;
        let text = std::str::from_utf8(&line)
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "not UTF-8"))?
            .trim_end_matches(['\r', '\n']);
        let definition = (text.contains("\"vela_def\"") || text.contains("\"clio_def\""))
            && matches!(
                vela_core::classify(text),
                Some(
                    vela_core::Line::Definition(..)
                        | vela_core::Line::Epoch(..)
                        | vela_core::Line::UnknownKind
                )
            );
        // As sealing: a blank line is no record.
        records += u64::from(!text.trim().is_empty() && !definition);
    }
}

struct Paced<'a, R>(R, &'a Pacer);
impl<R: Read> Read for Paced<'_, R> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        let size = buf.len().min(65536);
        let n = self.0.read(&mut buf[..size])?;
        if !self.1.batch(n) {
            return Err(io::Error::other(vela_compute::EXHAUSTED));
        }
        Ok(n)
    }
}
