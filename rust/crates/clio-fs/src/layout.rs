//! Directory layout: v2 numbered files plus read-only v1 compatibility.
//!
//! v2 (written by this crate):
//! - `active-<n>.jsonl` — appended by the single owner, never renamed
//! - `seg-<n>.jsonl.zst` + `seg-<n>.idx.json` — the index rename completes a segment
//!
//! v1 (read-only): `active.jsonl` and `seg-<min>-<max>-<seq>.jsonl.zst` with
//! `.meta.json` sidecars. Payload names are always derived from the sidecar's own
//! file name; the sidecar's `file` field is never trusted.

use crate::{FsError, SegmentMeta};
use std::fs;
use std::io::{self, Read};
use std::path::{Path, PathBuf};

pub(crate) const V1_ACTIVE: &str = "active.jsonl";
pub(crate) const LOCK_FILE: &str = "owner.lock";

#[must_use]
pub(crate) fn active_name(n: u64) -> String {
    format!("active-{n:020}.jsonl")
}

#[must_use]
pub(crate) fn seg_name(n: u64) -> String {
    format!("seg-{n:020}.jsonl.zst")
}

#[must_use]
pub(crate) fn idx_name(n: u64) -> String {
    format!("seg-{n:020}.idx.json")
}

/// A recognized v2 file name.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum V2Name {
    Active(u64),
    Segment(u64),
    Index(u64),
}

fn parse_number(digits: &str) -> Option<u64> {
    if digits.len() == 20 && digits.bytes().all(|b| b.is_ascii_digit()) {
        digits.parse().ok()
    } else {
        None
    }
}

#[must_use]
pub fn parse_v2(name: &str) -> Option<V2Name> {
    if let Some(rest) = name.strip_prefix("active-") {
        return rest
            .strip_suffix(".jsonl")
            .and_then(parse_number)
            .map(V2Name::Active);
    }
    let rest = name.strip_prefix("seg-")?;
    if let Some(d) = rest.strip_suffix(".jsonl.zst") {
        return parse_number(d).map(V2Name::Segment);
    }
    rest.strip_suffix(".idx.json")
        .and_then(parse_number)
        .map(V2Name::Index)
}

/// v1 sidecar name `seg-<16 digits>-<16 digits>-<4 digits>.meta.json` → payload name.
#[must_use]
pub(crate) fn v1_payload_for_meta(meta_name: &str) -> Option<String> {
    let stem = meta_name.strip_suffix(".meta.json")?;
    let rest = stem.strip_prefix("seg-")?;
    let parts: Vec<&str> = rest.split('-').collect();
    let ok = parts.len() == 3
        && parts[0].len() == 16
        && parts[1].len() == 16
        && parts[2].len() == 4
        && parts.iter().all(|p| p.bytes().all(|b| b.is_ascii_digit()));
    ok.then(|| format!("{stem}.jsonl.zst"))
}

/// One readable input of a store directory.
#[derive(Debug, Clone)]
pub enum Source {
    /// A complete compressed segment (v2 or v1) with its index.
    Segment { path: PathBuf, meta: SegmentMeta },
    /// An uncompressed active file (v2 `active-<n>` or v1 `active.jsonl`); read up to
    /// its last newline.
    Active { path: PathBuf },
}

/// Snapshot of what a reader should scan, each record exactly once.
#[derive(Debug, Default)]
pub struct Listing {
    pub segments: Vec<(PathBuf, SegmentMeta)>,
    pub actives: Vec<PathBuf>,
    /// Highest v2 file number seen in any state.
    pub max_n: Option<u64>,
    /// Segments whose index could not be read (their records are not listed).
    pub unreadable: usize,
}

impl Listing {
    #[must_use]
    pub fn sources(&self) -> Vec<Source> {
        let mut out: Vec<Source> = self
            .segments
            .iter()
            .map(|(path, meta)| Source::Segment {
                path: path.clone(),
                meta: meta.clone(),
            })
            .collect();
        out.extend(
            self.actives
                .iter()
                .map(|path| Source::Active { path: path.clone() }),
        );
        out
    }
}

fn read_meta(path: &Path) -> Option<SegmentMeta> {
    let bytes = fs::read(path).ok()?;
    serde_json::from_slice(&bytes).ok()
}

/// List a store directory (v2 and v1 layouts). A v2 generation is read from its
/// segment once the index exists, otherwise from its active file, never both.
pub fn list(dir: &Path) -> Result<Listing, FsError> {
    let mut listing = Listing::default();
    let entries = match fs::read_dir(dir) {
        Ok(e) => e,
        Err(err) if err.kind() == io::ErrorKind::NotFound => return Ok(listing),
        Err(err) => return Err(err.into()),
    };
    let mut actives = Vec::new();
    let mut indexes = Vec::new();
    let mut v1_metas = Vec::new();
    let mut v1_active = None;
    for entry in entries {
        let entry = entry?;
        let Ok(name) = entry.file_name().into_string() else {
            continue;
        };
        match parse_v2(&name) {
            Some(V2Name::Active(n)) => {
                actives.push(n);
                listing.max_n = Some(listing.max_n.map_or(n, |m| m.max(n)));
            }
            Some(V2Name::Index(n)) => {
                indexes.push(n);
                listing.max_n = Some(listing.max_n.map_or(n, |m| m.max(n)));
            }
            Some(V2Name::Segment(n)) => {
                listing.max_n = Some(listing.max_n.map_or(n, |m| m.max(n)));
            }
            None if name == V1_ACTIVE => v1_active = Some(dir.join(&name)),
            None => {
                if let Some(payload) = v1_payload_for_meta(&name) {
                    v1_metas.push((name, payload));
                }
            }
        }
    }
    let complete: std::collections::BTreeSet<u64> = indexes
        .iter()
        .copied()
        .filter(|n| dir.join(seg_name(*n)).exists())
        .collect();
    for n in &complete {
        if let Some(meta) = read_meta(&dir.join(idx_name(*n))) {
            listing.segments.push((dir.join(seg_name(*n)), meta));
        } else {
            listing.unreadable += 1;
        }
    }
    for (meta_name, payload) in v1_metas {
        let payload_path = dir.join(&payload);
        if !payload_path.exists() {
            continue;
        }
        if let Some(meta) = read_meta(&dir.join(&meta_name)) {
            listing.segments.push((payload_path, meta));
        } else {
            listing.unreadable += 1;
        }
    }
    listing
        .segments
        .sort_by_key(|(_, m)| (m.min_ts_ms, m.max_ts_ms));
    if let Some(p) = v1_active {
        listing.actives.push(p);
    }
    actives.sort_unstable();
    for n in actives {
        if !complete.contains(&n) {
            listing.actives.push(dir.join(active_name(n)));
        }
    }
    Ok(listing)
}

/// The completed segment that replaced a v2 active file, if any.
pub(crate) fn segment_for_active(active: &Path) -> Option<PathBuf> {
    let name = active.file_name()?.to_str()?;
    let Some(V2Name::Active(n)) = parse_v2(name) else {
        return None;
    };
    let dir = active.parent()?;
    dir.join(idx_name(n))
        .exists()
        .then(|| dir.join(seg_name(n)))
}

/// Read an active file up to (and including) its last newline. A trailing partial
/// line — a write in progress or a crash mid-write — is ignored.
pub(crate) fn read_complete_lines(path: &Path) -> io::Result<Vec<u8>> {
    let mut bytes = Vec::new();
    fs::File::open(path)?.read_to_end(&mut bytes)?;
    match bytes.iter().rposition(|&b| b == b'\n') {
        Some(pos) => bytes.truncate(pos + 1),
        None => bytes.clear(),
    }
    Ok(bytes)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_v2_names_and_rejects_others() {
        assert_eq!(parse_v2(&active_name(7)), Some(V2Name::Active(7)));
        assert_eq!(parse_v2(&seg_name(7)), Some(V2Name::Segment(7)));
        assert_eq!(parse_v2(&idx_name(7)), Some(V2Name::Index(7)));
        assert_eq!(parse_v2("active.jsonl"), None);
        assert_eq!(parse_v2("seg-1.jsonl.zst"), None);
        assert_eq!(parse_v2("seg-00000000000000000007.jsonl.zst~"), None);
    }

    #[test]
    fn v1_payload_is_derived_from_the_sidecar_name() {
        assert_eq!(
            v1_payload_for_meta("seg-0000000000000001-0000000000000002-0000.meta.json").as_deref(),
            Some("seg-0000000000000001-0000000000000002-0000.jsonl.zst")
        );
        assert_eq!(v1_payload_for_meta("../evil.meta.json"), None);
        assert_eq!(v1_payload_for_meta("seg-1-2-3.meta.json"), None);
    }
}
