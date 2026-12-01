//! Directory layout: numbered store files plus the read-only legacy (0.1) layout.
//!
//! Store layout (written by this crate):
//! - `active-<n>.jsonl` — appended by the single owner, never renamed
//! - `seg-<n>.jsonl.zst` + `seg-<n>.idx.json` — the index rename completes a segment
//!
//! Legacy (0.1, read-only): `active.jsonl` and `seg-<min>-<max>-<seq>.jsonl.zst` with
//! `.meta.json` sidecars. Payload names are always derived from the sidecar's own
//! file name; the sidecar's `file` field is never trusted.

use crate::fs_security;
use crate::{FsError, SegmentMeta};
use std::fs;
use std::io::{self, Read};
use std::path::{Path, PathBuf};

pub(crate) const LEGACY_ACTIVE: &str = "active.jsonl";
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

/// A recognized store file name.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StoreName {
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
pub fn parse_store_name(name: &str) -> Option<StoreName> {
    if let Some(rest) = name.strip_prefix("active-") {
        return rest
            .strip_suffix(".jsonl")
            .and_then(parse_number)
            .map(StoreName::Active);
    }
    let rest = name.strip_prefix("seg-")?;
    if let Some(d) = rest.strip_suffix(".jsonl.zst") {
        return parse_number(d).map(StoreName::Segment);
    }
    rest.strip_suffix(".idx.json")
        .and_then(parse_number)
        .map(StoreName::Index)
}

/// Legacy sidecar name `seg-<16 digits>-<16 digits>-<4 digits>.meta.json` → payload name.
#[must_use]
pub(crate) fn legacy_payload_for_meta(meta_name: &str) -> Option<String> {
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
    /// A complete compressed segment (store or legacy layout) with its index.
    Segment { path: PathBuf, meta: SegmentMeta },
    /// An uncompressed active file (`active-<n>` or the legacy `active.jsonl`); read up to
    /// its last newline.
    Active { path: PathBuf },
}

/// Snapshot of what a reader should scan, each record exactly once.
#[derive(Debug, Default)]
pub struct Listing {
    pub segments: Vec<(PathBuf, SegmentMeta)>,
    pub actives: Vec<PathBuf>,
    /// Highest store file number seen in any state.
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
    let bytes = crate::fs_security::read_regular_file(path).ok()?;
    serde_json::from_slice(&bytes).ok()
}

/// List a store directory (store and legacy layouts). A store generation is read from its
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
    let mut legacy_metas = Vec::new();
    let mut legacy_active = None;
    for entry in entries {
        let entry = entry?;
        let Ok(name) = entry.file_name().into_string() else {
            continue;
        };
        match parse_store_name(&name) {
            Some(StoreName::Active(n)) => {
                actives.push(n);
                listing.max_n = Some(listing.max_n.map_or(n, |m| m.max(n)));
            }
            Some(StoreName::Index(n)) => {
                indexes.push(n);
                listing.max_n = Some(listing.max_n.map_or(n, |m| m.max(n)));
            }
            Some(StoreName::Segment(n)) => {
                listing.max_n = Some(listing.max_n.map_or(n, |m| m.max(n)));
            }
            None if name == LEGACY_ACTIVE => legacy_active = Some(dir.join(&name)),
            None => {
                if let Some(payload) = legacy_payload_for_meta(&name) {
                    legacy_metas.push((name, payload));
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
    for (meta_name, payload) in legacy_metas {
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
    if let Some(p) = legacy_active {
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

/// The completed segment that replaced a store active file, if any.
pub(crate) fn segment_for_active(active: &Path) -> Option<PathBuf> {
    let name = active.file_name()?.to_str()?;
    let Some(StoreName::Active(n)) = parse_store_name(name) else {
        return None;
    };
    let dir = active.parent()?;
    dir.join(idx_name(n))
        .exists()
        .then(|| dir.join(seg_name(n)))
}

/// Sidecar recording the committed byte prefix of an active file whose failed append
/// could not be truncated back in place (#1).
pub(crate) fn committed_len_path(active_path: &Path) -> PathBuf {
    let mut os = active_path.as_os_str().to_owned();
    os.push(".len");
    PathBuf::from(os)
}

/// Read the optional committed-length boundary sidecar for `active_path`.
/// Returns `Ok(None)` when no sidecar exists; returns `Err` if the sidecar exists
/// but cannot be safely read or parsed (so uncommitted tail bytes are never exposed, #1).
pub(crate) fn read_committed_len(
    active_path: &Path,
    private_only: bool,
) -> io::Result<Option<u64>> {
    let len_path = committed_len_path(active_path);
    let raw = if private_only {
        fs_security::read_private_file(&len_path)
    } else {
        fs_security::read_regular_file(&len_path)
    };
    match raw {
        Ok(b) => {
            let s = std::str::from_utf8(&b).map_err(|_| {
                io::Error::new(io::ErrorKind::InvalidData, "invalid utf8 in .len sidecar")
            })?;
            let n = s.trim().parse::<u64>().map_err(|_| {
                io::Error::new(
                    io::ErrorKind::InvalidData,
                    "invalid integer in .len sidecar",
                )
            })?;
            Ok(Some(n))
        }
        Err(err) if err.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(err) => Err(err),
    }
}

/// Open an active file via checked regular-file open and wrap it in a reader bounded
/// by any persisted `.len` committed boundary (#1, #16).
pub(crate) fn open_active_bounded(path: &Path) -> io::Result<io::Take<fs::File>> {
    let limit = read_committed_len(path, false)?;
    let file = fs_security::open_regular_file_read(path)?;
    let max_bytes = limit.unwrap_or(u64::MAX);
    Ok(file.take(max_bytes))
}

/// Read an active file via checked regular-file open up to its committed boundary and
/// last newline. Trailing partial lines — or uncommitted bytes beyond `.len` — are ignored (#1, #16).
pub(crate) fn read_complete_lines(path: &Path) -> io::Result<Vec<u8>> {
    let mut bytes = Vec::new();
    open_active_bounded(path)?.read_to_end(&mut bytes)?;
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
    fn parses_store_names_and_rejects_others() {
        assert_eq!(
            parse_store_name(&active_name(7)),
            Some(StoreName::Active(7))
        );
        assert_eq!(parse_store_name(&seg_name(7)), Some(StoreName::Segment(7)));
        assert_eq!(parse_store_name(&idx_name(7)), Some(StoreName::Index(7)));
        assert_eq!(parse_store_name("active.jsonl"), None);
        assert_eq!(parse_store_name("seg-1.jsonl.zst"), None);
        assert_eq!(
            parse_store_name("seg-00000000000000000007.jsonl.zst~"),
            None
        );
    }

    #[test]
    fn legacy_payload_is_derived_from_the_sidecar_name() {
        assert_eq!(
            legacy_payload_for_meta("seg-0000000000000001-0000000000000002-0000.meta.json")
                .as_deref(),
            Some("seg-0000000000000001-0000000000000002-0000.jsonl.zst")
        );
        assert_eq!(legacy_payload_for_meta("../evil.meta.json"), None);
        assert_eq!(legacy_payload_for_meta("seg-1-2-3.meta.json"), None);
    }
}
