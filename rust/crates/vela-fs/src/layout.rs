//! Directory layout: numbered store files plus the read-only legacy (0.1) layout.
//!
//! Store layout (written by this crate):
//! - `active-<n>.jsonl` — appended by the single owner, never renamed
//! - `seg-<n>.jsonl.zst` + `seg-<n>.idx.json` — the index rename completes a segment
//! - `seg-<n>.blocks` — optional, see [`crate::blocks`]
//! - `checks.json` — left by earlier versions, ignored, and deleted by the owner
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
pub(crate) const HALTED_FILE: &str = "stream.halted";

#[must_use]
pub(crate) fn active_name(n: u64) -> String {
    format!("active-{n:020}.jsonl")
}

#[must_use]
pub(crate) fn seg_name(n: u64) -> String {
    format!("seg-{n:020}.jsonl.zst")
}

#[must_use]
pub(crate) fn col_name(n: u64) -> String {
    format!("seg-{n:020}.col")
}

/// The payload of generation `n`: a columnar one if there is such a file.
pub(crate) fn payload(dir: &Path, n: u64) -> PathBuf {
    let columns = dir.join(col_name(n));
    if columns.symlink_metadata().is_ok() {
        columns
    } else {
        dir.join(seg_name(n))
    }
}

#[must_use]
pub(crate) fn idx_name(n: u64) -> String {
    format!("seg-{n:020}.idx.json")
}

#[must_use]
pub(crate) fn blocks_name(n: u64) -> String {
    format!("seg-{n:020}.blocks")
}

#[must_use]
pub(crate) fn quarantine_name(n: u64) -> String {
    format!("torn-{n:020}.quarantine")
}

#[must_use]
pub(crate) fn parse_quarantine_name(name: &str) -> Option<u64> {
    name.strip_prefix("torn-")?
        .strip_suffix(".quarantine")
        .and_then(parse_number)
}

#[must_use]
pub(crate) fn parse_blocks_name(name: &str) -> Option<u64> {
    name.strip_prefix("seg-")?
        .strip_suffix(".blocks")
        .and_then(parse_number)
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
    if let Some(d) = rest
        .strip_suffix(".col")
        .or_else(|| rest.strip_suffix(".jsonl.zst"))
    {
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
    Segment {
        path: PathBuf,
        meta: Box<SegmentMeta>,
    },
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
    /// Segments that are not read because their raw copy is.
    superseded: Vec<(PathBuf, SegmentMeta)>,
}

impl Listing {
    #[must_use]
    pub fn sources(&self) -> Vec<Source> {
        let mut out: Vec<Source> = self
            .segments
            .iter()
            .map(|(path, meta)| Source::Segment {
                path: path.clone(),
                meta: Box::new(meta.clone()),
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

/// Maximum sidecar index file size loaded into memory (R15#23).
pub(crate) const MAX_INDEX_FILE_BYTES: usize = 4 * 1024 * 1024;

pub(crate) fn read_meta(path: &Path) -> Option<SegmentMeta> {
    let bytes = crate::fs_security::read_regular_file_bounded(path, MAX_INDEX_FILE_BYTES).ok()?;
    serde_json::from_slice(&bytes).ok()
}

/// List a store directory (store and legacy layouts). A store generation is read from its
/// segment once the index exists, otherwise from its active file, never both.
pub fn list(dir: &Path) -> Result<Listing, FsError> {
    list_paced(dir, None)
}

/// [`list`] for whoever counts or removes files: also has those segments that
/// take space although their raw copy is read.
pub(crate) fn list_files(dir: &Path) -> Result<Listing, FsError> {
    let mut listing = list(dir)?;
    listing.segments.append(&mut listing.superseded);
    Ok(listing)
}
/// [`list`] for a query. The metadata of a segment with a usable block index
/// comes from that index, which has to be used to read it.
pub(crate) fn list_for_query(
    dir: &Path,
    pace: Option<&vela_compute::Pacer>,
) -> Result<Listing, FsError> {
    let blocks = |n| crate::blocks::Blocks::open(dir, n, pace);
    list_stable(dir, pace, || list_with(dir, pace, blocks, None))
}

/// What `list` finds, once no generation changed its form or went away
/// meanwhile. Otherwise the listing counts something as unreadable.
fn list_stable(
    dir: &Path,
    pace: Option<&vela_compute::Pacer>,
    mut list: impl FnMut() -> Result<Listing, FsError>,
) -> Result<Listing, FsError> {
    let mut retries = LIST_RETRIES;
    loop {
        let before = store_names(dir)?;
        let mut listing = list()?;
        // A generation that is sealed or removed meanwhile can have been seen
        // in neither form, or in one that is gone.
        let is_stable = before.is_subset(&store_names(dir)?);
        if is_stable || pace.is_some_and(vela_compute::Pacer::expired) {
            return Ok(listing);
        }
        if retries == 0 {
            listing.unreadable += 1;
            return Ok(listing);
        }
        retries -= 1;
    }
}
/// How often to list a directory again that keeps changing.
const LIST_RETRIES: usize = 3;

/// The generations of `dir` and their indexes.
fn store_names(dir: &Path) -> io::Result<std::collections::BTreeSet<(u64, u8)>> {
    let mut names = std::collections::BTreeSet::new();
    let entries = match fs::read_dir(dir) {
        Err(err) if err.kind() == io::ErrorKind::NotFound => return Ok(names),
        entries => entries?,
    };
    for entry in entries {
        match entry?.file_name().to_str().and_then(parse_store_name) {
            Some(StoreName::Active(n)) => names.insert((n, 0)),
            Some(StoreName::Index(n)) => names.insert((n, 1)),
            Some(StoreName::Segment(n)) => names.insert((n, 2)),
            None => false,
        };
    }
    Ok(names)
}
pub(crate) fn list_paced(
    dir: &Path,
    pace: Option<&vela_compute::Pacer>,
) -> Result<Listing, FsError> {
    list_stable(dir, pace, || list_with(dir, pace, |_| None, None))
}
/// [`list`] that charges reading sealed copies in full to `budget`. A
/// generation with both copies that does not fit is not listed, and counted
/// as unreadable.
pub(crate) fn list_within(dir: &Path, budget: &mut usize) -> Result<Listing, FsError> {
    list_stable(dir, None, || {
        list_with(dir, None, |_| None, Some(&mut *budget))
    })
}
/// What the index file of a generation says.
pub(crate) fn read_index(
    dir: &Path,
    n: u64,
    pace: Option<&vela_compute::Pacer>,
) -> Option<SegmentMeta> {
    let path = dir.join(idx_name(n));
    let data = crate::compute::bounded(&path, MAX_INDEX_FILE_BYTES, pace).ok()?;
    serde_json::from_slice(&data).ok()
}
fn list_with(
    dir: &Path,
    pace: Option<&vela_compute::Pacer>,
    blocks: impl Fn(u64) -> Option<SegmentMeta>,
    mut budget: Option<&mut usize>,
) -> Result<Listing, FsError> {
    let read_meta = |path: &Path| {
        let data = crate::compute::bounded(path, MAX_INDEX_FILE_BYTES, pace).ok()?;
        serde_json::from_slice::<SegmentMeta>(&data).ok()
    };
    let mut listing = Listing::default();
    let entries = match fs::read_dir(dir) {
        Ok(e) => e,
        Err(err) if err.kind() == io::ErrorKind::NotFound => return Ok(listing),
        Err(err) => return Err(err.into()),
    };
    let mut actives = Vec::new();
    let mut indexes = Vec::new();
    let mut segment_nums = Vec::new();
    let mut legacy_metas = Vec::new();
    let mut legacy_active = None;
    let mut extra_logs = Vec::new();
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
                segment_nums.push(n);
                listing.max_n = Some(listing.max_n.map_or(n, |m| m.max(n)));
            }
            None if name == LEGACY_ACTIVE => legacy_active = Some(dir.join(&name)),
            None => {
                if name == HALTED_FILE {
                    listing.unreadable += 1;
                } else if let Some(n) = parse_quarantine_name(&name) {
                    listing.max_n = Some(listing.max_n.map_or(n, |m| m.max(n)));
                    listing.unreadable += 1;
                } else if let Some(payload) = legacy_payload_for_meta(&name) {
                    legacy_metas.push((name, payload));
                } else if std::path::Path::new(&name)
                    .extension()
                    .is_some_and(|ext| ext.eq_ignore_ascii_case("jsonl"))
                    || name
                        .strip_suffix(".zst")
                        .or_else(|| name.strip_suffix(".ZST"))
                        .is_some_and(|base| {
                            std::path::Path::new(base)
                                .extension()
                                .is_some_and(|ext| ext.eq_ignore_ascii_case("jsonl"))
                        })
                {
                    extra_logs.push(name);
                }
            }
        }
    }
    let legacy_payloads: std::collections::BTreeSet<&str> = legacy_metas
        .iter()
        .map(|(_, payload)| payload.as_str())
        .collect();
    for name in &extra_logs {
        if !legacy_payloads.contains(name.as_str()) {
            listing.unreadable += 1;
        }
    }
    let actives_set: std::collections::BTreeSet<u64> = actives.iter().copied().collect();
    let complete: std::collections::BTreeSet<u64> = indexes
        .iter()
        .copied()
        .filter(|n| payload(dir, *n).symlink_metadata().is_ok())
        .collect();
    let indexes_set: std::collections::BTreeSet<u64> = indexes.iter().copied().collect();
    // Orphan `seg-<n>.idx.json` whose `.jsonl.zst` payload is missing and uncovered by an
    // `active-<n>.jsonl` file must report partial coverage (`unreadable += 1`, R16#21).
    for n in &indexes {
        if !complete.contains(n) && !actives_set.contains(n) {
            listing.unreadable += 1;
        }
    }
    // A segment without an index is incomplete, unless the raw copy has all of it:
    // then its seal is not finished (R17#3).
    for &n in &segment_nums {
        if indexes_set.contains(&n) {
            continue;
        }
        let path = payload(dir, n);
        let covered = actives_set.contains(&n)
            && match crate::col::file::raw_len_of(&path) {
                // It was removed since.
                Err(err) if err.kind() == io::ErrorKind::NotFound => true,
                Err(_) => false,
                Ok(sealed) => {
                    let active = dir.join(active_name(n));
                    seals(&path, sealed, &active, pace, budget.as_deref_mut())
                }
            };
        if !covered {
            listing.unreadable += 1;
        }
    }
    let mut conflict_actives = std::collections::BTreeSet::new();
    for n in &complete {
        if pace.is_some_and(vela_compute::Pacer::expired) {
            return Ok(listing);
        }
        let seg_path = payload(dir, *n);
        // Both copies have to be compared in full when a raw one is left.
        if !actives_set.contains(n)
            && let Some(meta) = blocks(*n)
        {
            listing.segments.push((seg_path, meta));
        } else if let Some(meta) = read_meta(&dir.join(idx_name(*n))) {
            if actives_set.contains(n) {
                // Conflicting preserved raw + sealed generation must report incomplete coverage
                // and keep an intact raw copy readable if the sealed copy fails trust or is shorter (R17#2).
                let active_path = dir.join(active_name(*n));
                let raw_len = committed_bytes(&active_path);
                let trusted = pace.map_or_else(
                    || meta.is_trusted_for(&seg_path),
                    |p| crate::compute::verified(&seg_path, &meta, p),
                );
                // Trusting a version 7 index reads no frame, so the sealed
                // copy has to be read in full before it hides the raw one.
                let comparable = raw_len.is_some_and(|len| len > 0 && len <= meta.raw_bytes);
                let copy = if trusted && comparable && meta.version >= 7 {
                    // Columns are first checked against the index as a whole.
                    let passes = if meta.version >= 8 { 2 } else { 1 };
                    let cost = meta.compressed_bytes.saturating_add(meta.raw_bytes);
                    let cost = cost.saturating_mul(passes);
                    if let Some(budget) = budget.as_deref_mut() {
                        if cost > *budget as u64 {
                            // Neither copy is read.
                            listing.unreadable += 1;
                            continue;
                        }
                        *budget -= cost as usize;
                    }
                    Some(compare_sealed(&seg_path, &active_path, &meta, pace))
                } else {
                    None
                };
                match copy {
                    // Only the sealed copy has checksums: when they all pass,
                    // it is the one to read, also if the raw one differs.
                    Some(SealedCopy::Verified) => listing.unreadable += 1,
                    Some(SealedCopy::Damaged) => {
                        // Reading both would repeat what the sealed one has
                        // before its damage.
                        listing.unreadable += 1;
                        conflict_actives.insert(*n);
                        listing.superseded.push((seg_path, meta));
                        continue;
                    }
                    Some(SealedCopy::SameAsRaw) | None => {
                        if !trusted || raw_len != Some(meta.raw_bytes) {
                            listing.unreadable += 1;
                        }
                        if !trusted || raw_len.is_none_or(|len| len > meta.raw_bytes) {
                            conflict_actives.insert(*n);
                            // Reading both would repeat their records.
                            if raw_len.is_some_and(|len| len > 0) {
                                listing.superseded.push((seg_path, meta));
                                continue;
                            }
                        }
                    }
                }
            }
            listing.segments.push((seg_path, meta));
        } else {
            // Sidecar cannot be trusted/parsed: report unreadable while still scanning the
            // segment payload fail-open so intact rows remain visible (R11#6, R16#21).
            // A raw copy has all of them, and reading both would repeat them.
            listing.unreadable += 1;
            let meta = SegmentMeta::untrusted(file_name(&seg_path));
            if actives_set.contains(n) {
                conflict_actives.insert(*n);
                if committed_bytes(&dir.join(active_name(*n))).is_some_and(|len| len > 0) {
                    listing.superseded.push((seg_path, meta));
                    continue;
                }
            }
            listing.segments.push((seg_path, meta));
        }
    }
    for (meta_name, payload) in legacy_metas {
        let payload_path = dir.join(&payload);
        if payload_path.symlink_metadata().is_err() {
            listing.unreadable += 1;
            continue;
        }
        if let Some(meta) = read_meta(&dir.join(&meta_name)) {
            listing.segments.push((payload_path, meta));
        } else {
            listing.unreadable += 1;
        }
    }
    listing.segments.sort_by(|(a, m), (b, n)| {
        (m.min_ts_ms, m.max_ts_ms, a).cmp(&(n.min_ts_ms, n.max_ts_ms, b))
    });
    if let Some(p) = legacy_active {
        listing.actives.push(p);
    }
    actives.sort_unstable();
    for n in actives {
        if !complete.contains(&n) || conflict_actives.contains(&n) {
            listing.actives.push(dir.join(active_name(n)));
        }
    }
    Ok(listing)
}

fn file_name(path: &Path) -> String {
    path.file_name()
        .map(|name| name.to_string_lossy().into_owned())
        .unwrap_or_default()
}

/// Whether a segment that says to be of `sealed` bytes has the text of a whole
/// raw file. One that cannot be read within the limits does not.
fn seals(
    segment: &Path,
    sealed: Option<u64>,
    active: &Path,
    pace: Option<&vela_compute::Pacer>,
    budget: Option<&mut usize>,
) -> bool {
    let Ok((raw, expected)) = open_active_bounded(active) else {
        return false;
    };
    let len = expected.map_or_else(|| raw.get_ref().metadata().map(|m| m.len()), Ok);
    let (Ok(len), Ok(stored)) = (len, fs::symlink_metadata(segment)) else {
        return false;
    };
    if raw.limit() < len || sealed.is_some_and(|sealed| sealed != len) {
        return false;
    }
    let stored = usize::try_from(stored.len()).unwrap_or(usize::MAX);
    if let Some(budget) = budget {
        let cost = usize::try_from(len).map_or(usize::MAX, |len| len.saturating_add(stored));
        let Some(rest) = budget.checked_sub(cost) else {
            return false;
        };
        *budget = rest;
    }
    let Some(pace) = pace else {
        return crate::store::same_text(segment, raw, len);
    };
    pace.batch(stored)
        && crate::store::same_text(segment, crate::compute::metered(raw, pace, true), len)
}

/// Bytes of a raw file that can be read.
fn committed_bytes(active: &Path) -> Option<u64> {
    match open_active_bounded(active).ok()? {
        (reader, Some(_)) => Some(reader.limit()),
        (_, None) => fs::symlink_metadata(active).ok().map(|meta| meta.len()),
    }
}

/// What a full read of a sealed copy found, with a raw copy that is not longer.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SealedCopy {
    /// Every frame and the trailer verify, and the text is the raw copy's.
    SameAsRaw,
    /// Every frame and the trailer verify, and the raw copy differs or could
    /// not be read.
    Verified,
    /// A frame, the trailer or the length does not verify.
    Damaged,
}

/// Read the sealed copy at `seg_path` through its frames, and compare it with
/// the raw copy at `active_path` while that can be read. A shorter one differs.
fn compare_sealed(
    seg_path: &Path,
    active_path: &Path,
    meta: &SegmentMeta,
    pace: Option<&vela_compute::Pacer>,
) -> SealedCopy {
    if meta.version >= 8 && !crate::checks::replaces_raw(seg_path, meta, pace) {
        return SealedCopy::Damaged;
    }
    let sealed = meta.sealed_text(seg_path, |file| match pace {
        Some(pace) => Box::new(crate::compute::metered(file, pace, true)),
        None => Box::new(file),
    });
    let Ok(mut decoded) = sealed else {
        return SealedCopy::Damaged;
    };
    let mut raw = fs_security::open_regular_file_read(active_path)
        .ok()
        .map(|raw| raw.take(meta.raw_bytes));
    let (mut a, mut b) = (vec![0; 65536], vec![0; 65536]);
    let (mut same, mut len) = (raw.is_some(), 0_u64);
    loop {
        let n = match decoded.read(&mut b) {
            Ok(0) => break,
            Ok(n) => n,
            Err(_) => return SealedCopy::Damaged,
        };
        len += n as u64;
        same = same
            && raw
                .as_mut()
                .is_some_and(|raw| raw.read_exact(&mut a[..n]).is_ok() && a[..n] == b[..n]);
    }
    if len != meta.raw_bytes {
        SealedCopy::Damaged
    } else if same {
        SealedCopy::SameAsRaw
    } else {
        SealedCopy::Verified
    }
}

/// The completed segment that replaced a store active file, if any.
pub(crate) fn segment_for_active(active: &Path) -> Option<PathBuf> {
    let name = active.file_name()?.to_str()?;
    let Some(StoreName::Active(n)) = parse_store_name(name) else {
        return None;
    };
    let dir = active.parent()?;
    dir.join(idx_name(n))
        .symlink_metadata()
        .is_ok()
        .then(|| payload(dir, n))
}

/// The segment that replaced an active file after it was listed, with its
/// trusted index.
pub(crate) fn sealed_since(
    active: &Path,
    pace: Option<&vela_compute::Pacer>,
) -> Option<(PathBuf, SegmentMeta)> {
    let path = segment_for_active(active)?;
    let StoreName::Active(n) = parse_store_name(active.file_name()?.to_str()?)? else {
        return None;
    };
    let meta = crate::blocks::Blocks::open(active.parent()?, n, pace)?;
    Some((path, meta))
}

/// Sidecar recording the committed byte prefix of an active file whose failed append
/// could not be truncated back in place (#1).
pub(crate) fn committed_len_path(active_path: &Path) -> PathBuf {
    let mut os = active_path.as_os_str().to_owned();
    os.push(".len");
    PathBuf::from(os)
}

/// Dual-slot checksummed `.len` sidecar with explicit `c2:` format discriminator so a
/// truncated prefix can never be confused with a legacy plain-decimal `.len` file (R14#1).
pub(crate) const LEN_SLOT_BYTES: usize = 41; // `c2:` (3) + 20 digits + `:` (1) + 16 hex + `\n` (1)
pub(crate) const LEN_FILE_BYTES: usize = LEN_SLOT_BYTES * 2;
const LEGACY_V1_SLOT_BYTES: usize = 38;
const LEGACY_V1_FILE_BYTES: usize = LEGACY_V1_SLOT_BYTES * 2;

fn committed_len_hash(len: u64) -> u64 {
    let mut h: u64 = 0xcbf2_9ce4_8422_2325 ^ 0x636c_696f_6c65_6e31;
    for b in len.to_le_bytes() {
        h ^= u64::from(b);
        h = h.wrapping_mul(0x0100_0000_01b3);
    }
    h
}

pub(crate) fn encode_committed_len_slot(len: u64) -> [u8; LEN_SLOT_BYTES] {
    let s = format!("c2:{len:020}:{:016x}\n", committed_len_hash(len));
    let mut out = [0u8; LEN_SLOT_BYTES];
    out.copy_from_slice(s.as_bytes());
    out
}

pub(crate) fn encode_committed_len_pair(len: u64) -> [u8; LEN_FILE_BYTES] {
    let slot = encode_committed_len_slot(len);
    let mut out = [0u8; LEN_FILE_BYTES];
    out[..LEN_SLOT_BYTES].copy_from_slice(&slot);
    out[LEN_SLOT_BYTES..].copy_from_slice(&slot);
    out
}

pub(crate) fn parse_committed_len_slot(slot: &[u8]) -> Option<u64> {
    if slot.len() != LEN_SLOT_BYTES
        || !slot.starts_with(b"c2:")
        || slot[23] != b':'
        || slot[40] != b'\n'
    {
        return None;
    }
    let len_str = std::str::from_utf8(&slot[3..23]).ok()?;
    let hash_str = std::str::from_utf8(&slot[24..40]).ok()?;
    let len = len_str.parse::<u64>().ok()?;
    let hash = u64::from_str_radix(hash_str, 16).ok()?;
    (hash == committed_len_hash(len)).then_some(len)
}

fn parse_committed_len_slot_v1(slot: &[u8]) -> Option<u64> {
    if slot.len() != LEGACY_V1_SLOT_BYTES || slot[20] != b':' || slot[37] != b'\n' {
        return None;
    }
    let len_str = std::str::from_utf8(&slot[..20]).ok()?;
    let hash_str = std::str::from_utf8(&slot[21..37]).ok()?;
    let len = len_str.parse::<u64>().ok()?;
    let hash = u64::from_str_radix(hash_str, 16).ok()?;
    (hash == committed_len_hash(len)).then_some(len)
}

/// Read the optional committed-length boundary sidecar for `active_path`.
/// Supports the discriminated `c2:` dual-slot checksummed format (82 bytes), legacy 76-byte
/// checksummed slots, and strict legacy plain ASCII decimal `.len` files (rejecting ambiguous
/// zero-padded prefixes like `000` that can come from a truncated checksummed slot) (R14#1).
pub(crate) fn read_committed_len(
    active_path: &Path,
    private_only: bool,
) -> io::Result<Option<u64>> {
    Ok(read_committed_lens(active_path, private_only)?.map(|(last, _)| last))
}

/// The last committed length, and the one before if the other slot has it. A
/// slot that was synced is kept until the other one is synced, so after a power
/// loss the smaller length still holds when the data of the larger one is gone.
fn read_committed_lens(
    active_path: &Path,
    private_only: bool,
) -> io::Result<Option<(u64, Option<u64>)>> {
    let len_path = committed_len_path(active_path);
    // Bound `.len` read to the exact 82-byte dual-slot format before allocating (R15#23).
    let raw = if private_only {
        fs_security::read_private_file_bounded(&len_path, LEN_FILE_BYTES)
    } else {
        fs_security::read_regular_file_bounded(&len_path, LEN_FILE_BYTES)
    };
    match raw {
        Ok(b) => {
            if b.starts_with(b"c2:") || b.len() == LEN_FILE_BYTES {
                let s0 = (b.len() >= LEN_SLOT_BYTES)
                    .then(|| parse_committed_len_slot(&b[..LEN_SLOT_BYTES]))
                    .flatten();
                let s1 = (b.len() >= LEN_FILE_BYTES)
                    .then(|| parse_committed_len_slot(&b[LEN_SLOT_BYTES..LEN_FILE_BYTES]))
                    .flatten();
                return match (s0, s1) {
                    (Some(a), Some(c)) => Ok(Some((a.max(c), Some(a.min(c))))),
                    (Some(a), None) | (None, Some(a)) => Ok(Some((a, None))),
                    (None, None) => Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        "corrupt or truncated c2 .len sidecar",
                    )),
                };
            }
            if b.len() >= LEGACY_V1_SLOT_BYTES && b.len() <= LEGACY_V1_FILE_BYTES {
                let s0 = parse_committed_len_slot_v1(&b[..LEGACY_V1_SLOT_BYTES]);
                let s1 = (b.len() == LEGACY_V1_FILE_BYTES)
                    .then(|| parse_committed_len_slot_v1(&b[LEGACY_V1_SLOT_BYTES..]))
                    .flatten();
                return match (s0, s1) {
                    (Some(a), Some(c)) => Ok(Some((a.max(c), Some(a.min(c))))),
                    (Some(a), None) | (None, Some(a)) => Ok(Some((a, None))),
                    (None, None) => Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        "corrupt v1 .len sidecar checksums",
                    )),
                };
            }
            // Strict legacy plain-decimal `.len` parser: reject empty, leading-zero multi-digit
            // prefixes (e.g. `000` from a truncated v1 slot), colons, or non-ASCII digits (R14#1).
            if b.len() <= 22 && !b.contains(&b':') {
                let s = std::str::from_utf8(&b).map_err(|_| {
                    io::Error::new(io::ErrorKind::InvalidData, "invalid utf8 in .len sidecar")
                })?;
                let trimmed = s
                    .strip_suffix("\r\n")
                    .or_else(|| s.strip_suffix('\n'))
                    .unwrap_or(s);
                let canonical_plain = trimmed == "0"
                    || (!trimmed.is_empty()
                        && matches!(trimmed.as_bytes()[0], b'1'..=b'9')
                        && trimmed.bytes().all(|c| c.is_ascii_digit()));
                if !canonical_plain {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        "ambiguous or truncated .len sidecar",
                    ));
                }
                let n = trimmed.parse::<u64>().map_err(|_| {
                    io::Error::new(
                        io::ErrorKind::InvalidData,
                        "invalid integer in .len sidecar",
                    )
                })?;
                // A legacy checksummed slot truncated to its first byte is commonly `0`.
                // Never accept bare legacy `"0"` when the active payload is nonempty (R15#4).
                if n == 0
                    && fs::symlink_metadata(active_path).is_ok_and(|m| m.is_file() && m.len() > 0)
                {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        "ambiguous bare zero legacy .len sidecar for nonempty active file",
                    ));
                }
                return Ok(Some((n, None)));
            }
            Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "unexpected .len sidecar length",
            ))
        }
        Err(err) if err.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(err) => Err(err),
    }
}

/// Open an active file via checked regular-file open and wrap it in a reader bounded
/// by any persisted `.len` committed boundary, which is returned too. When the file is
/// shorter than that, the reader ends at the boundary before it: whoever reads it all
/// finds less than was committed. Without one, such a file is rejected (R7#3, R9#8).
pub(crate) fn open_active_bounded(path: &Path) -> io::Result<(io::Take<fs::File>, Option<u64>)> {
    // `.len` is created before `active` and unlinked strictly after `active` + `sync_dir`.
    let limit = read_committed_lens(path, false)?;
    let file = fs_security::open_regular_file_read(path)?;
    let limit = match limit {
        Some(n) => Some(n),
        None => read_committed_lens(path, false)?,
    };
    let Some((expected, _)) = limit else {
        return Ok((file.take(u64::MAX), None));
    };
    let readable = readable_prefix(limit, file.metadata()?.len())?;
    Ok((file.take(readable), Some(expected)))
}

/// The longest committed prefix that a file of `len` bytes has.
fn readable_prefix(limit: Option<(u64, Option<u64>)>, len: u64) -> io::Result<u64> {
    match limit {
        None => Ok(len),
        Some((last, _)) if last <= len => Ok(last),
        Some((_, Some(synced))) if synced <= len => Ok(synced),
        Some(_) => Err(io::Error::new(
            io::ErrorKind::UnexpectedEof,
            "active file shorter than committed .len boundary",
        )),
    }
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

    #[test]
    fn a_generation_that_changes_its_form_is_listed_again() {
        let dir = std::env::temp_dir().join(format!("vela-list-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        for (changes, calls) in [(0, 1), (2, 3), (usize::MAX, LIST_RETRIES + 1)] {
            let mut n = 1;
            fs::write(dir.join(active_name(n)), b"").unwrap();
            let mut seen = 0;
            let listing = list_stable(&dir, None, || {
                seen += 1;
                if seen <= changes {
                    fs::remove_file(dir.join(active_name(n))).unwrap();
                    n += 1;
                    fs::write(dir.join(active_name(n)), b"").unwrap();
                }
                Ok(Listing::default())
            })
            .unwrap();
            assert_eq!(seen, calls);
            assert_eq!(listing.unreadable, usize::from(changes == usize::MAX));
            fs::remove_file(dir.join(active_name(n))).unwrap();
        }
        fs::remove_dir_all(dir).unwrap();
    }
}
