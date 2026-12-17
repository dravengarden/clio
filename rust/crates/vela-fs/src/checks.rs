//! When each sealed segment was last read in full, and which were damaged.
//!
//! A reader that skips blocks cannot see damage in them. It therefore skips
//! blocks only for a limited time after a segment was sealed or checked.

use crate::{EvidenceAccess, FsError, MetaTrust, blocks, fs_security, layout};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, VecDeque};
use std::io;
use std::path::{Path, PathBuf};

pub(crate) const CHECKS_FILE: &str = "checks.json";
const MAX_BYTES: usize = 8 * 1024 * 1024;
const MAX_SEGMENTS: usize = 1 << 20;
/// Skip blocks for this long after a segment was read in full.
const TRUST_MS: u64 = 3 * 24 * 3_600_000;
/// Read a segment again after this time.
const CHECK_MS: u64 = 24 * 3_600_000;

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
struct File {
    version: u8,
    /// Segments `.0..=.1` were intact at `.2`.
    checked: Vec<(u64, u64, u64)>,
    /// Segment `.0` was damaged at `.1`.
    damaged: Vec<(u64, u64)>,
}

#[derive(Debug, Clone, Default)]
pub(crate) struct Checks {
    now_ms: u64,
    checked: BTreeMap<u64, u64>,
    damaged: BTreeMap<u64, u64>,
    /// The file exists but cannot be used.
    pub(crate) unreadable: bool,
}

impl Checks {
    pub(crate) fn load(dir: &Path) -> Self {
        let mut checks = Self {
            now_ms: crate::now_epoch_ms(),
            ..Self::default()
        };
        match fs_security::read_regular_file_bounded(&dir.join(CHECKS_FILE), MAX_BYTES) {
            Ok(bytes) => match serde_json::from_slice::<File>(&bytes) {
                Ok(file) if file.version == 1 => {
                    checks.checked = file
                        .checked
                        .iter()
                        .flat_map(|&(from, to, at)| (from..=to).map(move |n| (n, at)))
                        .take(MAX_SEGMENTS)
                        .collect();
                    checks.damaged = file.damaged.into_iter().collect();
                }
                _ => checks.unreadable = true,
            },
            Err(err) if err.kind() == io::ErrorKind::NotFound => {}
            Err(_) => checks.unreadable = true,
        }
        checks
    }

    /// When segment `n` was last known to be intact. A file that changed since
    /// then, or was found damaged, is not.
    fn intact_at(&self, n: u64, sealed_ms: u64, payload: &std::fs::Metadata) -> Option<u64> {
        let at = self
            .checked
            .get(&n)
            .map_or(sealed_ms, |&at| at.max(sealed_ms));
        let damaged = self.damaged.get(&n).is_some_and(|&found| found >= at);
        (!self.unreadable && !damaged && changed_ms(payload) <= at).then_some(at)
    }

    /// Whether the last full read of a segment found damage.
    pub(crate) fn found_damaged(&self, path: &Path) -> bool {
        !self.damaged.is_empty()
            && path
                .file_name()
                .and_then(segment_number)
                .is_some_and(|n| self.damaged.contains_key(&n))
    }

    pub(crate) fn trusts(&self, n: u64, sealed_ms: u64, payload: &std::fs::Metadata) -> bool {
        self.intact_at(n, sealed_ms, payload)
            .and_then(|at| self.now_ms.checked_sub(at))
            .is_some_and(|age| age <= TRUST_MS)
    }

    #[cfg(test)]
    pub(crate) fn at(mut self, now_ms: u64) -> Self {
        self.now_ms = now_ms;
        self
    }
    #[cfg(test)]
    pub(crate) fn checked_at(mut self, n: u64, at_ms: u64) -> Self {
        self.checked.insert(n, at_ms);
        self
    }

    fn save(&self, dir: &Path, access: EvidenceAccess) -> Result<(), FsError> {
        let mut file = File {
            version: 1,
            checked: Vec::new(),
            damaged: self.damaged.iter().map(|(&n, &at)| (n, at)).collect(),
        };
        for (&n, &at) in &self.checked {
            match file.checked.last_mut() {
                // The oldest time of a range is right for all of it.
                Some((_, to, oldest)) if *to + 1 == n && oldest.abs_diff(at) < CHECK_MS / 24 => {
                    *to = n;
                    *oldest = at.min(*oldest);
                }
                _ => file.checked.push((n, n, at)),
            }
        }
        fs_security::atomic_write_evidence(
            &dir.join(CHECKS_FILE),
            &serde_json::to_vec(&file)?,
            access,
        )?;
        Ok(())
    }
}

/// When the content, owner or mode of a file last changed.
fn changed_ms(file: &std::fs::Metadata) -> u64 {
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        (file.ctime() * 1000 + file.ctime_nsec() / 1_000_000).max(0) as u64
    }
    #[cfg(not(unix))]
    {
        file.modified()
            .ok()
            .and_then(|t| t.duration_since(std::time::UNIX_EPOCH).ok())
            .map_or(u64::MAX, |d| d.as_millis() as u64)
    }
}

/// What a full read of sealed segments found.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct VerifyReport {
    pub segments: usize,
    pub bytes: u64,
    /// Generations that do not match their index.
    pub damaged: Vec<u64>,
}

/// Reads the sealed segments of one stream in full, one after the other.
#[derive(Debug)]
pub struct Verification {
    dir: PathBuf,
    due: VecDeque<u64>,
    /// Generation, start of the read, and whether it is intact.
    unsaved: Vec<(u64, u64, bool)>,
    report: VerifyReport,
}

impl Verification {
    /// Start with the segments that were not read for a day, or with all, the
    /// one that waited longest first.
    pub fn start(dir: &Path, all: bool) -> Result<Self, FsError> {
        let checks = Checks::load(dir);
        let mut due = Vec::new();
        for entry in std::fs::read_dir(dir)? {
            let entry = entry?;
            let Some(n) = segment_number(&entry.file_name()) else {
                continue;
            };
            let Ok(payload) = std::fs::symlink_metadata(entry.path()) else {
                continue;
            };
            let sealed = if checks.checked.contains_key(&n) {
                0
            } else {
                blocks::sealed_ms(dir, n).unwrap_or_else(|| changed_ms(&payload))
            };
            let at = checks
                .intact_at(n, sealed, &payload)
                // A damaged segment stays recorded, and is read again a day later.
                .or_else(|| checks.damaged.get(&n).copied())
                .filter(|&at| at <= checks.now_ms)
                .unwrap_or(0);
            if all || checks.now_ms - at >= CHECK_MS {
                due.push((at, n));
            }
        }
        due.sort_unstable();
        Ok(Self {
            dir: dir.to_path_buf(),
            due: due.into_iter().map(|(_, n)| n).collect(),
            unsaved: Vec::new(),
            report: VerifyReport::default(),
        })
    }

    #[must_use]
    pub fn dir(&self) -> &Path {
        &self.dir
    }

    /// Read the next segment, and return its size. `None` after the last one.
    pub fn step(&mut self) -> Option<u64> {
        while let Some(n) = self.due.pop_front() {
            // A change during the read makes the result too old to be trusted.
            let at = crate::now_epoch_ms();
            let payload = self.dir.join(layout::seg_name(n));
            let index = self.dir.join(layout::idx_name(n));
            let trust = layout::read_meta(&index).map(|meta| meta.trust_for(&payload));
            // It can have been reclaimed meanwhile.
            let Ok(bytes) = payload.symlink_metadata().map(|file| file.len()) else {
                continue;
            };
            if index.symlink_metadata().is_err() {
                continue;
            }
            // An index from before payload hashes has nothing to compare with.
            let intact = trust.is_some_and(|trust| trust != MetaTrust::IntegrityMismatch);
            self.unsaved.push((n, at, intact));
            self.report.segments += 1;
            self.report.bytes += bytes;
            if !intact {
                self.report.damaged.push(n);
            }
            return Some(bytes);
        }
        None
    }

    /// Whether to call [`Self::save`] before the next step.
    #[must_use]
    pub fn must_save(&self) -> bool {
        self.unsaved.len() >= 64
            || self.due.is_empty() && !self.unsaved.is_empty()
            || self.unsaved.last().is_some_and(|&(_, _, intact)| !intact)
    }

    /// Space that [`Self::save`] can take before it replaces the old file.
    #[must_use]
    pub fn save_bytes(&self) -> u64 {
        let old = file_len(&self.dir);
        // Unless all segments have to be named again.
        (old + self.unsaved.len() as u64 * 64 + 64).max(4096)
    }

    /// Remember the results, and forget segments that no longer exist. The
    /// caller owns the stream. Returns the bytes added and removed.
    pub fn save(&mut self, access: EvidenceAccess) -> Result<(u64, u64), FsError> {
        let dir = &self.dir;
        let mut checks = Checks::load(dir);
        if checks.unreadable {
            // It may have named damaged segments. Trust none until it is read.
            for entry in std::fs::read_dir(dir)? {
                if let Some(n) = segment_number(&entry?.file_name()) {
                    checks.damaged.insert(n, checks.now_ms);
                }
            }
        }
        for &(n, at, intact) in &self.unsaved {
            if intact {
                checks.checked.insert(n, at);
                checks.damaged.remove(&n);
            } else {
                checks.damaged.insert(n, at);
                checks.checked.remove(&n);
            }
        }
        let exists =
            |n: &u64, _: &mut u64| dir.join(layout::seg_name(*n)).symlink_metadata().is_ok();
        checks.checked.retain(exists);
        checks.damaged.retain(exists);
        let old = file_len(dir);
        checks.save(dir, access)?;
        self.unsaved.clear();
        let new = file_len(dir);
        Ok((new.saturating_sub(old), old.saturating_sub(new)))
    }

    #[must_use]
    pub fn report(&self) -> &VerifyReport {
        &self.report
    }
}

fn file_len(dir: &Path) -> u64 {
    std::fs::symlink_metadata(dir.join(CHECKS_FILE)).map_or(0, |file| file.len())
}

fn segment_number(name: &std::ffi::OsStr) -> Option<u64> {
    match layout::parse_store_name(name.to_str()?)? {
        layout::StoreName::Segment(n) => Some(n),
        _ => None,
    }
}

/// Read all sealed segments of `dir` in full and remember the result.
pub fn verify_dir(dir: &Path) -> Result<VerifyReport, FsError> {
    let access = fs_security::detect_existing_dir_evidence_access(dir)?;
    let _owner = crate::try_lock_stream_dir(dir)?;
    let mut verification = Verification::start(dir, true)?;
    while verification.step().is_some() {
        if verification.must_save() {
            verification.save(access)?;
        }
    }
    Ok(verification.report)
}
