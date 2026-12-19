//! Bounded concurrent LRU cache of verified immutable `CLB2`/`CLB3` footers
//! keyed by `(path, len, manifest_digest, dev, ino, mtime, ctime)`.
use super::{Found, Group, Hash, Places, Selected, series};
use crate::raw::{
    File,
    block::Known,
    fold::Map,
    io,
    selector::{Candidate, Filter},
};
use std::{
    path::{Path, PathBuf},
    sync::{Arc, Mutex, OnceLock, PoisonError},
};
use vela_core::raw::Series;

/// Hard resident cap for the process-wide immutable footer cache (64 MiB).
const MAX_CACHE_BYTES: usize = 64 << 20;
/// Never cache a single footer larger than 16 MiB.
pub(super) const MAX_ENTRY_BYTES: usize = 16 << 20;

#[derive(Clone, PartialEq, Eq, Hash)]
pub(super) struct FooterKey {
    path: PathBuf,
    len: u64,
    digest: Hash,
    #[cfg(unix)]
    dev: u64,
    #[cfg(unix)]
    ino: u64,
    #[cfg(unix)]
    mtime: (i64, i64),
    #[cfg(unix)]
    ctime: (i64, i64),
}

impl FooterKey {
    pub(super) fn from_file(path: &Path, file: &File, len: u64, digest: Hash) -> io::Result<Self> {
        let meta = file.metadata()?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::MetadataExt;
            Ok(Self {
                path: path.to_path_buf(),
                len,
                digest,
                dev: meta.dev(),
                ino: meta.ino(),
                mtime: (meta.mtime(), meta.mtime_nsec()),
                ctime: (meta.ctime(), meta.ctime_nsec()),
            })
        }
        #[cfg(not(unix))]
        {
            let _ = meta;
            Ok(Self {
                path: path.to_path_buf(),
                len,
                digest,
            })
        }
    }
}

pub(super) struct DictMeta {
    pub id: u128,
    pub start: u32,
    pub len: u32,
    pub exponential: bool,
    pub series: OnceLock<Arc<Series>>,
}

pub(super) struct ParsedFooter {
    pub offset: u64,
    pub len: u64,
    pub size: u64,
    pub groups: Vec<Group>,
    pub runs: Hash,
    pub spans: Vec<(u64, u64)>,
    pub dict_bytes: Vec<u8>,
    pub dict: Vec<DictMeta>,
    /// Sorted by posting `Hash` -> `(start_index, count)` into `posting_ids`.
    pub postings: Vec<(Hash, u32, u32)>,
    pub posting_ids: Vec<u32>,
    pub bytes: usize,
}

impl ParsedFooter {
    pub(super) fn estimate_bytes(
        groups: &[Group],
        spans: &[(u64, u64)],
        dict_bytes: &[u8],
        dict: &[DictMeta],
        postings: &[(Hash, u32, u32)],
        posting_ids: &[u32],
    ) -> usize {
        std::mem::size_of_val(groups)
            + std::mem::size_of_val(spans)
            + dict_bytes.len()
            + dict.len() * (size_of::<DictMeta>() + 32)
            + std::mem::size_of_val(postings)
            + std::mem::size_of_val(posting_ids)
            + 512
    }

    pub(super) fn series_at(&self, id: usize, known: Option<&Known>) -> io::Result<Arc<Series>> {
        let entry = &self.dict[id];
        if let Some(s) = entry.series.get() {
            return Ok(Arc::clone(s));
        }
        if let Some(known) = known
            && let Some(s) = known.get(&entry.id)
        {
            let _ = entry.series.set(Arc::clone(s));
            return Ok(Arc::clone(s));
        }
        let raw = &self.dict_bytes[entry.start as usize..(entry.start + entry.len) as usize];
        let s = series(raw)?;
        let _ = entry.series.set(Arc::clone(&s));
        Ok(s)
    }

    /// Evaluate `filter` against this verified immutable footer using binary-searched
    /// posting lists, lazily parsing only candidate series.
    pub(super) fn select(
        &self,
        filter: Option<(&Filter, &Known)>,
    ) -> io::Result<(Vec<Group>, Option<Selected>, usize)> {
        let Some((hints, known)) = filter else {
            return Ok((self.groups.clone(), None, 0));
        };
        let n = self.dict.len();
        let scratch = n * (size_of::<Candidate>() + size_of::<Option<Found>>());
        if scratch > hints.memory {
            return Err(io::ErrorKind::OutOfMemory.into());
        }

        let candidates = hints.posting_candidates(&self.postings, &self.posting_ids);
        let mut kept: Vec<(u64, Found)> = Vec::new();
        let mut exponential = Places::default();

        let mut visit_id = |id: usize| -> io::Result<()> {
            let entry = &self.dict[id];
            if entry.exponential {
                exponential.insert(id as u64);
            }
            let s = self.series_at(id, Some(known))?;
            if !matches!(hints.candidate(&s), Candidate::Skip) {
                kept.push((
                    id as u64,
                    Found {
                        id: entry.id,
                        evidence: hints.only_evidence(&s),
                        size: entry.len as usize,
                        series: s,
                    },
                ));
            }
            Ok(())
        };

        if let Some(ids) = candidates {
            for id in ids {
                visit_id(id as usize)?;
            }
        } else {
            for id in 0..n {
                visit_id(id)?;
            }
        }

        let mut groups = self.groups.clone();
        let mut ki = 0;
        for g in &mut groups {
            while ki < kept.len() && kept[ki].0 < g.lo {
                ki += 1;
            }
            g.excluded = kept.get(ki).is_none_or(|(id, _)| *id > g.hi);
        }

        Ok((
            groups,
            Some(Selected {
                series: kept,
                exponential,
            }),
            scratch,
        ))
    }
}

struct Entry {
    footer: Arc<ParsedFooter>,
    last_used: u64,
}

#[derive(Default)]
struct Cache {
    entries: Map<FooterKey, Entry>,
    used_bytes: usize,
    tick: u64,
}

impl Cache {
    fn get(&mut self, key: &FooterKey) -> Option<Arc<ParsedFooter>> {
        self.tick = self.tick.wrapping_add(1);
        let tick = self.tick;
        let entry = self.entries.get_mut(key)?;
        entry.last_used = tick;
        Some(Arc::clone(&entry.footer))
    }

    fn insert(&mut self, key: FooterKey, footer: Arc<ParsedFooter>) {
        if footer.bytes > MAX_ENTRY_BYTES || footer.bytes > MAX_CACHE_BYTES {
            return;
        }
        if let Some(old) = self.entries.remove(&key) {
            self.used_bytes = self.used_bytes.saturating_sub(old.footer.bytes);
        }
        while self.used_bytes.saturating_add(footer.bytes) > MAX_CACHE_BYTES {
            let Some(victim) = self
                .entries
                .iter()
                .min_by_key(|(_, e)| e.last_used)
                .map(|(k, _)| k.clone())
            else {
                break;
            };
            if let Some(removed) = self.entries.remove(&victim) {
                self.used_bytes = self.used_bytes.saturating_sub(removed.footer.bytes);
            }
        }
        if self.used_bytes.saturating_add(footer.bytes) <= MAX_CACHE_BYTES {
            self.tick = self.tick.wrapping_add(1);
            self.used_bytes += footer.bytes;
            self.entries.insert(
                key,
                Entry {
                    footer,
                    last_used: self.tick,
                },
            );
        }
    }

    fn evict_path(&mut self, path: &Path) {
        self.entries.retain(|k, e| {
            if k.path == path {
                self.used_bytes = self.used_bytes.saturating_sub(e.footer.bytes);
                false
            } else {
                true
            }
        });
    }
}

static CACHE: Mutex<Option<Cache>> = Mutex::new(None);

pub(super) fn get(key: &FooterKey) -> Option<Arc<ParsedFooter>> {
    #[cfg(test)]
    if super::COLLIDE.get() {
        return None;
    }
    let mut guard = CACHE.lock().unwrap_or_else(PoisonError::into_inner);
    guard.as_mut()?.get(key)
}

pub(super) fn insert(key: FooterKey, footer: Arc<ParsedFooter>) {
    #[cfg(test)]
    if super::COLLIDE.get() {
        return;
    }
    let mut guard = CACHE.lock().unwrap_or_else(PoisonError::into_inner);
    guard.get_or_insert_default().insert(key, footer);
}

pub(super) fn evict_path(path: &Path) {
    let mut guard = CACHE.lock().unwrap_or_else(PoisonError::into_inner);
    if let Some(cache) = guard.as_mut() {
        cache.evict_path(path);
    }
}

#[cfg(test)]
pub(in crate::raw) fn clear() {
    let mut guard = CACHE.lock().unwrap_or_else(PoisonError::into_inner);
    *guard = None;
}
