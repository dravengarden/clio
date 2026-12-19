//! Footers and block indexes of segments that queries read lately, for all
//! threads of the process.
//!
//! An entry is used only while every file it came from is the same one by
//! device, inode, length and times. Its memory counts until the last query
//! that uses it ends, also after it was evicted.

use crate::SegmentMeta;
use std::collections::HashMap;
use std::fs::Metadata;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
use std::sync::{Arc, LazyLock, Mutex, MutexGuard, PoisonError};

const MAX_MEMORY: usize = 64 << 20;
const MAX_ENTRY: usize = 16 << 20;
/// Files that changed so lately could change again without a new time.
const SETTLED_MS: u64 = 100;

static CACHE: LazyLock<Mutex<Cache>> = LazyLock::new(Mutex::default);

/// Counts memory until it is dropped.
#[derive(Debug)]
pub(crate) struct Charge {
    used: Arc<AtomicUsize>,
    size: usize,
}
impl Drop for Charge {
    fn drop(&mut self) {
        self.used.fetch_sub(self.size, Relaxed);
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Identity(Vec<(u64, u64, u64, i64, i64)>);
impl Identity {
    /// Of regular files that are not symbolic links. `None` if one is missing,
    /// or could still change unnoticed.
    pub(crate) fn of(paths: &[&Path]) -> Option<Self> {
        let now = crate::now_epoch_ms();
        let one = |path: &&Path| {
            let file = path.symlink_metadata().ok()?;
            let settled = crate::blocks::changed_ms(&file).saturating_add(SETTLED_MS) < now;
            (file.is_file() && settled).then(|| identity(&file))?
        };
        paths.iter().map(one).collect::<Option<_>>().map(Self)
    }
}
#[cfg(unix)]
fn identity(file: &Metadata) -> Option<(u64, u64, u64, i64, i64)> {
    use std::os::unix::fs::MetadataExt;
    let ns = |s: i64, ns: i64| s.checked_mul(1_000_000_000)?.checked_add(ns);
    Some((
        file.dev(),
        file.ino(),
        file.len(),
        ns(file.mtime(), file.mtime_nsec())?,
        ns(file.ctime(), file.ctime_nsec())?,
    ))
}
#[cfg(not(unix))]
fn identity(_: &Metadata) -> Option<(u64, u64, u64, i64, i64)> {
    None
}

struct Entry {
    files: Identity,
    meta: SegmentMeta,
    used: u64,
}

struct Cache {
    entries: HashMap<PathBuf, Entry>,
    clock: u64,
    /// Memory of all [`Charge`]s.
    used: Arc<AtomicUsize>,
    limit: usize,
}
impl Default for Cache {
    fn default() -> Self {
        Self {
            entries: HashMap::new(),
            clock: 0,
            used: Arc::default(),
            limit: MAX_MEMORY,
        }
    }
}
impl Cache {
    /// Evict the entries that were used least lately until `more` fits. They
    /// can still be in use, and count until they are not.
    fn make_room(&mut self, more: usize) -> bool {
        while self.used.load(Relaxed).saturating_add(more) > self.limit {
            let oldest = self.entries.iter().min_by_key(|(_, entry)| entry.used);
            let Some(path) = oldest.map(|(path, _)| path.clone()) else {
                return false;
            };
            self.entries.remove(&path);
        }
        true
    }

    fn get(&mut self, payload: &Path, files: &Identity) -> Option<SegmentMeta> {
        let entry = self.entries.get_mut(payload)?;
        if entry.files == *files {
            self.clock += 1;
            entry.used = self.clock;
            return Some(entry.meta.clone());
        }
        self.entries.remove(payload);
        None
    }

    fn charge(&mut self, size: usize) -> Option<Charge> {
        if size > MAX_ENTRY || !self.make_room(size) {
            return None;
        }
        self.used.fetch_add(size, Relaxed);
        Some(Charge {
            used: self.used.clone(),
            size,
        })
    }

    fn put(&mut self, payload: &Path, files: Identity, meta: &SegmentMeta) {
        self.clock += 1;
        let entry = Entry {
            files,
            meta: meta.clone(),
            used: self.clock,
        };
        self.entries.insert(payload.to_owned(), entry);
    }
}

fn cache() -> MutexGuard<'static, Cache> {
    CACHE.lock().unwrap_or_else(PoisonError::into_inner)
}

/// The entry of the segment at `payload`, if these are still its files.
pub(crate) fn get(payload: &Path, files: &Identity) -> Option<SegmentMeta> {
    cache().get(payload, files)
}

/// Memory for an entry of this size. `None` means not to keep it.
pub(crate) fn charge(size: usize) -> Option<Charge> {
    cache().charge(size)
}

/// Keep what was read from `files`. Its blocks hold the [`Charge`].
pub(crate) fn put(payload: &Path, files: Identity, meta: &SegmentMeta) {
    cache().put(payload, files, meta);
}

/// Drop the entry of a segment that is removed.
pub(crate) fn forget(payload: &Path) {
    cache().entries.remove(payload);
}

/// Memory that indexes take which queries keep or use.
#[must_use]
pub fn index_cache_bytes() -> usize {
    cache().used.load(Relaxed)
}

/// Keep no more than this, and never more than 64 MiB.
pub fn limit_index_cache(bytes: usize) {
    let mut cache = cache();
    cache.limit = bytes.min(MAX_MEMORY);
    cache.make_room(0);
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_oldest_goes_first_and_counts_while_it_is_in_use() {
        let mut cache = Cache::default();
        let meta = SegmentMeta::untrusted(String::new());
        let files = || Identity(vec![(1, 2, 3, 4, 5)]);
        let [a, b, c] = ["a", "b", "c"].map(Path::new);
        assert!(cache.charge(MAX_ENTRY + 1).is_none());
        cache.limit = 100;
        let in_use = cache.charge(60).unwrap();
        cache.put(a, files(), &meta);
        let small = cache.charge(30).unwrap();
        cache.put(b, files(), &meta);
        assert!(cache.get(a, &files()).is_some());
        // Evicting gives nothing back here, so nothing more is kept.
        assert!(cache.charge(20).is_none());
        assert!(cache.get(a, &files()).is_none() && cache.get(b, &files()).is_none());
        drop(small);
        cache.put(a, files(), &meta);
        cache.put(b, files(), &meta);
        assert!(cache.get(a, &files()).is_some());
        assert!(cache.charge(40).is_some());
        assert_eq!(cache.entries.len(), 2);
        drop(in_use);
        assert_eq!(cache.used.load(Relaxed), 0);
        let other = Identity(vec![(1, 2, 3, 4, 6)]);
        assert!(cache.get(b, &other).is_none());
        assert!(!cache.entries.contains_key(b));
        assert!(cache.get(c, &files()).is_none());
    }
}
