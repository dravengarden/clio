//! Series already parsed from their canonical bytes. Every block repeats its
//! dictionary, so merges and queries meet the same few series again and again.
use super::{Hash, Series, check, io, labels};
use std::{
    collections::HashMap,
    sync::{Arc, Mutex, PoisonError},
};

/// For the whole process, whatever the number of streams.
const MAX_BYTES: usize = 2 << 20;

pub(super) struct Identity {
    pub series: Arc<Series>,
    pub labels: Vec<Hash>,
}
impl Identity {
    /// Accept only the canonical encoding.
    fn parse(bytes: &[u8]) -> io::Result<Self> {
        let series: Series = serde_json::from_slice(bytes)?;
        check(serde_json::to_vec(&series)? == bytes)?;
        Ok(Self {
            labels: labels(&series)?,
            series: Arc::new(series),
        })
    }
    // Parsed labels hold each string in an allocation of its own.
    fn charge(&self, bytes: usize) -> usize {
        256 + bytes * 4 + self.labels.len() * (size_of::<Hash>() + 96)
    }
}

#[derive(Default)]
struct Cache {
    known: HashMap<Box<[u8]>, Arc<Identity>>,
    used: usize,
    refused: usize,
}
impl Cache {
    fn insert(&mut self, bytes: &[u8], identity: &Arc<Identity>) {
        let charge = identity.charge(bytes.len());
        if self.used + charge > MAX_BYTES {
            // Keep what is there until as many others were wanted. Reading one
            // large dictionary repeatedly then still finds a part of it.
            self.refused += 1;
            if self.refused <= self.known.len() || charge > MAX_BYTES {
                return;
            }
            *self = Self::default();
        }
        if self.known.insert(bytes.into(), identity.clone()).is_none() {
            self.used += charge;
        }
    }
}

static CACHE: Mutex<Option<Cache>> = Mutex::new(None);

/// The shared copy of the series with these canonical bytes, if there is one.
pub(in crate::raw) fn known(bytes: &[u8]) -> Option<Arc<Series>> {
    let cache = CACHE.lock().unwrap_or_else(PoisonError::into_inner);
    let identity = cache.as_ref()?.known.get(bytes)?;
    Some(Arc::clone(&identity.series))
}

/// A pure function of `bytes`, so entries never become stale.
pub(super) fn identity(bytes: &[u8]) -> io::Result<Arc<Identity>> {
    #[cfg(test)]
    if super::COLLIDE.get() {
        return Identity::parse(bytes).map(Arc::new);
    }
    let lock = || CACHE.lock().unwrap_or_else(PoisonError::into_inner);
    if let Some(found) = lock().as_ref().and_then(|c| c.known.get(bytes).cloned()) {
        return Ok(found);
    }
    let parsed = Arc::new(Identity::parse(bytes)?);
    lock()
        .get_or_insert_with(Cache::default)
        .insert(bytes, &parsed);
    Ok(parsed)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn bytes(i: usize) -> Vec<u8> {
        let mut series = crate::raw::tests::point(1).series.as_ref().clone();
        series.name = format!("metric_{i}").into();
        serde_json::to_vec(&series).unwrap()
    }

    #[test]
    fn identities_are_bounded_and_equal_a_fresh_parse() {
        let mut cache = Cache::default();
        for i in (0..20_000).chain(0..20_000) {
            let bytes = bytes(i);
            let parsed = Arc::new(Identity::parse(&bytes).unwrap());
            cache.insert(&bytes, &parsed);
            assert!(cache.used <= MAX_BYTES);
        }
        assert!(cache.known.len() > 100);
        for (bytes, kept) in &cache.known {
            let fresh = Identity::parse(bytes).unwrap();
            assert_eq!((&fresh.series, &fresh.labels), (&kept.series, &kept.labels));
        }
    }

    #[test]
    fn other_encodings_of_a_known_series_are_refused() {
        let mut bytes = bytes(0);
        identity(&bytes).unwrap();
        bytes.push(b' ');
        assert!(identity(&bytes).is_err());
    }
}
