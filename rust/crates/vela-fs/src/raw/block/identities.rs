//! Series already parsed from their canonical bytes. Every block repeats its
//! dictionary, so merges and queries meet the same series again and again.
use super::{Hash, Series, check, hash, io, labels};
use std::{
    collections::{HashMap, HashSet},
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

/// What the checks of a dictionary and of its postings need to know about a
/// series. It takes a small part of the space of the parsed series, so that
/// even a large dictionary fits.
struct Facts {
    name: Arc<str>,
    service: Arc<str>,
    /// Places in `Memo::labels`.
    labels: Box<[u32]>,
}
/// The facts by the digest of the canonical bytes.
#[derive(Default)]
struct Memo {
    facts: HashMap<Hash, Facts>,
    labels: Vec<Hash>,
    places: HashMap<Hash, u32>,
    names: HashSet<Arc<str>>,
    used: usize,
    refused: usize,
}
/// For the whole process: about 30,000 series.
const MAX_MEMO_BYTES: usize = 4 << 20;
impl Memo {
    fn insert(&mut self, id: Hash, identity: &Identity) {
        let s = &identity.series;
        let new = |labels: &HashMap<Hash, u32>| {
            let labels = identity.labels.iter().filter(|h| !labels.contains_key(*h));
            labels.count()
        };
        // Both tables of labels, and the table and allocations of the facts.
        let charge = 144
            + identity.labels.len() * 4
            + new(&self.places) * 120
            + [&s.name, &s.service]
                .into_iter()
                .filter(|s| !self.names.contains(*s))
                .map(|s| 64 + s.len())
                .sum::<usize>();
        if self.used + charge > MAX_MEMO_BYTES {
            // As for the parsed series.
            self.refused += 1;
            if self.refused > self.facts.len() {
                *self = Self::default();
            }
            return;
        }
        let mut shared = |text: &Arc<str>| {
            if let Some(known) = self.names.get(text) {
                return Arc::clone(known);
            }
            self.names.insert(Arc::clone(text));
            Arc::clone(text)
        };
        let (name, service) = (shared(&s.name), shared(&s.service));
        let labels = identity
            .labels
            .iter()
            .map(|label| {
                *self.places.entry(*label).or_insert_with(|| {
                    self.labels.push(*label);
                    self.labels.len() as u32 - 1
                })
            })
            .collect();
        self.used += charge;
        let facts = Facts {
            name,
            service,
            labels,
        };
        self.facts.insert(id, facts);
    }
}
static MEMO: Mutex<Option<Memo>> = Mutex::new(None);

/// A series whose canonical bytes were checked.
pub(super) struct Checked {
    pub id: Hash,
    pub name: Arc<str>,
    pub service: Arc<str>,
}
/// Check the canonical bytes of a series and visit its label keys.
pub(super) fn facts(bytes: &[u8], mut label: impl FnMut(&Hash)) -> io::Result<Checked> {
    let id = hash(bytes);
    #[cfg(test)]
    let remember = !super::COLLIDE.get();
    #[cfg(not(test))]
    let remember = true;
    let lock = || MEMO.lock().unwrap_or_else(PoisonError::into_inner);
    if remember
        && let Some(memo) = lock().as_ref()
        && let Some(known) = memo.facts.get(&id)
    {
        for &place in &known.labels {
            label(&memo.labels[place as usize]);
        }
        return Ok(Checked {
            id,
            name: Arc::clone(&known.name),
            service: Arc::clone(&known.service),
        });
    }
    let parsed = Identity::parse(bytes)?;
    if remember {
        lock().get_or_insert_with(Memo::default).insert(id, &parsed);
    }
    parsed.labels.iter().for_each(label);
    Ok(Checked {
        id,
        name: Arc::clone(&parsed.series.name),
        service: Arc::clone(&parsed.series.service),
    })
}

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
    fn facts_are_bounded_and_equal_a_fresh_parse() {
        let mut memo = Memo::default();
        for i in (0..60_000).chain(0..60_000) {
            let bytes = bytes(i);
            memo.insert(hash(&bytes), &Identity::parse(&bytes).unwrap());
            assert!(memo.used <= MAX_MEMO_BYTES);
        }
        assert!(memo.facts.len() > 1000);
        for i in 0..50 {
            let bytes = bytes(i % 25);
            let fresh = Identity::parse(&bytes).unwrap();
            let mut seen = vec![];
            let known = facts(&bytes, |label| seen.push(*label)).unwrap();
            assert_eq!(seen, fresh.labels);
            assert_eq!(known.id, hash(&bytes));
            assert_eq!(known.name, fresh.series.name);
            assert_eq!(known.service, fresh.series.service);
        }
        let mut other = bytes(0);
        other.push(b' ');
        assert!(facts(&other, |_| ()).is_err());
    }

    #[test]
    fn other_encodings_of_a_known_series_are_refused() {
        let mut bytes = bytes(0);
        identity(&bytes).unwrap();
        bytes.push(b' ');
        assert!(identity(&bytes).is_err());
    }
}
