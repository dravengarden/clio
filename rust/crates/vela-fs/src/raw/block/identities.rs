//! Series already parsed from their canonical bytes. Every block repeats its
//! dictionary, so merges and queries meet the same series again and again.
use super::{Hash, Kind, Series, canonical, check, io, labels};
use crate::raw::fold::{Map, fingerprint};
use std::{
    collections::HashSet,
    sync::{Arc, Mutex, PoisonError},
};

/// For the whole process, whatever the number of streams.
const MAX_BYTES: usize = 2 << 20;

/// What a series takes in memory, by the length of its canonical text.
pub(in crate::raw) fn parsed_bytes(text: usize) -> usize {
    256 + text * 4
}

/// Accept only the canonical encoding.
fn parse(bytes: &[u8]) -> io::Result<Series> {
    let series: Series = serde_json::from_slice(bytes)?;
    check(canonical::whole(bytes).is_some() || serde_json::to_vec(&series)? == bytes)?;
    Ok(series)
}

#[derive(Default)]
struct Cache {
    known: Map<Box<[u8]>, Arc<Series>>,
    used: usize,
    refused: usize,
}
impl Cache {
    fn insert(&mut self, bytes: &[u8], series: &Arc<Series>) {
        // Parsed labels hold each string in an allocation of its own.
        let charge = parsed_bytes(bytes.len()) + series.labels.len() * 96;
        if self.used + charge > MAX_BYTES {
            // Keep what is there until as many others were wanted. Reading one
            // large dictionary repeatedly then still finds a part of it.
            self.refused += 1;
            if self.refused <= self.known.len() || charge > MAX_BYTES {
                return;
            }
            *self = Self::default();
        }
        if self
            .known
            .insert(bytes.into(), Arc::clone(series))
            .is_none()
        {
            self.used += charge;
        }
    }
}

static CACHE: Mutex<Option<Cache>> = Mutex::new(None);

/// What the checks of a dictionary and of its postings need to know about a
/// series. It takes a small part of the space of the parsed series, so that
/// even a large dictionary fits.
#[derive(Clone)]
struct Facts {
    name: Arc<str>,
    service: Arc<str>,
    exponential: bool,
    /// Places in `Memo::labels`.
    labels: Box<[u32]>,
}
/// The facts by the fingerprint of the canonical bytes.
#[derive(Default, Clone)]
struct Memo {
    facts: Map<u128, Facts>,
    labels: Vec<Hash>,
    places: Map<Hash, u32>,
    names: HashSet<Arc<str>>,
    used: usize,
    refused: usize,
}
/// For the whole process: about 30,000 series.
const MAX_MEMO_BYTES: usize = 4 << 20;
impl Memo {
    fn insert(&mut self, fresh: &Fresh) {
        if self.facts.contains_key(&fresh.checked.id) {
            return;
        }
        let Checked { name, service, .. } = &fresh.checked;
        let new = |labels: &Map<Hash, u32>| {
            let labels = fresh.labels.iter().filter(|h| !labels.contains_key(*h));
            labels.count()
        };
        // Both tables of labels, and the table and allocations of the facts.
        let charge = 144
            + fresh.labels.len() * 4
            + new(&self.places) * 120
            + [name, service]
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
        let (name, service) = (shared(name), shared(service));
        let labels = fresh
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
            exponential: fresh.checked.exponential,
            labels,
        };
        self.facts.insert(fresh.checked.id, facts);
    }
}
static MEMO: Mutex<Option<Arc<Memo>>> = Mutex::new(None);

/// A series whose canonical bytes were checked.
#[derive(Clone)]
pub(super) struct Checked {
    /// The fingerprint of the bytes.
    pub id: u128,
    /// Whether the values are exponential histograms.
    pub exponential: bool,
    pub name: Arc<str>,
    pub service: Arc<str>,
}
/// Facts that the memo does not have yet.
struct Fresh {
    checked: Checked,
    labels: Vec<Hash>,
}
impl Fresh {
    fn new(id: u128, bytes: &[u8]) -> io::Result<Self> {
        let (name, service, exponential, labels) = if let Some(s) = canonical::whole(bytes) {
            (s.name.into(), s.service.into(), s.exponential, s.keys())
        } else {
            let s = parse(bytes)?;
            let exponential = matches!(s.kind, Kind::Exponential(_));
            let labels = labels(&s)?;
            (s.name, s.service, exponential, labels)
        };
        Ok(Self {
            checked: Checked {
                id,
                exponential,
                name,
                service,
            },
            labels,
        })
    }
}
/// Checks the series of one dictionary after the other. Several threads do so
/// at a time, so this looks at a copy of the memo that does not change and adds
/// what is new at the end.
pub(super) struct Checker {
    memo: Arc<Memo>,
    fresh: Vec<Fresh>,
}
/// Facts that are kept until they are added.
const MAX_FRESH: usize = 4096;
impl Checker {
    pub fn new() -> Self {
        let mut memo = MEMO.lock().unwrap_or_else(PoisonError::into_inner);
        Self {
            memo: Arc::clone(memo.get_or_insert_default()),
            fresh: vec![],
        }
    }
    /// Check the canonical bytes of a series and visit its label keys.
    pub fn facts(&mut self, bytes: &[u8], label: impl FnMut(&Hash)) -> io::Result<Checked> {
        let id = fingerprint(bytes);
        #[cfg(test)]
        if super::COLLIDE.get() {
            let fresh = Fresh::new(id, bytes)?;
            fresh.labels.iter().for_each(label);
            return Ok(fresh.checked);
        }
        if let Some(known) = self.memo.facts.get(&id) {
            let labels = known.labels.iter();
            labels
                .map(|place| &self.memo.labels[*place as usize])
                .for_each(label);
            return Ok(Checked {
                id,
                exponential: known.exponential,
                name: Arc::clone(&known.name),
                service: Arc::clone(&known.service),
            });
        }
        let fresh = Fresh::new(id, bytes)?;
        fresh.labels.iter().for_each(label);
        let checked = fresh.checked.clone();
        self.fresh.push(fresh);
        if self.fresh.len() >= MAX_FRESH {
            self.publish();
        }
        Ok(checked)
    }
    fn publish(&mut self) {
        if self.fresh.is_empty() {
            return;
        }
        // Mostly nobody else looks at the memo now. Otherwise it is copied.
        self.memo = Arc::default();
        let mut memo = MEMO.lock().unwrap_or_else(PoisonError::into_inner);
        let memo = memo.get_or_insert_default();
        let all = Arc::make_mut(memo);
        for fresh in self.fresh.drain(..) {
            all.insert(&fresh);
        }
        self.memo = Arc::clone(memo);
    }
}
impl Drop for Checker {
    fn drop(&mut self) {
        self.publish();
    }
}

/// The shared copy of the series with these canonical bytes, if there is one.
pub(in crate::raw) fn known(bytes: &[u8]) -> Option<Arc<Series>> {
    let cache = CACHE.lock().unwrap_or_else(PoisonError::into_inner);
    cache.as_ref()?.known.get(bytes).cloned()
}

/// The series with these canonical bytes. It depends on nothing else, so
/// entries never become stale.
pub(in crate::raw) fn series(bytes: &[u8]) -> io::Result<Arc<Series>> {
    #[cfg(test)]
    if super::COLLIDE.get() {
        return parse(bytes).map(Arc::new);
    }
    let lock = || CACHE.lock().unwrap_or_else(PoisonError::into_inner);
    if let Some(found) = lock().as_ref().and_then(|c| c.known.get(bytes).cloned()) {
        return Ok(found);
    }
    let parsed = Arc::new(parse(bytes)?);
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
            let parsed = Arc::new(parse(&bytes).unwrap());
            cache.insert(&bytes, &parsed);
            assert!(cache.used <= MAX_BYTES);
        }
        assert!(cache.known.len() > 100);
        for (bytes, kept) in &cache.known {
            assert_eq!(parse(bytes).unwrap(), **kept);
        }
    }

    #[test]
    fn facts_are_bounded_and_equal_a_fresh_parse() {
        let mut memo = Memo::default();
        for i in (0..60_000).chain(0..60_000) {
            let bytes = bytes(i);
            memo.insert(&Fresh::new(fingerprint(&bytes), &bytes).unwrap());
            assert!(memo.used <= MAX_MEMO_BYTES);
        }
        assert!(memo.facts.len() > 1000);
        for round in 0..2 {
            let mut checker = Checker::new();
            for i in 0..50 {
                let bytes = bytes(i % 25);
                let fresh = parse(&bytes).unwrap();
                let mut seen = vec![];
                let known = checker.facts(&bytes, |label| seen.push(*label));
                let known = known.unwrap();
                assert_eq!(seen, labels(&fresh).unwrap());
                assert_eq!(known.id, fingerprint(&bytes));
                assert_eq!((known.name, known.service), (fresh.name, fresh.service));
            }
            assert!(round == 0 || checker.fresh.is_empty());
        }
        let mut other = bytes(0);
        other.push(b' ');
        assert!(Checker::new().facts(&other, |_| ()).is_err());
    }

    #[test]
    fn other_encodings_of_a_known_series_are_refused() {
        let mut bytes = bytes(0);
        series(&bytes).unwrap();
        bytes.push(b' ');
        assert!(series(&bytes).is_err());
    }
}
