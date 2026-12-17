//! Attributes of metric points. A producer sends the same ones with every request, so
//! decode their bytes once and share the result from then on.
use serde_json::Value;
use std::{
    collections::{BTreeMap, HashMap},
    num::NonZeroU64,
    sync::{Arc, Mutex, PoisonError},
};

type Pairs = BTreeMap<String, Value>;

/// A cheap copy of the attributes of a point.
#[derive(Debug, Clone, Default)]
pub struct Attributes {
    pairs: Arc<Pairs>,
    name: Option<NonZeroU64>,
}
impl Attributes {
    /// A name that no other attributes get while the process runs. The same
    /// attributes can have several names or none.
    #[must_use]
    pub fn name(&self) -> Option<NonZeroU64> {
        self.name
    }
    /// Add or replace a pair.
    pub fn insert(&mut self, key: String, value: Value) {
        self.name = None;
        Arc::make_mut(&mut self.pairs).insert(key, value);
    }
}
impl std::ops::Deref for Attributes {
    type Target = Pairs;
    fn deref(&self) -> &Pairs {
        &self.pairs
    }
}
impl PartialEq for Attributes {
    fn eq(&self, other: &Self) -> bool {
        self.pairs == other.pairs
    }
}
impl From<Pairs> for Attributes {
    fn from(pairs: Pairs) -> Self {
        Self {
            pairs: Arc::new(pairs),
            name: None,
        }
    }
}
impl<const N: usize> From<[(String, Value); N]> for Attributes {
    fn from(pairs: [(String, Value); N]) -> Self {
        Pairs::from(pairs).into()
    }
}
impl FromIterator<(String, Value)> for Attributes {
    fn from_iter<T: IntoIterator<Item = (String, Value)>>(pairs: T) -> Self {
        Pairs::from_iter(pairs).into()
    }
}

/// For the whole process.
const MAX_BYTES: usize = 2 << 20;

#[derive(Default)]
struct Cache {
    known: HashMap<Box<[u8]>, (Attributes, usize)>,
    names: u64,
    used: usize,
    refused: usize,
}
impl Cache {
    fn insert(&mut self, wire: &[u8], pairs: Pairs, cost: usize) -> Attributes {
        let mut attributes = Attributes::from(pairs);
        // The parsed form takes about what it costs in the budget of a request,
        // and nodes of the tree.
        let charge = 512 + wire.len() + cost * 2 + attributes.len() * 64;
        if self.used + charge > MAX_BYTES {
            // Keep what is there until as many others were wanted. Producers that
            // send too many different ones do not push out everything each time.
            self.refused += 1;
            if self.refused <= self.known.len() || charge > MAX_BYTES {
                return attributes;
            }
            *self = Self {
                names: self.names,
                ..Self::default()
            };
        }
        self.names += 1;
        attributes.name = NonZeroU64::new(self.names);
        self.used += charge;
        self.known.insert(wire.into(), (attributes.clone(), cost));
        attributes
    }
}
static CACHE: Mutex<Option<Cache>> = Mutex::new(None);

/// The attributes with these bytes and what decoding them costs. The result of
/// `decode` must depend on nothing but the bytes.
pub(crate) fn decoded<E>(
    wire: &[u8],
    decode: impl FnOnce() -> Result<(Pairs, usize), E>,
) -> Result<(Attributes, usize), E> {
    let lock = || CACHE.lock().unwrap_or_else(PoisonError::into_inner);
    if let Some(known) = lock().as_ref().and_then(|c| c.known.get(wire).cloned()) {
        return Ok(known);
    }
    let (pairs, cost) = decode()?;
    let attributes = lock().get_or_insert_default().insert(wire, pairs, cost);
    Ok((attributes, cost))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn decoded_attributes_are_bounded_and_names_are_unique() {
        let mut cache = Cache::default();
        let mut names = std::collections::HashSet::new();
        for i in (0..20_000_u32).chain(0..20_000) {
            let pairs = Pairs::from([("k".into(), i.into())]);
            let kept = cache.insert(&i.to_le_bytes(), pairs.clone(), 40);
            assert_eq!(*kept, pairs);
            assert!(kept.name().is_none_or(|name| names.insert(name)));
            assert!(cache.used <= MAX_BYTES);
        }
        assert!(cache.known.len() > 100);
        let (mut known, _) = cache.known.values().next().unwrap().clone();
        let before = known.clone();
        known.insert("other".into(), 1.into());
        assert!(known.name().is_none() && known != before);
    }
}
