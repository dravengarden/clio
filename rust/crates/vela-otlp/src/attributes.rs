//! Attributes of metric points. A producer sends the same ones with every request, so
//! decode their bytes once and share the result from then on.
use serde_json::Value;
use std::{
    collections::{BTreeMap, HashMap},
    hash::{BuildHasher, Hasher},
    num::NonZeroU64,
    sync::{Arc, LazyLock, PoisonError, RwLock},
};

type Pairs = BTreeMap<String, Value>;

const EMPTY_NAME: NonZeroU64 = NonZeroU64::new(1).unwrap();

#[derive(Clone, Default)]
struct FastHashState;

impl BuildHasher for FastHashState {
    type Hasher = FastHasher;
    fn build_hasher(&self) -> FastHasher {
        static SEED: LazyLock<[u64; 3]> = LazyLock::new(|| {
            let r = std::hash::RandomState::new();
            [r.hash_one(0u64), r.hash_one(1u64), r.hash_one(2u64)]
        });
        FastHasher(SEED[0], SEED[1], SEED[2])
    }
}

struct FastHasher(u64, u64, u64);

#[inline]
fn mix(a: u64, b: u64) -> u64 {
    let x = u128::from(a).wrapping_mul(u128::from(b));
    (x as u64) ^ ((x >> 64) as u64)
}

impl Hasher for FastHasher {
    fn write(&mut self, bytes: &[u8]) {
        let (chunks, rest) = bytes.as_chunks::<8>();
        for c in chunks {
            self.0 = mix(self.0 ^ u64::from_le_bytes(*c), self.1);
        }
        if !rest.is_empty() {
            let mut last = [0u8; 8];
            last[..rest.len()].copy_from_slice(rest);
            self.0 = mix(self.0 ^ u64::from_le_bytes(last), self.2);
        }
        self.0 ^= bytes.len() as u64;
    }
    fn finish(&self) -> u64 {
        mix(self.0, self.2)
    }
}

/// A cheap copy of the attributes of a point.
#[derive(Debug, Clone)]
pub struct Attributes {
    pairs: Arc<Pairs>,
    name: Option<NonZeroU64>,
}

impl Default for Attributes {
    fn default() -> Self {
        Self::empty()
    }
}

impl Attributes {
    /// Shared singleton for points with no attributes (zero allocation, cached identity).
    #[must_use]
    pub fn empty() -> Self {
        static EMPTY: LazyLock<Arc<Pairs>> = LazyLock::new(|| Arc::new(BTreeMap::new()));
        Self {
            pairs: Arc::clone(&EMPTY),
            name: Some(EMPTY_NAME),
        }
    }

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
        Arc::ptr_eq(&self.pairs, &other.pairs) || self.pairs == other.pairs
    }
}
impl From<Pairs> for Attributes {
    fn from(pairs: Pairs) -> Self {
        if pairs.is_empty() {
            return Self::empty();
        }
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
const MAX_BYTES: usize = 8 << 20;

struct Cache {
    known: HashMap<Box<[u8]>, (Attributes, usize), FastHashState>,
    names: u64,
    used: usize,
    refused: usize,
}
impl Default for Cache {
    fn default() -> Self {
        Self {
            known: HashMap::with_hasher(FastHashState),
            // Reserve 1 for `Attributes::empty()`.
            names: EMPTY_NAME.get(),
            used: 0,
            refused: 0,
        }
    }
}
impl Cache {
    fn insert(&mut self, wire: &[u8], pairs: Pairs, cost: usize) -> Attributes {
        if pairs.is_empty() {
            return Attributes::empty();
        }
        let mut attributes = Attributes {
            pairs: Arc::new(pairs),
            name: None,
        };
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
static CACHE: RwLock<Option<Cache>> = RwLock::new(None);

/// The attributes with these bytes and what decoding them costs. The result of
/// `decode` must depend on nothing but the bytes.
pub(crate) fn decoded<E>(
    wire: &[u8],
    decode: impl FnOnce() -> Result<(Pairs, usize), E>,
) -> Result<(Attributes, usize), E> {
    if wire.is_empty() {
        return Ok((Attributes::empty(), 0));
    }
    if let Some(known) = CACHE
        .read()
        .unwrap_or_else(PoisonError::into_inner)
        .as_ref()
        .and_then(|c| c.known.get(wire).cloned())
    {
        return Ok(known);
    }
    let (pairs, cost) = decode()?;
    let mut guard = CACHE.write().unwrap_or_else(PoisonError::into_inner);
    let cache = guard.get_or_insert_default();
    if let Some(known) = cache.known.get(wire).cloned() {
        return Ok(known);
    }
    let attributes = cache.insert(wire, pairs, cost);
    Ok((attributes, cost))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn decoded_attributes_are_bounded_and_names_are_unique() {
        let mut cache = Cache::default();
        let mut names = std::collections::HashSet::new();
        names.insert(EMPTY_NAME);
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
