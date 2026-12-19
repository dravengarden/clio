//! Hashes for tables of this process. They are several times as fast as the
//! standard ones, and random secrets keep them from being predicted.
use std::{
    collections::HashMap,
    hash::{BuildHasher, Hasher},
    sync::LazyLock,
};

pub(crate) type Map<K, V> = HashMap<K, V, State>;
pub(crate) type Set<K> = std::collections::HashSet<K, State>;

pub(super) fn secrets() -> &'static [u64; 4] {
    static SECRETS: LazyLock<[u64; 4]> = LazyLock::new(|| {
        let random = std::hash::RandomState::new();
        std::array::from_fn(|i| random.hash_one(i))
    });
    &SECRETS
}
pub(super) fn fold(a: u64, b: u64) -> u64 {
    let x = u128::from(a) * u128::from(b);
    x as u64 ^ (x >> 64) as u64
}
/// Names some bytes for as long as the process runs. Two different texts get the
/// same name about as rarely as two random numbers of this size are equal.
pub(super) fn fingerprint(bytes: &[u8]) -> u128 {
    let keys = secrets();
    let (mut x, mut y) = (keys[0], keys[1]);
    let mut add = |part: &[u8; 16]| {
        let (low, high) = part.split_at(8);
        let low = u64::from_le_bytes(low.try_into().unwrap());
        let high = u64::from_le_bytes(high.try_into().unwrap());
        (x, y) = (fold(x ^ low, keys[2] ^ high), fold(y ^ high, keys[3] ^ low));
    };
    let (parts, rest) = bytes.as_chunks();
    parts.iter().for_each(&mut add);
    let mut last = [0; 16];
    last[..rest.len()].copy_from_slice(rest);
    add(&last);
    // The last part is padded. The length is a factor of its own, as it could
    // cancel a difference of the text otherwise.
    let len = bytes.len() as u64;
    let x = fold(x ^ keys[3], keys[0] ^ len);
    let y = fold(y ^ keys[2], keys[1] ^ len);
    u128::from(x) << 64 | u128::from(y)
}

#[derive(Clone, Default)]
pub(crate) struct State;
impl BuildHasher for State {
    type Hasher = Folding;
    fn build_hasher(&self) -> Folding {
        Folding(secrets()[0])
    }
}
pub(crate) struct Folding(u64);
impl Hasher for Folding {
    fn write(&mut self, bytes: &[u8]) {
        let secrets = secrets();
        let (parts, rest) = bytes.as_chunks();
        for part in parts {
            self.0 = fold(self.0 ^ u64::from_le_bytes(*part), secrets[1]);
        }
        let mut last = [0; 8];
        last[..rest.len()].copy_from_slice(rest);
        self.0 = fold(self.0 ^ u64::from_le_bytes(last), secrets[2]);
        self.0 ^= bytes.len() as u64;
    }
    fn finish(&self) -> u64 {
        fold(self.0, secrets()[3])
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashSet;

    #[test]
    fn similar_texts_have_different_names() {
        let mut texts = HashSet::new();
        for len in 0..70 {
            let text = vec![0u8; len];
            texts.insert(text.clone());
            for i in 0..len {
                for bit in 0..8 {
                    let mut text = text.clone();
                    text[i] ^= 1 << bit;
                    texts.insert(text.clone());
                    text[len - 1 - i] ^= 3;
                    texts.insert(text);
                }
            }
        }
        let names: HashSet<_> = texts.iter().map(|t| fingerprint(t)).collect();
        assert_eq!(names.len(), texts.len());
        for half in [0, 64] {
            let halves: HashSet<_> = names.iter().map(|n| (n >> half) as u64).collect();
            assert_eq!(halves.len(), texts.len());
        }
        let hashes: HashSet<_> = texts.iter().map(|t| State.hash_one(t)).collect();
        assert_eq!(hashes.len(), texts.len());
    }
}
