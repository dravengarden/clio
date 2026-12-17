//! Compact, dependency-free Bloom filter serialized as compact base64 inside
//! `seg-<n>.idx.json` for O(1) cold-segment pruning on `trace_id`, `span_id`,
//! `code` / `event_name`, exact unit and substring queries.
//!
//! Safety invariant: **zero false negatives**. Corrupt or invalid serialized
//! bitsets fail open (`might_contain` returns `true`) so queries never skip
//! matching data.

use serde::{Deserialize, Serialize};

/// Maximum Bloom filter bitset size per field per segment (16 KiB = 131,072 bits).
const MAX_BLOOM_BYTES: usize = 16 * 1024;
/// Minimum Bloom filter bitset size (8 bytes = 64 bits).
const MIN_BLOOM_BYTES: usize = 8;
/// Maximum unique keys per field before omitting the Bloom filter to avoid high FPR.
pub(crate) const MAX_BLOOM_KEYS: usize = 20_000;
/// Number of independent double-hashed probe positions (`k = 7` -> ~0.8% FPR at 10 bits/key).
const DEFAULT_K: u8 = 7;

/// Maximum valid probe count `k`.
const MAX_K: u8 = 32;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BloomIndex {
    /// Number of hash probes (`k`).
    pub k: u8,
    /// Number of bits (`bits == decoded_bytes.len() * 8`).
    pub bits: u32,
    /// Canonical standard base64-encoded bitset.
    #[serde(deserialize_with = "bounded_data")]
    pub data: String,
    /// 64-bit integrity digest over `(k, bits, raw_bytes)` so tampered metadata or flipped bits
    /// fail open instead of silently pruning matching rows (R11#6).
    pub checksum: u64,
}

fn bounded_data<'de, D: serde::Deserializer<'de>>(d: D) -> Result<String, D::Error> {
    struct Data;
    impl serde::de::Visitor<'_> for Data {
        type Value = String;
        fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("a bounded base64 Bloom bitset")
        }
        fn visit_str<E: serde::de::Error>(self, s: &str) -> Result<String, E> {
            if s.len() > MAX_BLOOM_BYTES.div_ceil(3) * 4 {
                return Err(E::custom("oversized Bloom bitset"));
            }
            Ok(s.to_owned())
        }
    }
    d.deserialize_str(Data)
}

impl BloomIndex {
    /// Build a compact Bloom filter for `keys` (empty string keys are valid and indexed, R11#13).
    /// Returns `None` if `keys` is empty or exceeds `MAX_BLOOM_KEYS`.
    #[must_use]
    pub fn from_keys<'a>(
        keys: impl IntoIterator<Item = &'a str>,
        count_hint: usize,
    ) -> Option<Self> {
        Self::from_hashes(
            keys.into_iter().map(|k| double_hash(k.as_bytes())),
            count_hint,
        )
    }

    /// Build a compact Bloom filter directly from precomputed `(h1, h2)` hashes so streaming
    /// segment summarization never retains full distinct key strings in RAM (R17#17).
    #[must_use]
    pub(crate) fn from_hashes(
        hashes: impl IntoIterator<Item = (u64, u64)>,
        count_hint: usize,
    ) -> Option<Self> {
        if count_hint == 0 || count_hint > MAX_BLOOM_KEYS {
            return None;
        }
        let target_bits = count_hint.saturating_mul(10);
        let num_bytes = target_bits
            .div_ceil(8)
            .clamp(MIN_BLOOM_BYTES, MAX_BLOOM_BYTES);
        let num_bits = (num_bytes * 8) as u64;
        let mut bytes = vec![0_u8; num_bytes];
        let mut inserted = 0_usize;
        for (h1, h2) in hashes {
            inserted += 1;
            for i in 0..u64::from(DEFAULT_K) {
                let pos = (h1.wrapping_add(i.wrapping_mul(h2)) % num_bits) as usize;
                bytes[pos >> 3] |= 1_u8 << (pos & 7);
            }
        }
        if inserted == 0 {
            return None;
        }
        let bits = num_bits as u32;
        let checksum = bloom_checksum(DEFAULT_K, bits, &bytes);
        Some(Self {
            k: DEFAULT_K,
            bits,
            data: b64_encode(&bytes),
            checksum,
        })
    }

    fn decode_verified(&self) -> Option<Vec<u8>> {
        if self.k == 0
            || self.k > MAX_K
            || self.bits == 0
            || !self.bits.is_multiple_of(8)
            || (self.bits as usize) > MAX_BLOOM_BYTES * 8
            || self.data.len() != (self.bits as usize / 8).div_ceil(3) * 4
        {
            return None;
        }
        let bytes = b64_decode(&self.data)?;
        if bytes.len().saturating_mul(8) != self.bits as usize {
            return None;
        }
        if self.checksum != bloom_checksum(self.k, self.bits, &bytes) {
            return None;
        }
        Some(bytes)
    }

    /// Return `true` iff this Bloom filter passes exact encoding and integrity checks.
    #[must_use]
    pub fn is_valid(&self) -> bool {
        self.decode_verified().is_some()
    }

    /// Return `false` ONLY if `key` is guaranteed absent from this segment.
    /// Returns `true` if `key` may be present OR if the stored filter fails validation (fail-open).
    #[must_use]
    pub fn might_contain(&self, key: &[u8]) -> bool {
        let Some(bytes) = self.decode_verified() else {
            return true;
        };
        self.probe(&bytes, double_hash(key))
    }

    fn probe(&self, bytes: &[u8], (h1, h2): (u64, u64)) -> bool {
        let num_bits = u64::from(self.bits);
        for i in 0..u64::from(self.k) {
            let pos = (h1.wrapping_add(i.wrapping_mul(h2)) % num_bits) as usize;
            if (bytes[pos >> 3] & (1_u8 << (pos & 7))) == 0 {
                return false;
            }
        }
        true
    }
}

// Three independent filters, each at most 16 KiB decoded. Limit construction
// to 15 KiB each so even base64 plus JSON framing fits within 64 KiB.
const SEARCH_BITS: usize = 15 * 1024 * 8;
const SEARCH_KEYS: usize = SEARCH_BITS / 10;
const TOKENIZER: u8 = 1;
const WIDTH: u8 = 3;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SearchIndex {
    pub tokenizer: u8,
    pub width: u8,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub units: Option<BloomIndex>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub tokens: Option<BloomIndex>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub fragments: Option<BloomIndex>,
}

fn runs(s: &str) -> impl Iterator<Item = &[u8]> {
    s.as_bytes()
        .split(|b| !b.is_ascii_alphanumeric())
        .filter(|r| !r.is_empty())
}

impl SearchIndex {
    pub(crate) fn filters(&self) -> [&Option<BloomIndex>; 3] {
        [&self.units, &self.tokens, &self.fragments]
    }

    pub(crate) fn valid(&self) -> bool {
        self.tokenizer == TOKENIZER
            && self.width == WIDTH
            && self
                .filters()
                .into_iter()
                .flatten()
                .all(|b| b.bits as usize <= SEARCH_BITS && b.is_valid())
    }

    pub(crate) fn candidate(&self, spec: &vela_core::QuerySpec) -> bool {
        if self.tokenizer != TOKENIZER || self.width != WIDTH {
            return true;
        }
        if let Some(unit) = spec.field_equals.get("systemd.unit")
            && let Some(filter) = &self.units
            && !filter.might_contain(unit.as_bytes())
        {
            return false;
        }
        // Even a complete needle token may be an infix in the haystack.
        // Decode once per segment, then probe only necessary byte windows.
        if let Some(needle) = spec.contains.as_deref()
            && needle.is_ascii()
            && let Some(filter) = &self.fragments
            && let Some(bits) = filter.decode_verified()
        {
            return runs(needle)
                .flat_map(|r| r.windows(usize::from(WIDTH)))
                .all(|w| filter.probe(&bits, double_hash_ascii_lower(w)));
        }
        true
    }
}

/// Distinct [`double_hash`] values. They are mixed already, so the set does not
/// hash them again. Every set is limited to [`MAX_BLOOM_KEYS`], which also limits
/// the cost of keys chosen to collide.
pub(crate) type HashKeys =
    std::collections::HashSet<(u64, u64), std::hash::BuildHasherDefault<MixedHasher>>;

#[derive(Default)]
pub(crate) struct MixedHasher(u64);

impl std::hash::Hasher for MixedHasher {
    fn finish(&self) -> u64 {
        self.0
    }
    fn write(&mut self, bytes: &[u8]) {
        self.0 = fnv1a64(bytes, self.0);
    }
    fn write_u64(&mut self, value: u64) {
        self.0 = self.0.rotate_left(32) ^ value;
    }
}

#[derive(Default)]
struct Keys {
    hashes: HashKeys,
    overflow: bool,
}

impl Keys {
    fn insert(&mut self, hash: (u64, u64)) {
        if !self.overflow && self.hashes.insert(hash) && self.hashes.len() > SEARCH_KEYS {
            self.omit();
        }
    }
    fn omit(&mut self) {
        self.overflow = true;
        self.hashes.clear();
    }
    fn finish(self) -> Option<BloomIndex> {
        let count = self.hashes.len();
        BloomIndex::from_hashes(self.hashes, count)
    }
}

pub(crate) struct SearchBuilder {
    units: Keys,
    tokens: Keys,
    fragments: Keys,
    /// Fragments already in `fragments`, one bit for each of 36^3.
    seen: Box<[u64; (36_usize * 36 * 36).div_ceil(64)]>,
}

impl Default for SearchBuilder {
    fn default() -> Self {
        Self {
            units: Keys::default(),
            tokens: Keys::default(),
            fragments: Keys::default(),
            seen: Box::new([0; (36_usize * 36 * 36).div_ceil(64)]),
        }
    }
}

/// Position of an ASCII letter or digit, ignoring case, among 36.
fn alphanumeric_index(b: u8) -> usize {
    usize::from(if b.is_ascii_digit() {
        b - b'0'
    } else {
        b.to_ascii_lowercase().wrapping_sub(b'a').min(25) + 10
    })
}

impl SearchBuilder {
    pub(crate) fn observe(&mut self, row: &vela_core::Row) {
        if let Some(unit) = row.fields.get("systemd.unit") {
            // QuerySpec compares non-strings using their JSON representation.
            if let Some(s) = unit.as_str() {
                self.units.insert(double_hash(s.as_bytes()));
            } else {
                let mut hash = KeyHash::new();
                if serde_json::to_writer(&mut hash, unit).is_ok() {
                    self.units.insert(hash.finish());
                } else {
                    self.units.omit();
                }
            }
        }
        let values = std::iter::once(row.msg.as_str())
            .chain(row.code.as_deref())
            .chain(row.fields.values().filter_map(serde_json::Value::as_str));
        for run in values.flat_map(runs) {
            if self.tokens.overflow && self.fragments.overflow {
                break;
            }
            if !self.tokens.overflow {
                self.tokens.insert(double_hash_ascii_lower(run));
            }
            for window in run.windows(usize::from(WIDTH)) {
                if self.fragments.overflow {
                    break;
                }
                let index = window
                    .iter()
                    .fold(0, |index, &b| index * 36 + alphanumeric_index(b));
                let (word, bit) = (&mut self.seen[index / 64], 1_u64 << (index % 64));
                if *word & bit == 0 {
                    *word |= bit;
                    self.fragments.insert(double_hash_ascii_lower(window));
                }
            }
        }
    }

    pub(crate) fn finish(self) -> Option<Box<SearchIndex>> {
        let index = SearchIndex {
            tokenizer: TOKENIZER,
            width: WIDTH,
            units: self.units.finish(),
            tokens: self.tokens.finish(),
            fragments: self.fragments.finish(),
        };
        index
            .filters()
            .iter()
            .any(|f| f.is_some())
            .then(|| Box::new(index))
    }
}

fn bloom_checksum(k: u8, bits: u32, bytes: &[u8]) -> u64 {
    let mut h = fnv1a64(&[k], 0x517c_c1b7_2722_0a95);
    h = fnv1a64(&bits.to_le_bytes(), h);
    h = fnv1a64(bytes, h);
    splitmix64(h)
}

fn fnv1a64(bytes: &[u8], seed: u64) -> u64 {
    let mut h = seed;
    for &b in bytes {
        h ^= u64::from(b);
        h = h.wrapping_mul(0x0100_0000_01b3);
    }
    h
}

pub(crate) fn splitmix64(mut x: u64) -> u64 {
    x = x.wrapping_add(0x9e37_79b9_7f4a_7c15);
    x = (x ^ (x >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    x = (x ^ (x >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    x ^ (x >> 31)
}

// Stream serialized JSON equality keys without allocating a second copy.
struct KeyHash(u64, u64);

impl KeyHash {
    fn new() -> Self {
        Self(0xcbf2_9ce4_8422_2325, 0x8422_2325_cbf2_9ce4)
    }

    fn update(&mut self, bytes: &[u8]) {
        self.0 = fnv1a64(bytes, self.0);
        self.1 = fnv1a64(bytes, self.1);
    }

    fn finish(self) -> (u64, u64) {
        (splitmix64(self.0), splitmix64(self.1) | 1)
    }
}

impl std::io::Write for KeyHash {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.update(bytes);
        Ok(bytes.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

pub(crate) fn double_hash(bytes: &[u8]) -> (u64, u64) {
    let mut hash = KeyHash::new();
    hash.update(bytes);
    hash.finish()
}

/// Compute `double_hash` over ASCII-lowercased bytes without allocating a temporary `String` (R17#17).
pub(crate) fn double_hash_ascii_lower(bytes: &[u8]) -> (u64, u64) {
    let mut h1 = 0xcbf2_9ce4_8422_2325_u64;
    let mut h2 = 0x8422_2325_cbf2_9ce4_u64;
    for &b in bytes {
        let lb = u64::from(b.to_ascii_lowercase());
        h1 ^= lb;
        h1 = h1.wrapping_mul(0x0100_0000_01b3);
        h2 ^= lb;
        h2 = h2.wrapping_mul(0x0100_0000_01b3);
    }
    (splitmix64(h1), splitmix64(h2) | 1)
}

const B64_ENC: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";

fn b64_encode(input: &[u8]) -> String {
    let mut out = String::with_capacity(input.len().div_ceil(3) * 4);
    let mut chunks = input.chunks_exact(3);
    for c in &mut chunks {
        let n = (u32::from(c[0]) << 16) | (u32::from(c[1]) << 8) | u32::from(c[2]);
        out.push(B64_ENC[((n >> 18) & 0x3f) as usize] as char);
        out.push(B64_ENC[((n >> 12) & 0x3f) as usize] as char);
        out.push(B64_ENC[((n >> 6) & 0x3f) as usize] as char);
        out.push(B64_ENC[(n & 0x3f) as usize] as char);
    }
    match chunks.remainder() {
        [a] => {
            let n = u32::from(*a) << 16;
            out.push(B64_ENC[((n >> 18) & 0x3f) as usize] as char);
            out.push(B64_ENC[((n >> 12) & 0x3f) as usize] as char);
            out.push('=');
            out.push('=');
        }
        [a, b] => {
            let n = (u32::from(*a) << 16) | (u32::from(*b) << 8);
            out.push(B64_ENC[((n >> 18) & 0x3f) as usize] as char);
            out.push(B64_ENC[((n >> 12) & 0x3f) as usize] as char);
            out.push(B64_ENC[((n >> 6) & 0x3f) as usize] as char);
            out.push('=');
        }
        _ => {}
    }
    out
}

const fn b64_val(b: u8) -> Option<u8> {
    match b {
        b'A'..=b'Z' => Some(b - b'A'),
        b'a'..=b'z' => Some(b - b'a' + 26),
        b'0'..=b'9' => Some(b - b'0' + 52),
        b'+' => Some(62),
        b'/' => Some(63),
        _ => None,
    }
}

/// [`b64_val`] for every byte, with the top bit set for invalid characters.
static B64: [u8; 256] = {
    let mut table = [0x80_u8; 256];
    let mut byte = 0;
    while byte < 256 {
        if let Some(value) = b64_val(byte as u8) {
            table[byte] = value;
        }
        byte += 1;
    }
    table
};

fn b64_decode(input: &str) -> Option<Vec<u8>> {
    let bytes = input.as_bytes();
    if bytes.is_empty() || !bytes.len().is_multiple_of(4) {
        return None;
    }
    let mut out = Vec::with_capacity((bytes.len() / 4) * 3);
    // Only the last group can be padded. Invalid characters set the top bit.
    let (body, _) = bytes.split_at(bytes.len() - 4);
    let mut invalid = 0_u8;
    for chunk in body.chunks_exact(4) {
        let [a, b, c, d] = [chunk[0], chunk[1], chunk[2], chunk[3]].map(|x| B64[usize::from(x)]);
        invalid |= a | b | c | d;
        out.extend_from_slice(&[(a << 2) | (b >> 4), (b << 4) | (c >> 2), (c << 6) | d]);
    }
    if invalid & 0x80 != 0 {
        return None;
    }
    for (idx, chunk) in bytes.chunks_exact(4).enumerate().skip(body.len() / 4) {
        let is_last = (idx + 1) * 4 == bytes.len();
        let a = b64_val(chunk[0])?;
        let b = b64_val(chunk[1])?;
        out.push((a << 2) | (b >> 4));
        if chunk[2] == b'=' {
            // Canonical base64 requires unused trailing 4 bits of `b` to be zero (R11#6).
            if !is_last || chunk[3] != b'=' || (b & 0x0f) != 0 {
                return None;
            }
            break;
        }
        let c = b64_val(chunk[2])?;
        out.push((b << 4) | (c >> 2));
        if chunk[3] == b'=' {
            // Canonical base64 requires unused trailing 2 bits of `c` to be zero (R11#6).
            if !is_last || (c & 0x03) != 0 {
                return None;
            }
            break;
        }
        let d = b64_val(chunk[3])?;
        out.push((c << 6) | d);
    }
    Some(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn search_budget_bounds_even_pretty_json_and_omits_overflow() {
        let mut keys = Keys::default();
        for n in 0..SEARCH_KEYS {
            keys.insert(double_hash(&n.to_le_bytes()));
        }
        let full = BloomIndex::from_hashes(keys.hashes.iter().copied(), SEARCH_KEYS).unwrap();
        let index = SearchIndex {
            tokenizer: TOKENIZER,
            width: WIDTH,
            units: Some(full.clone()),
            tokens: Some(full.clone()),
            fragments: Some(full),
        };
        assert!(index.valid());
        assert!(serde_json::to_vec_pretty(&index).unwrap().len() < 64 * 1024);
        keys.insert(double_hash(b"overflow"));
        keys.insert(double_hash(b"late"));
        assert!(keys.finish().is_none());
    }

    #[test]
    fn bloom_has_zero_false_negatives_and_low_fpr() {
        let keys: Vec<String> = (0..500).map(|i| format!("{i:032x}")).collect();
        let bloom = BloomIndex::from_keys(keys.iter().map(String::as_str), keys.len())
            .expect("build bloom");
        for k in &keys {
            assert!(bloom.might_contain(k.as_bytes()), "false negative for {k}");
        }
        let mut fp = 0_usize;
        for i in 10_000..11_000 {
            let probe = format!("{i:032x}");
            if bloom.might_contain(probe.as_bytes()) {
                fp += 1;
            }
        }
        assert!(fp < 30, "unexpectedly high false positive rate: {fp}/1000");

        // R11#6: tampered `k`, `bits`, or bitset data must fail validation and fail-open.
        let mut bad_k = bloom.clone();
        bad_k.k = 3;
        assert!(!bad_k.is_valid());
        assert!(bad_k.might_contain(b"definitely-not-inserted"));

        let mut bad_bits = bloom.clone();
        bad_bits.bits -= 8;
        assert!(!bad_bits.is_valid());
        assert!(bad_bits.might_contain(b"definitely-not-inserted"));

        let mut flipped = bloom.clone();
        let mut raw = b64_decode(&flipped.data).unwrap();
        raw[0] ^= 0xff;
        flipped.data = b64_encode(&raw);
        assert!(!flipped.is_valid());
        assert!(flipped.might_contain(b"definitely-not-inserted"));

        // R11#13: empty string key is indexed and matched without false negatives.
        let empty_bloom = BloomIndex::from_keys([""], 1).expect("empty key bloom");
        assert!(empty_bloom.is_valid());
        assert!(empty_bloom.might_contain(b""));
    }
}
