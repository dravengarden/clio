//! Compact, dependency-free Bloom filter serialized as compact base64 inside
//! `seg-<n>.idx.json` for O(1) cold-segment pruning on `trace_id`, `span_id`,
//! and `code` / `event_name` queries.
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

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BloomIndex {
    /// Number of hash probes (`k`).
    pub k: u8,
    /// Number of bits (`bits = decoded_bytes.len() * 8`).
    pub bits: u32,
    /// Standard base64-encoded bitset (no padding overhead issues).
    pub data: String,
}

impl BloomIndex {
    /// Build a compact Bloom filter for `keys`. Returns `None` if `keys` is empty or
    /// exceeds `MAX_BLOOM_KEYS` (fail-open to avoid bloated or saturated indexes).
    #[must_use]
    pub fn from_keys<'a>(
        keys: impl IntoIterator<Item = &'a str>,
        count_hint: usize,
    ) -> Option<Self> {
        if count_hint == 0 || count_hint > MAX_BLOOM_KEYS {
            return None;
        }
        // ~10 bits per key rounded up to a byte boundary, clamped to [8 B, 16 KiB].
        let target_bits = count_hint.saturating_mul(10);
        let num_bytes = target_bits
            .div_ceil(8)
            .clamp(MIN_BLOOM_BYTES, MAX_BLOOM_BYTES);
        let num_bits = (num_bytes * 8) as u64;
        let mut bytes = vec![0_u8; num_bytes];
        let mut inserted = 0_usize;
        for key in keys {
            if key.is_empty() {
                continue;
            }
            inserted += 1;
            let (h1, h2) = double_hash(key.as_bytes());
            for i in 0..u64::from(DEFAULT_K) {
                let pos = (h1.wrapping_add(i.wrapping_mul(h2)) % num_bits) as usize;
                bytes[pos >> 3] |= 1_u8 << (pos & 7);
            }
        }
        if inserted == 0 {
            return None;
        }
        Some(Self {
            k: DEFAULT_K,
            bits: num_bits as u32,
            data: b64_encode(&bytes),
        })
    }

    /// Return `false` ONLY if `key` is guaranteed absent from this segment.
    /// Returns `true` if `key` may be present OR if the stored filter is malformed (fail-open).
    #[must_use]
    pub fn might_contain(&self, key: &[u8]) -> bool {
        if self.k == 0 || self.bits == 0 || (self.bits as usize) > MAX_BLOOM_BYTES * 8 {
            return true;
        }
        let Some(bytes) = b64_decode(&self.data) else {
            return true;
        };
        let num_bits = u64::from(self.bits);
        if bytes.len().saturating_mul(8) < self.bits as usize {
            return true;
        }
        let (h1, h2) = double_hash(key);
        for i in 0..u64::from(self.k) {
            let pos = (h1.wrapping_add(i.wrapping_mul(h2)) % num_bits) as usize;
            if (bytes[pos >> 3] & (1_u8 << (pos & 7))) == 0 {
                return false;
            }
        }
        true
    }
}

fn fnv1a64(bytes: &[u8], seed: u64) -> u64 {
    let mut h = seed;
    for &b in bytes {
        h ^= u64::from(b);
        h = h.wrapping_mul(0x0100_0000_01b3);
    }
    h
}

fn splitmix64(mut x: u64) -> u64 {
    x = x.wrapping_add(0x9e37_79b9_7f4a_7c15);
    x = (x ^ (x >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    x = (x ^ (x >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    x ^ (x >> 31)
}

fn double_hash(bytes: &[u8]) -> (u64, u64) {
    let h1 = splitmix64(fnv1a64(bytes, 0xcbf2_9ce4_8422_2325));
    let h2 = splitmix64(fnv1a64(bytes, 0x8422_2325_cbf2_9ce4)) | 1;
    (h1, h2)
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

fn b64_val(b: u8) -> Option<u8> {
    match b {
        b'A'..=b'Z' => Some(b - b'A'),
        b'a'..=b'z' => Some(b - b'a' + 26),
        b'0'..=b'9' => Some(b - b'0' + 52),
        b'+' => Some(62),
        b'/' => Some(63),
        _ => None,
    }
}

fn b64_decode(input: &str) -> Option<Vec<u8>> {
    let bytes = input.as_bytes();
    if bytes.is_empty() || !bytes.len().is_multiple_of(4) {
        return None;
    }
    let mut out = Vec::with_capacity((bytes.len() / 4) * 3);
    for (idx, chunk) in bytes.chunks_exact(4).enumerate() {
        let is_last = (idx + 1) * 4 == bytes.len();
        let a = b64_val(chunk[0])?;
        let b = b64_val(chunk[1])?;
        out.push((a << 2) | (b >> 4));
        if chunk[2] == b'=' {
            if !is_last || chunk[3] != b'=' {
                return None;
            }
            break;
        }
        let c = b64_val(chunk[2])?;
        out.push((b << 4) | (c >> 2));
        if chunk[3] == b'=' {
            if !is_last {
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
    }
}
