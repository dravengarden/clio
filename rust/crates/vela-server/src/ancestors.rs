//! Fixed-capacity separate chaining with intrusive LRU and free list.
//! One bucket and one slot per entry. Index zero is the null link.
use std::{
    collections::HashMap,
    hash::{BuildHasher, RandomState},
    sync::Arc,
};
use vela_core::Definition;
use vela_otlp::{OtlpSpan, SpanKind};

#[derive(Default, Clone, Copy, Hash, PartialEq, Eq)]
struct Key {
    trace: [u8; 16],
    service: u64,
    id: [u8; 8],
}
#[derive(Clone, Copy, Default)]
struct Slot {
    key: Key,
    expires: u64,
    prev: u32,
    next: u32,
    chain: u32,
    hops: u8,
}

// Per-request changes, discarded on retry. Never hold the cache lock
// across disk reservation, eviction, or writer I/O.
#[derive(Default)]
pub(crate) struct Changes {
    consume: Vec<(Key, u64, u8)>,
    insert: Vec<(Key, u8)>,
}

pub(crate) struct Pending {
    buckets: Box<[u32]>,
    slots: Box<[Slot]>,
    head: u32,
    tail: u32,
    free: u32,
    ttl: u64,
    hash: RandomState,
}
/// Memory of a table with `n` entries.
pub(crate) fn memory(n: usize) -> usize {
    size_of::<Pending>() + (n + 1) * (size_of::<Slot>() + 4)
}
pub(crate) fn valid_capacity(n: usize) -> bool {
    n > 0 && n < (4_194_304 - size_of::<Pending>() - 128) / (size_of::<Slot>() + 4)
}

pub(crate) fn id<const N: usize>(s: &str) -> Option<[u8; N]> {
    if s.len() != 2 * N {
        return None;
    }
    let mut out = [0; N];
    for (b, pair) in out.iter_mut().zip(s.as_bytes().chunks_exact(2)) {
        *b = u8::from_str_radix(std::str::from_utf8(pair).ok()?, 16).ok()?;
    }
    Some(out)
}

impl Pending {
    pub(crate) fn new(cap: usize, ttl: u64) -> Self {
        assert!(valid_capacity(cap));
        let mut slots = vec![Slot::default(); cap + 1];
        for (i, slot) in slots.iter_mut().enumerate().take(cap).skip(1) {
            slot.next = i as u32 + 1;
        }
        Self {
            slots: slots.into_boxed_slice(),
            buckets: vec![0; cap].into_boxed_slice(),
            head: 0,
            tail: 0,
            free: 1,
            ttl,
            hash: RandomState::new(),
        }
    }
    fn bucket(&self, k: Key) -> usize {
        self.hash.hash_one(k) as usize % self.buckets.len()
    }
    fn find(&self, key: Key) -> Option<(u32, usize)> {
        let mut i = self.buckets[self.bucket(key)];
        let mut prev = 0;
        while i != 0 {
            let slot = &self.slots[i as usize];
            if slot.key == key {
                return Some((i, prev));
            }
            prev = i as usize;
            i = slot.chain;
        }
        None
    }

    fn take(&mut self, k: Key, now: u64) -> Option<u8> {
        let (i, prev) = self.find(k)?;
        let b = self.bucket(k);
        let s = self.slots[i as usize];
        if prev == 0 {
            self.buckets[b] = s.chain;
        } else {
            self.slots[prev].chain = s.chain;
        }
        if s.prev == 0 {
            self.head = s.next;
        } else {
            self.slots[s.prev as usize].next = s.next;
        }
        if s.next == 0 {
            self.tail = s.prev;
        } else {
            self.slots[s.next as usize].prev = s.prev;
        }
        self.slots[i as usize].next = self.free;
        self.free = i;
        (s.expires > now).then_some(s.hops)
    }

    pub(crate) fn commit(&mut self, changes: Changes, now: u64) {
        for (key, expires, hops) in changes.consume {
            // A concurrent batch may have refreshed the same key during I/O.
            if let Some((i, _)) = self.find(key) {
                let current = &self.slots[i as usize];
                if current.expires == expires && current.hops == hops {
                    self.take(key, now);
                }
            }
        }
        for (key, hops) in changes.insert {
            self.put(key, hops, now);
        }
    }

    fn put(&mut self, key: Key, hops: u8, now: u64) {
        let hops = hops.max(self.take(key, now).unwrap_or(0));
        if self.free == 0 {
            self.take(self.slots[self.head as usize].key, now);
        }
        let b = self.bucket(key);
        let i = self.free;
        self.free = self.slots[i as usize].next;
        self.slots[i as usize] = Slot {
            key,
            hops,
            expires: now.saturating_add(self.ttl),
            prev: self.tail,
            next: 0,
            chain: self.buckets[b],
        };
        self.buckets[b] = i;
        if self.tail == 0 {
            self.head = i;
        } else {
            self.slots[self.tail as usize].next = i;
        }
        self.tail = i;
    }

    pub(crate) fn plan_eligible(
        &self,
        batch: &[(Arc<Definition>, OtlpSpan)],
        keep: &mut [bool],
        eligible: Option<&[bool]>,
        now: u64,
    ) -> Changes {
        let mut changes = Changes::default();
        let keys: Vec<_> = batch
            .iter()
            .enumerate()
            .map(|(i, (def, s))| {
                if eligible.is_some_and(|e| !e[i]) {
                    return None;
                }
                Some(Key {
                    trace: id(&s.trace_id)?,
                    service: self.hash.hash_one(def.service_name()),
                    id: id(&s.span_id)?,
                })
            })
            .collect();
        let index: HashMap<Key, usize> = keys
            .iter()
            .enumerate()
            .filter_map(|(i, k)| Some(((*k)?, i)))
            .collect();
        // Stage at most one match for each ID in this batch. Ancestors
        // discovered during this walk must never restart the four-hop budget.
        let seeds: Vec<_> = keys
            .iter()
            .enumerate()
            .map(|(i, k)| {
                let pending = k.and_then(|key| {
                    if index[&key] != i {
                        return None;
                    }
                    let (slot, _) = self.find(key)?;
                    let s = &self.slots[slot as usize];
                    if s.expires <= now {
                        return None;
                    }
                    changes.consume.push((key, s.expires, s.hops));
                    Some(s.hops)
                });
                if keep[i] {
                    4
                } else if let Some(h) = pending {
                    keep[i] = true;
                    h - 1
                } else {
                    0
                }
            })
            .collect();
        for (mut i, hops) in seeds.into_iter().enumerate() {
            for remaining in (1..=hops).rev() {
                let span = &batch[i].1;
                let Some(mut k) = keys[i] else {
                    break;
                };
                if span.parent_provenance() == "remote" {
                    break;
                }
                let Some(parent) = span.parent_span_id.as_deref().and_then(id) else {
                    break;
                };
                k.id = parent;
                if let Some(&j) = index.get(&k) {
                    keep[j] = true;
                    i = j;
                } else {
                    if !(span.parent_provenance() == "unknown"
                        && matches!(span.kind, SpanKind::Server | SpanKind::Consumer))
                    {
                        changes.insert.push((k, remaining));
                    }
                    break;
                }
            }
        }
        changes
    }
}

#[test]
fn pending_capacity_expiry_refresh_and_eviction() {
    assert!(valid_capacity(64000));
    assert!(!valid_capacity(80000));
    let mut pending = Pending::new(2, 10);
    let k = |n| Key {
        service: n,
        ..Default::default()
    };
    pending.put(k(1), 3, 1);
    pending.put(k(2), 1, 2);
    pending.put(k(1), 1, 3);
    pending.put(k(3), 4, 4);
    assert_eq!(pending.take(k(2), 4), None);
    assert_eq!(pending.take(k(1), 12), Some(3));
    assert_eq!(pending.take(k(1), 12), None);
    assert_eq!(pending.take(k(3), 14), None);
    for n in 0..100_000 {
        pending.put(k(n), 4, n);
    }
    assert_eq!(pending.take(k(99999), 100_000), Some(4));
}
