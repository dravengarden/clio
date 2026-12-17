//! Writing a block index, and the payload that it describes.

use super::{
    FRAGMENTS, Hash, KINDS, Kind, LONGEST_KEY, MAGIC, bits, damaged, digest, fragment_hash,
    fragments, letter_runs,
};
use crate::SegmentMeta;
use crate::bloom::{double_hash, double_hash_ascii_lower};
use serde_json::Value;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::io::{self, Read, Write};
use vela_core::Row;

/// A block ends with the first line that reaches this size.
const BLOCK_BYTES: usize = 256 * 1024;
/// Distinct keys of one filter before it is omitted.
const MAX_KEYS: usize = 64 * 1024;

#[derive(Default)]
struct KeySet {
    keys: HashSet<Hash, std::hash::BuildHasherDefault<crate::bloom::MixedHasher>>,
    omitted: bool,
}
impl KeySet {
    fn insert(&mut self, key: Hash) {
        if !self.omitted && self.keys.insert(key) && self.keys.len() > MAX_KEYS {
            self.omitted = true;
            self.keys.clear();
        }
    }
    /// The filter for the keys so far, which are then forgotten. `None` if it
    /// would miss some.
    fn take_filter(&mut self, kind: Kind) -> Option<Vec<u8>> {
        let (density, probes) = kind.density();
        let mut filter = vec![0_u8; (self.keys.len() * density).div_ceil(8)];
        let len = filter.len();
        for key in self.keys.drain() {
            for (at, bit) in bits(len, probes, key) {
                filter[at] |= bit;
            }
        }
        (!std::mem::take(&mut self.omitted)).then_some(filter)
    }
}

/// One block whose payload is not written yet.
struct Draft {
    raw_len: usize,
    lines: u64,
    records: u64,
    min_ts_ms: u64,
    max_ts_ms: u64,
    longest: f64,
    counts: BTreeMap<(u32, u8), u64>,
    filters: [Option<Vec<u8>>; KINDS.len()],
}
impl Default for Draft {
    fn default() -> Self {
        Self {
            raw_len: 0,
            lines: 0,
            records: 0,
            min_ts_ms: u64::MAX,
            max_ts_ms: 0,
            longest: f64::NEG_INFINITY,
            counts: BTreeMap::new(),
            filters: Default::default(),
        }
    }
}

/// Gathers the index while a raw generation is read for its version 6 index.
pub(crate) struct BlocksBuilder {
    done: Vec<Draft>,
    open: Draft,
    keys: [KeySet; KINDS.len()],
    fragments: Box<[u64; FRAGMENTS.div_ceil(64)]>,
    services: HashMap<String, u32>,
    definitions: HashMap<Box<str>, u32>,
    defined: Vec<(u32, u32, u32)>,
    current: HashMap<u32, u32>,
}
impl Default for BlocksBuilder {
    fn default() -> Self {
        Self {
            done: Vec::new(),
            open: Draft::default(),
            keys: Default::default(),
            fragments: Box::new([0; FRAGMENTS.div_ceil(64)]),
            services: HashMap::new(),
            definitions: HashMap::new(),
            defined: Vec::new(),
            current: HashMap::new(),
        }
    }
}

/// The largest number under [`LONGEST_KEY`] at any depth. A reader has to judge
/// anything else under that key.
fn longest(key: &str, value: &Value) -> f64 {
    if key == LONGEST_KEY {
        return value.as_f64().unwrap_or(f64::INFINITY);
    }
    let most = |values: &mut dyn Iterator<Item = f64>| values.fold(f64::NEG_INFINITY, f64::max);
    match value {
        Value::Object(map) => most(&mut map.iter().map(|(key, value)| longest(key, value))),
        Value::Array(items) => most(&mut items.iter().map(|item| longest("", item))),
        _ => f64::NEG_INFINITY,
    }
}

fn number_of<K: std::hash::Hash + Eq + for<'a> From<&'a str> + std::borrow::Borrow<str>>(
    table: &mut HashMap<K, u32>,
    text: &str,
) -> u32 {
    if let Some(&number) = table.get(text) {
        return number;
    }
    let number = table.len() as u32;
    table.insert(text.into(), number);
    number
}

impl BlocksBuilder {
    pub(crate) fn definition(&mut self, id: u32, line: &str) {
        let def = number_of(&mut self.definitions, line);
        if self.current.insert(id, def) != Some(def) {
            self.defined.push((self.done.len() as u32, id, def));
        }
    }

    pub(crate) fn record(&mut self, row: &Row) {
        let open = &mut self.open;
        open.records += 1;
        open.min_ts_ms = open.min_ts_ms.min(row.ts_ms);
        open.max_ts_ms = open.max_ts_ms.max(row.ts_ms);
        for (key, value) in &row.fields {
            open.longest = open.longest.max(longest(key, value));
        }
        let service = number_of(&mut self.services, &row.service);
        *open
            .counts
            .entry((service, vela_core::severity_number(row.level)))
            .or_insert(0) += 1;

        let [traces, spans, codes, units, text] = &mut self.keys;
        let field = |name| row.fields.get(name).and_then(Value::as_str);
        if let Some(id) = &row.trace_id {
            traces.insert(double_hash_ascii_lower(id.as_bytes()));
        }
        if let Some(id) = field("span_id") {
            spans.insert(double_hash_ascii_lower(id.as_bytes()));
        }
        for code in row.code.as_deref().into_iter().chain(field("event_name")) {
            codes.insert(double_hash(code.as_bytes()));
        }
        // `QuerySpec` compares other values with their JSON text.
        match row.fields.get("systemd.unit") {
            Some(Value::String(unit)) => units.insert(double_hash(unit.as_bytes())),
            Some(unit) => units.insert(double_hash(unit.to_string().as_bytes())),
            None => {}
        }
        // Every value that `QuerySpec::contains` looks at.
        let values = std::iter::once(row.msg.as_str())
            .chain(row.code.as_deref())
            .chain(row.fields.values().filter_map(Value::as_str));
        for run in values.flat_map(letter_runs) {
            text.insert(double_hash_ascii_lower(run));
            for at in fragments(run) {
                self.fragments[at / 64] |= 1 << (at % 64);
            }
        }
    }

    /// Account for a stored line of `len` bytes, after its content.
    pub(crate) fn end_line(&mut self, len: usize) {
        self.open.raw_len += len;
        self.open.lines += 1;
        if self.open.raw_len >= BLOCK_BYTES {
            self.end_block();
        }
    }

    fn end_block(&mut self) {
        for (word, bits) in self.fragments.iter_mut().enumerate() {
            while *bits != 0 {
                let at = word * 64 + bits.trailing_zeros() as usize;
                self.keys[Kind::Text as usize].insert(fragment_hash(at));
                *bits &= *bits - 1;
            }
        }
        let mut block = std::mem::take(&mut self.open);
        for kind in KINDS {
            block.filters[kind as usize] = self.keys[kind as usize].take_filter(kind);
        }
        self.done.push(block);
    }

    /// The raw length of each block. Together they cover the generation.
    pub(crate) fn finish(&mut self) -> Vec<usize> {
        if self.open.raw_len > 0 {
            self.end_block();
        }
        self.done.iter().map(|block| block.raw_len).collect()
    }

    /// Space to reserve for the file before its exact size is known.
    pub(crate) fn upper_bound(&self) -> u64 {
        let blocks = self.done.iter().map(|block| {
            let filters = block.filters.iter().flatten().map(Vec::len).sum::<usize>();
            128 + block.counts.len() * 20 + filters
        });
        let names = self.services.keys().map(|text| text.len() + 10);
        let definitions = self.definitions.keys().map(|text| text.len() + 10);
        (blocks.chain(names).chain(definitions).sum::<usize>() + self.defined.len() * 15 + 512)
            as u64
    }

    /// The file for a payload whose blocks were written as `frames`. `None`
    /// when a reader could not use it, or when it would not pay off.
    pub(crate) fn encode(
        self,
        meta: &SegmentMeta,
        frames: &[Frame],
        sealed_ms: u64,
    ) -> Option<Vec<u8>> {
        if self.current.len() >= vela_core::MAX_FILE_DEFS || frames.len() != self.done.len() {
            return None;
        }
        let mut out = Vec::new();
        put_text(&mut out, meta.payload_tag.as_deref()?);
        put_all(
            &mut out,
            [
                meta.meta_checksum?,
                meta.compressed_bytes,
                meta.raw_bytes,
                sealed_ms,
            ],
        );
        put_table(&mut out, &self.services);
        put_table(&mut out, &self.definitions);
        put(&mut out, self.defined.len() as u64);
        for (block, id, def) in self.defined {
            put_all(&mut out, [block, id, def].map(u64::from));
        }
        put(&mut out, self.done.len() as u64);
        for (block, frame) in self.done.iter().zip(frames) {
            // A block of definitions only has no time.
            let min = block.min_ts_ms.min(block.max_ts_ms);
            put_all(
                &mut out,
                [
                    frame.len,
                    block.raw_len as u64,
                    block.lines,
                    block.records,
                    min,
                    block.max_ts_ms - min,
                    block.counts.len() as u64,
                ],
            );
            for (&(service, level), &count) in &block.counts {
                put_all(&mut out, [service.into(), level.into(), count]);
            }
            out.extend(frame.checksum);
            out.extend(block.longest.to_le_bytes());
            for filter in &block.filters {
                put(&mut out, filter.as_ref().map_or(0, |f| f.len() as u64 + 1));
            }
        }
        let sections = KINDS.map(|kind| {
            self.done
                .iter()
                .filter_map(|block| block.filters[kind as usize].as_deref())
                .collect::<Vec<_>>()
                .concat()
        });
        for section in &sections {
            out.extend(digest(section).to_le_bytes());
        }
        let mut file = MAGIC.to_vec();
        file.extend((out.len() as u64).to_le_bytes());
        file.extend(&out);
        file.extend(digest(&file).to_le_bytes());
        for section in sections {
            file.extend(section);
        }
        // Many distinct services or definitions can outgrow the records.
        (file.len() as u64 <= (meta.compressed_bytes / 4).max(64 * 1024)).then_some(file)
    }
}

/// Where a block ended up in the payload.
pub(crate) struct Frame {
    len: u64,
    /// The content checksum, which ends a zstd frame.
    checksum: [u8; 4],
}

/// Compress `raw` as one frame for each length in `cuts`.
pub(crate) fn compress(
    mut raw: impl Read,
    cuts: &[usize],
    level: i32,
    out: &mut impl Write,
) -> io::Result<Vec<Frame>> {
    let mut encoder = zstd::bulk::Compressor::new(level)?;
    encoder.include_checksum(true)?;
    let (mut block, mut packed) = (Vec::new(), Vec::new());
    cuts.iter()
        .map(|&len| {
            block.resize(len, 0);
            raw.read_exact(&mut block)?;
            packed.clear();
            packed.reserve(zstd::zstd_safe::compress_bound(len));
            encoder.compress_to_buffer(&block, &mut packed)?;
            out.write_all(&packed)?;
            Ok(Frame {
                len: packed.len() as u64,
                checksum: *packed.last_chunk().ok_or_else(damaged)?,
            })
        })
        .collect()
}

fn put(out: &mut Vec<u8>, mut number: u64) {
    while number >= 128 {
        out.push(number as u8 | 128);
        number >>= 7;
    }
    out.push(number as u8);
}
fn put_all<const N: usize>(out: &mut Vec<u8>, numbers: [u64; N]) {
    for number in numbers {
        put(out, number);
    }
}
fn put_text(out: &mut Vec<u8>, text: &str) {
    put(out, text.len() as u64);
    out.extend(text.as_bytes());
}
fn put_table<K: std::borrow::Borrow<str>>(out: &mut Vec<u8>, table: &HashMap<K, u32>) {
    let mut texts: Vec<(u32, &str)> = table.iter().map(|(k, &i)| (i, k.borrow())).collect();
    texts.sort_unstable();
    put(out, texts.len() as u64);
    for (_, text) in texts {
        put_text(out, text);
    }
}
