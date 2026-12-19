//! `seg-<n>.blocks`: what each independently compressed part of a sealed
//! segment contains, so that a query reads only the parts that can match.
//!
//! The file only ever saves work. It is bound to the seal trailer of its payload
//! and to the version 7 index, which stays complete. Without a usable file,
//! readers read the whole payload through that index instead. Every block that
//! is read is checked against its content checksum.
//! See `docs/design/storage.md`.

// Writing version 7 is left to tests.
#[cfg_attr(not(any(test, feature = "legacy-writer")), allow(dead_code))]
mod build;
#[cfg(test)]
mod tests;

use crate::bloom::{KeyHash, double_hash, double_hash_ascii_lower, splitmix64};
use crate::cache::{self, Identity};
use crate::col::file::{Footer, Reader as ColumnReader, RowTest};
use crate::col::fuse::{Domain, Filter as Fuse, key, pair};
use crate::col::shred::{Column, Part};
use crate::col::{index, token};
use crate::{SegmentMeta, fs_security, layout, seal};
pub(crate) use build::BlocksBuilder;
#[cfg(any(test, feature = "legacy-writer"))]
pub(crate) use build::compress;
use std::collections::{BTreeMap, HashMap};
use std::io::{self, Read, Seek, SeekFrom};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use vela_core::{QuerySpec, Severity};

const MAGIC: &[u8; 8] = b"VELABLK\x02";
/// Larger files, and headers, are not read.
const MAX_FILE_BYTES: u64 = 64 << 20;
const MAX_HEADER_BYTES: u64 = 16 << 20;
/// Raw bytes of one block: it ends with the first line that reaches
/// [`build::BLOCK_BYTES`], and no stored line is longer than a record line.
const MAX_BLOCK_RAW_BYTES: u64 = (build::BLOCK_BYTES + crate::MAX_RECORD_LINE_BYTES) as u64;
/// The field whose largest value is kept for each block.
const LONGEST_KEY: &str = "duration_ms";
/// The span id of a record. Value filters leave its text to the `Span` filter,
/// and never prune on the key itself.
const SPAN_KEY: &str = "span_id";

/// One filter for each block and kind, stored kind by kind.
///
/// Exact values of fields are in three filters by the number of distinct
/// values that a key has in the block. `Value` marks every key that occurs, and
/// holds the values of keys with few of them. It also marks keys whose values
/// are in `ValueMid` or `ValueHigh`, and keys with too many values to keep.
/// Without room, those two are left out first.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Kind {
    Trace,
    Span,
    Code,
    Value,
    ValueMid,
    ValueHigh,
    Text,
}
const KINDS: [Kind; 7] = [
    Kind::Trace,
    Kind::Span,
    Kind::Code,
    Kind::Value,
    Kind::ValueMid,
    Kind::ValueHigh,
    Kind::Text,
];
impl Kind {
    /// Bits for each key, and probes. A block read in vain costs far more than
    /// a few bytes, so ids get a false positive rate near 0.3%.
    const fn density(self) -> (usize, u64) {
        match self {
            Self::Text => (8, 5),
            _ => (12, 8),
        }
    }
}

type Hash = (u64, u64);

/// The bits of a filter that `key` sets.
fn bits(len: usize, probes: u64, (h1, h2): Hash) -> impl Iterator<Item = (usize, u8)> {
    let bits = len as u64 * 8;
    (0..probes).map(move |i| {
        let at = h1.wrapping_add(i.wrapping_mul(h2)) % bits;
        ((at / 8) as usize, 1 << (at % 8))
    })
}
fn probe(filter: &[u8], probes: u64, key: Hash) -> bool {
    !filter.is_empty() && bits(filter.len(), probes, key).all(|(at, bit)| filter[at] & bit != 0)
}

/// What an entry of a value filter stands for.
#[derive(Clone, Copy)]
enum Entry {
    /// A key and one of its values.
    Pair = 0,
    /// The key occurs in the block.
    Present = 1,
    /// The key has more values than the budget; none of them are kept.
    LeftOut = 2,
    /// The values of the key are in the `ValueMid` filter.
    InMid = 3,
    /// The values of the key are in the `ValueHigh` filter.
    InHigh = 4,
}
/// The length of the key comes first, so that keys and values cannot run
/// together.
fn value_hash(entry: Entry, key: &str, value: &[u8]) -> Hash {
    let mut hash = KeyHash::new();
    hash.update(&[entry as u8]);
    hash.update(&(key.len() as u64).to_le_bytes());
    hash.update(key.as_bytes());
    hash.update(value);
    hash.finish()
}

/// Detects accidental damage, at several bytes for each cycle.
fn digest(bytes: &[u8]) -> u64 {
    let mut h = 0x517c_c1b7_2722_0a95 ^ bytes.len() as u64;
    let mut mix = |word: [u8; 8]| {
        h = (h ^ u64::from_le_bytes(word))
            .wrapping_mul(0x9e37_79b9_7f4a_7c15)
            .rotate_left(29);
    };
    let mut words = bytes.chunks_exact(8);
    for word in &mut words {
        mix(word.try_into().unwrap());
    }
    let mut last = [0; 8];
    last[..words.remainder().len()].copy_from_slice(words.remainder());
    mix(last);
    splitmix64(h)
}

fn damaged() -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, "damaged block index")
}

// Text search looks at runs of letters and their three-letter parts.

fn letter_runs(text: &[u8]) -> impl Iterator<Item = &[u8]> {
    text.split(|b| !b.is_ascii_alphabetic())
        .filter(|run| !run.is_empty())
}
/// The position of each three-letter part of a run among all of them.
fn fragments(run: &[u8]) -> impl Iterator<Item = usize> + '_ {
    run.windows(3).map(|part| {
        part.iter().fold(0, |at, b| {
            at * 26 + usize::from(b.to_ascii_lowercase() - b'a')
        })
    })
}
fn fragment_hash(at: usize) -> Hash {
    let h = splitmix64(at as u64);
    (h, splitmix64(h) | 1)
}
/// What every text that contains `needle` has. The first and last run of the
/// needle can be a part of a longer one there, so only the others are whole.
fn needle_hashes(needle: &str) -> Vec<Hash> {
    let mut hashes: Vec<Hash> = letter_runs(needle.as_bytes())
        .flat_map(fragments)
        .map(fragment_hash)
        .collect();
    let bytes = needle.as_bytes();
    let mut start = 0;
    for run in bytes.split(|b| !b.is_ascii_alphabetic()) {
        let end = start + run.len();
        if !run.is_empty() && start > 0 && end < bytes.len() {
            hashes.push(double_hash_ascii_lower(run));
        }
        start = end + 1;
    }
    hashes.sort_unstable();
    hashes.dedup();
    hashes
}

/// A header, whose every length is checked against what is left of it.
struct Input<'a>(&'a [u8]);
impl<'a> Input<'a> {
    fn bytes(&mut self, len: usize) -> io::Result<&'a [u8]> {
        let (bytes, rest) = self.0.split_at_checked(len).ok_or_else(damaged)?;
        self.0 = rest;
        Ok(bytes)
    }
    fn array<const N: usize>(&mut self) -> io::Result<[u8; N]> {
        Ok(self.bytes(N)?.try_into().unwrap())
    }
    fn number(&mut self) -> io::Result<u64> {
        let mut number = 0;
        for shift in (0..64).step_by(7) {
            let [byte] = self.array()?;
            number |= u64::from(byte & 127) << shift;
            if byte < 128 {
                return Ok(number);
            }
        }
        Err(damaged())
    }
    fn numbers<const N: usize>(&mut self) -> io::Result<[u64; N]> {
        let mut numbers = [0; N];
        for number in &mut numbers {
            *number = self.number()?;
        }
        Ok(numbers)
    }
    fn small(&mut self) -> io::Result<u32> {
        u32::try_from(self.number()?).map_err(|_| damaged())
    }
    fn text(&mut self) -> io::Result<&'a str> {
        let len = self.small()? as usize;
        std::str::from_utf8(self.bytes(len)?).map_err(|_| damaged())
    }
    /// Every item takes at least one byte, which bounds the allocation.
    fn list<T>(&mut self, mut item: impl FnMut(&mut Self) -> io::Result<T>) -> io::Result<Vec<T>> {
        let len = self.number()?;
        if len > self.0.len() as u64 {
            return Err(damaged());
        }
        (0..len).map(|_| item(self)).collect()
    }
}

#[derive(Debug)]
pub(crate) struct Block {
    offset: u64,
    len: usize,
    raw_len: usize,
    checksum: [u8; 4],
    /// Lines of the generation before this block.
    pub(crate) first_line: u64,
    pub(crate) records: u64,
    pub(crate) min_ts_ms: u64,
    pub(crate) max_ts_ms: u64,
    /// Service, level and number of records.
    pub(crate) counts: Vec<(u32, Severity, u64)>,
    longest: f64,
    /// Where each filter is within its section. `None` was omitted.
    filters: [Option<(usize, usize)>; KINDS.len()],
}

impl Block {
    /// Can a record here have a number of at least `least` under `key`?
    pub(crate) fn can_reach(&self, key: &str, least: &crate::Least) -> bool {
        key != LONGEST_KEY || self.longest >= least.get()
    }

    /// Whether all records, or none, are within these inclusive bounds. `None`
    /// means that only some are.
    pub(crate) fn within(&self, from_ms: u64, to_ms: u64) -> Option<bool> {
        if self.max_ts_ms < from_ms || self.min_ts_ms > to_ms {
            Some(false)
        } else {
            (from_ms <= self.min_ts_ms && self.max_ts_ms <= to_ms).then_some(true)
        }
    }
    pub(crate) fn stored_bytes(&self) -> usize {
        self.len
    }
}

/// The verified block index of one segment. Filters are read when needed.
#[derive(Debug)]
pub(crate) struct Blocks {
    payload: PathBuf,
    index: PathBuf,
    payload_len: u64,
    pub(crate) services: Vec<String>,
    definitions: Vec<Box<str>>,
    /// Definition `.2` applies to id `.1` after block `.0`.
    defined: Vec<(u32, u32, u32)>,
    /// No id ever changes its definition.
    stable: bool,
    pub(crate) parts: Vec<Block>,
    /// Offset, length and digest of the filters of each kind.
    sections: [(u64, usize, u64); KINDS.len()],
    /// The footer of a columnar segment, which has no file of its own.
    pub(crate) columns: Option<Arc<Footer>>,
    /// Their memory, if the cache keeps them.
    charge: Option<crate::cache::Charge>,
}

fn read_header(path: &Path) -> io::Result<(Vec<u8>, u64)> {
    let mut file = fs_security::open_regular_file_read(path)?;
    let file_len = file.metadata()?.len();
    let mut start = [0; 16];
    file.read_exact(&mut start)?;
    let (magic, len) = start.split_at(8);
    let len = u64::from_le_bytes(len.try_into().unwrap());
    if magic != MAGIC || len > MAX_HEADER_BYTES || file_len > MAX_FILE_BYTES || len + 24 > file_len
    {
        return Err(damaged());
    }
    let mut header = start.to_vec();
    header.resize(16 + len as usize + 8, 0);
    file.read_exact(&mut header[16..])?;
    let check = header.split_off(16 + len as usize);
    if check != digest(&header).to_le_bytes() {
        return Err(damaged());
    }
    Ok((header, file_len))
}

impl Blocks {
    /// What the index of version 7 or 8 of a segment says, and its blocks.
    /// `None` means to use that index.
    pub(crate) fn open(
        dir: &Path,
        n: u64,
        pace: Option<&vela_compute::Pacer>,
    ) -> Option<SegmentMeta> {
        let columns = dir.join(layout::col_name(n));
        let is_columnar = columns.symlink_metadata().is_ok();
        let index = dir.join(layout::idx_name(n));
        let blocks = dir.join(layout::blocks_name(n));
        let payload = if is_columnar {
            columns
        } else {
            dir.join(layout::seg_name(n))
        };
        // Any of them can be damaged or replaced on its own.
        let files = [&*payload, &index, &blocks];
        let files = Identity::of(&files[..if is_columnar { 2 } else { 3 }]);
        if let Some(files) = &files
            && let Some(meta) = cache::get(&payload, files)
        {
            return Some(meta);
        }
        let mut meta = if is_columnar {
            Self::read_columns(dir, n, pace)
        } else {
            Self::read(dir, n, pace).ok().flatten()
        }?;
        if let Some(files) = files
            && let Some(blocks) = meta.blocks.as_mut().and_then(Arc::get_mut)
        {
            blocks.charge = cache::charge(blocks.size());
            if blocks.charge.is_some() {
                cache::put(&payload, files, &meta);
            }
        }
        Some(meta)
    }

    /// About how much memory this takes.
    fn size(&self) -> usize {
        let texts = self.services.iter().map(String::len);
        let texts = texts.chain(self.definitions.iter().map(|text| text.len()));
        let parts = self.parts.iter();
        size_of::<Self>()
            + size_of::<SegmentMeta>()
            + texts.map(|len| len + 24).sum::<usize>()
            + self.defined.len() * 12
            + parts
                .map(|part| size_of::<Block>() + part.counts.len() * 16)
                .sum::<usize>()
            + self.columns.as_ref().map_or(0, |footer| footer.size())
    }

    /// The trusted version 8 index of a segment, with its footer.
    fn read_columns(dir: &Path, n: u64, pace: Option<&vela_compute::Pacer>) -> Option<SegmentMeta> {
        let index = dir.join(layout::idx_name(n));
        let payload = dir.join(layout::col_name(n));
        let bytes = crate::compute::bounded(&index, layout::MAX_INDEX_FILE_BYTES, pace).ok()?;
        let mut meta: SegmentMeta = serde_json::from_slice(&bytes).ok()?;
        if meta.version != crate::CURRENT_INDEX_VERSION
            || meta.meta_checksum != Some(meta.compute_meta_checksum())
        {
            return None;
        }
        let (_, stored) = meta.columns_of(&payload)?;
        if let Some(pace) = pace {
            pace.batch(stored.1.len());
        }
        let footer = Footer::decode(stored).ok()?;
        if footer.raw_len != meta.raw_bytes {
            return None;
        }
        let parts = footer.blocks.iter().map(|(counted, parts)| Block {
            offset: 0,
            len: counted.stored,
            raw_len: parts.raw_len,
            checksum: [0; 4],
            first_line: counted.first_line,
            records: counted.records,
            min_ts_ms: counted.min_ts_ms,
            max_ts_ms: counted.max_ts_ms,
            counts: counted
                .counts
                .iter()
                .map(|&(service, level, count)| {
                    (service, vela_core::severity_from_number(level), count)
                })
                .collect(),
            longest: counted.longest.unwrap_or(f64::NEG_INFINITY),
            filters: [None; KINDS.len()],
        });
        let mut known = HashMap::new();
        let mut defined = footer.defined.iter();
        meta.blocks = Some(Arc::new(Self {
            payload,
            index,
            payload_len: meta.compressed_bytes,
            services: footer.services.clone(),
            definitions: Vec::new(),
            defined: Vec::new(),
            stable: defined.all(|&(_, id, def)| known.insert(id, def).is_none_or(|old| old == def)),
            parts: parts.collect(),
            sections: Default::default(),
            columns: Some(Arc::new(footer)),
            charge: None,
        }));
        Some(meta)
    }

    fn read(
        dir: &Path,
        n: u64,
        pace: Option<&vela_compute::Pacer>,
    ) -> io::Result<Option<SegmentMeta>> {
        let payload = dir.join(layout::seg_name(n));
        let index = dir.join(layout::blocks_name(n));
        let (header, file_len) = read_header(&index)?;
        if let Some(pace) = pace {
            pace.batch(header.len());
        }
        let mut input = Input(&header[16..]);
        let id: [u8; 16] = input.array()?;
        let [
            generation,
            meta_checksum,
            payload_len,
            raw_bytes,
            sealed_ms,
            frames,
        ] = input.numbers()?;
        let file = std::fs::symlink_metadata(&payload)?;
        let expected = seal::Trailer {
            id,
            generation,
            frames,
            data_len: payload_len.checked_sub(seal::LEN).ok_or_else(damaged)?,
        };
        if generation != n
            || !file.is_file()
            || file.len() != payload_len
            || changed_ms(&file) > sealed_ms
            || !names_payload(dir, n, &expected, meta_checksum, raw_bytes, pace)
        {
            return Ok(None);
        }
        let services = input.list(|i| i.text().map(str::to_owned))?;
        let definitions: Vec<Box<str>> = input.list(|i| i.text().map(Into::into))?;
        let defined = input.list(|i| Ok((i.small()?, i.small()?, i.small()?)))?;
        let mut known = HashMap::new();
        let mut stable = true;
        for &(_, id, def) in &defined {
            if def as usize >= definitions.len() {
                return Err(damaged());
            }
            stable &= known.insert(id, def).is_none_or(|old| old == def);
        }
        let (mut offset, mut first_line, mut raw) = (0_u64, 0_u64, 0_u64);
        let mut sizes = [0_usize; KINDS.len()];
        let parts = input.list(|i| {
            let [len, raw_len, lines, records, min_ts_ms, span] = i.numbers()?;
            let counts = i.list(|i| {
                let (service, level, count) = (i.small()?, i.small()?, i.number()?);
                if service as usize >= services.len() {
                    return Err(damaged());
                }
                let level = u8::try_from(level).map_err(|_| damaged())?;
                Ok((service, vela_core::severity_from_number(level), count))
            })?;
            // A block ends with the first line that reaches its size, and
            // sealing refuses longer lines.
            if raw_len > MAX_BLOCK_RAW_BYTES {
                return Err(damaged());
            }
            let mut block = Block {
                offset,
                len: usize::try_from(len).map_err(|_| damaged())?,
                raw_len: usize::try_from(raw_len).map_err(|_| damaged())?,
                checksum: i.array()?,
                first_line,
                records,
                min_ts_ms,
                max_ts_ms: min_ts_ms.checked_add(span).ok_or_else(damaged)?,
                counts,
                longest: f64::from_le_bytes(i.array()?),
                filters: [None; KINDS.len()],
            };
            for (filter, size) in block.filters.iter_mut().zip(&mut sizes) {
                if let Some(len) = i.number()?.checked_sub(1) {
                    *filter = Some((*size, len as usize));
                    *size = size.checked_add(len as usize).ok_or_else(damaged)?;
                }
            }
            offset = offset.checked_add(len).ok_or_else(damaged)?;
            first_line = first_line.checked_add(lines).ok_or_else(damaged)?;
            raw = raw.checked_add(raw_len).ok_or_else(damaged)?;
            Ok(block)
        })?;
        let mut at = header.len() as u64 + 8;
        let mut sections = [(0, 0, 0); KINDS.len()];
        for (section, size) in sections.iter_mut().zip(sizes) {
            *section = (at, size, u64::from_le_bytes(input.array()?));
            at = at.checked_add(size as u64).ok_or_else(damaged)?;
        }
        if !input.0.is_empty()
            || offset.checked_add(seal::LEN) != Some(payload_len)
            || parts.len() as u64 != frames
            || raw != raw_bytes
            || at != file_len
        {
            return Err(damaged());
        }
        let mut meta = SegmentMeta::untrusted(layout::seg_name(n));
        meta.version = crate::LINES_INDEX_VERSION;
        meta.min_ts_ms = parts
            .iter()
            .filter(|b| b.records > 0)
            .map(|b| b.min_ts_ms)
            .min()
            .unwrap_or(0);
        meta.max_ts_ms = parts.iter().map(|b| b.max_ts_ms).max().unwrap_or(0);
        meta.record_count = parts.iter().map(|b| b.records).sum();
        meta.raw_bytes = raw_bytes;
        meta.compressed_bytes = payload_len;
        for &(_, level, count) in parts.iter().flat_map(|b| &b.counts) {
            *meta
                .level_counts
                .entry(level.as_str().to_owned())
                .or_insert(0) += count;
        }
        meta.services.clone_from(&services);
        meta.seal = Some(expected.id_hex());
        meta.frames = Some(frames);
        meta.meta_checksum = Some(meta_checksum);
        meta.blocks = Some(Arc::new(Self {
            payload,
            index,
            payload_len,
            services,
            definitions,
            defined,
            stable,
            parts,
            sections,
            columns: None,
            charge: None,
        }));
        Ok(Some(meta))
    }

    /// Filters of one kind, for all blocks. `None` when they are damaged.
    fn section(&self, kind: Kind, pace: Option<&vela_compute::Pacer>) -> Option<Vec<u8>> {
        let (at, len, check) = self.sections[kind as usize];
        // Past its deadline, a query reads no more filters: it keeps every
        // block, and reports the exhausted budget as it would anyway.
        if pace.is_some_and(|pace| pace.expired() || !pace.batch(len)) {
            return None;
        }
        #[cfg(test)]
        tests::SECTIONS_READ.set(tests::SECTIONS_READ.get() + 1);
        let mut file = fs_security::open_regular_file_read(&self.index).ok()?;
        file.seek(SeekFrom::Start(at)).ok()?;
        let mut bytes = vec![0; len];
        file.read_exact(&mut bytes).ok()?;
        (digest(&bytes) == check).then_some(bytes)
    }

    /// Which blocks can hold a record that matches `spec`. Reading filters is
    /// charged to `pace`.
    pub(crate) fn select(
        &self,
        spec: &QuerySpec,
        pace: Option<&vela_compute::Pacer>,
        damaged: &mut bool,
    ) -> Vec<bool> {
        let hints = spec.filter.as_ref().map(vela_core::Filter::index_hints);
        let wanted: Vec<bool> = self
            .services
            .iter()
            .map(|have| {
                spec.service
                    .as_ref()
                    .is_none_or(|want| vela_core::service_matches(have, want))
                    && hints
                        .as_ref()
                        .and_then(|h| h.services.as_ref())
                        .is_none_or(|wants| wants.contains(have))
            })
            .collect();
        let min_level = spec.min_level.max(hints.as_ref().and_then(|h| h.min_level));
        let keep: Vec<bool> = self
            .parts
            .iter()
            .map(|b| {
                spec.from_ms.is_none_or(|from| b.max_ts_ms >= from)
                    && spec.to_ms.is_none_or(|to| b.min_ts_ms <= to)
                    && b.counts.iter().any(|&(service, level, _)| {
                        wanted[service as usize] && min_level.is_none_or(|min| level >= min)
                    })
            })
            .collect();
        if let Some(footer) = &self.columns {
            let wanted = Wanted::new(spec, hints.as_ref());
            return self.select_columns(footer, &wanted, keep, pace, damaged);
        }
        let mut selection = Selection {
            blocks: self,
            pace,
            keep,
            sections: Default::default(),
        };
        if let Some(hints) = &hints {
            for (kind, values) in [
                (Kind::Trace, &hints.trace_ids),
                (Kind::Span, &hints.span_ids),
                (Kind::Code, &hints.codes),
                (Kind::Code, &hints.event_names),
            ] {
                if let Some(values) = values {
                    selection.retain_any(kind, values);
                }
            }
        }
        if let Some(code) = &spec.code {
            selection.retain_any(Kind::Code, std::slice::from_ref(code));
        }
        for (key, value) in &spec.field_equals {
            selection.retain_values(key, std::slice::from_ref(value));
        }
        for (key, values) in hints.iter().flat_map(|h| &h.values) {
            selection.retain_values(key, values);
        }
        if let Some(needle) = &spec.contains {
            let hashes = needle_hashes(needle);
            if !hashes.is_empty() {
                selection.retain(Kind::Text, |filter, probes| {
                    hashes.iter().all(|&hash| probe(filter, probes, hash))
                });
            }
        }
        selection.keep
    }

    fn select_columns(
        &self,
        footer: &Footer,
        wanted: &Wanted,
        mut keep: Vec<bool>,
        pace: Option<&vela_compute::Pacer>,
        damaged: &mut bool,
    ) -> Vec<bool> {
        let number = |path: &str| footer.path(path);
        let paths: Vec<_> = wanted.pairs.iter().map(|pair| number(&pair.0)).collect();
        let mut reader = None;
        for (keep, (_, parts)) in keep.iter_mut().zip(&footer.blocks) {
            if !*keep {
                continue;
            }
            // The directory of paths costs no read.
            let mut pairs = Vec::new();
            if let Some(directory) = &parts.paths {
                for (&path, (_, keys)) in paths.iter().zip(&wanted.pairs) {
                    match path.filter(|path| directory.binary_search(path).is_ok()) {
                        None => *keep = false,
                        Some(path) if parts.over_budget.binary_search(&path).is_err() => {
                            pairs.push(keys);
                        }
                        Some(_) => {}
                    }
                }
            }
            let pairs = (index::Kind::Pair, pairs);
            let all = wanted.any.iter().map(|(kind, keys)| (*kind, vec![keys]));
            for (kind, sets) in all.chain([pairs]) {
                if !*keep || sets.is_empty() {
                    continue;
                }
                // Past its deadline, a query reads no more filters: it keeps
                // every block, and reports the exhausted budget anyway.
                if pace.is_some_and(vela_compute::Pacer::expired) {
                    return vec![true; footer.blocks.len()];
                }
                let found = self.filter(&mut reader, parts, kind, pace, |filter| {
                    sets.iter()
                        .all(|keys| keys.iter().any(|&key| filter.has(key)))
                });
                *damaged |= found.is_err();
                *keep = found.unwrap_or(true);
            }
            if *keep && !wanted.text.is_empty() {
                let found = self.filter(&mut reader, parts, index::Kind::Text, pace, |filter| {
                    wanted.text.iter().all(|&key| filter.has(key))
                });
                *damaged |= found.is_err();
                *keep = found.unwrap_or(true);
            }
        }
        keep
    }

    /// What `test` says of a filter. One that is missing excludes nothing, and
    /// neither may one that is damaged.
    fn filter(
        &self,
        reader: &mut Option<ColumnReader>,
        parts: &crate::col::file::Parts,
        kind: index::Kind,
        pace: Option<&vela_compute::Pacer>,
        test: impl Fn(&Fuse<'_>) -> bool,
    ) -> io::Result<bool> {
        let open = match reader {
            Some(open) => open,
            None => reader.insert(self.open_columns()?),
        };
        let Some(bytes) = open.filter(parts, kind as usize)? else {
            return Ok(true);
        };
        if let Some(pace) = pace {
            pace.batch(bytes.len());
        }
        Ok(Fuse::parse(&bytes).is_none_or(|filter| test(&filter)))
    }

    /// Whether no id ever changes its definition.
    pub(crate) fn is_stable(&self) -> bool {
        self.stable
    }

    /// Open the payload of a columnar segment.
    pub(crate) fn open_columns(&self) -> io::Result<ColumnReader> {
        let file = fs_security::open_regular_file_read(&self.payload)?;
        if file.metadata()?.len() != self.payload_len {
            return Err(damaged());
        }
        ColumnReader::new(file)
    }

    /// One record for every service and level in `block`, with its count. Only
    /// these two fields are right, and the time is one within the block.
    pub(crate) fn count_rows<'a>(
        &'a self,
        block: &'a Block,
    ) -> impl Iterator<Item = (vela_core::Row, u64)> + 'a {
        block.counts.iter().map(|&(service, level, count)| {
            let mut row = vela_core::LogRecord::default().into_row(None);
            row.service.clone_from(&self.services[service as usize]);
            row.level = level;
            row.ts_ms = block.min_ts_ms;
            (row, count)
        })
    }

    /// Definitions to decode before block `number`.
    fn definitions_before(&self, number: usize, defined: &mut bool) -> Vec<&str> {
        let (all, lines) = match &self.columns {
            Some(footer) => (&footer.defined, &footer.definitions),
            None => (&self.defined, &self.definitions),
        };
        let line = |def: u32| &*lines[def as usize];
        if !self.stable {
            let mut current = BTreeMap::new();
            for &(from, id, def) in all {
                if (from as usize) < number {
                    current.insert(id, def);
                }
            }
            current.into_values().map(line).collect()
        } else if std::mem::replace(defined, true) {
            Vec::new()
        } else {
            // Sealing refuses a record that comes before its definition.
            all.iter().map(|&(_, _, def)| line(def)).collect()
        }
    }

    /// The number of records of each block, if none is kept as a line.
    pub(crate) fn records_in_columns(&self) -> Option<Vec<usize>> {
        let blocks = self.columns.as_ref()?.blocks.iter();
        blocks
            .map(|(counted, parts)| (counted.records == parts.rows as u64).then_some(parts.rows))
            .collect()
    }

    pub(crate) fn reader(&self) -> io::Result<BlockReader<'_>> {
        let file = fs_security::open_regular_file_read(&self.payload)?;
        if file.metadata()?.len() != self.payload_len {
            return Err(damaged());
        }
        let columns = match &self.columns {
            Some(_) => Some(ColumnReader::new(file.try_clone()?)?),
            None => None,
        };
        Ok(BlockReader {
            columns,
            index: self,
            file,
            decoder: zstd::bulk::Decompressor::new()?,
            packed: Vec::new(),
            raw: Vec::new(),
            defined: false,
        })
    }
}

/// What records have to contain to match a query, as keys of filters.
struct Wanted {
    /// Any key of each.
    any: Vec<(index::Kind, Vec<u64>)>,
    /// Any value of each path.
    pairs: Vec<(String, Vec<u64>)>,
    /// All of these.
    text: Vec<u64>,
}
impl Wanted {
    fn new(spec: &QuerySpec, hints: Option<&vela_core::IndexHints>) -> Self {
        let mut any = Vec::new();
        let mut add = |kind, domain, values: &[String], fold: bool| {
            let key = |value: &String| {
                if fold {
                    // As the ids of records are stored.
                    key(domain, value.to_ascii_lowercase().as_bytes())
                } else {
                    key(domain, value.as_bytes())
                }
            };
            any.push((kind, values.iter().map(key).collect()));
        };
        if let Some(hints) = hints {
            for (kind, domain, values, fold) in [
                (index::Kind::Trace, Domain::Trace, &hints.trace_ids, true),
                (index::Kind::Span, Domain::Span, &hints.span_ids, true),
                (index::Kind::Code, Domain::Code, &hints.codes, false),
                (index::Kind::Code, Domain::Code, &hints.event_names, false),
            ] {
                if let Some(values) = values {
                    add(kind, domain, values, fold);
                }
            }
        }
        if let Some(code) = &spec.code {
            let code = std::slice::from_ref(code);
            add(index::Kind::Code, Domain::Code, code, false);
        }
        let equal = spec.field_equals.iter();
        let equal = equal.map(|(path, value)| (path, std::slice::from_ref(value)));
        let hinted = hints.into_iter().flat_map(|hints| &hints.values);
        let hinted = hinted.map(|(path, values)| (path, &values[..]));
        let pairs = equal.chain(hinted).map(|(path, values)| {
            let keys = values.iter().map(|value| pair(path, value.as_bytes()));
            (path.clone(), keys.collect())
        });
        Self {
            any,
            pairs: pairs.collect(),
            text: spec
                .contains
                .as_deref()
                .map_or_else(Vec::new, token::needle),
        }
    }
}

/// The blocks that one selection keeps, and the filters that it read, each
/// at most once.
struct Selection<'b> {
    blocks: &'b Blocks,
    pace: Option<&'b vela_compute::Pacer>,
    keep: Vec<bool>,
    /// Read when first needed. `None` is damaged.
    sections: [std::cell::OnceCell<Option<Vec<u8>>>; KINDS.len()],
}

impl Selection<'_> {
    fn section(&self, kind: Kind) -> Option<&[u8]> {
        self.sections[kind as usize]
            .get_or_init(|| self.blocks.section(kind, self.pace))
            .as_deref()
    }

    /// Drop the blocks whose filter fails `test`.
    fn retain(&mut self, kind: Kind, test: impl Fn(&[u8], u64) -> bool) {
        if !self.keep.contains(&true) {
            return;
        }
        let blocks = self.blocks;
        let mut keep = std::mem::take(&mut self.keep);
        if let Some(section) = self.section(kind) {
            let (_, probes) = kind.density();
            for (keep, block) in keep.iter_mut().zip(&blocks.parts) {
                if *keep && let Some((at, len)) = block.filters[kind as usize] {
                    *keep = test(&section[at..at + len], probes);
                }
            }
        }
        self.keep = keep;
    }

    fn retain_any(&mut self, kind: Kind, values: &[String]) {
        let keys: Vec<Hash> = values.iter().map(|v| double_hash(v.as_bytes())).collect();
        self.retain(kind, |filter, probes| {
            keys.iter().any(|&key| probe(filter, probes, key))
        });
    }

    /// Drop the blocks where `key` has none of `values`. A missing filter, a
    /// key over its budget and a left-out filter keep a block.
    fn retain_values(&mut self, key: &str, values: &[String]) {
        if key == SPAN_KEY || !self.keep.contains(&true) {
            return;
        }
        let blocks = self.blocks;
        let mut keep = std::mem::take(&mut self.keep);
        let marked = |entry| value_hash(entry, key, &[]);
        let (_, probes) = Kind::Value.density();
        let pairs: Vec<Hash> = values
            .iter()
            .map(|value| value_hash(Entry::Pair, key, value.as_bytes()))
            .collect();
        // For each kept block: dropped, kept, or which tiers to look at.
        let mut tiers = Vec::new();
        if let Some(base) = self.section(Kind::Value) {
            for (number, (keep, block)) in keep.iter_mut().zip(&blocks.parts).enumerate() {
                let Some((at, len)) = block.filters[Kind::Value as usize] else {
                    continue;
                };
                if !*keep {
                    continue;
                }
                let base = &base[at..at + len];
                let has = |hash| probe(base, probes, hash);
                if !has(marked(Entry::Present)) {
                    *keep = false;
                } else if !has(marked(Entry::LeftOut)) && !pairs.iter().any(|&pair| has(pair)) {
                    tiers.push((
                        number,
                        has(marked(Entry::InMid)),
                        has(marked(Entry::InHigh)),
                    ));
                }
            }
        }
        // Only the tiers that are needed are read.
        if tiers.iter().any(|t| t.1) {
            self.section(Kind::ValueMid);
        }
        if tiers.iter().any(|t| t.2) {
            self.section(Kind::ValueHigh);
        }
        for (number, mid, high) in tiers {
            let block = &blocks.parts[number];
            // A tier filter that was left out keeps every block that uses it.
            keep[number] = [(mid, Kind::ValueMid), (high, Kind::ValueHigh)]
                .into_iter()
                .any(|(marked, kind)| {
                    marked
                        && tier(
                            self.sections[kind as usize]
                                .get()
                                .and_then(Option::as_deref),
                            block,
                            kind,
                        )
                        .is_none_or(|tier| pairs.iter().any(|&pair| probe(tier, probes, pair)))
                });
        }
        self.keep = keep;
    }
}

/// The filter of `kind` for `block`, if it was kept and is intact.
fn tier<'a>(section: Option<&'a [u8]>, block: &Block, kind: Kind) -> Option<&'a [u8]> {
    let (at, len) = block.filters[kind as usize]?;
    section?.get(at..at + len)
}

/// Is the version 7 index of generation `n` trusted, and does it describe the
/// payload as the block index does?
fn names_payload(
    dir: &Path,
    n: u64,
    trailer: &seal::Trailer,
    checksum: u64,
    raw_bytes: u64,
    pace: Option<&vela_compute::Pacer>,
) -> bool {
    let Ok(bytes) = crate::compute::bounded(
        &dir.join(layout::idx_name(n)),
        layout::MAX_INDEX_FILE_BYTES,
        pace,
    ) else {
        return false;
    };
    let Ok(meta) = serde_json::from_slice::<SegmentMeta>(&bytes) else {
        return false;
    };
    meta.version == crate::LINES_INDEX_VERSION
        && meta.meta_checksum == Some(checksum)
        && meta.compressed_bytes == trailer.data_len + seal::LEN
        && meta.raw_bytes == raw_bytes
        && meta.expected_trailer() == Some(*trailer)
        // The checksum over all of it, and the trailer of the payload.
        && meta.trust_for(&dir.join(layout::seg_name(n))) == crate::MetaTrust::Trusted
}

/// When the content, owner or mode of a file last changed.
pub(crate) fn changed_ms(file: &std::fs::Metadata) -> u64 {
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        (file.ctime() * 1000 + file.ctime_nsec() / 1_000_000).max(0) as u64
    }
    #[cfg(not(unix))]
    {
        file.modified()
            .ok()
            .and_then(|t| t.duration_since(std::time::UNIX_EPOCH).ok())
            .map_or(u64::MAX, |d| d.as_millis() as u64)
    }
}

/// Reads blocks in any order.
pub(crate) struct BlockReader<'a> {
    index: &'a Blocks,
    columns: Option<ColumnReader>,
    file: std::fs::File,
    decoder: zstd::bulk::Decompressor<'static>,
    packed: Vec<u8>,
    raw: Vec<u8>,
    defined: bool,
}

/// One verified block.
pub(crate) struct Text<'a> {
    /// Forget earlier definitions first.
    pub(crate) reset: bool,
    /// Definitions to decode before `lines`.
    pub(crate) definitions: Vec<&'a str>,
    pub(crate) lines: &'a str,
    /// Without it, all lines of the block are there.
    pub(crate) numbers: Option<Vec<u32>>,
}

impl BlockReader<'_> {
    /// Lines of a columnar block that are neither records nor definitions,
    /// with the number of records before each.
    pub(crate) fn marks(&mut self, number: usize) -> io::Result<Vec<(usize, String)>> {
        let (Some(footer), Some(columns)) = (&self.index.columns, &mut self.columns) else {
            return Err(damaged());
        };
        let parts = &footer.blocks[number].1;
        if parts.rows == parts.lines {
            return Ok(Vec::new());
        }
        let found = columns.columns(footer, number, |id| id.0 == Part::Other)?;
        let Some((_, Column::Others(others))) = found.first() else {
            return Err(damaged());
        };
        let text = |text: &[u8]| String::from_utf8(text.to_vec()).map_err(|_| damaged());
        let marks = others.unknown();
        marks.map(|(at, mark)| Ok((at, text(mark)?))).collect()
    }

    /// An error concerns this block only.
    pub(crate) fn read(&mut self, number: usize) -> io::Result<Text<'_>> {
        self.read_matching(number, None)
    }

    /// As [`Self::read`], which can leave out records that fail `test`.
    pub(crate) fn read_matching(
        &mut self,
        number: usize,
        test: Option<&RowTest>,
    ) -> io::Result<Text<'_>> {
        let index = self.index;
        let block = &index.parts[number];
        if let (Some(footer), Some(columns)) = (&index.columns, &mut self.columns) {
            self.raw.clear();
            let test = test.filter(|test| test.applies(footer, number));
            let numbers = if let Some(test) = test {
                Some(columns.matching_lines(footer, number, test, &mut self.raw)?)
            } else {
                columns.lines(footer, number, &mut self.raw)?;
                None
            };
            return Ok(Text {
                numbers,
                reset: !index.stable,
                definitions: index.definitions_before(number, &mut self.defined),
                lines: std::str::from_utf8(&self.raw).map_err(|_| damaged())?,
            });
        }
        self.packed.clear();
        self.packed.try_reserve(block.len).map_err(|_| damaged())?;
        self.packed.resize(block.len, 0);
        self.file.seek(SeekFrom::Start(block.offset))?;
        self.file.read_exact(&mut self.packed)?;
        if self.packed.last_chunk() != Some(&block.checksum) || !seal::has_checksum(&self.packed) {
            return Err(damaged());
        }
        self.raw.clear();
        self.raw.try_reserve(block.raw_len).map_err(|_| damaged())?;
        // This also compares the content with the checksum.
        self.decoder
            .decompress_to_buffer(&self.packed, &mut self.raw)?;
        if self.raw.len() != block.raw_len {
            return Err(damaged());
        }
        Ok(Text {
            numbers: None,
            reset: !index.stable,
            definitions: index.definitions_before(number, &mut self.defined),
            lines: std::str::from_utf8(&self.raw).map_err(|_| damaged())?,
        })
    }
}
