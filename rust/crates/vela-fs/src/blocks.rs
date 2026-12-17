//! `seg-<n>.blocks`: what each independently compressed part of a sealed
//! segment contains, so that a query reads only the parts that can match.
//!
//! The file only ever saves work. It is bound to its payload and to the version
//! 6 index, which stays complete. Without a usable file, or when a segment was
//! not verified recently, readers verify and read the whole payload instead.
//! See `docs/design/storage.md`.

mod build;
#[cfg(test)]
mod tests;

use crate::bloom::{double_hash, double_hash_ascii_lower, splitmix64};
use crate::{SegmentMeta, checks::Checks, fs_security, layout};
pub(crate) use build::{BlocksBuilder, compress};
use std::cell::Cell;
use std::collections::{BTreeMap, HashMap};
use std::io::{self, Read, Seek, SeekFrom};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use vela_core::{QuerySpec, Severity};

const MAGIC: &[u8; 8] = b"VELABLK\x01";
/// Larger files, and headers, are not read.
const MAX_FILE_BYTES: u64 = 64 << 20;
const MAX_HEADER_BYTES: u64 = 16 << 20;
/// The field whose largest value is kept for each block.
const LONGEST_KEY: &str = "duration_ms";

/// One filter for each block and kind, stored kind by kind.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Kind {
    Trace,
    Span,
    Code,
    Unit,
    Text,
}
const KINDS: [Kind; 5] = [Kind::Trace, Kind::Span, Kind::Code, Kind::Unit, Kind::Text];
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
const FRAGMENTS: usize = 26 * 26 * 26;

fn letter_runs(text: &str) -> impl Iterator<Item = &[u8]> {
    text.as_bytes()
        .split(|b| !b.is_ascii_alphabetic())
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
    let mut hashes: Vec<Hash> = letter_runs(needle)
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
    pub(crate) fn can_reach(&self, key: &str, least: &Cell<f64>) -> bool {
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

/// When segment `n` was sealed, if it has a block index.
pub(crate) fn sealed_ms(dir: &Path, n: u64) -> Option<u64> {
    let (header, _) = read_header(&dir.join(layout::blocks_name(n))).ok()?;
    let mut input = Input(&header[16..]);
    input.text().ok()?;
    input.numbers::<4>().ok().map(|numbers| numbers[3])
}

impl Blocks {
    /// What the version 6 index of a recently verified segment would say, and
    /// its blocks. `None` means to use that index.
    pub(crate) fn open(
        dir: &Path,
        n: u64,
        checks: &Checks,
        pace: Option<&vela_compute::Pacer>,
    ) -> Option<SegmentMeta> {
        Self::read(dir, n, checks, pace).ok().flatten()
    }

    fn read(
        dir: &Path,
        n: u64,
        checks: &Checks,
        pace: Option<&vela_compute::Pacer>,
    ) -> io::Result<Option<SegmentMeta>> {
        let payload = dir.join(layout::seg_name(n));
        let index = dir.join(layout::blocks_name(n));
        let (header, file_len) = read_header(&index)?;
        if let Some(pace) = pace {
            pace.batch(header.len());
        }
        let mut input = Input(&header[16..]);
        let tag = input.text()?.to_owned();
        let [meta_checksum, payload_len, raw_bytes, sealed_ms] = input.numbers()?;
        let file = std::fs::symlink_metadata(&payload)?;
        if !file.is_file()
            || file.len() != payload_len
            || !checks.trusts(n, sealed_ms, &file)
            || !names_payload(&dir.join(layout::idx_name(n)), &tag, meta_checksum)?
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
        if !input.0.is_empty() || offset != payload_len || raw != raw_bytes || at != file_len {
            return Err(damaged());
        }
        let mut meta = SegmentMeta::untrusted(layout::seg_name(n));
        meta.version = crate::CURRENT_INDEX_VERSION;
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
        meta.payload_tag = Some(tag);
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
        }));
        Ok(Some(meta))
    }

    /// Filters of one kind, for all blocks. `None` when they are damaged.
    fn section(&self, kind: Kind) -> Option<Vec<u8>> {
        let (at, len, check) = self.sections[kind as usize];
        let mut file = fs_security::open_regular_file_read(&self.index).ok()?;
        file.seek(SeekFrom::Start(at)).ok()?;
        let mut bytes = vec![0; len];
        file.read_exact(&mut bytes).ok()?;
        (digest(&bytes) == check).then_some(bytes)
    }

    /// Drop the blocks whose filter fails `test`.
    fn retain(&self, keep: &mut [bool], kind: Kind, test: impl Fn(&[u8], u64) -> bool) {
        if !keep.contains(&true) {
            return;
        }
        let Some(section) = self.section(kind) else {
            return;
        };
        let (_, probes) = kind.density();
        for (keep, block) in keep.iter_mut().zip(&self.parts) {
            if *keep && let Some((at, len)) = block.filters[kind as usize] {
                *keep = test(&section[at..at + len], probes);
            }
        }
    }
    fn retain_any(&self, keep: &mut [bool], kind: Kind, values: &[String]) {
        let keys: Vec<Hash> = values.iter().map(|v| double_hash(v.as_bytes())).collect();
        self.retain(keep, kind, |filter, probes| {
            keys.iter().any(|&key| probe(filter, probes, key))
        });
    }

    /// Which blocks can hold a record that matches `spec`.
    pub(crate) fn select(&self, spec: &QuerySpec) -> Vec<bool> {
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
        let mut keep: Vec<bool> = self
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
        if let Some(hints) = &hints {
            for (kind, values) in [
                (Kind::Trace, &hints.trace_ids),
                (Kind::Span, &hints.span_ids),
                (Kind::Code, &hints.codes),
                (Kind::Code, &hints.event_names),
            ] {
                if let Some(values) = values {
                    self.retain_any(&mut keep, kind, values);
                }
            }
        }
        for (kind, value) in [
            (Kind::Code, spec.code.as_ref()),
            (Kind::Unit, spec.field_equals.get("systemd.unit")),
        ] {
            if let Some(value) = value {
                self.retain_any(&mut keep, kind, std::slice::from_ref(value));
            }
        }
        if let Some(needle) = &spec.contains {
            let hashes = needle_hashes(needle);
            if !hashes.is_empty() {
                self.retain(&mut keep, Kind::Text, |filter, probes| {
                    hashes.iter().all(|&hash| probe(filter, probes, hash))
                });
            }
        }
        keep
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

    pub(crate) fn reader(&self) -> io::Result<BlockReader<'_>> {
        let file = fs_security::open_regular_file_read(&self.payload)?;
        if file.metadata()?.len() != self.payload_len {
            return Err(damaged());
        }
        Ok(BlockReader {
            index: self,
            file,
            decoder: zstd::bulk::Decompressor::new()?,
            packed: Vec::new(),
            raw: Vec::new(),
            defined: false,
        })
    }
}

/// Does the version 6 index belong to this payload? It ends with both values.
fn names_payload(path: &Path, tag: &str, checksum: u64) -> io::Result<bool> {
    let wanted = format!("\"payload_tag\": \"{tag}\",\n  \"meta_checksum\": {checksum}\n}}");
    let mut file = fs_security::open_regular_file_read(path)?;
    let Some(at) = file.metadata()?.len().checked_sub(wanted.len() as u64) else {
        return Ok(false);
    };
    file.seek(SeekFrom::Start(at))?;
    let mut end = vec![0; wanted.len()];
    file.read_exact(&mut end)?;
    Ok(end == wanted.as_bytes())
}

/// Reads blocks in any order.
pub(crate) struct BlockReader<'a> {
    index: &'a Blocks,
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
}

impl BlockReader<'_> {
    /// An error concerns this block only.
    pub(crate) fn read(&mut self, number: usize) -> io::Result<Text<'_>> {
        let index = self.index;
        let block = &index.parts[number];
        self.packed.resize(block.len, 0);
        self.file.seek(SeekFrom::Start(block.offset))?;
        self.file.read_exact(&mut self.packed)?;
        if self.packed.last_chunk() != Some(&block.checksum) {
            return Err(damaged());
        }
        self.raw.clear();
        self.raw.reserve(block.raw_len);
        // This also compares the content with the checksum.
        self.decoder
            .decompress_to_buffer(&self.packed, &mut self.raw)?;
        if self.raw.len() != block.raw_len {
            return Err(damaged());
        }
        let line = |def: u32| &*index.definitions[def as usize];
        let definitions = if !index.stable {
            let mut current = BTreeMap::new();
            for &(from, id, def) in &index.defined {
                if (from as usize) < number {
                    current.insert(id, def);
                }
            }
            current.into_values().map(line).collect()
        } else if std::mem::replace(&mut self.defined, true) {
            Vec::new()
        } else {
            // Sealing refuses a record that comes before its definition.
            index.defined.iter().map(|&(_, _, def)| line(def)).collect()
        };
        Ok(Text {
            reset: !index.stable,
            definitions,
            lines: std::str::from_utf8(&self.raw).map_err(|_| damaged())?,
        })
    }
}
