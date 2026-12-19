//! The container of a columnar segment.
//!
//! ```text
//! header   16 bytes: "VLC1", version, flags, generation
//! chunks   the columns and filters of each block, without any gap
//! footer   one zstd frame that describes every chunk
//! trailer  64 bytes: seal id, and where the footer is
//! ```
//!
//! The index of the segment has a SHA-256 of header, footer and trailer, and
//! the footer has a CRC32C of every chunk. So trusting a segment reads none of
//! its chunks, and each chunk that is read is checked.

use super::index::{Index, KINDS, Summary};
use super::pack::{Source, put};
use super::shred::{self, Column, ColumnId, Name, Names, Part};
use super::{MAX_DECODED, MAX_ROWS, TARGET_RAW_BYTES, damaged};
use crate::raw::crc32c::crc32c;
use crate::raw::fold::Map;
use sha2::{Digest, Sha256};
use std::io::{self, Read, Seek, SeekFrom, Write};

const MAGIC: &[u8; 4] = b"VLC1";
const END: &[u8; 8] = b"VLC1END\0";
const VERSION: u16 = 1;
pub(crate) const HEADER: usize = 16;
pub(crate) const TRAILER: usize = 64;
const MAX_FOOTER_STORED: u64 = 16 << 20;
const MAX_FOOTER: u64 = 32 << 20;
const MAX_BLOCKS: u32 = 65_536;
/// Most bytes of one filter.
const MAX_FILTER: u32 = 8 << 20;
/// A decoder accepts no larger window.
const WINDOW_LOG: u32 = 20;
/// The footer is mostly names, and is read by every query.
const FOOTER_LEVEL: i32 = 3;

/// The end of a segment.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Trailer {
    pub(crate) id: [u8; 16],
    pub(crate) generation: u64,
    pub(crate) footer_at: u64,
    pub(crate) footer_stored: u64,
    pub(crate) footer_len: u64,
    pub(crate) blocks: u32,
}
impl Trailer {
    fn encode(&self) -> [u8; TRAILER] {
        let mut out = [0; TRAILER];
        out[..8].copy_from_slice(END);
        out[8..24].copy_from_slice(&self.id);
        out[24..32].copy_from_slice(&self.generation.to_le_bytes());
        out[32..40].copy_from_slice(&self.footer_at.to_le_bytes());
        out[40..48].copy_from_slice(&self.footer_stored.to_le_bytes());
        out[48..56].copy_from_slice(&self.footer_len.to_le_bytes());
        out[56..60].copy_from_slice(&self.blocks.to_le_bytes());
        out
    }
    /// A trailer within the limits, at the end of `len` bytes.
    fn decode(bytes: &[u8; TRAILER], len: u64) -> Option<Self> {
        let number = |at: usize| u64::from_le_bytes(bytes[at..at + 8].try_into().unwrap());
        let trailer = Self {
            id: bytes[8..24].try_into().unwrap(),
            generation: number(24),
            footer_at: number(32),
            footer_stored: number(40),
            footer_len: number(48),
            blocks: u32::from_le_bytes(bytes[56..60].try_into().unwrap()),
        };
        let end = trailer.footer_at.checked_add(trailer.footer_stored)?;
        (bytes[..8] == *END
            && bytes[60..] == [0; 4]
            && trailer.footer_at >= HEADER as u64
            && trailer.footer_stored <= MAX_FOOTER_STORED
            && trailer.footer_len <= MAX_FOOTER
            && trailer.blocks <= MAX_BLOCKS
            && end.checked_add(TRAILER as u64) == Some(len))
        .then_some(trailer)
    }
}

fn header(generation: u64) -> [u8; HEADER] {
    let mut out = [0; HEADER];
    out[..4].copy_from_slice(MAGIC);
    out[4..6].copy_from_slice(&VERSION.to_le_bytes());
    out[8..].copy_from_slice(&generation.to_le_bytes());
    out
}

#[derive(Debug, Clone, Copy)]
struct Chunk {
    at: u64,
    stored: u32,
    len: u32,
    /// A zstd frame, or the content itself.
    packed: bool,
    crc: u32,
}

/// A run of chunks.
type Run = (u32, u32);

/// The columns and filters of one block.
#[derive(Debug)]
pub(crate) struct Parts {
    /// Bytes of this block in its generation.
    pub(crate) raw_len: usize,
    pub(crate) lines: usize,
    /// Lines that are in columns. The others are kept as they are.
    pub(crate) rows: usize,
    /// Sorted paths of the segment. `None` is an incomplete directory.
    pub(crate) paths: Option<Vec<u32>>,
    pub(crate) over_budget: Vec<u32>,
    columns: Vec<(ColumnId, Run)>,
    filters: [Option<u32>; KINDS.len()],
    chunks: Vec<Chunk>,
}

impl Parts {
    pub(crate) fn ids(&self) -> impl Iterator<Item = ColumnId> {
        self.columns.iter().map(|column| column.0)
    }
    pub(crate) fn has(&self, id: ColumnId) -> bool {
        self.columns.binary_search_by_key(&id, |c| c.0).is_ok()
    }
    /// Bytes of some columns in the segment.
    pub(crate) fn stored(&self, wanted: impl Fn(ColumnId) -> bool) -> usize {
        let columns = self.columns.iter().filter(|column| wanted(column.0));
        let runs = columns.map(|column| column.1);
        runs.flat_map(|(from, to)| &self.chunks[from as usize..to as usize])
            .map(|chunk| chunk.stored as usize)
            .sum()
    }
}

/// What a block says besides its [`Parts`].
#[derive(Debug)]
pub(crate) struct Counted {
    pub(crate) first_line: u64,
    pub(crate) records: u64,
    pub(crate) min_ts_ms: u64,
    pub(crate) max_ts_ms: u64,
    pub(crate) counts: Vec<(u32, u8, u64)>,
    pub(crate) longest: Option<f64>,
    pub(crate) stored: usize,
}

/// What the footer of a segment says.
#[derive(Debug)]
pub(crate) struct Footer {
    pub(crate) services: Vec<String>,
    pub(crate) definitions: Vec<Box<str>>,
    /// Definition `.2` applies to id `.1` after block `.0`.
    pub(crate) defined: Vec<(u32, u32, u32)>,
    pub(crate) names: Vec<Name>,
    paths: Map<Box<str>, u32>,
    pub(crate) blocks: Vec<(Counted, Parts)>,
    catalog: Option<Chunk>,
    pub(crate) raw_len: u64,
}

// Writing.

struct Output<W> {
    out: W,
    at: u64,
    encoder: zstd::bulk::Compressor<'static>,
    packed: Vec<u8>,
}

impl<W: Write> Output<W> {
    fn write(&mut self, bytes: &[u8]) -> io::Result<()> {
        self.out.write_all(bytes)?;
        self.at += bytes.len() as u64;
        Ok(())
    }
    fn chunk(&mut self, bytes: &[u8], pack: bool) -> io::Result<Chunk> {
        if bytes.len() > MAX_DECODED {
            return Err(io::Error::other("a column is too large"));
        }
        self.packed.clear();
        if pack {
            self.packed
                .reserve(zstd::zstd_safe::compress_bound(bytes.len()));
            self.encoder.compress_to_buffer(bytes, &mut self.packed)?;
        }
        let packed = pack && self.packed.len() < bytes.len();
        let at = self.at;
        let stored = if packed { &self.packed[..] } else { bytes };
        let chunk = Chunk {
            at,
            stored: stored.len() as u32,
            len: bytes.len() as u32,
            packed,
            crc: crc32c(bytes),
        };
        self.out.write_all(stored)?;
        self.at += stored.len() as u64;
        Ok(chunk)
    }
}

/// Records by service and severity number.
pub(crate) type Counts = std::collections::BTreeMap<(u32, u8), u64>;

/// Writes a segment block by block.
pub(crate) struct Writer<W> {
    output: Output<W>,
    generation: u64,
    id: [u8; 16],
    text: Vec<u8>,
    lines: usize,
    all_lines: u64,
    raw_len: u64,
    names: Names,
    definitions: Map<Box<str>, u32>,
    defined: Vec<(u32, u32, u32)>,
    current: Map<u32, u32>,
    paths: Map<Box<str>, u32>,
    blocks: Vec<u8>,
    block_count: u32,
    counts: Counts,
}

/// Where a segment is written to.
pub(crate) enum Target {
    Memory(Vec<u8>),
    File(std::fs::File),
    /// Only its length is of interest.
    Nowhere,
}
impl Write for Target {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        match self {
            Self::Memory(out) => out.write(bytes),
            Self::File(out) => out.write(bytes),
            Self::Nowhere => Ok(bytes.len()),
        }
    }
    fn flush(&mut self) -> io::Result<()> {
        match self {
            Self::File(out) => out.flush(),
            _ => Ok(()),
        }
    }
}

impl<W: Write> Writer<W> {
    /// The position of the block that the next line belongs to.
    pub(crate) fn current(&self) -> usize {
        self.block_count as usize
    }

    pub(crate) fn new(out: W, generation: u64, id: [u8; 16], level: i32) -> io::Result<Self> {
        let mut encoder = zstd::bulk::Compressor::new(level)?;
        encoder.set_parameter(zstd::zstd_safe::CParameter::WindowLog(WINDOW_LOG))?;
        let mut output = Output {
            out,
            at: 0,
            encoder,
            packed: Vec::new(),
        };
        output.write(&header(generation))?;
        Ok(Self {
            output,
            generation,
            id,
            text: Vec::new(),
            lines: 0,
            all_lines: 0,
            raw_len: 0,
            names: Names::default(),
            definitions: Map::default(),
            defined: Vec::new(),
            current: Map::default(),
            paths: Map::default(),
            blocks: Vec::new(),
            block_count: 0,
            counts: std::collections::BTreeMap::new(),
        })
    }

    /// A definition, before its line.
    pub(crate) fn definition(&mut self, id: u32, line: &str) {
        let next = self.definitions.len() as u32;
        let def = if let Some(&def) = self.definitions.get(line) {
            def
        } else {
            self.definitions.insert(line.into(), next);
            next
        };
        if self.current.insert(id, def) != Some(def) {
            self.defined.push((self.block_count, id, def));
        }
    }

    /// A stored line with its end, after `index` got its content. Returns
    /// whether a block ended with it.
    pub(crate) fn line(&mut self, line: &[u8], index: &mut Index) -> io::Result<bool> {
        self.text.extend(line);
        self.lines += 1;
        let full = self.lines >= MAX_ROWS || self.text.len() >= TARGET_RAW_BYTES;
        if full {
            self.end_block(index.take())?;
        }
        Ok(full)
    }

    fn end_block(&mut self, mut summary: Summary) -> io::Result<()> {
        if self.block_count >= MAX_BLOCKS {
            return Err(io::Error::other("too many blocks"));
        }
        let first = self.output.at;
        let definitions = &self.definitions;
        let mut others = 0_u64;
        let columns = shred::encode(&self.text, &mut self.names, &mut |line| {
            others += 1;
            definitions.get(std::str::from_utf8(line).ok()?).copied()
        });
        let mut chunks = Vec::new();
        let mut runs = Vec::new();
        for column in &columns {
            let from = chunks.len() as u32;
            for stream in &column.streams {
                chunks.push(self.output.chunk(stream, true)?);
            }
            runs.push((column.id, (from, chunks.len() as u32)));
        }
        // What saves reading a block must not take long to read itself.
        summary.fit((((self.output.at - first) / 8) as usize).max(1024));
        let mut filters = [None; KINDS.len()];
        for (place, filter) in filters.iter_mut().zip(&summary.filters) {
            if let Some(filter) = filter {
                *place = Some(chunks.len() as u32);
                chunks.push(self.output.chunk(filter, false)?);
            }
        }

        let out = &mut self.blocks;
        for number in [
            self.text.len() as u64,
            self.lines as u64,
            self.lines as u64 - others,
            summary.records,
            summary.min_ts_ms,
            summary.max_ts_ms - summary.min_ts_ms,
        ] {
            put(out, number);
        }
        out.push(u8::from(summary.odd_ids) | u8::from(summary.longest.is_some()) << 1);
        if let Some(longest) = summary.longest {
            out.extend(longest.to_le_bytes());
        }
        put(out, summary.counts.len() as u64);
        for (&(service, level), &count) in &summary.counts {
            *self.counts.entry((service, level)).or_insert(0) += count;
            for number in [u64::from(service), u64::from(level), count] {
                put(out, number);
            }
        }
        let paths = &mut self.paths;
        let mut number_paths = |all: &std::collections::BTreeSet<Box<str>>| {
            let mut numbers: Vec<u32> = all
                .iter()
                .map(|path| {
                    let next = paths.len() as u32;
                    *paths.entry(path.clone()).or_insert(next)
                })
                .collect();
            numbers.sort_unstable();
            numbers
        };
        let directory = summary.paths.as_ref().map(&mut number_paths);
        let over_budget = number_paths(&summary.over_budget);
        put(
            out,
            directory.as_ref().map_or(0, |all| all.len() as u64 + 1),
        );
        put_rising(out, &directory.unwrap_or_default());
        put(out, over_budget.len() as u64);
        put_rising(out, &over_budget);
        put(out, chunks.len() as u64);
        for chunk in &chunks {
            put(out, u64::from(chunk.stored) << 1 | u64::from(chunk.packed));
            if chunk.packed {
                put(out, u64::from(chunk.len));
            }
            out.extend(chunk.crc.to_le_bytes());
        }
        put(out, runs.len() as u64);
        for ((part, name), (from, to)) in runs {
            out.push(part as u8);
            if part == Part::Attribute {
                put(out, u64::from(name));
            }
            put(out, u64::from(to - from));
        }
        for filter in filters {
            out.push(u8::from(filter.is_some()));
        }

        self.block_count += 1;
        self.all_lines += self.lines as u64;
        self.raw_len += self.text.len() as u64;
        self.text.clear();
        self.lines = 0;
        Ok(())
    }

    /// Write the rest, and return the output, its length, the checksum of
    /// header, footer and trailer, and the records by service and level.
    pub(crate) fn finish(
        mut self,
        index: &mut Index,
        catalog: &[u8],
    ) -> io::Result<(W, u64, [u8; 32], Counts)> {
        if self.lines > 0 {
            self.end_block(index.take())?;
        }
        let catalog = self.output.chunk(catalog, true)?;
        let mut out = Vec::new();
        put(&mut out, self.raw_len);
        put_list(&mut out, &index.services(), |out, text| put_text(out, text));
        put_list(&mut out, &sorted(&self.definitions), |out, text| {
            put_text(out, text);
        });
        put_list(&mut out, &self.defined, |out, &(block, id, def)| {
            for number in [block, id, def] {
                put(out, u64::from(number));
            }
        });
        put_list(&mut out, &self.names.all, |out, name| {
            out.push(u8::from(name.span));
            put_text(out, &name.text);
        });
        put_list(&mut out, &sorted(&self.paths), |out, text| {
            put_text(out, text);
        });
        put(
            &mut out,
            u64::from(catalog.stored) << 1 | u64::from(catalog.packed),
        );
        put(&mut out, u64::from(catalog.len));
        out.extend(catalog.crc.to_le_bytes());
        put(&mut out, u64::from(self.block_count));
        out.extend(&self.blocks);
        let mut encoder = zstd::bulk::Compressor::new(FOOTER_LEVEL)?;
        encoder.set_parameter(zstd::zstd_safe::CParameter::WindowLog(WINDOW_LOG))?;
        let footer = encoder.compress(&out)?;
        if out.len() as u64 > MAX_FOOTER || footer.len() as u64 > MAX_FOOTER_STORED {
            return Err(io::Error::other("the footer is too large"));
        }
        let trailer = Trailer {
            id: self.id,
            generation: self.generation,
            footer_at: self.output.at,
            footer_stored: footer.len() as u64,
            footer_len: out.len() as u64,
            blocks: self.block_count,
        };
        self.output.write(&footer)?;
        self.output.write(&trailer.encode())?;
        let sha256 = bound(&header(self.generation), &footer, &trailer.encode());
        Ok((self.output.out, self.output.at, sha256, self.counts))
    }
}

fn bound(header: &[u8], footer: &[u8], trailer: &[u8]) -> [u8; 32] {
    let mut hash = Sha256::new();
    for part in [header, footer, trailer] {
        hash.update(part);
    }
    hash.finalize().into()
}

fn sorted(table: &Map<Box<str>, u32>) -> Vec<&str> {
    let mut all: Vec<_> = table.iter().map(|(text, &at)| (at, &**text)).collect();
    all.sort_unstable();
    all.into_iter().map(|text| text.1).collect()
}
fn put_rising(out: &mut Vec<u8>, numbers: &[u32]) {
    let mut next = 0;
    for &number in numbers {
        put(out, u64::from(number - next));
        next = number + 1;
    }
}
fn put_text(out: &mut Vec<u8>, text: &str) {
    put(out, text.len() as u64);
    out.extend(text.as_bytes());
}
fn put_list<T>(out: &mut Vec<u8>, all: &[T], mut one: impl FnMut(&mut Vec<u8>, &T)) {
    put(out, all.len() as u64);
    for item in all {
        one(out, item);
    }
}

// Reading.

fn small(input: &mut Source<'_>) -> io::Result<u32> {
    u32::try_from(input.number()?).map_err(|_| damaged())
}
fn text<'a>(input: &mut Source<'a>) -> io::Result<&'a str> {
    let len = small(input)? as usize;
    std::str::from_utf8(input.bytes(len)?).map_err(|_| damaged())
}
/// Every item takes at least one byte, and memory is accounted for first.
fn list<'a, T>(
    input: &mut Source<'a>,
    mut one: impl FnMut(&mut Source<'a>) -> io::Result<T>,
) -> io::Result<Vec<T>> {
    let len = input.count()?;
    input.charge(len * size_of::<T>())?;
    let mut all = Vec::with_capacity(len);
    for _ in 0..len {
        all.push(one(input)?);
    }
    Ok(all)
}
fn crc(input: &mut Source<'_>) -> io::Result<u32> {
    Ok(u32::from_le_bytes(input.bytes(4)?.try_into().unwrap()))
}
/// Sorted numbers below `limit`.
fn rising(input: &mut Source<'_>, len: usize, limit: usize) -> io::Result<Vec<u32>> {
    input.charge(len * 4)?;
    let mut next = 0_u64;
    (0..len)
        .map(|_| {
            let number = next.checked_add(input.number()?);
            let number = number.filter(|&n| n < limit as u64).ok_or_else(damaged)?;
            next = number + 1;
            Ok(number as u32)
        })
        .collect()
}

/// Read what makes a segment trusted: header, trailer and footer.
pub(crate) fn read_footer(file: &mut std::fs::File) -> io::Result<(Trailer, Vec<u8>, [u8; 32])> {
    let len = file.metadata()?.len();
    if len < (HEADER + TRAILER) as u64 {
        return Err(damaged());
    }
    let mut start = [0; HEADER];
    file.seek(SeekFrom::Start(0))?;
    file.read_exact(&mut start)?;
    // Mostly the footer fits into the first read.
    let tail = len.min(64 * 1024);
    file.seek(SeekFrom::Start(len - tail))?;
    let mut bytes = vec![0; tail as usize];
    file.read_exact(&mut bytes)?;
    let end: &[u8; TRAILER] = bytes.last_chunk().unwrap();
    let trailer = Trailer::decode(end, len).ok_or_else(damaged)?;
    if start != header(trailer.generation) {
        return Err(damaged());
    }
    let stored = trailer.footer_stored as usize;
    let footer = if let Some(at) = bytes.len().checked_sub(TRAILER + stored) {
        bytes[at..at + stored].to_vec()
    } else {
        let mut footer = vec![0; stored];
        file.seek(SeekFrom::Start(trailer.footer_at))?;
        file.read_exact(&mut footer)?;
        footer
    };
    let sha256 = bound(&start, &footer, end);
    Ok((trailer, footer, sha256))
}

/// Decompress exactly `len` bytes.
fn unpack(
    decoder: &mut zstd::bulk::Decompressor<'_>,
    packed: &[u8],
    len: usize,
) -> io::Result<Vec<u8>> {
    let mut out = Vec::new();
    out.try_reserve_exact(len).map_err(|_| damaged())?;
    decoder.decompress_to_buffer(packed, &mut out)?;
    if out.len() == len {
        Ok(out)
    } else {
        Err(damaged())
    }
}
fn decoder() -> io::Result<zstd::bulk::Decompressor<'static>> {
    let mut decoder = zstd::bulk::Decompressor::new()?;
    decoder.set_parameter(zstd::zstd_safe::DParameter::WindowLogMax(WINDOW_LOG))?;
    Ok(decoder)
}

impl Footer {
    /// Decode a footer whose checksum the caller compares.
    pub(crate) fn decode((trailer, stored, _): (Trailer, Vec<u8>, [u8; 32])) -> io::Result<Self> {
        let bytes = [unpack(
            &mut decoder()?,
            &stored,
            trailer.footer_len as usize,
        )?];
        let mut source = Source::new(&bytes)?;
        let input = &mut source;
        let raw_len = input.number()?;
        let services = list(input, |i| text(i).map(str::to_owned))?;
        let definitions: Vec<Box<str>> = list(input, |i| text(i).map(Into::into))?;
        let defined = list(input, |i| {
            let one = (small(i)?, small(i)?, small(i)?);
            if one.2 as usize >= definitions.len() {
                return Err(damaged());
            }
            Ok(one)
        })?;
        let names = list(input, |i| {
            let span = match i.byte()? {
                0 => false,
                1 => true,
                _ => return Err(damaged()),
            };
            let text = text(i)?.into();
            Ok(Name { span, text })
        })?;
        let path_list = list(input, |i| text(i).map(Box::<str>::from))?;
        let path_count = path_list.len();
        let paths = path_list.into_iter().zip(0..).collect();
        let catalog_stored = small(input)?;
        let catalog_len = small(input)?;
        let catalog_crc = crc(input)?;
        let count = small(input)?;
        if count != trailer.blocks {
            return Err(damaged());
        }
        let (mut at, mut start, mut first_line) = (HEADER as u64, 0_u64, 0_u64);
        let mut blocks = Vec::new();
        for _ in 0..count {
            let raw = small(input)? as usize;
            let (lines, rows) = (small(input)? as usize, small(input)? as usize);
            let records = input.number()?;
            let min_ts_ms = input.number()?;
            let max_ts_ms = min_ts_ms.checked_add(input.number()?).ok_or_else(damaged)?;
            if lines == 0 || lines > MAX_ROWS || rows > lines || records > lines as u64 {
                return Err(damaged());
            }
            if raw > MAX_DECODED {
                return Err(damaged());
            }
            // The first says that some id is unusual. The filters have those too.
            let flags = input.byte()?;
            if flags > 3 {
                return Err(damaged());
            }
            let longest = if flags & 2 != 0 {
                Some(f64::from_le_bytes(input.bytes(8)?.try_into().unwrap()))
            } else {
                None
            };
            let counts = list(input, |i| {
                let (service, level, count) = (small(i)?, i.byte()?, i.number()?);
                if service as usize >= services.len() {
                    return Err(damaged());
                }
                Ok((service, level, count))
            })?;
            let directory = input.number()?;
            let directory = match directory.checked_sub(1) {
                None => None,
                Some(len) if len <= path_count as u64 => {
                    Some(rising(input, len as usize, path_count)?)
                }
                Some(_) => return Err(damaged()),
            };
            let over = input.count()?;
            let over_budget = rising(input, over, path_count)?;
            let mut decoded = 0;
            let chunks = list(input, |i| {
                let stored = small(i)?;
                let packed = stored & 1 == 1;
                let stored = stored >> 1;
                let len = if packed { small(i)? } else { stored };
                decoded += len as usize;
                // Packing that saves nothing is never used, so this limits
                // what is read too.
                if decoded > MAX_DECODED || stored > len {
                    return Err(damaged());
                }
                let chunk = Chunk {
                    at,
                    stored,
                    len,
                    packed,
                    crc: crc(i)?,
                };
                at += u64::from(stored);
                Ok(chunk)
            })?;
            let mut next = 0_u32;
            let columns: Vec<(ColumnId, Run)> = list(input, |i| {
                let part = Part::from_number(i.byte()?).ok_or_else(damaged)?;
                let name = if part == Part::Attribute {
                    small(i)?
                } else {
                    0
                };
                let from = next;
                next = next.checked_add(small(i)?).ok_or_else(damaged)?;
                if (part == Part::Attribute && name as usize >= names.len())
                    || next as usize > chunks.len()
                {
                    return Err(damaged());
                }
                Ok(((part, name), (from, next)))
            })?;
            let others = columns.iter().any(|column| column.0.0 == Part::Other);
            if !columns.is_sorted_by(|a, b| a.0 < b.0) || rows < lines && !others {
                return Err(damaged());
            }
            let mut filters = [None; KINDS.len()];
            for filter in &mut filters {
                match input.byte()? {
                    0 => {}
                    1 if chunks
                        .get(next as usize)
                        .is_some_and(|c| c.len <= MAX_FILTER) =>
                    {
                        *filter = Some(next);
                        next += 1;
                    }
                    _ => return Err(damaged()),
                }
            }
            if next as usize != chunks.len() {
                return Err(damaged());
            }
            let parts = Parts {
                raw_len: raw,
                lines,
                rows,
                paths: directory,
                over_budget,
                columns,
                filters,
                chunks,
            };
            let counted = Counted {
                first_line,
                records,
                min_ts_ms,
                max_ts_ms,
                counts,
                longest,
                stored: parts.stored(|_| true),
            };
            blocks.push((counted, parts));
            start += raw as u64;
            first_line += lines as u64;
        }
        let catalog = Chunk {
            at,
            stored: catalog_stored >> 1,
            len: catalog_len,
            packed: catalog_stored & 1 == 1,
            crc: catalog_crc,
        };
        if at + u64::from(catalog.stored) != trailer.footer_at
            || start != raw_len
            || catalog.len as usize > MAX_DECODED
            || catalog.stored > catalog.len
        {
            return Err(damaged());
        }
        source.finish()?;
        Ok(Self {
            services,
            definitions,
            defined,
            names,
            paths,
            blocks,
            catalog: Some(catalog),
            raw_len,
        })
    }

    /// The number of an attribute name.
    pub(crate) fn attribute(&self, name: &str) -> Option<u32> {
        let mut names = self.names.iter();
        let at = names.position(|other| !other.span && &*other.text == name)?;
        Some(at as u32)
    }
    pub(crate) fn path(&self, path: &str) -> Option<u32> {
        self.paths.get(path).copied()
    }
    /// About how much memory this takes.
    pub(crate) fn size(&self) -> usize {
        let texts = self.services.iter().map(String::len);
        let texts = texts.chain(self.definitions.iter().map(|text| text.len()));
        let texts = texts.chain(self.names.iter().map(|name| name.text.len()));
        let texts = texts.chain(self.paths.keys().map(|path| path.len()));
        let blocks = self.blocks.iter().map(|(counted, parts)| {
            size_of::<(Counted, Parts)>()
                + counted.counts.len() * 16
                + parts.paths.as_ref().map_or(0, Vec::len) * 4
                + parts.over_budget.len() * 4
                + parts.columns.len() * 16
                + parts.chunks.len() * size_of::<Chunk>()
        });
        size_of::<Self>() + texts.map(|len| len + 48).sum::<usize>() + blocks.sum::<usize>()
    }
}

/// Reads the chunks of one open segment.
pub(crate) struct Reader {
    file: std::fs::File,
    decoder: zstd::bulk::Decompressor<'static>,
    packed: Vec<u8>,
}

impl Reader {
    /// `file` has to be the one whose footer was read.
    pub(crate) fn new(file: std::fs::File) -> io::Result<Self> {
        Ok(Self {
            file,
            decoder: decoder()?,
            packed: Vec::new(),
        })
    }

    /// The content of adjacent chunks, from one read.
    fn chunks(&mut self, chunks: &[Chunk]) -> io::Result<Vec<Vec<u8>>> {
        let Some(first) = chunks.first() else {
            return Ok(Vec::new());
        };
        let stored = chunks.iter().map(|chunk| chunk.stored as usize).sum();
        self.packed.clear();
        self.packed.resize(stored, 0);
        self.file.seek(SeekFrom::Start(first.at))?;
        self.file.read_exact(&mut self.packed)?;
        let mut rest = &self.packed[..];
        chunks
            .iter()
            .map(|chunk| {
                let (stored, after) = rest.split_at(chunk.stored as usize);
                rest = after;
                let bytes = if chunk.packed {
                    unpack(&mut self.decoder, stored, chunk.len as usize)?
                } else {
                    stored.to_vec()
                };
                if crc32c(&bytes) == chunk.crc {
                    Ok(bytes)
                } else {
                    Err(damaged())
                }
            })
            .collect()
    }

    pub(crate) fn filter(&mut self, parts: &Parts, kind: usize) -> io::Result<Option<Vec<u8>>> {
        let Some(at) = parts.filters[kind] else {
            return Ok(None);
        };
        Ok(self.chunks(&parts.chunks[at as usize..=at as usize])?.pop())
    }

    pub(crate) fn catalog(&mut self, footer: &Footer) -> io::Result<Vec<u8>> {
        let chunk = footer.catalog.ok_or_else(damaged)?;
        self.chunks(&[chunk])?.pop().ok_or_else(damaged)
    }

    /// Check the filters and the catalog, and return their size.
    pub(crate) fn extras(&mut self, footer: &Footer) -> io::Result<usize> {
        let mut read = self.catalog(footer)?.len();
        for (_, parts) in &footer.blocks {
            for kind in 0..KINDS.len() {
                let Some(filter) = self.filter(parts, kind)? else {
                    continue;
                };
                read += filter.len();
                super::fuse::Filter::parse(&filter).ok_or_else(damaged)?;
            }
        }
        Ok(read)
    }

    /// Those columns of a block that `wanted` accepts and that it has, after
    /// the time if one of them needs it.
    pub(crate) fn columns(
        &mut self,
        footer: &Footer,
        block: usize,
        wanted: impl Fn(ColumnId) -> bool,
    ) -> io::Result<Vec<(ColumnId, Column)>> {
        let parts = &footer.blocks[block].1;
        let needs_time = parts
            .columns
            .iter()
            .any(|&(id, _)| wanted(id) && shred::needs_time(id, &footer.names));
        let chosen: Vec<_> = parts
            .columns
            .iter()
            .filter(|&&(id, _)| wanted(id) || needs_time && id.0 == Part::Time)
            .collect();
        let mut out: Vec<(ColumnId, Column)> = Vec::with_capacity(chosen.len());
        let mut time = None;
        let mut from = 0;
        while from < chosen.len() {
            // Adjacent columns are read at once.
            let mut to = from + 1;
            while to < chosen.len() && chosen[to].1.0 == chosen[to - 1].1.1 {
                to += 1;
            }
            let range = chosen[from].1.0 as usize..chosen[to - 1].1.1 as usize;
            let mut streams = self.chunks(&parts.chunks[range])?.into_iter();
            for &&(id, (first, last)) in &chosen[from..to] {
                let streams: Vec<_> = streams.by_ref().take((last - first) as usize).collect();
                let times = match time.map(|at: usize| &out[at].1) {
                    Some(Column::Numbers(times)) if shred::needs_time(id, &footer.names) => {
                        Some(&times[..])
                    }
                    _ => None,
                };
                let names = footer.names.len();
                let column = shred::decode(id, &streams, parts.lines, parts.rows, times, names)?;
                if id.0 == Part::Time {
                    time = Some(out.len());
                }
                out.push((id, column));
            }
            from = to;
        }
        Ok(out)
    }

    /// Append the lines of a block as they were stored before.
    pub(crate) fn lines(
        &mut self,
        footer: &Footer,
        block: usize,
        out: &mut Vec<u8>,
    ) -> io::Result<()> {
        let parts = &footer.blocks[block].1;
        let columns = self.columns(footer, block, |_| true)?;
        let start = out.len();
        out.try_reserve(parts.raw_len).map_err(|_| damaged())?;
        let mut lines = shred::Lines::new(columns, &footer.names)?;
        lines.write(out, parts.lines, &footer.definitions, None)?;
        if out.len() - start == parts.raw_len {
            Ok(())
        } else {
            Err(damaged())
        }
    }

    /// As [`Self::lines`], without records that fail `test`. Returns the
    /// number of each line within the block.
    pub(crate) fn matching_lines(
        &mut self,
        footer: &Footer,
        block: usize,
        test: &RowTest,
        out: &mut Vec<u8>,
    ) -> io::Result<Vec<u32>> {
        let parts = &footer.blocks[block].1;
        let keep = test.rows(self, footer, block)?;
        if parts.rows == parts.lines && !keep.contains(&true) {
            return Ok(Vec::new());
        }
        let columns = self.columns(footer, block, |_| true)?;
        let mut lines = shred::Lines::new(columns, &footer.names)?;
        lines.write(out, parts.lines, &footer.definitions, Some(&keep))
    }
}

/// What a record needs in order to match, as far as a few small columns tell.
#[derive(Debug, Default, Clone)]
pub(crate) struct RowTest {
    pub(crate) from_ms: Option<u64>,
    pub(crate) to_ms: Option<u64>,
    /// One of these, without regard to case.
    pub(crate) traces: Option<Vec<String>>,
    pub(crate) spans: Option<Vec<String>>,
}
impl RowTest {
    /// Whether this can leave out records of a block.
    pub(crate) fn applies(&self, footer: &Footer, block: usize) -> bool {
        let times = &footer.blocks[block].0;
        self.traces.is_some()
            || self.spans.is_some() && footer.attribute("span_id").is_none()
            || self.from_ms.is_some_and(|from| times.min_ts_ms < from)
            || self.to_ms.is_some_and(|to| times.max_ts_ms > to)
    }

    fn rows(&self, reader: &mut Reader, footer: &Footer, block: usize) -> io::Result<Vec<bool>> {
        let (times, parts) = &footer.blocks[block];
        let mut keep = vec![true; parts.rows];
        // An attribute can stand for the id of a record.
        let spans = self.spans.as_ref();
        let spans = spans.filter(|_| footer.attribute("span_id").is_none());
        for (part, wanted) in [(Part::Trace, self.traces.as_ref()), (Part::Span, spans)] {
            let Some(wanted) = wanted else { continue };
            let columns = reader.columns(footer, block, |id| id.0 == part)?;
            let Some((_, Column::Texts(places, texts))) = columns.first() else {
                keep.fill(false);
                continue;
            };
            let wanted = |text: &[u8]| {
                wanted
                    .iter()
                    .any(|w| text.eq_ignore_ascii_case(w.as_bytes()))
            };
            let wanted: Vec<bool> = (0..texts.distinct.len())
                .map(|at| wanted(texts.distinct.get(at)))
                .collect();
            for (row, keep) in keep.iter_mut().enumerate() {
                let at = places.get(row);
                *keep &= at.is_some_and(|at| wanted[texts.code(at) as usize]);
            }
        }
        let (from, to) = (self.from_ms.unwrap_or(0), self.to_ms.unwrap_or(u64::MAX));
        if (times.min_ts_ms < from || times.max_ts_ms > to) && keep.contains(&true) {
            let columns = reader.columns(footer, block, |id| id.0 == Part::Time)?;
            if let Some((_, Column::Numbers(times))) = columns.first() {
                for (keep, ns) in keep.iter_mut().zip(times) {
                    *keep &= (from..=to).contains(&(ns / 1_000_000));
                }
            }
        }
        Ok(keep)
    }
}

/// The text of the segment at `path`, trusting what it says of itself.
pub(crate) fn unverified_text(path: &std::path::Path) -> io::Result<Text> {
    let mut file = crate::fs_security::open_regular_file_read(path)?;
    let footer = Footer::decode(read_footer(&mut file)?)?;
    Text::new(footer.into(), file)
}

/// Whether a payload starts as columnar ones do, whatever its name.
pub(crate) fn is_columnar(path: &std::path::Path) -> io::Result<bool> {
    let file = crate::fs_security::open_regular_file_read(path)?;
    let mut start = Vec::new();
    file.take(MAGIC.len() as u64).read_to_end(&mut start)?;
    Ok(start == MAGIC)
}

/// The length of the raw copy of the segment at `path`. 0 for another format, and
/// [`u64::MAX`] for a damaged footer. `None` if the file is gone.
pub(crate) fn raw_len_of(path: &std::path::Path) -> Option<u64> {
    if path.extension().is_none_or(|ext| ext != "col") {
        return Some(0);
    }
    let mut file = match crate::fs_security::open_regular_file_read(path) {
        Err(err) if err.kind() == io::ErrorKind::NotFound => return None,
        Err(_) => return Some(u64::MAX),
        Ok(file) => file,
    };
    let footer = read_footer(&mut file).and_then(Footer::decode);
    Some(footer.map_or(u64::MAX, |footer| footer.raw_len))
}

/// Check the filters and the catalog of the segment at `path`.
pub(crate) fn extras_of(path: &std::path::Path) -> io::Result<usize> {
    let mut file = crate::fs_security::open_regular_file_read(path)?;
    let footer = Footer::decode(read_footer(&mut file)?)?;
    Reader::new(file)?.extras(&footer)
}

/// The text of a whole segment, block by block.
pub(crate) struct Text {
    footer: std::sync::Arc<Footer>,
    reader: Reader,
    block: usize,
    lines: Vec<u8>,
    at: usize,
}
impl Text {
    pub(crate) fn new(footer: std::sync::Arc<Footer>, file: std::fs::File) -> io::Result<Self> {
        Ok(Self {
            footer,
            reader: Reader::new(file)?,
            block: 0,
            lines: Vec::new(),
            at: 0,
        })
    }
}
impl Read for Text {
    fn read(&mut self, out: &mut [u8]) -> io::Result<usize> {
        while self.at == self.lines.len() {
            if self.block == self.footer.blocks.len() {
                return Ok(0);
            }
            self.lines.clear();
            self.at = 0;
            self.reader
                .lines(&self.footer, self.block, &mut self.lines)?;
            self.block += 1;
        }
        let n = out.len().min(self.lines.len() - self.at);
        out[..n].copy_from_slice(&self.lines[self.at..self.at + n]);
        self.at += n;
        Ok(n)
    }
}

/// Where the first block has its filter of this kind, and its length.
#[cfg(test)]
pub(crate) fn place_of_filter(path: &std::path::Path, kind: super::index::Kind) -> (usize, usize) {
    let mut file = std::fs::File::open(path).unwrap();
    let footer = Footer::decode(read_footer(&mut file).unwrap()).unwrap();
    let parts = &footer.blocks[0].1;
    let chunk = parts.chunks[parts.filters[kind as usize].unwrap() as usize];
    (chunk.at as usize, chunk.stored as usize)
}
