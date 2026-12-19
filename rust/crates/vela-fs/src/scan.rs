//! Reads the records of a stream, on several threads. What the caller sees, and
//! in which order, does not depend on their number.

use crate::blocks::{Block, BlockReader, Blocks};
use crate::prefilter::{FilePrefilter, LinePrefilter};
use crate::{MetaTrust, SegmentMeta, compute, layout};
use std::collections::BTreeSet;
use std::io::{self, BufRead, BufReader, Read};
use std::ops::ControlFlow;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use vela_compute::Pacer;
use vela_compute::pool::{Pool, Speed, with_pool};
use vela_core::{DecodedLine, LineDecoder, Row};

/// One read covers many lines, so that few of them straddle two reads.
const SCAN_BUFFER_BYTES: usize = 64 * 1024;

/// Maximum single line size read by offline readers before draining and marking the file
/// unreadable, bounding per-line allocation against hostile or corrupt streams (R16#30).
pub(crate) const MAX_OFFLINE_LINE_BYTES: usize = 2 * 1024 * 1024;

/// A thread gets this much of an active file at a time.
const PART_BYTES: usize = 256 * 1024;

/// Memory to set aside for the records of one block or part.
const UNIT_MEMORY: usize = 4 * 1024 * 1024;

/// One readable store file.
pub(crate) struct StoreFile {
    pub(crate) path: PathBuf,
    order: (u8, u64),
    /// Not for an active file.
    pub(crate) meta: Option<SegmentMeta>,
}

/// Segments oldest first, then active files.
pub(crate) fn files(listing: layout::Listing) -> Vec<StoreFile> {
    let order = |path: &Path, fallback: u64| -> (u8, u64) {
        match path
            .file_name()
            .and_then(|n| n.to_str())
            .and_then(layout::parse_store_name)
        {
            Some(layout::StoreName::Active(n) | layout::StoreName::Segment(n)) => (2, n),
            _ => (1, fallback),
        }
    };
    let segments = listing.segments.into_iter().map(|(path, meta)| StoreFile {
        order: order(&path, meta.max_ts_ms),
        path,
        meta: Some(meta),
    });
    let actives = listing.actives.into_iter().map(|path| StoreFile {
        order: order(&path, u64::MAX),
        path,
        meta: None,
    });
    segments.chain(actives).collect()
}

/// Store files newest first: store files by generation whether raw or
/// compressed, then legacy segments by time (the legacy `active.jsonl` is newest).
pub(crate) fn newest_first(listing: layout::Listing) -> Vec<StoreFile> {
    let mut files = files(listing);
    files.sort_by_key(|f| std::cmp::Reverse(f.order));
    files
}

/// What to read, and what to do with it. All calls come from one thread.
pub(crate) trait Visit<T> {
    /// The blocks of a segment to read, in that order. Those that are left out
    /// can be accounted for here.
    /// Sets `damaged` when something that would exclude blocks is not intact.
    fn select(&mut self, blocks: &Blocks, pace: &Pacer, damaged: &mut bool) -> Vec<usize>;
    /// Is a selected block still needed? Once it is not, it must stay so.
    fn wants(&mut self, _: &Block) -> bool {
        true
    }
    /// Is an intact segment without a block index needed?
    fn wants_segment(&mut self, _: &SegmentMeta) -> bool {
        true
    }
    /// This many records were left out without being picked.
    fn passed(&mut self, _records: u64) {}
    /// A picked record, the order of its file, and its line there.
    fn accept(&mut self, order: (u8, u64), line: u64, item: T) -> ControlFlow<()>;
}

/// For compressed bytes.
static SPEED: Speed = Speed::new(5_000);
/// Text is searched several times as fast as it is decompressed.
const TEXT: u64 = 4;
fn weight(block: &Block) -> u64 {
    block.stored_bytes() as u64
}

/// What a scan could not read.
#[derive(Default)]
pub(crate) struct Gaps {
    /// Files that were not read in full.
    pub(crate) unreadable: usize,
    pub(crate) out_of_time: bool,
}

enum Unit<'a> {
    Block(&'a Blocks, usize),
    Part(Part),
}

/// Some lines of an active file.
struct Part {
    text: Vec<u8>,
    /// The definitions before this part.
    before: Arc<Vec<String>>,
    /// The number of definitions in it.
    own: usize,
}

struct Found<'a, T> {
    file: usize,
    block: Option<&'a Block>,
    picked: Vec<(u64, T)>,
    /// Records that were not picked.
    passed: u64,
    /// Lines, unless it is a block.
    lines: u64,
    damaged: bool,
    /// Memory for the next part.
    spare: Vec<u8>,
}

impl<T> Found<'_, T> {
    fn new(file: usize) -> Self {
        Self {
            file,
            block: None,
            picked: Vec::new(),
            passed: 0,
            lines: 0,
            damaged: false,
            spare: Vec::new(),
        }
    }
}

/// Decodes the lines of one file.
struct Decoding<'a> {
    prefilter: Option<&'a LinePrefilter<'a>>,
    decoder: LineDecoder,
    filter: Option<FilePrefilter<'a>>,
}

impl<'a> Decoding<'a> {
    fn new(prefilter: Option<&'a LinePrefilter<'a>>) -> Self {
        Self {
            prefilter,
            decoder: LineDecoder::default(),
            filter: prefilter.map(|filter| filter.file((0, u64::MAX))),
        }
    }

    fn define(&mut self, line: &str) {
        if let Some(filter) = &mut self.filter {
            filter.line_might_match(line);
        }
        let _ = self.decoder.decode_classified(line);
    }

    /// Decode one line, unless it cannot match. A line that nobody has
    /// `checked` yet is not skipped without a look.
    fn line<T>(
        &mut self,
        line: &str,
        checked: bool,
        pick: &impl Fn(Row) -> Option<T>,
        found: &mut Found<'_, T>,
    ) -> Option<T> {
        if let Some(filter) = &mut self.filter
            && !filter.line_might_match(line)
            && (checked || self.decoder.is_intact_record(line))
        {
            found.passed += 1;
            return None;
        }
        let row = match self.decoder.decode_classified(line) {
            DecodedLine::Empty | DecodedLine::Definition => return None,
            DecodedLine::Row(row) => row,
            DecodedLine::UnresolvedRow(row) => {
                found.damaged = true;
                row
            }
            DecodedLine::Corrupt => {
                found.damaged = true;
                return None;
            }
        };
        let item = pick(row);
        found.passed += u64::from(item.is_none());
        item
    }
}

/// What one thread keeps between units of the same file.
struct Open<'a> {
    file: usize,
    reader: Option<BlockReader<'a>>,
    decoding: Decoding<'a>,
    /// How many definitions of an active file were decoded.
    defined: usize,
}

impl<'a> Open<'a> {
    fn new(file: usize, prefilter: Option<&'a LinePrefilter<'a>>) -> Self {
        Self {
            file,
            reader: None,
            decoding: Decoding::new(prefilter),
            defined: 0,
        }
    }

    fn block<T>(
        &mut self,
        blocks: &'a Blocks,
        number: usize,
        pick: &impl Fn(Row) -> Option<T>,
        found: &mut Found<'a, T>,
    ) -> io::Result<()> {
        let reader = match &mut self.reader {
            Some(reader) => reader,
            none => none.insert(blocks.reader()?),
        };
        let block = &blocks.parts[number];
        let decoding = &mut self.decoding;
        let rows = decoding.prefilter.map(|filter| &filter.rows);
        let text = reader.read_matching(number, rows)?;
        if text.reset {
            *decoding = Decoding::new(decoding.prefilter);
        }
        for line in text.definitions {
            decoding.define(line);
        }
        if let Some(filter) = &mut decoding.filter {
            filter.enter((block.min_ts_ms, block.max_ts_ms));
        }
        // Every line that decodes is picked, passed or a definition.
        let mut records = 0;
        for (at, line) in text.lines.lines().enumerate() {
            // Sealing refuses lines that cannot be decoded.
            if line.is_empty() {
                continue;
            }
            let passed = found.passed;
            let item = decoding.line(line, true, pick, found);
            records += u64::from(item.is_some()) + found.passed - passed;
            if let Some(item) = item {
                let at = text.numbers.as_ref().map_or(at, |all| all[at] as usize);
                found.picked.push((block.first_line + at as u64, item));
            }
        }
        if text.numbers.is_some() {
            found.passed += block.records.saturating_sub(records);
        }
        Ok(())
    }

    fn part<T>(&mut self, part: &Part, pick: &impl Fn(Row) -> Option<T>, found: &mut Found<'a, T>) {
        // A thread gets the parts of a file in order.
        for line in &part.before[self.defined.min(part.before.len())..] {
            self.decoding.define(line);
        }
        self.defined = part.before.len() + part.own;
        let filter = self.decoding.filter.as_ref();
        let none = filter.is_some_and(|filter| filter.none_might_match(&part.text));
        let mut start = 0;
        for end in memchr::memchr_iter(b'\n', &part.text) {
            let line = &part.text[start..=end];
            start = end + 1;
            let Some(line) = whole_line(line) else {
                found.damaged = true;
                continue;
            };
            if line.is_empty() {
                continue;
            }
            if none && self.decoding.decoder.is_plain_record(line) {
                found.passed += 1;
            } else if let Some(item) = self.decoding.line(line, false, pick, found) {
                found.picked.push((found.lines, item));
            }
            found.lines += 1;
        }
    }
}

/// The text of a line without its end, unless it is too long or not text.
fn whole_line(line: &[u8]) -> Option<&str> {
    if line.len() > MAX_OFFLINE_LINE_BYTES {
        return None;
    }
    let line = line.strip_suffix(b"\n").unwrap_or(line);
    std::str::from_utf8(line.strip_suffix(b"\r").unwrap_or(line)).ok()
}

/// Cuts an active file into parts that end with a line.
struct Parts {
    reader: io::Take<std::fs::File>,
    expected: Option<u64>,
    read: u64,
    /// What was read, but not handed out.
    rest: Vec<u8>,
    before: Arc<Vec<String>>,
    /// Definitions in the last part.
    own: Vec<String>,
    marker: memchr::memmem::Finder<'static>,
    damaged: bool,
    ended: bool,
}

impl Parts {
    fn open(path: &Path) -> io::Result<Self> {
        let (reader, expected) = layout::open_active_bounded(path)?;
        Ok(Self {
            reader,
            expected,
            read: 0,
            rest: Vec::new(),
            before: Arc::default(),
            own: Vec::new(),
            // It is in every definition, but also elsewhere.
            marker: memchr::memmem::Finder::new(b"_def\""),
            damaged: false,
            ended: false,
        })
    }

    /// Add up to [`PART_BYTES`] to `text`.
    fn fill(&mut self, text: &mut Vec<u8>, pace: &Pacer) {
        let before = text.len();
        text.reserve(PART_BYTES);
        let result = self
            .reader
            .by_ref()
            .take(PART_BYTES as u64)
            .read_to_end(text);
        let read = text.len() - before;
        self.read += read as u64;
        pace.batch(read);
        self.damaged |= result.is_err();
        self.ended = result.is_err() || read < PART_BYTES;
    }

    /// The next part, in the memory of `text`.
    fn next(&mut self, mut text: Vec<u8>, pace: &Pacer) -> Option<Part> {
        text.clear();
        text.append(&mut self.rest);
        // There is no line end before this.
        let mut searched = text.len();
        while !pace.expired() {
            let Some(end) = memchr::memrchr(b'\n', &text[searched..]) else {
                searched = text.len();
                if searched > MAX_OFFLINE_LINE_BYTES {
                    self.damaged = true;
                    self.skip_line(&mut text, pace);
                    searched = 0;
                } else if self.ended {
                    break;
                } else {
                    self.fill(&mut text, pace);
                }
                continue;
            };
            let end = searched + end + 1;
            self.rest.extend_from_slice(&text[end..]);
            text.truncate(end);
            if !self.own.is_empty() {
                Arc::make_mut(&mut self.before).append(&mut self.own);
            }
            let mut from = 0;
            while let Some(at) = self.marker.find(&text[from..]) {
                let at = from + at;
                let start = memchr::memrchr(b'\n', &text[..at]).map_or(0, |at| at + 1);
                from = memchr::memchr(b'\n', &text[at..]).map_or(text.len(), |end| at + end + 1);
                if let Some(line) = whole_line(&text[start..from])
                    && let Some(vela_core::Line::Definition(..)) = vela_core::classify(line)
                {
                    self.own.push(line.to_owned());
                }
            }
            return Some(Part {
                text,
                before: self.before.clone(),
                own: self.own.len(),
            });
        }
        self.rest = text;
        None
    }

    /// Drop the rest of a line that is too long.
    fn skip_line(&mut self, text: &mut Vec<u8>, pace: &Pacer) {
        text.clear();
        while !self.ended && !pace.expired() {
            self.fill(text, pace);
            if let Some(end) = memchr::memchr(b'\n', text) {
                text.drain(..=end);
                return;
            }
            text.clear();
        }
    }

    /// Whether all of the file was read. Without an expected length, a writer
    /// may be adding a line.
    fn intact(&self) -> bool {
        !self.damaged
            && self
                .expected
                .is_none_or(|len| len == self.read && self.rest.is_empty())
    }
}

/// Show `visitor` the records of `files` that `pick` makes something of. `pick`
/// runs on any thread.
pub(crate) fn scan<T: Send, V: Visit<T>>(
    files: &[StoreFile],
    prefilter: Option<&LinePrefilter<'_>>,
    pace: &Pacer,
    pick: impl Fn(Row) -> Option<T> + Sync,
    visitor: &mut V,
) -> Gaps {
    let prefilter = prefilter.filter(|filter| filter.is_active());
    let limits = &pace.limits;
    let window = (limits.max_memory_bytes / UNIT_MEMORY).clamp(1, limits.max_threads * 3);
    let mut scan = Scan {
        files,
        prefilter,
        pace,
        pick: &pick,
        visitor,
        damaged: BTreeSet::new(),
        line: (0, 0),
        spare: Vec::new(),
    };
    // The visitor can end the scan early, which is no gap.
    let _ = with_pool(
        limits.max_threads.min(window),
        window,
        &SPEED,
        || None,
        |open: &mut Option<Open<'_>>, (file, unit)| {
            let open = match open {
                Some(open) if open.file == file => open,
                _ => open.insert(Open::new(file, prefilter)),
            };
            let mut found = Found::new(file);
            match unit {
                Unit::Block(blocks, number) => {
                    found.block = Some(&blocks.parts[number]);
                    if let Err(err) = open.block(blocks, number, &pick, &mut found) {
                        // Otherwise retention removed it after it was listed.
                        found.damaged |= err.kind() != io::ErrorKind::NotFound;
                    }
                }
                Unit::Part(part) => {
                    open.part(&part, &pick, &mut found);
                    found.spare = part.text;
                }
            }
            found
        },
        |pool| {
            for file in 0..files.len() {
                if pace.expired() {
                    break;
                }
                scan.file(pool, file)?;
            }
            pool.finish(&mut |found| scan.accept(found))
        },
    );
    Gaps {
        unreadable: scan.damaged.len(),
        out_of_time: !pace.batch(0),
    }
}

struct Scan<'s, 'a, P, V> {
    files: &'a [StoreFile],
    prefilter: Option<&'a LinePrefilter<'a>>,
    pace: &'s Pacer,
    pick: &'s P,
    visitor: &'s mut V,
    damaged: BTreeSet<usize>,
    /// An active file, and its number of lines so far.
    line: (usize, u64),
    spare: Vec<Vec<u8>>,
}

type Units<'p, 'a, T> = Pool<'p, (usize, Unit<'a>), Found<'a, T>>;

impl<'a, P, V> Scan<'_, 'a, P, V> {
    fn accept<T>(&mut self, found: Found<'a, T>) -> ControlFlow<()>
    where
        V: Visit<T>,
    {
        // Damage in what was read counts, even when the answer no longer needs it.
        if found.damaged {
            self.damaged.insert(found.file);
        }
        let mut base = 0;
        if let Some(block) = found.block {
            // It was read before the visitor knew enough.
            if !self.visitor.wants(block) {
                return ControlFlow::Continue(());
            }
        } else {
            if self.line.0 != found.file {
                self.line = (found.file, 0);
            }
            base = self.line.1;
            self.line.1 += found.lines;
            self.spare.push(found.spare);
        }
        self.visitor.passed(found.passed);
        let order = self.files[found.file].order;
        for (line, item) in found.picked {
            self.visitor.accept(order, base + line, item)?;
        }
        ControlFlow::Continue(())
    }

    fn file<T>(&mut self, pool: &mut Units<'_, 'a, T>, number: usize) -> ControlFlow<()>
    where
        V: Visit<T>,
        P: Fn(Row) -> Option<T>,
    {
        let files = self.files;
        let Some(meta) = &files[number].meta else {
            return self.active(pool, number);
        };
        let Some(blocks) = &meta.blocks else {
            pool.finish(&mut |found| self.accept(found))?;
            return self.segment(number, meta);
        };
        let mut damaged = false;
        let selected = self.visitor.select(blocks, self.pace, &mut damaged);
        if damaged {
            self.damaged.insert(number);
        }
        let matching = selected.iter().map(|&at| &blocks.parts[at]);
        let matching = matching.filter(|b| self.prefilter.is_none_or(|f| f.can_match(b)));
        pool.expect(matching.map(weight).sum());
        for at in selected {
            let block = &blocks.parts[at];
            if !self.visitor.wants(block) {
                continue;
            }
            if !self.prefilter.is_none_or(|filter| filter.can_match(block)) {
                self.visitor.passed(block.records);
                continue;
            }
            if !self.pace.batch(block.stored_bytes()) {
                break;
            }
            pool.push(
                weight(block),
                (number, Unit::Block(blocks, at)),
                &mut |found| self.accept(found),
            )?;
        }
        ControlFlow::Continue(())
    }

    fn active<T>(&mut self, pool: &mut Units<'_, 'a, T>, number: usize) -> ControlFlow<()>
    where
        V: Visit<T>,
        P: Fn(Row) -> Option<T>,
    {
        let path = &self.files[number].path;
        let mut parts = match Parts::open(path) {
            Ok(parts) => parts,
            Err(err) => {
                pool.finish(&mut |found| self.accept(found))?;
                // It may have been sealed after it was listed.
                if err.kind() == io::ErrorKind::NotFound
                    && let Some(path) = layout::segment_for_active(path)
                {
                    return self.replacement(number, &path);
                }
                self.damaged.insert(number);
                return ControlFlow::Continue(());
            }
        };
        pool.expect(parts.expected.unwrap_or(0) / TEXT);
        while let Some(part) = parts.next(self.spare.pop().unwrap_or_default(), self.pace) {
            let weight = part.text.len() as u64 / TEXT;
            pool.push(weight, (number, Unit::Part(part)), &mut |found| {
                self.accept(found)
            })?;
        }
        if !parts.intact() && !self.pace.expired() {
            self.damaged.insert(number);
        }
        ControlFlow::Continue(())
    }

    /// Read the segment that replaced active file `number` after it was
    /// listed, through its own index. It is unreadable without a trusted one.
    fn replacement<T>(&mut self, number: usize, path: &Path) -> ControlFlow<()>
    where
        V: Visit<T>,
        P: Fn(Row) -> Option<T>,
    {
        let index = path
            .file_name()
            .and_then(|name| name.to_str())
            .and_then(layout::parse_store_name)
            .and_then(|name| match name {
                layout::StoreName::Segment(n) => {
                    layout::read_meta(&path.with_file_name(layout::idx_name(n)))
                }
                _ => None,
            });
        let meta = index.filter(|meta| {
            (meta.version >= 7 || self.pace.batch(meta.compressed_bytes as usize))
                && meta.trust_for(path) == MetaTrust::Trusted
        });
        if meta.is_none() {
            self.damaged.insert(number);
        }
        self.whole(number, path, meta.as_ref())
    }

    /// Read a segment without a block index, after checking all of it.
    fn segment<T>(&mut self, number: usize, meta: &SegmentMeta) -> ControlFlow<()>
    where
        V: Visit<T>,
        P: Fn(Row) -> Option<T>,
    {
        let files = self.files;
        let path = files[number].path.as_path();
        // A version 7 index costs a look at the end of its payload. An older
        // one is checked against all of the payload.
        if meta.version < 7 && !self.pace.batch(meta.compressed_bytes as usize) {
            return ControlFlow::Continue(());
        }
        let trust = meta.trust_for(path);
        let trusted = trust == MetaTrust::Trusted;
        // Never prune pre-upgrade, unknown-version, or integrity-mismatched segments (R10#25, R14#10).
        if trusted && !self.visitor.wants_segment(meta) {
            return ControlFlow::Continue(());
        }
        if trust == MetaTrust::IntegrityMismatch {
            self.damaged.insert(number);
        }
        self.whole(number, &files[number].path, trusted.then_some(meta))
    }

    /// Read a compressed file from start to end. Only one that is known to be
    /// intact may skip lines.
    fn whole<T>(
        &mut self,
        number: usize,
        path: &Path,
        trusted: Option<&SegmentMeta>,
    ) -> ControlFlow<()>
    where
        V: Visit<T>,
        P: Fn(Row) -> Option<T>,
    {
        let order = self.files[number].order;
        let mut decoding = Decoding::new(self.prefilter.filter(|_| trusted.is_some()));
        if let (Some(filter), Some(meta)) = (&mut decoding.filter, trusted) {
            filter.enter((meta.min_ts_ms, meta.max_ts_ms));
        }
        let mut found = Found::new(number);
        // Every frame of a sealed payload has to be checked, and it has to
        // end where its seal says.
        let sealed = trusted.filter(|meta| meta.version >= 7);
        let read = read_compressed(path, sealed, self.pace, |line| {
            let item = decoding.line(line, true, self.pick, &mut found);
            self.visitor.passed(std::mem::replace(&mut found.passed, 0));
            found.lines += 1;
            item.map_or(ControlFlow::Continue(()), |item| {
                self.visitor.accept(order, found.lines - 1, item)
            })
        });
        let (intact, flow) = read.unwrap_or_else(|err| {
            (
                err.kind() == io::ErrorKind::NotFound,
                ControlFlow::Continue(()),
            )
        });
        if found.damaged || !intact && !self.pace.expired() {
            self.damaged.insert(number);
        }
        flow
    }
}

/// Show `visit` the lines of a compressed file. Returns whether all that it
/// read was intact.
fn read_compressed(
    path: &Path,
    sealed: Option<&SegmentMeta>,
    pace: &Pacer,
    mut visit: impl FnMut(&str) -> ControlFlow<()>,
) -> io::Result<(bool, ControlFlow<()>)> {
    let meter = |file| -> Box<dyn Read + '_> { Box::new(compute::metered(file, pace, true)) };
    let zst: Box<dyn Read + '_> = match sealed {
        Some(meta) => meta.sealed_text(path, meter)?,
        None => crate::unverified_text(path, meter)?,
    };
    let mut reader =
        BufReader::with_capacity(SCAN_BUFFER_BYTES, compute::metered(zst, pace, false));
    let mut buf = Vec::with_capacity(4096);
    let mut intact = true;
    loop {
        match read_bounded_line(&mut reader, &mut buf, MAX_OFFLINE_LINE_BYTES) {
            Ok(None) => return Ok((intact, ControlFlow::Continue(()))),
            Ok(Some((_, long))) => match std::str::from_utf8(&buf) {
                Ok(line) if !long => {
                    let line = line.trim_end_matches(['\r', '\n']);
                    if !line.is_empty() && visit(line).is_break() {
                        return Ok((intact, ControlFlow::Break(())));
                    }
                }
                _ => intact = false,
            },
            // The visitor keeps what came before.
            Err(_) => return Ok((false, ControlFlow::Continue(()))),
        }
    }
}

/// Read a single newline-delimited line into `buf` without allocating more than `max_bytes + 1`.
/// Returns `Ok(None)` at EOF, `Ok(Some((bytes_consumed, oversized)))` otherwise. When `oversized`
/// is true, the remainder of the oversized line up to the next `\n` (or EOF) has been drained in
/// bounded chunks so subsequent lines remain aligned.
pub(crate) fn read_bounded_line(
    reader: &mut impl BufRead,
    buf: &mut Vec<u8>,
    max_bytes: usize,
) -> io::Result<Option<(usize, bool)>> {
    buf.clear();
    let cap = (max_bytes as u64).saturating_add(1);
    let n = std::io::Read::take(reader.by_ref(), cap).read_until(b'\n', buf)?;
    if n == 0 {
        return Ok(None);
    }
    if buf.len() > max_bytes && buf.last() != Some(&b'\n') {
        let mut total = n;
        let mut scratch = [0_u8; 8192];
        loop {
            let chunk = reader.fill_buf()?;
            if chunk.is_empty() {
                break;
            }
            if let Some(pos) = chunk.iter().position(|&b| b == b'\n') {
                let consume = pos + 1;
                reader.consume(consume);
                total = total.saturating_add(consume);
                break;
            }
            let consume = chunk.len().min(scratch.len());
            scratch[..consume].copy_from_slice(&chunk[..consume]);
            reader.consume(consume);
            total = total.saturating_add(consume);
        }
        buf.clear();
        return Ok(Some((total, true)));
    }
    if buf.len() > max_bytes {
        buf.clear();
        return Ok(Some((n, true)));
    }
    Ok(Some((n, false)))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::query_dir_paced;
    use vela_compute::{Budget, Limits};
    use vela_core::{Definition, LogRecord, QuerySpec};

    fn pace(limits: &Limits) -> Pacer {
        Pacer::new(limits.resolve().unwrap(), false)
    }

    fn limits(threads: usize) -> Limits {
        Limits {
            profile: Some("performance".into()),
            max_threads: Some(threads),
            ..Limits::default()
        }
    }

    fn record(number: u64, res: u32, text: &str) -> String {
        let record = LogRecord {
            time_unix_nano: Some((number + 1) * 1_000_000),
            received_unix_nano: 1,
            severity_number: Some(9),
            body: Some(text.into()),
            res: Some(res),
            ..LogRecord::default()
        };
        serde_json::to_string(&record).unwrap()
    }

    struct Root(std::path::PathBuf);
    impl Drop for Root {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }
    impl Root {
        fn new(label: &str) -> Self {
            let p = std::env::temp_dir().join(format!("vela-{label}-{}", std::process::id()));
            let _ = std::fs::remove_dir_all(&p);
            std::fs::create_dir_all(&p).unwrap();
            Self(p)
        }
        fn dir(&self, stream: &str) -> std::path::PathBuf {
            self.0.join("logs").join(stream)
        }
        /// One sealed generation per timestamp, then an active file with `tail`.
        fn fill(&self, stream: &str, sealed: &[u64], tail: &[u64]) -> std::path::PathBuf {
            use vela_core::LocalSink;
            let dir = self.dir(stream);
            let policy = crate::Policy {
                segment_bytes: 1 << 20,
                ..crate::Policy::default()
            };
            let mut store = crate::LogFsStore::open(&dir, Some(policy)).unwrap();
            let def = std::sync::Arc::new(Definition::service("app"));
            let at = |ms: u64| vela_core::LogRecord {
                time_unix_nano: Some(ms * 1_000_000),
                received_unix_nano: ms * 1_000_000,
                body: Some(format!("at {ms}").into()),
                ..Default::default()
            };
            for &ts in sealed {
                store.write(&at(ts), Some(&def)).unwrap();
                store.flush().unwrap();
                assert!(store.rotate_now(crate::now_epoch_ms()).unwrap());
            }
            for &ts in tail {
                store.write(&at(ts), Some(&def)).unwrap();
            }
            store.flush().unwrap();
            dir
        }
    }

    fn all() -> QuerySpec {
        QuerySpec {
            limit: 1 << 20,
            max_bytes: 1 << 30,
            ..QuerySpec::default()
        }
    }

    /// Definitions change, lines are damaged, too long or straddle two parts,
    /// and the result is what one decoder makes of the whole file.
    #[test]
    fn parts_of_an_active_file_add_up_to_it() {
        let root = Root::new("scan-parts");
        let dir = root.dir("app");
        std::fs::create_dir_all(&dir).unwrap();
        let mut lines = vec![Definition::service("first").to_line(1)];
        for number in 0..9000 {
            if number % 1700 == 1699 {
                let id = 1 + u32::from(number % 3400 == 1699);
                lines.push(Definition::service(&format!("from-{number}")).to_line(id));
            }
            let id = 1 + u32::from(number > 1700 && number % 2 == 1);
            let text = if number % 500 == 0 {
                "mentions \"vela_def\" and _def\" in its text"
            } else if number == 4321 {
                "number 4321 of them"
            } else {
                "an ordinary text of some length that repeats, as most of them do"
            };
            lines.push(record(number, id, text));
        }
        let path = dir.join(layout::active_name(1));
        let query = |threads, spec: &QuerySpec| {
            let report = query_dir_paced(&dir, spec, &pace(&limits(threads))).unwrap();
            (report.records, report.unreadable)
        };
        let read = |threads| query(threads, &all());
        let check = |lines: &[String], unreadable| {
            let mut decoder = LineDecoder::default();
            let expected: Vec<Row> = lines.iter().filter_map(|l| decoder.decode(l)).collect();
            assert!(expected.len() > 8900);
            for threads in [1, 2, 5] {
                let (records, bad) = read(threads);
                assert!(records == expected, "{threads} threads");
                assert_eq!(bad, unreadable, "{threads} threads");
                // Most parts have none of these, and some have no definition.
                for text in ["number 4321 OF", "From-5099", "nowhere", "mentions"] {
                    let mut spec = all();
                    spec.contains = Some(text.into());
                    let (records, bad) = query(threads, &spec);
                    let expected = expected.iter().filter(|row| spec.matches(row));
                    assert!(records.iter().eq(expected), "{text}");
                    assert_eq!(bad, unreadable, "{text}");
                }
            }
        };
        std::fs::write(&path, lines.join("\n") + "\n").unwrap();
        check(&lines, 0);

        // A writer is adding a line.
        std::fs::write(&path, lines.join("\n") + "\n{\"rec").unwrap();
        check(&lines, 0);

        let mut damaged = lines.clone();
        damaged.insert(4000, "{\"received_unix_nano\":".into());
        damaged.insert(7000, "x".repeat(MAX_OFFLINE_LINE_BYTES + PART_BYTES));
        std::fs::write(&path, damaged.join("\n") + "\n").unwrap();
        check(&lines, 1);

        damaged = lines.clone();
        damaged.insert(10, record(0, 77, "without a definition"));
        std::fs::write(&path, damaged.join("\n") + "\n").unwrap();
        for threads in [1, 5] {
            assert_eq!(read(threads).1, 1);
        }
    }

    #[test]
    fn a_time_limit_is_a_gap_and_not_damage() {
        let root = Root::new("scan-time");
        let dir = root.fill("app", &[100, 200], &[300, 301]);
        let budget = |max_wall_ms| Limits {
            max_wall_ms: Some(max_wall_ms),
            ..limits(2)
        };
        let report = query_dir_paced(&dir, &all(), &pace(&budget(60_000))).unwrap();
        assert_eq!(report.records.len(), 4);
        assert!(!report.incomplete());
        let report = query_dir_paced(&dir, &all(), &pace(&budget(0))).unwrap();
        assert_eq!(report.reasons(), [vela_compute::EXHAUSTED]);
        let Budget { max_threads, .. } = crate::interactive().limits;
        assert!((1..=4).contains(&max_threads));
    }
}
