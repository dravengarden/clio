//! Immutable CLB2/CLB3 blocks. Group data is independent of the footer stream.
pub(super) mod cache;
mod canonical;
mod identities;
mod spill;
use super::selector::{Candidate, Filter};
use super::{
    Digest, File, Frame, Hash, MAX_FRAME, Path, Record, Sha256,
    codec::{binary, binary::Keys, clb3, compatible, get, put},
    fold, hash, inflate, invalid, io, pread, secure,
    writer::boundary,
};
pub(super) use canonical::{Parts, parts};
use identities::Checker;
pub(super) use identities::{known, parsed_bytes, series};
use std::{
    collections::BTreeMap,
    io::{Read, Write},
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    task::Poll,
};
use vela_compute::metric::{Distributions, Numbers};
use vela_core::raw::{Kind, Series};

const TARGET: usize = 128 << 10;
const MAX_GROUP: usize = 256 << 10;

fn check(ok: bool) -> io::Result<()> {
    if ok { Ok(()) } else { Err(invalid()) }
}
fn usize_of(x: u64) -> io::Result<usize> {
    usize::try_from(x).map_err(|_| invalid())
}
fn var(out: &mut impl Write, mut n: u64) -> io::Result<()> {
    let mut buf = [0; 10];
    let mut pos = 0;
    while n >= 128 {
        buf[pos] = n as u8 | 128;
        n >>= 7;
        pos += 1;
    }
    buf[pos] = n as u8;
    out.write_all(&buf[..=pos])
}
fn fixed<const N: usize>(r: &mut impl Read) -> io::Result<[u8; N]> {
    let mut a = [0; N];
    r.read_exact(&mut a)?;
    Ok(a)
}
fn number(r: &mut impl Read) -> io::Result<u64> {
    let mut a = [0; 10];
    for i in 0..10 {
        a[i] = fixed::<1>(r)?[0];
        if a[i] < 128 {
            return get(&mut &a[..=i]);
        }
    }
    Err(invalid())
}
fn read_string(r: &mut impl Read, bytes: &mut Vec<u8>) -> io::Result<()> {
    let n = usize_of(number(r)?)?;
    check(n <= MAX_FRAME)?;
    bytes.clear();
    bytes.resize(n, 0);
    r.read_exact(bytes)
}
pub(super) fn label(domain: u8, key: &[u8], value: &[u8]) -> Hash {
    #[cfg(test)]
    if COLLIDE.get() {
        return [0; 32];
    }
    let mut b = vec![domain];
    for s in [key, value] {
        put(s.len() as u64, &mut b);
        b.extend(s);
    }
    hash(&b)
}
fn labels(s: &Series) -> io::Result<Vec<Hash>> {
    let mut keys = vec![
        label(0, &[], s.name.as_bytes()),
        label(1, &[], s.service.as_bytes()),
    ];
    for (k, v) in &s.labels {
        keys.push(label(2, k.as_bytes(), &serde_json::to_vec(v)?));
    }
    keys.sort_unstable();
    keys.dedup();
    Ok(keys)
}
// A commutative commitment to (hash, id) pairs lets validation stream
// dictionary order and inverted order with constant posting memory. It never
// leaves the process, whose random secrets make other pairs with an equal sum
// as unlikely as a collision of 128 bits.
#[derive(Default, PartialEq)]
struct Commitment([u64; 2]);
impl Commitment {
    fn add(&mut self, key: &Hash, id: u64) {
        use fold::fold;
        let secrets = fold::secrets();
        let word =
            |i: usize| u64::from_le_bytes(key[i * 8..i * 8 + 8].try_into().unwrap()) ^ secrets[i];
        let (a, b) = (fold(word(0) ^ id, word(1)), fold(word(2), word(3) ^ id));
        for (sum, x) in self.0.iter_mut().zip([
            fold(a ^ secrets[2], b ^ secrets[3] ^ id),
            fold(b ^ secrets[0], a.rotate_left(32) ^ secrets[1]),
        ]) {
            *sum = sum.wrapping_add(x);
        }
    }
}
/// Series that the filter of a plan is known to select, by the fingerprints of
/// their canonical texts.
pub(super) type Known = fold::Map<u128, Arc<Series>>;
/// A series that a filter selects.
#[derive(Clone)]
pub(super) struct Found {
    /// The fingerprint of its canonical text.
    pub id: u128,
    pub evidence: bool,
    /// Of its canonical text.
    pub size: usize,
    pub series: Arc<Series>,
}
/// How much of a footer is checked. Its digest always is.
#[derive(Clone, Copy)]
enum Check<'a> {
    /// The order, and the sequence runs. For a footer whose dictionary and
    /// postings are not used, or were checked before.
    Runs,
    /// The postings against the dictionary too.
    All(Option<(&'a Filter<'a>, &'a Known)>),
}
#[derive(Clone, Default)]
struct Group {
    offset: u64,
    len: u64,
    decoded: u64,
    digest: Hash,
    excluded: bool,
    lo: u64,
    hi: u64,
    min: u64,
    max: u64,
    count: u64,
}
impl Group {
    /// Add records of a series by their times, which are in order.
    fn add(&mut self, id: u64, times: &[u64]) {
        let (Some(first), Some(last)) = (times.first(), times.last()) else {
            return;
        };
        if self.count == 0 {
            self.lo = id;
            self.min = u64::MAX;
        }
        self.hi = id;
        self.count += times.len() as u64;
        self.min = self.min.min(*first);
        self.max = self.max.max(*last);
    }
    fn write(&self, w: &mut impl Write) -> io::Result<()> {
        for x in [self.offset, self.len, self.decoded] {
            var(w, x)?;
        }
        w.write_all(&self.digest)?;
        for x in [self.lo, self.hi, self.min, self.max, self.count] {
            var(w, x)?;
        }
        Ok(())
    }
    fn read(r: &mut impl Read) -> io::Result<Self> {
        Ok(Self {
            offset: number(r)?,
            len: number(r)?,
            decoded: number(r)?,
            digest: fixed(r)?,
            excluded: false,
            lo: number(r)?,
            hi: number(r)?,
            min: number(r)?,
            max: number(r)?,
            count: number(r)?,
        })
    }
}
fn bounds(f: &Frame) -> [u64; 5] {
    [f.first, f.last, f.min_ns, f.max_ns, f.count]
}
fn header(format: u8, level: u8) -> io::Result<[u8; 8]> {
    match format {
        2 => Ok([67, 76, 66, 50, level, 0, 0, 0]),
        3 => Ok([67, 76, 66, 51, level, 0, 0, 0]),
        _ => Err(invalid()),
    }
}

// Sparse pages avoid allocating the entire first..last interval on backfill.
// Full pages collapse to a sentinel as soon as all bits are set.
#[derive(Default)]
struct Sequences(BTreeMap<u64, Page>);
#[derive(Default)]
struct Page {
    words: Option<Box<[u64; 64]>>,
    count: u16,
}
impl Sequences {
    // In sequence order, regardless of the event order in a selected group.
    fn ids(&self) -> impl Iterator<Item = u64> + '_ {
        self.0.iter().flat_map(|(&page, p)| {
            (0..64).flat_map(move |i| {
                let mut bits = p.words.as_ref().map_or(u64::MAX, |words| words[i]);
                std::iter::from_fn(move || {
                    if bits == 0 {
                        return None;
                    }
                    let id = page * 4096 + (i as u64) * 64 + u64::from(bits.trailing_zeros());
                    bits &= bits - 1;
                    Some(id)
                })
            })
        })
    }
    fn insert(&mut self, n: u64) -> io::Result<()> {
        self.extend(n / 4096, [n])
    }
    /// Add sequences that are all on one page.
    fn extend(&mut self, page: u64, all: impl IntoIterator<Item = u64>) -> io::Result<()> {
        let page = self.0.entry(page).or_default();
        for n in all {
            check(n > 0 && page.count < 4096)?;
            let words = page.words.get_or_insert_with(|| Box::new([0; 64]));
            let word = &mut words[(n as usize / 64) % 64];
            let bit = 1 << (n % 64);
            check(*word & bit == 0)?;
            *word |= bit;
            page.count += 1;
            if page.count == 4096 {
                page.words = None;
            }
        }
        Ok(())
    }
    fn runs(&self, mut visit: impl FnMut(u64, u64) -> io::Result<()>) -> io::Result<u64> {
        let mut count = 0;
        let mut state = (0, 0, 0);
        self.visit(&mut state, |gap, len| {
            count += 1;
            visit(gap, len)
        })?;
        let (first, last, prev) = state;
        check(first != 0)?;
        visit(first - prev - 1, last - first + 1)?;
        Ok(count + 1)
    }
    fn visit(
        &self,
        state: &mut (u64, u64, u64),
        mut visit: impl FnMut(u64, u64) -> io::Result<()>,
    ) -> io::Result<()> {
        let (mut first, mut last, mut prev) = *state;
        for (&page, p) in &self.0 {
            let mut add = |start: u64, end: u64| -> io::Result<()> {
                if first != 0 && start != last + 1 {
                    visit(first - prev - 1, last - first + 1)?;

                    prev = last;
                    first = 0;
                }
                if first == 0 {
                    first = start;
                }
                last = end;
                Ok(())
            };
            let base = page * 4096;
            if let Some(words) = &p.words {
                for (i, &word) in words.iter().enumerate() {
                    let mut w = word;
                    while w != 0 {
                        let n = base + i as u64 * 64 + u64::from(w.trailing_zeros());
                        add(n, n)?;
                        w &= w - 1;
                    }
                }
            } else {
                add(base, base + 4095)?;
            }
        }
        *state = (first, last, prev);
        Ok(())
    }
}
fn run_hash(h: &mut Sha256, gap: u64, len: u64) {
    h.update(gap.to_le_bytes());
    h.update(len.to_le_bytes());
}

struct Positioned(File, u64);
impl Read for Positioned {
    fn read(&mut self, b: &mut [u8]) -> io::Result<usize> {
        #[cfg(unix)]
        let n = std::os::unix::fs::FileExt::read_at(&self.0, b, self.1)?;
        #[cfg(not(unix))]
        let n = {
            use io::{Seek, SeekFrom};
            self.0.seek(SeekFrom::Start(self.1))?;
            self.0.read(b)?
        };
        self.1 += n as u64;
        super::account_read(n);
        Ok(n)
    }
}
type Footer = io::BufReader<io::Take<zstd::Decoder<'static, io::BufReader<io::Take<Positioned>>>>>;
/// A footer up to this size is decompressed at once.
const MAX_DIRECTORY: u64 = 4 << 20;
/// Input that ends with what was read.
trait Whole: Read {
    fn is_over(&mut self) -> io::Result<bool>;
}
impl Whole for &[u8] {
    fn is_over(&mut self) -> io::Result<bool> {
        Ok(self.is_empty())
    }
}
impl Whole for Footer {
    fn is_over(&mut self) -> io::Result<bool> {
        Ok(
            self.read(&mut [0])? == 0 && self.get_ref().limit() == 1 && {
                let src = self.get_ref().get_ref().get_ref();
                src.buffer().is_empty() && src.get_ref().limit() == 0
            },
        )
    }
}
fn footer(file: &File, offset: u64, len: u64, decoded: u64) -> io::Result<Footer> {
    let input = Positioned(file.try_clone()?, offset);
    let mut z = zstd::Decoder::new(input.take(len))?.single_frame();
    z.window_log_max(20)?;
    Ok(io::BufReader::new(
        z.take(decoded.checked_add(1).ok_or_else(invalid)?),
    ))
}
#[allow(clippy::too_many_arguments)]
fn index(
    r: &mut impl Whole,
    f: &Frame,
    offset: u64,
    len: u64,
    size: u64,
    depth: Check,
    build_cache: bool,
    mut span: impl FnMut(u64, u64) -> io::Result<()>,
) -> io::Result<Directory> {
    let filter = match depth {
        Check::Runs => None,
        Check::All(filter) => filter,
    };
    let postings = matches!(depth, Check::All(_));
    for x in bounds(f) {
        check(number(r)? == x)?;
    }
    let n = number(r)?;
    check(n > 0 && n <= f.count && n <= 1 << 32)?;
    let mut candidates = vec![];
    let mut identities = vec![];
    if let Some((hints, _)) = filter {
        let count = usize_of(n)?;
        if count > hints.memory / (size_of::<Candidate>() + size_of::<Option<Found>>()) {
            return Err(io::ErrorKind::OutOfMemory.into());
        }
        identities
            .try_reserve_exact(count)
            .map_err(|_| io::ErrorKind::OutOfMemory)?;
        candidates
            .try_reserve_exact(count)
            .map_err(|_| io::ErrorKind::OutOfMemory)?;
    }
    let scratch = identities.capacity() * (size_of::<Candidate>() + size_of::<Option<Found>>());
    let mut exponential = Places::default();
    let mut expected = Commitment::default();
    let mut prev = None;
    let mut bytes = vec![];
    let mut checker = Checker::new();
    let mut cache_ok = build_cache && postings && u32::try_from(n).is_ok();
    let mut cache_dict_bytes = Vec::new();
    let mut cache_dict = Vec::new();
    if cache_ok {
        cache_dict.reserve(n as usize);
    }
    for id in 0..n {
        read_string(r, &mut bytes)?;
        if !postings {
            continue;
        }
        let s = checker.facts(&bytes, |label| expected.add(label, id))?;
        let mut parsed_series: Option<Arc<Series>> = None;
        if let Some((hints, known)) = filter {
            if s.exponential {
                exponential.insert(id);
            }
            let (candidate, found) = if hints.possible(&s.name, &s.service) {
                let series = match known.get(&s.id) {
                    Some(series) => Arc::clone(series),
                    None => series(&bytes)?,
                };
                parsed_series = Some(Arc::clone(&series));
                let candidate = hints.candidate(&series);
                let found = Found {
                    id: s.id,
                    evidence: hints.only_evidence(&series),
                    size: bytes.len(),
                    series,
                };
                (candidate, Some(found))
            } else {
                (Candidate::Skip, None)
            };
            identities.push(found.filter(|_| !matches!(candidate, Candidate::Skip)));
            candidates.push(candidate);
        }
        if cache_ok {
            if let (Ok(start), Ok(entry_len)) = (
                u32::try_from(cache_dict_bytes.len()),
                u32::try_from(bytes.len()),
            ) && cache_dict_bytes.len().saturating_add(bytes.len()) <= cache::MAX_ENTRY_BYTES
            {
                cache_dict_bytes.extend_from_slice(&bytes);
                let lock = std::sync::OnceLock::new();
                if let Some(series) = parsed_series {
                    let _ = lock.set(series);
                }
                cache_dict.push(cache::DictMeta {
                    id: s.id,
                    start,
                    len: entry_len,
                    exponential: s.exponential,
                    series: lock,
                });
            } else {
                cache_ok = false;
                cache_dict_bytes.clear();
                cache_dict.clear();
            }
        }
        if let Some((name, service, last)) = &mut prev {
            check((&*name, &*service, &*last) < (&s.name, &s.service, &bytes))?;
            (*name, *service) = (s.name, s.service);
            std::mem::swap(last, &mut bytes);
        } else {
            prev = Some((s.name, s.service, std::mem::take(&mut bytes)));
        }
    }
    drop(checker);
    let mut actual = Commitment::default();
    let mut last = None;
    let mut cache_postings = Vec::new();
    let mut cache_posting_ids = Vec::new();
    for _ in 0..number(r)? {
        let key = fixed(r)?;
        check(last.is_none_or(|p| p < key))?;
        last = Some(key);
        let count = number(r)?;
        check(count > 0 && count <= n)?;
        let post_start = cache_posting_ids.len();
        let mut id = 0u64;
        for i in 0..count {
            let delta = number(r)?;
            check(i == 0 || delta > 0)?;
            id = id.checked_add(delta).ok_or_else(invalid)?;
            check(id < n)?;
            if postings {
                actual.add(&key, id);
            }
            if let Some((hints, _)) = filter {
                hints.posting(&mut candidates[id as usize], &key);
            }
            if cache_ok {
                cache_posting_ids.push(id as u32);
            }
        }
        if cache_ok {
            if let (Ok(s), Ok(c)) = (u32::try_from(post_start), u32::try_from(count))
                && cache_posting_ids.len() * 4 <= cache::MAX_ENTRY_BYTES
            {
                cache_postings.push((key, s, c));
            } else {
                cache_ok = false;
                cache_postings.clear();
                cache_posting_ids.clear();
            }
        }
    }
    check(
        expected == actual
            && !candidates
                .iter()
                .any(|c| matches!(c, Candidate::Intersect(..))),
    )?;
    let (mut pos, mut decoded, mut rows, mut hi, mut min, mut max) =
        (8, size, 0u64, 0, u64::MAX, 0);
    let max_group = if f.format == 3 {
        clb3::MAX_GROUP as u64
    } else {
        MAX_GROUP as u64
    };
    let mut groups = vec![];
    for _ in 0..number(r)? {
        let mut g = Group::read(r)?;
        let density_ok = f.format == 3 || g.count <= g.decoded / 4;
        check(
            g.offset == pos
                && g.len > 0
                && g.len <= zstd::zstd_safe::compress_bound(MAX_FRAME) as u64
                && g.decoded > 0
                && g.decoded <= MAX_FRAME as u64
                && (g.decoded <= max_group || g.count == 1)
                && g.lo >= hi
                && g.lo <= hi + u64::from(rows != 0)
                && g.lo <= g.hi
                && g.hi < n
                && g.count > g.hi - g.lo
                && density_ok
                && g.min <= g.max,
        )?;
        g.excluded = filter.is_some()
            && !candidates[g.lo as usize..=g.hi as usize]
                .iter()
                .any(|c| matches!(c, Candidate::Keep));
        hi = g.hi;
        min = min.min(g.min);
        max = max.max(g.max);
        rows = rows.checked_add(g.count).ok_or_else(invalid)?;
        decoded = decoded.checked_add(g.decoded).ok_or_else(invalid)?;
        pos = pos.checked_add(g.len).ok_or_else(invalid)?;
        check(pos <= offset)?;
        if groups.len() >= 16384 {
            return Err(io::Error::new(
                io::ErrorKind::OutOfMemory,
                "raw directory workspace limit",
            ));
        }
        groups.push(g);
    }
    check(
        pos == offset
            && hi + 1 == n
            && rows == f.count
            && min == f.min_ns
            && max == f.max_ns
            && decoded == f.decoded as u64,
    )?;
    let mut digest = Sha256::new();
    let (mut end, mut total) = (0u64, 0u64);
    let mut cache_spans = Vec::new();
    for i in 0..number(r)? {
        let gap = number(r)?;
        let len = number(r)?;
        check(len > 0 && if i == 0 { gap == f.first - 1 } else { gap > 0 })?;
        end = end
            .checked_add(gap)
            .and_then(|x| x.checked_add(len))
            .ok_or_else(invalid)?;
        total = total.checked_add(len).ok_or_else(invalid)?;
        span(end - len + 1, end)?;
        if cache_ok {
            cache_spans.push((end - len + 1, end));
        }
        run_hash(&mut digest, gap, len);
    }
    check(end == f.last && total == f.count && r.is_over()?)?;
    let runs: Hash = digest.finalize().into();
    let cached = if cache_ok {
        let mut unfiltered_groups = groups.clone();
        for g in &mut unfiltered_groups {
            g.excluded = false;
        }
        let mut cache_exponential = Places::default();
        for (i, d) in cache_dict.iter().enumerate() {
            if d.exponential {
                cache_exponential.insert(i as u64);
            }
        }
        unfiltered_groups.shrink_to_fit();
        cache_spans.shrink_to_fit();
        cache_dict_bytes.shrink_to_fit();
        cache_dict.shrink_to_fit();
        cache_exponential.0.shrink_to_fit();
        cache_postings.shrink_to_fit();
        cache_posting_ids.shrink_to_fit();
        let est = cache::ParsedFooter::estimate_bytes(
            &unfiltered_groups,
            &cache_spans,
            &cache_dict_bytes,
            &cache_dict,
            &cache_exponential,
            &cache_postings,
            &cache_posting_ids,
        );
        (est <= cache::MAX_ENTRY_BYTES).then(|| {
            Arc::new(cache::ParsedFooter {
                frame: cache::FrameMeta::from(f),
                offset,
                len,
                size,
                groups: unfiltered_groups,
                runs,
                spans: cache_spans,
                dict_bytes: cache_dict_bytes,
                dict: cache_dict,
                exponential: cache_exponential,
                postings: cache_postings,
                posting_ids: cache_posting_ids,
                bytes: est,
            })
        })
    } else {
        None
    };
    let selected = filter.is_some().then(|| {
        let keep = candidates.iter().map(|c| matches!(c, Candidate::Keep));
        let found = identities.into_iter().zip(keep);
        Arc::new(Selected {
            series: found
                .enumerate()
                .filter_map(|(id, (found, keep))| Some((id as u64, found.filter(|_| keep)?)))
                .collect(),
            exponential,
        })
    });
    Ok(Directory {
        groups,
        runs,
        selected,
        scratch,
        cached,
    })
}
/// What a footer says.
struct Directory {
    groups: Vec<Group>,
    /// The digest of the sequence runs.
    runs: Hash,
    /// The series that it wants, by their places.
    selected: Option<Arc<Selected>>,
    /// The memory that making the selection took.
    scratch: usize,
    cached: Option<Arc<cache::ParsedFooter>>,
}
/// What a query needs to know about the dictionary.
#[derive(Clone)]
struct Selected {
    /// The series that it wants, by their places.
    series: Vec<(u64, Found)>,
    /// The places of series of exponential histograms.
    exponential: Places,
}
#[derive(Clone, Default)]
struct Places(Vec<u64>);
impl Places {
    fn insert(&mut self, id: u64) {
        let word = id as usize / 64;
        if self.0.len() <= word {
            self.0.resize(word + 1, 0);
        }
        self.0[word] |= 1 << (id % 64);
    }
    fn has(&self, id: u64) -> bool {
        let word = self.0.get(id as usize / 64);
        word.is_some_and(|bits| bits >> (id % 64) & 1 != 0)
    }
}
type Selection = (Vec<Group>, Vec<(u64, u64)>);
pub(super) struct Cursor {
    file: File,
    /// The dictionary after the entry `id`, or after none. Opened when an
    /// entry is needed.
    dict: Option<Footer>,
    /// Where it is.
    footer: [u64; 3],
    groups: std::vec::IntoIter<Group>,
    expected: Group,
    actual: Group,
    group: inflate::Lease,
    pos: usize,
    chunks: u64,
    rows: std::vec::IntoIter<Record>,
    keys: Keys,
    keys_v3: clb3::KeysV3,
    batches: Vec<clb3::BatchEntry>,
    scratch_a: Vec<u64>,
    scratch_b: Vec<u64>,
    scratch_i64: Vec<i64>,
    cached_footer: Option<Arc<cache::ParsedFooter>>,
    /// Whether the dictionary is past the entry `id`.
    started: bool,
    /// The series `id`, unless it is passed over.
    series: Option<Arc<Series>>,
    name: Vec<u8>,
    /// The series to read. The others are passed over.
    selected: Option<Arc<Selected>>,
    id: u64,
    last: Option<(u64, u64)>,
    seen: Sequences,
    runs: Hash,
    done: bool,
    frame: Frame,
    low_page: u64,
    next_page: u64,
    selection: Option<Selection>,
}
// Authenticate the directory and sequence runs before using time exclusions.
// The same pinned descriptor supplies both the index and the payloads.
struct Index {
    offset: u64,
    len: u64,
    size: u64,
    groups: Vec<Group>,
    total_groups: usize,
    scratch: usize,
    selected: Option<Arc<Selected>>,
    runs: Hash,
    cached_footer: Option<Arc<cache::ParsedFooter>>,
}
impl Index {
    fn read(
        file: &File,
        f: &Frame,
        depth: Check,
        span: impl FnMut(u64, u64) -> io::Result<()>,
    ) -> io::Result<Self> {
        Self::read_with_path(None, file, f, depth, span)
    }

    fn read_with_path(
        path: Option<&Path>,
        file: &File,
        f: &Frame,
        depth: Check,
        mut span: impl FnMut(u64, u64) -> io::Result<()>,
    ) -> io::Result<Self> {
        check(file.metadata()?.len() == f.len && f.len >= 32)?;
        let cache_key = if let Some(path) = path {
            let key = cache::FooterKey::from_file(path, file, f.len, f.digest)?;
            if let Some(parsed) = cache::get(&key) {
                check(parsed.frame == cache::FrameMeta::from(f))?;
                for &(a, b) in &parsed.spans {
                    span(a, b)?;
                }
                let (groups, selected, scratch) = match depth {
                    Check::Runs => (parsed.groups.clone(), None, 0),
                    Check::All(filter) => parsed.select(filter)?,
                };
                let total_groups = parsed.groups.len();
                return Ok(Self {
                    offset: parsed.offset,
                    len: parsed.len,
                    size: parsed.size,
                    groups,
                    total_groups,
                    scratch,
                    selected: selected.map(Arc::new),
                    runs: parsed.runs,
                    cached_footer: Some(parsed),
                });
            }
            Some((path, key))
        } else {
            None
        };

        let result = (|| -> io::Result<Self> {
            let head = pread(file, 0, 8)?;
            check(head == header(f.format, f.level.ok_or_else(invalid)?)?)?;
            let trailer = pread(file, f.len - 24, 24)?;
            let field = |i| u64::from_le_bytes(trailer[i..i + 8].try_into().unwrap());
            let (offset, len, size) = (field(0), field(8), field(16));
            check(
                offset > 8
                    && offset.checked_add(len) == Some(f.len - 24)
                    && size <= f.decoded as u64,
            )?;
            let mut h = Sha256::new();
            h.update(head);
            let whole = len.max(size) <= MAX_DIRECTORY;
            let mut content = inflate::lease()?;
            let mut at = offset;
            while at < f.len - 24 {
                let n = (f.len - 24 - at).min(if whole { len } else { 65536 });
                content.read(file, at, n as usize)?;
                h.update(&content.compressed);
                at += n;
            }
            h.update(trailer);
            check(Hash::from(h.finalize()) == f.digest)?;
            let build_cache = cache_key.is_some()
                && matches!(depth, Check::All(_))
                && size <= cache::MAX_ENTRY_BYTES as u64;
            let directory = if whole {
                let bytes = content.compressed.as_slice();
                check(zstd::zstd_safe::find_frame_compressed_size(bytes) == Ok(bytes.len()))?;
                content.run(usize_of(size)?)?;
                index(
                    &mut content.data.as_slice(),
                    f,
                    offset,
                    len,
                    size,
                    depth,
                    build_cache,
                    span,
                )?
            } else {
                let mut content = footer(file, offset, len, size)?;
                index(&mut content, f, offset, len, size, depth, build_cache, span)?
            };
            if let (Some((_, key)), Some(parsed)) = (&cache_key, &directory.cached) {
                cache::insert(key.clone(), Arc::clone(parsed));
            }
            let total_groups = directory.groups.len();
            Ok(Self {
                offset,
                len,
                size,
                groups: directory.groups,
                total_groups,
                scratch: directory.scratch,
                selected: directory.selected,
                runs: directory.runs,
                cached_footer: directory.cached,
            })
        })();
        if result.is_err()
            && let Some((path, _)) = cache_key
        {
            cache::evict_path(path);
        }
        result
    }
}

#[cfg(test)]
thread_local! {
    pub(super) static COLLIDE:std::cell::Cell<bool>=const{std::cell::Cell::new(false)};
    pub(super) static READ_GROUPS:std::cell::RefCell<Vec<(u64,u64)>>=const{std::cell::RefCell::new(Vec::new())};
}

pub(super) struct View {
    file: File,
    index: Index,
    spans: Vec<(u64, u64)>,
    partial_selection: bool,
}
impl View {
    pub fn open(
        path: &Path,
        file: File,
        f: &Frame,
        collect: bool,
        intersects: bool,
        filter: Option<(&Filter, &Known)>,
        mut visit: impl FnMut(u64, u64),
    ) -> io::Result<Self> {
        let mut spans = vec![];
        let depth = if intersects {
            Check::All(filter)
        } else {
            Check::Runs
        };
        let index = Index::read_with_path(Some(path), &file, f, depth, |start, end| {
            visit(start, end);
            if collect && spans.len() <= 1024 {
                spans.push((start, end));
            }
            Ok(())
        })?;
        if spans.len() > 1024 {
            // Verify against the streamed footer at the end of each bitmap pass.
            spans = Vec::new();
        }
        Ok(Self {
            file,
            index,
            spans,
            partial_selection: false,
        })
    }
    // Only contribute authenticated candidates from time-intersecting groups,
    // and drop the others immediately. `add` can exchange the series.
    pub fn collect_series(&mut self, from: u64, to: u64, mut add: impl FnMut(&mut Found) -> bool) {
        let Some(selected) = self.index.selected.as_mut() else {
            return;
        };
        let Selected { series, .. } = Arc::make_mut(selected);
        let mut groups = self
            .index
            .groups
            .iter()
            .filter(|g| !g.excluded && g.min <= to && g.max >= from)
            .peekable();
        let mut more = true;
        series.retain_mut(|(id, found)| {
            // Both are in order.
            while groups.next_if(|g| g.hi < *id).is_some() {}
            let used = groups.peek().is_some_and(|g| g.lo <= *id);
            more = more && (!used || add(found));
            used && more
        });
        series.shrink_to_fit();
    }
    pub fn revisit(&self, f: &Frame, mut visit: impl FnMut(u64, u64)) -> io::Result<()> {
        if let Some(parsed) = &self.index.cached_footer {
            for &(a, b) in &parsed.spans {
                visit(a, b);
            }
            return Ok(());
        }
        Index::read(&self.file, f, Check::Runs, |start, end| {
            visit(start, end);
            Ok(())
        })?;
        Ok(())
    }
    pub fn memory(&self) -> (usize, usize) {
        let directory = self.index.groups.len() * size_of::<Group>();
        let selected = self.index.selected.as_ref().map_or(0, |s| {
            s.series.len() * size_of::<(u64, Found)>() + s.exponential.0.len() * 8
        });
        let held = directory + self.spans.len() * 16 + selected;
        // Footer and dictionary decoders run sequentially. A partial cursor
        // can retain another copy of the directory for bitmap passes.
        (
            held,
            directory + self.index.scratch + (256 << 10) + self.index.size.min(1 << 20) as usize,
        )
    }
    pub fn index_bytes(&self) -> u64 {
        self.index.len.saturating_mul(2).saturating_add(32)
    }
    pub fn bounds(&self, from: u64, to: u64, full: bool) -> super::Bounds {
        let mut bounds = super::Bounds::default();
        for g in &self.index.groups {
            if full || !g.excluded && g.min <= to && g.max >= from {
                // Streaming diagnostics retain at most one decoded group.
                bounds.workspace_bytes = bounds.workspace_bytes.max(g.decoded * 5 + g.len);
                bounds.samples += g.count;
                bounds.decoded_bytes += g.decoded;
                bounds.frame_bytes += g.len;
            }
        }
        bounds
    }
    pub fn chunks(
        self,
        f: &Frame,
        from: u64,
        to: u64,
        full: bool,
    ) -> io::Result<impl Iterator<Item = io::Result<Vec<Record>>> + use<>> {
        let mut cursor = self.cursor(f, from, to, full)?;
        Ok(std::iter::from_fn(move || cursor.next_rows().transpose()))
    }
    /// Split a multi-group view into up to `max_shards` independent group-range views
    /// along clean series boundaries so `segments::read` can decompress and decode groups
    /// of a single L1/L2 block across all worker threads in parallel.
    pub fn split_groups(
        self,
        from: u64,
        to: u64,
        max_shards: usize,
    ) -> io::Result<Vec<(Self, super::Bounds)>> {
        if max_shards <= 1 || (self.index.cached_footer.is_none() && self.spans.is_empty()) {
            let bounds = self.bounds(from, to, false);
            return Ok(vec![(self, bounds)]);
        }
        let active: Vec<Group> = self
            .index
            .groups
            .iter()
            .filter(|g| !g.excluded && g.min <= to && g.max >= from)
            .cloned()
            .collect();
        if active.len() < 4 {
            let bounds = self.bounds(from, to, false);
            return Ok(vec![(self, bounds)]);
        }
        // Build clean-boundary ranges so no series is split across two shards.
        let mut units: Vec<Vec<Group>> = Vec::new();
        for g in active {
            if let Some(last) = units.last_mut()
                && last.last().is_some_and(|p| p.hi >= g.lo)
            {
                last.push(g);
            } else {
                units.push(vec![g]);
            }
        }
        let shards = max_shards.min(units.len());
        if shards <= 1 {
            let bounds = self.bounds(from, to, false);
            return Ok(vec![(self, bounds)]);
        }
        let total_samples: u64 = units.iter().flat_map(|u| u.iter()).map(|g| g.count).sum();
        let target = (total_samples / shards as u64).max(1);
        let mut buckets: Vec<Vec<Group>> = Vec::with_capacity(shards);
        let mut cur = Vec::new();
        let mut cur_samples = 0u64;
        for u in units {
            let u_samples: u64 = u.iter().map(|g| g.count).sum();
            if !cur.is_empty() && buckets.len() + 1 < shards && cur_samples >= target {
                buckets.push(std::mem::take(&mut cur));
                cur_samples = 0;
            }
            cur.extend(u);
            cur_samples = cur_samples.saturating_add(u_samples);
        }
        if !cur.is_empty() {
            buckets.push(cur);
        }
        if buckets.len() <= 1 {
            let bounds = self.bounds(from, to, false);
            return Ok(vec![(self, bounds)]);
        }
        let mut out = Vec::with_capacity(buckets.len());
        for groups in buckets {
            let file = self.file.try_clone()?;
            let mut b = super::Bounds::default();
            for g in &groups {
                b.workspace_bytes = b.workspace_bytes.max(g.decoded * 5 + g.len);
                b.samples += g.count;
                b.decoded_bytes += g.decoded;
                b.frame_bytes += g.len;
            }
            let view = Self {
                file,
                index: Index {
                    offset: self.index.offset,
                    len: self.index.len,
                    size: self.index.size,
                    groups,
                    total_groups: self.index.total_groups,
                    scratch: self.index.scratch,
                    selected: self.index.selected.clone(),
                    runs: self.index.runs,
                    cached_footer: self.index.cached_footer.clone(),
                },
                spans: self.spans.clone(),
                partial_selection: true,
            };
            out.push((view, b));
        }
        Ok(out)
    }
    /// The records that the filter selects and the range contains.
    pub fn parts(
        mut self,
        f: &Frame,
        from: u64,
        to: u64,
    ) -> io::Result<impl Iterator<Item = io::Result<Part>> + use<>> {
        let selected = self.index.selected.take();
        let mut cursor = self.cursor(f, from, to, false)?;
        cursor.selected = selected;
        Ok(std::iter::from_fn(move || {
            cursor.next_part(from, to).transpose()
        }))
    }
    fn cursor(mut self, f: &Frame, from: u64, to: u64, full: bool) -> io::Result<Cursor> {
        let total = self.index.total_groups;
        self.index
            .groups
            .retain(|g| full || !g.excluded && g.min <= to && g.max >= from);
        let selected = (self.partial_selection || self.index.groups.len() != total)
            .then(|| self.index.groups.clone());
        let mut cursor = Cursor::indexed(self.file, f, self.index)?;
        if let Some(groups) = selected {
            cursor.selection = Some((groups, self.spans));
        }
        Ok(cursor)
    }
}

impl Cursor {
    pub(super) fn open(file: File, f: &Frame) -> io::Result<Self> {
        let index = Index::read(&file, f, Check::All(None), |_, _| Ok(()))?;
        Self::indexed(file, f, index)
    }
    fn indexed(file: File, f: &Frame, index: Index) -> io::Result<Self> {
        let Index {
            offset,
            len,
            size,
            groups,
            runs,
            cached_footer,
            ..
        } = index;
        Ok(Self {
            file,
            dict: None,
            footer: [offset, len, size],
            groups: groups.into_iter(),
            expected: Group::default(),
            actual: Group::default(),
            group: inflate::lease()?,
            pos: 0,
            chunks: 0,
            rows: vec![].into_iter(),
            keys: Keys::default(),
            keys_v3: clb3::KeysV3::default(),
            batches: vec![],
            scratch_a: vec![],
            scratch_b: vec![],
            scratch_i64: vec![],
            cached_footer,
            started: false,
            series: None,
            name: vec![],
            selected: None,
            id: 0,
            last: None,
            seen: Sequences::default(),
            runs,
            done: false,
            frame: f.clone(),
            low_page: 0,
            next_page: u64::MAX,
            selection: None,
        })
    }
    /// The next entry of the dictionary.
    fn read_name(&mut self) -> io::Result<()> {
        if self.dict.is_none() {
            let [offset, len, size] = self.footer;
            let mut dict = footer(&self.file, offset, len, size)?;
            for _ in 0..6 {
                number(&mut dict)?;
            }
            self.dict = Some(dict);
        }
        let dict = self.dict.as_mut().expect("opened");
        read_string(dict, &mut self.name)
    }
    fn load(&mut self, g: Group) -> io::Result<()> {
        #[cfg(test)]
        READ_GROUPS.with_borrow_mut(|reads| reads.push((g.offset, g.len)));
        // Dictionary entries are dense. Groups skipped by time may contain
        // whole series. Advance to the first ID of the next selected group.
        let mut next = self.id + u64::from(self.started);
        if next < g.lo {
            check(self.selection.is_some())?;
            while self.selected.is_none() && self.cached_footer.is_none() && next < g.lo {
                self.read_name()?;
                next += 1;
            }
            self.id = g.lo;
            self.started = false;
            self.series = None;
            self.last = None;
        }
        self.group.read(&self.file, g.offset, usize_of(g.len)?)?;
        let bytes = self.group.compressed.as_slice();
        check(
            hash(bytes) == g.digest
                && zstd::zstd_safe::find_frame_compressed_size(bytes) == Ok(bytes.len()),
        )?;
        self.group.run(usize_of(g.decoded)?)?;
        let mut b = self.group.data.as_slice();
        if self.frame.format == 3 {
            clb3::decode_batch_table(&mut b, &mut self.batches)?;
            self.chunks = get(&mut b)?;
            check(self.chunks > 0 && self.chunks <= g.count)?;
        } else {
            self.chunks = get(&mut b)?;
            check(self.chunks > 0 && self.chunks <= g.count && g.count <= g.decoded / 4)?;
        }
        self.pos = self.group.data.len() - b.len();
        self.actual = Group::default();
        self.expected = g;
        Ok(())
    }
    pub(super) fn chunks(mut self) -> impl Iterator<Item = io::Result<Vec<Record>>> {
        std::iter::from_fn(move || self.next_rows().transpose())
    }
    pub(super) fn next(&mut self) -> io::Result<Option<Record>> {
        let allowance = Allowance::default();
        allowance.complete(self.read_row(&allowance))
    }
    pub(super) async fn read_row(&mut self, allowance: &Allowance) -> io::Result<Option<Record>> {
        if self.done {
            return Ok(None);
        }
        if let Some(row) = self.advance()? {
            return Ok(Some(row));
        }
        self.finish(allowance).await?;
        Ok(None)
    }
    /// The next chunk. It has one series, and it is not empty.
    fn next_rows(&mut self) -> io::Result<Option<Vec<Record>>> {
        if self.done {
            return Ok(None);
        }
        let rows = self.advance_rows()?;
        if rows.is_none() {
            let allowance = Allowance::default();
            allowance.complete(self.finish(&allowance))?;
        }
        Ok(rows)
    }
    /// The next chunk that is wanted, without records outside of the range.
    fn next_part(&mut self, from: u64, to: u64) -> io::Result<Option<Part>> {
        if self.done {
            return Ok(None);
        }
        while self.advance_keys(false)? {
            let mut b = &self.group.data[self.pos..];
            let v3 = self.frame.format == 3;
            let (sequence, event) = if v3 {
                (&self.keys_v3.sequence, &self.keys_v3.event)
            } else {
                (&self.keys.sequence, &self.keys.event)
            };
            let n = event.len();
            // The keys are in order.
            let lo = event.partition_point(|t| *t < from);
            let hi = event.partition_point(|t| *t <= to);
            let part = match &self.series {
                Some(series) if lo < hi => Some(if Numbers::fit(series) {
                    let (start_ns, values) = if v3 {
                        clb3::numbers(&mut b, n, lo..hi)?
                    } else {
                        binary::numbers(&mut b, n, lo..hi)?
                    };
                    Part::Numbers {
                        sequences: [lo, hi - 1].map(|i| sequence[i]),
                        numbers: Numbers {
                            series: Arc::clone(series),
                            at_ns: event[lo..hi].to_vec(),
                            start_ns,
                            values,
                        },
                    }
                } else if let Some(distributions) = self.distributions(&mut b, lo..hi, series)? {
                    Part::Distributions {
                        sequences: [lo, hi - 1].map(|i| sequence[i]),
                        distributions,
                    }
                } else {
                    let mut rows = if v3 {
                        clb3::records(&mut b, &self.keys_v3, series)?
                    } else {
                        binary::records(&mut b, &self.keys, series)?
                    };
                    rows.truncate(hi);
                    rows.drain(..lo);
                    Part::Rows(rows)
                }),
                _ => {
                    let is_exp = self
                        .selected
                        .as_ref()
                        .is_some_and(|s| s.exponential.has(self.id));
                    if v3 {
                        clb3::skip(&mut b, n, is_exp)?;
                    } else {
                        binary::skip(&mut b, n, is_exp)?;
                    }
                    None
                }
            };
            self.pos = self.group.data.len() - b.len();
            if part.is_some() {
                return Ok(part);
            }
        }
        let allowance = Allowance::default();
        allowance.complete(self.finish(&allowance))?;
        Ok(None)
    }
    /// The rest of a chunk as histograms, if they fit together. If not, `b`
    /// stays where it is.
    fn distributions(
        &self,
        b: &mut &[u8],
        range: std::ops::Range<usize>,
        series: &Arc<Series>,
    ) -> io::Result<Option<Distributions>> {
        if !matches!(series.kind, Kind::Explicit(_)) {
            return Ok(None);
        }
        let (mut rest, mut found) = (*b, None);
        let ok = if self.frame.format == 3 {
            clb3::distributions(&mut rest, &self.keys_v3.event, range, series, &mut found)?
        } else {
            binary::distributions(&mut rest, &self.keys.event, range, series, &mut found)?
        };
        if ok {
            *b = rest;
            return Ok(found);
        }
        Ok(None)
    }
    /// Check the sequences after the last row.
    async fn finish(&mut self, allowance: &Allowance) -> io::Result<()> {
        // Readers cannot write scratch. For large, sparse blocks use another
        // bounded pass over the same pinned inode, carrying a run across pages.
        let mut h = Sha256::new();
        let mut state = (0, 0, 0);
        loop {
            if self
                .selection
                .as_ref()
                .is_some_and(|(_, runs)| runs.is_empty())
            {
                let mut ids = self.seen.ids().peekable();
                if let Some(parsed) = &self.cached_footer {
                    for &(start, end) in &parsed.spans {
                        while let Some(id) = ids.next_if(|&id| id <= end) {
                            check(id >= start)?;
                        }
                    }
                } else {
                    Index::read(&self.file, &self.frame, Check::Runs, |start, end| {
                        while let Some(id) = ids.next_if(|&id| id <= end) {
                            check(id >= start)?;
                        }
                        Ok(())
                    })?;
                }
                check(ids.next().is_none())?;
            }
            self.seen.visit(&mut state, |gap, len| {
                run_hash(&mut h, gap, len);
                Ok(())
            })?;
            if self.next_page == u64::MAX {
                break;
            }
            let low = self.next_page;
            self.seen.0.clear();
            let file = self.file.try_clone()?;
            let mut index = Index::read(&file, &self.frame, Check::Runs, |_, _| Ok(()))?;
            let selection = self.selection.take();
            if let Some((groups, _)) = &selection {
                index.groups.clone_from(groups);
            }
            *self = Self::indexed(file, &self.frame, index)?;
            self.selection = selection;
            self.low_page = low;
            let mut scanned = 0u64;
            while self.advance()?.is_some() {
                scanned += 1;
                if scanned.is_multiple_of(2048) {
                    allowance.checkpoint().await;
                }
            }
        }
        let (first, last, prev) = state;
        check(first > 0)?;
        run_hash(&mut h, first - prev - 1, last - first + 1);
        if self.selection.is_none() {
            check(Hash::from(h.finalize()) == self.runs)?;
        }
        Ok(())
    }
    fn advance(&mut self) -> io::Result<Option<Record>> {
        if self.rows.len() == 0 {
            let Some(rows) = self.advance_rows()? else {
                return Ok(None);
            };
            self.rows = rows.into_iter();
        }
        Ok(self.rows.next())
    }
    /// Decode and check one chunk.
    fn advance_rows(&mut self) -> io::Result<Option<Vec<Record>>> {
        if !self.advance_keys(true)? {
            return Ok(None);
        }
        let mut b = &self.group.data[self.pos..];
        let series = self.series.as_ref().ok_or_else(invalid)?;
        let rows = if self.frame.format == 3 {
            clb3::records(&mut b, &self.keys_v3, series)?
        } else {
            binary::records(&mut b, &self.keys, series)?
        };
        self.pos = self.group.data.len() - b.len();
        Ok(Some(rows))
    }
    /// Decode and check the keys of the next chunk. The caller then has to
    /// read the rest of it. Returns false at the end.
    fn advance_keys(&mut self, force_received: bool) -> io::Result<bool> {
        if self.done {
            return Ok(false);
        }
        if self.chunks == 0 {
            let (a, e) = (&self.actual, &self.expected);
            check(
                self.pos == self.group.data.len()
                    && (a.lo, a.hi, a.min, a.max, a.count) == (e.lo, e.hi, e.min, e.max, e.count),
            )?;
            let Some(g) = self.groups.next() else {
                self.done = true;
                return Ok(false);
            };
            self.load(g)?;
        }
        let mut b = &self.group.data[self.pos..];
        let id = get(&mut b)?;
        self.pos = self.group.data.len() - b.len();
        if !self.started || id != self.id {
            check(id == self.id + u64::from(self.started) && id <= self.expected.hi)?;
            self.series = if let Some(selected) = &self.selected {
                let place = selected.series.binary_search_by_key(&id, |(id, _)| *id);
                place.ok().map(|i| Arc::clone(&selected.series[i].1.series))
            } else if let Some(parsed) = &self.cached_footer {
                Some(parsed.series_at(usize_of(id)?, None)?)
            } else {
                self.read_name()?;
                Some(series(&self.name)?)
            };
            self.started = true;
            self.id = id;
            self.last = None;
        }
        let room = self.expected.count.checked_sub(self.actual.count);
        let mut b = &self.group.data[self.pos..];
        let v3 = self.frame.format == 3;
        if v3 {
            let need_received =
                force_received || self.series.as_ref().is_some_and(|s| !Numbers::fit(s));
            clb3::keys(
                &mut b,
                &self.batches,
                room.ok_or_else(invalid)?,
                need_received,
                &mut self.keys_v3,
                &mut self.scratch_a,
                &mut self.scratch_b,
                &mut self.scratch_i64,
            )?;
        } else {
            binary::keys(&mut b, room.ok_or_else(invalid)?, &mut self.keys)?;
        }
        self.pos = self.group.data.len() - b.len();
        self.chunks -= 1;
        let (sequence, event) = if v3 {
            (&self.keys_v3.sequence, &self.keys_v3.event)
        } else {
            (&self.keys.sequence, &self.keys.event)
        };
        for key in event.iter().copied().zip(sequence.iter().copied()) {
            check(self.last.is_none_or(|k| k < key))?;
            self.last = Some(key);
        }
        if let Some((_, runs)) = &self.selection
            && !runs.is_empty()
        {
            // Mostly several sequences in a row are in one run.
            let mut run = (1, 0);
            for &n in sequence {
                if !(run.0..=run.1).contains(&n) {
                    let i = runs.partition_point(|&(_, end)| end < n);
                    run = *runs.get(i).ok_or_else(invalid)?;
                    check(run.0 <= n)?;
                }
            }
        }
        self.actual.add(self.id, event);
        // A series mostly has several sequences in a row on one page.
        for all in sequence.chunk_by(|a, b| a / 4096 == b / 4096) {
            let page = all[0] / 4096;
            if (self.low_page..self.next_page).contains(&page) {
                self.seen.extend(page, all.iter().copied())?;
                if self.seen.0.len() > 8192 {
                    self.next_page = self.seen.0.pop_last().unwrap().0;
                }
            }
        }
        Ok(true)
    }
}
/// Records of one series. Not empty.
pub(super) enum Part {
    Rows(Vec<Record>),
    /// In order, with the sequences of the first and the last record.
    Numbers {
        sequences: [u64; 2],
        numbers: Numbers,
    },
    Distributions {
        sequences: [u64; 2],
        distributions: Distributions,
    },
}

// All staged files draw from the same reservation, including index scratch.
struct Sink<'a> {
    file: &'a mut File,
    left: &'a AtomicU64,
    hash: Sha256,
    written: u64,
}
impl<'a> Sink<'a> {
    fn new(tmp: &'a mut secure::PinnedTempFile, left: &'a AtomicU64) -> io::Result<Self> {
        Ok(Self {
            file: tmp.file_mut()?,
            left,
            hash: Sha256::new(),
            written: 0,
        })
    }
}
impl Write for Sink<'_> {
    fn write(&mut self, b: &[u8]) -> io::Result<usize> {
        let remaining = self
            .left
            .load(Ordering::Relaxed)
            .checked_sub(b.len() as u64)
            .ok_or_else(|| io::Error::new(io::ErrorKind::StorageFull, "raw metric disk budget"))?;
        boundary("block_write")?;
        #[cfg(test)]
        super::writer::density::reserve(b.len() as u64);
        self.file.write_all(b)?;
        super::writer::wrote(b.len());
        boundary("block_written")?;
        self.left.store(remaining, Ordering::Relaxed);
        self.hash.update(b);
        self.written += b.len() as u64;
        Ok(b.len())
    }
    fn flush(&mut self) -> io::Result<()> {
        self.file.flush()
    }
}
struct Count<W> {
    inner: W,
    n: usize,
}
impl<W: Write> Write for Count<W> {
    fn write(&mut self, b: &[u8]) -> io::Result<usize> {
        self.inner.write_all(b)?;
        self.n = self.n.checked_add(b.len()).ok_or_else(invalid)?;
        Ok(b.len())
    }
    fn flush(&mut self) -> io::Result<()> {
        self.inner.flush()
    }
}

#[derive(Default)]
struct Postings {
    pending: Vec<[u8; 36]>,
    runs: spill::Files,
}
impl Postings {
    fn spill(&mut self, root: &Path, left: &AtomicU64) -> io::Result<()> {
        if self.pending.is_empty() {
            return Ok(());
        }
        self.pending.sort_unstable();
        let mut temp = secure::create_pinned_evidence_temp_file(
            &root.join("posting"),
            super::EvidenceAccess::Private,
        )?;
        Sink::new(&mut temp, left)?.write_all(self.pending.as_flattened())?;
        self.runs.push(temp, root, "posting", left, |files, out| {
            Self::sorted(files, |hash, id| {
                out.write_all(&hash)?;
                out.write_all(&u32::try_from(id).map_err(|_| invalid())?.to_be_bytes())
            })
        })?;
        self.pending.clear();
        Ok(())
    }
    fn sorted(
        files: &[secure::PinnedTempFile],
        mut visit: impl FnMut(Hash, u64) -> io::Result<()>,
    ) -> io::Result<()> {
        let mut readers = vec![];
        let mut heap = std::collections::BinaryHeap::new();
        for (i, t) in files.iter().enumerate() {
            let mut r = io::BufReader::new(secure::open_regular_file_read(&t.path)?);
            heap.push(std::cmp::Reverse((fixed::<36>(&mut r)?, i)));
            readers.push(r);
        }
        while let Some(std::cmp::Reverse((pair, i))) = heap.pop() {
            visit(
                pair[..32].try_into().unwrap(),
                u32::from_be_bytes(pair[32..].try_into().unwrap()).into(),
            )?;
            if !io::BufRead::fill_buf(&mut readers[i])?.is_empty() {
                heap.push(std::cmp::Reverse((fixed(&mut readers[i])?, i)));
            }
        }
        Ok(())
    }
    fn write(&self, w: &mut impl Write, root: &Path, left: &AtomicU64) -> io::Result<()> {
        // Counts are in hash order too. Spool them instead of retaining
        // one counter for each distinct label in a high-cardinality block.
        let mut tmp = secure::create_pinned_evidence_temp_file(
            &root.join("posting"),
            super::EvidenceAccess::Private,
        )?;
        let mut counts = io::BufWriter::new(Sink::new(&mut tmp, left)?);
        let (mut distinct, mut count, mut last) = (0, 0, None);
        Self::sorted(&self.runs.files, |key, _| {
            if last != Some(key) {
                if count > 0 {
                    var(&mut counts, count)?;
                }
                distinct += 1;
                last = Some(key);
                count = 0;
            }
            count += 1;
            Ok(())
        })?;
        check(count > 0)?;
        var(&mut counts, count)?;
        counts.flush()?;
        drop(counts);
        var(w, distinct)?;
        let mut counts = io::BufReader::new(secure::open_regular_file_read(&tmp.path)?);
        last = None;
        let mut prev = 0;
        Self::sorted(&self.runs.files, |key, id| {
            if last == Some(key) {
                check(id > prev)?;
            } else {
                w.write_all(&key)?;
                var(w, number(&mut counts)?)?;
                prev = 0;
                last = Some(key);
            }
            var(w, id.checked_sub(prev).ok_or_else(invalid)?)?;
            prev = id;
            Ok(())
        })
    }
}

struct Builder<'a> {
    f: Frame,
    output: Sink<'a>,
    groups: Vec<Group>,
    group: Group,
    bytes: Vec<u8>,
    chunks: u64,
    /// Buffered `(series_id, rows)` for the active `CLB3` group.
    pending_v3: Vec<(u64, Vec<Record>)>,
    pending_v3_est: usize,
    pending_v3_rows: usize,
    seen: spill::Runs,
    root: &'a Path,
}
impl Builder<'_> {
    fn flush(&mut self) -> io::Result<()> {
        if self.f.format == 3 {
            let pending = std::mem::take(&mut self.pending_v3);
            self.pending_v3_est = 0;
            self.pending_v3_rows = 0;
            return self.flush_v3_chunks(pending);
        }
        if self.chunks == 0 {
            return Ok(());
        }
        let mut data = vec![];
        put(self.chunks, &mut data);
        data.append(&mut self.bytes);
        check(data.len() <= MAX_FRAME)?;
        self.chunks = 0;
        let compressed = zstd::bulk::compress(&data, 1)?;
        let mut g = std::mem::take(&mut self.group);
        g.offset = self.output.written;
        g.len = compressed.len() as u64;
        g.decoded = data.len() as u64;
        g.digest = hash(&compressed);
        self.f.decoded = self.f.decoded.checked_add(data.len()).ok_or_else(invalid)?;
        self.output.write_all(&compressed)?;
        if self.groups.len() >= 16384 {
            return Err(io::Error::new(
                io::ErrorKind::OutOfMemory,
                "raw directory workspace limit",
            ));
        }
        self.groups.push(g);
        Ok(())
    }

    fn flush_v3_chunks(&mut self, mut pending: Vec<(u64, Vec<Record>)>) -> io::Result<()> {
        if pending.is_empty() {
            return Ok(());
        }
        let data = clb3::encode_group(&pending);
        if data.len() > clb3::MAX_GROUP {
            if pending.len() > 1 {
                let right = pending.split_off(pending.len() / 2);
                self.flush_v3_chunks(pending)?;
                return self.flush_v3_chunks(right);
            }
            if pending[0].1.len() > 1 {
                let (id, mut left) = pending.pop().unwrap();
                let right = left.split_off(left.len() / 2);
                self.flush_v3_chunks(vec![(id, left)])?;
                return self.flush_v3_chunks(vec![(id, right)]);
            }
        }
        check(data.len() <= MAX_FRAME)?;
        let mut g = Group::default();
        for (id, rows) in &pending {
            for r in rows {
                self.seen.insert(r.sequence, self.root, self.output.left)?;
                g.add(*id, &[r.sample.event_ns]);
                let f = &mut self.f;
                f.first = f.first.min(r.sequence);
                f.last = f.last.max(r.sequence);
                f.min_ns = f.min_ns.min(r.sample.event_ns);
                f.max_ns = f.max_ns.max(r.sample.event_ns);
                f.count += 1;
            }
        }
        let zstd_level = if self.f.level.unwrap_or(0) >= 1 { 3 } else { 1 };
        let compressed = zstd::bulk::compress(&data, zstd_level)?;
        g.offset = self.output.written;
        g.len = compressed.len() as u64;
        g.decoded = data.len() as u64;
        g.digest = hash(&compressed);
        self.f.decoded = self.f.decoded.checked_add(data.len()).ok_or_else(invalid)?;
        self.output.write_all(&compressed)?;
        if self.groups.len() >= 16384 {
            return Err(io::Error::new(
                io::ErrorKind::OutOfMemory,
                "raw directory workspace limit",
            ));
        }
        self.groups.push(g);
        Ok(())
    }

    fn chunk_v3(&mut self, id: u64, rows: Vec<Record>) -> io::Result<()> {
        if rows.is_empty() {
            return Ok(());
        }
        let est = rows
            .iter()
            .map(|r| match &r.sample.value {
                vela_core::raw::SampleValue::Explicit(h) => {
                    48 + (h.bounds.len() + h.bucket_counts.len()) * 8
                }
                vela_core::raw::SampleValue::Exponential(h) => {
                    64 + (h.positive.bucket_counts.len() + h.negative.bucket_counts.len()) * 8
                }
                _ => 8,
            })
            .sum::<usize>()
            + 32;
        if !self.pending_v3.is_empty()
            && (self.pending_v3_est + est > clb3::MAX_GROUP
                || self.pending_v3_rows + rows.len() > 65_536)
        {
            self.flush()?;
        }
        self.pending_v3_est += est;
        self.pending_v3_rows += rows.len();
        self.pending_v3.push((id, rows));
        if self.pending_v3_est >= clb3::TARGET_GROUP || self.pending_v3_rows >= 32_768 {
            self.flush()?;
        }
        Ok(())
    }

    fn chunk(&mut self, id: u64, rows: &[Record]) -> io::Result<()> {
        if rows.is_empty() {
            return Ok(());
        }
        let bytes = binary::chunk(id, rows);
        if bytes.len() + 10 > MAX_GROUP && rows.len() > 1 {
            let (a, b) = rows.split_at(rows.len() / 2);
            self.chunk(id, a)?;
            return self.chunk(id, b);
        }
        if self.bytes.len() + bytes.len() + 10 > MAX_GROUP {
            self.flush()?;
        }
        for r in rows {
            self.seen.insert(r.sequence, self.root, self.output.left)?;
            self.group.add(id, &[r.sample.event_ns]);
            let f = &mut self.f;
            f.first = f.first.min(r.sequence);
            f.last = f.last.max(r.sequence);
            f.min_ns = f.min_ns.min(r.sample.event_ns);
            f.max_ns = f.max_ns.max(r.sample.event_ns);
            f.count += 1;
        }
        self.bytes.extend(bytes);
        self.chunks += 1;
        if self.bytes.len() >= TARGET {
            self.flush()?;
        }
        Ok(())
    }
    fn finish(mut self, head: [u8; 8], n: u64, dict: &Path, posts: &Postings) -> io::Result<Frame> {
        self.flush()?;
        let offset = self.output.written;
        self.output.hash = Sha256::new().chain_update(head);
        let left = self.output.left;
        let zstd_level = if self.f.format == 3 && self.f.level.unwrap_or(0) >= 1 {
            3
        } else {
            1
        };
        let mut z = zstd::Encoder::new(&mut self.output, zstd_level)?;
        z.window_log(20)?;
        let mut out = Count { inner: z, n: 0 };
        for x in bounds(&self.f) {
            var(&mut out, x)?;
        }
        var(&mut out, n)?;
        io::copy(&mut secure::open_regular_file_read(dict)?, &mut out)?;
        posts.write(&mut out, self.root, left)?;
        var(&mut out, self.groups.len() as u64)?;
        for g in self.groups {
            g.write(&mut out)?;
        }
        self.seen.write(&mut out, self.root, left)?;
        let size = out.n;
        out.inner.finish()?;
        for x in [offset, self.output.written - offset, size as u64] {
            self.output.write_all(&x.to_le_bytes())?;
        }
        self.f.digest = self.output.hash.finalize().into();
        self.f.len = self.output.written;
        self.f.decoded = self.f.decoded.checked_add(size).ok_or_else(invalid)?;
        Ok(self.f)
    }
}

// No runtime or spawned task. The owner polls a promotion once per slice,
// retaining open cursors and unpublished output between WAL transactions.
#[derive(Default)]
pub(super) struct Allowance {
    pub space: AtomicU64,
    work: AtomicU64,
}
impl Allowance {
    pub fn start(&self, available: u64) {
        self.space.store(available, Ordering::Relaxed);
        self.work.store(0, Ordering::Relaxed);
    }
    fn complete<T>(&self, task: impl Future<Output = T>) -> T {
        let mut task = std::pin::pin!(task);
        let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
        loop {
            match task.as_mut().poll(&mut cx) {
                Poll::Ready(result) => return result,
                Poll::Pending => self.work.store(0, Ordering::Relaxed),
            }
        }
    }
    async fn checkpoint(&self) {
        if self.work.fetch_add(1, Ordering::Relaxed) >= 31 {
            std::future::poll_fn(|_| {
                if self.work.load(Ordering::Relaxed) == 0 {
                    Poll::Ready(())
                } else {
                    Poll::Pending
                }
            })
            .await;
        }
    }
}

pub(super) struct Slice {
    pub allowance: Arc<Allowance>,
    pub range: std::ops::RangeInclusive<u64>,
}
impl Slice {
    pub fn new(allowance: Arc<Allowance>) -> Self {
        Self {
            allowance,
            range: 0..=u64::MAX,
        }
    }
}
// WAL seals have their own bounded threshold. Finish them in this transaction.
pub(super) fn write(
    root: &Path,
    access: super::EvidenceAccess,
    generation: u64,
    file: u64,
    level: u8,
    space: u64,
    rows: impl Iterator<Item = io::Result<Record>>,
) -> io::Result<Option<Frame>> {
    let slice = Slice::new(Arc::default());
    slice.allowance.start(space);
    slice
        .allowance
        .complete(stream(root, access, generation, file, level, &slice, rows))
}
#[cfg(test)]
pub(super) fn write_v2(
    root: &Path,
    access: super::EvidenceAccess,
    generation: u64,
    file: u64,
    level: u8,
    space: u64,
    rows: impl Iterator<Item = io::Result<Record>>,
) -> io::Result<Option<Frame>> {
    let slice = Slice::new(Arc::default());
    slice.allowance.start(space);
    slice.allowance.complete(stream_format(
        root, access, generation, file, level, 2, &slice, rows,
    ))
}
pub(super) trait Rows {
    async fn read_row(&mut self, allowance: &Allowance) -> io::Result<Option<Record>>;
}
impl<I: Iterator<Item = io::Result<Record>>> Rows for I {
    async fn read_row(&mut self, _: &Allowance) -> io::Result<Option<Record>> {
        self.next().transpose()
    }
}
pub(super) async fn stream(
    root: &Path,
    access: super::EvidenceAccess,
    generation: u64,
    file: u64,
    level: u8,
    slice: &Slice,
    rows: impl Rows,
) -> io::Result<Option<Frame>> {
    stream_format(root, access, generation, file, level, 3, slice, rows).await
}
#[allow(clippy::too_many_arguments)]
async fn stream_format(
    root: &Path,
    access: super::EvidenceAccess,
    generation: u64,
    file: u64,
    level: u8,
    format: u8,
    slice: &Slice,
    mut rows: impl Rows,
) -> io::Result<Option<Frame>> {
    let f = Frame {
        format,
        level: Some(level),
        block: true,
        generation,
        file,
        offset: 0,
        len: 0,
        decoded: 0,
        digest: [0; 32],
        first: u64::MAX,
        last: 0,
        count: 0,
        min_ns: u64::MAX,
        max_ns: 0,
    };
    let path = root.join(f.name());
    check(!path.try_exists()?)?;
    let left = &slice.allowance.space;
    boundary("block")?;
    let mut temp = secure::create_pinned_evidence_temp_file(&path, access)?;
    let mut dict = secure::create_pinned_evidence_temp_file(
        &root.join("dictionary"),
        super::EvidenceAccess::Private,
    )?;
    let mut dictionary = io::BufWriter::new(Sink::new(&mut dict, left)?);
    let mut posts = Postings::default();
    let head = header(format, level)?;
    let mut output = Sink::new(&mut temp, left)?;
    output.write_all(&head)?;
    let mut builder = Builder {
        f,
        output,
        groups: vec![],
        group: Group::default(),
        bytes: vec![],
        chunks: 0,
        pending_v3: vec![],
        pending_v3_est: 0,
        pending_v3_rows: 0,
        seen: spill::Runs::default(),
        root,
    };
    let max_chunk_rows = if format == 3 {
        clb3::MAX_CHUNK_ROWS
    } else {
        256
    };
    let mut chunk: Vec<Record> = vec![];
    let mut previous = None;
    let mut n = 0u64;
    let mut last_series: Option<Arc<Series>> = None;
    let mut checker: Option<Checker> = None;
    let mut index = 0u64;
    while let Some(r) = rows.read_row(&slice.allowance).await? {
        if index.is_multiple_of(2048) {
            dictionary.flush()?;
            // Release memo Arc before yielding at checkpoint.
            checker = None;
            slice.allowance.checkpoint().await;
        }
        index += 1;
        if !slice.range.contains(&r.sample.event_ns) {
            continue;
        }
        let s = &r.sample.series;
        if last_series.as_ref().is_none_or(|a| !Arc::ptr_eq(a, s)) {
            let key = (s.name.clone(), s.service.clone(), serde_json::to_vec(s)?);
            if previous.as_ref() != Some(&key) {
                check(previous.as_ref().is_none_or(|p| p < &key))?;
                if !chunk.is_empty() {
                    if format == 3 {
                        builder.chunk_v3(n - 1, std::mem::take(&mut chunk))?;
                    } else {
                        builder.chunk(n - 1, &chunk)?;
                        chunk.clear();
                    }
                }
                var(&mut dictionary, key.2.len() as u64)?;
                dictionary.write_all(&key.2)?;
                let mut labels = vec![];
                checker
                    .get_or_insert_with(Checker::new)
                    .facts(&key.2, |label| labels.push(*label))?;
                for h in &labels {
                    let mut pair = [0; 36];
                    pair[..32].copy_from_slice(h);
                    pair[32..]
                        .copy_from_slice(&u32::try_from(n).map_err(|_| invalid())?.to_be_bytes());
                    posts.pending.push(pair);
                    if posts.pending.len() >= 16384 {
                        posts.spill(root, left)?;
                    }
                }
                n += 1;
                previous = Some(key);
            }
            last_series = Some(s.clone());
        }
        if chunk.len() >= max_chunk_rows
            || chunk
                .first()
                .is_some_and(|p| !compatible(&p.sample.value, &r.sample.value))
        {
            if format == 3 {
                builder.chunk_v3(n - 1, std::mem::take(&mut chunk))?;
            } else {
                builder.chunk(n - 1, &chunk)?;
                chunk.clear();
            }
        }
        chunk.push(r);
    }
    drop(checker);
    drop(rows);
    if n == 0 {
        return Ok(None);
    }
    if format == 3 {
        builder.chunk_v3(n - 1, chunk)?;
    } else {
        builder.chunk(n - 1, &chunk)?;
    }
    dictionary.flush()?;
    drop(dictionary);
    posts.spill(root, left)?;
    let f = builder.finish(head, n, &dict.path, &posts)?;
    boundary("block_sync")?;
    if let secure::AtomicWriteOutcome::PublishedUnsynced(e) = temp.sync_and_publish(&path)? {
        return Err(e);
    }
    boundary("block_synced")?;
    #[cfg(any(test, debug_assertions))]
    {
        let mut cursor = Cursor::open(secure::open_regular_file_read(&path)?, &f)?;
        let mut verified = 0u64;
        while cursor.read_row(&slice.allowance).await?.is_some() {
            verified += 1;
            if verified.is_multiple_of(2048) {
                slice.allowance.checkpoint().await;
            }
        }
    }
    #[cfg(not(any(test, debug_assertions)))]
    {
        check(std::fs::metadata(&path)?.len() == f.len)?;
    }
    Ok(Some(f))
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn interleaved_runs_and_postings_pass_the_old_file_ceiling() {
        let temp = crate::raw::tests::Temp::new();
        let root = &temp.0;
        let left = AtomicU64::new(64 << 20);
        let mut runs = spill::Runs::default();
        let mut postings = Postings::default();
        // Series-major input, one sample per sequence page per series.
        // 160 sequence spills, and 160 posting spills in reverse ID order.
        let pages = 4097u64;
        for series in 1..=160u64 {
            for page in 0..pages {
                runs.insert(page * 4096 + series, root, &left).unwrap();
                let mut pair = [0; 36];
                pair[..8].copy_from_slice(&(pages - page).to_be_bytes());
                pair[32..].copy_from_slice(&((160 - series) as u32).to_be_bytes());
                postings.pending.push(pair);
            }
            postings.spill(root, &left).unwrap();
        }
        let mut encoded = vec![];
        runs.write(&mut encoded, root, &left).unwrap();
        let mut bytes = encoded.as_slice();
        assert_eq!(get(&mut bytes).unwrap(), pages);
        for i in 0..pages {
            assert_eq!(
                get(&mut bytes).unwrap(),
                if i == 0 { 0 } else { 4096 - 160 }
            );
            assert_eq!(get(&mut bytes).unwrap(), 160);
        }
        assert!(bytes.is_empty());
        encoded.clear();
        postings.write(&mut encoded, root, &left).unwrap();
        let mut bytes = encoded.as_slice();
        assert_eq!(get(&mut bytes).unwrap(), pages);
        for i in 1..=pages {
            assert_eq!(fixed::<8>(&mut bytes).unwrap(), i.to_be_bytes());
            assert_eq!(fixed::<24>(&mut bytes).unwrap(), [0; 24]);
            assert_eq!(get(&mut bytes).unwrap(), 160);
            assert_eq!(get(&mut bytes).unwrap(), 0);
            assert_eq!(fixed::<159>(&mut bytes).unwrap(), [1; 159]);
        }
        assert!(bytes.is_empty());
    }
}
