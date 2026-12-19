//! Texts of one column: as a dictionary, as numbers or hexadecimal digits, by
//! template, or as they are. Whatever the form, the texts come back exactly.

use super::pack::{Sink, Source, numbers, read_numbers};
use super::{MAX_DECODED, damaged};
use std::collections::HashMap;
use std::io;

const PLAIN: u8 = 0;
const DICTIONARY: u8 = 1;
/// Lower-case hexadecimal digits, all texts of one even length.
const HEX: u8 = 2;
/// Up to 19 decimal digits, without leading zeros.
const DECIMAL: u8 = 3;
/// Decimal digits with their number.
const DIGITS: u8 = 4;
/// Templates, and what is in their places.
const TEMPLATE: u8 = 5;

/// What stands for a variable part in a template. Texts with it have none.
const PLACE: u8 = 0;
/// A template with fewer texts shares the columns of its places with others.
const OWN_PLACES: usize = 24;
/// More places than this are part of the last one.
const MAX_PLACES: usize = 40;
/// Dictionaries, templates and places are nested only so deep.
const DEPTH: u8 = 3;

/// The texts of a column, one after the other.
#[derive(Debug, Default, Clone)]
pub(crate) struct Flat {
    bytes: Vec<u8>,
    ends: Vec<u32>,
}
impl Flat {
    pub(crate) fn len(&self) -> usize {
        self.ends.len()
    }
    pub(crate) fn get(&self, at: usize) -> &[u8] {
        let start = at.checked_sub(1).map_or(0, |before| self.ends[before]);
        &self.bytes[start as usize..self.ends[at] as usize]
    }
    fn end(&mut self) -> io::Result<()> {
        if self.bytes.len() > MAX_DECODED {
            return Err(damaged());
        }
        self.ends.push(self.bytes.len() as u32);
        Ok(())
    }
    fn push(&mut self, text: &[u8]) -> io::Result<()> {
        // Before it grows.
        if self.bytes.len() + text.len() > MAX_DECODED {
            return Err(damaged());
        }
        self.bytes.extend(text);
        self.end()
    }
}

/// Decoded texts: equal ones are stored once if the column had a dictionary.
#[derive(Debug, Clone)]
pub(crate) struct Texts {
    pub(crate) distinct: Flat,
    /// The text of each row. Without it, each row has its own.
    pub(crate) codes: Option<Vec<u32>>,
}
impl Texts {
    pub(crate) fn len(&self) -> usize {
        self.codes.as_ref().map_or(self.distinct.len(), Vec::len)
    }
    /// Which of the distinct texts a row has.
    pub(crate) fn code(&self, row: usize) -> u32 {
        self.codes.as_ref().map_or(row as u32, |codes| codes[row])
    }
    pub(crate) fn get(&self, row: usize) -> &[u8] {
        self.distinct.get(self.code(row) as usize)
    }
}

pub(crate) fn texts(out: &mut Sink, all: &[&[u8]]) {
    nested(out, all, 0);
}

fn nested(out: &mut Sink, all: &[&[u8]], depth: u8) {
    let mut codes = Vec::new();
    let mut distinct = Vec::new();
    if all.len() > 1 && depth < DEPTH {
        let mut known: HashMap<&[u8], u64> = HashMap::new();
        codes.reserve(all.len());
        for &text in all {
            let next = known.len() as u64;
            codes.push(*known.entry(text).or_insert_with(|| {
                distinct.push(text);
                next
            }));
        }
        // A reference has to be shorter than what it stands for.
        let saved: usize = all.iter().map(|text| text.len() + 1).sum::<usize>()
            - distinct.iter().map(|text| text.len() + 1).sum::<usize>();
        let width = usize::BITS - distinct.len().leading_zeros();
        if saved * 8 > all.len() * width as usize {
            out.byte(DICTIONARY);
            out.number(distinct.len() as u64);
            nested(out, &distinct, depth + 1);
            numbers(out, &codes, None);
            return;
        }
    }
    unique(out, all, depth);
}

fn decimal(text: &[u8]) -> Option<u64> {
    if text.is_empty() || text.len() > 19 {
        return None;
    }
    text.iter().try_fold(0_u64, |n, b| {
        b.is_ascii_digit().then(|| n * 10 + u64::from(b - b'0'))
    })
}

fn unique(out: &mut Sink, all: &[&[u8]], depth: u8) {
    let Some(first) = all.first() else {
        out.byte(PLAIN);
        out.blob(Vec::new());
        numbers(out, &[], None);
        return;
    };
    if let Some(all_numbers) = all
        .iter()
        .map(|text| decimal(text))
        .collect::<Option<Vec<u64>>>()
    {
        if all.iter().all(|text| text.len() == 1 || text[0] != b'0') {
            out.byte(DECIMAL);
        } else {
            out.byte(DIGITS);
            let lens: Vec<u64> = all.iter().map(|text| text.len() as u64).collect();
            numbers(out, &lens, None);
        }
        numbers(out, &all_numbers, None);
        return;
    }
    let hex = |b: &u8| matches!(b, b'0'..=b'9' | b'a'..=b'f');
    if first.len().is_multiple_of(2)
        && first.len() >= 4
        && all
            .iter()
            .all(|text| text.len() == first.len() && text.iter().all(hex))
    {
        let digit = |b: u8| if b > b'9' { b - b'a' + 10 } else { b - b'0' };
        out.byte(HEX);
        out.number(first.len() as u64 / 2);
        out.blob(
            all.iter()
                .flat_map(|text| text.chunks_exact(2))
                .map(|pair| digit(pair[0]) << 4 | digit(pair[1]))
                .collect(),
        );
        return;
    }
    if depth < DEPTH && all.len() >= 8 && template(out, all, depth) {
        return;
    }
    out.byte(PLAIN);
    out.blob(all.concat());
    let lens: Vec<u64> = all.iter().map(|text| text.len() as u64).collect();
    numbers(out, &lens, None);
}

/// Cut `text` into what stays and what varies: words with a digit, and
/// hexadecimal ones. `false` if it cannot be a template.
fn cut<'a>(text: &'a [u8], shape: &mut Vec<u8>, places: &mut Vec<&'a [u8]>) -> bool {
    shape.clear();
    places.clear();
    let mut at = 0;
    while at < text.len() {
        let start = at;
        let (mut digits, mut hex) = (false, true);
        while at < text.len() && text[at].is_ascii_alphanumeric() {
            digits |= text[at].is_ascii_digit();
            hex &= matches!(text[at], b'0'..=b'9' | b'a'..=b'f');
            at += 1;
        }
        let word = &text[start..at];
        if places.len() < MAX_PLACES && (digits || hex && word.len() >= 4) {
            places.push(word);
            shape.push(PLACE);
        } else {
            shape.extend(word);
        }
        if let Some(&other) = text.get(at) {
            if other == PLACE {
                return false;
            }
            shape.push(other);
            at += 1;
        }
    }
    true
}

fn template(out: &mut Sink, all: &[&[u8]], depth: u8) -> bool {
    let mut known: HashMap<Vec<u8>, u64> = HashMap::new();
    let mut codes = Vec::with_capacity(all.len());
    let mut groups: Vec<Vec<&[u8]>> = Vec::new();
    let (mut shape, mut places) = (Vec::new(), Vec::new());
    let mut varying = 0;
    for text in all {
        if !cut(text, &mut shape, &mut places) {
            return false;
        }
        varying += places.len();
        let next = known.len();
        let code = match known.get(&shape) {
            Some(&code) => code,
            None => {
                if next * 2 > all.len() {
                    return false;
                }
                known.insert(shape.clone(), next as u64);
                groups.push(Vec::new());
                next as u64
            }
        };
        codes.push(code);
        groups[code as usize].extend(&places);
    }
    if varying == 0 {
        return false;
    }
    let mut shapes: Vec<(Vec<u8>, u64)> = known.into_iter().collect();
    shapes.sort_unstable_by_key(|shape| shape.1);
    let shapes: Vec<&[u8]> = shapes.iter().map(|shape| shape.0.as_slice()).collect();
    out.byte(TEMPLATE);
    out.number(shapes.len() as u64);
    let lens: Vec<u64> = shapes.iter().map(|shape| shape.len() as u64).collect();
    out.blob(shapes.concat());
    numbers(out, &lens, None);
    numbers(out, &codes, None);
    let mut shared = Vec::new();
    for (group, shape) in groups.iter().zip(&shapes) {
        let width = memchr::memchr_iter(PLACE, shape).count();
        if width == 0 {
            continue;
        }
        if group.len() / width < OWN_PLACES {
            shared.extend(group);
            continue;
        }
        for place in 0..width {
            let column: Vec<&[u8]> = group[place..].iter().step_by(width).copied().collect();
            nested(out, &column, depth + 1);
        }
    }
    nested(out, &shared, depth + 1);
    true
}

/// `count` texts that [`texts`] stored.
pub(crate) fn read_texts(input: &mut Source<'_>, count: usize) -> io::Result<Texts> {
    read_nested(input, count, 0)
}

fn read_nested(input: &mut Source<'_>, count: usize, depth: u8) -> io::Result<Texts> {
    if depth > DEPTH {
        return Err(damaged());
    }
    let form = input.byte()?;
    if form == DICTIONARY {
        let size = usize::try_from(input.number()?).map_err(|_| damaged())?;
        if size > count {
            return Err(damaged());
        }
        let distinct = flat(read_nested(input, size, depth + 1)?)?;
        let codes = read_codes(input, count, size)?;
        return Ok(Texts {
            distinct,
            codes: Some(codes),
        });
    }
    let mut out = Flat::default();
    input.charge(count.checked_mul(4).ok_or_else(damaged)?)?;
    out.ends.reserve_exact(count);
    match form {
        PLAIN => {
            let bytes = input.blob()?;
            input.charge(bytes.len())?;
            if bytes.len() > MAX_DECODED {
                return Err(damaged());
            }
            let mut end = 0_u64;
            for len in read_numbers(input, count, None)? {
                end = end.checked_add(len).ok_or_else(damaged)?;
                if end > bytes.len() as u64 {
                    return Err(damaged());
                }
                out.ends.push(end as u32);
            }
            if end != bytes.len() as u64 {
                return Err(damaged());
            }
            out.bytes = bytes.to_vec();
        }
        HEX => {
            const PAIRS: [[u8; 2]; 256] = {
                let digits = b"0123456789abcdef";
                let mut pairs = [[0; 2]; 256];
                let mut byte = 0;
                while byte < 256 {
                    pairs[byte] = [digits[byte >> 4], digits[byte & 15]];
                    byte += 1;
                }
                pairs
            };
            let width = usize::try_from(input.number()?).map_err(|_| damaged())?;
            let bytes = input.blob()?;
            if width == 0 || Some(bytes.len()) != count.checked_mul(width) {
                return Err(damaged());
            }
            input.charge(bytes.len() * 2)?;
            if bytes.len() * 2 > MAX_DECODED {
                return Err(damaged());
            }
            out.bytes.resize(bytes.len() * 2, 0);
            for (pair, &byte) in out.bytes.chunks_exact_mut(2).zip(bytes) {
                pair.copy_from_slice(&PAIRS[usize::from(byte)]);
            }
            out.ends
                .extend((1..=count).map(|at| (at * width * 2) as u32));
        }
        DECIMAL | DIGITS => {
            let lens = if form == DIGITS {
                Some(read_numbers(input, count, None)?)
            } else {
                None
            };
            let all = read_numbers(input, count, None)?;
            input.charge(count.checked_mul(20).ok_or_else(damaged)?)?;
            for (at, number) in all.into_iter().enumerate() {
                let mut digits = [b'0'; 20];
                let (mut start, mut rest) = (20, number);
                while rest > 0 || start == 20 {
                    start -= 1;
                    digits[start] = b'0' + (rest % 10) as u8;
                    rest /= 10;
                }
                if let Some(lens) = &lens {
                    let from = 20_u64.checked_sub(lens[at]).ok_or_else(damaged)? as usize;
                    if from > start {
                        return Err(damaged());
                    }
                    start = from;
                }
                out.push(&digits[start..])?;
            }
        }
        TEMPLATE => read_template(input, count, depth, &mut out)?,
        _ => return Err(damaged()),
    }
    Ok(Texts {
        distinct: out,
        codes: None,
    })
}

fn read_codes(input: &mut Source<'_>, count: usize, size: usize) -> io::Result<Vec<u32>> {
    let codes = read_numbers(input, count, None)?;
    codes
        .into_iter()
        .map(|code| {
            (code < size as u64)
                .then_some(code as u32)
                .ok_or_else(damaged)
        })
        .collect()
}

fn read_template(
    input: &mut Source<'_>,
    count: usize,
    depth: u8,
    out: &mut Flat,
) -> io::Result<()> {
    let size = usize::try_from(input.number()?).map_err(|_| damaged())?;
    if size > count {
        return Err(damaged());
    }
    let bytes = input.blob()?;
    let mut shapes = Vec::with_capacity(size);
    let mut start = 0_usize;
    for len in read_numbers(input, size, None)? {
        let end = usize::try_from(len)
            .ok()
            .and_then(|len| len.checked_add(start));
        let end = end.ok_or_else(damaged)?;
        shapes.push(bytes.get(start..end).ok_or_else(damaged)?);
        start = end;
    }
    if start != bytes.len() {
        return Err(damaged());
    }
    let codes = read_codes(input, count, size)?;
    let mut uses = vec![0_usize; size];
    for &code in &codes {
        uses[code as usize] += 1;
    }
    let mut columns = Vec::with_capacity(size);
    let mut shared_len = 0_usize;
    for (shape, &uses) in shapes.iter().zip(&uses) {
        let width = memchr::memchr_iter(PLACE, shape).count();
        if width > MAX_PLACES {
            return Err(damaged());
        }
        let own = if uses < OWN_PLACES {
            shared_len += uses * width;
            Vec::new()
        } else {
            (0..width)
                .map(|_| read_nested(input, uses, depth + 1))
                .collect::<io::Result<Vec<_>>>()?
        };
        columns.push(own);
    }
    let shared = read_nested(input, shared_len, depth + 1)?;
    // Rows use up their places in order, except that shared ones are stored
    // template by template.
    let mut next_shared = vec![0_usize; size];
    let mut at = 0;
    for (template, &uses) in uses.iter().enumerate() {
        next_shared[template] = at;
        if uses < OWN_PLACES {
            at += uses * memchr::memchr_iter(PLACE, shapes[template]).count();
        }
    }
    let mut next = vec![0_usize; size];
    for code in codes {
        let code = code as usize;
        let row = next[code];
        next[code] += 1;
        for (place, text) in shapes[code].split(|&b| b == PLACE).enumerate() {
            if let Some(place) = place.checked_sub(1) {
                let text = if let Some(column) = columns[code].get(place) {
                    column.get(row)
                } else {
                    let at = next_shared[code];
                    next_shared[code] += 1;
                    shared.get(at)
                };
                if out.bytes.len() + text.len() > MAX_DECODED {
                    return Err(damaged());
                }
                out.bytes.extend(text);
            }
            if out.bytes.len() + text.len() > MAX_DECODED {
                return Err(damaged());
            }
            out.bytes.extend(text);
        }
        out.end()?;
    }
    Ok(())
}

/// The texts of a dictionary that is stored with a dictionary itself.
fn flat(texts: Texts) -> io::Result<Flat> {
    if texts.codes.is_none() {
        return Ok(texts.distinct);
    }
    let mut out = Flat::default();
    for row in 0..texts.len() {
        out.push(texts.get(row))?;
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    pub(super) fn round_trip(all: &[Vec<u8>]) -> usize {
        let slices: Vec<&[u8]> = all.iter().map(Vec::as_slice).collect();
        let mut out = Sink::default();
        texts(&mut out, &slices);
        let streams = out.into_streams();
        let mut input = Source::new(&streams).unwrap();
        let back = read_texts(&mut input, all.len()).unwrap();
        input.finish().unwrap();
        assert_eq!(back.len(), all.len());
        for (row, text) in all.iter().enumerate() {
            assert_eq!(back.get(row), text.as_slice(), "row {row}");
        }
        streams.iter().map(Vec::len).sum()
    }

    fn of(all: &[&str]) -> Vec<Vec<u8>> {
        all.iter().map(|text| text.as_bytes().to_vec()).collect()
    }
    fn many(text: impl Fn(u64) -> String) -> Vec<Vec<u8>> {
        (0..3_000)
            .map(|n| text(crate::bloom::splitmix64(n)).into_bytes())
            .collect()
    }

    #[test]
    fn texts_round_trip_in_every_form() {
        round_trip(&[]);
        round_trip(&of(&[""]));
        round_trip(&of(&["", "", "a"]));
        round_trip(&of(&["0", "00", "007", "18446744073709551615", "9"]));
        round_trip(&of(&["9999999999999999999", "0", "10"]));
        round_trip(&of(&["abcd", "ABCD", "ab", "\0", "a\0b1", "é1", "1é"]));
        assert!(round_trip(&many(|n| format!("{n:016x}"))) < 3_000 * 8 + 99);
        assert!(round_trip(&many(|n| (n % 1_000).to_string())) < 3_000 * 2);
        assert!(round_trip(&many(|n| format!("{:06}", n % 1_000))) < 3_000 * 2);
        assert!(round_trip(&many(|n| ["red", "green"][n as usize % 2].into())) < 3_100);
        let uuid = |n: u64| {
            let m = crate::bloom::splitmix64(n);
            let (a, b, c) = (n >> 32, n >> 16 & 0xffff, n & 0xffff);
            let (d, e) = (m >> 48, m & 0xffff_ffff_ffff);
            format!("{a:08x}-{b:04x}-{c:04x}-{d:04x}-{e:012x}")
        };
        assert!(round_trip(&many(uuid)) < 3_000 * 17);
        round_trip(&many(|n| match n % 7 {
            0 => format!("user {} logged in from 10.0.{}.{}", n % 99, n % 256, n % 13),
            1 => format!("took {:.6}s [{}]", n as f64 / 1e19, n % 5),
            2 => "nothing here".into(),
            3 => format!("only{n}"),
            4 => format!("{n}"),
            5 => format!("a\u{0}b{n}"),
            _ => format!("{:?}", vec![n % 10; (n % 60) as usize]),
        }));
        round_trip(&many(|n| {
            format!("t{} place {} of {}", n % 400, n % 8, n % 1_000)
        }));
    }

    /// Damage that a checksum missed gives an error or other texts, within
    /// the memory budget and without a panic.
    #[test]
    fn damaged_texts_do_not_panic() {
        let all = many(|n| format!("job {} of {:08x} in {}ms", n % 50, n as u32, n % 977));
        let slices: Vec<&[u8]> = all[..300].iter().map(Vec::as_slice).collect();
        let mut out = Sink::default();
        texts(&mut out, &slices);
        let streams = out.into_streams();
        for stream in 0..streams.len() {
            for at in 0..streams[stream].len().min(400) {
                for change in [1, 0x80, 0xff] {
                    let mut streams = streams.clone();
                    streams[stream][at] ^= change;
                    let mut input = Source::new(&streams).unwrap();
                    let _ = read_texts(&mut input, slices.len());
                }
            }
        }
    }
}
