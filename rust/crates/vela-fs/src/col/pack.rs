//! Numbers of one column. Every length and count is checked against what is
//! left of the input before anything is allocated for it.

use super::damaged;
use std::io;

pub(crate) fn put(out: &mut Vec<u8>, mut number: u64) {
    while number >= 128 {
        out.push(number as u8 | 128);
        number >>= 7;
    }
    out.push(number as u8);
}

pub(crate) const fn zigzag(number: i64) -> u64 {
    ((number << 1) ^ (number >> 63)) as u64
}
pub(crate) const fn unzigzag(number: u64) -> i64 {
    (number >> 1).cast_signed() ^ -(number & 1).cast_signed()
}

/// The streams of an encoded column: small ones share the first, so that only
/// streams that are worth it are compressed on their own.
#[derive(Default)]
pub(crate) struct Sink {
    pub(crate) main: Vec<u8>,
    pub(crate) parts: Vec<Vec<u8>>,
}

/// A stream of at least this size is stored on its own.
const OWN_STREAM: usize = 768;

impl Sink {
    pub(crate) fn byte(&mut self, byte: u8) {
        self.main.push(byte);
    }
    pub(crate) fn number(&mut self, number: u64) {
        put(&mut self.main, number);
    }
    pub(crate) fn blob(&mut self, bytes: Vec<u8>) {
        if bytes.len() >= OWN_STREAM {
            self.byte(1);
            self.parts.push(bytes);
        } else {
            self.byte(0);
            self.number(bytes.len() as u64);
            self.main.extend(bytes);
        }
    }
    pub(crate) fn into_streams(self) -> Vec<Vec<u8>> {
        let mut streams = vec![self.main];
        streams.extend(self.parts);
        streams
    }
}

/// Reads what a [`Sink`] wrote.
pub(crate) struct Source<'a> {
    main: &'a [u8],
    parts: std::slice::Iter<'a, Vec<u8>>,
    /// Bytes that decoding may still allocate.
    budget: usize,
}

impl<'a> Source<'a> {
    pub(crate) fn new(streams: &'a [Vec<u8>]) -> io::Result<Self> {
        let (main, parts) = streams.split_first().ok_or_else(damaged)?;
        Ok(Self {
            main,
            parts: parts.iter(),
            budget: super::MAX_DECODED * 4,
        })
    }
    /// Account for memory before it is allocated.
    pub(crate) fn charge(&mut self, bytes: usize) -> io::Result<()> {
        self.budget = self.budget.checked_sub(bytes).ok_or_else(damaged)?;
        Ok(())
    }
    pub(crate) fn bytes(&mut self, len: usize) -> io::Result<&'a [u8]> {
        let (bytes, rest) = self.main.split_at_checked(len).ok_or_else(damaged)?;
        self.main = rest;
        Ok(bytes)
    }
    pub(crate) fn byte(&mut self) -> io::Result<u8> {
        Ok(self.bytes(1)?[0])
    }
    /// The shortest encoding of a number, and no other.
    pub(crate) fn number(&mut self) -> io::Result<u64> {
        let mut number = 0;
        for shift in (0..64).step_by(7) {
            let byte = self.byte()?;
            if (shift == 63 && byte > 1) || (shift > 0 && byte == 0) {
                return Err(damaged());
            }
            number |= u64::from(byte & 127) << shift;
            if byte < 128 {
                return Ok(number);
            }
        }
        Err(damaged())
    }
    /// A number of things that each take at least one byte.
    pub(crate) fn count(&mut self) -> io::Result<usize> {
        let count = self.number()?;
        if count > self.main.len() as u64 {
            return Err(damaged());
        }
        Ok(count as usize)
    }
    pub(crate) fn blob(&mut self) -> io::Result<&'a [u8]> {
        match self.byte()? {
            0 => {
                let len = usize::try_from(self.number()?).map_err(|_| damaged())?;
                self.bytes(len)
            }
            1 => self.parts.next().map(Vec::as_slice).ok_or_else(damaged),
            _ => Err(damaged()),
        }
    }
    /// Whether nothing is left.
    pub(crate) fn finish(mut self) -> io::Result<()> {
        if self.main.is_empty() && self.parts.next().is_none() {
            Ok(())
        } else {
            Err(damaged())
        }
    }
}

// Each number less the one before it, or less that of the base column.
const DELTA: u8 = 1;
const BASED: u8 = 2;
/// Bytes of equal weight together instead of `width` bits for each number.
const PLANES: u8 = 4;

/// An estimate of the bits that an entropy coder needs for `bytes`.
fn entropy_bits(bytes: impl Iterator<Item = u8>) -> f64 {
    let mut counts = [0_u32; 256];
    let mut total = 0_u32;
    for byte in bytes {
        counts[usize::from(byte)] += 1;
        total += 1;
    }
    let all = f64::from(total);
    let bits: f64 = counts
        .iter()
        .filter(|&&n| n > 0)
        .map(|&n| f64::from(n) * (all / f64::from(n)).log2())
        .sum();
    // The table of symbols.
    bits + counts.iter().filter(|&&n| n > 0).count() as f64 * 4.0
}

struct Trial {
    flags: u8,
    least: u64,
    width: u32,
    cost: f64,
    numbers: Vec<u64>,
}

impl Trial {
    fn new(flags: u8, numbers: Vec<u64>) -> Self {
        let least = numbers.iter().copied().min().unwrap_or(0);
        let most = numbers.iter().copied().max().unwrap_or(0);
        let width = 64 - (most - least).leading_zeros();
        let packed = f64::from(width) * numbers.len() as f64;
        let planes: f64 = (0..width.div_ceil(8))
            .map(|plane| entropy_bits(numbers.iter().map(|n| ((n - least) >> (8 * plane)) as u8)))
            .sum();
        let (flags, cost) = if width > 0 && planes < packed * 0.98 {
            (flags | PLANES, planes)
        } else {
            (flags, packed)
        };
        Self {
            flags,
            least,
            width,
            cost,
            numbers,
        }
    }
}

/// Store `numbers`. The reader has to know how many there are, and `base`.
pub(crate) fn numbers(out: &mut Sink, numbers: &[u64], base: Option<&[u64]>) {
    let mut best = Trial::new(0, numbers.to_vec());
    let mut offer = |trial: Trial| {
        if trial.cost < best.cost {
            best = trial;
        }
    };
    if numbers.len() > 1 {
        let mut last = 0_u64;
        let mut deltas: Vec<u64> = numbers
            .iter()
            .map(|&n| {
                zigzag(
                    n.wrapping_sub(std::mem::replace(&mut last, n))
                        .cast_signed(),
                )
            })
            .collect();
        // The first one is stored apart, as it would widen all others.
        deltas[0] = deltas[1];
        offer(Trial::new(DELTA, deltas));
    }
    if let Some(base) = base {
        let less = |(&n, &b): (&u64, &u64)| zigzag(n.wrapping_sub(b).cast_signed());
        offer(Trial::new(
            BASED,
            numbers.iter().zip(base).map(less).collect(),
        ));
    }
    out.byte(best.flags);
    if best.flags & DELTA != 0 {
        out.number(numbers[0]);
    }
    out.number(best.least);
    out.byte(best.width as u8);
    if best.width > 0 {
        let all = best.numbers.iter().map(|n| n - best.least);
        if best.flags & PLANES == 0 {
            out.blob(pack_bits(all, numbers.len(), best.width));
        } else {
            for plane in 0..best.width.div_ceil(8) {
                out.blob(all.clone().map(|n| (n >> (8 * plane)) as u8).collect());
            }
        }
    }
}

fn pack_bits(numbers: impl Iterator<Item = u64>, count: usize, width: u32) -> Vec<u8> {
    let mut out = Vec::with_capacity((count * width as usize).div_ceil(8) + 8);
    let (mut bits, mut used) = (0_u128, 0);
    for number in numbers {
        bits |= u128::from(number) << used;
        used += width;
        while used >= 8 {
            out.push(bits as u8);
            bits >>= 8;
            used -= 8;
        }
    }
    if used > 0 {
        out.push(bits as u8);
    }
    out
}

/// `count` numbers that [`numbers`] stored.
pub(crate) fn read_numbers(
    input: &mut Source<'_>,
    count: usize,
    base: Option<&[u64]>,
) -> io::Result<Vec<u64>> {
    let flags = input.byte()?;
    let transform = flags & !PLANES;
    if transform > BASED || (transform == DELTA && count == 0) {
        return Err(damaged());
    }
    let first = if transform == DELTA {
        input.number()?
    } else {
        0
    };
    let least = input.number()?;
    let width = u32::from(input.byte()?);
    if width > 64 {
        return Err(damaged());
    }
    input.charge(count.checked_mul(8).ok_or_else(damaged)?)?;
    let mut all = if width == 0 {
        vec![least; count]
    } else if flags & PLANES == 0 {
        unpack_bits(input.blob()?, count, width, least)?
    } else {
        let mut all = vec![0_u64; count];
        for plane in 0..width.div_ceil(8) {
            let bytes = input.blob()?;
            if bytes.len() != count {
                return Err(damaged());
            }
            for (number, &byte) in all.iter_mut().zip(bytes) {
                *number |= u64::from(byte) << (8 * plane);
            }
        }
        for number in &mut all {
            *number = number.wrapping_add(least);
        }
        all
    };
    match transform {
        DELTA => {
            all[0] = first;
            for at in 1..count {
                all[at] = all[at - 1].wrapping_add(unzigzag(all[at]) as u64);
            }
        }
        BASED => {
            let base = base.filter(|b| b.len() == count).ok_or_else(damaged)?;
            for (number, base) in all.iter_mut().zip(base) {
                *number = base.wrapping_add(unzigzag(*number) as u64);
            }
        }
        _ => {}
    }
    Ok(all)
}

fn unpack_bits(bytes: &[u8], count: usize, width: u32, least: u64) -> io::Result<Vec<u64>> {
    if bytes.len() != (count * width as usize).div_ceil(8) {
        return Err(damaged());
    }
    let mask = u64::MAX >> (64 - width);
    let mut all = Vec::with_capacity(count);
    for number in 0..count {
        let bit = number * width as usize;
        let mut word = [0_u8; 16];
        let rest = &bytes[bit / 8..];
        let len = rest.len().min(16);
        word[..len].copy_from_slice(&rest[..len]);
        let value = (u128::from_le_bytes(word) >> (bit % 8)) as u64 & mask;
        all.push(value.wrapping_add(least));
    }
    Ok(all)
}

/// Yes or no for each row: nothing but the answer when it is the same for all.
pub(crate) fn bits(out: &mut Sink, bits: &[bool]) {
    if let Some(&first) = bits.first()
        && bits.iter().any(|&bit| bit != first)
    {
        out.byte(2);
        out.blob(pack_bits(
            bits.iter().map(|&bit| u64::from(bit)),
            bits.len(),
            1,
        ));
    } else {
        out.byte(u8::from(bits.first() == Some(&true)));
    }
}
pub(crate) fn read_bits(input: &mut Source<'_>, count: usize) -> io::Result<Vec<bool>> {
    input.charge(count)?;
    Ok(match input.byte()? {
        0 => vec![false; count],
        1 => vec![true; count],
        2 => {
            let bytes = input.blob()?;
            if bytes.len() != count.div_ceil(8) {
                return Err(damaged());
            }
            (0..count)
                .map(|at| bytes[at / 8] >> (at % 8) & 1 == 1)
                .collect()
        }
        _ => return Err(damaged()),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn round_trip(all: &[u64], base: Option<&[u64]>) -> usize {
        let mut out = Sink::default();
        numbers(&mut out, all, base);
        let streams = out.into_streams();
        let mut input = Source::new(&streams).unwrap();
        assert_eq!(read_numbers(&mut input, all.len(), base).unwrap(), all);
        input.finish().unwrap();
        // Planes pay off only once they are compressed.
        let stored = |stream: &Vec<u8>| zstd::bulk::compress(stream, 3).unwrap().len();
        streams.iter().map(stored).sum()
    }

    #[test]
    fn numbers_round_trip() {
        let mut state = 7_u64;
        let mut random = || {
            state = crate::bloom::splitmix64(state);
            state
        };
        for count in [0, 1, 2, 3, 100, 5_000] {
            for width in 0..=64 {
                let mask = u64::MAX.checked_shr(64 - width).unwrap_or(0);
                let all: Vec<u64> = (0..count).map(|_| random() & mask).collect();
                round_trip(&all, None);
                let near: Vec<u64> = all.iter().map(|n| n.wrapping_add(random() % 16)).collect();
                let size = round_trip(&near, Some(&all));
                assert!(count < 5_000 || size < count * 3 / 4, "{width}: {size}");
            }
        }
        round_trip(&[u64::MAX, 0, u64::MAX, 1 << 63], None);
        let steps: Vec<u64> = (0..5_000).map(|n| (1 << 60) + n * 1_000).collect();
        assert!(round_trip(&steps, None) < 32);
    }

    #[test]
    fn only_the_shortest_number_is_read() {
        for bytes in [&[0x80, 0][..], &[0xff; 10], &[0x80], &[]] {
            let streams = [bytes.to_vec()];
            assert!(Source::new(&streams).unwrap().number().is_err());
        }
        for number in [0, 127, 128, u64::MAX] {
            let mut bytes = Vec::new();
            put(&mut bytes, number);
            let streams = [bytes];
            assert_eq!(Source::new(&streams).unwrap().number().unwrap(), number);
        }
    }

    #[test]
    fn bits_round_trip() {
        for all in [
            vec![],
            vec![true; 9],
            vec![false; 9],
            vec![true, false, true],
        ] {
            let mut out = Sink::default();
            bits(&mut out, &all);
            let streams = out.into_streams();
            let mut input = Source::new(&streams).unwrap();
            assert_eq!(read_bits(&mut input, all.len()).unwrap(), all);
            input.finish().unwrap();
        }
    }
}
