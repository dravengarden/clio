//! CLB2 columns. Predictors reset at chunk boundaries.
use super::{Record, Sample, V, Values, compatible, encode, get, invalid, io, put, unzig, zig};
use vela_compute::metric::{Distributions, Reading, Starts};
use vela_core::{Buckets, ExpHistogram, ExplicitHistogram, raw::Kind};

fn byte(b: &mut &[u8]) -> io::Result<u8> {
    let (&v, rest) = b.split_first().ok_or_else(invalid)?;
    *b = rest;
    Ok(v)
}
fn float(b: &mut &[u8]) -> io::Result<f64> {
    let (v, rest) = b.split_first_chunk().ok_or_else(invalid)?;
    *b = rest;
    Ok(f64::from_le_bytes(*v))
}
fn optional(b: &mut &[u8]) -> io::Result<Option<f64>> {
    match byte(b)? {
        0 => Ok(None),
        1 => Ok(Some(float(b)?)),
        _ => Err(invalid()),
    }
}
fn signed(b: &mut &[u8]) -> io::Result<i32> {
    i32::try_from(unzig(get(b)?)).map_err(|_| invalid())
}
fn list<T>(
    b: &mut &[u8],
    limit: usize,
    read: fn(&mut &[u8]) -> io::Result<T>,
) -> io::Result<Vec<T>> {
    let n = get(b)?;
    if n > limit as u64 || n > b.len() as u64 {
        return Err(invalid());
    }
    // Not more than the limit.
    let mut all = Vec::with_capacity(n as usize);
    for _ in 0..n {
        all.push(read(b)?);
    }
    Ok(all)
}
fn buckets(b: &mut &[u8]) -> io::Result<Buckets> {
    Ok(Buckets {
        offset: signed(b)?,
        bucket_counts: list(b, vela_core::MAX_EXPONENTIAL_HISTOGRAM_BUCKETS * 2, get)?,
    })
}
pub(in crate::raw) fn histogram(b: &mut &[u8], kind: Kind) -> io::Result<V> {
    Ok(match kind {
        Kind::Explicit(_) => V::Explicit(Box::new(ExplicitHistogram {
            count: get(b)?,
            sum: optional(b)?,
            min: optional(b)?,
            max: optional(b)?,
            bounds: list(b, vela_core::MAX_EXPLICIT_HISTOGRAM_BOUNDS, float)?,
            bucket_counts: list(b, vela_core::MAX_EXPLICIT_HISTOGRAM_BOUNDS + 1, get)?,
        })),
        Kind::Exponential(_) => V::Exponential(Box::new(ExpHistogram {
            scale: signed(b)?,
            count: get(b)?,
            sum: float(b)?,
            min: float(b)?,
            max: float(b)?,
            zero_count: get(b)?,
            zero_threshold: float(b)?,
            positive: buckets(b)?,
            negative: buckets(b)?,
        })),
        _ => return Err(invalid()),
    })
}
fn counts(v: &[u64], out: &mut Vec<u8>) {
    put(v.len() as u64, out);
    for &n in v {
        put(n, out);
    }
}
fn payload(values: Values, out: &mut Vec<u8>) {
    match values {
        Values::Constant(v) => {
            out.push(0);
            match v {
                V::Stale => out.push(0),
                V::Int(n) => {
                    out.push(1);
                    put(zig(n), out);
                }
                V::Double(n) => {
                    out.push(2);
                    out.extend(n.to_le_bytes());
                }
                _ => unreachable!(),
            }
        }
        Values::Integer(v) => {
            out.push(1);
            out.extend(v);
        }
        Values::Decimal(scale, v) => {
            out.push(2);
            put(u64::from(scale), out);
            out.extend(v);
        }
        Values::Xor(v) => {
            out.push(3);
            out.extend(v);
        }
        Values::Histograms(v) => {
            out.push(4);
            for h in &v {
                distribution(h, out);
            }
        }
    }
}
pub(in crate::raw) fn distribution(h: &V, out: &mut Vec<u8>) {
    match h {
        V::Explicit(x) => {
            put(x.count, out);
            for f in [x.sum, x.min, x.max] {
                out.push(u8::from(f.is_some()));
                if let Some(n) = f {
                    out.extend(n.to_le_bytes());
                }
            }
            put(x.bounds.len() as u64, out);
            for f in &x.bounds {
                out.extend(f.to_le_bytes());
            }
            counts(&x.bucket_counts, out);
        }
        V::Exponential(x) => {
            put(zig(x.scale.into()), out);
            put(x.count, out);
            for f in [x.sum, x.min, x.max] {
                out.extend(f.to_le_bytes());
            }
            put(x.zero_count, out);
            out.extend(x.zero_threshold.to_le_bytes());
            for side in [&x.positive, &x.negative] {
                put(zig(side.offset.into()), out);
                counts(&side.bucket_counts, out);
            }
        }
        _ => unreachable!(),
    }
}
fn pack(items: impl Iterator<Item = u32>, width: u32, out: &mut Vec<u8>) {
    let (mut bits, mut used) = (0u64, 0);
    for x in items {
        bits |= u64::from(x) << used;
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
}
fn unpack(b: &mut &[u8], n: usize, width: u32) -> io::Result<Vec<u32>> {
    if width > 32 {
        return Err(invalid());
    }
    let (mut bits, mut used) = (0u64, 0);
    let mut out = Vec::with_capacity(n);
    for _ in 0..n {
        while used < width {
            bits |= u64::from(byte(b)?) << used;
            used += 8;
        }
        out.push((bits & ((1 << width) - 1)) as u32);
        bits >>= width;
        used -= width;
    }
    if bits != 0 {
        return Err(invalid());
    }
    Ok(out)
}
pub(in crate::raw) fn chunk(id: u64, rows: &[Record]) -> Vec<u8> {
    let mut out = vec![];
    put(id, &mut out);
    put(rows.len() as u64, &mut out);
    let columns: [fn(&Record) -> u64; 4] = [
        |r| r.sequence,
        |r| r.sample.event_ns,
        |r| r.sample.received_ns,
        |r| r.sample.start_ns,
    ];
    for value in columns {
        let mut prev = value(&rows[0]);
        put(prev, &mut out);
        let mut delta = 0;
        for r in &rows[1..] {
            let x = value(r);
            let d = x.wrapping_sub(prev);
            put(zig(d.wrapping_sub(delta).cast_signed()), &mut out);
            prev = x;
            delta = d;
        }
    }
    pack(
        rows.iter().map(|r| u32::from(r.sample.explicit_time)),
        1,
        &mut out,
    );
    let width = 32
        - rows
            .iter()
            .map(|r| r.sample.flags)
            .max()
            .unwrap()
            .leading_zeros();
    out.push(width as u8);
    pack(rows.iter().map(|r| r.sample.flags), width, &mut out);
    if matches!(rows[0].sample.value, V::Explicit(_) | V::Exponential(_)) {
        // As `Values::Histograms`, without a copy.
        out.push(4);
        for r in rows {
            distribution(&r.sample.value, &mut out);
        }
    } else {
        payload(encode(&rows.iter().collect::<Vec<_>>()), &mut out);
    }
    out
}
fn column(b: &mut &[u8], n: usize, out: &mut Vec<u64>) -> io::Result<()> {
    let mut x = get(b)?;
    let mut d = 0u64;
    out.clear();
    out.reserve_exact(n);
    out.push(x);
    for _ in 1..n {
        d = d.wrapping_add(unzig(get(b)?).cast_unsigned());
        x = x.wrapping_add(d);
        out.push(x);
    }
    Ok(())
}
/// The first two columns of a chunk, which order its records.
#[derive(Default)]
pub(in crate::raw) struct Keys {
    pub sequence: Vec<u64>,
    pub event: Vec<u64>,
}
/// Read the keys. One of [`records`], [`numbers`] and [`skip`] reads the rest.
pub(in crate::raw) fn keys(b: &mut &[u8], remaining: u64, keys: &mut Keys) -> io::Result<()> {
    let n = usize::try_from(get(b)?).map_err(|_| invalid())?;
    if n == 0 || n as u64 > remaining || n > b.len() / 4 {
        return Err(invalid());
    }
    column(b, n, &mut keys.sequence)?;
    column(b, n, &mut keys.event)
}
fn skip_bytes(b: &mut &[u8], n: usize) -> io::Result<()> {
    *b = b.get(n..).ok_or_else(invalid)?;
    Ok(())
}
fn skip_numbers(b: &mut &[u8], mut n: usize) -> io::Result<()> {
    // Each number ends at a byte below 128.
    while let Some((bytes, rest)) = b.split_first_chunk::<32>() {
        let ends = usize::from(bytes.iter().map(|x| *x >> 7 ^ 1).sum::<u8>());
        // What follows the last number is not to be passed over.
        if ends >= n {
            break;
        }
        n -= ends;
        *b = rest;
    }
    for _ in 0..n {
        get(b)?;
    }
    Ok(())
}
fn skip_list(b: &mut &[u8]) -> io::Result<()> {
    let n = usize::try_from(get(b)?).map_err(|_| invalid())?;
    skip_numbers(b, n)
}
/// Pass over what follows `n` keys without looking at the values. The digest
/// of the group covers them.
pub(in crate::raw) fn skip(b: &mut &[u8], n: usize, exponential: bool) -> io::Result<()> {
    skip_numbers(b, 2 * n)?;
    skip_bytes(b, n.div_ceil(8))?;
    let width = byte(b)?;
    skip_bytes(b, (n * usize::from(width)).div_ceil(8))?;
    match byte(b)? {
        0 => match byte(b)? {
            0 => Ok(()),
            1 => skip_numbers(b, 1),
            2 => skip_bytes(b, 8),
            _ => Err(invalid()),
        },
        1 | 3 => skip_numbers(b, n),
        2 => skip_numbers(b, 1 + n),
        4 => {
            for _ in 0..n {
                if exponential {
                    skip_numbers(b, 2)?;
                    skip_bytes(b, 24)?;
                    get(b)?;
                    skip_bytes(b, 8)?;
                    for _ in 0..2 {
                        get(b)?;
                        skip_list(b)?;
                    }
                } else {
                    get(b)?;
                    for _ in 0..3 {
                        optional(b)?;
                    }
                    let bounds = usize::try_from(get(b)?).map_err(|_| invalid())?;
                    skip_bytes(b, bounds.checked_mul(8).ok_or_else(invalid)?)?;
                    skip_list(b)?;
                }
            }
            Ok(())
        }
        _ => Err(invalid()),
    }
}
/// A column of `n` starts, of which `range` is wanted.
fn starts(b: &mut &[u8], n: usize, range: &std::ops::Range<usize>) -> io::Result<Starts> {
    let mut rest = *b;
    let first = get(&mut rest)?;
    if let Some((steps, rest)) = rest.split_at_checked(n - 1)
        && steps.iter().all(|d| *d == 0)
    {
        *b = rest;
        return Ok(Starts::Same(first));
    }
    let mut all = vec![];
    column(b, n, &mut all)?;
    all.truncate(range.end);
    all.drain(..range.start);
    Ok(Starts::Each(all))
}
/// Read what follows the keys of numbers, of which `range` is wanted.
pub(in crate::raw) fn numbers(
    b: &mut &[u8],
    n: usize,
    range: std::ops::Range<usize>,
) -> io::Result<(Starts, Vec<Reading>)> {
    skip_numbers(b, n)?;
    let start = starts(b, n, &range)?;
    skip_bytes(b, n.div_ceil(8))?;
    let width = byte(b)?;
    let flags = if width == 0 {
        vec![]
    } else {
        unpack(b, n, width.into())?
    };
    let stale = |i: usize| {
        flags
            .get(i)
            .is_some_and(|f| f & vela_core::raw::FLAG_NO_RECORDED_VALUE != 0)
    };
    let tag = byte(b)?;
    let mut values = Vec::with_capacity(range.len());
    if tag == 0 {
        let value = match byte(b)? {
            0 => Reading::Stale,
            1 => Reading::Int(unzig(get(b)?)),
            2 => Reading::Double(float(b)?.to_bits()),
            _ => return Err(invalid()),
        };
        if (0..n).any(|i| stale(i) != (value == Reading::Stale)) {
            return Err(invalid());
        }
        values.resize(range.len(), value);
    } else {
        // A marker would have no value here.
        if (0..flags.len()).any(stale) {
            return Err(invalid());
        }
        let factor = if tag == 2 { factor(b)? } else { 1. };
        let (mut x, mut delta) = (0i64, 0i64);
        for i in 0..n {
            let value = match tag {
                1 => {
                    delta = delta.wrapping_add(unzig(get(b)?));
                    x = x.wrapping_add(delta);
                    Reading::Int(x)
                }
                2 => {
                    x = x.wrapping_add(unzig(get(b)?));
                    Reading::Double((x as f64 / factor).to_bits())
                }
                3 => {
                    x ^= get(b)?.cast_signed();
                    Reading::Double(x.cast_unsigned())
                }
                _ => return Err(invalid()),
            };
            if range.contains(&i) {
                values.push(value);
            }
        }
    }
    Ok((start, values))
}
/// Read what follows the keys of explicit histograms, of which `range` is
/// wanted, into `out`. Returns false if they need records of their own: if one
/// is a marker or has other bounds, and if one is not valid.
pub(in crate::raw) fn distributions(
    b: &mut &[u8],
    event: &[u64],
    range: std::ops::Range<usize>,
    series: &super::Arc<super::Series>,
    out: &mut Option<Distributions>,
) -> io::Result<bool> {
    let n = event.len();
    skip_numbers(b, n)?;
    let start_ns = starts(b, n, &range)?;
    skip_bytes(b, n.div_ceil(8))?;
    let width = byte(b)?;
    if width != 0
        && unpack(b, n, width.into())?
            .iter()
            .any(|f| f & vela_core::raw::FLAG_NO_RECORDED_VALUE != 0)
    {
        return Ok(false);
    }
    if byte(b)? != 4 {
        return Ok(false);
    }
    let mut first: Option<(&[u8], u64)> = None;
    for i in 0..n {
        let count = get(b)?;
        let sum = optional(b)?;
        let (min, max) = (optional(b)?, optional(b)?);
        let finite = |x: &Option<f64>| x.is_none_or(f64::is_finite);
        if ![sum, min, max].iter().all(finite) {
            return Ok(false);
        }
        let bytes = get(b)?.checked_mul(8).ok_or_else(invalid)?;
        let bounds = usize::try_from(bytes).map_err(|_| invalid())?;
        let (bounds, rest) = b.split_at_checked(bounds).ok_or_else(invalid)?;
        *b = rest;
        let width = get(b)?;
        if let Some(first) = first {
            if first != (bounds, width) {
                return Ok(false);
            }
        } else {
            first = Some((bounds, width));
            if width > b.len() as u64 {
                return Err(invalid());
            }
            // The parsed form says whether the bounds are valid.
            let h = ExplicitHistogram {
                count: 0,
                sum: None,
                min: None,
                max: None,
                bounds: bounds
                    .as_chunks()
                    .0
                    .iter()
                    .map(|x| f64::from_le_bytes(*x))
                    .collect(),
                bucket_counts: vec![0; width as usize],
            };
            if !h.is_valid() {
                return Ok(false);
            }
            let width = width as usize;
            *out = Some(Distributions::new(
                super::Arc::clone(series),
                h.bounds.into(),
                width,
                range.len(),
            ));
        }
        let out = out.as_mut().ok_or_else(invalid)?;
        let wanted = range.contains(&i);
        let mut total = 0u64;
        for _ in 0..width {
            let x = get(b)?;
            let Some(sum) = total.checked_add(x) else {
                return Ok(false);
            };
            total = sum;
            if wanted {
                out.bucket_counts.push(x);
            }
        }
        if width > 0 && total != count {
            return Ok(false);
        }
        if wanted {
            out.counts.push(count);
            out.sums.push(sum);
        }
    }
    if let Some(out) = out {
        out.at_ns.extend(&event[range]);
        out.start_ns = start_ns;
    }
    Ok(true)
}
fn factor(b: &mut &[u8]) -> io::Result<f64> {
    match get(b)? {
        s @ (1 | 10 | 100 | 1000 | 10000 | 100_000 | 1_000_000) => Ok(s as f64),
        _ => Err(invalid()),
    }
}
pub(in crate::raw) fn records(
    b: &mut &[u8],
    Keys { sequence, event }: &Keys,
    series: &super::Arc<super::Series>,
) -> io::Result<Vec<Record>> {
    let n = sequence.len();
    let (mut received, mut start) = (vec![], vec![]);
    column(b, n, &mut received)?;
    column(b, n, &mut start)?;
    let explicit = unpack(b, n, 1)?;
    let width = byte(b)?;
    let flags = unpack(b, n, width.into())?;
    let tag = byte(b)?;
    let constant = if tag == 0 {
        match byte(b)? {
            0 => V::Stale,
            1 => V::Int(unzig(get(b)?)),
            2 => V::Double(float(b)?.to_bits()),
            _ => return Err(invalid()),
        }
    } else {
        V::Stale
    };
    let factor = if tag == 2 { factor(b)? } else { 1. };
    let (mut x, mut delta) = (0i64, 0i64);
    let mut out: Vec<Record> = Vec::with_capacity(n);
    for i in 0..n {
        let value = match tag {
            0 => constant.clone(),
            1 => {
                delta = delta.wrapping_add(unzig(get(b)?));
                x = x.wrapping_add(delta);
                V::Int(x)
            }
            2 => {
                x = x.wrapping_add(unzig(get(b)?));
                V::Double((x as f64 / factor).to_bits())
            }
            3 => {
                x ^= get(b)?.cast_signed();
                V::Double(x.cast_unsigned())
            }
            4 => histogram(b, series.kind)?,
            _ => return Err(invalid()),
        };
        let sample = Sample {
            series: series.clone(),
            start_ns: start[i],
            received_ns: received[i],
            event_ns: event[i],
            explicit_time: explicit[i] != 0,
            flags: flags[i],
            value,
        };
        if !sample.valid()
            || out
                .first()
                .is_some_and(|r| !compatible(&r.sample.value, &sample.value))
        {
            return Err(invalid());
        }
        out.push(Record {
            sequence: sequence[i],
            sample,
        });
    }
    Ok(out)
}

/// Read a chunk in each of the ways, which have to agree.
#[cfg(test)]
pub(in crate::raw) fn decode_chunk(
    b: &mut &[u8],
    series: &super::Arc<super::Series>,
    remaining: u64,
) -> io::Result<Vec<Record>> {
    let mut first = Keys::default();
    keys(b, remaining, &mut first)?;
    let (n, rest) = (first.event.len(), *b);
    let rows = records(b, &first, series)?;
    let mut skipped = rest;
    skip(&mut skipped, n, matches!(series.kind, Kind::Exponential(_))).unwrap();
    assert_eq!(skipped.len(), b.len());
    if vela_compute::metric::Numbers::fit(series) {
        for range in [0..n, n / 3..n - n / 4, n..n] {
            let mut read = rest;
            let (start, values) = numbers(&mut read, n, range.clone()).unwrap();
            assert_eq!(read.len(), b.len());
            let samples = || rows[range.clone()].iter().map(|r| &r.sample);
            assert!(
                samples()
                    .enumerate()
                    .all(|(i, s)| start.at(i) == s.start_ns)
            );
            let expected = samples().map(|s| Reading::of(&s.value).unwrap());
            assert!(values.into_iter().eq(expected));
        }
    }
    if matches!(series.kind, Kind::Explicit(_)) {
        for range in [0..n, n / 3..n - n / 4] {
            let (mut read, mut found) = (rest, None);
            if distributions(&mut read, &first.event, range.clone(), series, &mut found).unwrap() {
                assert_eq!(read.len(), b.len());
                let found = found.unwrap();
                let samples = || rows[range.clone()].iter().map(|r| &r.sample);
                assert_eq!(found.len(), range.len());
                for (found, s) in found.samples().zip(samples()) {
                    let V::Explicit(mut h) = s.value.clone() else {
                        panic!("a histogram")
                    };
                    (h.min, h.max) = (None, None);
                    assert_eq!((found.event_ns, found.start_ns), (s.event_ns, s.start_ns));
                    assert_eq!(found.value, V::Explicit(h));
                }
            }
        }
    }
    Ok(rows)
}
