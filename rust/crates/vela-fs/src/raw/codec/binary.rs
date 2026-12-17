//! CLB2 columns. Predictors reset at chunk boundaries.
use super::{Record, Sample, V, Values, compatible, encode, get, invalid, io, put, unzig, zig};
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
    (0..n).map(|_| read(b)).collect()
}
fn buckets(b: &mut &[u8]) -> io::Result<Buckets> {
    Ok(Buckets {
        offset: signed(b)?,
        bucket_counts: list(b, vela_core::MAX_EXPONENTIAL_HISTOGRAM_BUCKETS * 2, get)?,
    })
}
fn histogram(b: &mut &[u8], kind: Kind) -> io::Result<V> {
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
            for h in v {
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
                        for f in x.bounds {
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
        }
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
    payload(encode(&rows.iter().collect::<Vec<_>>()), &mut out);
    out
}
fn column(b: &mut &[u8], n: usize) -> io::Result<Vec<u64>> {
    let mut x = get(b)?;
    let mut d = 0u64;
    let mut out = Vec::with_capacity(n);
    out.push(x);
    for _ in 1..n {
        d = d.wrapping_add(unzig(get(b)?).cast_unsigned());
        x = x.wrapping_add(d);
        out.push(x);
    }
    Ok(out)
}
pub(in crate::raw) fn decode_chunk(
    b: &mut &[u8],
    series: &super::Arc<super::Series>,
    remaining: u64,
) -> io::Result<Vec<Record>> {
    let n = usize::try_from(get(b)?).map_err(|_| invalid())?;
    if n == 0 || n as u64 > remaining || n > b.len() / 4 {
        return Err(invalid());
    }
    let sequence = column(b, n)?;
    let event = column(b, n)?;
    let received = column(b, n)?;
    let start = column(b, n)?;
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
    let factor = if tag == 2 {
        match get(b)? {
            s @ (1 | 10 | 100 | 1000 | 10000 | 100_000 | 1_000_000) => s as f64,
            _ => return Err(invalid()),
        }
    } else {
        1.
    };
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
