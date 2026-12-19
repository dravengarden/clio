//! Each chunk has one identity, numeric type and histogram schema. Integers
//! use modular arithmetic so even transitions between signed extremes invert.
pub(super) mod binary;
pub(super) mod clb3;
use super::{BTreeMap, BTreeSet, Deserialize, Hash, Record, Sample, Serialize, hash, invalid, io};
use std::sync::Arc;
use vela_core::raw::{SampleValue as V, Series};

pub(super) fn put(mut n: u64, out: &mut Vec<u8>) {
    while n >= 128 {
        out.push(n as u8 | 128);
        n >>= 7;
    }
    out.push(n as u8);
}
#[inline]
pub(super) fn get(bytes: &mut &[u8]) -> io::Result<u64> {
    if let [b @ 0..128, rest @ ..] = *bytes {
        *bytes = rest;
        return Ok(u64::from(*b));
    }
    get_long(bytes)
}
fn get_long(bytes: &mut &[u8]) -> io::Result<u64> {
    let mut n = 0;
    for shift in (0..64).step_by(7) {
        let (&b, rest) = bytes.split_first().ok_or_else(invalid)?;
        *bytes = rest;
        if shift == 63 && b > 1 {
            return Err(invalid());
        }
        n |= u64::from(b & 127) << shift;
        if b < 128 {
            if shift != 0 && b == 0 {
                return Err(invalid());
            }
            return Ok(n);
        }
    }
    Err(invalid())
}
pub(super) fn zig(x: i64) -> u64 {
    ((x << 1) ^ (x >> 63)).cast_unsigned()
}
pub(super) fn unzig(x: u64) -> i64 {
    (x >> 1).cast_signed() ^ -(x & 1).cast_signed()
}

#[derive(Serialize, Deserialize, Debug)]
enum Values {
    Constant(V),
    Integer(Vec<u8>),
    Decimal(u32, Vec<u8>),
    Xor(Vec<u8>),
    Histograms(Vec<V>),
}
fn encode(rows: &[&Record]) -> Values {
    let first = &rows[0].sample.value;
    if matches!(first, V::Int(_) | V::Double(_) | V::Stale)
        && rows.iter().all(|r| r.sample.value == *first)
    {
        return Values::Constant(first.clone());
    }
    let mut bytes = vec![];
    match first {
        V::Int(_) => {
            let (mut prev, mut delta) = (0i64, 0i64);
            for r in rows {
                let V::Int(i) = r.sample.value else {
                    unreachable!()
                };
                let d = i.wrapping_sub(prev);
                put(zig(d.wrapping_sub(delta)), &mut bytes);
                prev = i;
                delta = d;
            }
            Values::Integer(bytes)
        }
        V::Double(_) => {
            let mut prev = 0;
            for r in rows {
                let V::Double(bits) = r.sample.value else {
                    unreachable!()
                };
                put(bits ^ prev, &mut bytes);
                prev = bits;
            }
            for scale in [1, 10, 100, 1000, 10_000, 100_000, 1_000_000] {
                let mut decimal = vec![];
                let mut p = 0;
                let factor = f64::from(scale);
                let exact = rows.iter().all(|r| {
                    let V::Double(bits) = r.sample.value else {
                        unreachable!()
                    };
                    let n = (f64::from_bits(bits) * factor).round() as i64;
                    if (n as f64 / factor).to_bits() != bits {
                        return false;
                    }
                    put(zig(n.wrapping_sub(p)), &mut decimal);
                    p = n;
                    true
                });
                if exact && decimal.len() < bytes.len() {
                    return Values::Decimal(scale, decimal);
                }
            }
            Values::Xor(bytes)
        }
        _ => Values::Histograms(rows.iter().map(|r| r.sample.value.clone()).collect()),
    }
}
impl Values {
    fn decode(self, n: usize) -> io::Result<Vec<V>> {
        let (mut x, mut delta) = (0i64, 0i64);
        let mut out = vec![];
        match self {
            Self::Constant(v) => return Ok(vec![v; n]),
            Self::Histograms(v) => return Ok(v),
            Self::Integer(ref b) | Self::Decimal(_, ref b) | Self::Xor(ref b) => {
                let mut bytes = b.as_slice();
                for _ in 0..n {
                    let d = get(&mut bytes)?;
                    out.push(match self {
                        Self::Integer(_) => {
                            delta = delta.wrapping_add(unzig(d));
                            x = x.wrapping_add(delta);
                            V::Int(x)
                        }
                        Self::Decimal(scale, _) if scale > 0 => {
                            x = x.wrapping_add(unzig(d));
                            V::Double((x as f64 / f64::from(scale)).to_bits())
                        }
                        Self::Xor(_) => {
                            x ^= d.cast_signed();
                            V::Double(x.cast_unsigned())
                        }
                        _ => return Err(invalid()),
                    });
                }
                if !bytes.is_empty() {
                    return Err(invalid());
                }
            }
        }
        Ok(out)
    }
}
pub(super) fn compatible(a: &V, b: &V) -> bool {
    match (a, b) {
        (V::Explicit(x), V::Explicit(y)) => x
            .bounds
            .iter()
            .map(|v| v.to_bits())
            .eq(y.bounds.iter().map(|v| v.to_bits())),
        (V::Exponential(x), V::Exponential(y)) => {
            x.scale == y.scale && x.zero_threshold.to_bits() == y.zero_threshold.to_bits()
        }
        _ => std::mem::discriminant(a) == std::mem::discriminant(b),
    }
}
#[derive(Serialize, Deserialize)]
struct Chunk {
    series: Arc<Series>,
    // sequence, start, event, receive, explicit timestamp, flags
    times: Vec<(u64, u64, u64, u64, bool, u32)>,
    values: Values,
}

pub(super) fn labels(s: &Series) -> io::Result<BTreeSet<Hash>> {
    let mut labels = BTreeSet::new();
    for (ns, map) in [
        ("resource", s.resource.as_ref()),
        ("scope", &s.scope_labels),
        ("point", &s.labels),
    ] {
        for pair in map {
            labels.insert(hash(&serde_json::to_vec(&(ns, pair))?));
        }
    }
    for (name, value) in [
        ("service", s.service.as_ref()),
        ("name", &s.name),
        ("unit", &s.unit),
        ("scope", &s.scope),
        ("version", &s.scope_version),
        ("scope_schema", &s.scope_schema),
        ("resource_schema", &s.resource_schema),
    ] {
        if !value.is_empty() {
            labels.insert(hash(&serde_json::to_vec(&(name, value))?));
        }
    }
    Ok(labels)
}
// Sorted label hashes followed by delta-varint chunk ordinals.
fn postings(chunks: &[Chunk]) -> io::Result<Vec<u8>> {
    let mut lists = BTreeMap::<Hash, Vec<u64>>::new();
    for (i, c) in chunks.iter().enumerate() {
        for key in labels(&c.series)? {
            lists.entry(key).or_default().push(i as u64);
        }
    }
    let mut out = vec![];
    for (key, list) in lists {
        out.extend(key);
        put(list.len() as u64, &mut out);
        let mut prev = 0;
        for i in list {
            put(i - prev, &mut out);
            prev = i;
        }
    }
    Ok(out)
}
#[cfg(test)]
pub(super) fn block(rows: &[Record]) -> io::Result<Vec<u8>> {
    let mut groups = BTreeMap::<Vec<u8>, Vec<&Record>>::new();
    for r in rows {
        groups
            .entry(serde_json::to_vec(&r.sample.series)?)
            .or_default()
            .push(r);
    }
    let mut chunks = vec![];
    for mut group in groups.into_values() {
        group.sort_unstable_by_key(|r| r.key());
        for run in group.chunk_by(|a, b| compatible(&a.sample.value, &b.sample.value)) {
            for part in run.chunks(256) {
                let times = part
                    .iter()
                    .map(|r| {
                        let s = &r.sample;
                        (
                            r.sequence,
                            s.start_ns,
                            s.event_ns,
                            s.received_ns,
                            s.explicit_time,
                            s.flags,
                        )
                    })
                    .collect();
                chunks.push(Chunk {
                    series: part[0].sample.series.clone(),
                    times,
                    values: encode(part),
                });
            }
        }
    }
    let index = postings(&chunks)?;
    let mut data = (index.len() as u64).to_le_bytes().to_vec();
    data.extend(index);
    serde_json::to_writer(&mut data, &chunks)?;
    Ok(data)
}
pub(super) fn unpack(data: &[u8]) -> io::Result<Vec<Record>> {
    let len = u64::from_le_bytes(
        data.get(..8)
            .ok_or_else(invalid)?
            .try_into()
            .map_err(|_| invalid())?,
    );
    let (index, body) = data[8..]
        .split_at_checked(usize::try_from(len).map_err(|_| invalid())?)
        .ok_or_else(invalid)?;
    let chunks: Vec<Chunk> = serde_json::from_slice(body)?;
    if postings(&chunks)? != index {
        return Err(invalid());
    }
    let mut out = vec![];
    for c in chunks {
        if c.times.is_empty() || c.times.len() > 256 {
            return Err(invalid());
        }
        let values = c.values.decode(c.times.len())?;
        if values.len() != c.times.len() {
            return Err(invalid());
        }
        for ((sequence, start_ns, event_ns, received_ns, explicit_time, flags), value) in
            c.times.into_iter().zip(values)
        {
            out.push(Record {
                sequence,
                sample: Sample {
                    series: c.series.clone(),
                    start_ns,
                    event_ns,
                    received_ns,
                    explicit_time,
                    flags,
                    value,
                },
            });
        }
    }
    Ok(out)
}
