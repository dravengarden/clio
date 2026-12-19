//! CLB3 SOTA columnar metric groups: shared group-level batch table,
//! constant-flag fast paths, 2nd-order Decimal/Int `DoD`, bit-level Gorilla/Chimp XOR,
//! and compact delta-encoded explicit histograms.
use super::{Record, Sample, V, binary, compatible, get, invalid, io, put, unzig, zig};
use crate::raw::fold::Map;
use std::sync::Arc;
use vela_compute::metric::{Distributions, Reading, Starts};
use vela_core::{
    ExplicitHistogram,
    raw::{Kind, Series},
};

pub(in crate::raw) const TARGET_GROUP: usize = 256 << 10;
pub(in crate::raw) const MAX_GROUP: usize = 512 << 10;
pub(in crate::raw) const MAX_CHUNK_ROWS: usize = 4096;
const MAX_BATCHES: usize = 65_536;

const POW10: [f64; 10] = [
    1.0,
    10.0,
    100.0,
    1_000.0,
    10_000.0,
    100_000.0,
    1_000_000.0,
    10_000_000.0,
    100_000_000.0,
    1_000_000_000.0,
];
// Stay strictly inside exact IEEE-754 integer precision (< 2^52) so (n as f64) is exact.
const MAX_DECIMAL_SCALED: f64 = 4_503_599_627_370_495.0;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(in crate::raw) struct BatchEntry {
    pub seq_base: u64,
    pub received_ns: u64,
    pub common_event_ns: u64,
}

#[derive(Default)]
pub(in crate::raw) struct KeysV3 {
    pub sequence: Vec<u64>,
    pub event: Vec<u64>,
    pub received: Vec<u64>,
}

#[inline]
fn byte(b: &mut &[u8]) -> io::Result<u8> {
    let (&v, rest) = b.split_first().ok_or_else(invalid)?;
    *b = rest;
    Ok(v)
}

#[inline]
fn float(b: &mut &[u8]) -> io::Result<f64> {
    let (v, rest) = b.split_first_chunk::<8>().ok_or_else(invalid)?;
    *b = rest;
    Ok(f64::from_le_bytes(*v))
}

#[inline]
fn optional_f64(b: &mut &[u8]) -> io::Result<Option<f64>> {
    match byte(b)? {
        0 => Ok(None),
        1 => Ok(Some(float(b)?)),
        _ => Err(invalid()),
    }
}

fn skip_bytes(b: &mut &[u8], n: usize) -> io::Result<()> {
    *b = b.get(n..).ok_or_else(invalid)?;
    Ok(())
}

fn skip_numbers(b: &mut &[u8], n: usize) -> io::Result<()> {
    for _ in 0..n {
        get(b)?;
    }
    Ok(())
}

fn skip_bitpacked_checked(b: &mut &[u8], n: usize, width: u32) -> io::Result<()> {
    if width > 64 {
        return Err(invalid());
    }
    let total_bits = n.checked_mul(width as usize).ok_or_else(invalid)?;
    let byte_len = total_bits.div_ceil(8);
    let (raw, rest) = b.split_at_checked(byte_len).ok_or_else(invalid)?;
    *b = rest;
    let rem = total_bits % 8;
    if rem != 0 && (raw[byte_len - 1] >> rem) != 0 {
        return Err(invalid());
    }
    Ok(())
}

fn encode_dod_u64(vals: &[u64], out: &mut Vec<u8>) {
    let mut prev = vals[0];
    put(prev, out);
    let mut delta = 0u64;
    for &x in &vals[1..] {
        let d = x.wrapping_sub(prev);
        put(zig(d.wrapping_sub(delta).cast_signed()), out);
        prev = x;
        delta = d;
    }
}

fn decode_dod_u64(b: &mut &[u8], n: usize, out: &mut Vec<u64>) -> io::Result<()> {
    let mut x = get(b)?;
    let mut d = 0u64;
    out.clear();
    out.reserve(n);
    out.push(x);
    for _ in 1..n {
        d = d.wrapping_add(unzig(get(b)?).cast_unsigned());
        x = x.wrapping_add(d);
        out.push(x);
    }
    Ok(())
}

fn encode_dod_i64(vals: &[i64], out: &mut Vec<u8>) {
    let mut prev = vals[0];
    put(zig(prev), out);
    let mut delta = 0i64;
    for &x in &vals[1..] {
        let d = x.wrapping_sub(prev);
        put(zig(d.wrapping_sub(delta)), out);
        prev = x;
        delta = d;
    }
}

fn decode_dod_i64(b: &mut &[u8], n: usize, out: &mut Vec<i64>) -> io::Result<()> {
    let mut x = unzig(get(b)?);
    let mut d = 0i64;
    out.clear();
    out.reserve(n);
    out.push(x);
    for _ in 1..n {
        d = d.wrapping_add(unzig(get(b)?));
        x = x.wrapping_add(d);
        out.push(x);
    }
    Ok(())
}

/// Encode a u64 column choosing the smallest of:
/// - tag 0: constant (`V(first)`)
/// - tag 1: constant stride (`V(first)`, `S(stride)`)
/// - tag 2: 2nd-order `DoD` (`V(first)` + `(n-1) × S`)
fn encode_stride_u64(vals: &[u64], out: &mut Vec<u8>) {
    let first = vals[0];
    if vals.iter().all(|&v| v == first) {
        out.push(0);
        put(first, out);
        return;
    }
    if vals.len() >= 2 {
        let step = vals[1].wrapping_sub(first);
        let mut cur = vals[1];
        let mut is_stride = true;
        for &v in &vals[2..] {
            cur = cur.wrapping_add(step);
            if v != cur {
                is_stride = false;
                break;
            }
        }
        if is_stride {
            out.push(1);
            put(first, out);
            put(zig(step.cast_signed()), out);
            return;
        }
    }
    out.push(2);
    encode_dod_u64(vals, out);
}

fn decode_stride_u64(b: &mut &[u8], n: usize, out: &mut Vec<u64>) -> io::Result<()> {
    out.clear();
    out.reserve(n);
    match byte(b)? {
        0 => {
            let v = get(b)?;
            out.resize(n, v);
            Ok(())
        }
        1 => {
            let mut x = get(b)?;
            let step = unzig(get(b)?).cast_unsigned();
            out.push(x);
            for _ in 1..n {
                x = x.wrapping_add(step);
                out.push(x);
            }
            Ok(())
        }
        2 => decode_dod_u64(b, n, out),
        _ => Err(invalid()),
    }
}

fn encode_const_or_dod_u64(vals: &[u64], out: &mut Vec<u8>) {
    let first = vals[0];
    if vals.iter().all(|&v| v == first) {
        out.push(0);
        put(first, out);
    } else {
        out.push(1);
        encode_dod_u64(vals, out);
    }
}

fn decode_const_or_dod_u64(
    b: &mut &[u8],
    n: usize,
    need: bool,
    out: &mut Vec<u64>,
) -> io::Result<()> {
    match byte(b)? {
        0 => {
            let v = get(b)?;
            if need {
                out.clear();
                out.resize(n, v);
            }
            Ok(())
        }
        1 => {
            if need {
                decode_dod_u64(b, n, out)
            } else {
                skip_numbers(b, n)
            }
        }
        _ => Err(invalid()),
    }
}

fn pack_bits(items: impl Iterator<Item = u32>, width: u32, out: &mut Vec<u8>) {
    let (mut bits, mut used) = (0u64, 0u32);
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

fn unpack_bits(b: &mut &[u8], n: usize, width: u32) -> io::Result<Vec<u32>> {
    if width > 32 {
        return Err(invalid());
    }
    let mask = if width == 32 {
        u64::from(u32::MAX)
    } else {
        (1u64 << width) - 1
    };
    let (mut bits, mut used) = (0u64, 0u32);
    let mut out = Vec::with_capacity(n);
    for _ in 0..n {
        while used < width {
            bits |= u64::from(byte(b)?) << used;
            used += 8;
        }
        out.push((bits & mask) as u32);
        bits >>= width;
        used -= width;
    }
    if bits != 0 {
        return Err(invalid());
    }
    Ok(out)
}

const PACK_BLOCK: usize = 64;

fn pack_u64_blocks(vals: &[u64], out: &mut Vec<u8>) {
    for block in vals.chunks(PACK_BLOCK) {
        let max_v = block.iter().copied().max().unwrap_or(0);
        let width = (64 - max_v.leading_zeros()) as u8;
        out.push(width);
        if width == 0 {
            continue;
        }
        let w = u32::from(width);
        let (mut acc, mut used) = (0u128, 0u32);
        for &v in block {
            acc |= u128::from(v) << used;
            used += w;
            while used >= 8 {
                out.push(acc as u8);
                acc >>= 8;
                used -= 8;
            }
        }
        if used > 0 {
            out.push(acc as u8);
        }
    }
}

fn skip_u64_blocks(b: &mut &[u8], n: usize) -> io::Result<()> {
    let mut left = n;
    while left > 0 {
        let count = left.min(PACK_BLOCK);
        let width = byte(b)?;
        if width > 64 {
            return Err(invalid());
        }
        skip_bitpacked_checked(b, count, u32::from(width))?;
        left -= count;
    }
    Ok(())
}

fn unpack_u64_blocks(b: &mut &[u8], n: usize, mut emit: impl FnMut(u64)) -> io::Result<()> {
    let mut left = n;
    while left > 0 {
        let count = left.min(PACK_BLOCK);
        let width = byte(b)?;
        if width > 64 {
            return Err(invalid());
        }
        if width == 0 {
            for _ in 0..count {
                emit(0);
            }
            left -= count;
            continue;
        }
        let w = u32::from(width);
        let mask = if width == 64 {
            u128::from(u64::MAX)
        } else {
            (1u128 << w) - 1
        };
        let (mut acc, mut used) = (0u128, 0u32);
        for _ in 0..count {
            while used < w {
                acc |= u128::from(byte(b)?) << used;
                used += 8;
            }
            emit((acc & mask) as u64);
            acc >>= w;
            used -= w;
        }
        if acc != 0 {
            return Err(invalid());
        }
        left -= count;
    }
    Ok(())
}

fn decode_decimal_tag2(
    b: &mut &[u8],
    n: usize,
    mut emit: impl FnMut(usize, u64),
) -> io::Result<()> {
    let hdr = byte(b)?;
    let sub_mode = hdr >> 4;
    let scale_exp = hdr & 0x0F;
    if scale_exp > 9 || sub_mode > 2 {
        return Err(invalid());
    }
    let factor = POW10[usize::from(scale_exp)];
    match sub_mode {
        0 => {
            let (mut x, mut delta) = (0i64, 0i64);
            for i in 0..n {
                delta = delta.wrapping_add(unzig(get(b)?));
                x = x.wrapping_add(delta);
                emit(i, (x as f64 / factor).to_bits());
            }
        }
        1 => {
            let mut x = unzig(get(b)?);
            emit(0, (x as f64 / factor).to_bits());
            if n > 1 {
                let mut i = 1usize;
                unpack_u64_blocks(b, n - 1, |u| {
                    x = x.wrapping_add(unzig(u));
                    emit(i, (x as f64 / factor).to_bits());
                    i += 1;
                })?;
            }
        }
        2 => {
            let mut x = unzig(get(b)?);
            emit(0, (x as f64 / factor).to_bits());
            if n > 1 {
                let mut delta = unzig(get(b)?);
                x = x.wrapping_add(delta);
                emit(1, (x as f64 / factor).to_bits());
                if n > 2 {
                    let mut i = 2usize;
                    unpack_u64_blocks(b, n - 2, |u| {
                        delta = delta.wrapping_add(unzig(u));
                        x = x.wrapping_add(delta);
                        emit(i, (x as f64 / factor).to_bits());
                        i += 1;
                    })?;
                }
            }
        }
        _ => return Err(invalid()),
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// MSB-first bit writer & reader for Gorilla/Chimp XOR float encoding (Tag 3).

struct BitWriter {
    buf: Vec<u8>,
    cur: u8,
    bits_in_cur: u8,
}

impl BitWriter {
    fn with_capacity(cap: usize) -> Self {
        Self {
            buf: Vec::with_capacity(cap),
            cur: 0,
            bits_in_cur: 0,
        }
    }

    #[inline]
    fn write_bit(&mut self, bit: u8) {
        self.cur = (self.cur << 1) | (bit & 1);
        self.bits_in_cur += 1;
        if self.bits_in_cur == 8 {
            self.buf.push(self.cur);
            self.cur = 0;
            self.bits_in_cur = 0;
        }
    }

    #[inline]
    fn write_bits(&mut self, val: u64, mut count: u32) {
        while count > 0 {
            let space = u32::from(8 - self.bits_in_cur);
            if count >= space {
                let take = space;
                let shift = count - take;
                let mask = if take == 8 { 0xFF } else { (1u8 << take) - 1 };
                let part = ((val >> shift) as u8) & mask;
                self.cur = if take == 8 {
                    part
                } else {
                    (self.cur << take) | part
                };
                self.buf.push(self.cur);
                self.cur = 0;
                self.bits_in_cur = 0;
                count -= take;
            } else {
                let mask = (1u8 << count) - 1;
                let part = (val as u8) & mask;
                self.cur = (self.cur << count) | part;
                self.bits_in_cur += count as u8;
                count = 0;
            }
        }
    }

    fn finish(mut self) -> Vec<u8> {
        if self.bits_in_cur > 0 {
            self.cur <<= 8 - self.bits_in_cur;
            self.buf.push(self.cur);
        }
        self.buf
    }
}

struct BitReader<'a> {
    bytes: &'a [u8],
    pos: usize,
    cur: u8,
    bits_left: u8,
}

impl<'a> BitReader<'a> {
    fn new(bytes: &'a [u8]) -> Self {
        Self {
            bytes,
            pos: 0,
            cur: 0,
            bits_left: 0,
        }
    }

    #[inline]
    fn read_bit(&mut self) -> io::Result<u8> {
        if self.bits_left == 0 {
            let &b = self.bytes.get(self.pos).ok_or_else(invalid)?;
            self.pos += 1;
            self.cur = b;
            self.bits_left = 8;
        }
        self.bits_left -= 1;
        Ok((self.cur >> self.bits_left) & 1)
    }

    #[inline]
    fn read_bits(&mut self, mut count: u32) -> io::Result<u64> {
        let mut out = 0u64;
        while count > 0 {
            if self.bits_left == 0 {
                let &b = self.bytes.get(self.pos).ok_or_else(invalid)?;
                self.pos += 1;
                self.cur = b;
                self.bits_left = 8;
            }
            let avail = u32::from(self.bits_left);
            let take = count.min(avail);
            let shift = avail - take;
            let mask = if take == 8 { 0xFF } else { (1u8 << take) - 1 };
            let part = u64::from((self.cur >> shift) & mask);
            out = (out << take) | part;
            self.bits_left -= take as u8;
            count -= take;
        }
        Ok(out)
    }

    fn finish(self) -> io::Result<()> {
        if self.pos != self.bytes.len() {
            return Err(invalid());
        }
        if self.bits_left > 0 {
            let mask = (1u8 << self.bits_left) - 1;
            if (self.cur & mask) != 0 {
                return Err(invalid());
            }
        }
        Ok(())
    }
}

fn encode_gorilla_xor(rows: &[Record]) -> Vec<u8> {
    let mut bw = BitWriter::with_capacity(rows.len() * 4 + 8);
    let V::Double(mut prev) = rows[0].sample.value else {
        unreachable!()
    };
    bw.write_bits(prev, 64);
    let mut prev_leading = u32::MAX;
    let mut prev_trailing = 0u32;

    for r in &rows[1..] {
        let V::Double(bits) = r.sample.value else {
            unreachable!()
        };
        let xor = bits ^ prev;
        prev = bits;
        if xor == 0 {
            bw.write_bit(0);
        } else {
            bw.write_bit(1);
            let leading = xor.leading_zeros();
            let trailing = xor.trailing_zeros();
            let sig_len = 64 - leading - trailing;
            if prev_leading != u32::MAX
                && leading >= prev_leading
                && trailing >= prev_trailing
                && (64 - prev_leading - prev_trailing) <= sig_len + 12
            {
                let window = 64 - prev_leading - prev_trailing;
                bw.write_bit(0);
                bw.write_bits(xor >> prev_trailing, window);
            } else {
                bw.write_bit(1);
                bw.write_bits(u64::from(leading), 6);
                bw.write_bits(u64::from(sig_len - 1), 6);
                bw.write_bits(xor >> trailing, sig_len);
                prev_leading = leading;
                prev_trailing = trailing;
            }
        }
    }
    bw.finish()
}

fn decode_gorilla_xor(
    payload: &[u8],
    n: usize,
    mut emit: impl FnMut(usize, u64),
) -> io::Result<()> {
    let mut br = BitReader::new(payload);
    let mut prev = br.read_bits(64)?;
    emit(0, prev);
    let mut prev_leading = u32::MAX;
    let mut prev_trailing = 0u32;

    for i in 1..n {
        if br.read_bit()? == 0 {
            emit(i, prev);
        } else {
            let xor = if br.read_bit()? == 0 {
                if prev_leading == u32::MAX {
                    return Err(invalid());
                }
                let window = 64 - prev_leading - prev_trailing;
                br.read_bits(window)? << prev_trailing
            } else {
                let leading = br.read_bits(6)? as u32;
                let sig_len = br.read_bits(6)? as u32 + 1;
                if leading + sig_len > 64 {
                    return Err(invalid());
                }
                let trailing = 64 - leading - sig_len;
                let sig = br.read_bits(sig_len)?;
                prev_leading = leading;
                prev_trailing = trailing;
                sig << trailing
            };
            if xor == 0 {
                return Err(invalid());
            }
            prev ^= xor;
            emit(i, prev);
        }
    }
    br.finish()
}

// ---------------------------------------------------------------------------
// Group-level BatchTable encoding and decoding.

pub(in crate::raw) fn decode_batch_table(
    b: &mut &[u8],
    out: &mut Vec<BatchEntry>,
) -> io::Result<()> {
    out.clear();
    let count = usize::try_from(get(b)?).map_err(|_| invalid())?;
    if count > MAX_BATCHES {
        return Err(invalid());
    }
    if count == 0 {
        return Ok(());
    }
    let mut seqs = Vec::with_capacity(count);
    let mut recvs = Vec::with_capacity(count);
    let mut events = Vec::with_capacity(count);
    decode_dod_u64(b, count, &mut seqs)?;
    decode_dod_u64(b, count, &mut recvs)?;
    decode_dod_u64(b, count, &mut events)?;
    out.reserve(count);
    for i in 0..count {
        out.push(BatchEntry {
            seq_base: seqs[i],
            received_ns: recvs[i],
            common_event_ns: events[i],
        });
    }
    Ok(())
}

/// Encode a complete `CLB3` group from buffered `(series_id, rows)` chunks.
/// Builds a shared group-level batch table for repeated `(received_ns, event_ns)` headers
/// and encodes each chunk with the smallest lossless representation.
pub(in crate::raw) fn encode_group(chunks: &[(u64, Vec<Record>)]) -> Vec<u8> {
    // 1. Discover shared batch headers. For multi-scrape requests (where one
    //    `received_ns` spans many `event_ns` timestamps), keying by `received_ns`
    //    alone shrinks the batch table by ~10x while `mode = 3` encodes each
    //    series' fixed-interval `event_ns` in O(1) stride bytes.
    let mut pair_counts: Map<(u64, u64), (u32, u64)> = Map::default();
    let mut recv_counts: Map<u64, (u32, u64, u64)> = Map::default();
    for (_, rows) in chunks {
        for r in rows {
            let key = (r.sample.received_ns, r.sample.event_ns);
            pair_counts
                .entry(key)
                .and_modify(|(c, min_seq)| {
                    *c = c.saturating_add(1);
                    *min_seq = (*min_seq).min(r.sequence);
                })
                .or_insert((1, r.sequence));
            recv_counts
                .entry(r.sample.received_ns)
                .and_modify(|(c, min_seq, min_ev)| {
                    *c = c.saturating_add(1);
                    *min_seq = (*min_seq).min(r.sequence);
                    *min_ev = (*min_ev).min(r.sample.event_ns);
                })
                .or_insert((1, r.sequence, r.sample.event_ns));
        }
    }

    let use_recv_only = pair_counts.len() > recv_counts.len().saturating_mul(2);
    let mut batches: Vec<BatchEntry> = if use_recv_only {
        recv_counts
            .into_iter()
            .filter_map(|(received_ns, (c, seq_base, common_event_ns))| {
                (c >= 2).then_some(BatchEntry {
                    seq_base,
                    received_ns,
                    common_event_ns,
                })
            })
            .collect()
    } else {
        pair_counts
            .into_iter()
            .filter_map(|((received_ns, common_event_ns), (c, seq_base))| {
                (c >= 2).then_some(BatchEntry {
                    seq_base,
                    received_ns,
                    common_event_ns,
                })
            })
            .collect()
    };
    // Sort by seq_base so sequence bases and timestamps compress cleanly with DoD.
    batches.sort_unstable_by_key(|e| (e.seq_base, e.received_ns, e.common_event_ns));
    if batches.len() > MAX_BATCHES {
        batches.truncate(MAX_BATCHES);
    }

    let mut exact_batch: Map<(u64, u64), u32> = Map::default();
    let mut recv_batch: Map<u64, u32> = Map::default();
    for (i, e) in batches.iter().enumerate() {
        let id = i as u32;
        if !use_recv_only {
            exact_batch.insert((e.received_ns, e.common_event_ns), id);
        }
        recv_batch.entry(e.received_ns).or_insert(id);
    }

    let mut out = Vec::with_capacity(64 << 10);
    // Write batch table.
    put(batches.len() as u64, &mut out);
    if !batches.is_empty() {
        let seqs: Vec<u64> = batches.iter().map(|e| e.seq_base).collect();
        let recvs: Vec<u64> = batches.iter().map(|e| e.received_ns).collect();
        let events: Vec<u64> = batches.iter().map(|e| e.common_event_ns).collect();
        encode_dod_u64(&seqs, &mut out);
        encode_dod_u64(&recvs, &mut out);
        encode_dod_u64(&events, &mut out);
    }

    // Write chunk count and each encoded chunk.
    put(chunks.len() as u64, &mut out);
    let mut scratch_a = Vec::new();
    let mut scratch_b = Vec::new();
    let mut scratch_c = Vec::new();
    for (series_id, rows) in chunks {
        encode_chunk(
            *series_id,
            rows,
            &batches,
            &exact_batch,
            &recv_batch,
            &mut scratch_a,
            &mut scratch_b,
            &mut scratch_c,
            &mut out,
        );
    }
    out
}

#[allow(clippy::too_many_arguments)]
fn encode_chunk(
    series_id: u64,
    rows: &[Record],
    batches: &[BatchEntry],
    exact_batch: &Map<(u64, u64), u32>,
    recv_batch: &Map<u64, u32>,
    buf_u64_a: &mut Vec<u64>,
    buf_u64_b: &mut Vec<u64>,
    buf_i64: &mut Vec<i64>,
    out: &mut Vec<u8>,
) {
    put(series_id, out);
    put(rows.len() as u64, out);

    // Choose metadata mode:
    //   1 => shared-batch with 0 event_ns offset (fastest & smallest for 1-scrape batches)
    //   2 => shared-batch with signed DoD event_ns offset
    //   3 => shared-batch (received_ns + seq_base) with direct stride/DoD event_ns
    //   0 => direct DoD fallback
    let mut use_mode = 0u8;
    if !batches.is_empty() {
        let mut all_exact = !exact_batch.is_empty();
        if all_exact {
            buf_u64_a.clear();
            buf_u64_b.clear();
            for r in rows {
                if let Some(&bid) = exact_batch.get(&(r.sample.received_ns, r.sample.event_ns))
                    && let Some(slot) = r.sequence.checked_sub(batches[bid as usize].seq_base)
                {
                    buf_u64_a.push(u64::from(bid));
                    buf_u64_b.push(slot);
                } else {
                    all_exact = false;
                    break;
                }
            }
        }
        if all_exact {
            use_mode = 1;
        } else {
            buf_u64_a.clear();
            buf_u64_b.clear();
            buf_i64.clear();
            let mut all_recv = true;
            for r in rows {
                if let Some(&bid) = recv_batch.get(&r.sample.received_ns)
                    && let Some(slot) = r.sequence.checked_sub(batches[bid as usize].seq_base)
                {
                    let off = r
                        .sample
                        .event_ns
                        .wrapping_sub(batches[bid as usize].common_event_ns)
                        .cast_signed();
                    buf_u64_a.push(u64::from(bid));
                    buf_u64_b.push(slot);
                    buf_i64.push(off);
                } else {
                    all_recv = false;
                    break;
                }
            }
            if all_recv {
                let mut m2_ev = Vec::new();
                encode_dod_i64(buf_i64, &mut m2_ev);
                let mut evs: Vec<u64> = Vec::with_capacity(rows.len());
                evs.extend(rows.iter().map(|r| r.sample.event_ns));
                let mut m3_ev = Vec::new();
                encode_stride_u64(&evs, &mut m3_ev);
                if m3_ev.len() <= m2_ev.len() {
                    use_mode = 3;
                    out.push(use_mode);
                    encode_stride_u64(buf_u64_a, out);
                    encode_stride_u64(buf_u64_b, out);
                    out.extend_from_slice(&m3_ev);
                } else {
                    use_mode = 2;
                    out.push(use_mode);
                    encode_stride_u64(buf_u64_a, out);
                    encode_stride_u64(buf_u64_b, out);
                    out.extend_from_slice(&m2_ev);
                }
            }
        }
    }

    if use_mode != 2 && use_mode != 3 {
        out.push(use_mode);
        if use_mode == 1 {
            encode_stride_u64(buf_u64_a, out);
            encode_stride_u64(buf_u64_b, out);
        } else {
            buf_u64_a.clear();
            buf_u64_a.extend(rows.iter().map(|r| r.sequence));
            encode_dod_u64(buf_u64_a, out);
            buf_u64_a.clear();
            buf_u64_a.extend(rows.iter().map(|r| r.sample.event_ns));
            encode_dod_u64(buf_u64_a, out);
            buf_u64_a.clear();
            buf_u64_a.extend(rows.iter().map(|r| r.sample.received_ns));
            encode_const_or_dod_u64(buf_u64_a, out);
        }
    }

    // Constant-flag fast paths for start_ns, explicit_time, flags.
    let first_start = rows[0].sample.start_ns;
    let start_const = rows.iter().all(|r| r.sample.start_ns == first_start);
    let start_mode: u8 = if start_const {
        u8::from(first_start != 0)
    } else {
        2
    };

    let first_exp = rows[0].sample.explicit_time;
    let exp_const = rows.iter().all(|r| r.sample.explicit_time == first_exp);
    let exp_mode: u8 = if exp_const { u8::from(first_exp) } else { 2 };

    let first_flags = rows[0].sample.flags;
    let flags_const = rows.iter().all(|r| r.sample.flags == first_flags);
    let flags_mode: u8 = if flags_const {
        u8::from(first_flags != 0)
    } else {
        2
    };

    let col_flags = start_mode | (exp_mode << 2) | (flags_mode << 4);
    out.push(col_flags);

    match start_mode {
        0 => {}
        1 => put(first_start, out),
        2 => {
            buf_u64_a.clear();
            buf_u64_a.extend(rows.iter().map(|r| r.sample.start_ns));
            encode_dod_u64(buf_u64_a, out);
        }
        _ => unreachable!(),
    }
    if exp_mode == 2 {
        pack_bits(
            rows.iter().map(|r| u32::from(r.sample.explicit_time)),
            1,
            out,
        );
    }
    match flags_mode {
        0 => {}
        1 => put(u64::from(first_flags), out),
        2 => {
            let max_f = rows.iter().map(|r| r.sample.flags).max().unwrap_or(0);
            let width = 32 - max_f.leading_zeros();
            out.push(width as u8);
            pack_bits(rows.iter().map(|r| r.sample.flags), width, out);
        }
        _ => unreachable!(),
    }

    // Value encoding (Tags 0..=4).
    encode_values(rows, out);
}

fn encode_values(rows: &[Record], out: &mut Vec<u8>) {
    let first = &rows[0].sample.value;
    if matches!(first, V::Int(_) | V::Double(_) | V::Stale)
        && rows.iter().all(|r| r.sample.value == *first)
    {
        out.push(0);
        match *first {
            V::Stale => out.push(0),
            V::Int(n) => {
                out.push(1);
                put(zig(n), out);
            }
            V::Double(bits) => {
                out.push(2);
                out.extend_from_slice(&bits.to_le_bytes());
            }
            _ => unreachable!(),
        }
        return;
    }

    match first {
        V::Int(_) => {
            out.push(1);
            let (mut prev, mut delta) = (0i64, 0i64);
            for r in rows {
                let V::Int(i) = r.sample.value else {
                    unreachable!()
                };
                let d = i.wrapping_sub(prev);
                put(zig(d.wrapping_sub(delta)), out);
                prev = i;
                delta = d;
            }
        }
        V::Double(_) => {
            // Find smallest decimal scale `k in 0..=9` where every row round-trips
            // bit-exact via `(n as f64 / 10^k).to_bits() == bits` (rejects -0.0, NaN, Inf).
            let V::Double(bits0) = *first else {
                unreachable!()
            };
            let f0 = f64::from_bits(bits0);
            let min_k = if f0.is_finite() {
                (0u8..=9).find(|&k| {
                    let factor = POW10[usize::from(k)];
                    let scaled = (f0 * factor).round();
                    scaled.abs() <= MAX_DECIMAL_SCALED
                        && ((scaled as i64) as f64 / factor).to_bits() == bits0
                })
            } else {
                None
            };

            let mut exact_scaled: Option<(u8, Vec<i64>)> = None;
            if let Some(start_k) = min_k {
                let mut scaled_vals = Vec::with_capacity(rows.len());
                for k in start_k..=9 {
                    let factor = POW10[usize::from(k)];
                    scaled_vals.clear();
                    let mut exact = true;
                    for r in rows {
                        let V::Double(bits) = r.sample.value else {
                            unreachable!()
                        };
                        let f = f64::from_bits(bits);
                        if !f.is_finite() {
                            exact = false;
                            break;
                        }
                        let scaled = (f * factor).round();
                        if scaled.abs() > MAX_DECIMAL_SCALED {
                            exact = false;
                            break;
                        }
                        let n = scaled as i64;
                        if (n as f64 / factor).to_bits() != bits {
                            exact = false;
                            break;
                        }
                        scaled_vals.push(n);
                    }
                    if exact {
                        exact_scaled = Some((k, scaled_vals));
                        break;
                    }
                }
            }

            let mut best_dec: Option<(u8, Vec<u8>)> = None;
            if let Some((k, vals)) = exact_scaled {
                let mut best_hdr = k;
                let mut best_buf: Vec<u8> = Vec::new();
                let mut has_best = false;

                // Sub-mode 1: 64-row mini-block bit-packed 1st-order delta (ideal for gauges).
                if vals.len() >= 2 {
                    let mut m1 = Vec::with_capacity(vals.len() * 2);
                    put(zig(vals[0]), &mut m1);
                    let mut zigs = Vec::with_capacity(vals.len() - 1);
                    for w in vals.windows(2) {
                        zigs.push(zig(w[1].wrapping_sub(w[0])));
                    }
                    pack_u64_blocks(&zigs, &mut m1);
                    best_hdr = 0x10 | k;
                    best_buf = m1;
                    has_best = true;
                }

                // Sub-mode 2: 64-row mini-block bit-packed 2nd-order DoD (ideal for counters).
                if vals.len() >= 3 {
                    let mut m2 = Vec::with_capacity(vals.len() * 2);
                    put(zig(vals[0]), &mut m2);
                    let mut delta = vals[1].wrapping_sub(vals[0]);
                    put(zig(delta), &mut m2);
                    let mut zigs = Vec::with_capacity(vals.len() - 2);
                    for w in vals[1..].windows(2) {
                        let d = w[1].wrapping_sub(w[0]);
                        zigs.push(zig(d.wrapping_sub(delta)));
                        delta = d;
                    }
                    pack_u64_blocks(&zigs, &mut m2);
                    if !has_best || m2.len() < best_buf.len() {
                        best_hdr = 0x20 | k;
                        best_buf = m2;
                        has_best = true;
                    }
                }

                // Sub-mode 0: varint 2nd-order DoD (only needed for tiny chunks or sparse outliers).
                if !has_best || best_buf.len() > vals.len().saturating_mul(2).saturating_add(16) {
                    let mut m0 = Vec::with_capacity(vals.len() * 2);
                    let (mut prev, mut delta) = (0i64, 0i64);
                    for &n in &vals {
                        let d = n.wrapping_sub(prev);
                        put(zig(d.wrapping_sub(delta)), &mut m0);
                        prev = n;
                        delta = d;
                    }
                    if !has_best || m0.len() < best_buf.len() {
                        best_hdr = k;
                        best_buf = m0;
                    }
                }

                best_dec = Some((best_hdr, best_buf));
            }

            // Skip computing Gorilla XOR when bit-packed decimal already fits <= 2 B/row.
            let try_gorilla = best_dec
                .as_ref()
                .is_none_or(|(_, buf)| buf.len() > rows.len().saturating_mul(2).saturating_add(16));
            if try_gorilla {
                let gorilla = encode_gorilla_xor(rows);
                let mut gorilla_len_buf = Vec::with_capacity(10);
                put(gorilla.len() as u64, &mut gorilla_len_buf);
                let gorilla_cost = gorilla_len_buf.len() + gorilla.len();
                if let Some((hdr, dec_bytes)) = best_dec
                    && dec_bytes.len() < gorilla_cost
                {
                    out.push(2);
                    out.push(hdr);
                    out.extend_from_slice(&dec_bytes);
                } else {
                    out.push(3);
                    out.extend_from_slice(&gorilla_len_buf);
                    out.extend_from_slice(&gorilla);
                }
            } else {
                let (hdr, dec_bytes) = best_dec.unwrap();
                out.push(2);
                out.push(hdr);
                out.extend_from_slice(&dec_bytes);
            }
        }
        V::Explicit(_) => {
            out.push(4);
            let mut mode0 = Vec::new();
            for r in rows {
                binary::distribution(&r.sample.value, &mut mode0);
            }
            if let Some(mode1) = encode_explicit_hist_delta(rows)
                && mode1.len() < mode0.len()
            {
                out.push(1);
                out.extend_from_slice(&mode1);
            } else {
                out.push(0);
                out.extend_from_slice(&mode0);
            }
        }
        V::Exponential(_) => {
            out.push(4);
            out.push(0);
            for r in rows {
                binary::distribution(&r.sample.value, out);
            }
        }
        V::Stale => unreachable!("all Stale handled by Constant tag"),
    }
}

fn encode_explicit_hist_delta(rows: &[Record]) -> Option<Vec<u8>> {
    let V::Explicit(h0) = &rows[0].sample.value else {
        return None;
    };
    let width = h0.bucket_counts.len();
    for r in &rows[1..] {
        let V::Explicit(h) = &r.sample.value else {
            return None;
        };
        if h.bucket_counts.len() != width
            || h.bounds.len() != h0.bounds.len()
            || !h
                .bounds
                .iter()
                .zip(&h0.bounds)
                .all(|(a, b)| a.to_bits() == b.to_bits())
        {
            return None;
        }
    }
    let mut out = Vec::with_capacity(h0.bounds.len() * 8 + rows.len() * (width + 16));
    put(h0.bounds.len() as u64, &mut out);
    for f in &h0.bounds {
        out.extend_from_slice(&f.to_le_bytes());
    }
    put(width as u64, &mut out);
    let mut prev_count = 0u64;
    let mut prev_buckets = vec![0u64; width];
    for r in rows {
        let V::Explicit(h) = &r.sample.value else {
            unreachable!()
        };
        put(
            zig(h.count.wrapping_sub(prev_count).cast_signed()),
            &mut out,
        );
        prev_count = h.count;
        for f in [h.sum, h.min, h.max] {
            out.push(u8::from(f.is_some()));
            if let Some(n) = f {
                out.extend_from_slice(&n.to_le_bytes());
            }
        }
        for (i, &bc) in h.bucket_counts.iter().enumerate() {
            put(
                zig(bc.wrapping_sub(prev_buckets[i]).cast_signed()),
                &mut out,
            );
            prev_buckets[i] = bc;
        }
    }
    Some(out)
}

// ---------------------------------------------------------------------------
// Direct streaming / vectorized CLB3 decoders.

/// Decode chunk keys (`sequence`, `event`, and optionally `received`).
/// Leaves `b` positioned at `col_flags`.
#[allow(clippy::too_many_arguments)]
pub(in crate::raw) fn keys(
    b: &mut &[u8],
    batches: &[BatchEntry],
    remaining: u64,
    need_received: bool,
    keys: &mut KeysV3,
    scratch_a: &mut Vec<u64>,
    scratch_b: &mut Vec<u64>,
    scratch_i64: &mut Vec<i64>,
) -> io::Result<()> {
    let n = usize::try_from(get(b)?).map_err(|_| invalid())?;
    if n == 0 || n > MAX_CHUNK_ROWS || n as u64 > remaining {
        return Err(invalid());
    }
    let mode = byte(b)?;
    match mode {
        0 => {
            decode_dod_u64(b, n, &mut keys.sequence)?;
            decode_dod_u64(b, n, &mut keys.event)?;
            decode_const_or_dod_u64(b, n, need_received, &mut keys.received)?;
        }
        1..=3 => {
            decode_stride_u64(b, n, scratch_a)?; // batch_ids
            decode_stride_u64(b, n, scratch_b)?; // slots
            if mode == 2 {
                decode_dod_i64(b, n, scratch_i64)?;
            } else if mode == 3 {
                decode_stride_u64(b, n, &mut keys.event)?;
            }
            keys.sequence.clear();
            keys.sequence.reserve(n);
            if mode != 3 {
                keys.event.clear();
                keys.event.reserve(n);
            }
            if need_received {
                keys.received.clear();
                keys.received.reserve(n);
            }
            for i in 0..n {
                let bid = usize::try_from(scratch_a[i]).map_err(|_| invalid())?;
                let entry = *batches.get(bid).ok_or_else(invalid)?;
                let seq = entry
                    .seq_base
                    .checked_add(scratch_b[i])
                    .ok_or_else(invalid)?;
                keys.sequence.push(seq);
                if mode == 1 {
                    keys.event.push(entry.common_event_ns);
                } else if mode == 2 {
                    keys.event.push(
                        entry
                            .common_event_ns
                            .wrapping_add(scratch_i64[i].cast_unsigned()),
                    );
                }
                if need_received {
                    keys.received.push(entry.received_ns);
                }
            }
        }
        _ => return Err(invalid()),
    }
    Ok(())
}

fn parse_col_flags(b: &mut &[u8]) -> io::Result<(u8, u8, u8)> {
    let cf = byte(b)?;
    if cf & 0xC0 != 0 {
        return Err(invalid());
    }
    let start_mode = cf & 0x03;
    let exp_mode = (cf >> 2) & 0x03;
    let flags_mode = (cf >> 4) & 0x03;
    if start_mode > 2 || exp_mode > 2 || flags_mode > 2 {
        return Err(invalid());
    }
    Ok((start_mode, exp_mode, flags_mode))
}

fn decode_starts(
    b: &mut &[u8],
    start_mode: u8,
    n: usize,
    range: &std::ops::Range<usize>,
) -> io::Result<Starts> {
    match start_mode {
        0 => Ok(Starts::Same(0)),
        1 => Ok(Starts::Same(get(b)?)),
        2 => {
            let mut all = Vec::with_capacity(n);
            decode_dod_u64(b, n, &mut all)?;
            all.truncate(range.end);
            all.drain(..range.start);
            Ok(Starts::Each(all))
        }
        _ => Err(invalid()),
    }
}

fn skip_list(b: &mut &[u8]) -> io::Result<()> {
    let n = usize::try_from(get(b)?).map_err(|_| invalid())?;
    skip_numbers(b, n)
}

/// Skip the remainder of a `CLB3` chunk after `keys()`.
pub(in crate::raw) fn skip(b: &mut &[u8], n: usize, exponential: bool) -> io::Result<()> {
    let (start_mode, exp_mode, flags_mode) = parse_col_flags(b)?;
    match start_mode {
        0 => {}
        1 => {
            get(b)?;
        }
        2 => skip_numbers(b, n)?,
        _ => return Err(invalid()),
    }
    if exp_mode == 2 {
        skip_bitpacked_checked(b, n, 1)?;
    }
    match flags_mode {
        0 => {}
        1 => {
            u32::try_from(get(b)?).map_err(|_| invalid())?;
        }
        2 => {
            let width = byte(b)?;
            if width > 32 {
                return Err(invalid());
            }
            skip_bitpacked_checked(b, n, u32::from(width))?;
        }
        _ => return Err(invalid()),
    }
    match byte(b)? {
        0 => match byte(b)? {
            0 => Ok(()),
            1 => skip_numbers(b, 1),
            2 => skip_bytes(b, 8),
            _ => Err(invalid()),
        },
        1 => skip_numbers(b, n),
        2 => {
            let hdr = byte(b)?;
            let sub_mode = hdr >> 4;
            let scale_exp = hdr & 0x0F;
            if scale_exp > 9 || sub_mode > 2 {
                return Err(invalid());
            }
            match sub_mode {
                0 => skip_numbers(b, n),
                1 => {
                    get(b)?;
                    if n > 1 {
                        skip_u64_blocks(b, n - 1)?;
                    }
                    Ok(())
                }
                2 => {
                    get(b)?;
                    if n > 1 {
                        get(b)?;
                    }
                    if n > 2 {
                        skip_u64_blocks(b, n - 2)?;
                    }
                    Ok(())
                }
                _ => Err(invalid()),
            }
        }
        3 => {
            let len = usize::try_from(get(b)?).map_err(|_| invalid())?;
            let (payload, rest) = b.split_at_checked(len).ok_or_else(invalid)?;
            *b = rest;
            decode_gorilla_xor(payload, n, |_, _| {})
        }
        4 => match byte(b)? {
            0 => {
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
                            optional_f64(b)?;
                        }
                        let bounds = usize::try_from(get(b)?).map_err(|_| invalid())?;
                        skip_bytes(b, bounds.checked_mul(8).ok_or_else(invalid)?)?;
                        skip_list(b)?;
                    }
                }
                Ok(())
            }
            1 => {
                if exponential {
                    return Err(invalid());
                }
                let bounds = usize::try_from(get(b)?).map_err(|_| invalid())?;
                skip_bytes(b, bounds.checked_mul(8).ok_or_else(invalid)?)?;
                let width = usize::try_from(get(b)?).map_err(|_| invalid())?;
                for _ in 0..n {
                    get(b)?; // count delta
                    for _ in 0..3 {
                        optional_f64(b)?;
                    }
                    skip_numbers(b, width)?;
                }
                Ok(())
            }
            _ => Err(invalid()),
        },
        _ => Err(invalid()),
    }
}

/// Direct vectorized decoding of numeric `CLB3` chunks into `(Starts, Vec<Reading>)`.
pub(in crate::raw) fn numbers(
    b: &mut &[u8],
    n: usize,
    range: std::ops::Range<usize>,
) -> io::Result<(Starts, Vec<Reading>)> {
    let (start_mode, exp_mode, flags_mode) = parse_col_flags(b)?;
    let start = decode_starts(b, start_mode, n, &range)?;
    if exp_mode == 2 {
        skip_bitpacked_checked(b, n, 1)?;
    }
    let mut const_flag: Option<u32> = None;
    let mut flags_vec: Vec<u32> = Vec::new();
    match flags_mode {
        0 => const_flag = Some(0),
        1 => const_flag = Some(u32::try_from(get(b)?).map_err(|_| invalid())?),
        2 => {
            let width = byte(b)?;
            if width == 0 {
                const_flag = Some(0);
            } else {
                flags_vec = unpack_bits(b, n, u32::from(width))?;
            }
        }
        _ => return Err(invalid()),
    }
    let has_stale = |i: usize| -> bool {
        let fl = const_flag.unwrap_or_else(|| flags_vec[i]);
        fl & vela_core::raw::FLAG_NO_RECORDED_VALUE != 0
    };
    let any_stale = || -> bool {
        if let Some(fl) = const_flag {
            fl & vela_core::raw::FLAG_NO_RECORDED_VALUE != 0
        } else {
            flags_vec
                .iter()
                .any(|&fl| fl & vela_core::raw::FLAG_NO_RECORDED_VALUE != 0)
        }
    };

    let tag = byte(b)?;
    let mut values = Vec::with_capacity(range.len());
    match tag {
        0 => {
            let value = match byte(b)? {
                0 => Reading::Stale,
                1 => Reading::Int(unzig(get(b)?)),
                2 => Reading::Double(float(b)?.to_bits()),
                _ => return Err(invalid()),
            };
            let expect_stale = value == Reading::Stale;
            if let Some(fl) = const_flag {
                if (fl & vela_core::raw::FLAG_NO_RECORDED_VALUE != 0) != expect_stale {
                    return Err(invalid());
                }
            } else if (0..n).any(|i| has_stale(i) != expect_stale) {
                return Err(invalid());
            }
            values.resize(range.len(), value);
        }
        1 => {
            if any_stale() {
                return Err(invalid());
            }
            let (mut x, mut delta) = (0i64, 0i64);
            for i in 0..n {
                delta = delta.wrapping_add(unzig(get(b)?));
                x = x.wrapping_add(delta);
                if range.contains(&i) {
                    values.push(Reading::Int(x));
                }
            }
        }
        2 => {
            if any_stale() {
                return Err(invalid());
            }
            decode_decimal_tag2(b, n, |i, bits| {
                if range.contains(&i) {
                    values.push(Reading::Double(bits));
                }
            })?;
        }
        3 => {
            if any_stale() {
                return Err(invalid());
            }
            let len = usize::try_from(get(b)?).map_err(|_| invalid())?;
            let (payload, rest) = b.split_at_checked(len).ok_or_else(invalid)?;
            *b = rest;
            decode_gorilla_xor(payload, n, |i, bits| {
                if range.contains(&i) {
                    values.push(Reading::Double(bits));
                }
            })?;
        }
        _ => return Err(invalid()),
    }
    Ok((start, values))
}

/// Direct vectorized decoding of explicit histogram `CLB3` chunks into `Distributions`.
pub(in crate::raw) fn distributions(
    b: &mut &[u8],
    event: &[u64],
    range: std::ops::Range<usize>,
    series: &Arc<Series>,
    out: &mut Option<Distributions>,
) -> io::Result<bool> {
    let n = event.len();
    let (start_mode, exp_mode, flags_mode) = parse_col_flags(b)?;
    let start_ns = decode_starts(b, start_mode, n, &range)?;
    if exp_mode == 2 {
        skip_bitpacked_checked(b, n, 1)?;
    }
    match flags_mode {
        0 => {}
        1 => {
            let fl = u32::try_from(get(b)?).map_err(|_| invalid())?;
            if fl & vela_core::raw::FLAG_NO_RECORDED_VALUE != 0 {
                return Ok(false);
            }
        }
        2 => {
            let width = byte(b)?;
            if width != 0
                && unpack_bits(b, n, u32::from(width))?
                    .iter()
                    .any(|&fl| fl & vela_core::raw::FLAG_NO_RECORDED_VALUE != 0)
            {
                return Ok(false);
            }
        }
        _ => return Err(invalid()),
    }
    if byte(b)? != 4 {
        return Ok(false);
    }
    let hist_mode = byte(b)?;
    match hist_mode {
        0 => {
            let mut first: Option<(&[u8], u64)> = None;
            for i in 0..n {
                let count = get(b)?;
                let sum = optional_f64(b)?;
                let (min, max) = (optional_f64(b)?, optional_f64(b)?);
                let finite = |x: &Option<f64>| x.is_none_or(f64::is_finite);
                if ![sum, min, max].iter().all(finite) {
                    return Ok(false);
                }
                let bytes = get(b)?.checked_mul(8).ok_or_else(invalid)?;
                let bounds_len = usize::try_from(bytes).map_err(|_| invalid())?;
                let (bounds, rest) = b.split_at_checked(bounds_len).ok_or_else(invalid)?;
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
                    *out = Some(Distributions::new(
                        Arc::clone(series),
                        h.bounds.into(),
                        width as usize,
                        range.len(),
                    ));
                }
                let out = out.as_mut().ok_or_else(invalid)?;
                let wanted = range.contains(&i);
                let mut total = 0u64;
                for _ in 0..width {
                    let x = get(b)?;
                    let Some(s) = total.checked_add(x) else {
                        return Ok(false);
                    };
                    total = s;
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
        }
        1 => {
            let bounds_count = usize::try_from(get(b)?).map_err(|_| invalid())?;
            if bounds_count > vela_core::MAX_EXPLICIT_HISTOGRAM_BOUNDS {
                return Err(invalid());
            }
            let bounds_bytes = bounds_count.checked_mul(8).ok_or_else(invalid)?;
            let (bounds_raw, rest) = b.split_at_checked(bounds_bytes).ok_or_else(invalid)?;
            *b = rest;
            let width = usize::try_from(get(b)?).map_err(|_| invalid())?;
            if width > vela_core::MAX_EXPLICIT_HISTOGRAM_BOUNDS + 1 {
                return Err(invalid());
            }
            let bounds_vec: Vec<f64> = bounds_raw
                .as_chunks()
                .0
                .iter()
                .map(|x| f64::from_le_bytes(*x))
                .collect();
            let check_h = ExplicitHistogram {
                count: 0,
                sum: None,
                min: None,
                max: None,
                bounds: bounds_vec.clone(),
                bucket_counts: vec![0; width],
            };
            if !check_h.is_valid() {
                return Ok(false);
            }
            *out = Some(Distributions::new(
                Arc::clone(series),
                bounds_vec.into(),
                width,
                range.len(),
            ));
            let out_ref = out.as_mut().ok_or_else(invalid)?;
            let mut prev_count = 0u64;
            let mut prev_buckets = vec![0u64; width];
            for i in 0..n {
                let count = prev_count.wrapping_add(unzig(get(b)?).cast_unsigned());
                prev_count = count;
                let sum = optional_f64(b)?;
                let (min, max) = (optional_f64(b)?, optional_f64(b)?);
                let finite = |x: &Option<f64>| x.is_none_or(f64::is_finite);
                if ![sum, min, max].iter().all(finite) {
                    return Ok(false);
                }
                let wanted = range.contains(&i);
                let mut total = 0u64;
                for pb in &mut prev_buckets {
                    let x = pb.wrapping_add(unzig(get(b)?).cast_unsigned());
                    *pb = x;
                    let Some(s) = total.checked_add(x) else {
                        return Ok(false);
                    };
                    total = s;
                    if wanted {
                        out_ref.bucket_counts.push(x);
                    }
                }
                if width > 0 && total != count {
                    return Ok(false);
                }
                if wanted {
                    out_ref.counts.push(count);
                    out_ref.sums.push(sum);
                }
            }
        }
        _ => return Err(invalid()),
    }
    if let Some(out) = out {
        out.at_ns.extend(&event[range]);
        out.start_ns = start_ns;
    }
    Ok(true)
}

/// Decode full `Vec<Record>` from a `CLB3` chunk after `keys(..., need_received = true)`.
pub(in crate::raw) fn records(
    b: &mut &[u8],
    keys: &KeysV3,
    series: &Arc<Series>,
) -> io::Result<Vec<Record>> {
    let n = keys.sequence.len();
    let (start_mode, exp_mode, flags_mode) = parse_col_flags(b)?;
    let mut start_vec = Vec::new();
    let start_const = match start_mode {
        0 => Some(0u64),
        1 => Some(get(b)?),
        2 => {
            decode_dod_u64(b, n, &mut start_vec)?;
            None
        }
        _ => return Err(invalid()),
    };
    let explicit_vec = if exp_mode == 2 {
        unpack_bits(b, n, 1)?
    } else {
        Vec::new()
    };
    let mut flags_vec = Vec::new();
    let flags_const = match flags_mode {
        0 => Some(0u32),
        1 => Some(u32::try_from(get(b)?).map_err(|_| invalid())?),
        2 => {
            let width = byte(b)?;
            flags_vec = unpack_bits(b, n, u32::from(width))?;
            None
        }
        _ => return Err(invalid()),
    };

    let tag = byte(b)?;
    let mut values: Vec<V> = Vec::with_capacity(n);
    match tag {
        0 => {
            let c = match byte(b)? {
                0 => V::Stale,
                1 => V::Int(unzig(get(b)?)),
                2 => V::Double(float(b)?.to_bits()),
                _ => return Err(invalid()),
            };
            values.resize(n, c);
        }
        1 => {
            let (mut x, mut delta) = (0i64, 0i64);
            for _ in 0..n {
                delta = delta.wrapping_add(unzig(get(b)?));
                x = x.wrapping_add(delta);
                values.push(V::Int(x));
            }
        }
        2 => {
            decode_decimal_tag2(b, n, |_, bits| {
                values.push(V::Double(bits));
            })?;
        }
        3 => {
            let len = usize::try_from(get(b)?).map_err(|_| invalid())?;
            let (payload, rest) = b.split_at_checked(len).ok_or_else(invalid)?;
            *b = rest;
            decode_gorilla_xor(payload, n, |_, bits| {
                values.push(V::Double(bits));
            })?;
        }
        4 => match byte(b)? {
            0 => {
                for _ in 0..n {
                    values.push(binary::histogram(b, series.kind)?);
                }
            }
            1 => {
                if !matches!(series.kind, Kind::Explicit(_)) {
                    return Err(invalid());
                }
                let bounds_count = usize::try_from(get(b)?).map_err(|_| invalid())?;
                if bounds_count > vela_core::MAX_EXPLICIT_HISTOGRAM_BOUNDS {
                    return Err(invalid());
                }
                let bounds_bytes = bounds_count.checked_mul(8).ok_or_else(invalid)?;
                let (bounds_raw, rest) = b.split_at_checked(bounds_bytes).ok_or_else(invalid)?;
                *b = rest;
                let bounds: Vec<f64> = bounds_raw
                    .as_chunks()
                    .0
                    .iter()
                    .map(|x| f64::from_le_bytes(*x))
                    .collect();
                let width = usize::try_from(get(b)?).map_err(|_| invalid())?;
                if width > vela_core::MAX_EXPLICIT_HISTOGRAM_BOUNDS + 1 {
                    return Err(invalid());
                }
                let mut prev_count = 0u64;
                let mut prev_buckets = vec![0u64; width];
                for _ in 0..n {
                    let count = prev_count.wrapping_add(unzig(get(b)?).cast_unsigned());
                    prev_count = count;
                    let sum = optional_f64(b)?;
                    let min = optional_f64(b)?;
                    let max = optional_f64(b)?;
                    let mut bucket_counts = Vec::with_capacity(width);
                    for pb in &mut prev_buckets {
                        let x = pb.wrapping_add(unzig(get(b)?).cast_unsigned());
                        *pb = x;
                        bucket_counts.push(x);
                    }
                    values.push(V::Explicit(Box::new(ExplicitHistogram {
                        count,
                        sum,
                        min,
                        max,
                        bounds: bounds.clone(),
                        bucket_counts,
                    })));
                }
            }
            _ => return Err(invalid()),
        },
        _ => return Err(invalid()),
    }

    let mut out = Vec::with_capacity(n);
    for (i, value) in values.into_iter().enumerate() {
        let sample = Sample {
            series: Arc::clone(series),
            start_ns: start_const.unwrap_or_else(|| start_vec[i]),
            event_ns: keys.event[i],
            received_ns: keys.received[i],
            explicit_time: match exp_mode {
                0 => false,
                1 => true,
                _ => explicit_vec[i] != 0,
            },
            flags: flags_const.unwrap_or_else(|| flags_vec[i]),
            value,
        };
        if !sample.valid()
            || out
                .first()
                .is_some_and(|r: &Record| !compatible(&r.sample.value, &sample.value))
        {
            return Err(invalid());
        }
        out.push(Record {
            sequence: keys.sequence[i],
            sample,
        });
    }
    Ok(out)
}
