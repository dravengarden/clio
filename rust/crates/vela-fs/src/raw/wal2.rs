//! Binary Metrics WAL v2 (`WAL2`): preallocated, CRC32C-framed binary records
//! (`SeriesDef` strictly before `SampleBatch`, plus `LossRecord`) supporting
//! grouped `fdatasync`, lock-free prefix scanning, and torn-tail power-loss detection.
use super::{
    File, Hash, Loss, MAX_FRAME, Path, Record, Sample, Series, block,
    codec::{self, binary, get, put},
    crc32c::{crc32c, crc32c_append},
    fold::{self, Map},
    hash, invalid, io, pread_into,
    selector::Filter,
    small,
};
use std::sync::Arc;
use vela_core::raw::{Kind, SampleValue as V};

pub(super) const MAGIC: [u8; 4] = *b"WAL2";
pub(super) const VERSION: u16 = 2;
pub(super) const HEADER_LEN: usize = 36;
pub(super) const FRAME_HEADER_LEN: usize = 9;
const SYNC_PROOF_MAGIC: [u8; 4] = *b"W2SP";
pub(super) const SYNC_PROOF_LEN: usize = 48;

const KIND_SERIES_DEF: u8 = 1;
const KIND_SAMPLE_BATCH: u8 = 2;
const KIND_LOSS_RECORD: u8 = 3;

const BATCH_COMMON_EVENT: u8 = 1 << 0;
const BATCH_COMMON_START: u8 = 1 << 1;
const BATCH_ALL_EXPLICIT_TRUE: u8 = 1 << 2;
const BATCH_ALL_EXPLICIT_FALSE: u8 = 1 << 3;
const BATCH_ALL_FLAGS_ZERO: u8 = 1 << 4;
const BATCH_ALL_DOUBLE: u8 = 1 << 5;
const BATCH_ALL_INT: u8 = 1 << 6;

pub(super) fn parse_epoch_hex(epoch: &str) -> io::Result<[u8; 16]> {
    if epoch.len() != 32 {
        return Err(invalid());
    }
    let mut out = [0u8; 16];
    let bytes = epoch.as_bytes();
    for (i, slot) in out.iter_mut().enumerate() {
        let hi = hex_nibble(bytes[i * 2]).ok_or_else(invalid)?;
        let lo = hex_nibble(bytes[i * 2 + 1]).ok_or_else(invalid)?;
        *slot = (hi << 4) | lo;
    }
    Ok(out)
}

const fn hex_nibble(b: u8) -> Option<u8> {
    match b {
        b'0'..=b'9' => Some(b - b'0'),
        b'a'..=b'f' => Some(b - b'a' + 10),
        _ => None,
    }
}

pub(super) fn encode_header(wal_id: u64, epoch: &str) -> io::Result<[u8; HEADER_LEN]> {
    let epoch_bytes = parse_epoch_hex(epoch)?;
    let mut hdr = [0u8; HEADER_LEN];
    hdr[0..4].copy_from_slice(&MAGIC);
    hdr[4..6].copy_from_slice(&VERSION.to_le_bytes());
    hdr[6..8].copy_from_slice(&0u16.to_le_bytes());
    hdr[8..16].copy_from_slice(&wal_id.to_le_bytes());
    hdr[16..32].copy_from_slice(&epoch_bytes);
    let crc = crc32c(&hdr[0..32]);
    hdr[32..36].copy_from_slice(&crc.to_le_bytes());
    Ok(hdr)
}

pub(super) fn verify_header(
    hdr: &[u8],
    expected_wal_id: u64,
    expected_epoch: &str,
) -> io::Result<()> {
    if hdr.len() < HEADER_LEN {
        return Err(invalid());
    }
    let expected = encode_header(expected_wal_id, expected_epoch)?;
    if hdr[..HEADER_LEN] != expected {
        return Err(invalid());
    }
    Ok(())
}

/// Encode a fixed 48-byte CRC32C-checked durability proof (`WAL2_SYNCED`) written
/// strictly after `fdatasync` succeeds for `(epoch, wal_id, synced_high, synced_offset)`.
pub(super) fn encode_sync_proof(
    epoch: &str,
    wal_id: u64,
    synced_high: u64,
    synced_offset: u64,
) -> io::Result<[u8; SYNC_PROOF_LEN]> {
    let epoch_bytes = parse_epoch_hex(epoch)?;
    let mut out = [0u8; SYNC_PROOF_LEN];
    out[0..4].copy_from_slice(&SYNC_PROOF_MAGIC);
    out[4..20].copy_from_slice(&epoch_bytes);
    out[20..28].copy_from_slice(&wal_id.to_le_bytes());
    out[28..36].copy_from_slice(&synced_high.to_le_bytes());
    out[36..44].copy_from_slice(&synced_offset.to_le_bytes());
    let crc = crc32c(&out[0..44]);
    out[44..48].copy_from_slice(&crc.to_le_bytes());
    Ok(out)
}

/// Read and authenticate `WAL2_SYNCED` for `(expected_epoch, expected_wal_id)`.
/// Returns `Some((synced_high, synced_offset))` only if the proof matches and passes CRC32C.
pub(super) fn read_sync_proof(
    root: &Path,
    expected_epoch: &str,
    expected_wal_id: u64,
) -> Option<(u64, u64)> {
    let expected_epoch_bytes = parse_epoch_hex(expected_epoch).ok()?;
    let bytes = small(&root.join(super::writer::WAL2_SYNCED_PROOF), SYNC_PROOF_LEN).ok()?;
    if bytes.len() != SYNC_PROOF_LEN || bytes[0..4] != SYNC_PROOF_MAGIC {
        return None;
    }
    let expected_crc = u32::from_le_bytes(bytes[44..48].try_into().ok()?);
    if crc32c(&bytes[0..44]) != expected_crc {
        return None;
    }
    if bytes[4..20] != expected_epoch_bytes {
        return None;
    }
    let wal_id = u64::from_le_bytes(bytes[20..28].try_into().ok()?);
    if wal_id != expected_wal_id {
        return None;
    }
    let synced_high = u64::from_le_bytes(bytes[28..36].try_into().ok()?);
    let synced_offset = u64::from_le_bytes(bytes[36..44].try_into().ok()?);
    Some((synced_high, synced_offset))
}

/// Best-effort preallocation on Linux so `fdatasync` skips inode-size metadata flushes.
pub(super) fn preallocate(file: &File, prealloc_bytes: u64) {
    if prealloc_bytes <= HEADER_LEN as u64 {
        return;
    }
    #[cfg(target_os = "linux")]
    {
        use std::os::unix::io::AsRawFd;
        if let Ok(len) = libc::off_t::try_from(prealloc_bytes) {
            // SAFETY: valid file descriptor owned by `file`; mode 0 allocates blocks and sets size.
            let _ = unsafe { libc::fallocate(file.as_raw_fd(), 0, 0, len) };
        }
    }
    #[cfg(not(target_os = "linux"))]
    {
        let _ = file;
    }
}

fn push_frame(kind: u8, payload: &[u8], out: &mut Vec<u8>) -> io::Result<()> {
    if payload.is_empty() || payload.len() > MAX_FRAME {
        return Err(invalid());
    }
    let len_le = u32::try_from(payload.len())
        .map_err(|_| invalid())?
        .to_le_bytes();
    let mut head = [0u8; 5];
    head[0..4].copy_from_slice(&len_le);
    head[4] = kind;
    let crc = crc32c_append(crc32c(&head), payload);
    out.reserve(FRAME_HEADER_LEN + payload.len());
    out.extend_from_slice(&head);
    out.extend_from_slice(&crc.to_le_bytes());
    out.extend_from_slice(payload);
    Ok(())
}

/// Reusable encoder state for one active `WAL2` segment.
pub(super) struct Encoder {
    /// Maps canonical series SHA-256 hash to dense per-WAL `u32` series ID.
    series_ids: Map<Hash, u32>,
    next_id: u32,
    pending_defs: Vec<(Hash, u32)>,
    payload_buf: Vec<u8>,
    frame_buf: Vec<u8>,
}

impl Encoder {
    pub(super) fn new() -> Self {
        Self {
            series_ids: Map::default(),
            next_id: 0,
            pending_defs: Vec::new(),
            payload_buf: Vec::new(),
            frame_buf: Vec::new(),
        }
    }

    pub(super) fn from_scanned(defs: &[(Hash, u32)]) -> Self {
        let mut series_ids = Map::with_capacity_and_hasher(defs.len(), fold::State);
        let mut next_id = 0u32;
        for &(h, sid) in defs {
            series_ids.insert(h, sid);
            next_id = next_id.max(sid.saturating_add(1));
        }
        Self {
            series_ids,
            next_id,
            pending_defs: Vec::new(),
            payload_buf: Vec::new(),
            frame_buf: Vec::new(),
        }
    }

    pub(super) fn clear_frames(&mut self) {
        self.frame_buf.clear();
        self.payload_buf.clear();
        self.pending_defs.clear();
        if self.frame_buf.capacity() > 256 << 10 {
            self.frame_buf.shrink_to(64 << 10);
        }
        if self.payload_buf.capacity() > 256 << 10 {
            self.payload_buf.shrink_to(64 << 10);
        }
        if self.pending_defs.capacity() > 256 {
            self.pending_defs.shrink_to(0);
        }
    }

    /// Release oversized scratch buffers immediately (e.g. after commit or error return).
    pub(super) fn release_scratch(&mut self, max_keep: usize) {
        self.frame_buf.clear();
        self.payload_buf.clear();
        self.pending_defs.clear();
        if self.frame_buf.capacity() > max_keep {
            self.frame_buf.shrink_to(max_keep);
        }
        if self.payload_buf.capacity() > max_keep {
            self.payload_buf.shrink_to(max_keep);
        }
        if self.pending_defs.capacity() > 64 {
            self.pending_defs.shrink_to(0);
        }
    }

    /// Commit newly assigned `SeriesDef` IDs after `write_all` succeeds.
    pub(super) fn commit_defs(&mut self) {
        for (h, sid) in self.pending_defs.drain(..) {
            self.series_ids.insert(h, sid);
            self.next_id = self.next_id.max(sid + 1);
        }
    }

    pub(super) fn frame_bytes(&self) -> &[u8] {
        &self.frame_buf
    }

    pub(super) fn contains(&self, hash: &Hash) -> bool {
        self.series_ids.contains_key(hash)
    }

    /// Conservative resident memory retained by this encoder's series map and scratch buffers.
    pub(super) fn memory_bytes(&self) -> usize {
        self.series_ids
            .capacity()
            .saturating_mul(size_of::<Hash>() + size_of::<u32>() + 16)
            .saturating_add(
                self.pending_defs
                    .capacity()
                    .saturating_mul(size_of::<(Hash, u32)>()),
            )
            .saturating_add(self.frame_buf.capacity())
            .saturating_add(self.payload_buf.capacity())
    }

    /// Encode new `SeriesDef` entries (strictly before `SampleBatch`) and a `SampleBatch`
    /// frame for `rows` (which must have strictly contiguous sequences `seq_base..`).
    /// `identities` must have the exact same length as `rows`, providing `(hash, canonical_bytes)`.
    /// `members` are the ascending ends of the requests in `rows`, and what each
    /// has lost. No frame is of two, so a torn one only loses those of one.
    pub(super) fn encode_batch(
        &mut self,
        rows: &[Record],
        identities: &[(Hash, &[u8])],
        members: &[(usize, Vec<Loss>)],
    ) -> io::Result<()> {
        if members.last().map(|m| m.0) != Some(rows.len()) || rows.len() != identities.len() {
            return Err(invalid());
        }
        // 1. Assign dense per-WAL series IDs without mutating committed `series_ids` yet.
        let mut temp_new: Map<Hash, u32> = Map::default();
        let mut next_id = self.next_id;
        let mut new_defs: Vec<(u32, &[u8])> = Vec::new();
        let mut row_sids: Vec<u32> = Vec::with_capacity(rows.len());
        self.pending_defs.clear();
        for &(id_hash, canonical) in identities {
            let sid = if let Some(&existing) = self.series_ids.get(&id_hash) {
                existing
            } else if let Some(&staged) = temp_new.get(&id_hash) {
                staged
            } else {
                let sid = next_id;
                next_id = next_id.checked_add(1).ok_or_else(invalid)?;
                temp_new.insert(id_hash, sid);
                self.pending_defs.push((id_hash, sid));
                new_defs.push((sid, canonical));
                sid
            };
            row_sids.push(sid);
        }

        // Write SeriesDef strictly BEFORE SampleBatch.
        if !new_defs.is_empty() {
            // Split large SeriesDef batches if needed so no frame exceeds MAX_FRAME.
            let mut idx = 0;
            while idx < new_defs.len() {
                self.payload_buf.clear();
                let mut end = idx;
                let mut est = 16usize;
                while end < new_defs.len() {
                    let add = 16 + new_defs[end].1.len();
                    if end > idx && est + add > MAX_FRAME / 2 {
                        break;
                    }
                    est += add;
                    end += 1;
                }
                put((end - idx) as u64, &mut self.payload_buf);
                for &(sid, canonical) in &new_defs[idx..end] {
                    put(u64::from(sid), &mut self.payload_buf);
                    put(canonical.len() as u64, &mut self.payload_buf);
                    self.payload_buf.extend_from_slice(canonical);
                }
                push_frame(KIND_SERIES_DEF, &self.payload_buf, &mut self.frame_buf)?;
                idx = end;
            }
        }

        // 2. Encode SampleBatch in chunks bounded below MAX_FRAME.
        // Group consecutive rows that share received_ns (normally the entire request!).
        let mut start = 0;
        for (limit, losses) in members {
            self.encode_samples(&rows[start..*limit], &row_sids[start..*limit])?;
            self.encode_losses(losses)?;
            start = *limit;
        }
        Ok(())
    }

    fn encode_samples(&mut self, rows: &[Record], row_sids: &[u32]) -> io::Result<()> {
        let mut start = 0;
        while start < rows.len() {
            let recv = rows[start].sample.received_ns;
            let mut end = start + 1;
            let mut est_bytes = 64usize;
            while end < rows.len()
                && rows[end].sample.received_ns == recv
                && rows[end].sequence == rows[end - 1].sequence.wrapping_add(1)
            {
                let add = match &rows[end].sample.value {
                    V::Explicit(h) => 64 + (h.bounds.len() + h.bucket_counts.len()) * 10,
                    V::Exponential(h) => {
                        96 + (h.positive.bucket_counts.len() + h.negative.bucket_counts.len()) * 10
                    }
                    _ => 32,
                };
                if est_bytes + add > MAX_FRAME / 2 {
                    break;
                }
                est_bytes += add;
                end += 1;
            }
            self.encode_sample_batch_slice(&rows[start..end], &row_sids[start..end])?;
            start = end;
        }
        Ok(())
    }

    fn encode_sample_batch_slice(&mut self, rows: &[Record], sids: &[u32]) -> io::Result<()> {
        let n = rows.len();
        let seq_base = rows[0].sequence;
        let received_ns = rows[0].sample.received_ns;
        let first_event = rows[0].sample.event_ns;
        let first_start = rows[0].sample.start_ns;

        let common_event = rows.iter().all(|r| r.sample.event_ns == first_event);
        let common_start = rows.iter().all(|r| r.sample.start_ns == first_start);
        let all_exp_true = rows.iter().all(|r| r.sample.explicit_time);
        let all_exp_false = !all_exp_true && rows.iter().all(|r| !r.sample.explicit_time);
        let all_flags_zero = rows.iter().all(|r| r.sample.flags == 0);
        let all_double = rows.iter().all(|r| matches!(r.sample.value, V::Double(_)));
        let all_int = !all_double && rows.iter().all(|r| matches!(r.sample.value, V::Int(_)));

        let mut flags_byte = 0u8;
        if common_event {
            flags_byte |= BATCH_COMMON_EVENT;
        }
        if common_start {
            flags_byte |= BATCH_COMMON_START;
        }
        if all_exp_true {
            flags_byte |= BATCH_ALL_EXPLICIT_TRUE;
        } else if all_exp_false {
            flags_byte |= BATCH_ALL_EXPLICIT_FALSE;
        }
        if all_flags_zero {
            flags_byte |= BATCH_ALL_FLAGS_ZERO;
        }
        if all_double {
            flags_byte |= BATCH_ALL_DOUBLE;
        } else if all_int {
            flags_byte |= BATCH_ALL_INT;
        }

        let buf = &mut self.payload_buf;
        buf.clear();
        buf.extend_from_slice(&seq_base.to_le_bytes());
        buf.extend_from_slice(&received_ns.to_le_bytes());
        buf.extend_from_slice(&(u32::try_from(n).map_err(|_| invalid())?).to_le_bytes());
        buf.push(flags_byte);

        // Parallel array 1: series IDs.
        buf.reserve(n * 4);
        for &sid in sids {
            buf.extend_from_slice(&sid.to_le_bytes());
        }

        // Parallel array 2: event_ns.
        buf.extend_from_slice(&first_event.to_le_bytes());
        if !common_event {
            let mut prev = first_event;
            for r in &rows[1..] {
                let d = r.sample.event_ns.wrapping_sub(prev).cast_signed();
                put(codec::zig(d), buf);
                prev = r.sample.event_ns;
            }
        }

        // Parallel array 3: start_ns.
        buf.extend_from_slice(&first_start.to_le_bytes());
        if !common_start {
            let mut prev = first_start;
            for r in &rows[1..] {
                let d = r.sample.start_ns.wrapping_sub(prev).cast_signed();
                put(codec::zig(d), buf);
                prev = r.sample.start_ns;
            }
        }

        // Parallel array 4: explicit_time.
        if !all_exp_true && !all_exp_false {
            let mut byte = 0u8;
            let mut bit = 0u8;
            for r in rows {
                if r.sample.explicit_time {
                    byte |= 1 << bit;
                }
                bit += 1;
                if bit == 8 {
                    buf.push(byte);
                    byte = 0;
                    bit = 0;
                }
            }
            if bit > 0 {
                buf.push(byte);
            }
        }

        // Parallel array 5: flags.
        if !all_flags_zero {
            for r in rows {
                put(u64::from(r.sample.flags), buf);
            }
        }

        // Parallel array 6: values.
        if all_double {
            buf.reserve(n * 8);
            for r in rows {
                let V::Double(bits) = r.sample.value else {
                    unreachable!()
                };
                buf.extend_from_slice(&bits.to_le_bytes());
            }
        } else if all_int {
            buf.reserve(n * 8);
            for r in rows {
                let V::Int(v) = r.sample.value else {
                    unreachable!()
                };
                buf.extend_from_slice(&v.to_le_bytes());
            }
        } else {
            for r in rows {
                match &r.sample.value {
                    V::Stale => buf.push(0),
                    V::Int(v) => {
                        buf.push(1);
                        buf.extend_from_slice(&v.to_le_bytes());
                    }
                    V::Double(bits) => {
                        buf.push(2);
                        buf.extend_from_slice(&bits.to_le_bytes());
                    }
                    V::Explicit(_) => {
                        buf.push(3);
                        binary::distribution(&r.sample.value, buf);
                    }
                    V::Exponential(_) => {
                        buf.push(4);
                        binary::distribution(&r.sample.value, buf);
                    }
                }
            }
        }

        push_frame(KIND_SAMPLE_BATCH, buf, &mut self.frame_buf)
    }

    pub(super) fn encode_losses(&mut self, losses: &[Loss]) -> io::Result<()> {
        if losses.is_empty() {
            return Ok(());
        }
        // Chunk LossRecord frames strictly below both the 4,096-entry decoder cap
        // and MAX_FRAME bytes.
        let mut idx = 0;
        while idx < losses.len() {
            let mut end = idx;
            let mut est = 10usize;
            while end < losses.len() && (end - idx) < 4096 {
                let l = &losses[end];
                let entry_est = 10 + l.source.len() + 10 + l.cause.len() + 24;
                if end > idx && est.saturating_add(entry_est) > MAX_FRAME / 2 {
                    break;
                }
                if est.saturating_add(entry_est) > MAX_FRAME {
                    return Err(invalid());
                }
                est = est.saturating_add(entry_est);
                end += 1;
            }
            let chunk = &losses[idx..end];
            let buf = &mut self.payload_buf;
            buf.clear();
            put(chunk.len() as u64, buf);
            for l in chunk {
                put(l.source.len() as u64, buf);
                buf.extend_from_slice(l.source.as_bytes());
                put(l.cause.len() as u64, buf);
                buf.extend_from_slice(l.cause.as_bytes());
                buf.extend_from_slice(&l.from_ns.to_le_bytes());
                buf.extend_from_slice(&l.through_ns.to_le_bytes());
                buf.extend_from_slice(&l.count.to_le_bytes());
            }
            push_frame(KIND_LOSS_RECORD, buf, &mut self.frame_buf)?;
            idx = end;
        }
        Ok(())
    }
}

/// Optional incremental pacing & memory/row-weight budget for lock-free WAL2 snapshot scans.
pub(super) struct ScanBudget<'a> {
    pub pace: Option<&'a vela_compute::Pacer>,
    pub live_limit: Option<u64>,
    pub live: u64,
    pub mem_limit: Option<usize>,
    pub mem_used: usize,
    pub temp_used: usize,
    pub exhausted: bool,
}

impl<'a> ScanBudget<'a> {
    pub(super) fn new(
        pace: Option<&'a vela_compute::Pacer>,
        live_limit: Option<u64>,
        mem_limit: Option<usize>,
    ) -> Self {
        Self {
            pace,
            live_limit,
            live: 0,
            mem_limit,
            mem_used: 0,
            temp_used: 0,
            exhausted: false,
        }
    }

    fn charge_io(&mut self, bytes: usize) -> bool {
        if self.pace.is_some_and(|p| !p.batch(bytes)) {
            self.exhausted = true;
            return false;
        }
        true
    }

    /// Reserve simultaneous transient allocation (`payload`, column decode vectors)
    /// against `mem_limit` BEFORE allocating it; release with [`Self::release_temp`].
    fn reserve_temp(&mut self, bytes: usize) -> bool {
        let next_temp = self.temp_used.saturating_add(bytes);
        if self
            .mem_limit
            .is_some_and(|lim| self.mem_used.saturating_add(next_temp) > lim)
        {
            self.exhausted = true;
            return false;
        }
        self.temp_used = next_temp;
        true
    }

    fn release_temp(&mut self, bytes: usize) {
        self.temp_used = self.temp_used.saturating_sub(bytes);
    }

    /// Charge persistent scan memory (e.g. `series_table` entries) BEFORE allocating/parsing.
    fn charge_persistent(&mut self, bytes: usize) -> bool {
        let next = self.mem_used.saturating_add(bytes);
        if self
            .mem_limit
            .is_some_and(|lim| next.saturating_add(self.temp_used) > lim)
        {
            self.exhausted = true;
            return false;
        }
        self.mem_used = next;
        true
    }

    fn charge_row(&mut self, r: &Record) -> bool {
        let w = super::segments::weight(r);
        let next = self.live.saturating_add(w);
        if self.live_limit.is_some_and(|lim| next > lim) {
            self.exhausted = true;
            return false;
        }
        let row_bytes = (w as usize)
            .saturating_mul(vela_compute::metric::SAMPLE_BYTES as usize)
            .max(size_of::<Record>());
        if !self.charge_persistent(row_bytes) {
            return false;
        }
        self.live = next;
        true
    }
}

/// Output of lock-free forward scanning of an active `WAL2` segment.
pub(super) struct Scanned {
    /// Selected records matching `(from_ns..=through_ns)` and `filter` (or all if unfiltered).
    pub rows: Vec<Record>,
    /// Selected distinct series appearing in `rows`.
    pub selected_series: Vec<Arc<Series>>,
    /// Any `LossRecord` entries found in the valid prefix.
    pub losses: Vec<Loss>,
    /// Lowest sequence observed (0 if no batches).
    pub first_seq: u64,
    /// Highest sequence observed (0 if no batches).
    pub last_seq: u64,
    /// Total valid samples across all `SampleBatch` frames in the prefix (including filtered-out).
    pub total_count: u64,
    /// Payload bytes of the frames that have a selected series or sample.
    pub selected_payload_bytes: u64,
    /// Min/max `event_ns` across all valid samples (`u64::MAX, 0` if empty).
    pub min_ns: u64,
    pub max_ns: u64,
    /// File byte offset immediately after the last CRC32C-valid frame.
    pub valid_end: u64,
    /// True if non-zero trailing garbage, truncated frame, or CRC32C mismatch was encountered.
    pub saw_torn_tail: bool,
    /// True if scanning stopped early due to query pacing or memory/row budget exhaustion.
    pub exhausted: bool,
    /// Exact `(canonical_hash, series_id)` definitions read from `SeriesDef` frames when unfiltered.
    pub series_defs: Vec<(Hash, u32)>,
}

/// Scan an active `WAL2` segment forward using `pread` only, checking per-frame CRC32C
/// up to the last valid frame without ever trusting file size.
#[allow(clippy::too_many_arguments)]
pub(super) fn scan(
    file: &File,
    expected_wal_id: u64,
    expected_epoch: &str,
    expected_base_seq: u64,
    range: Option<(u64, u64)>,
    filter: Option<&Filter>,
    known: Option<&block::Known>,
    mut budget: Option<&mut ScanBudget<'_>>,
) -> io::Result<Scanned> {
    let file_len = file.metadata()?.len();
    if file_len < HEADER_LEN as u64 {
        return Err(invalid());
    }
    if let Some(b) = budget.as_deref_mut()
        && !b.charge_io(HEADER_LEN)
    {
        return Ok(Scanned {
            rows: Vec::new(),
            selected_series: Vec::new(),
            losses: Vec::new(),
            first_seq: 0,
            last_seq: 0,
            total_count: 0,
            selected_payload_bytes: 0,
            min_ns: u64::MAX,
            max_ns: 0,
            valid_end: 0,
            saw_torn_tail: false,
            exhausted: true,
            series_defs: Vec::new(),
        });
    }
    let mut chunk = Vec::new();
    pread_into(file, 0, HEADER_LEN, &mut chunk)?;
    verify_header(&chunk, expected_wal_id, expected_epoch)?;
    let mut offset = HEADER_LEN as u64;

    let mut series_table: Vec<WalSeriesEntry> = Vec::new();
    let mut out = Scanned {
        rows: Vec::new(),
        selected_series: Vec::new(),
        losses: Vec::new(),
        first_seq: 0,
        last_seq: 0,
        total_count: 0,
        selected_payload_bytes: 0,
        min_ns: u64::MAX,
        max_ns: 0,
        valid_end: offset,
        saw_torn_tail: false,
        exhausted: false,
        series_defs: Vec::new(),
    };

    let mut frame_hdr = Vec::with_capacity(FRAME_HEADER_LEN);
    let mut payload = Vec::new();
    let mut expected_seq = expected_base_seq;

    while offset < file_len {
        let rem = file_len - offset;
        if rem < FRAME_HEADER_LEN as u64 {
            pread_into(file, offset, rem as usize, &mut frame_hdr)?;
            if frame_hdr.iter().any(|&b| b != 0) {
                out.saw_torn_tail = true;
            }
            break;
        }
        pread_into(file, offset, FRAME_HEADER_LEN, &mut frame_hdr)?;
        let payload_len = u32::from_le_bytes(frame_hdr[0..4].try_into().unwrap()) as usize;
        let kind = frame_hdr[4];
        let expected_crc = u32::from_le_bytes(frame_hdr[5..9].try_into().unwrap());

        if payload_len == 0 && kind == 0 && expected_crc == 0 {
            // Reached zero-filled preallocated tail.
            break;
        }
        if payload_len == 0
            || payload_len > MAX_FRAME
            || offset
                .checked_add(FRAME_HEADER_LEN as u64)
                .and_then(|v| v.checked_add(payload_len as u64))
                .is_none_or(|end| end > file_len)
        {
            out.saw_torn_tail = true;
            break;
        }
        if let Some(b) = budget.as_deref_mut() {
            if !b.reserve_temp(payload_len) {
                out.exhausted = true;
                break;
            }
            if !b.charge_io(FRAME_HEADER_LEN + payload_len) {
                b.release_temp(payload_len);
                out.exhausted = true;
                break;
            }
        }
        let read_res = pread_into(
            file,
            offset + FRAME_HEADER_LEN as u64,
            payload_len,
            &mut payload,
        );
        if let Err(e) = read_res {
            if let Some(b) = budget.as_deref_mut() {
                b.release_temp(payload_len);
            }
            return Err(e);
        }
        let actual_crc = crc32c_append(crc32c(&frame_hdr[0..5]), &payload);
        if actual_crc != expected_crc {
            if let Some(b) = budget.as_deref_mut() {
                b.release_temp(payload_len);
            }
            out.saw_torn_tail = true;
            break;
        }

        let (defs, rows) = (series_table.len(), out.rows.len());
        let decode_res = match kind {
            KIND_SERIES_DEF => decode_series_def(
                &payload,
                &mut series_table,
                filter,
                known,
                budget.as_deref_mut(),
                filter.is_none().then_some(&mut out.series_defs),
            ),
            KIND_SAMPLE_BATCH => decode_sample_batch(
                &payload,
                &mut series_table,
                &mut expected_seq,
                range,
                budget.as_deref_mut(),
                &mut out,
            ),
            KIND_LOSS_RECORD => decode_losses(&payload, &mut out.losses),
            _ => Err(invalid()),
        };
        if let Some(b) = budget.as_deref_mut() {
            b.release_temp(payload_len);
        }
        if out.exhausted || budget.as_deref().is_some_and(|b| b.exhausted) {
            out.exhausted = true;
            break;
        }
        if decode_res.is_err() {
            out.saw_torn_tail = true;
            break;
        }
        if out.rows.len() > rows || series_table[defs..].iter().any(|s| s.series.is_some()) {
            out.selected_payload_bytes = out
                .selected_payload_bytes
                .saturating_add(payload_len as u64);
        }
        offset += FRAME_HEADER_LEN as u64 + payload_len as u64;
        out.valid_end = offset;
    }

    Ok(out)
}

/// Whether `bytes` is a run of complete frames with valid checksums.
pub(super) fn frames_intact(mut bytes: &[u8]) -> bool {
    while !bytes.is_empty() {
        let Some((header, rest)) = bytes.split_at_checked(FRAME_HEADER_LEN) else {
            return false;
        };
        let len = u32::from_le_bytes(header[..4].try_into().unwrap()) as usize;
        let crc = u32::from_le_bytes(header[5..9].try_into().unwrap());
        let Some((payload, rest)) = rest.split_at_checked(len) else {
            return false;
        };
        if len == 0 || crc32c_append(crc32c(&header[..5]), payload) != crc {
            return false;
        }
        bytes = rest;
    }
    true
}

struct WalSeriesEntry {
    series: Option<Arc<Series>>,
    used: bool,
}

fn decode_series_def(
    mut b: &[u8],
    table: &mut Vec<impl WalSeriesSlot>,
    filter: Option<&Filter>,
    known: Option<&block::Known>,
    mut budget: Option<&mut ScanBudget<'_>>,
    mut defs_out: Option<&mut Vec<(Hash, u32)>>,
) -> io::Result<()> {
    let count = usize::try_from(get(&mut b)?).map_err(|_| invalid())?;
    if count == 0 {
        return Err(invalid());
    }
    let start_len = table.len();
    let start_defs = defs_out.as_ref().map_or(0, |v| v.len());
    let truncate = |table: &mut Vec<_>, defs_out: &mut Option<&mut Vec<(Hash, u32)>>| {
        table.truncate(start_len);
        if let Some(defs) = defs_out.as_deref_mut() {
            defs.truncate(start_defs);
        }
    };
    for _ in 0..count {
        let sid = get(&mut b)?;
        if sid != table.len() as u64 {
            truncate(table, &mut defs_out);
            return Err(invalid());
        }
        let len = usize::try_from(get(&mut b)?).map_err(|_| invalid())?;
        if len > MAX_FRAME {
            truncate(table, &mut defs_out);
            return Err(invalid());
        }
        let Some((bytes, rest)) = b.split_at_checked(len) else {
            truncate(table, &mut defs_out);
            return Err(invalid());
        };
        b = rest;
        // Budget slot + potential parsed series memory simultaneously with payload BEFORE parsing.
        let est_series = block::parsed_bytes(len).saturating_add(size_of::<WalSeriesEntry>());
        if let Some(bd) = budget.as_deref_mut()
            && !bd.reserve_temp(est_series)
        {
            truncate(table, &mut defs_out);
            return Ok(());
        }
        let selected = match resolve_series(bytes, filter, known) {
            Ok(selected) => {
                if let Some(bd) = budget.as_deref_mut() {
                    bd.release_temp(est_series);
                }
                selected
            }
            Err(e) => {
                if let Some(bd) = budget.as_deref_mut() {
                    bd.release_temp(est_series);
                }
                truncate(table, &mut defs_out);
                return Err(e);
            }
        };
        if let Some(bd) = budget.as_deref_mut() {
            let slot_mem = size_of::<WalSeriesEntry>().saturating_add(if selected.is_some() {
                block::parsed_bytes(len)
            } else {
                0
            });
            if !bd.charge_persistent(slot_mem)
                || (selected.is_some() && !bd.charge_io(block::parsed_bytes(len)))
            {
                truncate(table, &mut defs_out);
                return Ok(());
            }
        }
        if let Some(defs) = defs_out.as_deref_mut()
            && let Ok(sid_u32) = u32::try_from(sid)
        {
            defs.push((hash(bytes), sid_u32));
        }
        table.push(WalSeriesSlot::from_opt(selected));
    }
    if !b.is_empty() {
        truncate(table, &mut defs_out);
        return Err(invalid());
    }
    Ok(())
}

trait WalSeriesSlot {
    fn from_opt(series: Option<Arc<Series>>) -> Self;
    fn series(&self) -> Option<&Arc<Series>>;
    fn mark_used(&mut self) -> bool;
}

impl WalSeriesSlot for WalSeriesEntry {
    fn from_opt(series: Option<Arc<Series>>) -> Self {
        Self {
            series,
            used: false,
        }
    }
    fn series(&self) -> Option<&Arc<Series>> {
        self.series.as_ref()
    }
    fn mark_used(&mut self) -> bool {
        let prev = self.used;
        self.used = true;
        !prev
    }
}

fn resolve_series(
    bytes: &[u8],
    filter: Option<&Filter>,
    known: Option<&block::Known>,
) -> io::Result<Option<Arc<Series>>> {
    if let Some(filter) = filter {
        if let Ok(text) = std::str::from_utf8(bytes) {
            let possible = match block::parts(text) {
                Some((parts, len)) if len == text.len() => {
                    filter.possible(parts.name, parts.service)
                }
                _ => filter.possible_text(text).unwrap_or(true),
            };
            if !possible {
                return Ok(None);
            }
        }
        if let Some(known) = known
            && let Some(s) = known.get(&fold::fingerprint(bytes))
        {
            return Ok(Some(Arc::clone(s)));
        }
        let s = block::series(bytes)?;
        return Ok(filter.matches(&s).then_some(s));
    }
    Ok(Some(block::series(bytes)?))
}

fn read_u64_le(b: &mut &[u8]) -> io::Result<u64> {
    let (v, rest) = b.split_first_chunk::<8>().ok_or_else(invalid)?;
    *b = rest;
    Ok(u64::from_le_bytes(*v))
}

fn read_u32_le(b: &mut &[u8]) -> io::Result<u32> {
    let (v, rest) = b.split_first_chunk::<4>().ok_or_else(invalid)?;
    *b = rest;
    Ok(u32::from_le_bytes(*v))
}

fn read_i64_le(b: &mut &[u8]) -> io::Result<i64> {
    let (v, rest) = b.split_first_chunk::<8>().ok_or_else(invalid)?;
    *b = rest;
    Ok(i64::from_le_bytes(*v))
}

fn read_u8(b: &mut &[u8]) -> io::Result<u8> {
    let (&v, rest) = b.split_first().ok_or_else(invalid)?;
    *b = rest;
    Ok(v)
}

fn decode_sample_batch<S: WalSeriesSlot>(
    mut b: &[u8],
    table: &mut [S],
    expected_seq: &mut u64,
    range: Option<(u64, u64)>,
    mut budget: Option<&mut ScanBudget<'_>>,
    out: &mut Scanned,
) -> io::Result<()> {
    let seq_base = read_u64_le(&mut b)?;
    let received_ns = read_u64_le(&mut b)?;
    let count = read_u32_le(&mut b)? as usize;
    let flags_byte = read_u8(&mut b)?;
    if count == 0 || flags_byte & 0x80 != 0 {
        return Err(invalid());
    }
    if (flags_byte & BATCH_ALL_EXPLICIT_TRUE != 0 && flags_byte & BATCH_ALL_EXPLICIT_FALSE != 0)
        || (flags_byte & BATCH_ALL_DOUBLE != 0 && flags_byte & BATCH_ALL_INT != 0)
    {
        return Err(invalid());
    }
    if *expected_seq != 0 && seq_base != *expected_seq {
        return Err(invalid());
    }
    let last_seq = seq_base.checked_add(count as u64 - 1).ok_or_else(invalid)?;

    // Budget temporary column decode vectors (`sids`, `events`, `starts`, `sample_flags`)
    // simultaneously with the live `payload` buffer BEFORE allocating them, even if rows
    // will later be filtered out of range.
    let per_row = size_of::<usize>()
        + 8
        + 8
        + if flags_byte & BATCH_ALL_FLAGS_ZERO != 0 {
            0
        } else {
            4
        };
    let temp_bytes = count.saturating_mul(per_row);
    if let Some(bd) = budget.as_deref_mut()
        && !bd.reserve_temp(temp_bytes)
    {
        out.exhausted = true;
        return Ok(());
    }
    let res = decode_sample_batch_body(
        b,
        table,
        expected_seq,
        seq_base,
        last_seq,
        received_ns,
        count,
        flags_byte,
        range,
        budget.as_deref_mut(),
        out,
    );
    if let Some(bd) = budget {
        bd.release_temp(temp_bytes);
    }
    res
}

#[allow(clippy::too_many_arguments)]
fn decode_sample_batch_body<S: WalSeriesSlot>(
    mut b: &[u8],
    table: &mut [S],
    expected_seq: &mut u64,
    seq_base: u64,
    last_seq: u64,
    received_ns: u64,
    count: usize,
    flags_byte: u8,
    range: Option<(u64, u64)>,
    mut budget: Option<&mut ScanBudget<'_>>,
    out: &mut Scanned,
) -> io::Result<()> {
    // Series IDs.
    let sid_bytes_len = count.checked_mul(4).ok_or_else(invalid)?;
    let (sid_bytes, rest) = b.split_at_checked(sid_bytes_len).ok_or_else(invalid)?;
    b = rest;
    let mut sids = Vec::with_capacity(count);
    for chunk in sid_bytes.chunks_exact(4) {
        let sid = u32::from_le_bytes(chunk.try_into().unwrap()) as usize;
        if sid >= table.len() {
            return Err(invalid());
        }
        sids.push(sid);
    }

    // Event timestamps.
    let first_event = read_u64_le(&mut b)?;
    let mut events = Vec::with_capacity(count);
    events.push(first_event);
    let mut batch_min = first_event;
    let mut batch_max = first_event;
    if flags_byte & BATCH_COMMON_EVENT != 0 {
        events.resize(count, first_event);
    } else {
        let mut prev = first_event;
        for _ in 1..count {
            let d = codec::unzig(get(&mut b)?).cast_unsigned();
            prev = prev.wrapping_add(d);
            batch_min = batch_min.min(prev);
            batch_max = batch_max.max(prev);
            events.push(prev);
        }
    }

    // Start timestamps.
    let first_start = read_u64_le(&mut b)?;
    let mut starts = Vec::with_capacity(count);
    starts.push(first_start);
    if flags_byte & BATCH_COMMON_START != 0 {
        starts.resize(count, first_start);
    } else {
        let mut prev = first_start;
        for _ in 1..count {
            let d = codec::unzig(get(&mut b)?).cast_unsigned();
            prev = prev.wrapping_add(d);
            starts.push(prev);
        }
    }

    // Explicit time flags.
    let explicit_bits: Option<&[u8]> = if flags_byte & BATCH_ALL_EXPLICIT_TRUE != 0
        || flags_byte & BATCH_ALL_EXPLICIT_FALSE != 0
    {
        None
    } else {
        let byte_len = count.div_ceil(8);
        let (bits, rest) = b.split_at_checked(byte_len).ok_or_else(invalid)?;
        b = rest;
        let rem_bits = count % 8;
        if rem_bits != 0 && (bits[byte_len - 1] >> rem_bits) != 0 {
            return Err(invalid());
        }
        Some(bits)
    };

    // Sample flags.
    let mut sample_flags: Vec<u32> = Vec::new();
    if flags_byte & BATCH_ALL_FLAGS_ZERO == 0 {
        sample_flags.reserve(count);
        for _ in 0..count {
            let fl = u32::try_from(get(&mut b)?).map_err(|_| invalid())?;
            sample_flags.push(fl);
        }
    }

    // Values.
    let mut decoded_rows: Vec<(usize, Record)> = Vec::new();
    let all_double = flags_byte & BATCH_ALL_DOUBLE != 0;
    let all_int = flags_byte & BATCH_ALL_INT != 0;

    if all_double {
        let val_bytes_len = count.checked_mul(8).ok_or_else(invalid)?;
        let (val_bytes, rest) = b.split_at_checked(val_bytes_len).ok_or_else(invalid)?;
        b = rest;
        if !b.is_empty() {
            return Err(invalid());
        }
        for i in 0..count {
            let sid = sids[i];
            let event_ns = events[i];
            let fl = if sample_flags.is_empty() {
                0
            } else {
                sample_flags[i]
            };
            let bits = u64::from_le_bytes(val_bytes[i * 8..i * 8 + 8].try_into().unwrap());
            let want_time = range.is_none_or(|(lo, hi)| (lo..=hi).contains(&event_ns));
            if want_time && let Some(series) = table[sid].series() {
                let explicit_time = match explicit_bits {
                    Some(bits) => (bits[i / 8] >> (i % 8)) & 1 != 0,
                    None => flags_byte & BATCH_ALL_EXPLICIT_TRUE != 0,
                };
                let sample = Sample {
                    series: Arc::clone(series),
                    start_ns: starts[i],
                    event_ns,
                    received_ns,
                    explicit_time,
                    flags: fl,
                    value: V::Double(bits),
                };
                if !sample.valid() {
                    return Err(invalid());
                }
                let rec = Record {
                    sequence: seq_base + i as u64,
                    sample,
                };
                if let Some(bd) = budget.as_deref_mut()
                    && !bd.charge_row(&rec)
                {
                    out.exhausted = true;
                    return Ok(());
                }
                decoded_rows.push((sid, rec));
            }
        }
    } else if all_int {
        let val_bytes_len = count.checked_mul(8).ok_or_else(invalid)?;
        let (val_bytes, rest) = b.split_at_checked(val_bytes_len).ok_or_else(invalid)?;
        b = rest;
        if !b.is_empty() {
            return Err(invalid());
        }
        for i in 0..count {
            let sid = sids[i];
            let event_ns = events[i];
            let fl = if sample_flags.is_empty() {
                0
            } else {
                sample_flags[i]
            };
            let val = i64::from_le_bytes(val_bytes[i * 8..i * 8 + 8].try_into().unwrap());
            let want_time = range.is_none_or(|(lo, hi)| (lo..=hi).contains(&event_ns));
            if want_time && let Some(series) = table[sid].series() {
                let explicit_time = match explicit_bits {
                    Some(bits) => (bits[i / 8] >> (i % 8)) & 1 != 0,
                    None => flags_byte & BATCH_ALL_EXPLICIT_TRUE != 0,
                };
                let sample = Sample {
                    series: Arc::clone(series),
                    start_ns: starts[i],
                    event_ns,
                    received_ns,
                    explicit_time,
                    flags: fl,
                    value: V::Int(val),
                };
                if !sample.valid() {
                    return Err(invalid());
                }
                let rec = Record {
                    sequence: seq_base + i as u64,
                    sample,
                };
                if let Some(bd) = budget.as_deref_mut()
                    && !bd.charge_row(&rec)
                {
                    out.exhausted = true;
                    return Ok(());
                }
                decoded_rows.push((sid, rec));
            }
        }
    } else {
        for i in 0..count {
            let tag = read_u8(&mut b)?;
            let value = match tag {
                0 => V::Stale,
                1 => V::Int(read_i64_le(&mut b)?),
                2 => V::Double(read_u64_le(&mut b)?),
                3 => binary::histogram(
                    &mut b,
                    Kind::Explicit(vela_core::raw::Temporality::Cumulative),
                )?,
                4 => binary::histogram(
                    &mut b,
                    Kind::Exponential(vela_core::raw::Temporality::Cumulative),
                )?,
                _ => return Err(invalid()),
            };
            let sid = sids[i];
            let event_ns = events[i];
            let want_time = range.is_none_or(|(lo, hi)| (lo..=hi).contains(&event_ns));
            if want_time && let Some(series) = table[sid].series() {
                let fl = if sample_flags.is_empty() {
                    0
                } else {
                    sample_flags[i]
                };
                let explicit_time = match explicit_bits {
                    Some(bits) => (bits[i / 8] >> (i % 8)) & 1 != 0,
                    None => flags_byte & BATCH_ALL_EXPLICIT_TRUE != 0,
                };
                let sample = Sample {
                    series: Arc::clone(series),
                    start_ns: starts[i],
                    event_ns,
                    received_ns,
                    explicit_time,
                    flags: fl,
                    value,
                };
                if !sample.valid() {
                    return Err(invalid());
                }
                let rec = Record {
                    sequence: seq_base + i as u64,
                    sample,
                };
                if let Some(bd) = budget.as_deref_mut()
                    && !bd.charge_row(&rec)
                {
                    out.exhausted = true;
                    return Ok(());
                }
                decoded_rows.push((sid, rec));
            }
        }
        if !b.is_empty() {
            return Err(invalid());
        }
    }

    // Commit batch to `out` only after the entire batch validated cleanly.
    if out.first_seq == 0 {
        out.first_seq = seq_base;
    }
    out.last_seq = last_seq;
    out.total_count = out.total_count.saturating_add(count as u64);
    out.min_ns = out.min_ns.min(batch_min);
    out.max_ns = out.max_ns.max(batch_max);
    *expected_seq = last_seq.checked_add(1).ok_or_else(invalid)?;

    for (sid, row) in decoded_rows {
        if table[sid].mark_used()
            && let Some(s) = table[sid].series()
        {
            out.selected_series.push(Arc::clone(s));
        }
        out.rows.push(row);
    }
    Ok(())
}

fn decode_losses(mut b: &[u8], out: &mut Vec<Loss>) -> io::Result<()> {
    let count = usize::try_from(get(&mut b)?).map_err(|_| invalid())?;
    if count == 0 || count > 4096 {
        return Err(invalid());
    }
    let mut parsed = Vec::with_capacity(count);
    for _ in 0..count {
        let slen = usize::try_from(get(&mut b)?).map_err(|_| invalid())?;
        let (sbytes, rest) = b.split_at_checked(slen).ok_or_else(invalid)?;
        b = rest;
        let source = std::str::from_utf8(sbytes)
            .map_err(|_| invalid())?
            .to_owned();

        let clen = usize::try_from(get(&mut b)?).map_err(|_| invalid())?;
        let (cbytes, rest) = b.split_at_checked(clen).ok_or_else(invalid)?;
        b = rest;
        let cause = std::str::from_utf8(cbytes)
            .map_err(|_| invalid())?
            .to_owned();

        let from_ns = read_u64_le(&mut b)?;
        let through_ns = read_u64_le(&mut b)?;
        let loss_count = read_u64_le(&mut b)?;
        parsed.push(Loss {
            source,
            cause,
            from_ns,
            through_ns,
            count: loss_count,
        });
    }
    if !b.is_empty() {
        return Err(invalid());
    }
    out.extend(parsed);
    Ok(())
}
