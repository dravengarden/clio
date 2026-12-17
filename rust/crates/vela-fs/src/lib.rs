//! Vela local log store (`LogFs`).
//!
//! Modelled on journald and `VictoriaMetrics`: append-only plain NDJSON files,
//! immutable zstd segments completed by an index rename, no write-ahead log,
//! startup removes incomplete work, damaged segments are skipped and reported.
//! One owner process (holding `owner.lock`) writes a directory; readers take no
//! locks. Legacy (0.1) directories (`active.jsonl`, `seg-<min>-<max>-<seq>`) stay
//! readable.
//! See `docs/design/storage.md`.

pub mod assertions;
mod blocks;
pub mod bloom;
mod checks;
pub mod compute;
mod discovery;
pub mod frontier;
pub use discovery::{check_log_root, stream_inside, visit_log_streams};
pub mod fs_security;
mod layout;
mod metrics;
pub mod pins;
mod prefilter;
pub mod raw;
mod store;
mod writer;

pub use bloom::BloomIndex;
pub use checks::{Verification, VerifyReport, verify_dir};
pub use fs_security::EvidenceAccess;
pub use layout::{Listing, Source, list as list_dir};
pub use metrics::{
    Coverage, EmitReport, HistogramSummary, INTERVAL_SCHEMA_V2, IntervalFile, IntervalState,
    IntervalStatus, JobRecord, METRICS_LOSS_FILE, MetricJob, MetricLossLedger, MetricsQuery,
    MetricsReport, OTLP_INGEST_JOB_HASH, SeriesSummary, emit_metrics, ensure_otlp_job_record,
    ensure_otlp_job_record_locked, ensure_otlp_job_record_locked_checked, is_otlp_emitter_dir,
    lock_metrics_emitter, metric_minute, metric_minute_paced, normalize_legacy_otlp_point,
    publish_rule, read_metric_loss_ledger, read_metrics, valid_interval, validate_otlp_job_record,
    write_metric_loss_ledger,
};
pub use store::LogFsStore;
pub use store::{
    LogPosition, MAX_RECORD_LINE_BYTES, evict_oldest_raw_locked,
    evict_oldest_raw_with_delta_and_lock, evict_oldest_raw_with_delta_and_lock_access,
    evict_oldest_raw_with_lock, evict_oldest_segment_locked,
    evict_oldest_segment_with_delta_and_lock, evict_oldest_segment_with_delta_and_lock_access,
    evict_oldest_segment_with_lock, has_committed_stream_data, is_legacy_stream_dir,
    list_evictable_segments_dir, oldest_evictable_raw_dir, oldest_evictable_segment_dir,
    reclaimable_stream_bytes, reconcile_dormant_indexless_segments, retain_unopened_age_only,
    retain_unopened_age_only_with_access, stream_has_watermark, stream_watermark_covers,
    try_lock_stream_dir,
};
pub use writer::{
    AsyncLogWriter, DiskBudgetGuard, DiskBudgetHook, Logger, WriteOutcome, WriterOptions,
    WriterStats,
};

use prefilter::LinePrefilter;
pub use prefilter::Need;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use std::io::{self, BufRead, BufReader};
use std::ops::ControlFlow;
use std::path::Path;
use std::time::{SystemTime, UNIX_EPOCH};
use thiserror::Error;
use vela_core::{DecodedLine, LineDecoder, QuerySpec, Row, Severity, SinkHealth};

pub const POLICY_FILE: &str = "policy.json";
const MAX_SAMPLES_PER_GROUP: usize = 4096;
pub const MAX_AGGREGATE_GROUPS: usize = 1024;

#[derive(Debug, Error)]
pub enum FsError {
    #[error("i/o error: {0}")]
    Io(#[from] io::Error),
    #[error("json error: {0}")]
    Json(#[from] serde_json::Error),
    #[error("invalid policy: {0}")]
    InvalidPolicy(&'static str),
    #[error("stream is owned by another process")]
    StreamBusy,
    #[error("invalid metric job: {0}")]
    InvalidJob(String),
    #[error("emitter `{0}` was created with a different job definition; use a new emitter id")]
    JobChanged(String),
    #[error(
        "legacy (0.1) directory: this version only reads it; stop the 0.1 writer and write to a new directory"
    )]
    LegacyLayout,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Policy {
    pub retain_seconds: u64,
    pub rotate_seconds: u64,
    pub segment_bytes: u64,
    pub max_bytes: u64,
    pub zstd_level: i32,
}

impl Default for Policy {
    fn default() -> Self {
        Self {
            retain_seconds: 72 * 3600,
            rotate_seconds: 3600,
            segment_bytes: 8 * 1024 * 1024,
            max_bytes: 512 * 1024 * 1024,
            zstd_level: 3,
        }
    }
}

impl Policy {
    pub fn validate(&self) -> Result<(), FsError> {
        if self.retain_seconds < 60 {
            return Err(FsError::InvalidPolicy("retain_seconds must be >= 60"));
        }
        if self.rotate_seconds == 0 || self.rotate_seconds > self.retain_seconds {
            return Err(FsError::InvalidPolicy(
                "rotate_seconds must be in 1..=retain_seconds",
            ));
        }
        if self.segment_bytes < 4096 || self.segment_bytes > 256 * 1024 * 1024 {
            return Err(FsError::InvalidPolicy(
                "segment_bytes must be in 4096..=268435456",
            ));
        }
        if self.max_bytes < self.segment_bytes * 2 {
            return Err(FsError::InvalidPolicy(
                "max_bytes must be >= 2 * segment_bytes",
            ));
        }
        if !(1..=19).contains(&self.zstd_level) {
            return Err(FsError::InvalidPolicy("zstd_level must be in 1..=19"));
        }
        Ok(())
    }
}

/// Segment index version with strict unresolved-definition validation, checksummed Bloom indexes,
/// and empty-string presence compatibility across `trace_id`/`span_id`/`code`/`event_name` (R9#19, R10#25, R12#12).
pub(crate) const CURRENT_INDEX_VERSION: u8 = 6;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SegmentMeta {
    // Load only on demand to avoid retaining catalogs for an entire stream.
    #[serde(skip_deserializing, skip_serializing_if = "Option::is_none")]
    pub catalog: Option<compute::Catalog>,
    pub version: u8,
    pub file: String,
    pub min_ts_ms: u64,
    pub max_ts_ms: u64,
    pub record_count: u64,
    pub raw_bytes: u64,
    pub compressed_bytes: u64,
    pub level_counts: BTreeMap<String, u64>,
    pub services: Vec<String>,
    /// True if at least one record in this segment carries a non-empty `trace_id`.
    #[serde(default)]
    pub has_traces: bool,
    /// True if at least one record in this segment carries a non-empty `span_id`.
    #[serde(default)]
    pub has_spans: bool,
    /// True if at least one record in this segment carries a `code` or `event_name`.
    #[serde(default)]
    pub has_codes: bool,
    /// Compact Bloom filter over lowercased `trace_id` values present in this segment.
    #[serde(
        default,
        deserialize_with = "deserialize_opt_bloom",
        skip_serializing_if = "Option::is_none"
    )]
    pub trace_bloom: Option<BloomIndex>,
    /// Compact Bloom filter over lowercased `span_id` values present in this segment.
    #[serde(
        default,
        deserialize_with = "deserialize_opt_bloom",
        skip_serializing_if = "Option::is_none"
    )]
    pub span_bloom: Option<BloomIndex>,
    /// Compact Bloom filter over `code` and `event_name` values present in this segment.
    #[serde(
        default,
        deserialize_with = "deserialize_opt_bloom",
        skip_serializing_if = "Option::is_none"
    )]
    pub code_bloom: Option<BloomIndex>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub search: Option<Box<bloom::SearchIndex>>,
    /// 128-bit digest binding this index to its `.jsonl.zst` payload's length and full contents (R14#10).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub payload_tag: Option<String>,
    /// The verified block index, if this was read from it instead.
    #[serde(skip)]
    pub(crate) blocks: Option<std::sync::Arc<blocks::Blocks>>,
    /// 64-bit integrity checksum over the entire `SegmentMeta` (version, generation filename,
    /// timestamps, counts, services, presence flags, Bloom digests, and `payload_tag`) (R14#10).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub meta_checksum: Option<u64>,
}

/// Stream the complete compressed payload through the same tag function
/// for pre-pruning verification and for fused decompression.
struct TaggedFile {
    file: std::fs::File,
    len: u64,
    read: u64,
    h1: u64,
    h2: u64,
}
impl TaggedFile {
    fn open(path: &Path) -> io::Result<Self> {
        let file = fs_security::open_regular_file_read(path)?;
        let len = file.metadata()?.len();
        let mut tag = Self {
            file,
            len,
            read: 0,
            h1: 0xcbf2_9ce4_8422_2325 ^ 0x7061_796c_6f61_6431,
            h2: 0x8422_2325_cbf2_9ce4 ^ 0x7061_796c_6f61_6432,
        };
        tag.mix(&len.to_le_bytes());
        Ok(tag)
    }
    fn mix(&mut self, bytes: &[u8]) {
        for &b in bytes {
            self.h1 ^= u64::from(b);
            self.h1 = self.h1.wrapping_mul(0x0100_0000_01b3);
            self.h2 = self.h2.rotate_left(7) ^ u64::from(b);
            self.h2 = self.h2.wrapping_mul(0x9e37_79b9_7f4a_7c15);
        }
    }
    /// Mix one block of equal size into each lane.
    fn mix_blocks(lanes: &mut [&mut Self; TAG_LANES], blocks: &[u8]) {
        let size = blocks.len() / TAG_LANES;
        let (a, rest) = blocks.split_at(size);
        let (b, rest) = rest.split_at(size);
        let (c, d) = rest.split_at(size);
        let mut h1 = lanes.each_ref().map(|lane| lane.h1);
        let mut h2 = lanes.each_ref().map(|lane| lane.h2);
        for (((&a, &b), &c), &d) in a.iter().zip(b).zip(c).zip(d) {
            for (lane, byte) in [a, b, c, d].into_iter().enumerate() {
                let byte = u64::from(byte);
                h1[lane] = (h1[lane] ^ byte).wrapping_mul(0x0100_0000_01b3);
                h2[lane] = (h2[lane].rotate_left(7) ^ byte).wrapping_mul(0x9e37_79b9_7f4a_7c15);
            }
        }
        for (lane, (h1, h2)) in lanes.iter_mut().zip(h1.into_iter().zip(h2)) {
            lane.h1 = h1;
            lane.h2 = h2;
        }
    }
    fn finish(mut self) -> io::Result<(u64, String)> {
        #[cfg(test)]
        TAGS_COMPUTED.set(TAGS_COMPUTED.get() + 1);
        io::copy(&mut self, &mut io::sink())?;
        if self.read != self.len {
            return Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "segment size changed while computing payload tag",
            ));
        }
        Ok((self.len, format!("{:016x}{:016x}", self.h1, self.h2)))
    }
}
impl io::Read for TaggedFile {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        let n = self.file.read(buf)?;
        self.mix(&buf[..n]);
        self.read += n as u64;
        Ok(n)
    }
}
#[cfg(test)]
thread_local! {
    /// Whole payloads read by this thread.
    pub(crate) static TAGS_COMPUTED: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

pub(crate) fn compute_payload_tag(path: &Path) -> io::Result<(u64, String)> {
    TaggedFile::open(path)?.finish()
}

/// Files whose payload tags are computed together.
const TAG_LANES: usize = 4;

/// The same tags as [`compute_payload_tag`], for several files at a time. Each
/// step of a tag waits for the previous one, so a processor has room to advance
/// other files meanwhile. This takes one thread.
fn compute_payload_tags(paths: &[&Path]) -> Vec<io::Result<(u64, String)>> {
    use std::io::Read as _;
    const BLOCK: usize = 64 * 1024;
    let mut tags = Vec::with_capacity(paths.len());
    let mut blocks = vec![0_u8; TAG_LANES * BLOCK];
    for group in paths.chunks(TAG_LANES) {
        let mut files: Vec<_> = group.iter().map(|path| TaggedFile::open(path)).collect();
        if let [Ok(a), Ok(b), Ok(c), Ok(d)] = files.as_mut_slice() {
            let mut lanes = [a, b, c, d];
            // Unequal ends, short reads and errors are left to `finish`.
            while lanes
                .iter()
                .all(|f| f.len - f.read.min(f.len) >= BLOCK as u64)
            {
                let mut full = true;
                for (file, block) in lanes.iter_mut().zip(blocks.chunks_exact_mut(BLOCK)) {
                    full &= file.file.read_exact(block).is_ok();
                }
                if !full {
                    // The file shrank. Its length no longer matches `read`.
                    break;
                }
                TaggedFile::mix_blocks(&mut lanes, &blocks);
                for file in &mut lanes {
                    file.read += BLOCK as u64;
                }
            }
        }
        tags.extend(files.into_iter().map(|file| file?.finish()));
    }
    tags
}

fn deserialize_opt_bloom<'de, D>(deserializer: D) -> Result<Option<BloomIndex>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    // A wrong-typed or checksum-corrupt Bloom object must NEVER fail sidecar deserialization
    // or silently prune rows; fail open to `None` so the segment payload stays readable (R11#6).
    let raw: Option<serde_json::Value> = Option::deserialize(deserializer)?;
    let Some(val) = raw else {
        return Ok(None);
    };
    Ok(serde_json::from_value::<BloomIndex>(val)
        .ok()
        .filter(BloomIndex::is_valid))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum MetaTrust {
    Trusted,
    LegacyUnsealed,
    IntegrityMismatch,
}

impl SegmentMeta {
    /// Compute the canonical 64-bit integrity checksum over all index fields (R14#10).
    #[must_use]
    pub(crate) fn compute_meta_checksum(&self) -> u64 {
        let mut h: u64 = 0xcbf2_9ce4_8422_2325 ^ 0x6964_786d_6574_6135;
        let feed = |h: &mut u64, bytes: &[u8]| {
            for &b in bytes {
                *h ^= u64::from(b);
                *h = h.wrapping_mul(0x0100_0000_01b3);
            }
        };
        let feed_str = |h: &mut u64, s: &str| {
            feed(h, &(s.len() as u64).to_le_bytes());
            feed(h, s.as_bytes());
        };
        feed(&mut h, &[self.version]);
        feed_str(&mut h, &self.file);
        feed(&mut h, &self.min_ts_ms.to_le_bytes());
        feed(&mut h, &self.max_ts_ms.to_le_bytes());
        feed(&mut h, &self.record_count.to_le_bytes());
        feed(&mut h, &self.raw_bytes.to_le_bytes());
        feed(&mut h, &self.compressed_bytes.to_le_bytes());
        feed(&mut h, &(self.level_counts.len() as u64).to_le_bytes());
        for (k, v) in &self.level_counts {
            feed_str(&mut h, k);
            feed(&mut h, &v.to_le_bytes());
        }
        feed(&mut h, &(self.services.len() as u64).to_le_bytes());
        for s in &self.services {
            feed_str(&mut h, s);
        }
        feed(
            &mut h,
            &[
                u8::from(self.has_traces),
                u8::from(self.has_spans),
                u8::from(self.has_codes),
            ],
        );
        // Preserve the exact v5 byte sequence, including absence of any extension marker.
        if self.version == 6 {
            match self.search.as_deref() {
                Some(index) => feed(&mut h, &[1, index.tokenizer, index.width]),
                None => feed(&mut h, &[0]),
            }
        }
        let search = self.search.iter().flat_map(|s| s.filters());
        for b in [&self.trace_bloom, &self.span_bloom, &self.code_bloom]
            .into_iter()
            .chain(search)
        {
            match b {
                Some(bl) => {
                    feed(&mut h, &[1]);
                    feed(&mut h, &[bl.k]);
                    feed(&mut h, &bl.bits.to_le_bytes());
                    feed(&mut h, &bl.checksum.to_le_bytes());
                    feed_str(&mut h, &bl.data);
                }
                None => feed(&mut h, &[0]),
            }
        }
        match self.payload_tag.as_deref() {
            Some(tag) => {
                feed(&mut h, &[1]);
                feed_str(&mut h, tag);
            }
            None => feed(&mut h, &[0]),
        }
        h
    }

    /// Seal `payload_tag` and `meta_checksum` against the finalized compressed file `seg_path`.
    pub fn seal_for_segment(&mut self, seg_path: &Path) -> io::Result<()> {
        let (len, tag) = compute_payload_tag(seg_path)?;
        self.compressed_bytes = len;
        self.payload_tag = Some(tag);
        self.meta_checksum = Some(self.compute_meta_checksum());
        if let Some(c) = &mut self.catalog {
            c.seal(self.meta_checksum.unwrap());
        }
        Ok(())
    }

    /// Classify sidecar metadata trust so legacy unsealed segments fail open cleanly while
    /// sealed/current segments with integrity mismatches report partial coverage (R14#10, R16#21).
    #[must_use]
    pub(crate) fn trust_for(&self, seg_path: &Path) -> MetaTrust {
        self.trust_with(seg_path, || compute_payload_tag(seg_path))
    }
    /// [`Self::trust_for`] for several segments, in order.
    fn trust_for_all(segments: &[(&Self, &Path)]) -> Vec<MetaTrust> {
        let tagged: Vec<&Path> = segments
            .iter()
            .filter(|(meta, _)| meta.payload_tag.is_some())
            .map(|(_, path)| *path)
            .collect();
        let mut tags = compute_payload_tags(&tagged).into_iter();
        segments
            .iter()
            .map(|(meta, path)| {
                let tag = meta.payload_tag.as_ref().and_then(|_| tags.next());
                meta.trust_with(path, || {
                    tag.unwrap_or_else(|| Err(io::ErrorKind::NotFound.into()))
                })
            })
            .collect()
    }

    fn trust_with(
        &self,
        seg_path: &Path,
        tag: impl FnOnce() -> io::Result<(u64, String)>,
    ) -> MetaTrust {
        if self.version < 5 && self.meta_checksum.is_none() && self.payload_tag.is_none() {
            return MetaTrust::LegacyUnsealed;
        }
        if !matches!(self.version, 5 | CURRENT_INDEX_VERSION) {
            return MetaTrust::IntegrityMismatch;
        }
        if let Some(search) = &self.search
            && (self.version != 6 || !search.valid())
        {
            return MetaTrust::IntegrityMismatch;
        }
        if seg_path.file_name().and_then(|n| n.to_str()) != Some(self.file.as_str()) {
            return MetaTrust::IntegrityMismatch;
        }
        let Some(expected_cksum) = self.meta_checksum else {
            return MetaTrust::IntegrityMismatch;
        };
        if expected_cksum != self.compute_meta_checksum() {
            return MetaTrust::IntegrityMismatch;
        }
        let Some(expected_tag) = self.payload_tag.as_deref() else {
            return MetaTrust::IntegrityMismatch;
        };
        if tag().is_ok_and(|(len, tag)| len == self.compressed_bytes && tag == expected_tag) {
            MetaTrust::Trusted
        } else {
            MetaTrust::IntegrityMismatch
        }
    }

    /// Return `true` only when this sidecar matches the supported sealed index version, generation
    /// filename, full metadata integrity checksum, and observed compressed payload tag (R14#10).
    #[must_use]
    pub(crate) fn is_trusted_for(&self, seg_path: &Path) -> bool {
        self.trust_for(seg_path) == MetaTrust::Trusted
    }

    fn matches_query(&self, spec: &QuerySpec) -> bool {
        self.matches_base(spec) && self.matches_search(spec)
    }

    fn matches_search(&self, spec: &QuerySpec) -> bool {
        self.version != 6
            || self
                .search
                .as_ref()
                .is_none_or(|index| index.candidate(spec))
    }

    fn matches_base(&self, spec: &QuerySpec) -> bool {
        // Never prune pre-upgrade or unknown future index versions (R9#19, R10#25, R14#10).
        if !matches!(self.version, 5 | CURRENT_INDEX_VERSION) {
            return true;
        }
        if let Some(from) = spec.from_ms
            && self.max_ts_ms < from
        {
            return false;
        }
        if let Some(to) = spec.to_ms
            && self.min_ts_ms > to
        {
            return false;
        }
        if let Some(svc) = &spec.service
            && !(self.record_count > 0 && self.services.is_empty())
            && !self
                .services
                .iter()
                .any(|s| vela_core::service_matches(s, svc))
        {
            return false;
        }
        if let Some(min_lvl) = spec.min_level {
            let has_level = self
                .level_counts
                .iter()
                .any(|(name, &cnt)| cnt > 0 && Severity::parse(name).is_some_and(|s| s >= min_lvl));
            if !has_level {
                return false;
            }
        }
        if let Some(code) = &spec.code {
            if !self.has_codes {
                return false;
            }
            if let Some(bloom) = &self.code_bloom
                && !bloom.might_contain(code.as_bytes())
            {
                return false;
            }
        }
        if let Some(filter) = &spec.filter {
            let hints = filter.index_hints();
            if let Some(svcs) = &hints.services
                && !(self.record_count > 0 && self.services.is_empty())
                && (svcs.is_empty()
                    || !svcs
                        .iter()
                        .any(|want| self.services.iter().any(|have| have == want)))
            {
                return false;
            }
            if let Some(min_lvl) = hints.min_level {
                let has_level = self.level_counts.iter().any(|(name, &cnt)| {
                    cnt > 0 && Severity::parse(name).is_some_and(|s| s >= min_lvl)
                });
                if !has_level {
                    return false;
                }
            }
            if let Some(tids) = &hints.trace_ids {
                if tids.is_empty() || !self.has_traces {
                    return false;
                }
                if let Some(bloom) = &self.trace_bloom
                    && !tids.iter().any(|t| bloom.might_contain(t.as_bytes()))
                {
                    return false;
                }
            }
            if let Some(sids) = &hints.span_ids {
                if sids.is_empty() || !self.has_spans {
                    return false;
                }
                if let Some(bloom) = &self.span_bloom
                    && !sids.iter().any(|s| bloom.might_contain(s.as_bytes()))
                {
                    return false;
                }
            }
            if let Some(codes) = &hints.codes {
                if codes.is_empty() || !self.has_codes {
                    return false;
                }
                if let Some(bloom) = &self.code_bloom
                    && !codes.iter().any(|c| bloom.might_contain(c.as_bytes()))
                {
                    return false;
                }
            }
            if let Some(events) = &hints.event_names {
                if events.is_empty() || !self.has_codes {
                    return false;
                }
                if let Some(bloom) = &self.code_bloom
                    && !events.iter().any(|e| bloom.might_contain(e.as_bytes()))
                {
                    return false;
                }
            }
        }
        true
    }

    pub(crate) fn untrusted(file: String) -> Self {
        Self {
            version: 0,
            file,
            min_ts_ms: 0,
            max_ts_ms: 0,
            record_count: 0,
            raw_bytes: 0,
            compressed_bytes: 0,
            level_counts: BTreeMap::new(),
            services: Vec::new(),
            has_traces: true,
            has_spans: true,
            has_codes: true,
            trace_bloom: None,
            span_bloom: None,
            code_bloom: None,
            search: None,
            payload_tag: None,
            meta_checksum: None,
            blocks: None,
            catalog: None,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MaintainReport {
    pub rotated: bool,
    pub pruned_by_age: usize,
    pub pruned_by_bytes: usize,
    /// Another process owns the stream; it maintains the stream itself.
    #[serde(default)]
    pub owner_busy: bool,
    pub health: SinkHealth,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StoreStats {
    pub dir: String,
    pub policy: Policy,
    pub health: SinkHealth,
    pub total_records_in_cold: u64,
    pub total_raw_bytes_in_cold: u64,
    pub compression_ratio: f64,
    pub level_counts_in_cold: BTreeMap<String, u64>,
    pub services_in_cold: Vec<String>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct AggregateSpec {
    #[serde(default)]
    pub filter: QuerySpec,
    #[serde(default)]
    pub group_by: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub bucket_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub metric_field: Option<String>,
    #[serde(default = "default_top")]
    pub top: usize,
}

const fn default_top() -> usize {
    50
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NumericSummary {
    pub sum: f64,
    pub sum_exact: Option<String>,
    pub samples: u64,
    pub min: f64,
    pub max: f64,
    pub avg: f64,
    pub p50: f64,
    pub p95: f64,
    pub p99: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AggregateGroup {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub bucket_ms: Option<u64>,
    pub key: BTreeMap<String, String>,
    pub count: u64,
    pub error_count: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub metric: Option<NumericSummary>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AggregateResult {
    pub coverage: vela_core::Coverage,
    pub reasons: Vec<String>,
    pub truncated: bool,
    /// Matching rows omitted because their group could not be admitted.
    pub dropped_group_records: u64,
    pub scanned_records: u64,
    pub matched_records: u64,
    pub segments_scanned: usize,
    pub segments_pruned: usize,
    /// Segments skipped because they could not be decompressed (reported, not fatal).
    #[serde(default)]
    pub segments_unreadable: usize,
    pub groups: Vec<AggregateGroup>,
}

#[derive(Default)]
pub(crate) struct ScanCounts {
    pub(crate) scanned: usize,
    pub(crate) pruned: usize,
    pub(crate) unreadable: usize,
    /// Records that the prefilter excluded without decoding them.
    pub(crate) skipped_records: u64,
}

/// Visit every record of a directory once: segments whose index passes `keep`,
/// then active files. Each file is decoded with its own definitions (legacy rows
/// and `record` lines). The visitor gets the record and its stored line length. Unreadable
/// files are skipped and counted.
pub(crate) fn scan_lines(
    dir: &Path,
    keep: impl Fn(&SegmentMeta) -> bool,
    visit: impl FnMut(&Row, usize) -> ControlFlow<()>,
) -> Result<ScanCounts, FsError> {
    scan_lines_with_prefilter(dir, keep, None, |_, _| false, visit)
}

/// Decode `numbers`, some blocks of one segment, in that order. `wanted` can
/// still refuse a block when its turn comes, and `visit` gets the block and the
/// line number in the segment. Returns whether all blocks that were read are
/// intact, or breaks when `visit` does.
fn scan_blocks(
    blocks: &blocks::Blocks,
    numbers: impl Iterator<Item = usize>,
    prefilter: Option<&LinePrefilter<'_>>,
    skipped_records: &mut u64,
    mut wanted: impl FnMut(&blocks::Block) -> bool,
    mut visit: impl FnMut(Row, u64, usize) -> ControlFlow<()>,
) -> io::Result<(bool, ControlFlow<()>)> {
    let mut reader = blocks.reader()?;
    let mut decoder = LineDecoder::default();
    let mut filter = prefilter.map(|filter| filter.file((0, u64::MAX)));
    let mut intact = true;
    for number in numbers {
        let block = &blocks.parts[number];
        if !wanted(block) || !prefilter.is_none_or(|filter| filter.can_match(block)) {
            *skipped_records += block.records;
            continue;
        }
        let Ok(text) = reader.read(number) else {
            intact = false;
            continue;
        };
        if text.reset {
            decoder = LineDecoder::default();
            filter = prefilter.map(|filter| filter.file((0, u64::MAX)));
        }
        for line in text.definitions {
            if let Some(filter) = &mut filter {
                filter.line_might_match(line);
            }
            let _ = decoder.decode_classified(line);
        }
        if let Some(filter) = &mut filter {
            filter.enter((block.min_ts_ms, block.max_ts_ms));
        }
        for (at, line) in text.lines.lines().enumerate() {
            if line.is_empty() {
                continue;
            }
            if let Some(filter) = &mut filter
                && !filter.line_might_match(line)
            {
                *skipped_records += 1;
                continue;
            }
            match decoder.decode_classified(line) {
                DecodedLine::Empty | DecodedLine::Definition => {}
                DecodedLine::Row(row) => {
                    if visit(row, block.first_line + at as u64, line.len()).is_break() {
                        return Ok((intact, ControlFlow::Break(())));
                    }
                }
                // Sealing refuses both, so the index or the payload is wrong.
                DecodedLine::UnresolvedRow(row) => {
                    intact = false;
                    if visit(row, block.first_line + at as u64, line.len()).is_break() {
                        return Ok((intact, ControlFlow::Break(())));
                    }
                }
                DecodedLine::Corrupt => intact = false,
            }
        }
    }
    Ok((intact, ControlFlow::Continue(())))
}

/// [`scan_lines`], without what `selection` excludes, and without the blocks
/// that `counted` has already accounted for.
fn scan_lines_with_prefilter(
    dir: &Path,
    keep: impl Fn(&SegmentMeta) -> bool,
    selection: Option<(&QuerySpec, &LinePrefilter<'_>)>,
    mut counted: impl FnMut(&blocks::Blocks, &blocks::Block) -> bool,
    mut visit: impl FnMut(&Row, usize) -> ControlFlow<()>,
) -> Result<ScanCounts, FsError> {
    let prefilter = selection.map(|(_, filter)| filter);
    let listing = layout::list_for_query(dir, None)?;
    let mut counts = ScanCounts {
        unreadable: listing.unreadable,
        ..ScanCounts::default()
    };
    let mut line_bytes = Vec::with_capacity(4096);
    let mut trusts = std::collections::VecDeque::new();
    for (index, (path, meta)) in listing.segments.iter().enumerate() {
        if let Some(blocks) = &meta.blocks {
            let mut selected = match selection {
                _ if !keep(meta) => Vec::new(),
                Some((spec, _)) => blocks.select(spec),
                None => vec![true; blocks.parts.len()],
            };
            if !selected.contains(&true) {
                counts.pruned += 1;
                continue;
            }
            for (block, _) in blocks.parts.iter().zip(&selected).filter(|(_, s)| !**s) {
                counts.skipped_records += block.records;
            }
            for (block, selected) in blocks.parts.iter().zip(&mut selected) {
                *selected = *selected && !counted(blocks, block);
            }
            if !selected.contains(&true) {
                counts.scanned += 1;
                continue;
            }
            let numbers = (0..selected.len()).filter(|&number| selected[number]);
            let read = scan_blocks(
                blocks,
                numbers,
                prefilter.filter(|filter| filter.is_active()),
                &mut counts.skipped_records,
                |_| true,
                |row, _, len| visit(&row, len),
            );
            match read {
                Ok((intact, flow)) => {
                    counts.scanned += 1;
                    counts.unreadable += usize::from(!intact);
                    if flow.is_break() {
                        return Ok(counts);
                    }
                }
                // Removed by retention after listing: nothing to read.
                Err(err) if err.kind() == io::ErrorKind::NotFound => {}
                Err(_) => counts.unreadable += 1,
            }
            continue;
        }
        if trusts.is_empty() {
            let ahead: Vec<_> = listing.segments[index..]
                .iter()
                .filter(|(_, meta)| meta.blocks.is_none())
                .take(TAG_LANES)
                .map(|(path, meta)| (meta, path.as_path()))
                .collect();
            trusts.extend(SegmentMeta::trust_for_all(&ahead));
        }
        let trust = trusts.pop_front().unwrap_or(MetaTrust::IntegrityMismatch);
        let trusted_index = trust == MetaTrust::Trusted;
        // Never prune pre-upgrade, unknown-version, or integrity-mismatched segments (R10#25, R14#10).
        if trusted_index && !keep(meta) {
            counts.pruned += 1;
            continue;
        }
        let file = match fs_security::open_regular_file_read(path) {
            Ok(f) => f,
            // Removed by retention after listing: nothing to read.
            Err(err) if err.kind() == io::ErrorKind::NotFound => continue,
            Err(_) => {
                counts.unreadable += 1;
                continue;
            }
        };
        counts.scanned += 1;
        let Ok(zst) = zstd::stream::read::Decoder::new(file) else {
            counts.unreadable += 1;
            continue;
        };
        let use_prefilter = trusted_index && prefilter.is_some_and(LinePrefilter::is_active);
        let mut file_prefilter = prefilter
            .filter(|_| use_prefilter)
            .map(|filter| filter.file((meta.min_ts_ms, meta.max_ts_ms)));
        let mut reader = BufReader::with_capacity(SCAN_BUFFER_BYTES, zst);
        let mut decoder = LineDecoder::default();
        // Count a sealed-index integrity mismatch once for this segment even if its zstd stream
        // still parses cleanly (R16#21).
        let mut file_corrupt = trust == MetaTrust::IntegrityMismatch;
        loop {
            match read_bounded_line(&mut reader, &mut line_bytes, MAX_OFFLINE_LINE_BYTES) {
                Ok(None) => break,
                Ok(Some((_, true))) => {
                    file_corrupt = true;
                    continue;
                }
                Ok(Some((_, false))) => {}
                Err(_) => {
                    file_corrupt = true;
                    break;
                }
            }
            let Ok(line_str) = std::str::from_utf8(&line_bytes) else {
                file_corrupt = true;
                continue;
            };
            let line = line_str.trim_end_matches(['\r', '\n']);
            if line.is_empty() {
                continue;
            }
            if let Some(filter) = &mut file_prefilter
                && !filter.line_might_match(line)
            {
                counts.skipped_records += 1;
                continue;
            }
            match decoder.decode_classified(line) {
                DecodedLine::Empty | DecodedLine::Definition => {}
                DecodedLine::Row(rec) => {
                    if visit(&rec, line.len()).is_break() {
                        if file_corrupt {
                            counts.unreadable += 1;
                        }
                        return Ok(counts);
                    }
                }
                DecodedLine::UnresolvedRow(rec) => {
                    file_corrupt = true;
                    if visit(&rec, line.len()).is_break() {
                        counts.unreadable += 1;
                        return Ok(counts);
                    }
                }
                DecodedLine::Corrupt => {
                    file_corrupt = true;
                }
            }
        }
        if file_corrupt {
            counts.unreadable += 1;
        }
    }
    for path in &listing.actives {
        let sf = StoreFile {
            path: path.clone(),
            compressed: false,
            file_order: (0, 0),
            meta: None,
        };
        counts.scanned += 1;
        let mut decoder = LineDecoder::default();
        let mut filter = prefilter
            .filter(|filter| filter.is_active())
            .map(|filter| filter.file((0, u64::MAX)));
        let mut file_corrupt = false;
        let mut stopped = false;
        let ok = stream_store_file_lines(&sf, |line| {
            if stopped {
                return;
            }
            // Nobody has checked these lines yet, so skipping must not hide damage.
            if let Some(filter) = &mut filter
                && !filter.line_might_match(line)
                && decoder.is_intact_record(line)
            {
                counts.skipped_records += 1;
                return;
            }
            match decoder.decode_classified(line) {
                DecodedLine::Empty | DecodedLine::Definition => {}
                DecodedLine::Row(rec) => {
                    if visit(&rec, line.len()).is_break() {
                        stopped = true;
                    }
                }
                DecodedLine::UnresolvedRow(rec) => {
                    file_corrupt = true;
                    if visit(&rec, line.len()).is_break() {
                        stopped = true;
                    }
                }
                DecodedLine::Corrupt => {
                    file_corrupt = true;
                }
            }
        });
        if file_corrupt || !ok {
            counts.unreadable += 1;
        }
        if stopped {
            return Ok(counts);
        }
    }
    Ok(counts)
}

pub fn stats_dir(dir: impl AsRef<Path>) -> Result<StoreStats, FsError> {
    let dir = dir.as_ref();
    let policy_path = dir.join(POLICY_FILE);
    let policy = if policy_path.exists() {
        serde_json::from_slice(&fs_security::read_regular_file(&policy_path)?)?
    } else {
        Policy::default()
    };
    let health = dir_health(dir)?;
    let listing = layout::list(dir)?;
    let mut total_records_in_cold = 0_u64;
    let mut total_raw_bytes_in_cold = 0_u64;
    let mut total_comp = 0_u64;
    let mut level_counts_in_cold = BTreeMap::new();
    let mut services = BTreeSet::new();
    let mut health = health;
    for (path, meta) in &listing.segments {
        let actual_comp = std::fs::symlink_metadata(path)
            .ok()
            .filter(std::fs::Metadata::is_file)
            .map_or(0, |m| m.len());
        total_comp += actual_comp;
        if meta.is_trusted_for(path) {
            total_records_in_cold += meta.record_count;
            total_raw_bytes_in_cold += meta.raw_bytes;
            for (k, &v) in &meta.level_counts {
                *level_counts_in_cold.entry(k.clone()).or_insert(0) += v;
            }
            for s in &meta.services {
                services.insert(s.clone());
            }
        } else if let Some(scanned) = scan_untrusted_segment_stats(path) {
            total_records_in_cold += scanned.record_count;
            total_raw_bytes_in_cold += scanned.raw_bytes;
            for (k, v) in scanned.level_counts {
                *level_counts_in_cold.entry(k).or_insert(0) += v;
            }
            for s in scanned.services {
                services.insert(s);
            }
        } else {
            health.store_errors = health.store_errors.saturating_add(1);
        }
    }
    let compression_ratio = if total_comp > 0 {
        total_raw_bytes_in_cold as f64 / total_comp as f64
    } else {
        1.0
    };
    Ok(StoreStats {
        dir: dir.display().to_string(),
        policy,
        health,
        total_records_in_cold,
        total_raw_bytes_in_cold,
        compression_ratio,
        level_counts_in_cold,
        services_in_cold: services.into_iter().collect(),
    })
}

/// Run recovery, compression, and retention as the owner. If another process owns
/// the stream, it maintains it itself: report `owner_busy` and change nothing.
/// Preserves an existing stream's `reader_group` access policy without modifying
/// permissions before acquiring `owner.lock`.
pub fn maintain_dir(
    dir: impl AsRef<Path>,
    policy: Option<Policy>,
    now_ms: u64,
    force_rotate: bool,
) -> Result<MaintainReport, FsError> {
    let dir = dir.as_ref();
    let access = fs_security::detect_existing_dir_evidence_access(dir)?;
    maintain_dir_with_access(dir, policy, now_ms, force_rotate, access)
}

/// Run recovery, compression, and retention as the owner with an explicit [`EvidenceAccess`].
pub fn maintain_dir_with_access(
    dir: impl AsRef<Path>,
    policy: Option<Policy>,
    now_ms: u64,
    force_rotate: bool,
    access: EvidenceAccess,
) -> Result<MaintainReport, FsError> {
    let dir = dir.as_ref();
    match LogFsStore::open_with_access(dir, policy, access) {
        Ok(mut store) => store.maintain_report(now_ms, force_rotate),
        Err(FsError::StreamBusy) => Ok(MaintainReport {
            rotated: false,
            pruned_by_age: 0,
            pruned_by_bytes: 0,
            owner_busy: true,
            health: dir_health(dir)?,
        }),
        Err(err) => Err(err),
    }
}

/// Records plus what the scan could not read.
#[derive(Debug, Clone, Default)]
pub struct QueryReport {
    pub records: Vec<Row>,
    pub truncated: bool,
    /// Files that exist but could not be read or decompressed.
    pub unreadable: usize,
    /// The window reaches back into time already removed by retention.
    pub retention_gap: bool,
    pub pull_gap: bool,
    /// Highest timestamp (ms) among matching rows discarded due to `limit` or `max_bytes` (R9#21).
    pub discarded_max_ts: Option<u64>,
}

impl QueryReport {
    /// Some matching records may be missing (unreadable input or retention).
    #[must_use]
    pub fn incomplete(&self) -> bool {
        self.unreadable > 0 || self.retention_gap || self.pull_gap
    }
}

/// Sticky stream marker independent of event-time and segment pruning.
pub const PULL_GAP_FILE: &str = "pull.gap";
pub const PULL_GAP_REASON: &str = "journal pull gap (unknown time bounds)";
fn has_pull_gap(dir: &Path) -> bool {
    !matches!(dir.join(PULL_GAP_FILE).symlink_metadata(), Err(e) if e.kind() == std::io::ErrorKind::NotFound)
}

/// Newest effective time (ms) ever removed by retention, distinguishing absence from corruption (R15#13).
pub fn pruned_watermark_checked(dir: impl AsRef<Path>) -> Result<Option<u64>, FsError> {
    store::read_pruned_checked(dir.as_ref())
}

/// Newest effective time (ms) ever removed by retention, if any.
#[must_use]
pub fn pruned_watermark(dir: impl AsRef<Path>) -> Option<u64> {
    store::read_pruned(dir.as_ref())
}

pub fn query_dir(dir: impl AsRef<Path>, spec: &QuerySpec) -> Result<(Vec<Row>, bool), FsError> {
    let report = query_dir_report(dir, spec)?;
    Ok((report.records, report.truncated))
}

/// Estimate projected `Row` memory + JSON output size including expanded resource/scope fields (#9).
struct CountingWriter(usize);

impl io::Write for CountingWriter {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.0 = self.0.saturating_add(buf.len());
        Ok(buf.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

/// Exact serialized JSON byte length of a projected `Row` including JSON escaping (R7#16).
fn serialized_row_bytes(row: &Row) -> usize {
    let mut w = CountingWriter(0);
    let _ = serde_json::to_writer(&mut w, row);
    w.0
}

/// Total ordering key for rows independent of segment rotation boundaries (R9#20).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
struct RowRank {
    ts_ms: u64,
    file_order: (u8, u64),
    line_idx: usize,
}

/// The newest matching records, within the limits of a query.
struct Newest {
    limit: usize,
    max_bytes: usize,
    rows: Vec<(RowRank, Row, usize)>,
    held_bytes: usize,
    truncated: bool,
    /// Everything up to this rank is left out.
    discarded: Option<RowRank>,
}

impl Newest {
    fn new(spec: &QuerySpec) -> Self {
        Self {
            limit: if spec.limit == 0 { 200 } else { spec.limit },
            max_bytes: if spec.max_bytes == 0 {
                256 * 1024
            } else {
                spec.max_bytes
            },
            rows: Vec::new(),
            held_bytes: 0,
            truncated: false,
            discarded: None,
        }
    }

    fn offer(&mut self, rank: RowRank, row: Row) {
        if self.discarded.is_some_and(|cut| rank <= cut) {
            self.truncated = true;
            return;
        }
        let bytes = serialized_row_bytes(&row);
        self.held_bytes = self.held_bytes.saturating_add(bytes);
        self.rows.push((rank, row, bytes));
        if self.rows.len() >= self.limit.saturating_mul(2).max(64)
            || self.held_bytes > self.max_bytes.saturating_mul(2).max(64 * 1024)
        {
            self.compact();
        }
    }

    /// Keep only what still fits.
    fn compact(&mut self) {
        self.rows.sort_by_key(|(rank, _, _)| *rank);
        let mut sum = 0_usize;
        let mut keep_from = self.rows.len();
        while keep_from > self.rows.len().saturating_sub(self.limit) {
            sum = sum.saturating_add(self.rows[keep_from - 1].2.saturating_add(2));
            if sum > self.max_bytes {
                break;
            }
            keep_from -= 1;
        }
        if keep_from > 0 {
            self.truncated = true;
            self.discarded = self.discarded.max(Some(self.rows[keep_from - 1].0));
            self.rows.drain(..keep_from);
        }
        self.held_bytes = self.rows.iter().map(|(_, _, bytes)| *bytes).sum();
    }

    /// No record up to `ts_ms` can be kept, if it is older than those seen so
    /// far in the order of files and lines. Call [`Self::compact`] first.
    fn excludes(&self, ts_ms: u64) -> bool {
        self.discarded.is_some_and(|cut| ts_ms <= cut.ts_ms)
            || (self.rows.len() >= self.limit
                && self
                    .rows
                    .first()
                    .is_some_and(|(rank, _, _)| ts_ms <= rank.ts_ms))
    }
}

pub fn query_dir_report(dir: impl AsRef<Path>, spec: &QuerySpec) -> Result<QueryReport, FsError> {
    let dir = dir.as_ref();
    let listing = layout::list_for_query(dir, None)?;
    let mut unreadable = listing.unreadable;
    let newest = std::cell::RefCell::new(Newest::new(spec));
    let prefilter = LinePrefilter::from_query(spec);
    let files = newest_first_files(&listing);
    let mut trusts = std::collections::VecDeque::new();
    for (index, file) in files.iter().enumerate() {
        let file_order = file.file_order;
        if let Some(blocks) = file.meta.as_ref().and_then(|meta| meta.blocks.as_ref()) {
            let selected = blocks.select(spec);
            let read = scan_blocks(
                blocks,
                (0..selected.len()).rev().filter(|&n| selected[n]),
                prefilter.is_active().then_some(&prefilter),
                &mut 0,
                // Read on until it is certain that a record is left out.
                |block| {
                    let mut newest = newest.borrow_mut();
                    newest.compact();
                    !(newest.truncated && newest.excludes(block.max_ts_ms))
                },
                |row, line, _| {
                    if spec.matches(&row) {
                        let rank = RowRank {
                            ts_ms: row.ts_ms,
                            file_order,
                            line_idx: line as usize,
                        };
                        newest.borrow_mut().offer(rank, row);
                    }
                    ControlFlow::Continue(())
                },
            );
            match read {
                Ok((intact, _)) => unreadable += usize::from(!intact),
                Err(_) => unreadable += 1,
            }
            newest.borrow_mut().compact();
            continue;
        }
        let trust = if file.meta.is_some() {
            if trusts.is_empty() {
                let ahead: Vec<_> = files[index..]
                    .iter()
                    .filter_map(|file| Some((file.meta.as_ref()?, file.path.as_path())))
                    .filter(|(meta, _)| meta.blocks.is_none())
                    .take(TAG_LANES)
                    .collect();
                trusts.extend(SegmentMeta::trust_for_all(&ahead));
            }
            trusts.pop_front().unwrap_or(MetaTrust::IntegrityMismatch)
        } else {
            MetaTrust::LegacyUnsealed
        };
        let trusted = trust == MetaTrust::Trusted;
        if let Some(meta) = &file.meta
            && trusted
        {
            if !meta.matches_base(spec) {
                continue;
            }
            let mut newest = newest.borrow_mut();
            if newest.excludes(meta.max_ts_ms) {
                newest.truncated = true;
                continue;
            }
            // Keep v5 suffix truncation accounting even when v6 could
            // exclude an older generation without decoding it.
            if !meta.matches_search(spec) {
                continue;
            }
        }
        let mut file_prefilter = file
            .meta
            .as_ref()
            .filter(|_| file.compressed && trusted && prefilter.is_active())
            .map(|meta| prefilter.file((meta.min_ts_ms, meta.max_ts_ms)));
        let checked = file_prefilter.is_some();
        if !file.compressed && prefilter.is_active() {
            file_prefilter = Some(prefilter.file((0, u64::MAX)));
        }
        let mut decoder = LineDecoder::default();
        // Count a sealed-index integrity mismatch once for this segment even if remaining
        // zstd lines still parse cleanly (R16#21).
        let mut file_corrupt = trust == MetaTrust::IntegrityMismatch;
        let mut line_idx = 0_usize;
        let ok = stream_store_file_lines(file, |line| {
            let cur_line = line_idx;
            line_idx = line_idx.saturating_add(1);
            if let Some(filter) = &mut file_prefilter
                && !filter.line_might_match(line)
                // Nobody has checked the lines of an active file yet.
                && (checked || decoder.is_intact_record(line))
            {
                return;
            }
            match decoder.decode_classified(line) {
                DecodedLine::Empty | DecodedLine::Definition => {}
                DecodedLine::Row(r) | DecodedLine::UnresolvedRow(r) => {
                    if matches!(r.service.as_str(), "-" | "unknown") && decoder.unresolved() > 0 {
                        file_corrupt = true;
                    }
                    if spec.matches(&r) {
                        let rank = RowRank {
                            ts_ms: r.ts_ms,
                            file_order,
                            line_idx: cur_line,
                        };
                        newest.borrow_mut().offer(rank, r);
                    }
                }
                DecodedLine::Corrupt => {
                    file_corrupt = true;
                }
            }
        });
        if decoder.unresolved() > 0 {
            file_corrupt = true;
        }
        if file_corrupt || !ok {
            unreadable += 1;
        }
        newest.borrow_mut().compact();
    }
    let newest = newest.into_inner();
    Ok(QueryReport {
        records: newest.rows.into_iter().map(|(_, r, _)| r).collect(),
        truncated: newest.truncated,
        discarded_max_ts: newest.discarded.map(|r| r.ts_ms),
        ..gap_report(dir, spec, unreadable)
    })
}

/// A report without records that says what a scan of `dir` could not see.
fn gap_report(dir: &Path, spec: &QuerySpec, unreadable: usize) -> QueryReport {
    let (retention_gap, unreadable) = match pruned_watermark_checked(dir) {
        Ok(Some(pruned)) => (spec.from_ms.is_none_or(|from| from <= pruned), unreadable),
        Ok(None) => (false, unreadable),
        // Corrupt/unreadable `pruned.json` must never report complete coverage (R15#13).
        Err(_) => (false, unreadable + 1),
    };
    QueryReport {
        unreadable,
        retention_gap,
        pull_gap: has_pull_gap(dir),
        ..QueryReport::default()
    }
}

/// Show `visit` every record that matches `spec`, whatever `spec.limit` and
/// `spec.max_bytes` say, and keep none of them. Use this for rankings and
/// counts: [`query_dir_report`] only sees the newest records.
///
/// Sealed files come first, oldest first, then active files. Files can overlap
/// in time, so compare `ts_ms` where the order of records matters.
///
/// `need` lets the scan skip records that `visit` would ignore anyway.
pub fn visit_dir(
    dir: impl AsRef<Path>,
    spec: &QuerySpec,
    need: Need<'_>,
    visit: impl FnMut(&Row),
) -> Result<QueryReport, FsError> {
    let unreadable = scan_matching(dir.as_ref(), spec, need, visit)?;
    Ok(gap_report(dir.as_ref(), spec, unreadable))
}

/// [`visit_dir`], but return only the number of unreadable files.
pub(crate) fn scan_matching(
    dir: &Path,
    spec: &QuerySpec,
    need: Need<'_>,
    mut visit: impl FnMut(&Row),
) -> Result<usize, FsError> {
    let prefilter = LinePrefilter::from_query(spec).needing(need);
    let counts = scan_lines_with_prefilter(
        dir,
        |meta| meta.matches_query(spec),
        Some((spec, &prefilter)),
        |_, _| false,
        |row, _| {
            if spec.matches(row) {
                visit(row);
            }
            ControlFlow::Continue(())
        },
    )?;
    Ok(counts.unreadable)
}

/// One readable store file in newest-first order.
struct StoreFile {
    path: std::path::PathBuf,
    compressed: bool,
    file_order: (u8, u64),
    meta: Option<SegmentMeta>,
}

/// Store files newest first: store files by generation whether raw or
/// compressed, then legacy segments by time (the legacy `active.jsonl` is newest).
fn newest_first_files(listing: &layout::Listing) -> Vec<StoreFile> {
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
    let mut files: Vec<StoreFile> = listing
        .segments
        .iter()
        .map(|(p, m)| StoreFile {
            path: p.clone(),
            compressed: true,
            file_order: order(p, m.max_ts_ms),
            meta: Some(m.clone()),
        })
        .collect();
    files.extend(listing.actives.iter().map(|p| StoreFile {
        path: p.clone(),
        compressed: false,
        file_order: order(p, u64::MAX),
        meta: None,
    }));
    files.sort_by_key(|f| std::cmp::Reverse(f.file_order));
    files
}

/// One read covers many lines, so that few of them straddle two reads.
const SCAN_BUFFER_BYTES: usize = 64 * 1024;

/// Maximum single line size read by offline readers before draining and marking the file
/// unreadable, bounding per-line allocation against hostile or corrupt streams (R16#30).
const MAX_OFFLINE_LINE_BYTES: usize = 2 * 1024 * 1024;

/// Read a single newline-delimited line into `buf` without allocating more than `max_bytes + 1`.
/// Returns `Ok(None)` at EOF, `Ok(Some((bytes_consumed, oversized)))` otherwise. When `oversized`
/// is true, the remainder of the oversized line up to the next `\n` (or EOF) has been drained in
/// bounded chunks so subsequent lines remain aligned.
fn read_bounded_line(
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

/// The last `n` records, read newest file first so a small request does not
/// decompress the whole store.
fn stream_store_file_lines(file: &StoreFile, mut on_line: impl FnMut(&str)) -> bool {
    let stream_zstd = |path: &Path, on_line: &mut dyn FnMut(&str)| -> bool {
        let Ok(f) = fs_security::open_regular_file_read(path) else {
            return false;
        };
        let Ok(zst) = zstd::stream::read::Decoder::new(f) else {
            return false;
        };
        let mut reader = BufReader::with_capacity(SCAN_BUFFER_BYTES, zst);
        let mut buf = Vec::with_capacity(4096);
        let mut all_valid = true;
        loop {
            match read_bounded_line(&mut reader, &mut buf, MAX_OFFLINE_LINE_BYTES) {
                Ok(None) => return all_valid,
                Ok(Some((_, true))) => {
                    all_valid = false;
                }
                Ok(Some((_, false))) => match std::str::from_utf8(&buf) {
                    Ok(s) => {
                        let trimmed = s.trim_end_matches(['\r', '\n']);
                        if !trimmed.is_empty() {
                            on_line(trimmed);
                        }
                    }
                    Err(_) => all_valid = false,
                },
                Err(_) => return false,
            }
        }
    };

    if file.compressed {
        return stream_zstd(&file.path, &mut on_line);
    }
    match layout::open_active_bounded(&file.path) {
        Ok((bounded, expected_len)) => {
            let mut reader = BufReader::new(bounded);
            let mut buf = Vec::with_capacity(4096);
            let mut all_valid = true;
            let mut bytes_read = 0_u64;
            loop {
                match read_bounded_line(&mut reader, &mut buf, MAX_OFFLINE_LINE_BYTES) {
                    Ok(None) => {
                        if let Some(exp) = expected_len
                            && bytes_read != exp
                        {
                            return false;
                        }
                        return all_valid;
                    }
                    Ok(Some((n, true))) => {
                        bytes_read = bytes_read.saturating_add(n as u64);
                        all_valid = false;
                    }
                    Ok(Some((n, false))) => {
                        bytes_read = bytes_read.saturating_add(n as u64);
                        if buf.last() != Some(&b'\n') {
                            if expected_len.is_some() {
                                return false;
                            }
                            return all_valid;
                        }
                        buf.pop();
                        if buf.last() == Some(&b'\r') {
                            buf.pop();
                        }
                        match std::str::from_utf8(&buf) {
                            Ok(line) if !line.is_empty() => on_line(line),
                            Ok(_) => {}
                            Err(_) => all_valid = false,
                        }
                    }
                    Err(_) => return false,
                }
            }
        }
        Err(err) if err.kind() == io::ErrorKind::NotFound => {
            let Some(seg) = layout::segment_for_active(&file.path) else {
                return false;
            };
            stream_zstd(&seg, &mut on_line)
        }
        Err(_) => false,
    }
}

pub fn tail_dir(dir: impl AsRef<Path>, n: usize) -> Result<Vec<Row>, FsError> {
    let n = n.max(1);
    let listing = layout::list(dir.as_ref())?;
    let mut out: Vec<Row> = Vec::new();
    for file in newest_first_files(&listing) {
        let need = n.saturating_sub(out.len());
        if need == 0 {
            break;
        }
        let mut ring: std::collections::VecDeque<Row> =
            std::collections::VecDeque::with_capacity(need.min(4096));
        let mut decoder = LineDecoder::default();
        if !stream_store_file_lines(&file, |line| {
            if let Some(row) = decoder.decode(line) {
                if ring.len() == need {
                    ring.pop_front();
                }
                ring.push_back(row);
            }
        }) {
            continue;
        }
        let mut recs: Vec<Row> = ring.into_iter().collect();
        recs.append(&mut out);
        out = recs;
        if out.len() >= n {
            break;
        }
    }
    let start = out.len().saturating_sub(n);
    Ok(out.split_off(start))
}

#[derive(Default)]
struct GroupAcc {
    count: u64,
    error_count: u64,
    samples_total: u64,
    min: f64,
    max: f64,
    sum: f64,
    exact: Option<i128>,
    reservoir: Vec<f64>,
}

impl GroupAcc {
    fn observe(&mut self, rec: &Row, metric_field: Option<&str>, n: u64) {
        self.count += n;
        if rec.level >= Severity::Error {
            self.error_count += n;
        }
        if let Some(field) = metric_field
            && let Some(val) = rec.fields.get(field).and_then(serde_json::Value::as_f64)
            && val.is_finite()
        {
            if self.samples_total == 0 {
                self.min = val;
                self.max = val;
            } else {
                self.min = self.min.min(val);
                self.max = self.max.max(val);
            }
            let number = &rec.fields[field];
            let exact = number
                .as_i64()
                .map(i128::from)
                .or_else(|| number.as_u64().map(i128::from))
                .or_else(|| {
                    (val.fract() == 0.0 && val.abs() <= 9_007_199_254_740_991.0)
                        .then_some(val as i128)
                });
            self.exact = if self.samples_total == 0 {
                exact
            } else {
                self.exact.zip(exact).and_then(|(x, y)| x.checked_add(y))
            };
            self.sum += val;
            self.samples_total += 1;
            if self.reservoir.len() < MAX_SAMPLES_PER_GROUP {
                self.reservoir.push(val);
            } else {
                let slot = (self.samples_total as usize).wrapping_mul(2_654_435_761)
                    % MAX_SAMPLES_PER_GROUP;
                self.reservoir[slot] = val;
            }
        }
    }

    fn finish(mut self, bucket_ms: Option<u64>, key: BTreeMap<String, String>) -> AggregateGroup {
        let metric = if self.samples_total > 0 {
            self.reservoir
                .sort_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal));
            let pct = |p: f64| -> f64 {
                let idx = ((self.reservoir.len() - 1) as f64 * p).round() as usize;
                self.reservoir[idx.min(self.reservoir.len() - 1)]
            };
            Some(NumericSummary {
                samples: self.samples_total,
                sum: self.sum,
                sum_exact: self.exact.map(|n| n.to_string()),
                min: self.min,
                max: self.max,
                avg: self.sum / (self.samples_total as f64),
                p50: pct(0.50),
                p95: pct(0.95),
                p99: pct(0.99),
            })
        } else {
            None
        };
        AggregateGroup {
            bucket_ms,
            key,
            count: self.count,
            error_count: self.error_count,
            metric,
        }
    }
}

/// Grouping key of a record: `level`, `service`, `code`, or a field
/// (`field:<name>` or a bare name); missing values are `-`.
pub(crate) fn group_key(rec: &Row, dims: &[String]) -> BTreeMap<String, String> {
    let mut key = BTreeMap::new();
    for dim in dims {
        let val = match dim.as_str() {
            "level" => rec.level.as_str().to_owned(),
            "service" => rec.service.clone(),
            "code" => rec.code.clone().unwrap_or_else(|| "-".to_owned()),
            other => {
                let field_name = other.strip_prefix("field:").unwrap_or(other);
                rec.fields.get(field_name).map_or_else(
                    || "-".to_owned(),
                    |v| match v {
                        serde_json::Value::String(s) => s.clone(),
                        v => v.to_string(),
                    },
                )
            }
        };
        key.insert(dim.clone(), val);
    }
    key
}

/// Bounded streaming aggregation shared by live, frontier and imported reads.
pub struct Aggregator<'a> {
    spec: &'a AggregateSpec,
    groups: BTreeMap<(Option<u64>, BTreeMap<String, String>), GroupAcc>,
    scanned_records: u64,
    matched_records: u64,
    dropped_group_records: u64,
}
impl<'a> Aggregator<'a> {
    #[must_use]
    pub fn new(spec: &'a AggregateSpec) -> Self {
        Self {
            spec,
            groups: BTreeMap::new(),
            scanned_records: 0,
            matched_records: 0,
            dropped_group_records: 0,
        }
    }
    pub fn observe(&mut self, rec: &Row) {
        self.observe_many(rec, 1);
    }
    /// Can all records of `block` be counted from the index?
    fn counts_alone(&self, block: &blocks::Block) -> bool {
        let spec = self.spec;
        let filter = &spec.filter;
        spec.metric_field.is_none()
            && spec
                .group_by
                .iter()
                .all(|dim| dim == "service" || dim == "level")
            && filter.code.is_none()
            && filter.contains.is_none()
            && filter.filter.is_none()
            && filter.field_equals.is_empty()
            && block
                .within(
                    filter.from_ms.unwrap_or(0),
                    filter.to_ms.unwrap_or(u64::MAX),
                )
                .is_some()
            && spec
                .bucket_ms
                .filter(|&b| b > 0)
                .is_none_or(|b| block.min_ts_ms / b == block.max_ts_ms / b)
    }
    /// Account for `n` records that are like `rec`, except for its metric.
    fn observe_many(&mut self, rec: &Row, n: u64) {
        self.scanned_records += n;
        if !self.spec.filter.matches(rec) {
            return;
        }
        self.matched_records += n;
        let bucket = self
            .spec
            .bucket_ms
            .filter(|&b| b > 0)
            .map(|b| (rec.ts_ms / b) * b);
        let key = group_key(rec, &self.spec.group_by);
        let metric_field = self.spec.metric_field.as_deref();
        let at_capacity = self.groups.len() >= MAX_AGGREGATE_GROUPS;
        match self.groups.entry((bucket, key)) {
            std::collections::btree_map::Entry::Occupied(mut entry) => {
                entry.get_mut().observe(rec, metric_field, n);
            }
            std::collections::btree_map::Entry::Vacant(entry) if !at_capacity => {
                entry
                    .insert(GroupAcc::default())
                    .observe(rec, metric_field, n);
            }
            std::collections::btree_map::Entry::Vacant(_) => {
                self.dropped_group_records += n;
            }
        }
    }
    /// Order and bound the groups. `coverage` reflects `reasons` only.
    #[must_use]
    pub fn finish(self, mut reasons: Vec<String>) -> AggregateResult {
        let mut out: Vec<AggregateGroup> = self
            .groups
            .into_iter()
            .map(|((bucket, key), acc)| acc.finish(bucket, key))
            .collect();
        out.sort_by(|a, b| {
            b.count
                .cmp(&a.count)
                .then_with(|| a.bucket_ms.cmp(&b.bucket_ms))
                .then_with(|| a.key.cmp(&b.key))
        });
        let top_truncated = self.spec.top > 0 && out.len() > self.spec.top;
        if top_truncated {
            out.truncate(self.spec.top);
        }
        if self.dropped_group_records > 0 {
            reasons.insert(
                0,
                format!(
                    "aggregation group limit ({MAX_AGGREGATE_GROUPS}) reached; {} matching records omitted",
                    self.dropped_group_records
                ),
            );
        }
        AggregateResult {
            coverage: if reasons.is_empty() {
                vela_core::Coverage::Complete
            } else {
                vela_core::Coverage::Partial
            },
            reasons,
            truncated: top_truncated || self.dropped_group_records > 0,
            dropped_group_records: self.dropped_group_records,
            scanned_records: self.scanned_records,
            matched_records: self.matched_records,
            segments_scanned: 0,
            segments_pruned: 0,
            segments_unreadable: 0,
            groups: out,
        }
    }
}

pub fn aggregate_dir(
    dir: impl AsRef<Path>,
    spec: &AggregateSpec,
) -> Result<AggregateResult, FsError> {
    let prefilter = LinePrefilter::from_query(&spec.filter);
    let scan = |use_counts: bool| {
        let acc = std::cell::RefCell::new(Aggregator::new(spec));
        let counts = scan_lines_with_prefilter(
            dir.as_ref(),
            |meta| meta.matches_query(&spec.filter),
            Some((&spec.filter, &prefilter)),
            |blocks, block| {
                let mut acc = acc.borrow_mut();
                let counted = use_counts && acc.counts_alone(block);
                if counted {
                    for (row, n) in blocks.count_rows(block) {
                        acc.observe_many(&row, n);
                    }
                }
                counted
            },
            |rec, _| {
                acc.borrow_mut().observe(rec);
                ControlFlow::Continue(())
            },
        );
        counts.map(|counts| (acc.into_inner(), counts))
    };
    let (mut acc, mut counts) = scan(true)?;
    if acc.dropped_group_records > 0 {
        // Which groups come first, and are kept, depends on every record.
        (acc, counts) = scan(false)?;
    }
    acc.scanned_records += counts.skipped_records;
    let mut reasons = Vec::new();
    if counts.unreadable > 0 {
        reasons.push(format!("{} unreadable files", counts.unreadable));
    }
    if has_pull_gap(dir.as_ref()) {
        reasons.push(PULL_GAP_REASON.into());
    }
    match pruned_watermark_checked(dir.as_ref()) {
        Ok(Some(pruned)) if spec.filter.from_ms.is_none_or(|from| from <= pruned) => {
            reasons.push("requested range overlaps pruned data".into());
        }
        Err(_) => reasons.push("unreadable retention watermark".into()),
        _ => {}
    }
    Ok(AggregateResult {
        segments_scanned: counts.scanned,
        segments_pruned: counts.pruned,
        segments_unreadable: counts.unreadable,
        ..acc.finish(reasons)
    })
}

#[derive(serde::Deserialize)]
struct TsOnlyLine {
    #[serde(default)]
    vela_def: Option<serde::de::IgnoredAny>,
    #[serde(default)]
    clio_def: Option<serde::de::IgnoredAny>,
    #[serde(default)]
    ts_ms: Option<u64>,
    #[serde(default)]
    time_unix_nano: Option<u64>,
    #[serde(default)]
    observed_time_unix_nano: Option<u64>,
    #[serde(default)]
    received_unix_nano: Option<u64>,
}

/// Stream an active NDJSON file line-by-line extracting ONLY effective timestamps
/// in O(1) memory without expanding or cloning shared definitions (#2).
fn scan_active_ts_bounds(path: &Path) -> io::Result<(Option<u64>, Option<u64>)> {
    let (bounded, _expected_len) = layout::open_active_bounded(path)?;
    let mut reader = BufReader::new(bounded);
    let mut buf = Vec::with_capacity(4096);
    let mut oldest: Option<u64> = None;
    let mut newest: Option<u64> = None;
    let mut saw_oversized = false;
    loop {
        match read_bounded_line(&mut reader, &mut buf, MAX_OFFLINE_LINE_BYTES)? {
            None => break,
            Some((_, true)) => {
                saw_oversized = true;
                continue;
            }
            Some((_, false)) => {}
        }
        if buf.last() != Some(&b'\n') {
            break;
        }
        let Ok(parsed) = serde_json::from_slice::<TsOnlyLine>(&buf) else {
            continue;
        };
        if parsed.vela_def.is_some() || parsed.clio_def.is_some() {
            continue;
        }
        let ts = if let Some(ms) = parsed.ts_ms {
            ms
        } else {
            let ns = parsed
                .time_unix_nano
                .filter(|&t| t > 0)
                .or_else(|| parsed.observed_time_unix_nano.filter(|&t| t > 0))
                .or(parsed.received_unix_nano);
            let Some(ns) = ns else {
                continue;
            };
            ns / 1_000_000
        };
        oldest = Some(oldest.map_or(ts, |o| o.min(ts)));
        newest = Some(newest.map_or(ts, |hi| hi.max(ts)));
    }
    if saw_oversized {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "active file contains oversized line",
        ));
    }
    Ok((oldest, newest))
}

struct ScannedSegmentStats {
    record_count: u64,
    raw_bytes: u64,
    min_ts_ms: Option<u64>,
    max_ts_ms: Option<u64>,
    level_counts: BTreeMap<String, u64>,
    services: BTreeSet<String>,
}

/// Bounded streaming fallback stat scan for untrusted or legacy segments (R15#42).
fn scan_untrusted_segment_stats(path: &Path) -> Option<ScannedSegmentStats> {
    const MAX_STAT_BYTES: usize = 32 * 1024 * 1024;
    const MAX_STAT_LINE: usize = 2 * 1024 * 1024;
    let f = fs_security::open_regular_file_read(path).ok()?;
    let dec = zstd::stream::read::Decoder::new(f).ok()?;
    let mut reader = BufReader::new(dec);
    let mut decoder = LineDecoder::default();
    let mut buf = Vec::with_capacity(4096);
    let mut scanned = 0_usize;
    let mut out = ScannedSegmentStats {
        record_count: 0,
        raw_bytes: 0,
        min_ts_ms: None,
        max_ts_ms: None,
        level_counts: BTreeMap::new(),
        services: BTreeSet::new(),
    };
    loop {
        buf.clear();
        let rem = MAX_STAT_BYTES.saturating_sub(scanned);
        let cap = (MAX_STAT_LINE + 1).min(rem + 1) as u64;
        let n = std::io::Read::take(&mut reader, cap)
            .read_until(b'\n', &mut buf)
            .ok()?;
        if n == 0 {
            break;
        }
        scanned = scanned.saturating_add(n);
        if scanned > MAX_STAT_BYTES || (buf.len() > MAX_STAT_LINE && !buf.ends_with(b"\n")) {
            return None;
        }
        out.raw_bytes = out.raw_bytes.saturating_add(n as u64);
        let Ok(s) = std::str::from_utf8(&buf) else {
            return None;
        };
        let line = s.trim_end_matches(['\r', '\n']);
        if line.is_empty() {
            continue;
        }
        match decoder.decode_classified(line) {
            DecodedLine::Empty | DecodedLine::Definition => {}
            DecodedLine::Row(rec) => {
                out.record_count += 1;
                out.min_ts_ms = Some(out.min_ts_ms.map_or(rec.ts_ms, |m| m.min(rec.ts_ms)));
                out.max_ts_ms = Some(out.max_ts_ms.map_or(rec.ts_ms, |m| m.max(rec.ts_ms)));
                *out.level_counts
                    .entry(rec.level.as_str().to_owned())
                    .or_insert(0) += 1;
                if !rec.service.is_empty() {
                    out.services.insert(rec.service);
                }
            }
            DecodedLine::UnresolvedRow(_) | DecodedLine::Corrupt => return None,
        }
    }
    Some(out)
}

pub(crate) fn dir_health(dir: &Path) -> Result<SinkHealth, FsError> {
    let listing = layout::list(dir)?;
    let mut store_errors = listing.unreadable as u64;
    let hot_bytes: u64 = listing
        .actives
        .iter()
        .filter_map(|p| {
            std::fs::symlink_metadata(p)
                .ok()
                .filter(std::fs::Metadata::is_file)
        })
        .map(|m| m.len())
        .sum();
    let cold_bytes: u64 = listing
        .segments
        .iter()
        .filter_map(|(p, _)| {
            std::fs::symlink_metadata(p)
                .ok()
                .filter(std::fs::Metadata::is_file)
        })
        .map(|m| m.len())
        .sum();
    let mut oldest: Option<u64> = None;
    let mut newest: Option<u64> = None;
    for (path, meta) in &listing.segments {
        if meta.is_trusted_for(path) {
            if meta.record_count > 0 {
                oldest = Some(oldest.map_or(meta.min_ts_ms, |o| o.min(meta.min_ts_ms)));
                newest = Some(newest.map_or(meta.max_ts_ms, |n| n.max(meta.max_ts_ms)));
            }
        } else if let Some(scanned) = scan_untrusted_segment_stats(path) {
            if let Some(lo) = scanned.min_ts_ms {
                oldest = Some(oldest.map_or(lo, |o| o.min(lo)));
            }
            if let Some(hi) = scanned.max_ts_ms {
                newest = Some(newest.map_or(hi, |n| n.max(hi)));
            }
        } else {
            store_errors = store_errors.saturating_add(1);
        }
    }
    for path in &listing.actives {
        let Ok((a_min, a_max)) = scan_active_ts_bounds(path) else {
            store_errors = store_errors.saturating_add(1);
            continue;
        };
        if let Some(lo) = a_min {
            oldest = Some(oldest.map_or(lo, |o| o.min(lo)));
        }
        if let Some(hi) = a_max {
            newest = Some(newest.map_or(hi, |n| n.max(hi)));
        }
    }
    let actual_retention_seconds = match (oldest, newest) {
        (Some(o), Some(n)) if n >= o => (n - o) / 1000,
        _ => 0,
    };
    Ok(SinkHealth {
        written_records: 0,
        dropped_records: 0,
        store_errors,
        hot_bytes,
        cold_bytes,
        segment_count: listing.segments.len() + listing.actives.len(),
        oldest_ts_ms: oldest,
        newest_ts_ms: newest,
        actual_retention_seconds,
    })
}

pub(crate) fn atomic_write_json<T: Serialize>(path: &Path, value: &T) -> Result<(), FsError> {
    atomic_write_json_with_access(path, value, fs_security::EvidenceAccess::Private)
}

pub(crate) fn atomic_write_json_with_access<T: Serialize>(
    path: &Path,
    value: &T,
    access: fs_security::EvidenceAccess,
) -> Result<(), FsError> {
    let bytes = serde_json::to_vec_pretty(value)?;
    fs_security::atomic_write_evidence(path, &bytes, access)?;
    Ok(())
}

#[must_use]
pub fn now_epoch_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_millis() as u64)
}

/// Outcome of an existence-only parent-span probe across a single stream directory (R14#39).
#[derive(Debug, Default)]
pub struct SpanProbeResult {
    pub found: BTreeSet<String>,
    pub incomplete: bool,
}

/// Existence-only, single-pass probe for whether any of `candidates` (`span_id`, lowercased 16-hex)
/// exist for `trace_id` (lowercased 32-hex) in `dir`, without buffering full row JSON or tripping
/// output-byte caps (R14#39). Decrements `max_lines_budget` as lines are inspected.
const MAX_PROBE_LINE_BYTES: usize = 2 * 1024 * 1024;
/// Default aggregate byte budget shared across all probed trace directories (R16#31).
pub const DEFAULT_PROBE_MAX_BYTES: usize = 32 * 1024 * 1024;

pub fn probe_matching_span_ids(
    dir: impl AsRef<Path>,
    trace_id: &str,
    candidates: &BTreeSet<String>,
    from_ms: Option<u64>,
    to_ms: Option<u64>,
    max_lines_budget: &mut usize,
    max_bytes_budget: &mut usize,
) -> Result<SpanProbeResult, FsError> {
    let mut res = SpanProbeResult::default();
    if candidates.is_empty() {
        return Ok(res);
    }
    let dir = dir.as_ref();
    let listing = layout::list(dir)?;
    if listing.unreadable > 0 {
        res.incomplete = true;
    }
    let mut probe_spec = QuerySpec {
        from_ms,
        to_ms,
        ..QuerySpec::default()
    };
    let in_list = candidates
        .iter()
        .map(|id| format!("\"{}\"", id.replace('\\', "\\\\").replace('"', "\\\"")))
        .collect::<Vec<_>>()
        .join(", ");
    let expr = format!(
        "trace_id = \"{}\" and span_id in [{}]",
        trace_id.replace('\\', "\\\\").replace('"', "\\\""),
        in_list
    );
    if let Ok(filter) = vela_core::Filter::parse(&expr) {
        probe_spec.filter = Some(filter);
    }
    let prefilter = LinePrefilter::from_query(&probe_spec);

    let mut remaining: BTreeSet<String> = candidates.clone();
    let mut line_bytes = Vec::with_capacity(4096);
    let mut scanned_paths: BTreeSet<std::path::PathBuf> = BTreeSet::new();
    for file in newest_first_files(&listing) {
        if remaining.is_empty() {
            break;
        }
        if *max_lines_budget == 0 || *max_bytes_budget == 0 {
            res.incomplete = true;
            break;
        }
        // Charge compressed payload bytes against the shared byte budget BEFORE full-file
        // digest verification so multi-directory probes stay bounded even when Bloom skips (R16#31).
        let trust = if let Some(meta) = &file.meta {
            let seg_len = std::fs::symlink_metadata(&file.path)
                .ok()
                .filter(std::fs::Metadata::is_file)
                .map(|m| m.len());
            if let Some(len) = seg_len {
                if len > *max_bytes_budget as u64 {
                    res.incomplete = true;
                    break;
                }
                *max_bytes_budget = max_bytes_budget.saturating_sub(len as usize);
            }
            meta.trust_for(&file.path)
        } else {
            MetaTrust::LegacyUnsealed
        };
        let trusted = trust == MetaTrust::Trusted;
        if trust == MetaTrust::IntegrityMismatch {
            res.incomplete = true;
        }
        if let Some(meta) = &file.meta
            && trusted
            && !meta.matches_query(&probe_spec)
        {
            continue;
        }
        let mut use_prefilter = file.compressed && trusted && prefilter.is_active();
        let mut decoder = LineDecoder::default();
        let mut reader: Box<dyn BufRead> = if file.compressed {
            scanned_paths.insert(file.path.clone());
            let Ok(f) = fs_security::open_regular_file_read(&file.path) else {
                res.incomplete = true;
                continue;
            };
            let Ok(zst) = zstd::stream::read::Decoder::new(f) else {
                res.incomplete = true;
                continue;
            };
            Box::new(BufReader::new(zst))
        } else {
            match layout::open_active_bounded(&file.path) {
                Ok((bounded, _)) => Box::new(BufReader::new(bounded)),
                Err(err) if err.kind() == io::ErrorKind::NotFound => {
                    // Concurrent rotation/compression may have replaced `active-<n>` with
                    // `seg-<n>.jsonl.zst`: reopen the replacement segment if not yet scanned,
                    // otherwise mark the probe incomplete so a missed generation is never silent (R15#33).
                    let replacement = file
                        .path
                        .file_name()
                        .and_then(|n| n.to_str())
                        .and_then(layout::parse_store_name)
                        .and_then(|sn| match sn {
                            layout::StoreName::Active(gen_n) => {
                                Some(file.path.with_file_name(layout::seg_name(gen_n)))
                            }
                            _ => None,
                        });
                    if let Some(seg_path) = replacement
                        && !scanned_paths.contains(&seg_path)
                        && let Ok(f) = fs_security::open_regular_file_read(&seg_path)
                        && let Ok(zst) = zstd::stream::read::Decoder::new(f)
                    {
                        scanned_paths.insert(seg_path);
                        use_prefilter = false;
                        Box::new(BufReader::new(zst))
                    } else {
                        res.incomplete = true;
                        continue;
                    }
                }
                Err(_) => {
                    res.incomplete = true;
                    continue;
                }
            }
        };
        let mut file_prefilter = use_prefilter.then(|| {
            let bounds = file
                .meta
                .as_ref()
                .map(|meta| (meta.min_ts_ms, meta.max_ts_ms));
            prefilter.file(bounds.unwrap_or((0, u64::MAX)))
        });
        loop {
            if *max_lines_budget == 0 || *max_bytes_budget == 0 {
                res.incomplete = true;
                break;
            }
            line_bytes.clear();
            let rem_total = *max_bytes_budget;
            let cap = (MAX_PROBE_LINE_BYTES + 1).min(rem_total.saturating_add(1)) as u64;
            let Ok(n) = std::io::Read::take(&mut reader, cap).read_until(b'\n', &mut line_bytes)
            else {
                res.incomplete = true;
                break;
            };
            if n == 0 {
                break;
            }
            if n > *max_bytes_budget
                || (line_bytes.len() > MAX_PROBE_LINE_BYTES && !line_bytes.ends_with(b"\n"))
            {
                *max_bytes_budget = 0;
                res.incomplete = true;
                break;
            }
            *max_bytes_budget = max_bytes_budget.saturating_sub(n);
            *max_lines_budget = max_lines_budget.saturating_sub(1);
            let Ok(line_str) = std::str::from_utf8(&line_bytes) else {
                continue;
            };
            let line = line_str.trim_end_matches(['\r', '\n']);
            if line.is_empty() {
                continue;
            }
            if let Some(filter) = &mut file_prefilter
                && !filter.line_might_match(line)
            {
                continue;
            }
            match decoder.decode_classified(line) {
                DecodedLine::Empty | DecodedLine::Definition => {}
                DecodedLine::Row(rec) | DecodedLine::UnresolvedRow(rec) => {
                    if let Some(from) = from_ms
                        && rec.ts_ms < from
                    {
                        continue;
                    }
                    if let Some(to) = to_ms
                        && rec.ts_ms > to
                    {
                        continue;
                    }
                    if !rec
                        .trace_id
                        .as_deref()
                        .is_some_and(|t| t.eq_ignore_ascii_case(trace_id))
                    {
                        continue;
                    }
                    if let Some(sid) = rec
                        .fields
                        .get("span_id")
                        .and_then(serde_json::Value::as_str)
                    {
                        let low = sid.trim().to_ascii_lowercase();
                        if remaining.remove(&low) {
                            res.found.insert(low);
                            if remaining.is_empty() {
                                break;
                            }
                        }
                    }
                }
                DecodedLine::Corrupt => {
                    res.incomplete = true;
                }
            }
        }
    }
    Ok(res)
}

#[cfg(test)]
mod tests;

/// Same-directory transitions for a single writer of immutable batch files.
pub mod durable {
    use std::{
        fs::{self, File},
        io::{self, Write},
        path::Path,
    };
    pub fn owner(dir: &Path) -> io::Result<File> {
        fs::create_dir_all(dir)?;
        let lock = File::options()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(dir.join(".batch.lock"))?;
        lock.try_lock()?;
        Ok(lock)
    }
    pub fn sync(path: &Path) -> io::Result<()> {
        File::open(path.parent().unwrap())?.sync_all()
    }
    pub fn remove(path: &Path) -> io::Result<()> {
        fs::remove_file(path)?;
        sync(path)
    }
    pub fn rename(src: &Path, dest: &Path) -> io::Result<()> {
        fs::rename(src, dest)?;
        sync(dest)
    }
    pub fn save(path: &Path, bytes: &[u8]) -> io::Result<()> {
        let tmp = path.with_extension("tmp");
        if tmp.try_exists()? {
            remove(&tmp)?;
        }
        let mut file = File::create_new(&tmp)?;
        file.write_all(bytes)?;
        file.sync_all()?;
        rename(&tmp, path)
    }
}
pub mod artifacts;
