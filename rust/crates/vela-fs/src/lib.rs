//! Vela local log store (`LogFs`).
//!
//! Modelled on journald and `VictoriaMetrics`: append-only plain NDJSON files,
//! immutable zstd segments completed by an index rename, no write-ahead log,
//! startup removes incomplete work, damaged segments are skipped and reported.
//! One owner process (holding `owner.lock`) writes a directory; readers take no
//! locks. Legacy (0.1) directories (`active.jsonl`, `seg-<min>-<max>-<seq>`) stay
//! readable.
//! See `docs/design/storage.md`.

mod blocks;
pub mod bloom;
mod cache;
mod checks;
mod col;
pub mod compute;
mod discovery;
pub use discovery::{
    SignalFilter, check_log_root, stream_inside, visit_data_streams, visit_log_streams,
};
pub mod fs_security;
mod layout;
mod metrics;
pub mod node_id;
mod prefilter;
mod query;
pub mod raw;
mod scan;
mod seal;
mod store;
mod summary;
mod writer;

pub use bloom::BloomIndex;
pub use cache::{index_cache_bytes, limit_index_cache};
pub use checks::{VerifyReport, verify_dir};
pub use fs_security::EvidenceAccess;
pub use layout::{Listing, Source, list as list_dir};
pub use metrics::{
    Coverage, EmitReport, HistogramSummary, INTERVAL_SCHEMA_V2, IntervalFile, IntervalState,
    IntervalStatus, JobRecord, METRICS_LOSS_FILE, MetricJob, MetricLossLedger, MetricsQuery,
    MetricsReport, OTLP_INGEST_JOB_HASH, SeriesSummary, emit_metrics, emit_metrics_paced,
    ensure_otlp_job_record, ensure_otlp_job_record_locked, ensure_otlp_job_record_locked_checked,
    is_otlp_emitter_dir, lock_metrics_emitter, metric_minute, metric_minute_paced,
    normalize_legacy_otlp_point, publish_rule, read_metric_loss_ledger, read_metrics,
    read_metrics_paced, valid_interval, validate_otlp_job_record, write_metric_loss_ledger,
};
pub use store::LogFsStore;
#[cfg(feature = "legacy-writer")]
pub use store::seal_as_version_7;
pub use store::{
    LogPosition, MAX_RECORD_LINE_BYTES, estimate_age_reclaimable_bytes, evict_oldest_raw_locked,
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
    AsyncLogWriter, DiskBudgetGuard, DiskBudgetHook, Logger, StoredLine, WriteOutcome,
    WriterOptions, WriterStats,
};

use prefilter::LinePrefilter;
pub use prefilter::{Least, Need};
pub use query::{
    PULL_GAP_FILE, PULL_GAP_REASON, QueryReport, interactive, query_dir, query_dir_paced,
    query_dir_report, tail_dir, visit_dir,
};
use scan::{MAX_OFFLINE_LINE_BYTES, read_bounded_line};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use std::io::{self, BufRead, BufReader};
use std::ops::ControlFlow;
use std::path::Path;
use std::time::{SystemTime, UNIX_EPOCH};
use thiserror::Error;
use vela_compute::Pacer;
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
    /// Age retention in seconds; `0` means age-unlimited (bounded only by byte caps).
    pub retain_seconds: u64,
    pub rotate_seconds: u64,
    pub segment_bytes: u64,
    pub max_bytes: u64,
    pub zstd_level: i32,
    /// Seal an active generation that has received nothing for this long;
    /// `0` never does (`req-y4m7c2`).
    #[serde(default = "default_seal_idle_seconds")]
    pub seal_idle_seconds: u64,
    /// Grouped durability sync interval in milliseconds; `0` forces per-batch sync (`req-b20028`).
    #[serde(default = "default_sync_interval_ms")]
    pub sync_interval_ms: u64,
}

/// The least raw bytes that idle sealing compresses.
pub const IDLE_SEAL_MIN_BYTES: u64 = 64 * 1024;

const fn default_seal_idle_seconds() -> u64 {
    60
}

const fn default_sync_interval_ms() -> u64 {
    250
}

impl Default for Policy {
    fn default() -> Self {
        Self {
            retain_seconds: 72 * 3600,
            rotate_seconds: 3600,
            segment_bytes: 8 * 1024 * 1024,
            max_bytes: 512 * 1024 * 1024,
            zstd_level: 3,
            seal_idle_seconds: default_seal_idle_seconds(),
            sync_interval_ms: default_sync_interval_ms(),
        }
    }
}

impl Policy {
    /// Whether a generation of `bytes` idle for `idle_ms` is due for
    /// sealing. A small one is not: its segment and index would take more
    /// than its raw lines, and a stream that writes now and then would make
    /// a segment of each record.
    #[must_use]
    pub fn idle_due(&self, bytes: u64, idle_ms: u64) -> bool {
        self.seal_idle_seconds > 0
            && bytes >= IDLE_SEAL_MIN_BYTES
            && idle_ms >= self.seal_idle_seconds.saturating_mul(1000)
    }

    pub fn validate(&self) -> Result<(), FsError> {
        if self.retain_seconds != 0 && self.retain_seconds < 60 {
            return Err(FsError::InvalidPolicy(
                "retain_seconds must be 0 (unlimited) or >= 60",
            ));
        }
        if self.rotate_seconds == 0
            || (self.retain_seconds != 0 && self.rotate_seconds > self.retain_seconds)
        {
            return Err(FsError::InvalidPolicy(
                "rotate_seconds must be >= 1 and <= retain_seconds",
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

/// Segment index version 7 binds the index to the seal trailer of its payload
/// instead of a tag over the whole payload. Versions 5 and 6 stay readable.
pub(crate) const CURRENT_INDEX_VERSION: u8 = 8;
/// The last version of segments of compressed lines.
pub(crate) const LINES_INDEX_VERSION: u8 = 7;

/// Index versions whose metadata may prune.
const fn known_version(version: u8) -> bool {
    matches!(version, 5..=CURRENT_INDEX_VERSION)
}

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
    /// Versions 5 and 6: 128-bit digest binding this index to its `.jsonl.zst` payload's length
    /// and full contents (R14#10).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub payload_tag: Option<String>,
    /// Version 7: the seal id in the trailer of the payload.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub seal: Option<String>,
    /// Version 7: the number of data frames of the payload.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub frames: Option<u64>,
    /// Version 8: what the payload is.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub format: Option<String>,
    /// Version 8: records by position in `services`, severity number, and
    /// their number. Empty when there are too many services.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub counts: Vec<(u32, u8, u64)>,
    /// Version 8: SHA-256 and length of the raw generation.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub raw_prefix_sha256: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub raw_prefix_len: Option<u64>,
    /// Version 8: SHA-256 of header, stored footer and trailer.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub footer_sha256: Option<String>,
    /// The verified block index, if this was read from it instead.
    #[serde(skip)]
    pub(crate) blocks: Option<std::sync::Arc<blocks::Blocks>>,
    /// 64-bit integrity checksum over the entire `SegmentMeta` (version, generation filename,
    /// timestamps, counts, services, presence flags, Bloom digests, and `payload_tag` or `seal`
    /// and `frames`) (R14#10).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub meta_checksum: Option<u64>,
}

/// Stream the complete compressed payload through the same tag function
/// for pre-pruning verification and for fused decompression.
pub(crate) struct TaggedFile {
    file: std::fs::File,
    len: u64,
    read: u64,
    h1: u64,
    h2: u64,
}
impl TaggedFile {
    pub(crate) fn open(path: &Path) -> io::Result<Self> {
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
    pub(crate) fn finish(mut self) -> io::Result<(u64, String)> {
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

/// The text of any sealed payload, trusting what it says of itself. `wrap` can
/// meter the stored bytes of compressed lines.
pub(crate) fn unverified_text<'a>(
    path: &Path,
    wrap: impl FnOnce(std::fs::File) -> Box<dyn io::Read + 'a>,
) -> io::Result<Box<dyn io::Read + 'a>> {
    if col::file::is_columnar(path)? {
        return Ok(Box::new(col::file::unverified_text(path)?));
    }
    let file = wrap(fs_security::open_regular_file_read(path)?);
    Ok(Box::new(zstd::stream::read::Decoder::new(file)?))
}

/// The lines of a columnar segment file on its own, without its index. Every
/// part that is read has a checksum.
pub fn read_columnar_segment(path: &Path) -> io::Result<Box<dyn io::Read>> {
    Ok(Box::new(col::file::unverified_text(path)?))
}

/// Whether the filters and the catalog of a sealed payload are intact. Only a
/// columnar one has them.
pub(crate) fn extras_intact(path: &Path) -> bool {
    // A temporary file has more after the extension.
    let name = path.file_name().unwrap_or_default().to_string_lossy();
    !(name.ends_with(".col") || name.contains(".col.")) || col::file::extras_of(path).is_ok()
}

/// `format` of version 8.
pub(crate) const FORMAT: &str = "vlc1";
/// Trailer, stored footer and checksum of a columnar segment.
pub(crate) type StoredFooter = (col::file::Trailer, Vec<u8>, [u8; 32]);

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
        if self.version >= 6 {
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
        if self.version >= 7 {
            match (self.seal.as_deref(), self.frames) {
                (Some(seal), Some(frames)) => {
                    feed(&mut h, &[1]);
                    feed_str(&mut h, seal);
                    feed(&mut h, &frames.to_le_bytes());
                }
                _ => feed(&mut h, &[0]),
            }
        }
        if self.version >= 8 {
            for text in [&self.format, &self.raw_prefix_sha256, &self.footer_sha256] {
                feed_str(&mut h, text.as_deref().unwrap_or_default());
            }
            feed(
                &mut h,
                &self.raw_prefix_len.unwrap_or(u64::MAX).to_le_bytes(),
            );
            feed(&mut h, &(self.counts.len() as u64).to_le_bytes());
            for &(service, level, count) in &self.counts {
                feed(&mut h, &service.to_le_bytes());
                feed(&mut h, &[level]);
                feed(&mut h, &count.to_le_bytes());
            }
        }
        h
    }

    /// Bind this index to the finalized compressed file `seg_path` and seal its `meta_checksum`.
    /// Version 7 binds to the seal trailer of the payload; older versions to a tag over all of it.
    pub fn seal_for_segment(&mut self, seg_path: &Path) -> io::Result<()> {
        if self.version >= 8 {
            let mut file = fs_security::open_regular_file_read(seg_path)?;
            let (trailer, _, sha256) = col::file::read_footer(&mut file)?;
            self.compressed_bytes = file.metadata()?.len();
            self.payload_tag = None;
            self.seal = Some(seal::hex(&trailer.id));
            self.frames = None;
            self.footer_sha256 = Some(seal::hex(&sha256));
        } else if self.version >= 7 {
            let (len, trailer) = seal::read(seg_path)?;
            let trailer = trailer.ok_or_else(|| {
                io::Error::new(io::ErrorKind::InvalidData, "payload has no seal trailer")
            })?;
            self.compressed_bytes = len;
            self.payload_tag = None;
            self.seal = Some(trailer.id_hex());
            self.frames = Some(trailer.frames);
        } else {
            let (len, tag) = compute_payload_tag(seg_path)?;
            self.compressed_bytes = len;
            self.payload_tag = Some(tag);
            self.seal = None;
            self.frames = None;
        }
        self.meta_checksum = Some(self.compute_meta_checksum());
        if let Some(c) = &mut self.catalog {
            c.seal(self.meta_checksum.unwrap());
        }
        Ok(())
    }

    /// Classify sidecar metadata trust so legacy unsealed segments fail open cleanly while
    /// sealed/current segments with integrity mismatches report partial coverage (R14#10, R16#21).
    /// A version 7 index costs one `stat` and one read of the seal trailer; older versions read
    /// the whole payload.
    #[must_use]
    pub(crate) fn trust_for(&self, seg_path: &Path) -> MetaTrust {
        self.trust_with(seg_path, || compute_payload_tag(seg_path))
    }

    /// As [`Self::trust_for`], with the payload tag of a version 5 or 6 index from `tag`.
    /// A version 7 index never reads the payload.
    pub(crate) fn trust_with(
        &self,
        seg_path: &Path,
        tag: impl FnOnce() -> io::Result<(u64, String)>,
    ) -> MetaTrust {
        if self.version < 5 && self.meta_checksum.is_none() && self.payload_tag.is_none() {
            return MetaTrust::LegacyUnsealed;
        }
        if !known_version(self.version) {
            return MetaTrust::IntegrityMismatch;
        }
        if let Some(search) = &self.search
            && (self.version < 6 || !search.valid())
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
        if self.version >= 8 {
            return if self.columns_of(seg_path).is_some() {
                MetaTrust::Trusted
            } else {
                MetaTrust::IntegrityMismatch
            };
        }
        if self.version >= 7 {
            return if self.sealed_by(seg_path).is_some() {
                MetaTrust::Trusted
            } else {
                MetaTrust::IntegrityMismatch
            };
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

    /// The open columnar payload at `path` and its footer, when they are the
    /// ones that this index, whose checksum was compared, records. Reads no
    /// chunk of it.
    pub(crate) fn columns_of(&self, path: &Path) -> Option<(std::fs::File, StoredFooter)> {
        let name = path.file_name()?.to_str()?;
        let layout::StoreName::Segment(generation) = layout::parse_store_name(name)? else {
            return None;
        };
        if self.version < 8 || self.file != name || self.format.as_deref() != Some(FORMAT) {
            return None;
        }
        let mut file = fs_security::open_regular_file_read(path).ok()?;
        if file.metadata().ok()?.len() != self.compressed_bytes {
            return None;
        }
        let footer = col::file::read_footer(&mut file).ok()?;
        let (trailer, _, sha256) = &footer;
        (trailer.generation == generation
            && self.seal.as_deref() == Some(seal::hex(&trailer.id).as_str())
            && self.footer_sha256.as_deref() == Some(seal::hex(sha256).as_str()))
        .then_some((file, footer))
    }

    /// Whether the chunks of a trusted columnar payload that its text does
    /// not need are intact: filters and the catalog.
    pub(crate) fn extras_intact(&self, path: &Path, pace: Option<&Pacer>) -> io::Result<bool> {
        let Some((file, footer)) = self.columns_of(path) else {
            return Ok(false);
        };
        let footer = col::file::Footer::decode(footer)?;
        let read = col::file::Reader::new(file)?.extras(&footer)?;
        Ok(pace.is_none_or(|pace| pace.batch(read)))
    }

    /// The text of a sealed payload of version 7 or 8 that this index, which
    /// has to be trusted, describes. Everything that is read of it is checked.
    /// `wrap` can meter the stored bytes of version 7.
    pub(crate) fn sealed_text<'a>(
        &self,
        path: &Path,
        wrap: impl FnOnce(std::fs::File) -> Box<dyn io::Read + 'a>,
    ) -> io::Result<Box<dyn io::Read + 'a>> {
        if self.version >= 8 {
            let (file, footer) = self.columns_of(path).ok_or_else(col::damaged)?;
            let footer = col::file::Footer::decode(footer)?;
            return Ok(Box::new(col::file::Text::new(footer.into(), file)?));
        }
        let trailer = self.expected_trailer().ok_or_else(col::damaged)?;
        let file = fs_security::open_regular_file_read(path)?;
        Ok(Box::new(seal::Frames::new(wrap(file), trailer)?))
    }

    /// The trailer that a version 7 payload must end with, as this index records it.
    pub(crate) fn expected_trailer(&self) -> Option<seal::Trailer> {
        if self.version != LINES_INDEX_VERSION {
            return None;
        }
        let Some(layout::StoreName::Segment(generation)) = layout::parse_store_name(&self.file)
        else {
            return None;
        };
        let seal = self.seal.as_deref()?;
        let mut id = [0; 16];
        if seal.len() != 32 {
            return None;
        }
        for (byte, pair) in id.iter_mut().zip(seal.as_bytes().chunks(2)) {
            *byte = u8::from_str_radix(std::str::from_utf8(pair).ok()?, 16).ok()?;
        }
        let trailer = seal::Trailer {
            id,
            generation,
            frames: self.frames?,
            data_len: self.compressed_bytes.checked_sub(seal::LEN)?,
        };
        (trailer.id_hex() == seal).then_some(trailer)
    }

    /// The trailer of `seg_path`, when it is the one that this index records.
    pub(crate) fn sealed_by(&self, seg_path: &Path) -> Option<seal::Trailer> {
        let expected = self.expected_trailer()?;
        let (len, trailer) = seal::read(seg_path).ok()?;
        (len == self.compressed_bytes && trailer == Some(expected)).then_some(expected)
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
        self.version < 6
            || self
                .search
                .as_ref()
                .is_none_or(|index| index.candidate(spec))
    }

    fn matches_base(&self, spec: &QuerySpec) -> bool {
        // Never prune pre-upgrade or unknown future index versions (R9#19, R10#25, R14#10).
        if !known_version(self.version) {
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
            seal: None,
            frames: None,
            format: None,
            counts: Vec::new(),
            raw_prefix_sha256: None,
            raw_prefix_len: None,
            footer_sha256: None,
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
    /// Why the numbers are too low. Empty if everything was counted.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub reasons: Vec<String>,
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

pub fn stats_dir(dir: impl AsRef<Path>) -> Result<StoreStats, FsError> {
    stats_dir_paced(dir, &interactive())
}

/// Segments that were not reached in time count as store errors.
pub fn stats_dir_paced(dir: impl AsRef<Path>, pace: &Pacer) -> Result<StoreStats, FsError> {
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
    let mut out_of_time = false;
    for (path, meta) in &listing.segments {
        let actual_comp = std::fs::symlink_metadata(path)
            .ok()
            .filter(std::fs::Metadata::is_file)
            .map_or(0, |m| m.len());
        total_comp += actual_comp;
        if pace.expired() {
            out_of_time = true;
            health.store_errors = health.store_errors.saturating_add(1);
        } else if compute::verified(path, meta, pace) {
            total_records_in_cold += meta.record_count;
            total_raw_bytes_in_cold += meta.raw_bytes;
            for (k, &v) in &meta.level_counts {
                *level_counts_in_cold.entry(k.clone()).or_insert(0) += v;
            }
            for s in &meta.services {
                services.insert(s.clone());
            }
        } else if let Some(scanned) = (!pace.expired())
            .then(|| scan_untrusted_segment_stats(path))
            .flatten()
        {
            total_records_in_cold += scanned.record_count;
            total_raw_bytes_in_cold += scanned.raw_bytes;
            for (k, v) in scanned.level_counts {
                *level_counts_in_cold.entry(k).or_insert(0) += v;
            }
            for s in scanned.services {
                services.insert(s);
            }
        } else {
            out_of_time |= pace.expired();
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
        reasons: if out_of_time {
            vec![vela_compute::EXHAUSTED.into()]
        } else {
            vec![]
        },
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
    fn add(&mut self, seen: &Observed, n: u64) {
        self.count += n;
        if seen.is_error {
            self.error_count += n;
        }
        if let Some(number) = &seen.number
            && let Some(val) = number.as_f64()
            && val.is_finite()
        {
            if self.samples_total == 0 {
                self.min = val;
                self.max = val;
            } else {
                self.min = self.min.min(val);
                self.max = self.max.max(val);
            }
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

/// What an aggregation needs of a matching record.
struct Observed {
    bucket: Option<u64>,
    key: BTreeMap<String, String>,
    is_error: bool,
    number: Option<serde_json::Number>,
}

impl AggregateSpec {
    fn observed(&self, rec: &Row) -> Option<Observed> {
        self.filter.matches(rec).then(|| Observed {
            bucket: self
                .bucket_ms
                .filter(|&b| b > 0)
                .map(|b| (rec.ts_ms / b) * b),
            key: group_key(rec, &self.group_by),
            is_error: rec.level >= Severity::Error,
            number: self
                .metric_field
                .as_ref()
                .and_then(|field| match rec.fields.get(field) {
                    Some(serde_json::Value::Number(number)) => Some(number.clone()),
                    _ => None,
                }),
        })
    }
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
        self.scanned_records += 1;
        if let Some(seen) = self.spec.observed(rec) {
            self.add(seen, 1);
        }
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
    /// Account for `n` matching records.
    fn add(&mut self, seen: Observed, n: u64) {
        self.matched_records += n;
        let at_capacity = self.groups.len() >= MAX_AGGREGATE_GROUPS;
        let mut seen = seen;
        let key = (seen.bucket, std::mem::take(&mut seen.key));
        match self.groups.entry(key) {
            std::collections::btree_map::Entry::Occupied(mut entry) => {
                entry.get_mut().add(&seen, n);
            }
            std::collections::btree_map::Entry::Vacant(entry) if !at_capacity => {
                entry.insert(GroupAcc::default()).add(&seen, n);
            }
            std::collections::btree_map::Entry::Vacant(_) => self.dropped_group_records += n,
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

/// Aggregates the records of a stream, from counts in the index if possible.
struct Aggregation<'a> {
    groups: Aggregator<'a>,
    use_counts: bool,
    pruned: usize,
}

impl scan::Visit<Observed> for Aggregation<'_> {
    fn select(&mut self, blocks: &blocks::Blocks, pace: &Pacer, damaged: &mut bool) -> Vec<usize> {
        let selected = blocks.select(&self.groups.spec.filter, Some(pace), damaged);
        if !selected.contains(&true) {
            self.pruned += 1;
            return Vec::new();
        }
        let mut read = Vec::new();
        for (number, (block, selected)) in blocks.parts.iter().zip(selected).enumerate() {
            if !selected {
                self.passed(block.records);
            } else if self.use_counts && self.groups.counts_alone(block) {
                for (row, n) in blocks.count_rows(block) {
                    self.passed(n);
                    if let Some(seen) = self.groups.spec.observed(&row) {
                        self.groups.add(seen, n);
                    }
                }
            } else {
                read.push(number);
            }
        }
        read
    }
    fn wants_segment(&mut self, meta: &SegmentMeta) -> bool {
        let wanted = meta.matches_query(&self.groups.spec.filter);
        self.pruned += usize::from(!wanted);
        wanted
    }
    fn passed(&mut self, records: u64) {
        self.groups.scanned_records += records;
    }
    fn accept(&mut self, _: (u8, u64), _: u64, seen: Observed) -> ControlFlow<()> {
        self.groups.scanned_records += 1;
        self.groups.add(seen, 1);
        ControlFlow::Continue(())
    }
}

/// [`aggregate_dir_paced`] with [`interactive`] limits.
pub fn aggregate_dir(
    dir: impl AsRef<Path>,
    spec: &AggregateSpec,
) -> Result<AggregateResult, FsError> {
    aggregate_dir_paced(dir, spec, &interactive())
}

pub fn aggregate_dir_paced(
    dir: impl AsRef<Path>,
    spec: &AggregateSpec,
    pace: &Pacer,
) -> Result<AggregateResult, FsError> {
    let dir = dir.as_ref();
    let prefilter = LinePrefilter::from_query(&spec.filter);
    let run = |use_counts: bool| -> Result<_, FsError> {
        let listing = layout::list_for_query(dir, Some(pace))?;
        let unreadable = listing.unreadable;
        let files = scan::files(listing);
        let mut visitor = Aggregation {
            groups: Aggregator::new(spec),
            use_counts,
            pruned: 0,
        };
        let pick = |row| spec.observed(&row);
        let mut gaps = scan::scan(&files, Some(&prefilter), pace, pick, &mut visitor);
        gaps.unreadable += unreadable;
        let scanned = files.len() - visitor.pruned;
        Ok((visitor, scanned, gaps))
    };
    let (mut done, mut scanned, mut gaps) = run(true)?;
    if done.groups.dropped_group_records > 0 {
        // Which groups come first, and are kept, depends on every record.
        (done, scanned, gaps) = run(false)?;
    }
    let mut reasons = Vec::new();
    if gaps.unreadable > 0 {
        reasons.push(format!("{} unreadable files", gaps.unreadable));
    }
    if gaps.out_of_time {
        reasons.push(vela_compute::EXHAUSTED.into());
    }
    if has_pull_gap(dir) {
        reasons.push(PULL_GAP_REASON.into());
    }
    match pruned_watermark_checked(dir) {
        Ok(Some(pruned)) if spec.filter.from_ms.is_none_or(|from| from <= pruned) => {
            reasons.push("requested range overlaps pruned data".into());
        }
        Err(_) => reasons.push("unreadable retention watermark".into()),
        _ => {}
    }
    Ok(AggregateResult {
        segments_scanned: scanned,
        segments_pruned: done.pruned,
        segments_unreadable: gaps.unreadable,
        ..done.groups.finish(reasons)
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
    #[serde(default)]
    vela_c: Option<vela_core::compact::Compact>,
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
                .or(parsed.received_unix_nano)
                .or(parsed.vela_c.map(|c| c.received));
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
    let listing = layout::list_files(dir)?;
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
    let listing = layout::list_within(dir, max_bytes_budget)?;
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
    for file in scan::newest_first(listing) {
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
            if !charge_payload(&file.path, max_bytes_budget) {
                res.incomplete = true;
                break;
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
        let mut use_prefilter = file.meta.is_some() && trusted && prefilter.is_active();
        let mut decoder = LineDecoder::default();
        // Span ids found in a compressed payload count once all of it was
        // decoded and passed its checksums.
        let mut deferred = true;
        let mut reader: Box<dyn BufRead> = if let Some(meta) = &file.meta {
            scanned_paths.insert(file.path.clone());
            let Some(reader) = probe_reader(&file.path, meta, trust) else {
                res.incomplete = true;
                continue;
            };
            reader
        } else {
            match layout::open_active_bounded(&file.path) {
                Ok((bounded, expected)) => {
                    deferred = false;
                    res.incomplete |= expected.is_some_and(|len| len > bounded.limit());
                    Box::new(BufReader::new(bounded))
                }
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
                                Some(layout::payload(file.path.parent()?, gen_n))
                            }
                            _ => None,
                        });
                    let Some(seg_path) = replacement.filter(|p| !scanned_paths.contains(p)) else {
                        res.incomplete = true;
                        continue;
                    };
                    if !charge_payload(&seg_path, max_bytes_budget) {
                        res.incomplete = true;
                        break;
                    }
                    if let Some((reader, trusted)) = replacement_reader(&seg_path) {
                        if !trusted {
                            // Its index could not be trusted.
                            res.incomplete = true;
                        }
                        scanned_paths.insert(seg_path);
                        use_prefilter = false;
                        reader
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
        let mut pending = BTreeSet::new();
        let mut failed = false;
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
                failed = true;
                break;
            };
            if n == 0 {
                break;
            }
            if n > *max_bytes_budget
                || (line_bytes.len() > MAX_PROBE_LINE_BYTES && !line_bytes.ends_with(b"\n"))
            {
                // A line that was read but not paid for leaves the payload
                // unverified within the budget, also when it was the last.
                *max_bytes_budget = 0;
                res.incomplete = true;
                failed = true;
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
                        if deferred {
                            if remaining.contains(&low) {
                                pending.insert(low);
                                if pending.len() == remaining.len() {
                                    break;
                                }
                            }
                        } else if remaining.remove(&low) {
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
        if deferred {
            // The rest of the payload has to pass its checksums too, within
            // the same byte budget.
            if !failed && drain(&mut reader, max_bytes_budget) {
                for id in pending {
                    remaining.remove(&id);
                    res.found.insert(id);
                }
            } else {
                res.incomplete = true;
            }
        }
    }
    Ok(res)
}

/// Charge the compressed size of the payload at `path` to `budget`. `false`
/// when it does not fit.
fn charge_payload(path: &Path, budget: &mut usize) -> bool {
    let len = std::fs::symlink_metadata(path)
        .ok()
        .filter(std::fs::Metadata::is_file)
        .map_or(0, |m| m.len());
    if len > *budget as u64 {
        return false;
    }
    *budget -= len as usize;
    true
}

/// Read the rest of `reader`, charging what it decodes to `budget`. `false`
/// when it does not end within the budget or fails.
fn drain(reader: &mut dyn BufRead, budget: &mut usize) -> bool {
    loop {
        let n = match reader.fill_buf() {
            Ok([]) => return true,
            Ok(buf) => buf.len(),
            Err(_) => return false,
        };
        if n > *budget {
            *budget = 0;
            return false;
        }
        *budget -= n;
        reader.consume(n);
    }
}

/// The lines of a segment for a span probe. A version 7 payload is read only
/// through its seal, with a trusted index.
fn probe_reader(path: &Path, meta: &SegmentMeta, trust: MetaTrust) -> Option<Box<dyn BufRead>> {
    if trust == MetaTrust::Trusted && meta.version >= 7 {
        let text = meta.sealed_text(path, |file| Box::new(BufReader::new(file)));
        return Some(Box::new(BufReader::new(text.ok()?)));
    }
    let file = fs_security::open_regular_file_read(path).ok()?;
    // Without a trusted index, a sealed payload cannot be checked: zstd
    // accepts its frames without content checksums. A damaged trailer still
    // marks a sealed payload, and a tail that cannot be read may be one.
    if meta.version >= 7 || seal::has_seal(path).unwrap_or(true) {
        return None;
    }
    let zst = zstd::stream::read::Decoder::new(file).ok()?;
    Some(Box::new(BufReader::new(zst)))
}

/// The lines of the segment that replaced an active file during a probe, and
/// whether its index is trusted.
fn replacement_reader(seg_path: &Path) -> Option<(Box<dyn BufRead>, bool)> {
    let name = seg_path.file_name()?.to_str()?;
    let layout::StoreName::Segment(n) = layout::parse_store_name(name)? else {
        return None;
    };
    let meta = layout::read_meta(&seg_path.with_file_name(layout::idx_name(n)))
        .unwrap_or_else(|| SegmentMeta::untrusted(name.to_owned()));
    let trust = meta.trust_for(seg_path);
    let reader = probe_reader(seg_path, &meta, trust)?;
    Some((reader, trust == MetaTrust::Trusted))
}

#[cfg(test)]
mod tests;
