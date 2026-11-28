//! High-speed, low-machine-cost segmented local log store (`LogFs`).
//!
//! Layout inside a store directory:
//! - `policy.json` — atomic retention & rotation configuration
//! - `active.jsonl` — append-only hot NDJSON segment (~1.0x write amplification)
//! - `seg-<min_ts>-<max_ts>-<seq>.jsonl.zst` — immutable zstd-compressed cold segment
//! - `seg-<min_ts>-<max_ts>-<seq>.meta.json` — sidecar metadata for zero-decompression pruning.

use clio_core::{LocalSink, QuerySpec, Record, Severity, SinkHealth};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::fs::{self, File, OpenOptions};
use std::io::{self, BufRead, BufReader, BufWriter, Write};
use std::path::{Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};
use thiserror::Error;

pub const ACTIVE_FILE: &str = "active.jsonl";
pub const POLICY_FILE: &str = "policy.json";
const MAX_SAMPLES_PER_GROUP: usize = 4096;

#[derive(Debug, Error)]
pub enum FsError {
    #[error("i/o error: {0}")]
    Io(#[from] io::Error),
    #[error("json error: {0}")]
    Json(#[from] serde_json::Error),
    #[error("invalid policy: {0}")]
    InvalidPolicy(&'static str),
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
            rotate_seconds: 6 * 3600,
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
        if self.segment_bytes < 4096 {
            return Err(FsError::InvalidPolicy("segment_bytes must be >= 4096"));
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

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SegmentMeta {
    pub version: u8,
    pub file: String,
    pub min_ts_ms: u64,
    pub max_ts_ms: u64,
    pub record_count: u64,
    pub raw_bytes: u64,
    pub compressed_bytes: u64,
    pub level_counts: BTreeMap<String, u64>,
    pub services: Vec<String>,
}

impl SegmentMeta {
    fn matches_query(&self, spec: &QuerySpec) -> bool {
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
            && !self.services.iter().any(|s| s == svc)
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
        true
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MaintainReport {
    pub rotated: bool,
    pub pruned_by_age: usize,
    pub pruned_by_bytes: usize,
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
    pub scanned_records: u64,
    pub matched_records: u64,
    pub segments_scanned: usize,
    pub segments_pruned: usize,
    pub groups: Vec<AggregateGroup>,
}

pub struct LogFsStore {
    dir: PathBuf,
    policy: Policy,
    writer: Option<BufWriter<File>>,
    active_bytes: u64,
    active_first_ts_ms: Option<u64>,
    written_records: u64,
    dropped_records: u64,
    store_errors: u64,
}

impl LogFsStore {
    pub fn open(dir: impl AsRef<Path>, policy: Option<Policy>) -> Result<Self, FsError> {
        let dir = dir.as_ref().to_path_buf();
        fs::create_dir_all(&dir)?;
        let policy_path = dir.join(POLICY_FILE);
        let policy = match policy {
            Some(p) => {
                p.validate()?;
                atomic_write_json(&policy_path, &p)?;
                p
            }
            None if policy_path.exists() => {
                let loaded: Policy = serde_json::from_slice(&fs::read(&policy_path)?)?;
                loaded.validate()?;
                loaded
            }
            None => {
                let default_policy = Policy::default();
                atomic_write_json(&policy_path, &default_policy)?;
                default_policy
            }
        };
        let active_path = dir.join(ACTIVE_FILE);
        let active_bytes = active_path.metadata().map_or(0, |m| m.len());
        let active_first_ts_ms = first_record_ts(&active_path);
        Ok(Self {
            dir,
            policy,
            writer: None,
            active_bytes,
            active_first_ts_ms,
            written_records: 0,
            dropped_records: 0,
            store_errors: 0,
        })
    }

    #[must_use]
    pub fn dir(&self) -> &Path {
        &self.dir
    }

    #[must_use]
    pub fn policy(&self) -> &Policy {
        &self.policy
    }

    fn ensure_writer(&mut self) -> Result<&mut BufWriter<File>, FsError> {
        if self.writer.is_none() {
            let file = OpenOptions::new()
                .create(true)
                .append(true)
                .open(self.dir.join(ACTIVE_FILE))?;
            self.active_bytes = file.metadata()?.len();
            self.writer = Some(BufWriter::with_capacity(16 * 1024, file));
        }
        Ok(self.writer.as_mut().expect("writer initialized"))
    }

    pub fn write(&mut self, record: &Record) -> Result<(), FsError> {
        let line = serde_json::to_string(record)?;
        let needed = (line.len() + 1) as u64;
        if self.active_first_ts_ms.is_none() {
            self.active_first_ts_ms = Some(record.ts_ms);
        }
        let writer = self.ensure_writer()?;
        writer.write_all(line.as_bytes())?;
        writer.write_all(b"\n")?;
        self.active_bytes = self.active_bytes.saturating_add(needed);
        self.written_records = self.written_records.saturating_add(1);

        let age_exceeded = self.active_first_ts_ms.is_some_and(|first| {
            record.ts_ms.saturating_sub(first) >= self.policy.rotate_seconds * 1000
        });
        if self.active_bytes >= self.policy.segment_bytes || age_exceeded {
            self.rotate_now(record.ts_ms)?;
        }
        Ok(())
    }

    pub fn rotate_now(&mut self, now_ms: u64) -> Result<bool, FsError> {
        if let Some(mut w) = self.writer.take() {
            w.flush()?;
        }
        let rotated = rotate_active_file(&self.dir, self.policy.zstd_level, now_ms)?;
        self.active_bytes = 0;
        self.active_first_ts_ms = None;
        Ok(rotated)
    }

    pub fn maintain_report(
        &mut self,
        now_ms: u64,
        force_rotate: bool,
    ) -> Result<MaintainReport, FsError> {
        if let Some(mut w) = self.writer.take() {
            w.flush()?;
        }
        let active_path = self.dir.join(ACTIVE_FILE);
        let active_len = active_path.metadata().map_or(0, |m| m.len());
        let first_ts = first_record_ts(&active_path);
        let age_due = first_ts
            .is_some_and(|first| now_ms.saturating_sub(first) >= self.policy.rotate_seconds * 1000);
        let rotated = if active_len > 0
            && (force_rotate || active_len >= self.policy.segment_bytes || age_due)
        {
            rotate_active_file(&self.dir, self.policy.zstd_level, now_ms)?
        } else {
            false
        };
        self.active_bytes = active_path.metadata().map_or(0, |m| m.len());
        self.active_first_ts_ms = first_record_ts(&active_path);
        let (pruned_by_age, pruned_by_bytes) = prune_segments(&self.dir, &self.policy, now_ms)?;
        let health = self.health()?;
        Ok(MaintainReport {
            rotated,
            pruned_by_age,
            pruned_by_bytes,
            health,
        })
    }
}

impl LocalSink for LogFsStore {
    type Error = FsError;
    fn write_record(&mut self, record: &Record) -> Result<(), Self::Error> {
        if let Err(err) = self.write(record) {
            self.store_errors = self.store_errors.saturating_add(1);
            self.dropped_records = self.dropped_records.saturating_add(1);
            return Err(err);
        }
        Ok(())
    }
    fn flush(&mut self) -> Result<(), Self::Error> {
        if let Some(w) = &mut self.writer {
            w.flush()?;
        }
        Ok(())
    }
    fn maintain(&mut self, now_ms: u64) -> Result<(), Self::Error> {
        let _ = self.maintain_report(now_ms, false)?;
        Ok(())
    }
    fn health(&self) -> Result<SinkHealth, Self::Error> {
        let mut h = dir_health(&self.dir)?;
        h.written_records = self.written_records;
        h.dropped_records = self.dropped_records;
        h.store_errors = self.store_errors;
        Ok(h)
    }
}

pub fn stats_dir(dir: impl AsRef<Path>) -> Result<StoreStats, FsError> {
    let dir = dir.as_ref();
    let policy_path = dir.join(POLICY_FILE);
    let policy = if policy_path.exists() {
        serde_json::from_slice(&fs::read(&policy_path)?)?
    } else {
        Policy::default()
    };
    let health = dir_health(dir)?;
    let metas = load_cold_metas(dir)?;
    let mut total_records_in_cold = 0_u64;
    let mut total_raw_bytes_in_cold = 0_u64;
    let mut total_comp = 0_u64;
    let mut level_counts_in_cold = BTreeMap::new();
    let mut services = BTreeSet::new();
    for (_, meta) in &metas {
        total_records_in_cold += meta.record_count;
        total_raw_bytes_in_cold += meta.raw_bytes;
        total_comp += meta.compressed_bytes;
        for (k, &v) in &meta.level_counts {
            *level_counts_in_cold.entry(k.clone()).or_insert(0) += v;
        }
        for s in &meta.services {
            services.insert(s.clone());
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

pub fn maintain_dir(
    dir: impl AsRef<Path>,
    policy: Option<Policy>,
    now_ms: u64,
    force_rotate: bool,
) -> Result<MaintainReport, FsError> {
    let mut store = LogFsStore::open(dir, policy)?;
    store.maintain_report(now_ms, force_rotate)
}

pub fn query_dir(dir: impl AsRef<Path>, spec: &QuerySpec) -> Result<(Vec<Record>, bool), FsError> {
    let dir = dir.as_ref();
    let limit = if spec.limit == 0 { 200 } else { spec.limit };
    let max_bytes = if spec.max_bytes == 0 {
        256 * 1024
    } else {
        spec.max_bytes
    };
    let mut records = Vec::new();
    let mut used_bytes = 0_usize;

    for (seg_path, meta) in load_cold_metas(dir)? {
        if !meta.matches_query(spec) {
            continue;
        }
        let file = match File::open(&seg_path) {
            Ok(f) => f,
            Err(err) if err.kind() == io::ErrorKind::NotFound => continue,
            Err(err) => return Err(err.into()),
        };
        let decoder = zstd::stream::read::Decoder::new(file)?;
        if scan_reader(
            BufReader::new(decoder),
            spec,
            limit,
            max_bytes,
            &mut records,
            &mut used_bytes,
        )? {
            return Ok((records, true));
        }
    }

    let active_path = dir.join(ACTIVE_FILE);
    if active_path.exists() {
        let file = File::open(active_path)?;
        if scan_reader(
            BufReader::new(file),
            spec,
            limit,
            max_bytes,
            &mut records,
            &mut used_bytes,
        )? {
            return Ok((records, true));
        }
    }
    Ok((records, false))
}

fn scan_reader<R: BufRead>(
    reader: R,
    spec: &QuerySpec,
    limit: usize,
    max_bytes: usize,
    out: &mut Vec<Record>,
    used_bytes: &mut usize,
) -> Result<bool, FsError> {
    for line in reader.lines() {
        let line = line?;
        if line.trim().is_empty() {
            continue;
        }
        let Ok(rec) = serde_json::from_str::<Record>(&line) else {
            continue;
        };
        if !spec.matches(&rec) {
            continue;
        }
        let est = line.len() + 2;
        if out.len() >= limit || (*used_bytes + est > max_bytes && !out.is_empty()) {
            return Ok(true);
        }
        *used_bytes += est;
        out.push(rec);
    }
    Ok(false)
}

pub fn tail_dir(dir: impl AsRef<Path>, n: usize) -> Result<Vec<Record>, FsError> {
    let dir = dir.as_ref();
    let n = n.max(1);
    let mut ring = VecDeque::with_capacity(n);
    let active_path = dir.join(ACTIVE_FILE);
    if active_path.exists() {
        for line in BufReader::new(File::open(&active_path)?).lines() {
            let line = line?;
            if let Ok(rec) = serde_json::from_str::<Record>(&line) {
                if ring.len() == n {
                    ring.pop_front();
                }
                ring.push_back(rec);
            }
        }
    }
    if ring.len() < n {
        let metas = load_cold_metas(dir)?;
        if let Some((seg_path, _)) = metas.last()
            && let Ok(file) = File::open(seg_path)
        {
            let mut cold = Vec::new();
            let decoder = zstd::stream::read::Decoder::new(file)?;
            for line in BufReader::new(decoder).lines() {
                if let Ok(rec) = serde_json::from_str::<Record>(&line?) {
                    cold.push(rec);
                }
            }
            let need = n.saturating_sub(ring.len());
            let start = cold.len().saturating_sub(need);
            let mut combined = cold[start..].to_vec();
            combined.extend(ring);
            return Ok(combined);
        }
    }
    Ok(ring.into_iter().collect())
}

#[derive(Default)]
struct GroupAcc {
    count: u64,
    error_count: u64,
    samples_total: u64,
    min: f64,
    max: f64,
    sum: f64,
    reservoir: Vec<f64>,
}

impl GroupAcc {
    fn observe(&mut self, rec: &Record, metric_field: Option<&str>) {
        self.count += 1;
        if rec.level >= Severity::Error {
            self.error_count += 1;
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

pub fn aggregate_dir(
    dir: impl AsRef<Path>,
    spec: &AggregateSpec,
) -> Result<AggregateResult, FsError> {
    let dir = dir.as_ref();
    let mut groups: BTreeMap<(Option<u64>, BTreeMap<String, String>), GroupAcc> = BTreeMap::new();
    let mut scanned_records = 0_u64;
    let mut matched_records = 0_u64;
    let mut segments_scanned = 0_usize;
    let mut segments_pruned = 0_usize;

    let mut consume = |line: &str| {
        if line.trim().is_empty() {
            return;
        }
        scanned_records += 1;
        let Ok(rec) = serde_json::from_str::<Record>(line) else {
            return;
        };
        if !spec.filter.matches(&rec) {
            return;
        }
        matched_records += 1;
        let bucket = spec
            .bucket_ms
            .filter(|&b| b > 0)
            .map(|b| (rec.ts_ms / b) * b);
        let mut key = BTreeMap::new();
        for dim in &spec.group_by {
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
        groups
            .entry((bucket, key))
            .or_default()
            .observe(&rec, spec.metric_field.as_deref());
    };

    for (seg_path, meta) in load_cold_metas(dir)? {
        if !meta.matches_query(&spec.filter) {
            segments_pruned += 1;
            continue;
        }
        let Ok(file) = File::open(&seg_path) else {
            continue;
        };
        segments_scanned += 1;
        let decoder = zstd::stream::read::Decoder::new(file)?;
        for line in BufReader::new(decoder).lines() {
            consume(&line?);
        }
    }

    let active_path = dir.join(ACTIVE_FILE);
    if active_path.exists() {
        segments_scanned += 1;
        for line in BufReader::new(File::open(active_path)?).lines() {
            consume(&line?);
        }
    }

    let mut out: Vec<AggregateGroup> = groups
        .into_iter()
        .map(|((bucket, key), acc)| acc.finish(bucket, key))
        .collect();
    out.sort_by(|a, b| {
        b.count
            .cmp(&a.count)
            .then_with(|| a.bucket_ms.cmp(&b.bucket_ms))
    });
    if spec.top > 0 && out.len() > spec.top {
        out.truncate(spec.top);
    }

    Ok(AggregateResult {
        scanned_records,
        matched_records,
        segments_scanned,
        segments_pruned,
        groups: out,
    })
}

fn rotate_active_file(dir: &Path, zstd_level: i32, now_ms: u64) -> Result<bool, FsError> {
    let active = dir.join(ACTIVE_FILE);
    if !active.exists() || active.metadata()?.len() == 0 {
        return Ok(false);
    }
    let staged = dir.join(format!(".rotating-{now_ms}-{}.jsonl", std::process::id()));
    fs::rename(&active, &staged)?;

    let mut min_ts = u64::MAX;
    let mut max_ts = 0_u64;
    let mut count = 0_u64;
    let mut raw_bytes = 0_u64;
    let mut level_counts = BTreeMap::new();
    let mut services = BTreeSet::new();

    let tmp_zst = dir.join(format!(
        ".seg-{now_ms}-{}.jsonl.zst.tmp",
        std::process::id()
    ));
    {
        let reader = BufReader::new(File::open(&staged)?);
        let out_file = File::create(&tmp_zst)?;
        let mut encoder = zstd::stream::write::Encoder::new(out_file, zstd_level)?;
        for line in reader.lines() {
            let line = line?;
            if line.trim().is_empty() {
                continue;
            }
            raw_bytes += (line.len() + 1) as u64;
            if let Ok(rec) = serde_json::from_str::<Record>(&line) {
                min_ts = min_ts.min(rec.ts_ms);
                max_ts = max_ts.max(rec.ts_ms);
                count += 1;
                *level_counts
                    .entry(rec.level.as_str().to_owned())
                    .or_insert(0) += 1;
                services.insert(rec.service);
            }
            encoder.write_all(line.as_bytes())?;
            encoder.write_all(b"\n")?;
        }
        encoder.finish()?;
    }

    if count == 0 {
        let _ = fs::remove_file(&tmp_zst);
        let _ = fs::remove_file(&staged);
        return Ok(false);
    }

    let compressed_bytes = tmp_zst.metadata()?.len();
    let mut seq = 0_u32;
    let base = loop {
        let candidate = format!("seg-{min_ts:016}-{max_ts:016}-{seq:04}");
        if !dir.join(format!("{candidate}.jsonl.zst")).exists() {
            break candidate;
        }
        seq += 1;
    };
    let final_zst_name = format!("{base}.jsonl.zst");
    let final_zst = dir.join(&final_zst_name);
    let final_meta = dir.join(format!("{base}.meta.json"));

    fs::rename(&tmp_zst, &final_zst)?;
    let meta = SegmentMeta {
        version: 1,
        file: final_zst_name,
        min_ts_ms: min_ts,
        max_ts_ms: max_ts,
        record_count: count,
        raw_bytes,
        compressed_bytes,
        level_counts,
        services: services.into_iter().collect(),
    };
    atomic_write_json(&final_meta, &meta)?;
    let _ = fs::remove_file(&staged);
    Ok(true)
}

fn prune_segments(dir: &Path, policy: &Policy, now_ms: u64) -> Result<(usize, usize), FsError> {
    let cutoff_ms = now_ms.saturating_sub(policy.retain_seconds.saturating_mul(1000));
    let mut metas = load_cold_metas(dir)?;
    let mut pruned_by_age = 0_usize;
    let mut pruned_by_bytes = 0_usize;

    let mut remaining = Vec::new();
    for (seg_path, meta) in metas.drain(..) {
        if meta.max_ts_ms < cutoff_ms {
            remove_segment_pair(&seg_path);
            pruned_by_age += 1;
        } else {
            remaining.push((seg_path, meta));
        }
    }

    let active_bytes = dir.join(ACTIVE_FILE).metadata().map_or(0, |m| m.len());
    let mut total_bytes: u64 = active_bytes
        + remaining
            .iter()
            .map(|(_, m)| m.compressed_bytes)
            .sum::<u64>();
    let mut idx = 0;
    while total_bytes > policy.max_bytes && idx < remaining.len() {
        let (seg_path, meta) = &remaining[idx];
        remove_segment_pair(seg_path);
        total_bytes = total_bytes.saturating_sub(meta.compressed_bytes);
        pruned_by_bytes += 1;
        idx += 1;
    }
    Ok((pruned_by_age, pruned_by_bytes))
}

fn remove_segment_pair(seg_path: &Path) {
    let _ = fs::remove_file(seg_path);
    if let Some(name) = seg_path.file_name().and_then(|s| s.to_str())
        && let Some(stem) = name.strip_suffix(".jsonl.zst")
    {
        let _ = fs::remove_file(seg_path.with_file_name(format!("{stem}.meta.json")));
    }
}

fn load_cold_metas(dir: &Path) -> Result<Vec<(PathBuf, SegmentMeta)>, FsError> {
    let mut items = Vec::new();
    if !dir.exists() {
        return Ok(items);
    }
    for entry in fs::read_dir(dir)? {
        let path = entry?.path();
        let Some(name) = path.file_name().and_then(|n| n.to_str()) else {
            continue;
        };
        if !name.ends_with(".meta.json") {
            continue;
        }
        let Ok(bytes) = fs::read(&path) else {
            continue;
        };
        let Ok(meta) = serde_json::from_slice::<SegmentMeta>(&bytes) else {
            continue;
        };
        let seg_path = dir.join(&meta.file);
        if seg_path.exists() {
            items.push((seg_path, meta));
        }
    }
    items.sort_by_key(|(_, m)| (m.min_ts_ms, m.max_ts_ms));
    Ok(items)
}

fn dir_health(dir: &Path) -> Result<SinkHealth, FsError> {
    let active_path = dir.join(ACTIVE_FILE);
    let hot_bytes = active_path.metadata().map_or(0, |m| m.len());
    let metas = load_cold_metas(dir)?;
    let cold_bytes: u64 = metas.iter().map(|(_, m)| m.compressed_bytes).sum();
    let mut oldest = metas.first().map(|(_, m)| m.min_ts_ms);
    let mut newest = metas.last().map(|(_, m)| m.max_ts_ms);
    if let Some(first_active) = first_record_ts(&active_path) {
        oldest = Some(oldest.map_or(first_active, |o| o.min(first_active)));
    }
    if let Some(last_active) = last_record_ts(&active_path) {
        newest = Some(newest.map_or(last_active, |n| n.max(last_active)));
    }
    let actual_retention_seconds = match (oldest, newest) {
        (Some(o), Some(n)) if n >= o => (n - o) / 1000,
        _ => 0,
    };
    Ok(SinkHealth {
        written_records: 0,
        dropped_records: 0,
        store_errors: 0,
        hot_bytes,
        cold_bytes,
        segment_count: metas.len() + usize::from(hot_bytes > 0),
        oldest_ts_ms: oldest,
        newest_ts_ms: newest,
        actual_retention_seconds,
    })
}

fn first_record_ts(path: &Path) -> Option<u64> {
    let file = File::open(path).ok()?;
    for line in BufReader::new(file).lines().map_while(Result::ok) {
        if let Ok(rec) = serde_json::from_str::<Record>(&line) {
            return Some(rec.ts_ms);
        }
    }
    None
}

fn last_record_ts(path: &Path) -> Option<u64> {
    let file = File::open(path).ok()?;
    let mut last = None;
    for line in BufReader::new(file).lines().map_while(Result::ok) {
        if let Ok(rec) = serde_json::from_str::<Record>(&line) {
            last = Some(rec.ts_ms);
        }
    }
    last
}

fn atomic_write_json<T: Serialize>(path: &Path, value: &T) -> Result<(), FsError> {
    let tmp = path.with_extension(format!("tmp.{}", std::process::id()));
    fs::write(&tmp, serde_json::to_vec_pretty(value)?)?;
    fs::rename(&tmp, path)?;
    Ok(())
}

#[must_use]
pub fn now_epoch_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_millis() as u64)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn rotates_compresses_prunes_and_aggregates_with_segment_skipping() {
        let dir =
            std::env::temp_dir().join(format!("clio-fs-{}-{}", std::process::id(), now_epoch_ms()));
        let _ = fs::remove_dir_all(&dir);
        let policy = Policy {
            retain_seconds: 3600,
            rotate_seconds: 600,
            segment_bytes: 4096,
            max_bytes: 16 * 1024,
            zstd_level: 3,
        };
        let mut store = LogFsStore::open(&dir, Some(policy)).expect("open");
        let t0 = 1_795_800_000_000_u64;
        for i in 0..80_u64 {
            let mut fields = BTreeMap::new();
            fields.insert("latency_ms".into(), json!(10.0 + (i % 25) as f64));
            store
                .write(&Record {
                    ts_ms: t0 + i * 1000,
                    id: Some(format!("rec-{i}")),
                    level: if i % 10 == 0 {
                        Severity::Error
                    } else {
                        Severity::Info
                    },
                    service: if i < 40 {
                        "alpha".into()
                    } else {
                        "beta".into()
                    },
                    code: Some(if i % 10 == 0 {
                        "E_TIMEOUT".into()
                    } else {
                        "OK".into()
                    }),
                    trace_id: None,
                    msg: format!("processed request #{i} with payload padding for compression"),
                    fields,
                })
                .expect("write");
        }
        store.rotate_now(t0 + 90_000).expect("rotate");
        let st = stats_dir(&dir).expect("stats");
        assert_eq!(st.total_records_in_cold, 80);
        assert!(st.compression_ratio > 2.0);
        let agg = aggregate_dir(
            &dir,
            &AggregateSpec {
                filter: QuerySpec {
                    service: Some("beta".into()),
                    ..QuerySpec::default()
                },
                group_by: vec!["service".into(), "level".into()],
                bucket_ms: None,
                metric_field: Some("latency_ms".into()),
                top: 10,
            },
        )
        .expect("agg");
        assert_eq!(agg.matched_records, 40);
        assert!(agg.segments_pruned >= 1);
        assert!(agg.groups[0].metric.as_ref().expect("metric").p95 >= 20.0);
        let rep = store
            .maintain_report(t0 + 10_000_000, false)
            .expect("maintain");
        assert!(rep.pruned_by_age >= 1);
        assert_eq!(rep.health.cold_bytes, 0);
        let _ = fs::remove_dir_all(&dir);
    }
}
