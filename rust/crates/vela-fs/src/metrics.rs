//! Metric interval files (storage §8, data model §6): computed from log
//! streams, one file per emitter and interval, replaced atomically so an
//! interval can never be counted twice.

use crate::{FsError, Need, atomic_write_json, fs_security, group_key, pruned_watermark_checked};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use std::collections::{BTreeMap, BTreeSet};
use std::fs::{self, File};
use std::path::{Path, PathBuf};
use vela_core::{
    DataPoint, ExpHistogram, ExplicitHistogram, Number, PointValue, QuerySpec, Severity,
};

const SCHEMA: &str = "vela-metric-interval";
pub const INTERVAL_SCHEMA_V2: &str = "vela-metric-interval-v2";
pub const OTLP_INGEST_JOB_HASH: &str = "otlp-ingest";
const JOB_FILE: &str = "job.json";
const LOCK_FILE: &str = "owner.lock";
const MIN_INTERVAL_MS: u64 = 10_000;
const DEFAULT_LATENESS_MS: u64 = 120_000;
const OVERFLOW_ATTR: &str = "otel.metric.overflow";

/// What an emitter computes. Its identity is `emitter` plus [`Self::hash`].
#[derive(Debug, Clone)]
pub struct MetricJob {
    /// Emitter id: `[A-Za-z0-9._-]{1,64}`.
    pub emitter: String,
    /// Metric name prefix, e.g. `vela.logs` → `vela.logs.records`.
    pub name_prefix: String,
    /// Interval width (≥ 10 s).
    pub interval_ms: u64,
    /// Row selection; its time bounds are ignored.
    pub filter: QuerySpec,
    /// Grouping dimensions, which become the point attributes.
    pub group_by: Vec<String>,
    /// Numeric field recorded into an exponential histogram.
    pub metric_field: Option<String>,
    /// Series per metric and interval, including the overflow series.
    pub max_points_per_metric: usize,
    /// Late-arrival allowance; intervals ending within `2 × lateness + width`
    /// of now are recomputed on every run.
    pub lateness_ms: u64,
    /// Interval files older than this are deleted.
    pub retain_ms: u64,
}

impl MetricJob {
    #[must_use]
    pub fn new(emitter: &str, interval_ms: u64) -> Self {
        Self {
            emitter: emitter.to_owned(),
            name_prefix: "vela.logs".to_owned(),
            interval_ms,
            filter: QuerySpec::default(),
            group_by: vec!["service".to_owned(), "level".to_owned()],
            metric_field: None,
            max_points_per_metric: 2000,
            lateness_ms: DEFAULT_LATENESS_MS,
            retain_ms: 30 * 24 * 3600 * 1000,
        }
    }

    fn validate(&self) -> Result<(), FsError> {
        let ok_id = !self.emitter.is_empty()
            && self.emitter.len() <= 64
            && self
                .emitter
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b"._-".contains(&b))
            && !self.emitter.starts_with('.');
        if !ok_id {
            return Err(FsError::InvalidJob(format!(
                "emitter id `{}` must match [A-Za-z0-9._-]{{1,64}}",
                self.emitter
            )));
        }
        if self.emitter.to_ascii_lowercase().starts_with("otlp-") {
            return Err(FsError::InvalidJob(format!(
                "emitter id `{}` uses the reserved `otlp-` daemon namespace",
                self.emitter
            )));
        }
        if self.interval_ms < MIN_INTERVAL_MS {
            return Err(FsError::InvalidJob("interval must be at least 10s".into()));
        }
        if let Some(field) = &self.metric_field
            && (field == "records" || field == "errors")
        {
            return Err(FsError::InvalidJob(format!(
                "--metric-field `{field}` collides with the built-in `{}.{field}` metric",
                self.name_prefix
            )));
        }
        if self.max_points_per_metric < 2 {
            return Err(FsError::InvalidJob(
                "max_points_per_metric must be at least 2".into(),
            ));
        }
        Ok(())
    }

    /// Hash of everything that changes what an interval contains.
    #[must_use]
    pub fn hash(&self) -> String {
        let def = serde_json::json!({
            "name_prefix": self.name_prefix,
            "interval_ms": self.interval_ms,
            "min_level": self.filter.min_level,
            "service": self.filter.service,
            "code": self.filter.code,
            "contains": self.filter.contains,
            "field_equals": self.filter.field_equals,
            "filter": self.filter.filter,
            "group_by": self.group_by,
            "metric_field": self.metric_field,
            "max_points_per_metric": self.max_points_per_metric,
        });
        // FNV-1a 64: stable across releases and platforms.
        let mut h: u64 = 0xcbf2_9ce4_8422_2325;
        for b in def.to_string().bytes() {
            h ^= u64::from(b);
            h = h.wrapping_mul(0x0100_0000_01b3);
        }
        format!("{h:016x}")
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct JobRecord {
    pub emitter: String,
    pub job_hash: String,
    pub interval_ms: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum IntervalStatus {
    Complete,
    Partial,
    Stale,
    Missing,
}

/// How completely the input was scanned for an interval.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Coverage {
    pub complete: bool,
    /// Input files that could not be read during the scan.
    pub unreadable_files: usize,
    /// Retention had already removed input from this interval.
    pub retention_gap: bool,
    /// Newest effective time (ms) retention had removed from the inputs.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pruned_until_ms: Option<u64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct IntervalFile {
    pub schema: String,
    pub emitter: String,
    pub job_hash: String,
    pub interval_ms: u64,
    /// Interval index: covers `(k·I, (k+1)·I]`.
    pub k: u64,
    pub status: IntervalStatus,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stale_reason: Option<String>,
    pub coverage: Coverage,
    pub computed_unix_nano: u64,
    pub points: Vec<DataPoint>,
}

#[derive(Debug, Clone, Default, Serialize)]
pub struct EmitReport {
    pub emitter: String,
    pub intervals_written: usize,
    pub intervals_partial: usize,
    /// Kept their stored points because the new scan was weaker.
    pub intervals_stale: usize,
    pub intervals_deleted: usize,
    pub records_matched: u64,
}

fn emitter_dir(out: &Path, emitter: &str) -> PathBuf {
    out.join("metrics").join(emitter)
}

fn interval_path(dir: &Path, k: u64) -> PathBuf {
    dir.join(format!("{k:020}.json"))
}

fn parse_interval_name(name: &str) -> Option<u64> {
    let stem = name.strip_suffix(".json")?;
    (stem.len() == 20).then(|| stem.parse().ok()).flatten()
}

/// Canonicalize `path`, or canonicalize its deepest existing ancestor and
/// re-append the missing suffix so missing paths stay consistent with existing
/// ones across symlinked directories (such as macOS `/var` -> `/private/var`).
fn canonicalize_or_normalize(path: &Path) -> PathBuf {
    if let Ok(canon) = fs::canonicalize(path) {
        return canon;
    }
    let abs = std::path::absolute(path).unwrap_or_else(|_| path.to_path_buf());
    let mut cur = abs.as_path();
    let mut suffix = Vec::new();
    while let Some(name) = cur.file_name() {
        let Some(parent) = cur.parent() else {
            break;
        };
        suffix.push(name.to_os_string());
        if let Ok(mut base) = fs::canonicalize(parent) {
            for part in suffix.into_iter().rev() {
                base.push(part);
            }
            return base;
        }
        cur = parent;
    }
    abs
}

fn list_intervals(dir: &Path) -> Vec<u64> {
    let mut ks: Vec<u64> = fs::read_dir(dir)
        .into_iter()
        .flatten()
        .flatten()
        .filter_map(|e| e.file_name().to_str().and_then(parse_interval_name))
        .collect();
    ks.sort_unstable();
    ks
}

/// Maximum `job.json` size read by offline metric readers (R16#30).
const MAX_JOB_FILE_BYTES: usize = 64 * 1024;
/// Maximum interval file size read by offline metric readers (R16#30).
const MAX_INTERVAL_FILE_BYTES: usize = 16 * 1024 * 1024;

fn read_interval_checked(dir: &Path, k: u64) -> Result<Option<IntervalFile>, String> {
    read_interval_paced(dir, k, None)
}
fn read_interval_paced(
    dir: &Path,
    k: u64,
    pace: Option<&vela_compute::Pacer>,
) -> Result<Option<IntervalFile>, String> {
    let path = interval_path(dir, k);
    let max = pace.map_or(MAX_INTERVAL_FILE_BYTES, |p| {
        MAX_INTERVAL_FILE_BYTES.min(p.limits.max_memory_bytes / 2)
    });
    let bytes = match crate::compute::bounded(&path, max, pace) {
        Ok(b) => b,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(err) => return Err(format!("read `{}`: {err}", path.display())),
    };
    serde_json::from_slice(&bytes)
        .map(Some)
        .map_err(|err| format!("parse `{}`: {err}", path.display()))
}

fn read_interval(dir: &Path, k: u64) -> Option<IntervalFile> {
    read_interval_checked(dir, k).ok().flatten()
}

#[derive(Default)]
struct Series {
    records: u64,
    errors: u64,
    hist: Option<ExpHistogram>,
}

type Key = BTreeMap<String, String>;

fn overflow_key() -> Key {
    BTreeMap::from([(OVERFLOW_ATTR.to_owned(), "true".to_owned())])
}

/// Intervals computed per scan, bounding accumulator memory in backfills.
const INTERVALS_PER_SCAN: usize = 64;

/// Whether `new` misses input that `stored` had.
fn weaker(new: &Coverage, stored: &Coverage) -> bool {
    let more_pruned = new.retention_gap
        && (!stored.retention_gap || new.pruned_until_ms > stored.pruned_until_ms);
    more_pruned || new.unreadable_files > stored.unreadable_files
}

fn fnv64(text: &str) -> String {
    let mut h: u64 = 0xcbf2_9ce4_8422_2325;
    for b in text.bytes() {
        h ^= u64::from(b);
        h = h.wrapping_mul(0x0100_0000_01b3);
    }
    format!("{h:016x}")
}

/// Compute and write the metric intervals of `job` from the log streams in
/// `inputs` into the metrics directory `out` (which this call owns while it
/// runs). Recomputes the recent window and any stored interval that is not
/// complete; with `from_ms`/`to_ms`, the closed intervals in that range
/// instead of the recent window.
pub fn emit_metrics(
    inputs: &[PathBuf],
    out: &Path,
    job: &MetricJob,
    now_ms: u64,
    from_ms: Option<u64>,
    to_ms: Option<u64>,
) -> Result<EmitReport, FsError> {
    let pace = crate::compute::fast();
    emit_metrics_paced(inputs, out, job, now_ms, (from_ms, to_ms), &pace)
}

/// Intervals that were not read completely in time say so, and the next run
/// computes them again.
pub fn emit_metrics_paced(
    inputs: &[PathBuf],
    out: &Path,
    job: &MetricJob,
    now_ms: u64,
    (from_ms, to_ms): (Option<u64>, Option<u64>),
    pace: &vela_compute::Pacer,
) -> Result<EmitReport, FsError> {
    job.validate()?;
    // The job is bound to its inputs: the same emitter must not switch streams.
    let mut canonical: Vec<String> = inputs
        .iter()
        .map(|p| {
            // An absolute, ancestor-canonicalized path even when the input is
            // missing right now, so a temporarily missing input (including under
            // symlinked OS prefixes such as macOS `/var` -> `/private/var`)
            // reports stale intervals rather than a changed job.
            canonicalize_or_normalize(p).to_string_lossy().into_owned()
        })
        .collect();
    canonical.sort();
    canonical.dedup();
    if canonical.is_empty() {
        return Err(FsError::InvalidJob(
            "at least one input stream is required".into(),
        ));
    }
    // Metrics live in their own directory, never inside a log stream.
    let out_abs = canonicalize_or_normalize(out);
    for dir in out_abs.ancestors() {
        if dir.join(crate::POLICY_FILE).exists() || dir.join("active.jsonl").exists() {
            return Err(FsError::InvalidJob(format!(
                "--out {} is inside the log stream {}",
                out.display(),
                dir.display()
            )));
        }
    }
    fs_security::ensure_private_dir(out)?;
    let lock = fs_security::open_private_file_rw(&out.join(LOCK_FILE), true)?;
    match lock.try_lock() {
        Ok(()) => {}
        Err(fs::TryLockError::WouldBlock) => return Err(FsError::StreamBusy),
        Err(fs::TryLockError::Error(err)) => return Err(err.into()),
    }
    let metrics_root = out.join("metrics");
    fs_security::ensure_private_dir(&metrics_root)?;
    let dir = emitter_dir(out, &job.emitter);
    fs_security::ensure_private_dir(&dir)?;
    let _emitter_lock = lock_metrics_emitter(&dir)?;
    let job_hash = fnv64(&format!("{}\n{}", job.hash(), canonical.join("\n")));
    let job_path = dir.join(JOB_FILE);
    let record = JobRecord {
        emitter: job.emitter.clone(),
        job_hash: job_hash.clone(),
        interval_ms: job.interval_ms,
    };
    let encoded = serde_json::to_vec_pretty(&record)?;
    match fs_security::write_new_private_excl(&job_path, &encoded) {
        Ok(()) => {}
        Err(err) if err.kind() == std::io::ErrorKind::AlreadyExists => {
            let bytes = fs_security::read_private_file(&job_path)?;
            let stored: JobRecord = serde_json::from_slice(&bytes)?;
            if stored.emitter != job.emitter
                || stored.job_hash != job_hash
                || stored.interval_ms != job.interval_ms
            {
                return Err(FsError::JobChanged(job.emitter.clone()));
            }
        }
        Err(err) => return Err(err.into()),
    }

    let width = job.interval_ms;
    let mut report = EmitReport {
        emitter: job.emitter.clone(),
        ..EmitReport::default()
    };
    // Delete expired intervals first.
    let oldest_kept = now_ms.saturating_sub(job.retain_ms) / width;
    for k in list_intervals(&dir) {
        if k < oldest_kept && fs::remove_file(interval_path(&dir, k)).is_ok() {
            report.intervals_deleted += 1;
        }
    }

    // Closed intervals only: (k+1)·I ≤ now (and ≤ `to_ms` when given).
    let end_ms = to_ms.map_or(now_ms, |t| t.min(now_ms));
    let Some(last) = (end_ms / width).checked_sub(1) else {
        return Ok(report);
    };
    let window_ms = 2 * job.lateness_ms + width;
    let first = from_ms.map_or_else(
        || now_ms.saturating_sub(window_ms) / width,
        |from| from / width,
    );
    let mut ks: BTreeSet<u64> = (first.max(oldest_kept)..=last).collect();
    if from_ms.is_none() && to_ms.is_none() {
        for k in list_intervals(&dir) {
            if k >= oldest_kept
                && k <= last
                && read_interval(&dir, k).is_some_and(|f| f.status != IntervalStatus::Complete)
            {
                ks.insert(k);
            }
        }
    }
    let ks: Vec<u64> = ks.into_iter().collect();
    let computed_unix_nano = crate::now_epoch_ms().saturating_mul(1_000_000);
    let inputs = inputs_dedup(inputs);
    for chunk in ks.chunks(INTERVALS_PER_SCAN) {
        emit_chunk(
            &inputs,
            job,
            &job_hash,
            &dir,
            chunk,
            computed_unix_nano,
            pace,
            &mut report,
        )?;
    }
    drop(lock);
    Ok(report)
}

/// Inputs without repeated paths, so a stream is never scanned twice.
fn inputs_dedup(inputs: &[PathBuf]) -> Vec<PathBuf> {
    let mut seen = BTreeSet::new();
    inputs
        .iter()
        .filter(|p| seen.insert(fs::canonicalize(p).unwrap_or_else(|_| (*p).clone())))
        .cloned()
        .collect()
}

#[allow(clippy::too_many_arguments)]
fn emit_chunk(
    inputs: &[PathBuf],
    job: &MetricJob,
    job_hash: &str,
    dir: &Path,
    ks: &[u64],
    computed_unix_nano: u64,
    pace: &vela_compute::Pacer,
    report: &mut EmitReport,
) -> Result<(), FsError> {
    let width = job.interval_ms;
    let (Some(&min_k), Some(&max_k)) = (ks.first(), ks.last()) else {
        return Ok(());
    };
    let wanted: BTreeSet<u64> = ks.iter().copied().collect();
    let mut spec = job.filter.clone();
    spec.from_ms = Some(min_k * width + 1);
    spec.to_ms = Some((max_k + 1) * width);
    let cap = job.max_points_per_metric;
    let mut acc: BTreeMap<u64, BTreeMap<Key, Series>> = BTreeMap::new();
    let mut unreadable = 0_usize;
    let mut pruned_until: Option<u64> = None;
    for input in inputs {
        // A missing (or emptied and recreated) input is missing data, not an
        // empty stream.
        let is_stream = input.join(crate::POLICY_FILE).exists()
            || crate::layout::list(input)
                .is_ok_and(|l| !l.segments.is_empty() || !l.actives.is_empty());
        if !is_stream {
            unreadable += 1;
            continue;
        }
        let gaps = crate::query::visit_files(input, Some(&spec), Need::Nothing, pace, |rec| {
            let k = rec.ts_ms.saturating_sub(1) / width;
            if !wanted.contains(&k) {
                return;
            }
            report.records_matched += 1;
            let groups = acc.entry(k).or_default();
            let mut key = group_key(rec, &job.group_by);
            // Bound memory while scanning: new series beyond the cap go
            // to the overflow series.
            if !groups.contains_key(&key) && groups.len() >= cap - 1 {
                key = overflow_key();
            }
            let series = groups.entry(key).or_default();
            series.records += 1;
            if rec.level >= Severity::Error {
                series.errors += 1;
            }
            if let Some(field) = &job.metric_field
                && let Some(v) = rec.fields.get(field).and_then(Value::as_f64)
            {
                series
                    .hist
                    .get_or_insert_with(ExpHistogram::default)
                    .record(v);
            }
        })?;
        unreadable += gaps.unreadable + usize::from(gaps.out_of_time);
        match pruned_watermark_checked(input) {
            Ok(Some(p)) => {
                pruned_until = Some(pruned_until.map_or(p, |q: u64| q.max(p)));
            }
            Ok(None) => {}
            Err(_) => {
                // Corrupt/unreadable `pruned.json` must mark derived metrics incomplete (R15#13).
                unreadable += 1;
            }
        }
    }

    for &k in ks {
        let start_ms = k * width;
        // Retention removed records with effective time ≤ the watermark.
        let retention_gap = pruned_until.is_some_and(|p| p > start_ms);
        let coverage = Coverage {
            complete: unreadable == 0 && !retention_gap,
            unreadable_files: unreadable,
            retention_gap,
            pruned_until_ms: pruned_until,
        };
        let path = interval_path(dir, k);
        if let Some(mut stored) = read_interval(dir, k)
            && weaker(&coverage, &stored.coverage)
        {
            // Never replace stored points with a scan that saw less input.
            if stored.status != IntervalStatus::Stale {
                stored.status = IntervalStatus::Stale;
                stored.stale_reason = Some(if coverage.retention_gap {
                    "recomputation saw input removed by retention".to_owned()
                } else {
                    format!("recomputation could not read {unreadable} inputs or files")
                });
                atomic_write_json(&path, &stored)?;
            }
            report.intervals_stale += 1;
            continue;
        }
        let points = build_points(job, k, acc.remove(&k).unwrap_or_default());
        let status = if coverage.complete {
            IntervalStatus::Complete
        } else {
            report.intervals_partial += 1;
            IntervalStatus::Partial
        };
        atomic_write_json(
            &path,
            &IntervalFile {
                schema: SCHEMA.to_owned(),
                emitter: job.emitter.clone(),
                job_hash: job_hash.to_owned(),
                interval_ms: width,
                k,
                status,
                stale_reason: None,
                coverage,
                computed_unix_nano,
                points,
            },
        )?;
        report.intervals_written += 1;
    }
    Ok(())
}

fn build_points(job: &MetricJob, k: u64, groups: BTreeMap<Key, Series>) -> Vec<DataPoint> {
    let start = k.saturating_mul(job.interval_ms).saturating_mul(1_000_000);
    let end = (k + 1)
        .saturating_mul(job.interval_ms)
        .saturating_mul(1_000_000);
    let mut points = Vec::new();
    for (key, series) in groups {
        let attributes: Map<String, Value> = key
            .into_iter()
            .map(|(k, v)| {
                if k == OVERFLOW_ATTR {
                    (k, Value::Bool(true))
                } else {
                    (k, Value::String(v))
                }
            })
            .collect();
        let point = |name: &str, value: PointValue| DataPoint {
            name: format!("{}.{name}", job.name_prefix),
            attributes: attributes.clone(),
            stream_meta: Map::new(),
            start_time_unix_nano: start,
            time_unix_nano: end,
            value,
        };
        let count = |n: u64| PointValue::Sum(Number::int(i64::try_from(n).unwrap_or(i64::MAX)));
        points.push(point("records", count(series.records)));
        points.push(point("errors", count(series.errors)));
        if let (Some(field), Some(hist)) = (&job.metric_field, series.hist) {
            points.push(point(field, PointValue::ExpHistogram(hist)));
        }
    }
    points
}

/// What `vela metrics` reads.
#[derive(Debug, Clone, Default)]
pub struct MetricsQuery {
    pub emitter: Option<String>,
    /// Metric names to keep (all when empty).
    pub names: Vec<String>,
    pub from_ms: u64,
    pub to_ms: u64,
    /// Add series of different emitters together.
    pub combine_emitters: bool,
}

#[derive(Debug, Clone, Serialize)]
pub struct IntervalState {
    pub emitter: String,
    pub k: u64,
    pub start_ms: u64,
    pub end_ms: u64,
    pub status: IntervalStatus,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
}

#[derive(Debug, Clone, Serialize)]
pub struct SeriesSummary {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub emitter: Option<String>,
    pub name: String,
    pub attributes: Map<String, Value>,
    #[serde(default, skip_serializing_if = "Map::is_empty")]
    pub stream_meta: Map<String, Value>,
    pub kind: &'static str,
    /// Sum total (an integer when every point was), or the last gauge value.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub value: Option<Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub histogram: Option<HistogramSummary>,
}

#[derive(Debug, Clone, Serialize)]
pub struct HistogramSummary {
    pub count: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub sum: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub min: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub p50: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub p95: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub p99: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub relative_error: Option<f64>,
    /// Values with magnitude up to this were counted as zero (exponential histograms only).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub zero_threshold: Option<f64>,
    /// Histograms with incompatible schema that could not be merged.
    pub unmerged: u64,
}

#[derive(Debug, Clone, Serialize)]
pub struct MetricsReport {
    /// `complete` only when every interval of every emitter is complete and all
    /// series aggregated without precision loss, overflow, or unmerged histograms.
    pub coverage: &'static str,
    pub intervals_complete: usize,
    /// Intervals that are partial, stale, or missing.
    pub intervals_incomplete: Vec<IntervalState>,
    /// Aggregation-level partial coverage reasons (e.g. unmerged histograms, float overflow).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub reasons: Vec<String>,
    pub series: Vec<SeriesSummary>,
    /// Independent raw evidence for unscoped reads across the OTLP cutover.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub raw: Option<crate::raw::Snapshot>,
}

/// (emitter unless combined, metric name, point kind, canonical attributes JSON,
/// canonical `stream_meta` JSON, histogram zero threshold bits).
type SeriesKey = (Option<String>, String, &'static str, String, String, u64);
type SeriesSlot = (Map<String, Value>, Map<String, Value>, Acc);

/// Most intervals one read may cover per emitter.
const MAX_READ_INTERVALS: u64 = 100_000;

enum Acc {
    /// Integer total (128-bit), double total, whether any double was seen, and whether
    /// overflow or precision loss occurred during aggregation.
    Sum(i128, f64, bool, bool),
    /// Newest gauge value and its interval end.
    Gauge(Number, u64),
    Hist(ExpHistogram, u64),
    ExplicitHist(Option<ExplicitHistogram>, u64),
}

fn number_value(n: Number) -> Value {
    match (n.as_int, n.as_double) {
        (Some(i), _) => Value::from(i),
        (None, Some(d)) => Value::from(d),
        (None, None) => Value::Null,
    }
}

fn kind_of(v: &PointValue) -> &'static str {
    match v {
        PointValue::Sum(_) => "sum",
        PointValue::Gauge(_) => "gauge",
        PointValue::ExpHistogram(_) => "exp_histogram",
        PointValue::Histogram(_) => "histogram",
    }
}

/// Acquire an exclusive non-blocking `owner.lock` inside `emitter_dir`, coordinating
/// ownership between CLI `vela metrics emit` and daemon OTLP ingestion.
pub fn lock_metrics_emitter(emitter_dir: &Path) -> Result<File, FsError> {
    fs_security::ensure_private_dir(emitter_dir)?;
    let lock = fs_security::open_private_file_rw(&emitter_dir.join(LOCK_FILE), true)?;
    match lock.try_lock() {
        Ok(()) => Ok(lock),
        Err(fs::TryLockError::WouldBlock) => Err(FsError::StreamBusy),
        Err(fs::TryLockError::Error(err)) => Err(err.into()),
    }
}

/// Ensure `job.json` exists for an OTLP-ingested metric emitter directory so `read_metrics`
/// recognizes and validates its interval files. Uses exclusive non-replacing file creation
/// (`O_CREAT | O_EXCL | O_NOFOLLOW`) under the emitter's `owner.lock`.
pub fn ensure_otlp_job_record(
    emitter_dir: &Path,
    emitter: &str,
    interval_ms: u64,
) -> Result<(), FsError> {
    let _lock = lock_metrics_emitter(emitter_dir)?;
    ensure_otlp_job_record_locked(emitter_dir, emitter, interval_ms)
}

/// Same as [`ensure_otlp_job_record`] when the caller already holds [`lock_metrics_emitter`].
pub fn ensure_otlp_job_record_locked_checked(
    emitter_dir: &Path,
    emitter: &str,
    interval_ms: u64,
) -> Result<fs_security::AtomicWriteOutcome, FsError> {
    if !emitter.starts_with("otlp-") {
        return Err(FsError::InvalidJob(format!(
            "OTLP metric emitter `{emitter}` must start with `otlp-`"
        )));
    }
    if interval_ms < MIN_INTERVAL_MS {
        return Err(FsError::InvalidJob("interval must be at least 10s".into()));
    }
    let path = emitter_dir.join(JOB_FILE);
    let record = JobRecord {
        emitter: emitter.to_owned(),
        job_hash: OTLP_INGEST_JOB_HASH.to_owned(),
        interval_ms,
    };
    let encoded = serde_json::to_vec_pretty(&record)?;
    match fs_security::write_new_private_excl_checked(&path, &encoded) {
        Ok(outcome) => Ok(outcome),
        Err(err) if err.kind() == std::io::ErrorKind::AlreadyExists => {
            let existing: JobRecord =
                serde_json::from_slice(&fs_security::read_private_file(&path)?)?;
            if existing.emitter == emitter
                && existing.job_hash == OTLP_INGEST_JOB_HASH
                && existing.interval_ms == interval_ms
            {
                Ok(fs_security::AtomicWriteOutcome::Synced)
            } else {
                Err(FsError::InvalidJob(format!(
                    "emitter `{emitter}` already has a conflicting job.json (job_hash={}, interval_ms={})",
                    existing.job_hash, existing.interval_ms
                )))
            }
        }
        Err(err) => Err(err.into()),
    }
}

pub fn ensure_otlp_job_record_locked(
    emitter_dir: &Path,
    emitter: &str,
    interval_ms: u64,
) -> Result<(), FsError> {
    match ensure_otlp_job_record_locked_checked(emitter_dir, emitter, interval_ms)? {
        fs_security::AtomicWriteOutcome::Synced => Ok(()),
        fs_security::AtomicWriteOutcome::PublishedUnsynced(err) => Err(err.into()),
    }
}

/// Return `true` only when `emitter_dir/job.json` exists and belongs to the daemon's
/// OTLP ingestion namespace (`job_hash == OTLP_INGEST_JOB_HASH`).
/// Validate an existing OTLP `job.json` read-only using the exact typed checks enforced by
/// `ensure_otlp_job_record` and `read_metrics` (#16).
/// Returns `Ok(true)` if valid, `Ok(false)` if not found, or `Err` if unreadable/conflicting.
pub fn validate_otlp_job_record(
    emitter_dir: &Path,
    emitter: &str,
    interval_ms: u64,
) -> Result<bool, FsError> {
    let path = emitter_dir.join(JOB_FILE);
    let bytes = match fs_security::read_private_file_bounded(&path, MAX_JOB_FILE_BYTES) {
        Ok(b) => b,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(false),
        Err(err) => return Err(err.into()),
    };
    let existing: JobRecord = serde_json::from_slice(&bytes)?;
    if existing.emitter == emitter
        && existing.job_hash == OTLP_INGEST_JOB_HASH
        && existing.interval_ms == interval_ms
    {
        Ok(true)
    } else {
        Err(FsError::InvalidJob(format!(
            "emitter `{emitter}` has conflicting job.json (emitter={}, job_hash={}, interval_ms={})",
            existing.emitter, existing.job_hash, existing.interval_ms
        )))
    }
}

#[must_use]
pub fn is_otlp_emitter_dir(emitter_dir: &Path) -> bool {
    let Ok(bytes) =
        fs_security::read_regular_file_bounded(&emitter_dir.join(JOB_FILE), MAX_JOB_FILE_BYTES)
    else {
        return false;
    };
    serde_json::from_slice::<JobRecord>(&bytes)
        .is_ok_and(|job| job.job_hash == OTLP_INGEST_JOB_HASH)
}

/// Migrate legacy v1 OTLP interval `vela.*` stream attributes into `stream_meta`
/// strictly for recognized legacy schemas (`vela-metric-interval` / `vela-metric-interval-v1`),
/// validating per-key provenance by point kind and emitter context so ordinary user attributes
/// (such as `vela.monotonic=false` on a Gauge or standalone `vela.unit`) are preserved (#19).
/// Returns `true` if a legacy v1 point contains an ambiguous `attributes["vela.unit"]`
/// without legacy stream provenance (`vela.stream` / `vela.monotonic`), so callers can mark
/// the affected interval `Partial` rather than silently splitting series across upgrades (R9#25).
pub fn normalize_legacy_otlp_point(schema: &str, emitter: &str, dp: &mut DataPoint) -> bool {
    if !matches!(schema, "vela-metric-interval" | "vela-metric-interval-v1")
        || !dp.stream_meta.is_empty()
    {
        return false;
    }
    let has_legacy_stream_fp = dp
        .attributes
        .get("vela.stream")
        .and_then(serde_json::Value::as_str)
        .is_some_and(|s| {
            s.len() == 16 && s.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
        });
    let has_legacy_sum_monotonic = matches!(dp.value, PointValue::Sum(_))
        && dp
            .attributes
            .get("vela.monotonic")
            .and_then(serde_json::Value::as_bool)
            == Some(false);
    // In v1, the `otlp-_other` overflow emitter ALWAYS attached `vela.service` even for
    // simple gauges whose resource contained only `service.name` (R7#15).
    let has_legacy_overflow_service = emitter == "otlp-_other"
        && dp
            .attributes
            .get("vela.service")
            .is_some_and(serde_json::Value::is_string);
    if has_legacy_stream_fp && let Some(v) = dp.attributes.remove("vela.stream") {
        dp.stream_meta.insert("stream".into(), v);
    }
    if has_legacy_sum_monotonic && let Some(v) = dp.attributes.remove("vela.monotonic") {
        dp.stream_meta.insert("monotonic".into(), v);
    }
    if has_legacy_overflow_service && let Some(v) = dp.attributes.remove("vela.service") {
        dp.stream_meta.insert("service".into(), v);
    }
    let has_vela_unit = dp
        .attributes
        .get("vela.unit")
        .is_some_and(serde_json::Value::is_string);
    if has_vela_unit && (has_legacy_stream_fp || has_legacy_sum_monotonic) {
        if let Some(v) = dp.attributes.remove("vela.unit") {
            dp.stream_meta.insert("unit".into(), v);
        }
        false
    } else {
        has_vela_unit
    }
}

/// Persisted bounded loss ledger (`metrics/metrics_loss.json`) recording intervals affected
/// by fan-out drops or decode rejection metadata overflow so already-complete intervals are
/// never falsely reported as `Complete` (R7#12).
pub const METRICS_LOSS_FILE: &str = "metrics_loss.json";
const MAX_LOSS_BUCKETS: usize = 1024;
const MAX_LOSS_RANGES: usize = 64;

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
pub struct MetricLossLedger {
    /// Merged inclusive `[from_ms, to_ms]` ranges affected by unattributed/overflowed loss.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub global_ranges: Vec<(u64, u64)>,
    /// Bounded exact per-emitter interval indices `k` affected by dropped updates.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub buckets: BTreeMap<String, Vec<u64>>,
}

/// Deserializer helper for `MetricLossLedger.buckets` that rejects duplicate emitter keys (R16#33).
struct UniqueBuckets(BTreeMap<String, Vec<u64>>);

impl<'de> Deserialize<'de> for UniqueBuckets {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct MapVisitor;
        impl<'de> serde::de::Visitor<'de> for MapVisitor {
            type Value = UniqueBuckets;
            fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("a map of emitter names to sorted interval lists with unique keys")
            }
            fn visit_map<A: serde::de::MapAccess<'de>>(
                self,
                mut map: A,
            ) -> Result<Self::Value, A::Error> {
                let mut out = BTreeMap::new();
                while let Some((k, v)) = map.next_entry::<String, Vec<u64>>()? {
                    if out.contains_key(&k) {
                        return Err(serde::de::Error::custom(format!(
                            "duplicate emitter key `{k}` in metrics loss ledger buckets"
                        )));
                    }
                    out.insert(k, v);
                }
                Ok(UniqueBuckets(out))
            }
        }
        deserializer.deserialize_map(MapVisitor)
    }
}

impl<'de> Deserialize<'de> for MetricLossLedger {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct LedgerVisitor;
        impl<'de> serde::de::Visitor<'de> for LedgerVisitor {
            type Value = MetricLossLedger;
            fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("a metrics loss ledger JSON object")
            }
            fn visit_map<A: serde::de::MapAccess<'de>>(
                self,
                mut map: A,
            ) -> Result<Self::Value, A::Error> {
                let mut global_ranges: Option<Vec<(u64, u64)>> = None;
                let mut buckets: Option<BTreeMap<String, Vec<u64>>> = None;
                while let Some(key) = map.next_key::<String>()? {
                    match key.as_str() {
                        "global_ranges" => {
                            if global_ranges.is_some() {
                                return Err(serde::de::Error::duplicate_field("global_ranges"));
                            }
                            global_ranges = Some(map.next_value()?);
                        }
                        "buckets" => {
                            if buckets.is_some() {
                                return Err(serde::de::Error::duplicate_field("buckets"));
                            }
                            buckets = Some(map.next_value::<UniqueBuckets>()?.0);
                        }
                        other => {
                            return Err(serde::de::Error::unknown_field(
                                other,
                                &["global_ranges", "buckets"],
                            ));
                        }
                    }
                }
                Ok(MetricLossLedger {
                    global_ranges: global_ranges.unwrap_or_default(),
                    buckets: buckets.unwrap_or_default(),
                })
            }
        }
        deserializer.deserialize_map(LedgerVisitor)
    }
}

impl MetricLossLedger {
    pub fn record_range(&mut self, from_ms: u64, to_ms: u64) {
        let (a, b) = if from_ms <= to_ms {
            (from_ms, to_ms)
        } else {
            (to_ms, from_ms)
        };
        self.global_ranges.push((a, b));
        self.compact_ranges();
    }

    pub fn record_bucket(&mut self, emitter: &str, k: u64, interval_ms: u64) {
        let total: usize = self.buckets.values().map(Vec::len).sum();
        if let Some(list) = self.buckets.get_mut(emitter) {
            if list.binary_search(&k).is_ok() {
                return;
            }
            if total < MAX_LOSS_BUCKETS {
                let pos = list.binary_search(&k).unwrap_err();
                list.insert(pos, k);
                return;
            }
        } else if total < MAX_LOSS_BUCKETS {
            self.buckets.insert(emitter.to_owned(), vec![k]);
            return;
        }
        // Bounded cap reached: fold into a conservative merged range.
        let start_ms = k.saturating_mul(interval_ms);
        let end_ms = k.saturating_add(1).saturating_mul(interval_ms);
        self.record_range(start_ms, end_ms);
    }

    fn compact_ranges(&mut self) {
        if self.global_ranges.is_empty() {
            return;
        }
        self.global_ranges.sort_unstable();
        let mut merged: Vec<(u64, u64)> = Vec::with_capacity(self.global_ranges.len());
        for (s, e) in self.global_ranges.drain(..) {
            if let Some(last) = merged.last_mut()
                && s <= last.1.saturating_add(1)
            {
                last.1 = last.1.max(e);
            } else {
                merged.push((s, e));
            }
        }
        while merged.len() > MAX_LOSS_RANGES {
            // Merge the two adjacent ranges with the smallest gap to stay strictly bounded.
            let mut best_i = 0;
            let mut best_gap = u64::MAX;
            for i in 0..merged.len() - 1 {
                let gap = merged[i + 1].0.saturating_sub(merged[i].1);
                if gap < best_gap {
                    best_gap = gap;
                    best_i = i;
                }
            }
            merged[best_i].1 = merged[best_i].1.max(merged[best_i + 1].1);
            merged.remove(best_i + 1);
        }
        self.global_ranges = merged;
    }

    #[must_use]
    pub fn affects(&self, emitter: &str, k: u64, start_ms: u64, end_ms: u64) -> bool {
        if self
            .buckets
            .get(emitter)
            .is_some_and(|ks| ks.binary_search(&k).is_ok())
        {
            return true;
        }
        self.global_ranges
            .iter()
            .any(|&(r_from, r_to)| r_from < end_ms && start_ms <= r_to)
    }
}

/// Maximum byte size accepted for `metrics_loss.json` (R14#37).
pub const MAX_LOSS_LEDGER_BYTES: usize = 512 * 1024;

impl MetricLossLedger {
    /// Validate that a deserialized ledger satisfies all writer invariants (sorted unique exact
    /// buckets within `MAX_LOSS_BUCKETS`, sorted non-overlapping ranges with `start <= end` within
    /// `MAX_LOSS_RANGES`). Malformed ledgers must fail closed as partial coverage (R14#37).
    #[must_use]
    pub fn is_valid(&self) -> bool {
        if self.global_ranges.len() > MAX_LOSS_RANGES {
            return false;
        }
        let mut prev_end: Option<u64> = None;
        for &(s, e) in &self.global_ranges {
            if s > e {
                return false;
            }
            if let Some(pe) = prev_end
                && s <= pe
            {
                return false;
            }
            prev_end = Some(e);
        }
        let mut total_buckets = 0_usize;
        for (emitter, ks) in &self.buckets {
            if emitter.is_empty() || ks.is_empty() {
                return false;
            }
            total_buckets = total_buckets.saturating_add(ks.len());
            if total_buckets > MAX_LOSS_BUCKETS {
                return false;
            }
            if !ks.windows(2).all(|w| w[0] < w[1]) {
                return false;
            }
        }
        true
    }
}

/// Read the optional persisted `metrics_loss.json` ledger from `metrics_root`.
/// Enforces a strict byte cap and validates all sorting/cap/range invariants; returns `Ok(None)`
/// if absent and `Err` if present and oversized, unreadable, or malformed (fail closed, R14#37).
pub fn read_metric_loss_ledger(metrics_root: &Path) -> Result<Option<MetricLossLedger>, FsError> {
    use std::io::Read as _;
    let path = metrics_root.join(METRICS_LOSS_FILE);
    let file = match fs_security::open_regular_file_read(&path) {
        Ok(f) => f,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(err) => return Err(err.into()),
    };
    let mut bytes = Vec::new();
    file.take((MAX_LOSS_LEDGER_BYTES + 1) as u64)
        .read_to_end(&mut bytes)?;
    if bytes.len() > MAX_LOSS_LEDGER_BYTES {
        return Err(FsError::Io(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            "metrics loss ledger exceeds size limit",
        )));
    }
    // Deserialize directly from raw bytes so duplicate top-level or bucket keys are rejected
    // rather than silently overwritten by `serde_json::Value` (R16#33).
    let ledger: MetricLossLedger = serde_json::from_slice(&bytes)?;
    if !ledger.is_valid() {
        return Err(FsError::Io(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            "malformed metrics loss ledger invariants",
        )));
    }
    Ok(Some(ledger))
}

/// Atomically persist `metrics_loss.json` inside `metrics_root`.
pub fn write_metric_loss_ledger(
    metrics_root: &Path,
    ledger: &MetricLossLedger,
) -> Result<(), FsError> {
    fs_security::ensure_private_dir(metrics_root)?;
    let bytes = serde_json::to_vec(ledger)?;
    fs_security::atomic_write_private(&metrics_root.join(METRICS_LOSS_FILE), &bytes)?;
    Ok(())
}

/// An interval file that belongs where it was found and is internally valid.
#[must_use]
pub fn valid_interval(file: &IntervalFile, job: &JobRecord, k: u64) -> bool {
    let start_ns = k.saturating_mul(job.interval_ms).saturating_mul(1_000_000);
    let end_ns = (k + 1)
        .saturating_mul(job.interval_ms)
        .saturating_mul(1_000_000);
    // Files written before the rename say `vela-metric-interval-v1`.
    (file.schema == INTERVAL_SCHEMA_V2
        || file.schema == SCHEMA
        || file.schema == "vela-metric-interval-v1")
        && file.k == k
        && file.emitter == job.emitter
        && file.job_hash == job.job_hash
        && file.interval_ms == job.interval_ms
        && file.points.iter().all(|p| {
            let bounds_ok = if job.job_hash == OTLP_INGEST_JOB_HASH {
                p.start_time_unix_nano == start_ns
                    && p.time_unix_nano > start_ns
                    && p.time_unix_nano <= end_ns
            } else {
                p.start_time_unix_nano == start_ns && p.time_unix_nano == end_ns
            };
            bounds_ok
                && match &p.value {
                    PointValue::Sum(n) | PointValue::Gauge(n) => match (n.as_int, n.as_double) {
                        (Some(_), None) => true,
                        (None, Some(d)) => d.is_finite(),
                        _ => false,
                    },
                    PointValue::ExpHistogram(h) => h.is_valid(),
                    PointValue::Histogram(h) => h.is_valid(),
                }
        })
}

/// Read interval files in `[from_ms, to_ms)` and add them up per series.
pub fn read_metrics(dir: &Path, q: &MetricsQuery) -> Result<MetricsReport, FsError> {
    read_metrics_paced(dir, q, &crate::interactive())
}
pub fn read_metrics_paced(
    dir: &Path,
    q: &MetricsQuery,
    pace: &vela_compute::Pacer,
) -> Result<MetricsReport, FsError> {
    let nested = dir.join("metrics");
    let root = if matches!(
        fs::symlink_metadata(&nested),
        Err(ref e) if e.kind() == std::io::ErrorKind::NotFound
    ) && dir.file_name().and_then(|n| n.to_str()) == Some("metrics")
        && fs::symlink_metadata(dir)
            .ok()
            .is_some_and(|m| !m.file_type().is_symlink() && m.is_dir())
    {
        dir.to_path_buf()
    } else {
        nested
    };
    let mut enum_errors: Vec<(String, String)> = Vec::new();
    let mut emitters: Vec<String> = Vec::new();
    let root_ok = match fs::symlink_metadata(&root) {
        Ok(meta) if meta.file_type().is_symlink() => {
            enum_errors.push(("*".to_owned(), "metrics root is a symlink".to_owned()));
            false
        }
        Ok(meta) if !meta.is_dir() => {
            enum_errors.push(("*".to_owned(), "metrics root is not a directory".to_owned()));
            false
        }
        Ok(_) => true,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => false,
        Err(err) => return Err(err.into()),
    };
    if root_ok {
        match fs::read_dir(&root) {
            Ok(entries) => {
                for entry in entries {
                    match entry {
                        Ok(e) => match e.file_type() {
                            Ok(ft) if ft.is_symlink() => {
                                enum_errors.push((
                                    e.file_name().to_string_lossy().into_owned(),
                                    "symlinked metrics emitter entry refused".to_owned(),
                                ));
                            }
                            Ok(ft) if ft.is_dir() => {
                                if let Some(name) = e.file_name().to_str() {
                                    emitters.push(name.to_owned());
                                } else {
                                    enum_errors.push((
                                        e.file_name().to_string_lossy().into_owned(),
                                        "non-UTF-8 emitter directory name".to_owned(),
                                    ));
                                }
                            }
                            Ok(_) => {}
                            Err(err) => {
                                enum_errors.push((
                                    e.file_name().to_string_lossy().into_owned(),
                                    format!("inspect metrics entry: {err}"),
                                ));
                            }
                        },
                        Err(err) => {
                            enum_errors
                                .push(("*".to_owned(), format!("enumerate metrics root: {err}")));
                        }
                    }
                }
            }
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
            Err(err) => return Err(err.into()),
        }
    }
    // Ignore lock-only phantom emitter directories that have neither `job.json` nor any
    // interval `*.json` files (e.g. after a first OTLP write failed storage admission),
    // while retaining missing-job errors for directories with actual orphaned intervals (R8#15).
    // Ignore ONLY emitter directories positively verified to have NotFound `job.json` AND
    // a readable directory listing with zero `*.json` files. Any inaccessible directory
    // (`PermissionDenied` / I/O error) is retained so coverage reports incomplete (R8#15, R9#24).
    emitters.retain(|emitter| {
        let edir = root.join(emitter);
        match fs::symlink_metadata(edir.join(JOB_FILE)) {
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
            _ => return true,
        }
        let Ok(rd) = fs::read_dir(&edir) else {
            return true;
        };
        for entry in rd {
            let Ok(e) = entry else {
                return true;
            };
            if e.file_name().to_str().is_some_and(|name| {
                name != LOCK_FILE
                    && Path::new(name)
                        .extension()
                        .is_some_and(|ext| ext.eq_ignore_ascii_case("json"))
            }) {
                return true;
            }
        }
        false
    });
    emitters.sort();
    let mut complete = 0;
    let mut incomplete = Vec::new();
    let whole = |emitter: &str, status, reason: &str| IntervalState {
        emitter: emitter.to_owned(),
        k: 0,
        start_ms: q.from_ms,
        end_ms: q.to_ms,
        status,
        reason: Some(reason.to_owned()),
    };
    for (em, reason) in enum_errors {
        if q.emitter
            .as_deref()
            .is_none_or(|only| only == em || em == "*")
        {
            incomplete.push(whole(&em, IntervalStatus::Partial, &reason));
        }
    }
    let data = root.parent().unwrap_or(dir);
    let slug = q
        .emitter
        .as_deref()
        .and_then(|name| name.strip_prefix("otlp-"));
    let raw = if (q.emitter.is_none() || slug.is_some()) && raw_evidence_exists(data)? {
        let snapshot = crate::raw::scoped(
            data,
            q.from_ms.saturating_mul(1_000_000).saturating_add(1),
            q.to_ms.saturating_mul(1_000_000),
            &q.names,
            slug,
        );
        Some(snapshot)
    } else {
        None
    };
    if let Some(only) = &q.emitter {
        if !emitters.contains(only) && raw.is_none() {
            incomplete.push(whole(only, IntervalStatus::Missing, "no such emitter"));
        }
        emitters.retain(|e| e == only);
    } else if emitters.is_empty() && incomplete.is_empty() && raw.is_none() {
        incomplete.push(whole("*", IntervalStatus::Missing, "no emitters"));
    }
    let loss_ledger_state = read_metric_loss_ledger(&root);
    let mut acc: BTreeMap<SeriesKey, SeriesSlot> = BTreeMap::new();
    for emitter in emitters {
        let edir = root.join(&emitter);
        let job = fs_security::read_regular_file_bounded(&edir.join(JOB_FILE), MAX_JOB_FILE_BYTES)
            .map_err(FsError::from)
            .and_then(|b| serde_json::from_slice::<JobRecord>(&b).map_err(FsError::from));
        let job = match job {
            Ok(job) if job.interval_ms >= MIN_INTERVAL_MS && job.emitter == emitter => job,
            _ => {
                incomplete.push(whole(
                    &emitter,
                    IntervalStatus::Missing,
                    "unreadable job.json",
                ));
                continue;
            }
        };
        let width = job.interval_ms;
        // Intervals fully inside the window.
        let first = q.from_ms.div_ceil(width);
        let end = q.to_ms / width;
        if end.saturating_sub(first) > MAX_READ_INTERVALS {
            return Err(FsError::InvalidJob(format!(
                "window covers more than {MAX_READ_INTERVALS} intervals of emitter `{emitter}`; narrow --from/--to"
            )));
        }
        for k in first..end {
            let state = |status, reason| IntervalState {
                emitter: emitter.clone(),
                k,
                start_ms: k * width,
                end_ms: (k + 1) * width,
                status,
                reason,
            };
            let file = match read_interval_paced(&edir, k, Some(pace)) {
                Ok(Some(f)) => f,
                _ if pace.expired() => {
                    let reason = vela_compute::EXHAUSTED.to_owned();
                    incomplete.push(state(IntervalStatus::Partial, Some(reason)));
                    break;
                }
                Ok(None) => {
                    // After cutover an absent OTLP interval is expected. Still read any
                    // real file in full, including a minute straddling the transition.
                    if job.job_hash == OTLP_INGEST_JOB_HASH
                        && raw
                            .as_ref()
                            .and_then(|r| r.cutover_ns)
                            .is_some_and(|t| (k * width).saturating_mul(1_000_000) >= t)
                    {
                        continue;
                    }
                    incomplete.push(state(IntervalStatus::Missing, None));
                    continue;
                }
                Err(err) => {
                    incomplete.push(state(
                        IntervalStatus::Partial,
                        Some(format!("unreadable interval file: {err}")),
                    ));
                    continue;
                }
            };
            if !valid_interval(&file, &job, k) {
                incomplete.push(state(
                    IntervalStatus::Partial,
                    Some("invalid interval file".to_owned()),
                ));
                continue;
            }
            let start_ms = k * width;
            let end_ms = (k + 1) * width;
            // Apply the OTLP loss ledger ONLY to OTLP-ingested metric jobs so independent
            // log-derived metric jobs are never marked partial by OTLP drops (R8#23).
            let loss_affected_reason = if job.job_hash == OTLP_INGEST_JOB_HASH {
                match &loss_ledger_state {
                    Ok(Some(ledger)) if ledger.affects(&emitter, k, start_ms, end_ms) => {
                        Some("metrics loss recorded for interval".to_owned())
                    }
                    Err(_) => Some("unreadable metrics_loss.json".to_owned()),
                    _ => None,
                }
            } else {
                None
            };
            let emitter_key = (!q.combine_emitters).then(|| emitter.clone());
            let allow_legacy_norm = job.job_hash == OTLP_INGEST_JOB_HASH
                && file.schema != INTERVAL_SCHEMA_V2
                && file.points.iter().all(|p| p.stream_meta.is_empty());
            let mut normalized_points = file.points;
            let mut ambiguous_legacy_unit = false;
            if allow_legacy_norm {
                for p in &mut normalized_points {
                    if normalize_legacy_otlp_point(&file.schema, &emitter, p) {
                        ambiguous_legacy_unit = true;
                    }
                }
            }
            let cov_incomplete_reason =
                if !file.coverage.complete
                    || file.coverage.retention_gap
                    || file.coverage.unreadable_files > 0
                {
                    Some(file.stale_reason.clone().unwrap_or_else(|| {
                        "interval metadata reports incomplete coverage".to_owned()
                    }))
                } else {
                    None
                };
            let effective_reason = loss_affected_reason.or(cov_incomplete_reason).or_else(|| {
                ambiguous_legacy_unit
                    .then(|| "legacy v1 interval contains ambiguous vela.unit attribute".to_owned())
            });
            match (file.status, effective_reason) {
                (IntervalStatus::Complete, None) => complete += 1,
                (IntervalStatus::Complete, Some(reason)) => {
                    incomplete.push(state(IntervalStatus::Partial, Some(reason)));
                }
                (status, _) => incomplete.push(state(status, file.stale_reason.clone())),
            }
            for p in normalized_points {
                if !q.names.is_empty() && !q.names.contains(&p.name) {
                    continue;
                }
                let threshold = match &p.value {
                    PointValue::ExpHistogram(h) => h.zero_threshold.to_bits(),
                    PointValue::Histogram(h) => h.bounds_hash(),
                    _ => 0,
                };
                let key = (
                    emitter_key.clone(),
                    p.name.clone(),
                    kind_of(&p.value),
                    Value::Object(p.attributes.clone()).to_string(),
                    Value::Object(p.stream_meta.clone()).to_string(),
                    threshold,
                );
                let slot = acc.entry(key).or_insert_with(|| {
                    let init = match &p.value {
                        PointValue::Sum(_) => Acc::Sum(0, 0.0, false, false),
                        PointValue::Gauge(n) => Acc::Gauge(*n, 0),
                        PointValue::ExpHistogram(_) => Acc::Hist(ExpHistogram::default(), 0),
                        PointValue::Histogram(_) => Acc::ExplicitHist(None, 0),
                    };
                    (p.attributes.clone(), p.stream_meta.clone(), init)
                });
                match (&mut slot.2, p.value) {
                    (Acc::Sum(ints, doubles, any_double, lossy), PointValue::Sum(n)) => {
                        if let Some(i) = n.as_int {
                            match ints.checked_add(i128::from(i)) {
                                Some(next) => *ints = next,
                                None => *lossy = true,
                            }
                        }
                        if let Some(d) = n.as_double {
                            let next = *doubles + d;
                            if !d.is_finite() || !next.is_finite() {
                                *lossy = true;
                            } else {
                                *doubles = next;
                            }
                            *any_double = true;
                        }
                    }
                    (Acc::Gauge(last, at), PointValue::Gauge(n)) => {
                        if p.time_unix_nano > *at
                            || (p.time_unix_nano == *at
                                && vela_core::compare_numbers_total(*last, n)
                                    == std::cmp::Ordering::Less)
                        {
                            *last = n;
                            *at = p.time_unix_nano;
                        }
                    }
                    (Acc::Hist(h, unmerged), PointValue::ExpHistogram(other)) => {
                        if !h.merge(&other) {
                            *unmerged = unmerged.saturating_add(other.count.max(1));
                        }
                    }
                    (Acc::ExplicitHist(slot_h, unmerged), PointValue::Histogram(other)) => {
                        match slot_h {
                            None => *slot_h = Some(other),
                            Some(cur) => {
                                if !cur.merge(&other) {
                                    *unmerged = unmerged.saturating_add(other.count.max(1));
                                }
                            }
                        }
                    }
                    _ => {}
                }
            }
        }
    }
    let mut reasons = Vec::new();
    let series: Vec<SeriesSummary> = acc
        .into_iter()
        .map(|((emitter, name, _, _, _, _), (attributes, stream_meta, a))| {
            let (kind, value, histogram) = match a {
                Acc::Sum(ints, doubles, any_double, mut lossy) => {
                    let total = if any_double {
                        if ints.unsigned_abs() > (1_u128 << 53) {
                            lossy = true;
                        }
                        let combined = ints as f64 + doubles;
                        if combined.is_finite() {
                            Value::from(combined)
                        } else {
                            lossy = true;
                            Value::Null
                        }
                    } else if let Ok(i) = i64::try_from(ints) {
                        Value::from(i)
                    } else {
                        // Beyond i64: a decimal string, never wrapped.
                        Value::from(ints.to_string())
                    };
                    if lossy {
                        reasons.push(format!(
                            "metric `{name}` sum aggregation encountered overflow or mixed int/float precision loss"
                        ));
                    }
                    ("sum", Some(total), None)
                }
                Acc::Gauge(n, _) => ("gauge", Some(number_value(n)), None),
                Acc::Hist(h, unmerged) => {
                    if unmerged > 0 {
                        reasons.push(format!(
                            "metric `{name}` left {unmerged} histogram observations unmerged across intervals"
                        ));
                    }
                    (
                        "exp_histogram",
                        None,
                        (h.count > 0).then(|| HistogramSummary {
                            count: h.count,
                            sum: h.sum.is_finite().then_some(h.sum),
                            min: h.min.is_finite().then_some(h.min),
                            max: h.max.is_finite().then_some(h.max),
                            p50: h.quantile(0.5),
                            p95: h.quantile(0.95),
                            p99: h.quantile(0.99),
                            relative_error: Some(h.relative_error()),
                            zero_threshold: Some(h.zero_threshold),
                            unmerged,
                        }),
                    )
                }
                Acc::ExplicitHist(opt_h, unmerged) => {
                    if unmerged > 0 {
                        reasons.push(format!(
                            "metric `{name}` left {unmerged} explicit histogram observations unmerged across intervals"
                        ));
                    }
                    let summary = opt_h.and_then(|h| {
                        (h.count > 0).then(|| HistogramSummary {
                            count: h.count,
                            sum: h.sum,
                            min: h.min,
                            max: h.max,
                            p50: h.quantile(0.5),
                            p95: h.quantile(0.95),
                            p99: h.quantile(0.99),
                            relative_error: None,
                            zero_threshold: None,
                            unmerged,
                        })
                    });
                    ("histogram", None, summary)
                }
            };
            SeriesSummary {
                emitter,
                name,
                attributes,
                stream_meta,
                kind,
                value,
                histogram,
            }
        })
        .collect();
    if let Some(snapshot) = &raw {
        reasons.extend(snapshot.reasons.iter().cloned());
    }
    let complete_cov = incomplete.is_empty() && reasons.is_empty();
    Ok(MetricsReport {
        raw,
        coverage: if complete_cov { "complete" } else { "partial" },
        intervals_complete: complete,
        intervals_incomplete: incomplete,
        reasons,
        series,
    })
}

/// Publish an aligned gauge snapshot. Sliding totals are gauges, never additive
/// deltas. Keep the last stronger snapshot on a degraded recomputation.
pub fn publish_rule(
    root: &Path,
    rule: &vela_compute::RuleV1,
    output: &vela_compute::Materialized,
    retain_ms: u64,
    budget: Option<&dyn crate::DiskBudgetHook>,
) -> Result<(), FsError> {
    let width = rule.step_ms;
    if width < MIN_INTERVAL_MS
        || output.end_ms < width
        || !output.end_ms.is_multiple_of(width)
        || output.rule != rule.id
    {
        return Err(FsError::InvalidJob("unaligned rule output".into()));
    }
    let reserve = |size| {
        budget
            .map(|b| {
                b.try_reserve(size)
                    .ok_or_else(|| FsError::InvalidJob("compute disk budget exhausted".into()))
            })
            .transpose()
    };
    let metadata_guard = reserve(512)?;
    let mut added = 0;
    let hash = fnv64(&serde_json::to_string(rule)?);
    let emitter = format!("rule-{hash}");
    let dir = emitter_dir(root, &emitter);
    let lock = lock_metrics_emitter(&dir)?;
    let job = JobRecord {
        emitter: emitter.clone(),
        job_hash: hash.clone(),
        interval_ms: width,
    };
    let path = dir.join(JOB_FILE);
    match fs_security::read_private_file_bounded(&path, MAX_JOB_FILE_BYTES) {
        Ok(data) => {
            let old: JobRecord = serde_json::from_slice(&data)?;
            if old.job_hash != hash || old.emitter != emitter || old.interval_ms != width {
                return Err(FsError::InvalidJob("rule job mismatch".into()));
            }
        }
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            atomic_write_json(&path, &job)?;
            added = path.metadata()?.len();
        }
        Err(e) => return Err(e.into()),
    }
    if let Some(guard) = metadata_guard {
        guard.settle(added, 0);
    }
    let k = output.end_ms / width - 1;
    let path = interval_path(&dir, k);
    let mut file = IntervalFile {
        schema: INTERVAL_SCHEMA_V2.into(),
        emitter,
        job_hash: hash,
        interval_ms: width,
        k,
        status: if output.complete {
            IntervalStatus::Complete
        } else {
            IntervalStatus::Partial
        },
        coverage: Coverage {
            complete: output.complete,
            ..Coverage::default()
        },
        computed_unix_nano: crate::now_epoch_ms() * 1_000_000,
        stale_reason: None,
        points: vec![],
    };
    for (key, value) in &output.points {
        let number = match value {
            vela_compute::Scalar::Int(n) => Number::int(*n),
            vela_compute::Scalar::Double(n) => Number::double(*n),
            _ => return Err(FsError::InvalidJob("non-numeric output".into())),
        };
        let mut attributes = Map::new();
        if let Some(name) = &rule.group_by {
            attributes.insert(name.clone(), Value::String(key.clone()));
        }
        file.points.push(DataPoint {
            name: format!("vela.rule.{}", rule.id),
            attributes,
            stream_meta: Map::new(),
            start_time_unix_nano: (output.end_ms - width) * 1_000_000,
            time_unix_nano: output.end_ms * 1_000_000,
            value: PointValue::Gauge(number),
        });
    }
    if let Some(mut old) = read_interval_checked(&dir, k).map_err(FsError::InvalidJob)? {
        if !valid_interval(&old, &job, k) {
            return Err(FsError::InvalidJob("invalid stored rule interval".into()));
        }
        if !output.complete && old.coverage.complete {
            old.status = IntervalStatus::Stale;
            old.stale_reason = Some("rule evidence incomplete".into());
            file = old;
        }
    }
    let bytes = serde_json::to_vec(&file)?;
    let guard = reserve(bytes.len() as u64)?;
    let mut removed = path.metadata().map_or(0, |m| m.len());
    fs_security::atomic_write_private(&path, &bytes)?;
    let oldest = output.end_ms.saturating_sub(retain_ms) / width;
    for index in list_intervals(&dir).into_iter().take_while(|i| *i < oldest) {
        let victim = interval_path(&dir, index);
        removed += victim.symlink_metadata()?.len();
        fs::remove_file(victim)?;
    }
    if let Some(g) = guard {
        g.settle(bytes.len() as u64, removed);
    }
    // A concurrent fork can retain the open file description until exec.
    // Release ownership after the final mutation, before the next tick.
    lock.unlock()?;
    Ok(())
}

/// Read each admitted OTLP series once per closed minute. An absent point is
/// distinct from a damaged interval or a durable loss marker.
pub fn metric_minute(
    root: &Path,
    end: u64,
    visit: impl FnMut(vela_core::Row, String, vela_compute::Temporality),
) -> Result<bool, FsError> {
    metric_minute_paced(root, end, None, visit)
}
pub fn metric_minute_paced(
    root: &Path,
    end: u64,
    pace: Option<&vela_compute::Pacer>,
    mut visit: impl FnMut(vela_core::Row, String, vela_compute::Temporality),
) -> Result<bool, FsError> {
    let dir = root.join("metrics");
    let width = 60000;
    let k = end / width - 1;
    let mut complete = true;
    let ledger = read_metric_loss_ledger(&dir)?;
    match fs_security::read_regular_file_bounded(
        &dir.join("pruned_metrics.json"),
        MAX_JOB_FILE_BYTES,
    ) {
        Ok(bytes) => {
            complete = serde_json::from_slice::<Value>(&bytes)?["pruned_until_ms"]
                .as_u64()
                .is_some_and(|t| t <= end - width);
        }
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => (),
        Err(e) => return Err(e.into()),
    }
    for entry in dir.read_dir()? {
        let entry = entry?;
        let emitter = entry.file_name().to_string_lossy().into_owned();
        if !emitter.starts_with("otlp-") {
            continue;
        }
        if !entry.file_type()?.is_dir() {
            complete = false;
            continue;
        }
        let path = entry.path();
        complete &= !ledger
            .as_ref()
            .is_some_and(|l| l.affects(&emitter, k, end - width, end));
        let Some(file) = read_interval_paced(&path, k, pace).map_err(FsError::InvalidJob)? else {
            continue;
        };
        let job = JobRecord {
            emitter: emitter.clone(),
            job_hash: OTLP_INGEST_JOB_HASH.into(),
            interval_ms: width,
        };
        if !validate_otlp_job_record(&path, &emitter, width)?
            || !valid_interval(&file, &job, k)
            || file.status != IntervalStatus::Complete
            || !file.coverage.complete
        {
            complete = false;
            continue;
        }
        for mut point in file.points {
            let (number, kind) = match point.value {
                PointValue::Sum(n) => (n, vela_compute::Temporality::Delta),
                PointValue::Gauge(n) => (n, vela_compute::Temporality::Gauge),
                _ => continue,
            };
            let mut fields: BTreeMap<_, _> = point.attributes.into_iter().collect();
            fields.insert(
                "metric.value".into(),
                number
                    .as_int
                    .map_or_else(|| Value::from(number.as_double), Value::from),
            );
            let service = point
                .stream_meta
                .remove("service")
                .and_then(|s| s.as_str().map(str::to_owned))
                .unwrap_or_else(|| emitter[5..].to_owned());
            visit(
                vela_core::Row {
                    ts_ms: (point.time_unix_nano - 1) / 1_000_000,
                    service,
                    level: Severity::Info,
                    id: None,
                    code: None,
                    trace_id: None,
                    msg: String::new(),
                    vela_service_id: None,
                    fields,
                },
                point.name,
                kind,
            );
        }
    }
    complete &= visit_raw_minute(root, end, visit)?;
    Ok(complete)
}
fn raw_evidence_exists(data: &Path) -> std::io::Result<bool> {
    let root = data.join(crate::raw::ROOT);
    Ok(root.join("CURRENT").try_exists()? || root.join("ESTABLISHED").try_exists()?)
}

/// Compatibility projection for the original minute consumer. This never
/// persists a second copy or interprets a cumulative value as a delta.
fn visit_raw_minute(
    root: &Path,
    end: u64,
    mut visit: impl FnMut(vela_core::Row, String, vela_compute::Temporality),
) -> Result<bool, FsError> {
    use vela_core::raw::{Kind, SampleValue, Temporality};
    if !raw_evidence_exists(root)? {
        return Ok(true);
    }
    let view = crate::raw::read_raw(
        root,
        (end - 60_000) * 1_000_000 + 1,
        end.saturating_mul(1_000_000),
    );
    // Pre-cutover minutes are supplied by the independent interval reader.
    let mut complete = view
        .reasons
        .iter()
        .all(|r| r == "raw history before cutover unavailable");
    let mut groups = BTreeMap::new();
    for row in view.records {
        let s = row.sample;
        let kind = match s.series.kind {
            Kind::Gauge => vela_compute::Temporality::Gauge,
            Kind::Sum {
                temporality: Temporality::Delta,
                ..
            } => vela_compute::Temporality::Delta,
            _ => continue,
        };
        let key = serde_json::to_vec(&s.series)?;
        let n = match s.value {
            SampleValue::Stale => {
                groups.remove(&key);
                continue;
            }
            SampleValue::Int(i) => Number::int(i),
            SampleValue::Double(bits) if f64::from_bits(bits).is_finite() => {
                Number::double(f64::from_bits(bits))
            }
            _ => {
                groups.remove(&key);
                complete = false;
                continue;
            }
        };
        let (at, last, _, _) = groups
            .entry(key)
            .or_insert_with(|| (0, Number::int(0), s.series, kind));
        if kind == vela_compute::Temporality::Delta {
            if let Ok(sum) = vela_core::raw::add_numbers_exact(*last, n) {
                *last = sum;
            } else {
                complete = false;
            }
        } else if s.event_ns > *at || vela_core::compare_numbers_total(*last, n).is_lt() {
            *last = n;
        }
        *at = s.event_ns;
    }
    for (at, n, series, kind) in groups.into_values() {
        let mut fields = series.labels.clone();
        fields.insert("metric.value".into(), number_value(n));
        visit(
            vela_core::Row {
                ts_ms: at.saturating_sub(1) / 1_000_000,
                service: series.service.to_string(),
                level: Severity::Info,
                id: None,
                code: None,
                trace_id: None,
                msg: String::new(),
                vela_service_id: None,
                fields,
            },
            series.name.to_string(),
            kind,
        );
    }
    Ok(complete)
}
