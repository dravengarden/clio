//! Metric interval files (storage §8, data model §6): computed from log
//! streams, one file per emitter and interval, replaced atomically so an
//! interval can never be counted twice.

use crate::{FsError, atomic_write_json, group_key, pruned_watermark, scan_lines};
use clio_core::{DataPoint, ExpHistogram, Number, PointValue, QuerySpec, Severity};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use std::collections::{BTreeMap, BTreeSet};
use std::fs::{self, File, OpenOptions};
use std::ops::ControlFlow;
use std::path::{Path, PathBuf};

const SCHEMA: &str = "clio-metric-interval-v1";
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
    /// Metric name prefix, e.g. `clio.logs` → `clio.logs.records`.
    pub name_prefix: String,
    /// Interval width (≥ 10 s).
    pub interval_ms: u64,
    /// Record selection; its time bounds are ignored.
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
            name_prefix: "clio.logs".to_owned(),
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
        if self.interval_ms < MIN_INTERVAL_MS {
            return Err(FsError::InvalidJob("interval must be at least 10s".into()));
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
struct JobRecord {
    emitter: String,
    job_hash: String,
    interval_ms: u64,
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

fn read_interval(dir: &Path, k: u64) -> Option<IntervalFile> {
    let bytes = fs::read(interval_path(dir, k)).ok()?;
    serde_json::from_slice(&bytes).ok()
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

/// Compute and write the metric intervals of `job` from the log streams in
/// `inputs` into the metrics directory `out` (which this call owns while it
/// runs). Recomputes the recent window, any stored partial interval, and,
/// with `from_ms`, everything since then.
pub fn emit_metrics(
    inputs: &[PathBuf],
    out: &Path,
    job: &MetricJob,
    now_ms: u64,
    from_ms: Option<u64>,
) -> Result<EmitReport, FsError> {
    job.validate()?;
    fs::create_dir_all(out)?;
    let lock = OpenOptions::new()
        .create(true)
        .truncate(false)
        .write(true)
        .open(out.join(LOCK_FILE))?;
    match lock.try_lock() {
        Ok(()) => {}
        Err(fs::TryLockError::WouldBlock) => return Err(FsError::StreamBusy),
        Err(fs::TryLockError::Error(err)) => return Err(err.into()),
    }
    let dir = emitter_dir(out, &job.emitter);
    fs::create_dir_all(&dir)?;
    let job_hash = job.hash();
    let job_path = dir.join(JOB_FILE);
    match fs::read(&job_path) {
        Ok(bytes) => {
            let stored: JobRecord = serde_json::from_slice(&bytes)?;
            if stored.job_hash != job_hash {
                return Err(FsError::JobChanged(job.emitter.clone()));
            }
        }
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => atomic_write_json(
            &job_path,
            &JobRecord {
                emitter: job.emitter.clone(),
                job_hash: job_hash.clone(),
                interval_ms: job.interval_ms,
            },
        )?,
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

    // Closed intervals only: (k+1)·I ≤ now.
    let Some(last) = (now_ms / width).checked_sub(1) else {
        return Ok(report);
    };
    let window_ms = 2 * job.lateness_ms + width;
    let first = from_ms.map_or_else(
        || now_ms.saturating_sub(window_ms) / width,
        |from| from / width,
    );
    let mut ks: BTreeSet<u64> = (first.max(oldest_kept)..=last).collect();
    for k in list_intervals(&dir) {
        if k >= oldest_kept
            && k <= last
            && read_interval(&dir, k).is_some_and(|f| f.status != IntervalStatus::Complete)
        {
            ks.insert(k);
        }
    }
    let (Some(&min_k), Some(&max_k)) = (ks.first(), ks.last()) else {
        return Ok(report);
    };

    // One scan over the inputs for the whole range.
    let mut spec = job.filter.clone();
    spec.from_ms = Some(min_k * width + 1);
    spec.to_ms = Some((max_k + 1) * width);
    let cap = job.max_points_per_metric;
    let mut acc: BTreeMap<u64, BTreeMap<Key, Series>> = BTreeMap::new();
    let mut unreadable = 0_usize;
    let mut pruned_until: Option<u64> = None;
    for input in inputs {
        let counts = scan_lines(
            input,
            |meta| meta.matches_query(&spec),
            |rec, _| {
                if !spec.matches(rec) {
                    return ControlFlow::Continue(());
                }
                let k = rec.ts_ms.saturating_sub(1) / width;
                if !ks.contains(&k) {
                    return ControlFlow::Continue(());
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
                ControlFlow::Continue(())
            },
        )?;
        unreadable += counts.unreadable;
        if let Some(p) = pruned_watermark(input) {
            pruned_until = Some(pruned_until.map_or(p, |q: u64| q.max(p)));
        }
    }

    let computed_unix_nano = crate::now_epoch_ms().saturating_mul(1_000_000);
    for k in ks {
        let start_ms = k * width;
        // Retention removed records with effective time ≤ the watermark.
        let retention_gap = pruned_until.is_some_and(|p| p > start_ms);
        let coverage = Coverage {
            complete: unreadable == 0 && !retention_gap,
            unreadable_files: unreadable,
            retention_gap,
        };
        let path = interval_path(&dir, k);
        if !coverage.complete
            && let Some(mut stored) = read_interval(&dir, k)
            && stored.coverage.complete
        {
            // Never replace a complete interval with a weaker scan.
            if stored.status != IntervalStatus::Stale {
                stored.status = IntervalStatus::Stale;
                stored.stale_reason = Some(if retention_gap {
                    "recomputation saw input removed by retention".to_owned()
                } else {
                    format!("recomputation could not read {unreadable} input files")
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
                job_hash: job_hash.clone(),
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
    drop(lock);
    Ok(report)
}

fn build_points(job: &MetricJob, k: u64, groups: BTreeMap<Key, Series>) -> Vec<DataPoint> {
    let start = k * job.interval_ms * 1_000_000;
    let end = (k + 1) * job.interval_ms * 1_000_000;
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

/// What `clio metrics` reads.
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
    pub sum: f64,
    pub min: f64,
    pub max: f64,
    pub p50: f64,
    pub p95: f64,
    pub p99: f64,
    pub relative_error: f64,
    /// Histograms with a different zero threshold that could not be merged.
    pub unmerged: u64,
}

#[derive(Debug, Clone, Serialize)]
pub struct MetricsReport {
    /// `complete` only when every interval of every emitter is complete.
    pub coverage: &'static str,
    pub intervals_complete: usize,
    /// Intervals that are partial, stale, or missing.
    pub intervals_incomplete: Vec<IntervalState>,
    pub series: Vec<SeriesSummary>,
}

/// (emitter unless combined, metric name, canonical attributes JSON).
type SeriesKey = (Option<String>, String, String);

enum Acc {
    /// Integer total (128-bit), double total, and whether any double was seen.
    Sum(i128, f64, bool),
    Gauge(Number),
    Hist(ExpHistogram, u64),
}

fn number_value(n: Number) -> Value {
    match (n.as_int, n.as_double) {
        (Some(i), _) => Value::from(i),
        (None, Some(d)) => Value::from(d),
        (None, None) => Value::Null,
    }
}

/// Read interval files in `[from_ms, to_ms)` and add them up per series.
pub fn read_metrics(dir: &Path, q: &MetricsQuery) -> Result<MetricsReport, FsError> {
    let root = dir.join("metrics");
    let mut emitters: Vec<String> = match fs::read_dir(&root) {
        Ok(entries) => entries
            .flatten()
            .filter_map(|e| e.file_name().to_str().map(ToOwned::to_owned))
            .collect(),
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => Vec::new(),
        Err(err) => return Err(err.into()),
    };
    emitters.sort();
    if let Some(only) = &q.emitter {
        emitters.retain(|e| e == only);
    }
    let mut complete = 0;
    let mut incomplete = Vec::new();
    let mut acc: BTreeMap<SeriesKey, (Map<String, Value>, Acc)> = BTreeMap::new();
    for emitter in emitters {
        let edir = root.join(&emitter);
        let Ok(job) = File::open(edir.join(JOB_FILE))
            .map_err(FsError::from)
            .and_then(|f| serde_json::from_reader::<_, JobRecord>(f).map_err(FsError::from))
        else {
            continue;
        };
        let width = job.interval_ms.max(1);
        // Intervals fully inside the window.
        let first = q.from_ms.div_ceil(width);
        let end = q.to_ms / width;
        for k in first..end {
            let state = |status, reason| IntervalState {
                emitter: emitter.clone(),
                k,
                start_ms: k * width,
                end_ms: (k + 1) * width,
                status,
                reason,
            };
            let Some(file) = read_interval(&edir, k) else {
                incomplete.push(state(IntervalStatus::Missing, None));
                continue;
            };
            match file.status {
                IntervalStatus::Complete => complete += 1,
                status => incomplete.push(state(status, file.stale_reason.clone())),
            }
            let emitter_key = (!q.combine_emitters).then(|| emitter.clone());
            for p in file.points {
                if !q.names.is_empty() && !q.names.contains(&p.name) {
                    continue;
                }
                let attrs_key = Value::Object(p.attributes.clone()).to_string();
                let slot = acc
                    .entry((emitter_key.clone(), p.name.clone(), attrs_key))
                    .or_insert_with(|| {
                        let init = match &p.value {
                            PointValue::Sum(_) => Acc::Sum(0, 0.0, false),
                            PointValue::Gauge(_) => Acc::Gauge(Number::int(0)),
                            PointValue::ExpHistogram(_) => Acc::Hist(ExpHistogram::default(), 0),
                        };
                        (p.attributes.clone(), init)
                    });
                match (&mut slot.1, p.value) {
                    (Acc::Sum(ints, doubles, any_double), PointValue::Sum(n)) => {
                        if let Some(i) = n.as_int {
                            *ints += i128::from(i);
                        }
                        if let Some(d) = n.as_double {
                            *doubles += d;
                            *any_double = true;
                        }
                    }
                    (Acc::Gauge(last), PointValue::Gauge(n)) => *last = n,
                    (Acc::Hist(h, unmerged), PointValue::ExpHistogram(other)) => {
                        if !h.merge(&other) {
                            *unmerged += other.count;
                        }
                    }
                    _ => {}
                }
            }
        }
    }
    let series = acc
        .into_iter()
        .map(|((emitter, name, _), (attributes, a))| {
            let (kind, value, histogram) = match a {
                Acc::Sum(ints, doubles, any_double) => {
                    let total = if any_double {
                        Value::from(ints as f64 + doubles)
                    } else if let Ok(i) = i64::try_from(ints) {
                        Value::from(i)
                    } else {
                        // Beyond i64: a decimal string, never wrapped.
                        Value::from(ints.to_string())
                    };
                    ("sum", Some(total), None)
                }
                Acc::Gauge(n) => ("gauge", Some(number_value(n)), None),
                Acc::Hist(h, unmerged) => (
                    "exp_histogram",
                    None,
                    (h.count > 0).then(|| HistogramSummary {
                        count: h.count,
                        sum: h.sum,
                        min: h.min,
                        max: h.max,
                        p50: h.quantile(0.5).unwrap_or(0.0),
                        p95: h.quantile(0.95).unwrap_or(0.0),
                        p99: h.quantile(0.99).unwrap_or(0.0),
                        relative_error: h.relative_error(),
                        unmerged,
                    }),
                ),
            };
            SeriesSummary {
                emitter,
                name,
                attributes,
                kind,
                value,
                histogram,
            }
        })
        .collect();
    Ok(MetricsReport {
        coverage: if incomplete.is_empty() {
            "complete"
        } else {
            "partial"
        },
        intervals_complete: complete,
        intervals_incomplete: incomplete,
        series,
    })
}
