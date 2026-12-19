//! Decoupled outbound `RemoteSink` trait and async per-sink `RemotePipeline`.
//!
//! Remote uploads never block OTLP ingress or local `vela-fs` storage: each
//! configured `[[remote.webhook]]` sink owns a bounded item + byte queue and
//! dedicated worker thread that runs allowlist filtering, key-aware redaction,
//! `<= 4 KiB` webhook capping, delivery-settled `EpisodeBudget` storm
//! protection, per-attempt HMAC signing, and `Retry-After`-compliant backoff
//! retries. Webhook sinks deliver both accepted error/fatal logs and live
//! rule transitions.

use crate::config::{LoadedConfig, VelaConfig, WebhookRemoteConfig, parse_duration_ms};
use crate::store_manager::{IngestObserver, RemoteSinkStats};
use crate::webhook::{HEADER_DELIVERY_ID, HEADER_SIGNATURE, HEADER_TIMESTAMP, sign_webhook};
use std::collections::{BTreeMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::mpsc::{self, RecvTimeoutError, SyncSender, TrySendError};
use std::sync::{Arc, Mutex};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};
use vela_core::{
    AlertSeverity, AlertState, BudgetDecision, Definition, EpisodeBudget, EvidenceHint,
    EvidenceHintKind, EvidenceRef, LogRecord, MAX_WEBHOOK_PAYLOAD_BYTES, ScalarAttr, Severity,
    WebhookEvent, WebhookKind, is_sensitive_key, redact_json_value, redact_str,
};
use vela_fs::now_epoch_ms;
use vela_otlp::OtlpMetricPoint;

const MAX_SINK_QUEUED_BYTES: u64 = 8 * 1024 * 1024;
const MAX_RETRY_WAIT_MS: u64 = 30_000;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DeliveryOutcome {
    Delivered,
    Retryable {
        reason: String,
        retry_after_ms: Option<u64>,
    },
    Permanent {
        reason: String,
    },
}

#[derive(Debug, Clone)]
pub enum OutboundPayload {
    Webhook {
        delivery_id: String,
        timestamp: String,
        signature: String,
        body: Vec<u8>,
    },
}

/// Pluggable outbound delivery interface (`webhook` or custom).
pub trait RemoteSink: Send + Sync {
    fn name(&self) -> &str;
    fn kind(&self) -> &'static str;
    fn send(&self, payload: &OutboundPayload) -> DeliveryOutcome;
    fn send_with_cancel(&self, payload: &OutboundPayload, cancel: &AtomicBool) -> DeliveryOutcome {
        let _ = cancel;
        self.send(payload)
    }
}

/// Signed Vela webhook sink (HMAC-SHA256 headers + `<= 4 KiB` JSON body).
pub struct WebhookHttpSink {
    name: String,
    url: String,
    agent: ureq::Agent,
}

impl WebhookHttpSink {
    #[must_use]
    pub fn new(name: String, url: String) -> Self {
        let agent = ureq::Agent::config_builder()
            .timeout_global(Some(Duration::from_secs(10)))
            .http_status_as_error(false)
            .build()
            .new_agent();
        Self { name, url, agent }
    }
}

impl RemoteSink for WebhookHttpSink {
    fn name(&self) -> &str {
        &self.name
    }

    fn kind(&self) -> &'static str {
        "webhook"
    }

    fn send(&self, payload: &OutboundPayload) -> DeliveryOutcome {
        let OutboundPayload::Webhook {
            delivery_id,
            timestamp,
            signature,
            body,
        } = payload;
        let req = self
            .agent
            .post(&self.url)
            .header("Content-Type", "application/json")
            .header(HEADER_DELIVERY_ID, delivery_id)
            .header(HEADER_TIMESTAMP, timestamp)
            .header(HEADER_SIGNATURE, signature);
        map_ureq_response(req.send(body.as_slice()))
    }
}

fn map_ureq_response(result: Result<http::Response<ureq::Body>, ureq::Error>) -> DeliveryOutcome {
    match result {
        Ok(resp) => {
            let code = resp.status().as_u16();
            if (200..300).contains(&code) {
                DeliveryOutcome::Delivered
            } else {
                map_non_2xx_response(code, resp.headers())
            }
        }
        Err(err) => DeliveryOutcome::Retryable {
            reason: err.to_string(),
            retry_after_ms: None,
        },
    }
}

fn map_non_2xx_response(code: u16, headers: &http::HeaderMap) -> DeliveryOutcome {
    if code == 429 || code >= 500 {
        let retry_after_ms = headers
            .get("retry-after")
            .and_then(|v| v.to_str().ok())
            .and_then(|s| parse_retry_after_ms(s, now_epoch_ms()));
        DeliveryOutcome::Retryable {
            reason: format!("HTTP {code}"),
            retry_after_ms,
        }
    } else {
        DeliveryOutcome::Permanent {
            reason: format!("HTTP {code}"),
        }
    }
}

fn parse_retry_after_ms(raw: &str, now_ms: u64) -> Option<u64> {
    let trimmed = raw.trim();
    if let Ok(secs) = trimmed.parse::<u64>() {
        return Some(secs.saturating_mul(1000));
    }
    let now_secs = now_ms / 1000;
    let target_secs = parse_http_date_unix_secs(trimmed, now_secs)?;
    Some(target_secs.saturating_sub(now_secs).saturating_mul(1000))
}

fn parse_http_date_unix_secs(raw: &str, now_secs: u64) -> Option<u64> {
    parse_imf_fixdate_unix_secs(raw)
        .or_else(|| parse_rfc850_date_unix_secs(raw, now_secs))
        .or_else(|| parse_asctime_date_unix_secs(raw))
}

fn civil_from_unix_secs(unix_secs: u64) -> (i64, u32, u32, u64) {
    let tod = unix_secs % 86_400;
    let z = (unix_secs / 86_400).cast_signed() + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = (z - era * 146_097) as u64;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let y = yoe.cast_signed() + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = (doy - (153 * mp + 2) / 5 + 1) as u32;
    let m = (if mp < 10 { mp + 3 } else { mp - 9 }) as u32;
    (y + i64::from(m <= 2), m, d, tod)
}

fn add_calendar_years_utc(unix_secs: u64, delta_years: i64) -> u64 {
    let (y, m, d, tod) = civil_from_unix_secs(unix_secs);
    let target_y = y + delta_years;
    let is_leap = (target_y % 4 == 0 && target_y % 100 != 0) || target_y % 400 == 0;
    let clamped_d = if m == 2 && d == 29 && !is_leap { 28 } else { d };
    let days = days_from_civil(target_y, m, clamped_d).max(0) as u64;
    days.saturating_mul(86_400).saturating_add(tod)
}

fn parse_month_abbr(m: &str) -> Option<u32> {
    match m {
        "Jan" => Some(1),
        "Feb" => Some(2),
        "Mar" => Some(3),
        "Apr" => Some(4),
        "May" => Some(5),
        "Jun" => Some(6),
        "Jul" => Some(7),
        "Aug" => Some(8),
        "Sep" => Some(9),
        "Oct" => Some(10),
        "Nov" => Some(11),
        "Dec" => Some(12),
        _ => None,
    }
}

const fn days_in_month(year: i64, month: u32) -> u32 {
    match month {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        2 => {
            if (year % 4 == 0 && year % 100 != 0) || year % 400 == 0 {
                29
            } else {
                28
            }
        }
        _ => 0,
    }
}

fn assemble_utc_secs(year: i64, month: u32, day: u32, hms: &str) -> Option<u64> {
    let time_parts: Vec<&str> = hms.split(':').collect();
    if time_parts.len() != 3 {
        return None;
    }
    let hour: u64 = time_parts[0].parse().ok()?;
    let min: u64 = time_parts[1].parse().ok()?;
    let sec: u64 = time_parts[2].parse().ok()?;
    let max_day = days_in_month(year, month);
    if max_day == 0 || day == 0 || day > max_day || hour > 23 || min > 59 || sec > 60 {
        return None;
    }
    let days = days_from_civil(year, month, day);
    if days < 0 {
        return None;
    }
    (days as u64)
        .checked_mul(86_400)?
        .checked_add(hour * 3600 + min * 60 + sec)
}

fn parse_imf_fixdate_unix_secs(raw: &str) -> Option<u64> {
    let (_, rest) = raw.split_once(',')?;
    let parts: Vec<&str> = rest.split_whitespace().collect();
    if parts.len() != 5 || !parts[4].eq_ignore_ascii_case("GMT") {
        return None;
    }
    let day: u32 = parts[0].parse().ok()?;
    let month = parse_month_abbr(parts[1])?;
    let year: i64 = parts[2].parse().ok()?;
    assemble_utc_secs(year, month, day, parts[3])
}

fn parse_rfc850_date_unix_secs(raw: &str, now_secs: u64) -> Option<u64> {
    let (_, rest) = raw.split_once(',')?;
    let parts: Vec<&str> = rest.split_whitespace().collect();
    if parts.len() != 3 || !parts[2].eq_ignore_ascii_case("GMT") {
        return None;
    }
    let dmy: Vec<&str> = parts[0].split('-').collect();
    if dmy.len() != 3 {
        return None;
    }
    let day: u32 = dmy[0].parse().ok()?;
    let month = parse_month_abbr(dmy[1])?;
    let yy: i64 = dmy[2].parse().ok()?;
    if !(0..=99).contains(&yy) {
        return None;
    }
    // RFC 9110 §5.6.7: compare exact candidate timestamp against now + 50 calendar years (#26).
    let (now_year, _, _, _) = civil_from_unix_secs(now_secs);
    let century = (now_year / 100) * 100;
    let limit_secs = add_calendar_years_utc(now_secs, 50);
    let mut year = century + yy;
    if let Some(next_c) = assemble_utc_secs(year + 100, month, day, parts[1])
        && next_c <= limit_secs
    {
        return Some(next_c);
    }
    if let Some(cur_c) = assemble_utc_secs(year, month, day, parts[1]) {
        if cur_c > limit_secs {
            year -= 100;
            return assemble_utc_secs(year, month, day, parts[1]);
        }
        return Some(cur_c);
    }
    assemble_utc_secs(year - 100, month, day, parts[1])
}

fn parse_asctime_date_unix_secs(raw: &str) -> Option<u64> {
    let parts: Vec<&str> = raw.split_whitespace().collect();
    if parts.len() != 5 {
        return None;
    }
    let month = parse_month_abbr(parts[1])?;
    let day: u32 = parts[2].parse().ok()?;
    let year: i64 = parts[4].parse().ok()?;
    assemble_utc_secs(year, month, day, parts[3])
}

fn days_from_civil(year: i64, month: u32, day: u32) -> i64 {
    let y = if month <= 2 { year - 1 } else { year };
    let era = if y >= 0 { y } else { y - 399 } / 400;
    let yoe = (y - era * 400) as u64;
    let m = u64::from(month);
    let doy = (153 * (if m > 2 { m - 3 } else { m + 9 }) + 2) / 5 + u64::from(day) - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + doe.cast_signed() - 719_468
}

// ---------------------------------------------------------------------------
// Per-sink worker state & RemotePipeline

/// Single lock-protected job lifecycle ledger ensuring every admitted job is settled
/// exactly once and shutdown snapshots are consistent without double-counting or gaps (#19).
#[derive(Default)]
struct SettlementTracker {
    unsettled: u64,
    abandoned: u64,
}

struct SinkMetrics {
    name: String,
    kind: &'static str,
    sent: AtomicU64,
    retried: AtomicU64,
    dropped: AtomicU64,
    rejected: AtomicU64,
    backlog: AtomicU64,
    settlement: Arc<Mutex<SettlementTracker>>,
    queued_bytes: AtomicU64,
    last_success_unix_ms: AtomicU64,
    last_error: Mutex<Option<String>>,
}

impl SinkMetrics {
    fn new(name: String, kind: &'static str, settlement: Arc<Mutex<SettlementTracker>>) -> Self {
        Self {
            name,
            kind,
            sent: AtomicU64::new(0),
            retried: AtomicU64::new(0),
            dropped: AtomicU64::new(0),
            rejected: AtomicU64::new(0),
            backlog: AtomicU64::new(0),
            settlement,
            queued_bytes: AtomicU64::new(0),
            last_success_unix_ms: AtomicU64::new(0),
            last_error: Mutex::new(None),
        }
    }

    fn set_error(&self, err: String) {
        *self
            .last_error
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(err);
    }

    fn snapshot(&self) -> RemoteSinkStats {
        let last_ok = self.last_success_unix_ms.load(Ordering::Relaxed);
        let last_error = self
            .last_error
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone();
        RemoteSinkStats {
            name: self.name.clone(),
            kind: self.kind.to_owned(),
            sent: self.sent.load(Ordering::Relaxed),
            retried: self.retried.load(Ordering::Relaxed),
            dropped: self.dropped.load(Ordering::Relaxed),
            rejected: self.rejected.load(Ordering::Relaxed),
            backlog: self.backlog.load(Ordering::Relaxed),
            last_success_unix_ms: (last_ok > 0).then_some(last_ok),
            last_error,
        }
    }
}

/// RAII charge holding a queued/in-flight item's byte footprint in `SinkMetrics::queued_bytes`
/// through worker batch accumulation and delivery (#14).
struct QueueBytePermit {
    bytes: u64,
    metrics: Arc<SinkMetrics>,
    settled: bool,
}

impl QueueBytePermit {
    fn settle(mut self, abandoned: bool) {
        if !self.settled {
            let mut s = self
                .metrics
                .settlement
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            s.unsettled = s.unsettled.saturating_sub(1);
            if abandoned {
                s.abandoned = s.abandoned.saturating_add(1);
            }
            self.settled = true;
        }
    }
}

impl Drop for QueueBytePermit {
    fn drop(&mut self) {
        if !self.settled {
            // Unsettled drop (channel drain on cancel or worker panic) counts as abandoned once (#19).
            let mut s = self
                .metrics
                .settlement
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            s.unsettled = s.unsettled.saturating_sub(1);
            s.abandoned = s.abandoned.saturating_add(1);
            self.settled = true;
        }
        self.metrics
            .queued_bytes
            .fetch_sub(self.bytes, Ordering::AcqRel);
    }
}

trait HasPermit {
    fn settle_not_admitted(self);
}

fn apply_transition(
    mut event: WebhookEvent,
    transition: Option<&vela_compute::Transition>,
    cap: usize,
) -> Result<WebhookEvent, vela_core::ValidationError> {
    let Some(t) = transition else {
        return Ok(event);
    };
    event.state = if t.firing {
        AlertState::Firing
    } else {
        AlertState::Resolved
    };
    event.episode_key.clone_from(&t.episode_key);
    event.event_id.clone_from(&t.transition_id);
    event.evidence_ref.from = format_rfc3339_utc(t.evidence_from_ms);
    event.evidence_ref.to = format_rfc3339_utc(t.evidence_to_ms);
    if let Some(priority) = t.priority {
        event.tier = Some(if priority >= 2 {
            vela_core::DeliveryTier::L3
        } else {
            vela_core::DeliveryTier::L2
        });
        event
            .routing_hints
            .insert("priority".into(), priority.to_string());
        event.suggested_queries.push(vela_core::SuggestedQueryRef {
            op: "episodes".into(),
            episode_key: Some(t.episode_key.clone()),
            target: None,
            service: None,
            error_group: None,
            trace_id: None,
            from: Some(event.evidence_ref.from.clone()),
            to: Some(event.evidence_ref.to.clone()),
        });
    }
    event.sanitized(cap)
}

struct RawAlertJob {
    transition: Option<vela_compute::Transition>,
    service: Arc<str>,
    stream_dir: Arc<PathBuf>,
    record: Arc<LogRecord>,
    severity: AlertSeverity,
    permit: QueueBytePermit,
}

impl HasPermit for RawAlertJob {
    fn settle_not_admitted(self) {
        self.permit.settle(false);
    }
}

/// Outcome returned by [`RemotePipeline::shutdown`] reporting whether all queued jobs
/// drained cleanly before the shutdown deadline (#29).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RemoteShutdownReport {
    pub drained_cleanly: bool,
    pub abandoned_jobs: u64,
}

struct AlertRoute {
    min_severity: AlertSeverity,
    tx: Mutex<Option<SyncSender<RawAlertJob>>>,
    metrics: Arc<SinkMetrics>,
    thread: Mutex<Option<JoinHandle<()>>>,
}

/// Coordinates all configured `[[remote.webhook]]` sinks behind `IngestObserver`.
pub struct RemotePipeline {
    webhooks: Vec<AlertRoute>,
    cancel: Arc<AtomicBool>,
    settlement: Arc<Mutex<SettlementTracker>>,
}

impl RemotePipeline {
    /// Construct and spawn worker threads from a pre-validated `LoadedConfig` (no secret re-read).
    pub fn from_loaded_config(loaded: &LoadedConfig) -> Result<Self, String> {
        Self::build(&loaded.config, &loaded.webhook_secrets)
    }

    /// Construct and spawn worker threads directly from a `VelaConfig` (reads configured secret files).
    pub fn from_config(cfg: &VelaConfig) -> Result<Self, String> {
        let mut webhook_secrets = BTreeMap::new();
        for wc in &cfg.remote.webhook {
            let secret = std::fs::read_to_string(&wc.signing_secret_file)
                .map_err(|e| {
                    format!(
                        "read signing_secret_file {}: {e}",
                        wc.signing_secret_file.display()
                    )
                })?
                .trim()
                .to_owned();
            if secret.is_empty() {
                return Err(format!(
                    "signing_secret_file {} is empty",
                    wc.signing_secret_file.display()
                ));
            }
            webhook_secrets.insert(wc.name.clone(), secret);
        }
        Self::build(cfg, &webhook_secrets)
    }

    fn build(cfg: &VelaConfig, webhook_secrets: &BTreeMap<String, String>) -> Result<Self, String> {
        let cancel = Arc::new(AtomicBool::new(false));
        let settlement = Arc::new(Mutex::new(SettlementTracker::default()));
        let mut webhooks = Vec::new();
        for wc in &cfg.remote.webhook {
            let secret = webhook_secrets.get(&wc.name).cloned().ok_or_else(|| {
                format!("missing preloaded signing secret for webhook `{}`", wc.name)
            })?;
            webhooks.push(spawn_webhook_route(
                &cfg.machine,
                wc,
                secret,
                Arc::clone(&cancel),
                Arc::clone(&settlement),
            )?);
        }
        Ok(Self {
            webhooks,
            cancel,
            settlement,
        })
    }

    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.webhooks.is_empty()
    }

    /// Close all sink queues and wait up to `timeout` for worker threads to drain pending
    /// alerts. If the deadline expires, signals cancellation so retries terminate promptly
    /// and accounts all undelivered jobs (#29).
    #[must_use]
    pub fn shutdown(&self, timeout: Duration) -> RemoteShutdownReport {
        let mut handles = Vec::new();
        for r in &self.webhooks {
            let _ = r.tx.lock().map(|mut g| g.take());
            if let Ok(mut g) = r.thread.lock()
                && let Some(h) = g.take()
            {
                handles.push(h);
            }
        }

        let deadline = Instant::now() + timeout;
        let mut remaining = Vec::new();
        let mut failed_workers = 0_usize;
        for h in handles {
            while !h.is_finished() && Instant::now() < deadline {
                std::thread::sleep(Duration::from_millis(20));
            }
            if h.is_finished() {
                if h.join().is_err() {
                    failed_workers += 1;
                }
            } else {
                remaining.push(h);
            }
        }

        let mut unjoined = 0_usize;
        if !remaining.is_empty() {
            self.cancel.store(true, Ordering::Release);
            let cancel_deadline = Instant::now() + Duration::from_secs(2);
            for h in remaining {
                while !h.is_finished() && Instant::now() < cancel_deadline {
                    std::thread::sleep(Duration::from_millis(20));
                }
                if h.is_finished() {
                    if h.join().is_err() {
                        failed_workers += 1;
                    }
                } else {
                    unjoined += 1;
                }
            }
        }

        // Consistent single-lock snapshot of abandoned + still-unsettled jobs (#19).
        let abandoned = {
            let s = self
                .settlement
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            s.abandoned.saturating_add(s.unsettled)
        };
        RemoteShutdownReport {
            drained_cleanly: abandoned == 0 && unjoined == 0 && failed_workers == 0,
            abandoned_jobs: abandoned,
        }
    }
}

impl IngestObserver for RemotePipeline {
    fn on_transition(
        &self,
        rule: &vela_compute::RuleV1,
        event: &vela_compute::Transition,
        root: &Path,
    ) {
        let service: Arc<str> = rule.service.as_deref().unwrap_or("all").into();
        let dir = root.join(match rule.input {
            vela_compute::Signal::Log => "logs",
            vela_compute::Signal::Span => "traces",
            vela_compute::Signal::Metric => "metrics",
        });
        let stream_dir = Arc::new(rule.service.as_ref().map_or_else(
            || dir.clone(),
            |name| {
                let slug = crate::sanitize_service_slug(name);
                if rule.input == vela_compute::Signal::Metric {
                    dir.join(format!("otlp-{slug}"))
                } else {
                    dir.join(slug)
                }
            },
        ));
        let record = Arc::new(LogRecord {
            received_unix_nano: event.evaluation_time.saturating_mul(1_000_000),
            event_name: Some(rule.id.clone()),
            body: Some(
                format!(
                    "rule {} {}",
                    rule.id,
                    if event.firing { "firing" } else { "resolved" }
                )
                .into(),
            ),
            ..LogRecord::default()
        });
        for route in &self.webhooks {
            if rule.severity >= route.min_severity && rule.actions.contains(&route.metrics.name) {
                enqueue_bounded(&route.tx, &route.metrics, 2048, |permit| RawAlertJob {
                    service: service.clone(),
                    stream_dir: stream_dir.clone(),
                    record: record.clone(),
                    severity: rule.severity,
                    permit,
                    transition: Some(event.clone()),
                });
            }
        }
    }
    fn on_log(
        &self,
        service: &str,
        stream_dir: &Path,
        _def: &Arc<Definition>,
        record: &Arc<LogRecord>,
    ) {
        let Some(sev) = alert_severity_of(record) else {
            return;
        };

        if !self.webhooks.iter().any(|r| sev >= r.min_severity) {
            return;
        }
        let service_arc: Arc<str> = Arc::from(service);
        let dir_arc = Arc::new(stream_dir.to_path_buf());
        let alert_bytes = estimate_record_bytes(record) + service.len() as u64 + 64;

        for route in &self.webhooks {
            if sev < route.min_severity {
                continue;
            }
            enqueue_bounded(&route.tx, &route.metrics, alert_bytes, |permit| {
                RawAlertJob {
                    transition: None,
                    service: Arc::clone(&service_arc),
                    stream_dir: Arc::clone(&dir_arc),
                    record: Arc::clone(record),
                    severity: sev,
                    permit,
                }
            });
        }
    }

    /// Webhook sinks only carry alerts and rule transitions; metric points stay local.
    fn on_metric(&self, _point: &Arc<OtlpMetricPoint>) {}

    fn queued_bytes(&self) -> u64 {
        self.webhooks
            .iter()
            .map(|r| r.metrics.queued_bytes.load(Ordering::Relaxed))
            .sum()
    }

    fn sink_stats(&self) -> Vec<RemoteSinkStats> {
        self.webhooks.iter().map(|r| r.metrics.snapshot()).collect()
    }
}

fn estimate_record_bytes(rec: &LogRecord) -> u64 {
    let body = rec.body.as_ref().map_or(0, |v| v.to_string().len() as u64);
    let attrs: u64 = rec
        .attributes
        .iter()
        .map(|(k, v)| k.len() as u64 + v.to_string().len() as u64 + 16)
        .sum();
    let owned_strings = rec.severity_text.as_deref().map_or(0, str::len) as u64
        + rec.event_name.as_deref().map_or(0, str::len) as u64
        + rec.trace_id.as_deref().map_or(0, str::len) as u64
        + rec.span_id.as_deref().map_or(0, str::len) as u64;
    128_u64
        .saturating_add(body)
        .saturating_add(attrs)
        .saturating_add(owned_strings)
}

fn estimate_value_bytes(v: &serde_json::Value) -> u64 {
    match v {
        serde_json::Value::Null | serde_json::Value::Bool(_) | serde_json::Value::Number(_) => 16,
        serde_json::Value::String(s) => 24_u64.saturating_add(s.len() as u64),
        serde_json::Value::Array(arr) => 24_u64.saturating_add(
            arr.iter()
                .map(estimate_value_bytes)
                .fold(0_u64, u64::saturating_add),
        ),
        serde_json::Value::Object(map) => 48_u64.saturating_add(
            map.iter()
                .map(|(k, val)| {
                    (k.len() as u64)
                        .saturating_add(estimate_value_bytes(val))
                        .saturating_add(16)
                })
                .fold(0_u64, u64::saturating_add),
        ),
    }
}

fn estimate_definition_bytes(def: &Definition) -> u64 {
    let res = def.resource.as_ref().map_or(0_u64, |m| {
        m.iter()
            .map(|(k, v)| {
                (k.len() as u64)
                    .saturating_add(estimate_value_bytes(v))
                    .saturating_add(8)
            })
            .sum()
    });
    let scope = def.scope.as_ref().map_or(0_u64, |m| {
        m.iter()
            .map(|(k, v)| {
                (k.len() as u64)
                    .saturating_add(estimate_value_bytes(v))
                    .saturating_add(8)
            })
            .sum()
    });
    64_u64
        .saturating_add(res)
        .saturating_add(scope)
        .saturating_add(def.resource_schema_url.len() as u64)
        .saturating_add(def.scope_schema_url.len() as u64)
}

/// Charge retained arcs without serializing records on the ingest thread.
pub(crate) fn compute_bytes(def: &Definition, record: &LogRecord) -> u64 {
    let attributes = record
        .attributes
        .iter()
        .map(|(k, v)| 64 + k.len() as u64 + estimate_value_bytes(v))
        .sum::<u64>();
    let strings = [
        &record.severity_text,
        &record.event_name,
        &record.trace_id,
        &record.span_id,
        &record.vela_service_id,
    ]
    .into_iter()
    .flatten()
    .map(|s| s.capacity() as u64)
    .sum::<u64>();
    512 + strings
        + 4 * (estimate_definition_bytes(def)
            + attributes
            + record.body.as_ref().map_or(0, estimate_value_bytes))
}
fn enqueue_bounded<T: HasPermit>(
    tx_slot: &Mutex<Option<SyncSender<T>>>,
    metrics: &Arc<SinkMetrics>,
    est_bytes: u64,
    build_job: impl FnOnce(QueueBytePermit) -> T,
) {
    // Acquire `tx_slot` BEFORE incrementing `settlement.unsettled` so `shutdown`
    // (which closes `tx_slot` before reading `settlement`) can never observe a
    // pre-admission or rejected job as abandoned (#24).
    let guard = tx_slot
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let Some(tx) = guard.as_ref() else {
        metrics.dropped.fetch_add(1, Ordering::Relaxed);
        return;
    };
    let prev = metrics.queued_bytes.fetch_add(est_bytes, Ordering::AcqRel);
    if prev.saturating_add(est_bytes) > MAX_SINK_QUEUED_BYTES {
        metrics.queued_bytes.fetch_sub(est_bytes, Ordering::AcqRel);
        metrics.dropped.fetch_add(1, Ordering::Relaxed);
        return;
    }
    {
        let mut s = metrics
            .settlement
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        s.unsettled = s.unsettled.saturating_add(1);
    }
    let permit = QueueBytePermit {
        bytes: est_bytes,
        metrics: Arc::clone(metrics),
        settled: false,
    };
    metrics.backlog.fetch_add(1, Ordering::Relaxed);
    match tx.try_send(build_job(permit)) {
        Ok(()) => {}
        Err(TrySendError::Full(job) | TrySendError::Disconnected(job)) => {
            job.settle_not_admitted();
            metrics.backlog.fetch_sub(1, Ordering::Relaxed);
            metrics.dropped.fetch_add(1, Ordering::Relaxed);
        }
    }
}

fn drain_abandoned<T>(rx: &mpsc::Receiver<T>, metrics: &SinkMetrics) -> u64 {
    let mut n = 0_u64;
    while let Ok(job) = rx.try_recv() {
        drop(job);
        metrics.backlog.fetch_sub(1, Ordering::Relaxed);
        metrics.dropped.fetch_add(1, Ordering::Relaxed);
        n += 1;
    }
    n
}

fn sleep_cancellable(ms: u64, cancel: &AtomicBool) -> bool {
    let deadline = Instant::now() + Duration::from_millis(ms);
    while Instant::now() < deadline {
        if cancel.load(Ordering::Acquire) {
            return false;
        }
        let step = deadline
            .saturating_duration_since(Instant::now())
            .min(Duration::from_millis(50));
        std::thread::sleep(step);
    }
    !cancel.load(Ordering::Acquire)
}

fn spawn_webhook_route(
    machine: &str,
    wc: &WebhookRemoteConfig,
    signing_secret: String,
    cancel: Arc<AtomicBool>,
    settlement: Arc<Mutex<SettlementTracker>>,
) -> Result<AlertRoute, String> {
    let cooldown_ms = parse_duration_ms(&wc.cooldown)?;
    let sink: Arc<dyn RemoteSink> = Arc::new(WebhookHttpSink::new(wc.name.clone(), wc.url.clone()));
    let metrics = Arc::new(SinkMetrics::new(
        sink.name().to_owned(),
        sink.kind(),
        settlement,
    ));
    let (tx, rx) = mpsc::sync_channel::<RawAlertJob>(wc.queue_capacity.max(1));
    let worker_metrics = Arc::clone(&metrics);
    let machine = machine.to_owned();
    let episode_key_attr = wc.episode_key_attr.clone();
    let allow_attributes: HashSet<String> = wc.allow_attributes.iter().cloned().collect();
    let max_payload_bytes = wc.max_payload_bytes.min(MAX_WEBHOOK_PAYLOAD_BYTES);
    let max_events_per_hour = u64::from(wc.max_events_per_hour);

    let thread = std::thread::Builder::new()
        .name(format!("vela-webhook-{}", sink.name()))
        .spawn(move || {
            let mut budget = EpisodeBudget::new(cooldown_ms, 3_600_000, max_events_per_hour);
            loop {
                if cancel.load(Ordering::Acquire) {
                    let _ = drain_abandoned(&rx, &worker_metrics);
                    break;
                }
                let job = match rx.recv_timeout(Duration::from_millis(100)) {
                    Ok(j) => j,
                    Err(RecvTimeoutError::Timeout) => continue,
                    Err(RecvTimeoutError::Disconnected) => break,
                };
                worker_metrics.backlog.fetch_sub(1, Ordering::Relaxed);
                let permit = job.permit;
                let delivery_id = match new_delivery_id() {
                    Ok(id) => id,
                    Err(err) => {
                        worker_metrics.dropped.fetch_add(1, Ordering::Relaxed);
                        worker_metrics.set_error(format!("OS randomness failure: {err}"));
                        permit.settle(false);
                        continue;
                    }
                };
                let event = match build_webhook_event(
                    delivery_id,
                    &machine,
                    &job.service,
                    &job.stream_dir,
                    &episode_key_attr,
                    &allow_attributes,
                    &job.record,
                    job.severity,
                    max_payload_bytes,
                )
                .and_then(|ev| apply_transition(ev, job.transition.as_ref(), max_payload_bytes))
                {
                    Ok(ev) => ev,
                    Err(err) => {
                        worker_metrics.dropped.fetch_add(1, Ordering::Relaxed);
                        worker_metrics.set_error(format!("webhook payload rejected: {err}"));
                        permit.settle(false);
                        continue;
                    }
                };

                if budget.check(&event.episode_key, now_epoch_ms()) != BudgetDecision::Allow {
                    worker_metrics.dropped.fetch_add(1, Ordering::Relaxed);
                    permit.settle(false);
                    continue;
                }

                let Ok(body) = serde_json::to_vec(&event) else {
                    worker_metrics.dropped.fetch_add(1, Ordering::Relaxed);
                    permit.settle(false);
                    continue;
                };

                let (delivered, was_abandoned) =
                    deliver_alert_with_backoff(&worker_metrics, &cancel, || {
                        let ts = (now_epoch_ms() / 1000).to_string();
                        let sig = sign_webhook(signing_secret.as_bytes(), &ts, &body);
                        let payload = OutboundPayload::Webhook {
                            delivery_id: event.event_id.clone(),
                            timestamp: ts,
                            signature: sig,
                            body: body.clone(),
                        };
                        sink.send_with_cancel(&payload, &cancel)
                    });
                if delivered {
                    budget.record(&event.episode_key, now_epoch_ms());
                }
                permit.settle(was_abandoned);
            }
        })
        .map_err(|e| format!("spawn webhook worker: {e}"))?;

    Ok(AlertRoute {
        min_severity: wc.min_severity,
        tx: Mutex::new(Some(tx)),
        metrics,
        thread: Mutex::new(Some(thread)),
    })
}

fn compute_retry_sleep_ms(attempt: usize, retry_after_ms: Option<u64>) -> Option<u64> {
    let base = (500_u64 << attempt).min(5_000);
    match retry_after_ms {
        Some(requested) if requested > MAX_RETRY_WAIT_MS => None,
        Some(requested) => Some(requested.max(base)),
        None => Some(base),
    }
}

fn deliver_alert_with_backoff(
    metrics: &SinkMetrics,
    cancel: &AtomicBool,
    mut attempt_fn: impl FnMut() -> DeliveryOutcome,
) -> (bool, bool) {
    const MAX_ATTEMPTS: usize = 3;
    for attempt in 0..MAX_ATTEMPTS {
        if cancel.load(Ordering::Acquire) {
            metrics.dropped.fetch_add(1, Ordering::Relaxed);
            return (false, true);
        }
        match attempt_fn() {
            DeliveryOutcome::Delivered => {
                metrics.sent.fetch_add(1, Ordering::Relaxed);
                metrics
                    .last_success_unix_ms
                    .store(now_epoch_ms(), Ordering::Relaxed);
                *metrics
                    .last_error
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner) = None;
                return (true, false);
            }
            DeliveryOutcome::Permanent { reason } => {
                // The receiver refused this event for good; never retried.
                metrics.dropped.fetch_add(1, Ordering::Relaxed);
                metrics.rejected.fetch_add(1, Ordering::Relaxed);
                metrics.set_error(reason);
                return (false, cancel.load(Ordering::Acquire));
            }
            DeliveryOutcome::Retryable {
                reason,
                retry_after_ms,
            } => {
                metrics.set_error(reason);
                if attempt + 1 >= MAX_ATTEMPTS {
                    metrics.dropped.fetch_add(1, Ordering::Relaxed);
                    return (false, false);
                }
                let Some(sleep_ms) = compute_retry_sleep_ms(attempt, retry_after_ms) else {
                    metrics.dropped.fetch_add(1, Ordering::Relaxed);
                    metrics.set_error("Retry-After exceeded allowed retry budget".into());
                    return (false, false);
                };
                metrics.retried.fetch_add(1, Ordering::Relaxed);
                if !sleep_cancellable(sleep_ms, cancel) {
                    metrics.dropped.fetch_add(1, Ordering::Relaxed);
                    return (false, true);
                }
            }
        }
    }
    (false, false)
}

fn alert_severity_of(rec: &LogRecord) -> Option<AlertSeverity> {
    if let Some(num) = rec.severity_number
        && num > 0
    {
        return match num {
            21..=24 => Some(AlertSeverity::Fatal),
            17..=20 => Some(AlertSeverity::Error),
            _ => None,
        };
    }
    rec.severity_text
        .as_deref()
        .and_then(Severity::parse)
        .and_then(|sev| match sev {
            Severity::Critical => Some(AlertSeverity::Fatal),
            Severity::Error => Some(AlertSeverity::Error),
            _ => None,
        })
}

fn fnv1a64_hex(s: &str) -> String {
    let mut h: u64 = 0xcbf2_9ce4_8422_2325;
    for b in s.as_bytes() {
        h ^= u64::from(*b);
        h = h.wrapping_mul(0x0100_0000_01b3);
    }
    format!("{h:016x}")
}

#[allow(clippy::too_many_arguments)]
fn build_webhook_event(
    delivery_id: String,
    machine: &str,
    service: &str,
    stream_dir: &Path,
    episode_key_attr: &str,
    allow_attributes: &HashSet<String>,
    rec: &LogRecord,
    severity: AlertSeverity,
    max_bytes: usize,
) -> Result<WebhookEvent, vela_core::ValidationError> {
    let ts_ms = rec
        .time_unix_nano
        .or(rec.observed_time_unix_nano)
        .unwrap_or(rec.received_unix_nano)
        / 1_000_000;
    let occurred_at = format_rfc3339_utc(ts_ms);
    let from = format_rfc3339_utc(ts_ms.saturating_sub(300_000));
    let to = format_rfc3339_utc(ts_ms.saturating_add(60_000));

    let scrubbed_machine = redact_str(machine);
    let scrubbed_service = redact_str(service);
    let service_redacted = scrubbed_service != service;
    let evidence_service = if service_redacted {
        format!("redacted-{}", fnv1a64_hex(service))
    } else {
        scrubbed_service.clone()
    };
    let evidence_locator = redact_str(&stream_dir.display().to_string());

    let scrubbed_event_name = rec.event_name.as_deref().map(redact_str);
    let episode_key = if is_sensitive_key(episode_key_attr) {
        None
    } else {
        rec.attributes
            .get(episode_key_attr)
            .and_then(serde_json::Value::as_str)
            .filter(|s| !s.trim().is_empty())
            .map(redact_str)
    }
    .unwrap_or_else(|| {
        let tag = scrubbed_event_name.as_deref().unwrap_or(match severity {
            AlertSeverity::Fatal => "fatal",
            AlertSeverity::Error => "error",
        });
        format!("{scrubbed_machine}:{scrubbed_service}:{tag}")
    });

    let summary = rec
        .body
        .as_ref()
        .map(|v| match redact_json_value(v, None) {
            serde_json::Value::String(s) => s,
            other => other.to_string(),
        })
        .filter(|s| !s.trim().is_empty())
        .unwrap_or_else(|| format!("{scrubbed_service} emitted {severity:?} alert"));

    let mut attributes = BTreeMap::new();
    for (k, v) in &rec.attributes {
        if !allow_attributes.contains(k) || is_sensitive_key(k) {
            continue;
        }
        if let Some(scalar) = value_to_scalar(&redact_json_value(v, Some(k))) {
            attributes.insert(k.clone(), scalar);
        }
    }

    let event = WebhookEvent {
        event_id: delivery_id,
        kind: WebhookKind::Alert,
        state: AlertState::Firing,
        severity,
        occurred_at,
        machine: scrubbed_machine.clone(),
        service: scrubbed_service,
        event_name: scrubbed_event_name,
        episode_key,
        summary,
        generation: None,
        tier: None,
        routing_hints: BTreeMap::new(),
        suggested_queries: Vec::new(),
        attributes,
        evidence_ref: EvidenceRef {
            machine: scrubbed_machine,
            service: evidence_service,
            service_redacted,
            from,
            to,
            trace_id: rec.trace_id.clone(),
            hints: vec![EvidenceHint {
                kind: EvidenceHintKind::LogFs,
                locator: evidence_locator,
            }],
        },
    };
    event.sanitized(max_bytes)
}

fn value_to_scalar(v: &serde_json::Value) -> Option<ScalarAttr> {
    match v {
        serde_json::Value::Bool(b) => Some(ScalarAttr::Bool(*b)),
        serde_json::Value::Number(n) => {
            if let Some(i) = n.as_i64() {
                Some(ScalarAttr::Int(i))
            } else {
                n.as_f64().filter(|f| f.is_finite()).map(ScalarAttr::Float)
            }
        }
        serde_json::Value::String(s) => Some(ScalarAttr::String(s.clone())),
        _ => None,
    }
}

fn fill_os_random(buf: &mut [u8]) -> Result<(), String> {
    #[cfg(target_os = "linux")]
    {
        let mut filled = 0_usize;
        while filled < buf.len() {
            let ret = unsafe {
                libc::getrandom(buf[filled..].as_mut_ptr().cast(), buf.len() - filled, 0)
            };
            if ret < 0 {
                let err = std::io::Error::last_os_error();
                if err.kind() == std::io::ErrorKind::Interrupted {
                    continue;
                }
                return Err(format!("getrandom failed: {err}"));
            }
            if ret == 0 {
                return Err("getrandom returned 0 bytes".into());
            }
            filled += ret as usize;
        }
        Ok(())
    }
    #[cfg(any(
        target_os = "macos",
        target_os = "freebsd",
        target_os = "openbsd",
        target_os = "netbsd"
    ))]
    {
        unsafe {
            libc::arc4random_buf(buf.as_mut_ptr().cast(), buf.len());
        }
        Ok(())
    }
    #[cfg(not(any(
        target_os = "linux",
        target_os = "macos",
        target_os = "freebsd",
        target_os = "openbsd",
        target_os = "netbsd"
    )))]
    {
        std::fs::File::open("/dev/urandom")
            .and_then(|mut f| f.read_exact(buf))
            .map_err(|e| format!("OS CSPRNG unavailable: {e}"))
    }
}

/// Generate a globally unique `UUIDv4` delivery/event identifier strictly from OS CSPRNG (#39).
pub fn new_delivery_id() -> Result<String, String> {
    let mut bytes = [0u8; 16];
    fill_os_random(&mut bytes)?;
    bytes[6] = (bytes[6] & 0x0f) | 0x40;
    bytes[8] = (bytes[8] & 0x3f) | 0x80;
    Ok(format!(
        "{:02x}{:02x}{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}{:02x}{:02x}{:02x}{:02x}",
        bytes[0],
        bytes[1],
        bytes[2],
        bytes[3],
        bytes[4],
        bytes[5],
        bytes[6],
        bytes[7],
        bytes[8],
        bytes[9],
        bytes[10],
        bytes[11],
        bytes[12],
        bytes[13],
        bytes[14],
        bytes[15],
    ))
}

/// Send one synthetic signed `kind = "test"` webhook using a pre-validated `LoadedConfig`.
pub fn send_test_webhook(
    loaded: &LoadedConfig,
    sink_name: &str,
) -> Result<DeliveryOutcome, String> {
    let cfg = &loaded.config;
    let wc = cfg
        .remote
        .webhook
        .iter()
        .find(|w| w.name == sink_name)
        .ok_or_else(|| format!("unknown webhook sink `{sink_name}` in config"))?;
    let secret = loaded
        .webhook_secrets
        .get(&wc.name)
        .ok_or_else(|| format!("missing preloaded signing secret for webhook `{}`", wc.name))?;
    let now_ms = now_epoch_ms();
    let occurred_at = format_rfc3339_utc(now_ms);
    let from = format_rfc3339_utc(now_ms.saturating_sub(300_000));
    let to = format_rfc3339_utc(now_ms.saturating_add(60_000));
    let delivery_id = new_delivery_id()?;
    let event = WebhookEvent {
        event_id: delivery_id.clone(),
        kind: WebhookKind::Test,
        state: AlertState::Firing,
        severity: AlertSeverity::Error,
        occurred_at,
        machine: cfg.machine.clone(),
        service: "vela".into(),
        event_name: Some("vela.webhook.test".into()),
        episode_key: format!("{}:vela:webhook-test", cfg.machine),
        summary: format!("Synthetic Vela webhook verification for sink `{sink_name}`"),
        generation: None,
        tier: None,
        routing_hints: BTreeMap::new(),
        suggested_queries: Vec::new(),
        attributes: BTreeMap::new(),
        evidence_ref: EvidenceRef {
            machine: cfg.machine.clone(),
            service: "vela".into(),
            service_redacted: false,
            from,
            to,
            trace_id: None,
            hints: vec![EvidenceHint {
                kind: EvidenceHintKind::LogFs,
                locator: cfg.storage.data_dir.join("logs").display().to_string(),
            }],
        },
    }
    .sanitized(wc.max_payload_bytes.min(MAX_WEBHOOK_PAYLOAD_BYTES))
    .map_err(|e| format!("synthetic test webhook cannot fit configured max_payload_bytes: {e}"))?;

    let body = serde_json::to_vec(&event).map_err(|e| format!("serialize test webhook: {e}"))?;
    let ts = (now_ms / 1000).to_string();
    let sig = sign_webhook(secret.as_bytes(), &ts, &body);
    let sink = WebhookHttpSink::new(wc.name.clone(), wc.url.clone());
    let payload = OutboundPayload::Webhook {
        delivery_id,
        timestamp: ts,
        signature: sig,
        body,
    };
    Ok(sink.send(&payload))
}

/// Format an epoch millisecond timestamp as RFC 3339 UTC (`YYYY-MM-DDTHH:MM:SSZ`).
#[must_use]
pub fn format_rfc3339_utc(epoch_ms: u64) -> String {
    let secs = epoch_ms / 1000;
    let days = (secs / 86_400).cast_signed();
    let rem = secs % 86_400;
    let hour = rem / 3600;
    let minute = (rem % 3600) / 60;
    let second = rem % 60;
    let (year, month, day) = civil_from_days(days);
    format!("{year:04}-{month:02}-{day:02}T{hour:02}:{minute:02}:{second:02}Z")
}

const fn civil_from_days(days_since_epoch: i64) -> (i64, u32, u32) {
    let z = days_since_epoch + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = (z - era * 146_097) as u64;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let y = yoe.cast_signed() + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = if m <= 2 { y + 1 } else { y };
    (year, m as u32, d as u32)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::{RemoteConfig, ServerConfig, StorageConfig};
    use crate::webhook::verify_and_parse_webhook;
    use std::io::{Read, Write};
    use std::net::TcpListener;

    #[test]
    fn retry_after_parses_all_rfc7231_dates_and_obeys_backoff_floor() {
        let now_ms = 784_111_770_000_u64; // 1994-11-06T08:49:30Z
        // IMF-fixdate (+7s)
        assert_eq!(
            parse_retry_after_ms("Sun, 06 Nov 1994 08:49:37 GMT", now_ms),
            Some(7_000)
        );
        // RFC 850 (+7s)
        assert_eq!(
            parse_retry_after_ms("Sunday, 06-Nov-94 08:49:37 GMT", now_ms),
            Some(7_000)
        );
        // ANSI C asctime() (+7s)
        assert_eq!(
            parse_retry_after_ms("Sun Nov  6 08:49:37 1994", now_ms),
            Some(7_000)
        );
        // Zero Retry-After still obeys regular exponential backoff floor (500ms at attempt 0)
        assert_eq!(compute_retry_sleep_ms(0, Some(0)), Some(500));
        assert_eq!(compute_retry_sleep_ms(1, Some(200)), Some(1_000));
        assert_eq!(compute_retry_sleep_ms(0, Some(7_000)), Some(7_000));
        assert_eq!(compute_retry_sleep_ms(0, Some(60_000)), None);
    }

    #[test]
    fn alert_metadata_redacts_credential_in_service_and_uses_opaque_evidence_id() {
        let rec = LogRecord {
            redaction: None,
            time_unix_nano: Some(1_796_000_000_000_000_000),
            observed_time_unix_nano: None,
            received_unix_nano: 1_796_000_000_000_000_000,
            res: None,
            vela_service_id: None,
            severity_number: Some(21),
            severity_text: Some("FATAL".into()),
            body: Some(serde_json::json!("boom")),
            attributes: serde_json::Map::new(),
            dropped_attributes_count: 0,
            flags: 0,
            trace_id: None,
            span_id: None,
            event_name: None,
        };
        let raw_service = "svc Bearer tok1234567890";
        let slug = crate::store_manager::sanitize_service_slug(raw_service);
        let stream_dir = PathBuf::from("/tmp/logs").join(&slug);
        let ev = build_webhook_event(
            "01950000-0000-7000-8000-000000000001".into(),
            "host-a",
            raw_service,
            &stream_dir,
            "vela.episode_key",
            &HashSet::new(),
            &rec,
            AlertSeverity::Fatal,
            MAX_WEBHOOK_PAYLOAD_BYTES,
        )
        .expect("event");
        let json = serde_json::to_string(&ev).expect("serialize");
        assert!(
            !json.contains("tok1234567890"),
            "credential leaked in event: {json}"
        );
        assert!(ev.evidence_ref.service.starts_with("redacted-"));
        assert!(
            ev.evidence_ref.hints[0].locator.contains("_enc-redacted-"),
            "{:?}",
            ev.evidence_ref.hints
        );
        let argv = ev.evidence_ref.to_query_argv();
        assert!(!argv.iter().any(|a| a == "--service"), "argv={argv:?}");
        assert!(
            argv.iter().any(|a| a == &ev.evidence_ref.hints[0].locator),
            "argv={argv:?}"
        );
    }

    #[test]
    fn formats_rfc3339_utc_and_parses_retry_after() {
        assert_eq!(format_rfc3339_utc(0), "1970-01-01T00:00:00Z");
        assert_eq!(
            format_rfc3339_utc(1_776_754_800_000),
            "2026-04-21T07:00:00Z"
        );
        assert_eq!(parse_retry_after_ms("12", 1_000_000), Some(12_000));
        assert_eq!(
            parse_retry_after_ms("Tue, 21 Apr 2026 07:00:10 GMT", 1_776_754_800_000),
            Some(10_000)
        );
        assert_eq!(compute_retry_sleep_ms(0, Some(60_000)), None);
        assert_eq!(compute_retry_sleep_ms(0, Some(10_000)), Some(10_000));
    }

    #[test]
    fn text_only_severity_triggers_alert_and_redacts_nested_secrets() {
        let mut attrs = serde_json::Map::new();
        attrs.insert("authorization".into(), serde_json::json!("raw-secret"));
        attrs.insert("region".into(), serde_json::json!("us-east-1"));
        attrs.insert("dropped_key".into(), serde_json::json!("not-allowlisted"));
        let rec = LogRecord {
            redaction: None,
            time_unix_nano: Some(1_700_000_000_000_000_000),
            observed_time_unix_nano: None,
            received_unix_nano: 1_700_000_000_000_000_000,
            res: None,
            vela_service_id: None,
            severity_number: None,
            severity_text: Some("ERROR".into()),
            body: Some(serde_json::json!({"msg": "db failed", "api_key": "supersecret"})),
            attributes: attrs,
            dropped_attributes_count: 0,
            trace_id: None,
            span_id: None,
            flags: 0,
            event_name: Some("db.failed".into()),
        };
        assert_eq!(alert_severity_of(&rec), Some(AlertSeverity::Error));
        let allow = HashSet::from(["region".to_owned(), "authorization".to_owned()]);
        let ev = build_webhook_event(
            new_delivery_id().unwrap(),
            "node-1",
            "api",
            Path::new("/var/lib/vela/logs/api"),
            "vela.episode_key",
            &allow,
            &rec,
            AlertSeverity::Error,
            MAX_WEBHOOK_PAYLOAD_BYTES,
        )
        .expect("sanitized");
        assert!(
            !ev.summary.contains("supersecret"),
            "summary: {}",
            ev.summary
        );
        assert!(ev.attributes.contains_key("region"));
        assert!(!ev.attributes.contains_key("authorization"));
        assert!(!ev.attributes.contains_key("dropped_key"));
    }

    #[test]
    fn webhook_sink_signs_verifies_and_respects_budget_only_on_delivery() {
        verify_delivery(false);
        verify_delivery(true);
    }

    fn verify_delivery(live: bool) {
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind mock webhook");
        let addr = listener.local_addr().unwrap();
        let captured = Arc::new(Mutex::new(Vec::<(String, String, String, Vec<u8>)>::new()));
        let cap_clone = Arc::clone(&captured);

        let srv = std::thread::spawn(move || {
            if let Ok((mut stream, _)) = listener.accept() {
                let mut buf = Vec::new();
                let mut tmp = [0u8; 4096];
                let _ = stream.set_read_timeout(Some(Duration::from_secs(2)));
                while let Ok(n) = stream.read(&mut tmp) {
                    if n == 0 {
                        break;
                    }
                    buf.extend_from_slice(&tmp[..n]);
                    if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                        let headers = String::from_utf8_lossy(&buf[..pos]).to_string();
                        let content_len = headers
                            .lines()
                            .find_map(|l| {
                                let (k, v) = l.split_once(':')?;
                                k.eq_ignore_ascii_case("content-length")
                                    .then(|| v.trim().parse::<usize>().ok())
                                    .flatten()
                            })
                            .unwrap_or(0);
                        if buf.len() >= pos + 4 + content_len {
                            let body = buf[pos + 4..pos + 4 + content_len].to_vec();
                            let find = |name: &str| {
                                headers
                                    .lines()
                                    .find_map(|l| {
                                        let (k, v) = l.split_once(':')?;
                                        k.eq_ignore_ascii_case(name).then(|| v.trim().to_owned())
                                    })
                                    .unwrap_or_default()
                            };
                            cap_clone.lock().unwrap().push((
                                find(HEADER_DELIVERY_ID),
                                find(HEADER_TIMESTAMP),
                                find(HEADER_SIGNATURE),
                                body,
                            ));
                            break;
                        }
                    }
                }
                let _ = stream.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok");
            }
        });

        let dir = std::env::temp_dir().join(format!("vela-remote-test-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let secret_file = dir.join("secret");
        std::fs::write(&secret_file, "test-signing-secret").unwrap();

        let cfg = VelaConfig {
            limits: crate::limits::LimitsConfig::default(),
            compute: vela_compute::ComputeConfig::default(),
            machine: "node-1".into(),
            server: ServerConfig::default(),
            storage: StorageConfig {
                data_dir: dir.clone(),
                ..StorageConfig::default()
            },
            signals: crate::config::SignalsConfig::default(),
            streams: Vec::new(),
            remote: RemoteConfig {
                webhook: vec![WebhookRemoteConfig {
                    name: "alerts".into(),
                    url: format!("http://{addr}/webhook"),
                    signing_secret_file: secret_file,
                    min_severity: AlertSeverity::Error,
                    episode_key_attr: "vela.episode_key".into(),
                    allow_attributes: Vec::new(),
                    max_payload_bytes: MAX_WEBHOOK_PAYLOAD_BYTES,
                    max_events_per_hour: 10,
                    cooldown: "5m".into(),
                    queue_capacity: 16,
                }],
            },
        };
        let loaded = LoadedConfig {
            config: cfg,
            webhook_secrets: BTreeMap::from([("alerts".into(), "test-signing-secret".into())]),
            query_policy: None,
        };

        if live {
            let mut loaded = loaded;
            loaded.config.compute = serde_json::from_value(serde_json::json!({"rules":[{
                "id":"absence","input":"log","step_ms":100,"version":1,
                "fields":{"key":{"attr":"service","type":"string"}},
                "group_by":"key","expected_keys":["example"],"missing_for":100,
                "when":"missing","windows":{"w":{"width_ms":100}},"reduce":{"n":{"op":"count"}},
                "actions":["alerts"],"service":"example"
            }]}))
            .unwrap();
            let pipeline = Arc::new(RemotePipeline::from_loaded_config(&loaded).unwrap());
            let manager =
                crate::StreamManager::open(&loaded.config, Some(pipeline.clone())).unwrap();
            for _ in 0..200 {
                if !captured.lock().unwrap().is_empty() {
                    break;
                }
                std::thread::sleep(Duration::from_millis(20));
            }
            manager.close_observer();
            let _ = pipeline.shutdown(Duration::from_secs(1));
            assert!(dir.join("compute.checkpoint").exists());
            assert!(!captured.lock().unwrap().is_empty());
        } else {
            let outcome = send_test_webhook(&loaded, "alerts").expect("send_test_webhook");
            assert_eq!(outcome, DeliveryOutcome::Delivered);
        }
        srv.join().unwrap();

        let items = captured.lock().unwrap();
        assert_eq!(items.len(), 1);
        let (delivery_id, ts, sig, body) = &items[0];
        let parsed = verify_and_parse_webhook(
            b"test-signing-secret",
            delivery_id,
            ts,
            sig,
            body,
            now_epoch_ms() / 1000,
            300,
        )
        .expect("verified and delivery id matched");
        assert_eq!(parsed.event_id, *delivery_id);
        assert!(body.len() <= 4096);
        assert_eq!(
            parsed.kind,
            if live {
                WebhookKind::Alert
            } else {
                WebhookKind::Test
            }
        );
        if live {
            assert_eq!(parsed.event_name.as_deref(), Some("absence"));
            assert_eq!(parsed.state, AlertState::Firing);
        }
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// One captured delivery: delivery id, timestamp, signature, and raw body.
    type Captured = (String, String, String, Vec<u8>);

    /// Accept `n` webhook deliveries, answering each with `200 OK`, and return the bodies
    /// together with their signing headers.
    fn mock_webhook_receiver(
        n: usize,
    ) -> (std::net::SocketAddr, std::thread::JoinHandle<Vec<Captured>>) {
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind mock webhook");
        let addr = listener.local_addr().unwrap();
        let handle = std::thread::spawn(move || {
            let mut out = Vec::new();
            for _ in 0..n {
                let Ok((mut stream, _)) = listener.accept() else {
                    break;
                };
                let _ = stream.set_read_timeout(Some(Duration::from_secs(2)));
                let mut buf = Vec::new();
                let mut tmp = [0u8; 4096];
                while let Ok(read) = stream.read(&mut tmp) {
                    if read == 0 {
                        break;
                    }
                    buf.extend_from_slice(&tmp[..read]);
                    let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") else {
                        continue;
                    };
                    let headers = String::from_utf8_lossy(&buf[..pos]).to_string();
                    let find = |name: &str| {
                        headers
                            .lines()
                            .find_map(|l| {
                                let (k, v) = l.split_once(':')?;
                                k.eq_ignore_ascii_case(name).then(|| v.trim().to_owned())
                            })
                            .unwrap_or_default()
                    };
                    let len = find("content-length").parse::<usize>().unwrap_or(0);
                    if buf.len() >= pos + 4 + len {
                        out.push((
                            find(HEADER_DELIVERY_ID),
                            find(HEADER_TIMESTAMP),
                            find(HEADER_SIGNATURE),
                            buf[pos + 4..pos + 4 + len].to_vec(),
                        ));
                        break;
                    }
                }
                let _ = stream.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok");
            }
            out
        });
        (addr, handle)
    }

    #[test]
    fn webhook_delivers_log_metric_and_span_rule_transitions() {
        let (addr, receiver) = mock_webhook_receiver(3);
        let dir =
            std::env::temp_dir().join(format!("vela-remote-transition-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let cfg = VelaConfig {
            limits: crate::limits::LimitsConfig::default(),
            compute: vela_compute::ComputeConfig::default(),
            machine: "node-1".into(),
            server: ServerConfig::default(),
            storage: StorageConfig {
                data_dir: dir.clone(),
                ..StorageConfig::default()
            },
            signals: crate::config::SignalsConfig::default(),
            streams: Vec::new(),
            remote: RemoteConfig {
                webhook: vec![WebhookRemoteConfig {
                    name: "alerts".into(),
                    url: format!("http://{addr}/webhook"),
                    signing_secret_file: dir.join("unused.secret"),
                    min_severity: AlertSeverity::Error,
                    episode_key_attr: "vela.episode_key".into(),
                    allow_attributes: Vec::new(),
                    max_payload_bytes: MAX_WEBHOOK_PAYLOAD_BYTES,
                    max_events_per_hour: 10,
                    cooldown: "5m".into(),
                    queue_capacity: 16,
                }],
            },
        };
        let loaded = LoadedConfig {
            config: cfg,
            webhook_secrets: BTreeMap::from([("alerts".into(), "transition-secret".into())]),
            query_policy: None,
        };
        let pipeline = RemotePipeline::from_loaded_config(&loaded).unwrap();
        let rule = |id: &str, input: &str, actions: &[&str]| -> vela_compute::RuleV1 {
            serde_json::from_value(serde_json::json!({
                "id": id, "input": input, "version": 1, "step_ms": 1000,
                "when": "true", "service": "api", "actions": actions,
            }))
            .unwrap()
        };
        let transition = |rule: &str, firing: bool| vela_compute::Transition {
            priority: None,
            rule: rule.into(),
            episode_key: format!("{rule}:api"),
            transition_id: format!("{:016x}", rule.len() + usize::from(firing)),
            evaluation_time: 10_000,
            evidence_from_ms: 1_000,
            evidence_to_ms: 10_000,
            firing,
            deliver: true,
        };
        // Rules that do not route to this sink are never delivered.
        pipeline.on_transition(
            &rule("unrouted", "log", &["elsewhere"]),
            &transition("unrouted", true),
            &dir,
        );
        for (id, input, firing) in [
            ("log-errors", "log", true),
            ("metric-latency", "metric", false),
            ("span-failures", "span", true),
        ] {
            pipeline.on_transition(&rule(id, input, &["alerts"]), &transition(id, firing), &dir);
        }
        let report = pipeline.shutdown(Duration::from_secs(5));
        assert!(report.drained_cleanly, "{report:?}");
        let delivered = receiver.join().unwrap();
        assert_eq!(delivered.len(), 3);
        let stats = pipeline.sink_stats();
        assert_eq!((stats[0].kind.as_str(), stats[0].sent), ("webhook", 3));

        let mut seen = BTreeMap::new();
        for (delivery_id, ts, sig, body) in &delivered {
            let event = verify_and_parse_webhook(
                b"transition-secret",
                delivery_id,
                ts,
                sig,
                body,
                now_epoch_ms() / 1000,
                300,
            )
            .expect("signed transition verifies");
            assert_eq!(event.kind, WebhookKind::Alert);
            let name = event.event_name.clone().unwrap();
            assert_eq!(event.episode_key, format!("{name}:api"));
            let locator = event.evidence_ref.hints[0].locator.clone();
            seen.insert(name, (event.state, locator));
        }
        let expect = |id: &str, state: AlertState, dir_suffix: &str| {
            let (got_state, locator) = &seen[id];
            assert_eq!(*got_state, state, "{id}");
            assert!(locator.ends_with(dir_suffix), "{id}: {locator}");
        };
        expect("log-errors", AlertState::Firing, "logs/api");
        expect("metric-latency", AlertState::Resolved, "metrics/otlp-api");
        expect("span-failures", AlertState::Firing, "traces/api");
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn rfc850_date_uses_50_year_rolling_window_across_century_boundary() {
        // Clock at 2099-12-31T23:59:50Z; Retry-After is 2100-01-01T00:00:00Z (`01-Jan-00`).
        let dec_31_2099 = assemble_utc_secs(2099, 12, 31, "23:59:50").expect("2099 ts");
        let delay = parse_retry_after_ms("Friday, 01-Jan-00 00:00:00 GMT", dec_31_2099 * 1000);
        assert_eq!(delay, Some(10_000));
    }
}

#[test]
fn burn_transition_preserves_webhook_contract() {
    let vector: serde_json::Value =
        serde_json::from_str(include_str!("webhook_vector.json")).unwrap();
    for (priority, tier) in [
        (1, vela_core::DeliveryTier::L2),
        (2, vela_core::DeliveryTier::L3),
    ] {
        let event = serde_json::from_value(vector["event"].clone()).unwrap();
        let transition = vela_compute::Transition {
            priority: Some(priority),
            rule: "availability".into(),
            episode_key: "availability:default:abc".into(),
            transition_id: "0123456789abcdef".into(),
            evaluation_time: 10000,
            evidence_from_ms: 1000,
            evidence_to_ms: 10000,
            firing: true,
            deliver: true,
        };
        let result = apply_transition(event, Some(&transition), 4096).unwrap();
        result.validate().unwrap();
        assert_eq!(result.tier, Some(tier));
        assert_eq!(result.routing_hints["priority"], priority.to_string());
        assert_eq!(result.suggested_queries[0].op, "episodes");
        assert_eq!(result.evidence_ref.from, format_rfc3339_utc(1000));
    }
}
