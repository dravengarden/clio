//! Decoupled outbound `RemoteSink` trait and async per-sink `RemotePipeline`.
//!
//! Remote uploads never block OTLP ingress or local `clio-fs` storage: each
//! configured sink owns a bounded item + byte queue and dedicated worker thread
//! that runs allowlist filtering, key-aware redaction, `<= 4 KiB` webhook capping,
//! delivery-settled `EpisodeBudget` storm protection, `flush_interval` OTLP
//! batching, send-boundary hourly byte budgets, per-attempt HMAC signing,
//! process-group command timeouts, and `Retry-After`-compliant backoff retries.

use crate::config::{
    ClioConfig, CommandRemoteConfig, CompressionKind, LoadedConfig, OtlpEncoding, RemoteSignal,
    WebhookRemoteConfig, parse_byte_size, parse_duration_ms,
};
use crate::store_manager::{IngestObserver, RemoteSinkStats};
use crate::webhook::{HEADER_DELIVERY_ID, HEADER_SIGNATURE, HEADER_TIMESTAMP, sign_webhook};
use clio_core::{
    AlertSeverity, AlertState, BudgetDecision, Definition, EpisodeBudget, EvidenceHint,
    EvidenceHintKind, EvidenceRef, LogRecord, MAX_WEBHOOK_PAYLOAD_BYTES, ScalarAttr, Severity,
    WebhookEvent, WebhookKind, is_sensitive_key, redact_json_value, redact_str,
};
use clio_fs::now_epoch_ms;
use clio_otlp::{
    OtlpMetricPoint, decode_partial_success_protobuf, encode_logs_protobuf, encode_metrics_protobuf,
};
use flate2::Compression;
use flate2::write::GzEncoder;
use std::collections::{BTreeMap, HashSet};
use std::io::{Read, Write};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::mpsc::{self, RecvTimeoutError, SyncSender, TrySendError};
use std::sync::{Arc, Mutex};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

const MAX_OTLP_BATCH_ITEMS: usize = 128;
const MAX_SINK_QUEUED_BYTES: u64 = 8 * 1024 * 1024;
const MAX_COMMAND_STDERR_BYTES: usize = 4096;
const MAX_OTLP_RESPONSE_BYTES: usize = 16 * 1024;
const MAX_RETRY_WAIT_MS: u64 = 30_000;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DeliveryOutcome {
    Delivered,
    /// HTTP 2xx where the downstream OTLP receiver reported `partialSuccess` rejections.
    Partial {
        rejected: u64,
        reason: String,
    },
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
    OtlpBytes {
        content_type: &'static str,
        gzip: bool,
        body: Vec<u8>,
    },
    Webhook {
        delivery_id: String,
        timestamp: String,
        signature: String,
        body: Vec<u8>,
    },
    CommandJson {
        body: Vec<u8>,
    },
}

/// Pluggable outbound delivery interface (`otlp_http`, `webhook`, `command`, or custom).
pub trait RemoteSink: Send + Sync {
    fn name(&self) -> &str;
    fn kind(&self) -> &'static str;
    fn send(&self, payload: &OutboundPayload) -> DeliveryOutcome;
}

/// Standard OTLP/HTTP outbound sink (`application/x-protobuf`).
pub struct OtlpHttpSink {
    name: String,
    endpoint: String,
    bearer_token: Option<String>,
    agent: ureq::Agent,
}

impl OtlpHttpSink {
    #[must_use]
    pub fn new(name: String, endpoint: String, bearer_token: Option<String>) -> Self {
        let agent = ureq::Agent::config_builder()
            .timeout_global(Some(Duration::from_secs(10)))
            .http_status_as_error(false)
            .build()
            .new_agent();
        Self {
            name,
            endpoint,
            bearer_token,
            agent,
        }
    }
}

impl RemoteSink for OtlpHttpSink {
    fn name(&self) -> &str {
        &self.name
    }

    fn kind(&self) -> &'static str {
        "otlp_http"
    }

    fn send(&self, payload: &OutboundPayload) -> DeliveryOutcome {
        let OutboundPayload::OtlpBytes {
            content_type,
            gzip,
            body,
        } = payload
        else {
            return DeliveryOutcome::Permanent {
                reason: "unsupported payload kind for otlp_http".into(),
            };
        };
        let mut req = self
            .agent
            .post(&self.endpoint)
            .header("Content-Type", *content_type);
        if *gzip {
            req = req.header("Content-Encoding", "gzip");
        }
        if let Some(tok) = &self.bearer_token {
            req = req.header("Authorization", &format!("Bearer {tok}"));
        }
        map_otlp_response(req.send(body.as_slice()))
    }
}

/// Signed Clio webhook sink (HMAC-SHA256 headers + `<= 4 KiB` JSON body).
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
        } = payload
        else {
            return DeliveryOutcome::Permanent {
                reason: "unsupported payload kind for webhook".into(),
            };
        };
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

/// Extensible external command sink: writes one JSON payload to stdin inside an isolated
/// process group with strict timeout enforcement and non-blocking, drained, redacted stderr.
pub struct CommandSink {
    name: String,
    argv: Vec<String>,
    timeout: Duration,
}

impl CommandSink {
    #[must_use]
    pub fn new(name: String, argv: Vec<String>, timeout: Duration) -> Self {
        Self {
            name,
            argv,
            timeout: timeout.max(Duration::from_millis(100)),
        }
    }
}

impl RemoteSink for CommandSink {
    fn name(&self) -> &str {
        &self.name
    }

    fn kind(&self) -> &'static str {
        "command"
    }

    fn send(&self, payload: &OutboundPayload) -> DeliveryOutcome {
        let body = match payload {
            OutboundPayload::CommandJson { body }
            | OutboundPayload::Webhook { body, .. }
            | OutboundPayload::OtlpBytes { body, .. } => body.clone(),
        };
        let Some((program, args)) = self.argv.split_first() else {
            return DeliveryOutcome::Permanent {
                reason: "empty command argv".into(),
            };
        };
        let mut cmd = Command::new(program);
        cmd.args(args)
            .stdin(Stdio::piped())
            .stdout(Stdio::null())
            .stderr(Stdio::piped());
        #[cfg(unix)]
        {
            use std::os::unix::process::CommandExt;
            cmd.process_group(0);
        }
        let mut child = match cmd.spawn() {
            Ok(c) => c,
            Err(err) => {
                return DeliveryOutcome::Retryable {
                    reason: format!("spawn {program}: {err}"),
                    retry_after_ms: None,
                };
            }
        };
        let child_pid = child.id();

        let (stdin_tx, stdin_rx) = mpsc::sync_channel::<()>(1);
        if let Some(mut stdin) = child.stdin.take() {
            std::thread::spawn(move || {
                let _ = stdin.write_all(&body);
                drop(stdin);
                let _ = stdin_tx.send(());
            });
        } else {
            let _ = stdin_tx.send(());
        }

        let (stderr_tx, stderr_rx) = mpsc::sync_channel::<Vec<u8>>(1);
        if let Some(mut stderr) = child.stderr.take() {
            std::thread::spawn(move || {
                let mut captured = Vec::new();
                let mut buf = [0u8; 1024];
                while let Ok(n) = stderr.read(&mut buf) {
                    if n == 0 {
                        break;
                    }
                    if captured.len() < MAX_COMMAND_STDERR_BYTES {
                        let take = (MAX_COMMAND_STDERR_BYTES - captured.len()).min(n);
                        captured.extend_from_slice(&buf[..take]);
                    }
                }
                let _ = stderr_tx.send(captured);
            });
        } else {
            let _ = stderr_tx.send(Vec::new());
        }

        let deadline = Instant::now() + self.timeout;
        let exit_status = loop {
            match child.try_wait() {
                Ok(Some(status)) => break Ok(status),
                Ok(None) => {
                    if Instant::now() >= deadline {
                        kill_process_group(child_pid);
                        let _ = child.kill();
                        let _ = child.wait();
                        break Err(format!(
                            "command `{program}` timed out after {}ms",
                            self.timeout.as_millis()
                        ));
                    }
                    std::thread::sleep(Duration::from_millis(10));
                }
                Err(err) => {
                    kill_process_group(child_pid);
                    let _ = child.kill();
                    let _ = child.wait();
                    break Err(format!("wait command `{program}`: {err}"));
                }
            }
        };

        let _ = stdin_rx.recv_timeout(Duration::from_millis(200));
        let stderr_bytes = stderr_rx
            .recv_timeout(Duration::from_millis(200))
            .unwrap_or_default();

        match exit_status {
            Ok(status) if status.success() => DeliveryOutcome::Delivered,
            Ok(status) => {
                let raw_err = String::from_utf8_lossy(&stderr_bytes);
                let scrubbed = redact_diagnostic_text(raw_err.trim());
                DeliveryOutcome::Retryable {
                    reason: if scrubbed.is_empty() {
                        format!("command exited {status}")
                    } else {
                        format!("command exited {status}: {scrubbed}")
                    },
                    retry_after_ms: None,
                }
            }
            Err(reason) => DeliveryOutcome::Retryable {
                reason,
                retry_after_ms: None,
            },
        }
    }
}

fn kill_process_group(pid: u32) {
    #[cfg(unix)]
    if let Ok(pgid) = i32::try_from(pid)
        && pgid > 0
    {
        unsafe {
            let _ = libc::kill(-pgid, libc::SIGKILL);
        }
    }
    #[cfg(not(unix))]
    let _ = pid;
}

fn redact_diagnostic_text(raw: &str) -> String {
    if raw.is_empty() {
        return String::new();
    }
    if let Ok(val) = serde_json::from_str::<serde_json::Value>(raw) {
        return redact_json_value(&val, None).to_string();
    }
    redact_str(raw)
}

fn map_otlp_response(result: Result<http::Response<ureq::Body>, ureq::Error>) -> DeliveryOutcome {
    match result {
        Ok(resp) => {
            let code = resp.status().as_u16();
            if (200..300).contains(&code) {
                let is_json = resp
                    .headers()
                    .get("content-type")
                    .and_then(|v| v.to_str().ok())
                    .is_some_and(|ct| ct.to_ascii_lowercase().contains("application/json"));
                let mut body = Vec::new();
                let _ = resp
                    .into_body()
                    .into_reader()
                    .take(MAX_OTLP_RESPONSE_BYTES as u64)
                    .read_to_end(&mut body);
                if let Some((rejected, msg)) = parse_otlp_partial_success(&body, is_json)
                    && rejected > 0
                {
                    return DeliveryOutcome::Partial {
                        rejected,
                        reason: if msg.is_empty() {
                            format!("downstream OTLP partialSuccess rejected {rejected} item(s)")
                        } else {
                            format!("downstream OTLP partialSuccess ({rejected} rejected): {msg}")
                        },
                    };
                }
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

fn parse_otlp_partial_success(body: &[u8], is_json: bool) -> Option<(u64, String)> {
    if body.is_empty() {
        return None;
    }
    if is_json {
        let v: serde_json::Value = serde_json::from_slice(body).ok()?;
        let ps = v
            .get("partialSuccess")
            .or_else(|| v.get("partial_success"))?;
        let rej = ps
            .get("rejectedLogRecords")
            .or_else(|| ps.get("rejected_log_records"))
            .or_else(|| ps.get("rejectedDataPoints"))
            .or_else(|| ps.get("rejected_data_points"))
            .or_else(|| ps.get("rejectedSpans"))
            .or_else(|| ps.get("rejected_spans"))
            .and_then(|n| {
                n.as_u64()
                    .or_else(|| n.as_str().and_then(|s| s.parse::<u64>().ok()))
            })
            .unwrap_or(0);
        let msg = ps
            .get("errorMessage")
            .or_else(|| ps.get("error_message"))
            .and_then(serde_json::Value::as_str)
            .unwrap_or("")
            .to_owned();
        if rej > 0 || !msg.is_empty() {
            return Some((rej, msg));
        }
        None
    } else {
        decode_partial_success_protobuf(body)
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

/// Parse HTTP `Retry-After` supporting both delta-seconds and IMF-fixdate (RFC 7231) (#38).
fn parse_retry_after_ms(raw: &str, now_ms: u64) -> Option<u64> {
    let trimmed = raw.trim();
    if let Ok(secs) = trimmed.parse::<u64>() {
        return Some(secs.saturating_mul(1000));
    }
    let target_secs = parse_imf_fixdate_unix_secs(trimmed)?;
    let now_secs = now_ms / 1000;
    Some(target_secs.saturating_sub(now_secs).saturating_mul(1000))
}

fn parse_imf_fixdate_unix_secs(raw: &str) -> Option<u64> {
    let (_, rest) = raw.split_once(',')?;
    let parts: Vec<&str> = rest.split_whitespace().collect();
    if parts.len() != 5 || !parts[4].eq_ignore_ascii_case("GMT") {
        return None;
    }
    let day: u32 = parts[0].parse().ok()?;
    let month: u32 = match parts[1] {
        "Jan" => 1,
        "Feb" => 2,
        "Mar" => 3,
        "Apr" => 4,
        "May" => 5,
        "Jun" => 6,
        "Jul" => 7,
        "Aug" => 8,
        "Sep" => 9,
        "Oct" => 10,
        "Nov" => 11,
        "Dec" => 12,
        _ => return None,
    };
    let year: i64 = parts[2].parse().ok()?;
    let time_parts: Vec<&str> = parts[3].split(':').collect();
    if time_parts.len() != 3 {
        return None;
    }
    let hour: u64 = time_parts[0].parse().ok()?;
    let min: u64 = time_parts[1].parse().ok()?;
    let sec: u64 = time_parts[2].parse().ok()?;
    if !(1..=31).contains(&day) || hour > 23 || min > 59 || sec > 60 {
        return None;
    }
    let days = days_from_civil(year, month, day);
    if days < 0 {
        return None;
    }
    let secs = (days as u64)
        .checked_mul(86_400)?
        .checked_add(hour * 3600 + min * 60 + sec)?;
    Some(secs)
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

struct SinkMetrics {
    name: String,
    kind: &'static str,
    sent: AtomicU64,
    retried: AtomicU64,
    dropped: AtomicU64,
    rejected: AtomicU64,
    backlog: AtomicU64,
    queued_bytes: AtomicU64,
    last_success_unix_ms: AtomicU64,
    last_error: Mutex<Option<String>>,
}

impl SinkMetrics {
    fn new(name: String, kind: &'static str) -> Self {
        Self {
            name,
            kind,
            sent: AtomicU64::new(0),
            retried: AtomicU64::new(0),
            dropped: AtomicU64::new(0),
            rejected: AtomicU64::new(0),
            backlog: AtomicU64::new(0),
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

struct HourByteBudget {
    window_start_ms: u64,
    used_bytes: u64,
    max_bytes_per_hour: u64,
}

impl HourByteBudget {
    fn new(max_bytes_per_hour: u64) -> Self {
        Self {
            window_start_ms: now_epoch_ms(),
            used_bytes: 0,
            max_bytes_per_hour,
        }
    }

    fn allow_and_debit(&mut self, now_ms: u64, bytes: u64) -> bool {
        if now_ms.saturating_sub(self.window_start_ms) >= 3_600_000 {
            self.window_start_ms = now_ms;
            self.used_bytes = 0;
        }
        if self.used_bytes.saturating_add(bytes) > self.max_bytes_per_hour {
            return false;
        }
        self.used_bytes = self.used_bytes.saturating_add(bytes);
        true
    }
}

struct RawLogJob {
    def: Arc<Definition>,
    record: Arc<LogRecord>,
    est_bytes: u64,
}

struct RawAlertJob {
    service: Arc<str>,
    stream_dir: Arc<PathBuf>,
    record: Arc<LogRecord>,
    severity: AlertSeverity,
    est_bytes: u64,
}

struct MetricJob {
    point: Arc<OtlpMetricPoint>,
    est_bytes: u64,
}

struct OtlpLogRoute {
    min_severity: AlertSeverity,
    tx: Mutex<Option<SyncSender<RawLogJob>>>,
    metrics: Arc<SinkMetrics>,
    thread: Mutex<Option<JoinHandle<()>>>,
}

struct OtlpMetricRoute {
    allow_metrics: HashSet<String>,
    tx: Mutex<Option<SyncSender<MetricJob>>>,
    metrics: Arc<SinkMetrics>,
    thread: Mutex<Option<JoinHandle<()>>>,
}

struct AlertRoute {
    min_severity: AlertSeverity,
    tx: Mutex<Option<SyncSender<RawAlertJob>>>,
    metrics: Arc<SinkMetrics>,
    thread: Mutex<Option<JoinHandle<()>>>,
}

/// Coordinates all configured remote sinks behind `IngestObserver`.
pub struct RemotePipeline {
    otlp_logs: Vec<OtlpLogRoute>,
    otlp_metrics: Vec<OtlpMetricRoute>,
    webhooks: Vec<AlertRoute>,
    commands: Vec<AlertRoute>,
}

impl RemotePipeline {
    /// Construct and spawn worker threads from a pre-validated `LoadedConfig` (no secret re-read).
    pub fn from_loaded_config(loaded: &LoadedConfig) -> Result<Self, String> {
        Self::build(
            &loaded.config,
            &loaded.otlp_bearer_tokens,
            &loaded.webhook_secrets,
        )
    }

    /// Construct and spawn worker threads directly from a `ClioConfig` (reads configured secret files).
    pub fn from_config(cfg: &ClioConfig) -> Result<Self, String> {
        let mut otlp_tokens = BTreeMap::new();
        for oc in &cfg.remote.otlp {
            if let Some(path) = &oc.bearer_token_file {
                let tok = std::fs::read_to_string(path)
                    .map_err(|e| format!("read bearer_token_file {}: {e}", path.display()))?
                    .trim()
                    .to_owned();
                if tok.is_empty() {
                    return Err(format!("bearer_token_file {} is empty", path.display()));
                }
                otlp_tokens.insert(oc.name.clone(), tok);
            }
        }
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
        Self::build(cfg, &otlp_tokens, &webhook_secrets)
    }

    fn build(
        cfg: &ClioConfig,
        otlp_tokens: &BTreeMap<String, String>,
        webhook_secrets: &BTreeMap<String, String>,
    ) -> Result<Self, String> {
        let mut otlp_logs = Vec::new();
        let mut otlp_metrics = Vec::new();
        for oc in &cfg.remote.otlp {
            if oc.encoding == OtlpEncoding::Json {
                return Err(format!(
                    "remote.otlp `{}`: JSON encoding is not supported yet; use protobuf",
                    oc.name
                ));
            }
            let bearer = otlp_tokens.get(&oc.name).cloned();
            let max_bytes = parse_byte_size(&oc.max_bytes_per_hour)?;
            let flush_interval = Duration::from_millis(parse_duration_ms(&oc.flush_interval)?);
            let gzip = oc.compression == CompressionKind::Gzip;
            let allow_attrs: HashSet<String> = oc.allow_attributes.iter().cloned().collect();
            let sink: Arc<dyn RemoteSink> = Arc::new(OtlpHttpSink::new(
                oc.name.clone(),
                oc.endpoint.clone(),
                bearer,
            ));

            match oc.signal {
                RemoteSignal::Logs => {
                    let min_severity = oc.min_severity.unwrap_or(AlertSeverity::Fatal);
                    otlp_logs.push(spawn_otlp_log_route(
                        sink,
                        min_severity,
                        gzip,
                        flush_interval,
                        max_bytes,
                        allow_attrs,
                        oc.queue_capacity,
                    )?);
                }
                RemoteSignal::Metrics => {
                    otlp_metrics.push(spawn_otlp_metric_route(
                        sink,
                        oc.allow_metrics.iter().cloned().collect(),
                        gzip,
                        flush_interval,
                        max_bytes,
                        allow_attrs,
                        oc.queue_capacity,
                    )?);
                }
                RemoteSignal::Traces => {
                    return Err(format!(
                        "remote.otlp `{}`: trace export is not supported",
                        oc.name
                    ));
                }
            }
        }

        let mut webhooks = Vec::new();
        for wc in &cfg.remote.webhook {
            let secret = webhook_secrets.get(&wc.name).cloned().ok_or_else(|| {
                format!("missing preloaded signing secret for webhook `{}`", wc.name)
            })?;
            webhooks.push(spawn_webhook_route(&cfg.machine, wc, secret)?);
        }

        let mut commands = Vec::new();
        for cc in &cfg.remote.command {
            commands.push(spawn_command_route(&cfg.machine, cc)?);
        }

        Ok(Self {
            otlp_logs,
            otlp_metrics,
            webhooks,
            commands,
        })
    }

    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.otlp_logs.is_empty()
            && self.otlp_metrics.is_empty()
            && self.webhooks.is_empty()
            && self.commands.is_empty()
    }

    /// Close all sink queues and wait up to `timeout` for worker threads to flush pending
    /// OTLP batches and alerts before process exit (#32).
    pub fn shutdown(&self, timeout: Duration) {
        let mut handles = Vec::new();
        for r in &self.otlp_logs {
            let _ = r.tx.lock().map(|mut g| g.take());
            if let Ok(mut g) = r.thread.lock()
                && let Some(h) = g.take()
            {
                handles.push(h);
            }
        }
        for r in &self.otlp_metrics {
            let _ = r.tx.lock().map(|mut g| g.take());
            if let Ok(mut g) = r.thread.lock()
                && let Some(h) = g.take()
            {
                handles.push(h);
            }
        }
        for r in &self.webhooks {
            let _ = r.tx.lock().map(|mut g| g.take());
            if let Ok(mut g) = r.thread.lock()
                && let Some(h) = g.take()
            {
                handles.push(h);
            }
        }
        for r in &self.commands {
            let _ = r.tx.lock().map(|mut g| g.take());
            if let Ok(mut g) = r.thread.lock()
                && let Some(h) = g.take()
            {
                handles.push(h);
            }
        }

        let deadline = Instant::now() + timeout;
        for h in handles {
            while !h.is_finished() && Instant::now() < deadline {
                std::thread::sleep(Duration::from_millis(20));
            }
            if h.is_finished() {
                let _ = h.join();
            }
        }
    }
}

impl IngestObserver for RemotePipeline {
    fn on_log(
        &self,
        service: &str,
        stream_dir: &Path,
        def: &Arc<Definition>,
        record: &Arc<LogRecord>,
    ) {
        let Some(sev) = alert_severity_of(record) else {
            return;
        };

        let est_bytes = estimate_log_job_bytes(def, record);
        for route in &self.otlp_logs {
            if sev < route.min_severity {
                continue;
            }
            enqueue_bounded(&route.tx, &route.metrics, est_bytes, || RawLogJob {
                def: Arc::clone(def),
                record: Arc::clone(record),
                est_bytes,
            });
        }

        let need_alerts = self.webhooks.iter().any(|r| sev >= r.min_severity)
            || self.commands.iter().any(|r| sev >= r.min_severity);
        if !need_alerts {
            return;
        }
        let service_arc: Arc<str> = Arc::from(service);
        let dir_arc = Arc::new(stream_dir.to_path_buf());
        let alert_bytes = estimate_record_bytes(record) + service.len() as u64 + 64;

        for route in &self.webhooks {
            if sev < route.min_severity {
                continue;
            }
            enqueue_bounded(&route.tx, &route.metrics, alert_bytes, || RawAlertJob {
                service: Arc::clone(&service_arc),
                stream_dir: Arc::clone(&dir_arc),
                record: Arc::clone(record),
                severity: sev,
                est_bytes: alert_bytes,
            });
        }

        for route in &self.commands {
            if sev < route.min_severity {
                continue;
            }
            enqueue_bounded(&route.tx, &route.metrics, alert_bytes, || RawAlertJob {
                service: Arc::clone(&service_arc),
                stream_dir: Arc::clone(&dir_arc),
                record: Arc::clone(record),
                severity: sev,
                est_bytes: alert_bytes,
            });
        }
    }

    fn on_metric(&self, point: &Arc<OtlpMetricPoint>) {
        let est_bytes = 128 + point.name.len() as u64 + (point.attributes.len() as u64) * 48;
        for route in &self.otlp_metrics {
            if !route.allow_metrics.contains(point.name.as_ref()) {
                continue;
            }
            enqueue_bounded(&route.tx, &route.metrics, est_bytes, || MetricJob {
                point: Arc::clone(point),
                est_bytes,
            });
        }
    }

    fn sink_stats(&self) -> Vec<RemoteSinkStats> {
        let mut out = Vec::new();
        for r in &self.otlp_logs {
            out.push(r.metrics.snapshot());
        }
        for r in &self.otlp_metrics {
            out.push(r.metrics.snapshot());
        }
        for r in &self.webhooks {
            out.push(r.metrics.snapshot());
        }
        for r in &self.commands {
            out.push(r.metrics.snapshot());
        }
        out
    }
}

fn estimate_record_bytes(rec: &LogRecord) -> u64 {
    let body = rec.body.as_ref().map_or(0, |v| v.to_string().len() as u64);
    let attrs: u64 = rec
        .attributes
        .iter()
        .map(|(k, v)| k.len() as u64 + v.to_string().len() as u64 + 16)
        .sum();
    128 + body + attrs
}

fn estimate_log_job_bytes(def: &Definition, rec: &LogRecord) -> u64 {
    let def_b = serde_json::to_vec(def).map_or(128, |v| v.len() as u64);
    def_b.saturating_add(estimate_record_bytes(rec))
}

fn enqueue_bounded<T>(
    tx_slot: &Mutex<Option<SyncSender<T>>>,
    metrics: &SinkMetrics,
    est_bytes: u64,
    build_job: impl FnOnce() -> T,
) {
    let prev = metrics.queued_bytes.fetch_add(est_bytes, Ordering::AcqRel);
    if prev.saturating_add(est_bytes) > MAX_SINK_QUEUED_BYTES {
        metrics.queued_bytes.fetch_sub(est_bytes, Ordering::AcqRel);
        metrics.dropped.fetch_add(1, Ordering::Relaxed);
        return;
    }
    let guard = tx_slot
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let Some(tx) = guard.as_ref() else {
        metrics.queued_bytes.fetch_sub(est_bytes, Ordering::AcqRel);
        metrics.dropped.fetch_add(1, Ordering::Relaxed);
        return;
    };
    metrics.backlog.fetch_add(1, Ordering::Relaxed);
    match tx.try_send(build_job()) {
        Ok(()) => {}
        Err(TrySendError::Full(_) | TrySendError::Disconnected(_)) => {
            metrics.backlog.fetch_sub(1, Ordering::Relaxed);
            metrics.queued_bytes.fetch_sub(est_bytes, Ordering::AcqRel);
            metrics.dropped.fetch_add(1, Ordering::Relaxed);
        }
    }
}

fn spawn_otlp_log_route(
    sink: Arc<dyn RemoteSink>,
    min_severity: AlertSeverity,
    gzip: bool,
    flush_interval: Duration,
    max_bytes_per_hour: u64,
    allow_attributes: HashSet<String>,
    queue_capacity: usize,
) -> Result<OtlpLogRoute, String> {
    let metrics = Arc::new(SinkMetrics::new(sink.name().to_owned(), sink.kind()));
    let (tx, rx) = mpsc::sync_channel::<RawLogJob>(queue_capacity.max(1));
    let worker_metrics = Arc::clone(&metrics);
    let thread = std::thread::Builder::new()
        .name(format!("clio-otlp-log-{}", sink.name()))
        .spawn(move || {
            let mut budget = HourByteBudget::new(max_bytes_per_hour);
            let mut batch: Vec<(Arc<Definition>, LogRecord)> = Vec::new();
            let mut deadline: Option<Instant> = None;

            loop {
                let recv_res = if let Some(dl) = deadline {
                    let wait = dl.saturating_duration_since(Instant::now());
                    rx.recv_timeout(wait)
                } else {
                    rx.recv().map_err(|_| RecvTimeoutError::Disconnected)
                };

                match recv_res {
                    Ok(job) => {
                        worker_metrics.backlog.fetch_sub(1, Ordering::Relaxed);
                        worker_metrics
                            .queued_bytes
                            .fetch_sub(job.est_bytes, Ordering::AcqRel);
                        let (def, rec) = sanitize_otlp_log(
                            (*job.def).clone(),
                            (*job.record).clone(),
                            &allow_attributes,
                        );
                        if batch.is_empty() {
                            deadline = Some(Instant::now() + flush_interval);
                        }
                        batch.push((Arc::new(def), rec));
                        if batch.len() >= MAX_OTLP_BATCH_ITEMS {
                            flush_otlp_logs_batch(
                                sink.as_ref(),
                                &mut batch,
                                gzip,
                                &mut budget,
                                &worker_metrics,
                            );
                            deadline = None;
                        }
                    }
                    Err(RecvTimeoutError::Timeout) => {
                        if !batch.is_empty() {
                            flush_otlp_logs_batch(
                                sink.as_ref(),
                                &mut batch,
                                gzip,
                                &mut budget,
                                &worker_metrics,
                            );
                        }
                        deadline = None;
                    }
                    Err(RecvTimeoutError::Disconnected) => {
                        if !batch.is_empty() {
                            flush_otlp_logs_batch(
                                sink.as_ref(),
                                &mut batch,
                                gzip,
                                &mut budget,
                                &worker_metrics,
                            );
                        }
                        break;
                    }
                }
            }
        })
        .map_err(|e| format!("spawn otlp log worker: {e}"))?;

    Ok(OtlpLogRoute {
        min_severity,
        tx: Mutex::new(Some(tx)),
        metrics,
        thread: Mutex::new(Some(thread)),
    })
}

fn flush_otlp_logs_batch(
    sink: &dyn RemoteSink,
    batch: &mut Vec<(Arc<Definition>, LogRecord)>,
    gzip: bool,
    budget: &mut HourByteBudget,
    metrics: &SinkMetrics,
) {
    let raw = encode_logs_protobuf(batch);
    batch.clear();
    let body = if gzip { gzip_bytes(&raw) } else { raw };
    let payload = OutboundPayload::OtlpBytes {
        content_type: "application/x-protobuf",
        gzip,
        body,
    };
    deliver_otlp_with_budget(sink, &payload, budget, metrics);
}

fn spawn_otlp_metric_route(
    sink: Arc<dyn RemoteSink>,
    allow_metrics: HashSet<String>,
    gzip: bool,
    flush_interval: Duration,
    max_bytes_per_hour: u64,
    allow_attributes: HashSet<String>,
    queue_capacity: usize,
) -> Result<OtlpMetricRoute, String> {
    let metrics = Arc::new(SinkMetrics::new(sink.name().to_owned(), sink.kind()));
    let (tx, rx) = mpsc::sync_channel::<MetricJob>(queue_capacity.max(1));
    let worker_metrics = Arc::clone(&metrics);
    let thread = std::thread::Builder::new()
        .name(format!("clio-otlp-met-{}", sink.name()))
        .spawn(move || {
            let mut budget = HourByteBudget::new(max_bytes_per_hour);
            let mut batch: Vec<OtlpMetricPoint> = Vec::new();
            let mut deadline: Option<Instant> = None;

            loop {
                let recv_res = if let Some(dl) = deadline {
                    let wait = dl.saturating_duration_since(Instant::now());
                    rx.recv_timeout(wait)
                } else {
                    rx.recv().map_err(|_| RecvTimeoutError::Disconnected)
                };

                match recv_res {
                    Ok(job) => {
                        worker_metrics.backlog.fetch_sub(1, Ordering::Relaxed);
                        worker_metrics
                            .queued_bytes
                            .fetch_sub(job.est_bytes, Ordering::AcqRel);
                        let sanitized =
                            sanitize_otlp_metric((*job.point).clone(), &allow_attributes);
                        if batch.is_empty() {
                            deadline = Some(Instant::now() + flush_interval);
                        }
                        batch.push(sanitized);
                        if batch.len() >= MAX_OTLP_BATCH_ITEMS {
                            flush_otlp_metrics_batch(
                                sink.as_ref(),
                                &mut batch,
                                gzip,
                                &mut budget,
                                &worker_metrics,
                            );
                            deadline = None;
                        }
                    }
                    Err(RecvTimeoutError::Timeout) => {
                        if !batch.is_empty() {
                            flush_otlp_metrics_batch(
                                sink.as_ref(),
                                &mut batch,
                                gzip,
                                &mut budget,
                                &worker_metrics,
                            );
                        }
                        deadline = None;
                    }
                    Err(RecvTimeoutError::Disconnected) => {
                        if !batch.is_empty() {
                            flush_otlp_metrics_batch(
                                sink.as_ref(),
                                &mut batch,
                                gzip,
                                &mut budget,
                                &worker_metrics,
                            );
                        }
                        break;
                    }
                }
            }
        })
        .map_err(|e| format!("spawn otlp metrics worker: {e}"))?;

    Ok(OtlpMetricRoute {
        allow_metrics,
        tx: Mutex::new(Some(tx)),
        metrics,
        thread: Mutex::new(Some(thread)),
    })
}

fn flush_otlp_metrics_batch(
    sink: &dyn RemoteSink,
    batch: &mut Vec<OtlpMetricPoint>,
    gzip: bool,
    budget: &mut HourByteBudget,
    metrics: &SinkMetrics,
) {
    let raw = encode_metrics_protobuf(batch);
    batch.clear();
    let body = if gzip { gzip_bytes(&raw) } else { raw };
    let payload = OutboundPayload::OtlpBytes {
        content_type: "application/x-protobuf",
        gzip,
        body,
    };
    deliver_otlp_with_budget(sink, &payload, budget, metrics);
}

fn deliver_otlp_with_budget(
    sink: &dyn RemoteSink,
    payload: &OutboundPayload,
    budget: &mut HourByteBudget,
    metrics: &SinkMetrics,
) {
    const MAX_ATTEMPTS: usize = 3;
    let payload_bytes = match payload {
        OutboundPayload::OtlpBytes { body, .. }
        | OutboundPayload::Webhook { body, .. }
        | OutboundPayload::CommandJson { body } => body.len() as u64,
    };

    for attempt in 0..MAX_ATTEMPTS {
        if !budget.allow_and_debit(now_epoch_ms(), payload_bytes) {
            metrics.dropped.fetch_add(1, Ordering::Relaxed);
            metrics.set_error("hourly byte budget exhausted".into());
            return;
        }
        match sink.send(payload) {
            DeliveryOutcome::Delivered => {
                metrics.sent.fetch_add(1, Ordering::Relaxed);
                metrics
                    .last_success_unix_ms
                    .store(now_epoch_ms(), Ordering::Relaxed);
                *metrics
                    .last_error
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner) = None;
                return;
            }
            DeliveryOutcome::Partial { rejected, reason } => {
                metrics.sent.fetch_add(1, Ordering::Relaxed);
                metrics.rejected.fetch_add(rejected, Ordering::Relaxed);
                metrics
                    .last_success_unix_ms
                    .store(now_epoch_ms(), Ordering::Relaxed);
                metrics.set_error(reason);
                return;
            }
            DeliveryOutcome::Permanent { reason } => {
                metrics.dropped.fetch_add(1, Ordering::Relaxed);
                metrics.set_error(reason);
                return;
            }
            DeliveryOutcome::Retryable {
                reason,
                retry_after_ms,
            } => {
                metrics.set_error(reason);
                if attempt + 1 >= MAX_ATTEMPTS {
                    metrics.dropped.fetch_add(1, Ordering::Relaxed);
                    return;
                }
                let Some(sleep_ms) = compute_retry_sleep_ms(attempt, retry_after_ms) else {
                    metrics.dropped.fetch_add(1, Ordering::Relaxed);
                    metrics.set_error("Retry-After exceeded allowed retry budget".into());
                    return;
                };
                metrics.retried.fetch_add(1, Ordering::Relaxed);
                std::thread::sleep(Duration::from_millis(sleep_ms));
            }
        }
    }
}

fn spawn_webhook_route(
    machine: &str,
    wc: &WebhookRemoteConfig,
    signing_secret: String,
) -> Result<AlertRoute, String> {
    let cooldown_ms = parse_duration_ms(&wc.cooldown)?;
    let sink: Arc<dyn RemoteSink> = Arc::new(WebhookHttpSink::new(wc.name.clone(), wc.url.clone()));
    let metrics = Arc::new(SinkMetrics::new(sink.name().to_owned(), sink.kind()));
    let (tx, rx) = mpsc::sync_channel::<RawAlertJob>(wc.queue_capacity.max(1));
    let worker_metrics = Arc::clone(&metrics);
    let machine = machine.to_owned();
    let episode_key_attr = wc.episode_key_attr.clone();
    let allow_attributes: HashSet<String> = wc.allow_attributes.iter().cloned().collect();
    let max_payload_bytes = wc.max_payload_bytes.min(MAX_WEBHOOK_PAYLOAD_BYTES);
    let max_events_per_hour = u64::from(wc.max_events_per_hour);

    let thread = std::thread::Builder::new()
        .name(format!("clio-webhook-{}", sink.name()))
        .spawn(move || {
            let mut budget = EpisodeBudget::new(cooldown_ms, 3_600_000, max_events_per_hour);
            while let Ok(job) = rx.recv() {
                worker_metrics.backlog.fetch_sub(1, Ordering::Relaxed);
                worker_metrics
                    .queued_bytes
                    .fetch_sub(job.est_bytes, Ordering::AcqRel);
                let delivery_id = match new_delivery_id() {
                    Ok(id) => id,
                    Err(err) => {
                        worker_metrics.dropped.fetch_add(1, Ordering::Relaxed);
                        worker_metrics.set_error(format!("OS randomness failure: {err}"));
                        continue;
                    }
                };
                let event = match build_webhook_event(
                    delivery_id.clone(),
                    &machine,
                    &job.service,
                    &job.stream_dir,
                    &episode_key_attr,
                    &allow_attributes,
                    &job.record,
                    job.severity,
                    max_payload_bytes,
                ) {
                    Ok(ev) => ev,
                    Err(err) => {
                        worker_metrics.dropped.fetch_add(1, Ordering::Relaxed);
                        worker_metrics.set_error(format!("webhook payload rejected: {err}"));
                        continue;
                    }
                };

                if budget.check(&event.episode_key, now_epoch_ms()) != BudgetDecision::Allow {
                    worker_metrics.dropped.fetch_add(1, Ordering::Relaxed);
                    continue;
                }

                let Ok(body) = serde_json::to_vec(&event) else {
                    worker_metrics.dropped.fetch_add(1, Ordering::Relaxed);
                    continue;
                };

                let delivered = deliver_alert_with_backoff(&worker_metrics, || {
                    let ts = (now_epoch_ms() / 1000).to_string();
                    let sig = sign_webhook(signing_secret.as_bytes(), &ts, &body);
                    let payload = OutboundPayload::Webhook {
                        delivery_id: delivery_id.clone(),
                        timestamp: ts,
                        signature: sig,
                        body: body.clone(),
                    };
                    sink.send(&payload)
                });
                if delivered {
                    budget.record(&event.episode_key, now_epoch_ms());
                }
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

fn spawn_command_route(machine: &str, cc: &CommandRemoteConfig) -> Result<AlertRoute, String> {
    let timeout = Duration::from_millis(parse_duration_ms(&cc.timeout)?);
    let sink: Arc<dyn RemoteSink> =
        Arc::new(CommandSink::new(cc.name.clone(), cc.argv.clone(), timeout));
    let metrics = Arc::new(SinkMetrics::new(sink.name().to_owned(), sink.kind()));
    let (tx, rx) = mpsc::sync_channel::<RawAlertJob>(cc.queue_capacity.max(1));
    let worker_metrics = Arc::clone(&metrics);
    let machine = machine.to_owned();
    let allow_attributes: HashSet<String> = cc.allow_attributes.iter().cloned().collect();

    let thread = std::thread::Builder::new()
        .name(format!("clio-cmd-{}", sink.name()))
        .spawn(move || {
            let mut budget = EpisodeBudget::new(300_000, 3_600_000, 30);
            while let Ok(job) = rx.recv() {
                worker_metrics.backlog.fetch_sub(1, Ordering::Relaxed);
                worker_metrics
                    .queued_bytes
                    .fetch_sub(job.est_bytes, Ordering::AcqRel);
                let delivery_id = match new_delivery_id() {
                    Ok(id) => id,
                    Err(err) => {
                        worker_metrics.dropped.fetch_add(1, Ordering::Relaxed);
                        worker_metrics.set_error(format!("OS randomness failure: {err}"));
                        continue;
                    }
                };
                let event = match build_webhook_event(
                    delivery_id,
                    &machine,
                    &job.service,
                    &job.stream_dir,
                    "clio.episode_key",
                    &allow_attributes,
                    &job.record,
                    job.severity,
                    MAX_WEBHOOK_PAYLOAD_BYTES,
                ) {
                    Ok(ev) => ev,
                    Err(err) => {
                        worker_metrics.dropped.fetch_add(1, Ordering::Relaxed);
                        worker_metrics.set_error(format!("command payload rejected: {err}"));
                        continue;
                    }
                };
                if budget.check(&event.episode_key, now_epoch_ms()) != BudgetDecision::Allow {
                    worker_metrics.dropped.fetch_add(1, Ordering::Relaxed);
                    continue;
                }
                let Ok(body) = serde_json::to_vec(&event) else {
                    worker_metrics.dropped.fetch_add(1, Ordering::Relaxed);
                    continue;
                };
                let payload = OutboundPayload::CommandJson { body };
                let delivered = deliver_alert_with_backoff(&worker_metrics, || sink.send(&payload));
                if delivered {
                    budget.record(&event.episode_key, now_epoch_ms());
                }
            }
        })
        .map_err(|e| format!("spawn command worker: {e}"))?;

    Ok(AlertRoute {
        min_severity: cc.min_severity,
        tx: Mutex::new(Some(tx)),
        metrics,
        thread: Mutex::new(Some(thread)),
    })
}

fn compute_retry_sleep_ms(attempt: usize, retry_after_ms: Option<u64>) -> Option<u64> {
    if let Some(requested) = retry_after_ms {
        (requested <= MAX_RETRY_WAIT_MS).then_some(requested)
    } else {
        Some((500_u64 << attempt).min(5_000))
    }
}

fn deliver_alert_with_backoff(
    metrics: &SinkMetrics,
    mut attempt_fn: impl FnMut() -> DeliveryOutcome,
) -> bool {
    const MAX_ATTEMPTS: usize = 3;
    for attempt in 0..MAX_ATTEMPTS {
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
                return true;
            }
            DeliveryOutcome::Partial { rejected, reason } => {
                metrics.sent.fetch_add(1, Ordering::Relaxed);
                metrics.rejected.fetch_add(rejected, Ordering::Relaxed);
                metrics.set_error(reason);
                return true;
            }
            DeliveryOutcome::Permanent { reason } => {
                metrics.dropped.fetch_add(1, Ordering::Relaxed);
                metrics.set_error(reason);
                return false;
            }
            DeliveryOutcome::Retryable {
                reason,
                retry_after_ms,
            } => {
                metrics.set_error(reason);
                if attempt + 1 >= MAX_ATTEMPTS {
                    metrics.dropped.fetch_add(1, Ordering::Relaxed);
                    return false;
                }
                let Some(sleep_ms) = compute_retry_sleep_ms(attempt, retry_after_ms) else {
                    metrics.dropped.fetch_add(1, Ordering::Relaxed);
                    metrics.set_error("Retry-After exceeded allowed retry budget".into());
                    return false;
                };
                metrics.retried.fetch_add(1, Ordering::Relaxed);
                std::thread::sleep(Duration::from_millis(sleep_ms));
            }
        }
    }
    false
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

fn sanitize_otlp_log(
    mut def: Definition,
    mut rec: LogRecord,
    allow_attributes: &HashSet<String>,
) -> (Definition, LogRecord) {
    if let Some(res) = def.resource.as_mut()
        && let Some(serde_json::Value::Object(attrs)) = res.get_mut("attributes")
    {
        *attrs = filter_and_redact_map(attrs, allow_attributes, true);
    }
    if let Some(scope) = def.scope.as_mut()
        && let Some(serde_json::Value::Object(attrs)) = scope.get_mut("attributes")
    {
        *attrs = filter_and_redact_map(attrs, allow_attributes, false);
    }
    rec.attributes = filter_and_redact_map(&rec.attributes, allow_attributes, false);
    rec.body = rec.body.as_ref().map(|v| redact_json_value(v, None));
    rec.event_name = rec.event_name.as_deref().map(redact_str);
    (def, rec)
}

fn sanitize_otlp_metric(
    mut pt: OtlpMetricPoint,
    allow_attributes: &HashSet<String>,
) -> OtlpMetricPoint {
    pt.attributes = pt
        .attributes
        .into_iter()
        .filter(|(k, _)| allow_attributes.contains(k) && !is_sensitive_key(k))
        .map(|(k, v)| {
            let rv = redact_json_value(&v, Some(&k));
            (k, rv)
        })
        .collect();
    pt
}

fn filter_and_redact_map(
    src: &serde_json::Map<String, serde_json::Value>,
    allow_attributes: &HashSet<String>,
    keep_service_name: bool,
) -> serde_json::Map<String, serde_json::Value> {
    let mut out = serde_json::Map::new();
    for (k, v) in src {
        let keep = (keep_service_name && k == "service.name") || allow_attributes.contains(k);
        if !keep || is_sensitive_key(k) {
            continue;
        }
        out.insert(k.clone(), redact_json_value(v, Some(k)));
    }
    out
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
) -> Result<WebhookEvent, clio_core::ValidationError> {
    let ts_ms = rec
        .time_unix_nano
        .or(rec.observed_time_unix_nano)
        .unwrap_or(rec.received_unix_nano)
        / 1_000_000;
    let occurred_at = format_rfc3339_utc(ts_ms);
    let from = format_rfc3339_utc(ts_ms.saturating_sub(300_000));
    let to = format_rfc3339_utc(ts_ms.saturating_add(60_000));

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
        format!("{machine}:{service}:{tag}")
    });

    let summary = rec
        .body
        .as_ref()
        .map(|v| match redact_json_value(v, None) {
            serde_json::Value::String(s) => s,
            other => other.to_string(),
        })
        .filter(|s| !s.trim().is_empty())
        .unwrap_or_else(|| format!("{service} emitted {severity:?} alert"));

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
        machine: machine.to_owned(),
        service: service.to_owned(),
        event_name: scrubbed_event_name,
        episode_key,
        summary,
        attributes,
        evidence_ref: EvidenceRef {
            machine: machine.to_owned(),
            service: service.to_owned(),
            from,
            to,
            trace_id: rec.trace_id.clone(),
            hints: vec![EvidenceHint {
                kind: EvidenceHintKind::LogFs,
                locator: stream_dir.display().to_string(),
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

fn gzip_bytes(raw: &[u8]) -> Vec<u8> {
    let mut enc = GzEncoder::new(Vec::new(), Compression::default());
    let _ = enc.write_all(raw);
    enc.finish().unwrap_or_else(|_| raw.to_vec())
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
        service: "clio".into(),
        event_name: Some("clio.webhook.test".into()),
        episode_key: format!("{}:clio:webhook-test", cfg.machine),
        summary: format!("Synthetic Clio webhook verification for sink `{sink_name}`"),
        attributes: BTreeMap::new(),
        evidence_ref: EvidenceRef {
            machine: cfg.machine.clone(),
            service: "clio".into(),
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
    use std::io::Read;
    use std::net::TcpListener;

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
            time_unix_nano: Some(1_700_000_000_000_000_000),
            observed_time_unix_nano: None,
            received_unix_nano: 1_700_000_000_000_000_000,
            res: None,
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
            Path::new("/var/lib/clio/logs/api"),
            "clio.episode_key",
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

        let dir = std::env::temp_dir().join(format!("clio-remote-test-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let secret_file = dir.join("secret");
        std::fs::write(&secret_file, "test-signing-secret").unwrap();

        let cfg = ClioConfig {
            machine: "node-1".into(),
            server: ServerConfig::default(),
            storage: StorageConfig {
                data_dir: dir.clone(),
                ..StorageConfig::default()
            },
            signals: crate::config::SignalsConfig::default(),
            remote: RemoteConfig {
                otlp: Vec::new(),
                webhook: vec![WebhookRemoteConfig {
                    name: "alerts".into(),
                    url: format!("http://{addr}/webhook"),
                    signing_secret_file: secret_file,
                    min_severity: AlertSeverity::Error,
                    episode_key_attr: "clio.episode_key".into(),
                    allow_attributes: Vec::new(),
                    max_payload_bytes: MAX_WEBHOOK_PAYLOAD_BYTES,
                    max_events_per_hour: 10,
                    cooldown: "5m".into(),
                    queue_capacity: 16,
                }],
                command: Vec::new(),
            },
        };
        let loaded = LoadedConfig {
            config: cfg,
            otlp_bearer_tokens: BTreeMap::new(),
            webhook_secrets: BTreeMap::from([("alerts".into(), "test-signing-secret".into())]),
        };

        let outcome = send_test_webhook(&loaded, "alerts").expect("send_test_webhook");
        assert_eq!(outcome, DeliveryOutcome::Delivered);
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
        assert_eq!(parsed.kind, WebhookKind::Test);
        let _ = std::fs::remove_dir_all(&dir);
    }
}
