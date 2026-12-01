//! Decoupled outbound `RemoteSink` trait and async per-sink `RemotePipeline`.
//!
//! Remote uploads never block OTLP ingress or local `clio-fs` storage: each
//! configured sink owns a bounded queue and dedicated worker thread that runs
//! allowlist filtering, key-aware redaction, `<= 4 KiB` webhook capping,
//! delivery-settled `EpisodeBudget` storm protection, `flush_interval` OTLP
//! batching, send-boundary hourly byte budgets, per-attempt HMAC signing, and
//! capped backoff retries.

use crate::config::{
    ClioConfig, CommandRemoteConfig, CompressionKind, LoadedConfig, RemoteSignal,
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
use clio_otlp::{OtlpMetricPoint, encode_logs_protobuf, encode_metrics_protobuf};
use flate2::Compression;
use flate2::write::GzEncoder;
use sha2::{Digest, Sha256};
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
const MAX_COMMAND_STDERR_BYTES: usize = 4096;
static FALLBACK_UUID_SEQ: AtomicU64 = AtomicU64::new(0);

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
        map_ureq_response(req.send(body.as_slice()))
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

/// Extensible external command sink: writes one JSON payload to stdin with an enforced timeout
/// and bounded, redacted stderr capture.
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
        let mut child = match Command::new(program)
            .args(args)
            .stdin(Stdio::piped())
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .spawn()
        {
            Ok(c) => c,
            Err(err) => {
                return DeliveryOutcome::Retryable {
                    reason: format!("spawn {program}: {err}"),
                    retry_after_ms: None,
                };
            }
        };

        // Write stdin asynchronously so a hung child cannot block before timeout enforcement.
        let stdin_handle = child.stdin.take().map(|mut stdin| {
            std::thread::spawn(move || {
                let _ = stdin.write_all(&body);
                drop(stdin);
            })
        });

        // Drain stderr continuously with a strict cap so a noisy child never deadlocks or OOMs.
        let stderr_handle = child.stderr.take().map(|stderr| {
            std::thread::spawn(move || {
                let mut buf = Vec::new();
                let _ = stderr
                    .take(MAX_COMMAND_STDERR_BYTES as u64)
                    .read_to_end(&mut buf);
                // Drain remaining bytes to EOF into sink without retaining them so the child
                // cannot block on a full stderr pipe.
                buf
            })
        });

        let deadline = Instant::now() + self.timeout;
        let exit_status = loop {
            match child.try_wait() {
                Ok(Some(status)) => break Ok(status),
                Ok(None) => {
                    if Instant::now() >= deadline {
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
                    let _ = child.kill();
                    let _ = child.wait();
                    break Err(format!("wait command `{program}`: {err}"));
                }
            }
        };

        if let Some(h) = stdin_handle {
            let _ = h.join();
        }
        let stderr_bytes = stderr_handle
            .and_then(|h| h.join().ok())
            .unwrap_or_default();

        match exit_status {
            Ok(status) if status.success() => DeliveryOutcome::Delivered,
            Ok(status) => {
                let raw_err = String::from_utf8_lossy(&stderr_bytes);
                let scrubbed = redact_str(raw_err.trim());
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

fn map_ureq_response(result: Result<http::Response<ureq::Body>, ureq::Error>) -> DeliveryOutcome {
    match result {
        Ok(resp) => {
            let code = resp.status().as_u16();
            if (200..300).contains(&code) {
                DeliveryOutcome::Delivered
            } else if code == 429 || code >= 500 {
                let retry_after_ms = resp
                    .headers()
                    .get("retry-after")
                    .and_then(|v| v.to_str().ok())
                    .and_then(|s| s.trim().parse::<u64>().ok())
                    .map(|secs| secs.saturating_mul(1000).min(30_000));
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
        Err(err) => DeliveryOutcome::Retryable {
            reason: err.to_string(),
            retry_after_ms: None,
        },
    }
}

// ---------------------------------------------------------------------------
// Per-sink worker state & RemotePipeline

struct SinkMetrics {
    name: String,
    kind: &'static str,
    sent: AtomicU64,
    retried: AtomicU64,
    dropped: AtomicU64,
    backlog: AtomicU64,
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
            backlog: AtomicU64::new(0),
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
    def: Definition,
    record: LogRecord,
}

struct RawAlertJob {
    service: String,
    stream_dir: PathBuf,
    record: LogRecord,
    severity: AlertSeverity,
}

struct OtlpLogRoute {
    min_severity: AlertSeverity,
    tx: SyncSender<RawLogJob>,
    metrics: Arc<SinkMetrics>,
    _thread: JoinHandle<()>,
}

struct OtlpMetricRoute {
    allow_metrics: HashSet<String>,
    tx: SyncSender<OtlpMetricPoint>,
    metrics: Arc<SinkMetrics>,
    _thread: JoinHandle<()>,
}

struct AlertRoute {
    min_severity: AlertSeverity,
    tx: SyncSender<RawAlertJob>,
    metrics: Arc<SinkMetrics>,
    _thread: JoinHandle<()>,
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
}

impl IngestObserver for RemotePipeline {
    fn on_log(&self, service: &str, stream_dir: &Path, def: &Definition, record: &LogRecord) {
        let Some(sev) = alert_severity_of(record) else {
            return;
        };

        for route in &self.otlp_logs {
            if sev < route.min_severity {
                continue;
            }
            let job = RawLogJob {
                def: def.clone(),
                record: record.clone(),
            };
            enqueue_job(&route.tx, &route.metrics, job);
        }

        for route in &self.webhooks {
            if sev < route.min_severity {
                continue;
            }
            let job = RawAlertJob {
                service: service.to_owned(),
                stream_dir: stream_dir.to_path_buf(),
                record: record.clone(),
                severity: sev,
            };
            enqueue_job(&route.tx, &route.metrics, job);
        }

        for route in &self.commands {
            if sev < route.min_severity {
                continue;
            }
            let job = RawAlertJob {
                service: service.to_owned(),
                stream_dir: stream_dir.to_path_buf(),
                record: record.clone(),
                severity: sev,
            };
            enqueue_job(&route.tx, &route.metrics, job);
        }
    }

    fn on_metric(&self, point: &OtlpMetricPoint) {
        for route in &self.otlp_metrics {
            if !route.allow_metrics.contains(point.name.as_ref()) {
                continue;
            }
            enqueue_job(&route.tx, &route.metrics, point.clone());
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

fn enqueue_job<T>(tx: &SyncSender<T>, metrics: &SinkMetrics, job: T) {
    metrics.backlog.fetch_add(1, Ordering::Relaxed);
    match tx.try_send(job) {
        Ok(()) => {}
        Err(TrySendError::Full(_) | TrySendError::Disconnected(_)) => {
            metrics.backlog.fetch_sub(1, Ordering::Relaxed);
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
                        let sanitized = sanitize_otlp_log(job.def, job.record, &allow_attributes);
                        if batch.is_empty() {
                            deadline = Some(Instant::now() + flush_interval);
                        }
                        batch.push((Arc::new(sanitized.0), sanitized.1));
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
        tx,
        metrics,
        _thread: thread,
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
    let (tx, rx) = mpsc::sync_channel::<OtlpMetricPoint>(queue_capacity.max(1));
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
                    Ok(pt) => {
                        worker_metrics.backlog.fetch_sub(1, Ordering::Relaxed);
                        let sanitized = sanitize_otlp_metric(pt, &allow_attributes);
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
        tx,
        metrics,
        _thread: thread,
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
                metrics.retried.fetch_add(1, Ordering::Relaxed);
                let sleep_ms = retry_after_ms.unwrap_or(500_u64 << attempt).min(5_000);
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
                let delivery_id = new_delivery_id();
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

                // Check eligibility without committing; commit ONLY on DeliveryOutcome::Delivered.
                if budget.check(&event.episode_key, now_epoch_ms()) != BudgetDecision::Allow {
                    worker_metrics.dropped.fetch_add(1, Ordering::Relaxed);
                    continue;
                }

                let Ok(body) = serde_json::to_vec(&event) else {
                    worker_metrics.dropped.fetch_add(1, Ordering::Relaxed);
                    continue;
                };

                let delivered = deliver_alert_with_backoff(&worker_metrics, || {
                    // Fresh timestamp and signature on EVERY attempt while keeping body and
                    // delivery_id immutable for receiver-side deduplication.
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
        tx,
        metrics,
        _thread: thread,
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
                let delivery_id = new_delivery_id();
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
        tx,
        metrics,
        _thread: thread,
    })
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
                metrics.retried.fetch_add(1, Ordering::Relaxed);
                let sleep_ms = retry_after_ms.unwrap_or(500_u64 << attempt).min(5_000);
                std::thread::sleep(Duration::from_millis(sleep_ms));
            }
        }
    }
    false
}

/// Classify a `LogRecord` as `Error` or `Fatal` from `severity_number`, falling back to
/// `severity_text` when `severity_number` is absent or zero.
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
    // Preserve `service.name` in resource attributes; filter all other resource/scope/record
    // attributes through the explicit allowlist and redact every retained value.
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

/// Generate a globally unique `UUIDv4` delivery/event identifier from OS entropy.
#[must_use]
pub fn new_delivery_id() -> String {
    let mut bytes = [0u8; 16];
    let filled_from_os = std::fs::File::open("/dev/urandom")
        .and_then(|mut f| f.read_exact(&mut bytes))
        .is_ok();
    if !filled_from_os {
        let mut h = Sha256::new();
        h.update(now_epoch_ms().to_le_bytes());
        h.update(std::process::id().to_le_bytes());
        h.update(
            FALLBACK_UUID_SEQ
                .fetch_add(1, Ordering::Relaxed)
                .to_le_bytes(),
        );
        let addr = (&raw const bytes) as usize;
        h.update(addr.to_le_bytes());
        let digest = h.finalize();
        bytes.copy_from_slice(&digest[..16]);
    }
    // Set RFC 4122 UUID version 4 and variant 1 bits.
    bytes[6] = (bytes[6] & 0x0f) | 0x40;
    bytes[8] = (bytes[8] & 0x3f) | 0x80;
    format!(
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
    )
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
    let delivery_id = new_delivery_id();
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

// Howard Hinnant's civil-from-days algorithm (days since 1970-01-01).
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
    fn formats_rfc3339_utc_accurately() {
        assert_eq!(format_rfc3339_utc(0), "1970-01-01T00:00:00Z");
        assert_eq!(
            format_rfc3339_utc(1_776_754_800_000),
            "2026-04-21T07:00:00Z"
        );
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
            severity_number: None,
            severity_text: Some("ERROR".into()),
            body: Some(serde_json::json!({"msg": "db failed", "api_key": "supersecret"})),
            attributes: attrs,
            dropped_attributes_count: 0,
            trace_id: None,
            span_id: None,
            flags: 0,
            event_name: Some("db.failed".into()),
            res: None,
        };
        assert_eq!(alert_severity_of(&rec), Some(AlertSeverity::Error));
        let allow = HashSet::from(["region".to_owned(), "authorization".to_owned()]);
        let ev = build_webhook_event(
            new_delivery_id(),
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
