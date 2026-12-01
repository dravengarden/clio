//! Decoupled outbound `RemoteSink` trait and async per-sink `RemotePipeline`.
//!
//! Remote uploads never block OTLP ingress or local `clio-fs` storage: each
//! configured sink owns a bounded queue and worker thread that applies
//! allowlists, redaction, `<= 4 KiB` webhook capping, `EpisodeBudget` storm
//! protection, automatic `EvidenceRef` enrichment, and capped backoff retries.

use crate::config::{
    ClioConfig, CommandRemoteConfig, CompressionKind, OtlpEncoding, OtlpRemoteConfig, RemoteSignal,
    WebhookRemoteConfig, parse_byte_size, parse_duration_ms,
};
use crate::store_manager::{IngestObserver, RemoteSinkStats};
use crate::webhook::{HEADER_DELIVERY_ID, HEADER_SIGNATURE, HEADER_TIMESTAMP, sign_webhook};
use clio_core::{
    AlertSeverity, AlertState, BudgetDecision, Definition, EpisodeBudget, EvidenceHint,
    EvidenceHintKind, EvidenceRef, LogRecord, MAX_WEBHOOK_PAYLOAD_BYTES, ScalarAttr, WebhookEvent,
    WebhookKind,
};
use clio_fs::now_epoch_ms;
use clio_otlp::{OtlpMetricPoint, encode_logs_protobuf, encode_metrics_protobuf};
use flate2::Compression;
use flate2::write::GzEncoder;
use std::collections::{BTreeMap, HashSet};
use std::io::Write;
use std::path::Path;
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::mpsc::{self, SyncSender, TrySendError};
use std::sync::{Arc, Mutex};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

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

/// Standard OTLP/HTTP outbound sink (`application/x-protobuf` or `application/json`).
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

/// Signed JSON HTTP webhook sink implementing `webhooks.clioAlert` in `spec/openapi.yaml`.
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

/// Extensible external command sink: writes one JSON payload to stdin.
pub struct CommandSink {
    name: String,
    argv: Vec<String>,
}

impl CommandSink {
    #[must_use]
    pub fn new(name: String, argv: Vec<String>) -> Self {
        Self { name, argv }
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
            | OutboundPayload::OtlpBytes { body, .. } => body,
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
        if let Some(mut stdin) = child.stdin.take() {
            let _ = stdin.write_all(body);
        }
        match child.wait_with_output() {
            Ok(out) if out.status.success() => DeliveryOutcome::Delivered,
            Ok(out) => DeliveryOutcome::Retryable {
                reason: format!(
                    "command exited {}: {}",
                    out.status,
                    String::from_utf8_lossy(&out.stderr).trim()
                ),
                retry_after_ms: None,
            },
            Err(err) => DeliveryOutcome::Retryable {
                reason: format!("wait command: {err}"),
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

struct SinkWorkerHandle {
    tx: SyncSender<OutboundPayload>,
    metrics: Arc<SinkMetrics>,
    _thread: JoinHandle<()>,
}

impl SinkWorkerHandle {
    fn spawn(sink: Arc<dyn RemoteSink>, queue_capacity: usize) -> Self {
        let metrics = Arc::new(SinkMetrics::new(sink.name().to_owned(), sink.kind()));
        let (tx, rx) = mpsc::sync_channel::<OutboundPayload>(queue_capacity.max(1));
        let worker_metrics = Arc::clone(&metrics);
        let thread = std::thread::Builder::new()
            .name(format!("clio-sink-{}", sink.name()))
            .spawn(move || {
                while let Ok(payload) = rx.recv() {
                    worker_metrics.backlog.fetch_sub(1, Ordering::Relaxed);
                    deliver_with_backoff(sink.as_ref(), &payload, &worker_metrics);
                }
            })
            .expect("spawn remote sink worker");
        Self {
            tx,
            metrics,
            _thread: thread,
        }
    }

    fn try_enqueue(&self, payload: OutboundPayload) -> bool {
        self.metrics.backlog.fetch_add(1, Ordering::Relaxed);
        match self.tx.try_send(payload) {
            Ok(()) => true,
            Err(TrySendError::Full(_) | TrySendError::Disconnected(_)) => {
                self.metrics.backlog.fetch_sub(1, Ordering::Relaxed);
                self.metrics.dropped.fetch_add(1, Ordering::Relaxed);
                false
            }
        }
    }
}

fn deliver_with_backoff(sink: &dyn RemoteSink, payload: &OutboundPayload, metrics: &SinkMetrics) {
    const MAX_ATTEMPTS: usize = 3;
    let mut backoff_ms = 250_u64;
    for attempt in 0..MAX_ATTEMPTS {
        match sink.send(payload) {
            DeliveryOutcome::Delivered => {
                metrics.sent.fetch_add(1, Ordering::Relaxed);
                metrics
                    .last_success_unix_ms
                    .store(now_epoch_ms(), Ordering::Relaxed);
                if let Ok(mut guard) = metrics.last_error.lock() {
                    *guard = None;
                }
                return;
            }
            DeliveryOutcome::Permanent { reason } => {
                metrics.dropped.fetch_add(1, Ordering::Relaxed);
                if let Ok(mut guard) = metrics.last_error.lock() {
                    *guard = Some(reason);
                }
                return;
            }
            DeliveryOutcome::Retryable {
                reason,
                retry_after_ms,
            } => {
                if let Ok(mut guard) = metrics.last_error.lock() {
                    *guard = Some(reason);
                }
                if attempt + 1 >= MAX_ATTEMPTS {
                    metrics.dropped.fetch_add(1, Ordering::Relaxed);
                    return;
                }
                metrics.retried.fetch_add(1, Ordering::Relaxed);
                let sleep_ms = retry_after_ms.unwrap_or(backoff_ms).min(10_000);
                std::thread::sleep(Duration::from_millis(sleep_ms));
                backoff_ms = backoff_ms.saturating_mul(4);
            }
        }
    }
}

struct OtlpRoute {
    signal: RemoteSignal,
    encoding: OtlpEncoding,
    gzip: bool,
    allow_metrics: HashSet<String>,
    min_severity: Option<AlertSeverity>,
    max_bytes_per_hour: u64,
    window: Mutex<(u64, u64)>, // (window_start_ms, bytes_sent)
    worker: SinkWorkerHandle,
}

impl OtlpRoute {
    fn admit_bytes(&self, len: u64, now_ms: u64) -> bool {
        let mut guard = self
            .window
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if now_ms.saturating_sub(guard.0) >= 3_600_000 {
            *guard = (now_ms, 0);
        }
        if guard.1.saturating_add(len) > self.max_bytes_per_hour {
            return false;
        }
        guard.1 = guard.1.saturating_add(len);
        true
    }
}

struct WebhookRoute {
    min_severity: AlertSeverity,
    episode_key_attr: String,
    max_payload_bytes: usize,
    signing_secret: Vec<u8>,
    budget: Mutex<EpisodeBudget>,
    worker: SinkWorkerHandle,
}

struct CommandRoute {
    min_severity: AlertSeverity,
    budget: Mutex<EpisodeBudget>,
    worker: SinkWorkerHandle,
}

/// Manages all configured remote sinks and plugs into `StreamManager` as an `IngestObserver`.
pub struct RemotePipeline {
    machine: String,
    otlp_routes: Vec<OtlpRoute>,
    webhook_routes: Vec<WebhookRoute>,
    command_routes: Vec<CommandRoute>,
    seq: AtomicU64,
}

impl RemotePipeline {
    pub fn from_config(cfg: &ClioConfig) -> Result<Self, String> {
        let mut otlp_routes = Vec::new();
        for rc in &cfg.remote.otlp {
            otlp_routes.push(build_otlp_route(rc)?);
        }
        let mut webhook_routes = Vec::new();
        for wc in &cfg.remote.webhook {
            webhook_routes.push(build_webhook_route(wc)?);
        }
        let mut command_routes = Vec::new();
        for cc in &cfg.remote.command {
            command_routes.push(build_command_route(cc));
        }
        Ok(Self {
            machine: cfg.machine.clone(),
            otlp_routes,
            webhook_routes,
            command_routes,
            seq: AtomicU64::new(1),
        })
    }

    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.otlp_routes.is_empty()
            && self.webhook_routes.is_empty()
            && self.command_routes.is_empty()
    }

    fn next_delivery_id(&self, now_ms: u64) -> String {
        let n = self.seq.fetch_add(1, Ordering::Relaxed);
        format!("clio-{now_ms:013}-{}-{n:06}", std::process::id())
    }
}

fn build_otlp_route(rc: &OtlpRemoteConfig) -> Result<OtlpRoute, String> {
    let token = if let Some(path) = &rc.bearer_token_file {
        Some(
            std::fs::read_to_string(path)
                .map_err(|e| format!("read bearer_token_file {}: {e}", path.display()))?
                .trim()
                .to_owned(),
        )
    } else {
        None
    };
    let max_bytes = parse_byte_size(&rc.max_bytes_per_hour)?;
    let sink = Arc::new(OtlpHttpSink::new(
        rc.name.clone(),
        rc.endpoint.clone(),
        token,
    ));
    Ok(OtlpRoute {
        signal: rc.signal,
        encoding: rc.encoding,
        gzip: rc.compression == CompressionKind::Gzip,
        allow_metrics: rc.allow_metrics.iter().cloned().collect(),
        min_severity: rc.min_severity,
        max_bytes_per_hour: max_bytes,
        window: Mutex::new((now_epoch_ms(), 0)),
        worker: SinkWorkerHandle::spawn(sink, rc.queue_capacity),
    })
}

fn build_webhook_route(wc: &WebhookRemoteConfig) -> Result<WebhookRoute, String> {
    let secret = std::fs::read_to_string(&wc.signing_secret_file)
        .map_err(|e| {
            format!(
                "read signing_secret_file {}: {e}",
                wc.signing_secret_file.display()
            )
        })?
        .trim()
        .as_bytes()
        .to_vec();
    let cooldown_ms = parse_duration_ms(&wc.cooldown)?;
    let sink = Arc::new(WebhookHttpSink::new(wc.name.clone(), wc.url.clone()));
    Ok(WebhookRoute {
        min_severity: wc.min_severity,
        episode_key_attr: wc.episode_key_attr.clone(),
        max_payload_bytes: wc.max_payload_bytes.min(MAX_WEBHOOK_PAYLOAD_BYTES),
        signing_secret: secret,
        budget: Mutex::new(EpisodeBudget::new(
            cooldown_ms,
            3_600_000,
            u64::from(wc.max_events_per_hour),
        )),
        worker: SinkWorkerHandle::spawn(sink, wc.queue_capacity),
    })
}

fn build_command_route(cc: &CommandRemoteConfig) -> CommandRoute {
    let sink = Arc::new(CommandSink::new(cc.name.clone(), cc.argv.clone()));
    CommandRoute {
        min_severity: cc.min_severity,
        budget: Mutex::new(EpisodeBudget::new(300_000, 3_600_000, 30)),
        worker: SinkWorkerHandle::spawn(sink, cc.queue_capacity),
    }
}

fn alert_severity_of(rec: &LogRecord) -> Option<AlertSeverity> {
    match rec.severity_number.unwrap_or(0) {
        21..=24 => Some(AlertSeverity::Fatal),
        17..=20 => Some(AlertSeverity::Error),
        _ => None,
    }
}

#[allow(clippy::too_many_arguments)]
fn build_webhook_event(
    delivery_id: String,
    machine: &str,
    service: &str,
    stream_dir: &Path,
    episode_key_attr: &str,
    rec: &LogRecord,
    severity: AlertSeverity,
    max_bytes: usize,
) -> WebhookEvent {
    let ts_ms = rec
        .time_unix_nano
        .or(rec.observed_time_unix_nano)
        .unwrap_or(rec.received_unix_nano)
        / 1_000_000;
    let occurred_at = format_rfc3339_utc(ts_ms);
    let from = format_rfc3339_utc(ts_ms.saturating_sub(300_000));
    let to = format_rfc3339_utc(ts_ms.saturating_add(60_000));
    let episode_key = rec
        .attributes
        .get(episode_key_attr)
        .and_then(serde_json::Value::as_str)
        .filter(|s| !s.trim().is_empty())
        .map_or_else(
            || {
                let tag = rec.event_name.as_deref().unwrap_or(match severity {
                    AlertSeverity::Fatal => "fatal",
                    AlertSeverity::Error => "error",
                });
                format!("{machine}:{service}:{tag}")
            },
            ToOwned::to_owned,
        );
    let summary = rec
        .body
        .as_ref()
        .map(|v| match v {
            serde_json::Value::String(s) => s.clone(),
            other => other.to_string(),
        })
        .filter(|s| !s.trim().is_empty())
        .unwrap_or_else(|| format!("{service} emitted {severity:?} alert"));
    let mut attributes = BTreeMap::new();
    for (k, v) in &rec.attributes {
        if let Some(scalar) = value_to_scalar(v) {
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
        event_name: rec.event_name.clone(),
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

fn maybe_gzip(raw: Vec<u8>, gzip: bool) -> (Vec<u8>, bool) {
    if !gzip {
        return (raw, false);
    }
    let mut enc = GzEncoder::new(Vec::new(), Compression::default());
    if enc.write_all(&raw).is_ok()
        && let Ok(compressed) = enc.finish()
    {
        return (compressed, true);
    }
    (raw, false)
}

impl IngestObserver for RemotePipeline {
    fn on_log(&self, service: &str, stream_dir: &Path, def: &Definition, record: &LogRecord) {
        let Some(sev) = alert_severity_of(record) else {
            return;
        };
        let now_ms = now_epoch_ms();

        // 1. Remote OTLP log routes (filtered by min_severity + hourly byte budget).
        for route in &self.otlp_routes {
            if route.signal != RemoteSignal::Logs {
                continue;
            }
            if route.min_severity.is_none_or(|min| sev < min) {
                continue;
            }
            let raw = encode_logs_protobuf(&[(Arc::new(def.clone()), record.clone())]);
            let (body, gzip) = maybe_gzip(raw, route.gzip);
            if !route.admit_bytes(body.len() as u64, now_ms) {
                route.worker.metrics.dropped.fetch_add(1, Ordering::Relaxed);
                continue;
            }
            let content_type = match route.encoding {
                OtlpEncoding::Protobuf | OtlpEncoding::Json => "application/x-protobuf",
            };
            route.worker.try_enqueue(OutboundPayload::OtlpBytes {
                content_type,
                gzip,
                body,
            });
        }

        // 2. Signed webhook routes.
        for route in &self.webhook_routes {
            if sev < route.min_severity {
                continue;
            }
            let delivery_id = self.next_delivery_id(now_ms);
            let event = build_webhook_event(
                delivery_id.clone(),
                &self.machine,
                service,
                stream_dir,
                &route.episode_key_attr,
                record,
                sev,
                route.max_payload_bytes,
            );
            let decision = route
                .budget
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .admit(&event.episode_key, now_ms);
            if decision != BudgetDecision::Allow {
                route.worker.metrics.dropped.fetch_add(1, Ordering::Relaxed);
                continue;
            }
            let Ok(body) = serde_json::to_vec(&event) else {
                route.worker.metrics.dropped.fetch_add(1, Ordering::Relaxed);
                continue;
            };
            let ts = (now_ms / 1000).to_string();
            let sig = sign_webhook(&route.signing_secret, &ts, &body);
            route.worker.try_enqueue(OutboundPayload::Webhook {
                delivery_id,
                timestamp: ts,
                signature: sig,
                body,
            });
        }

        // 3. Extensible command routes.
        for route in &self.command_routes {
            if sev < route.min_severity {
                continue;
            }
            let delivery_id = self.next_delivery_id(now_ms);
            let event = build_webhook_event(
                delivery_id,
                &self.machine,
                service,
                stream_dir,
                "clio.episode_key",
                record,
                sev,
                MAX_WEBHOOK_PAYLOAD_BYTES,
            );
            let decision = route
                .budget
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .admit(&event.episode_key, now_ms);
            if decision != BudgetDecision::Allow {
                route.worker.metrics.dropped.fetch_add(1, Ordering::Relaxed);
                continue;
            }
            if let Ok(body) = serde_json::to_vec(&event) {
                route
                    .worker
                    .try_enqueue(OutboundPayload::CommandJson { body });
            }
        }
    }

    fn on_metric(&self, point: &OtlpMetricPoint) {
        let now_ms = now_epoch_ms();
        for route in &self.otlp_routes {
            if route.signal != RemoteSignal::Metrics {
                continue;
            }
            if !route.allow_metrics.contains(&point.name) {
                continue;
            }
            let raw = encode_metrics_protobuf(std::slice::from_ref(point));
            let (body, gzip) = maybe_gzip(raw, route.gzip);
            if !route.admit_bytes(body.len() as u64, now_ms) {
                route.worker.metrics.dropped.fetch_add(1, Ordering::Relaxed);
                continue;
            }
            route.worker.try_enqueue(OutboundPayload::OtlpBytes {
                content_type: "application/x-protobuf",
                gzip,
                body,
            });
        }
    }

    fn sink_stats(&self) -> Vec<RemoteSinkStats> {
        let mut out = Vec::new();
        for r in &self.otlp_routes {
            out.push(r.worker.metrics.snapshot());
        }
        for r in &self.webhook_routes {
            out.push(r.worker.metrics.snapshot());
        }
        for r in &self.command_routes {
            out.push(r.worker.metrics.snapshot());
        }
        out
    }
}

/// Send a signed synthetic `kind: "test"` webhook to a named sink in `clio.toml`.
pub fn send_test_webhook(
    cfg: &ClioConfig,
    sink_name: &str,
) -> Result<(DeliveryOutcome, u64), String> {
    let wc = cfg
        .remote
        .webhook
        .iter()
        .find(|w| w.name == sink_name)
        .ok_or_else(|| format!("webhook sink `{sink_name}` not found in config"))?;
    let secret = std::fs::read_to_string(&wc.signing_secret_file)
        .map_err(|e| {
            format!(
                "read signing_secret_file {}: {e}",
                wc.signing_secret_file.display()
            )
        })?
        .trim()
        .as_bytes()
        .to_vec();
    let now_ms = now_epoch_ms();
    let now_str = format_rfc3339_utc(now_ms);
    let delivery_id = format!("clio-test-{now_ms:013}");
    let event = WebhookEvent {
        event_id: delivery_id.clone(),
        kind: WebhookKind::Test,
        state: AlertState::Firing,
        severity: AlertSeverity::Fatal,
        occurred_at: now_str.clone(),
        machine: cfg.machine.clone(),
        service: "clio".into(),
        event_name: Some("clio.webhook_test".into()),
        episode_key: format!("{}:clio:webhook_test", cfg.machine),
        summary: format!("synthetic signed webhook test from {}", cfg.machine),
        attributes: BTreeMap::new(),
        evidence_ref: EvidenceRef {
            machine: cfg.machine.clone(),
            service: "clio".into(),
            from: format_rfc3339_utc(now_ms.saturating_sub(60_000)),
            to: now_str,
            trace_id: None,
            hints: vec![EvidenceHint {
                kind: EvidenceHintKind::LogFs,
                locator: cfg.storage.data_dir.join("logs/clio").display().to_string(),
            }],
        },
    };
    let body = serde_json::to_vec(&event).map_err(|e| format!("serialize test event: {e}"))?;
    let ts = (now_ms / 1000).to_string();
    let sig = sign_webhook(&secret, &ts, &body);
    let sink = WebhookHttpSink::new(wc.name.clone(), wc.url.clone());
    let start = Instant::now();
    let outcome = sink.send(&OutboundPayload::Webhook {
        delivery_id,
        timestamp: ts,
        signature: sig,
        body,
    });
    let elapsed_ms = u64::try_from(start.elapsed().as_millis()).unwrap_or(u64::MAX);
    Ok((outcome, elapsed_ms))
}

/// Format epoch milliseconds as an RFC 3339 UTC timestamp (`YYYY-MM-DDTHH:MM:SSZ`).
#[must_use]
pub fn format_rfc3339_utc(epoch_ms: u64) -> String {
    let secs = (epoch_ms / 1000).cast_signed();
    let days = secs.div_euclid(86_400);
    let sec_of_day = secs.rem_euclid(86_400);
    let hour = sec_of_day / 3600;
    let minute = (sec_of_day % 3600) / 60;
    let second = sec_of_day % 60;

    // Howard Hinnant's civil_from_days algorithm.
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = if m <= 2 { y + 1 } else { y };
    format!("{year:04}-{m:02}-{d:02}T{hour:02}:{minute:02}:{second:02}Z")
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::{RemoteConfig, ServerConfig, SignalsConfig, StorageConfig};
    use crate::server::start_server;
    use crate::webhook::verify_webhook;
    use bytes::Bytes;
    use http::{Request, Response, StatusCode};
    use http_body_util::{BodyExt, Full};
    use hyper::body::Incoming;
    use hyper::service::service_fn;
    use hyper_util::rt::{TokioExecutor, TokioIo};
    use hyper_util::server::conn::auto::Builder as AutoBuilder;
    use tokio::net::TcpListener;

    type Captured = Arc<Mutex<Vec<(String, String, String, Vec<u8>)>>>;

    #[test]
    fn formats_rfc3339_utc_round_trip() {
        let ts = format_rfc3339_utc(1_796_000_000_000);
        assert_eq!(ts, "2026-11-30T00:53:20Z");
        assert_eq!(clio_core::parse_rfc3339_ms(&ts), Some(1_796_000_000_000));
    }

    #[test]
    fn delivers_signed_redacted_webhook_and_deduplicates_episode() {
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let dir = std::env::temp_dir().join(format!("clio-remote-test-{}", std::process::id()));
            let _ = std::fs::remove_dir_all(&dir);
            std::fs::create_dir_all(&dir).unwrap();

            let secret_str = "unit-test-webhook-secret-999";
            let secret_path = dir.join("webhook.secret");
            std::fs::write(&secret_path, format!("{secret_str}\n")).unwrap();

            // Mock webhook receiver capturing headers + raw body.
            let captured: Captured = Arc::new(Mutex::new(Vec::new()));
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let hook_addr = listener.local_addr().unwrap();
            let cap_clone = Arc::clone(&captured);
            let hook_task = tokio::spawn(async move {
                loop {
                    let Ok((stream, _)) = listener.accept().await else {
                        break;
                    };
                    let cap = Arc::clone(&cap_clone);
                    tokio::spawn(async move {
                        let io = TokioIo::new(stream);
                        let svc = service_fn(move |req: Request<Incoming>| {
                            let cap = Arc::clone(&cap);
                            async move {
                                let did = req
                                    .headers()
                                    .get(HEADER_DELIVERY_ID)
                                    .and_then(|v| v.to_str().ok())
                                    .unwrap_or("")
                                    .to_owned();
                                let ts = req
                                    .headers()
                                    .get(HEADER_TIMESTAMP)
                                    .and_then(|v| v.to_str().ok())
                                    .unwrap_or("")
                                    .to_owned();
                                let sig = req
                                    .headers()
                                    .get(HEADER_SIGNATURE)
                                    .and_then(|v| v.to_str().ok())
                                    .unwrap_or("")
                                    .to_owned();
                                let body = req.into_body().collect().await.unwrap().to_bytes();
                                cap.lock().unwrap().push((did, ts, sig, body.to_vec()));
                                let mut resp = Response::new(Full::new(Bytes::new()));
                                *resp.status_mut() = StatusCode::ACCEPTED;
                                Ok::<_, std::convert::Infallible>(resp)
                            }
                        });
                        let _ = AutoBuilder::new(TokioExecutor::new())
                            .serve_connection(io, svc)
                            .await;
                    });
                }
            });

            let cfg = ClioConfig {
                machine: "node-1".into(),
                server: ServerConfig {
                    http_listen: Some("127.0.0.1:0".into()),
                    unix_socket: None,
                    max_request_bytes: "1 MiB".into(),
                },
                storage: StorageConfig {
                    data_dir: dir.clone(),
                    global_max_bytes: "64 MiB".into(),
                    max_streams: 8,
                },
                signals: SignalsConfig::default(),
                remote: RemoteConfig {
                    otlp: Vec::new(),
                    webhook: vec![WebhookRemoteConfig {
                        name: "alerts".into(),
                        url: format!("http://{hook_addr}/hook"),
                        signing_secret_file: secret_path,
                        min_severity: AlertSeverity::Fatal,
                        episode_key_attr: "clio.episode_key".into(),
                        max_payload_bytes: MAX_WEBHOOK_PAYLOAD_BYTES,
                        max_events_per_hour: 30,
                        cooldown: "5m".into(),
                        queue_capacity: 16,
                    }],
                    command: Vec::new(),
                },
            };

            let pipeline = Arc::new(RemotePipeline::from_config(&cfg).unwrap());
            let server = start_server(&cfg, Some(pipeline)).await.unwrap();
            let base = format!("http://{}", server.http_addr.unwrap());

            // Send TWO identical FATAL logs (with a secret in body) — only 1 should be delivered.
            let mut res_attrs = serde_json::Map::new();
            res_attrs.insert("service.name".into(), serde_json::json!("api"));
            let mut res = serde_json::Map::new();
            res.insert("attributes".into(), serde_json::Value::Object(res_attrs));
            let def = Arc::new(Definition {
                resource: Some(res),
                resource_schema_url: String::new(),
                scope: None,
                scope_schema_url: String::new(),
            });
            let mut attrs = serde_json::Map::new();
            attrs.insert("clio.episode_key".into(), serde_json::json!("disk-full-1"));
            let rec = LogRecord {
                time_unix_nano: Some(now_epoch_ms() * 1_000_000),
                observed_time_unix_nano: None,
                received_unix_nano: now_epoch_ms() * 1_000_000,
                res: None,
                severity_number: Some(21), // FATAL
                severity_text: Some("FATAL".into()),
                body: Some(serde_json::json!(
                    "db failed Bearer eyJhbGciOiJIUzI1NiJ9.topsecret"
                )),
                attributes: attrs,
                dropped_attributes_count: 0,
                flags: 0,
                trace_id: Some("4bf92f3577b34da6a3ce929d0e0e4736".into()),
                span_id: None,
                event_name: Some("db.down".into()),
            };
            let wire = encode_logs_protobuf(&[(Arc::clone(&def), rec.clone()), (def, rec)]);
            let resp = ureq::post(&format!("{base}/v1/logs"))
                .header("Content-Type", "application/x-protobuf")
                .send(wire)
                .unwrap();
            assert_eq!(resp.status(), 200);

            // Wait briefly for the async sink worker thread to deliver.
            for _ in 0..40 {
                if !captured.lock().unwrap().is_empty() {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;

            let items = captured.lock().unwrap().clone();
            assert_eq!(
                items.len(),
                1,
                "second identical episode should be deduplicated"
            );
            let (did, ts, sig, body) = &items[0];
            assert!(!did.is_empty());
            let now_sec = now_epoch_ms() / 1000;
            assert_eq!(
                verify_webhook(secret_str.as_bytes(), ts, sig, body, now_sec, 300),
                Ok(())
            );
            let ev: WebhookEvent = serde_json::from_slice(body).unwrap();
            assert_eq!(ev.validate(), Ok(()));
            assert!(!ev.summary.contains("eyJhbGciOiJIUzI1NiJ9"));
            assert_eq!(ev.episode_key, "disk-full-1");
            assert_eq!(
                ev.evidence_ref.trace_id.as_deref(),
                Some("4bf92f3577b34da6a3ce929d0e0e4736")
            );
            assert!(ev.evidence_ref.hints[0].locator.ends_with("logs/api"));

            // Also verify `send_test_webhook` end-to-end.
            let (outcome, _ms) = send_test_webhook(&cfg, "alerts").unwrap();
            assert_eq!(outcome, DeliveryOutcome::Delivered);
            assert_eq!(captured.lock().unwrap().len(), 2);

            hook_task.abort();
            server.shutdown().await;
            let _ = std::fs::remove_dir_all(&dir);
        });
    }
}
