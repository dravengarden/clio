//! Lightweight local OTLP/HTTP server (`clio serve`) listening on loopback
//! TCP and/or a Unix domain socket.

use crate::config::{ClioConfig, parse_byte_size};
use crate::store_manager::{IngestObserver, IngestOutcome, StreamManager};
use bytes::Bytes;
use clio_fs::now_epoch_ms;
use clio_otlp::{
    decode_logs_protobuf, decode_metrics_json, decode_metrics_protobuf, decode_request,
    decode_traces_json, decode_traces_protobuf, encode_partial_success_protobuf,
};
use flate2::read::MultiGzDecoder;
use http::{HeaderValue, Method, Request, Response, StatusCode, header};
use http_body_util::{BodyExt, Full, LengthLimitError, Limited};
use hyper::body::Incoming;
use hyper::service::service_fn;
use hyper_util::rt::{TokioExecutor, TokioIo};
use hyper_util::server::conn::auto::Builder as AutoBuilder;
use std::io::Read;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;
use tokio::net::TcpListener;
use tokio::sync::{Notify, Semaphore, watch};

const MAX_CONCURRENT_CONNECTIONS: usize = 128;
const BODY_READ_TIMEOUT: Duration = Duration::from_secs(10);
const SHUTDOWN_DRAIN_TIMEOUT: Duration = Duration::from_secs(5);
const PERMIT_UNIT_BYTES: usize = 1024;

#[cfg(unix)]
#[derive(Clone, Copy)]
struct UnixSocketIdentity {
    dev: u64,
    ino: u64,
}

struct AppState {
    manager: Arc<StreamManager>,
    max_request_bytes: usize,
    body_budget_kib: Arc<Semaphore>,
    active_requests: Arc<AtomicUsize>,
    requests_drained: Arc<Notify>,
}

struct RequestGuard {
    active: Arc<AtomicUsize>,
    drained: Arc<Notify>,
}

impl RequestGuard {
    fn enter(state: &AppState) -> Self {
        state.active_requests.fetch_add(1, Ordering::AcqRel);
        Self {
            active: Arc::clone(&state.active_requests),
            drained: Arc::clone(&state.requests_drained),
        }
    }
}

impl Drop for RequestGuard {
    fn drop(&mut self) {
        if self.active.fetch_sub(1, Ordering::AcqRel) == 1 {
            self.drained.notify_waiters();
        }
    }
}

/// Running server handle for tests and CLI lifecycle management.
pub struct RunningServer {
    pub http_addr: Option<SocketAddr>,
    pub unix_socket: Option<PathBuf>,
    #[cfg(unix)]
    unix_identity: Option<UnixSocketIdentity>,
    pub manager: Arc<StreamManager>,
    shutdown_tx: watch::Sender<bool>,
    accept_tasks: Vec<tokio::task::JoinHandle<()>>,
    active_requests: Arc<AtomicUsize>,
    requests_drained: Arc<Notify>,
}

impl RunningServer {
    /// Gracefully stop accepting connections, drain in-flight requests, flush all streams,
    /// and clean up our own Unix socket.
    pub async fn shutdown(self) {
        let _ = self.shutdown_tx.send(true);
        for task in &self.accept_tasks {
            task.abort();
        }
        for task in self.accept_tasks {
            let _ = tokio::time::timeout(Duration::from_secs(2), task).await;
        }

        // Wait for in-flight requests to finish before flushing writers.
        let deadline = tokio::time::Instant::now() + SHUTDOWN_DRAIN_TIMEOUT;
        while self.active_requests.load(Ordering::Acquire) > 0 {
            let notified = self.requests_drained.notified();
            if self.active_requests.load(Ordering::Acquire) == 0 {
                break;
            }
            let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            if remaining.is_zero() {
                break;
            }
            if tokio::time::timeout(remaining, notified).await.is_err() {
                break;
            }
        }

        self.manager.flush_all();

        #[cfg(unix)]
        if let (Some(sock), Some(ident)) = (&self.unix_socket, self.unix_identity) {
            remove_unix_socket_if_owned(sock, ident);
        }
    }
}

/// Start `clio serve` with the validated configuration and optional remote observer.
#[allow(clippy::too_many_lines)]
pub async fn start_server(
    cfg: &ClioConfig,
    observer: Option<Arc<dyn IngestObserver>>,
) -> Result<RunningServer, String> {
    let max_request_bytes =
        usize::try_from(parse_byte_size(&cfg.server.max_request_bytes)?).unwrap_or(4 * 1024 * 1024);

    // Bind ALL configured listeners before spawning any tasks so partial startup failures
    // never leak background loops or sockets.
    let tcp_bound: Option<(TcpListener, SocketAddr)> =
        if let Some(listen) = cfg.server.effective_http_listen() {
            let addr: SocketAddr = listen
                .parse()
                .map_err(|e| format!("invalid http_listen `{listen}`: {e}"))?;
            let listener = TcpListener::bind(addr)
                .await
                .map_err(|e| format!("bind {addr}: {e}"))?;
            let actual = listener
                .local_addr()
                .map_err(|e| format!("local_addr: {e}"))?;
            Some((listener, actual))
        } else {
            None
        };

    #[cfg(unix)]
    let unix_bound: Option<(tokio::net::UnixListener, PathBuf, UnixSocketIdentity)> =
        if let Some(sock) = &cfg.server.unix_socket {
            Some(bind_unix_socket_safely(sock)?)
        } else {
            None
        };

    let manager = match StreamManager::open(cfg, observer) {
        Ok(m) => Arc::new(m),
        Err(err) => {
            #[cfg(unix)]
            if let Some((_, sock, ident)) = unix_bound {
                remove_unix_socket_if_owned(&sock, ident);
            }
            return Err(err);
        }
    };

    let total_body_budget = max_request_bytes
        .saturating_mul(8)
        .clamp(8 * 1024 * 1024, 64 * 1024 * 1024);
    let budget_units = total_body_budget.div_ceil(PERMIT_UNIT_BYTES);

    let active_requests = Arc::new(AtomicUsize::new(0));
    let requests_drained = Arc::new(Notify::new());
    let state = Arc::new(AppState {
        manager: Arc::clone(&manager),
        max_request_bytes,
        body_budget_kib: Arc::new(Semaphore::new(budget_units)),
        active_requests: Arc::clone(&active_requests),
        requests_drained: Arc::clone(&requests_drained),
    });
    let conn_limit = Arc::new(Semaphore::new(MAX_CONCURRENT_CONNECTIONS));

    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let mut accept_tasks = Vec::new();
    let http_addr = tcp_bound.as_ref().map(|(_, a)| *a);

    if let Some((listener, _)) = tcp_bound {
        let st = Arc::clone(&state);
        let conns = Arc::clone(&conn_limit);
        let rx = shutdown_rx.clone();
        accept_tasks.push(tokio::spawn(async move {
            while !*rx.borrow() {
                let Ok((stream, _)) = listener.accept().await else {
                    continue;
                };
                let Ok(permit) = Arc::clone(&conns).try_acquire_owned() else {
                    drop(stream);
                    continue;
                };
                let st = Arc::clone(&st);
                tokio::spawn(async move {
                    let _permit = permit;
                    let io = TokioIo::new(stream);
                    let svc = service_fn(move |req| {
                        let st = Arc::clone(&st);
                        async move {
                            Ok::<_, std::convert::Infallible>(handle_request(st, req).await)
                        }
                    });
                    let _ = AutoBuilder::new(TokioExecutor::new())
                        .serve_connection(io, svc)
                        .await;
                });
            }
        }));
    }

    #[cfg(unix)]
    let (bound_unix, unix_identity) = if let Some((listener, sock, ident)) = unix_bound {
        let st = Arc::clone(&state);
        let conns = Arc::clone(&conn_limit);
        let rx = shutdown_rx.clone();
        accept_tasks.push(tokio::spawn(async move {
            while !*rx.borrow() {
                let Ok((stream, _)) = listener.accept().await else {
                    continue;
                };
                let Ok(permit) = Arc::clone(&conns).try_acquire_owned() else {
                    drop(stream);
                    continue;
                };
                let st = Arc::clone(&st);
                tokio::spawn(async move {
                    let _permit = permit;
                    let io = TokioIo::new(stream);
                    let svc = service_fn(move |req| {
                        let st = Arc::clone(&st);
                        async move {
                            Ok::<_, std::convert::Infallible>(handle_request(st, req).await)
                        }
                    });
                    let _ = AutoBuilder::new(TokioExecutor::new())
                        .serve_connection(io, svc)
                        .await;
                });
            }
        }));
        (Some(sock), Some(ident))
    } else {
        (None, None)
    };
    #[cfg(not(unix))]
    let bound_unix: Option<PathBuf> = None;

    // Periodic global disk-cap and metric-retention enforcement task.
    {
        let mgr = Arc::clone(&manager);
        let rx = shutdown_rx;
        accept_tasks.push(tokio::spawn(async move {
            let mut interval = tokio::time::interval(Duration::from_mins(1));
            interval.tick().await;
            while !*rx.borrow() {
                interval.tick().await;
                if *rx.borrow() {
                    break;
                }
                let m = Arc::clone(&mgr);
                let _ = tokio::task::spawn_blocking(move || m.enforce_global_cap()).await;
            }
        }));
    }

    Ok(RunningServer {
        http_addr,
        unix_socket: bound_unix,
        #[cfg(unix)]
        unix_identity,
        manager,
        shutdown_tx,
        accept_tasks,
        active_requests,
        requests_drained,
    })
}

#[cfg(unix)]
fn bind_unix_socket_safely(
    sock: &Path,
) -> Result<(tokio::net::UnixListener, PathBuf, UnixSocketIdentity), String> {
    use std::os::unix::fs::{DirBuilderExt, FileTypeExt, MetadataExt, PermissionsExt};

    if let Some(parent) = sock.parent()
        && !parent.as_os_str().is_empty()
    {
        let mut builder = std::fs::DirBuilder::new();
        builder.recursive(true).mode(0o700);
        builder
            .create(parent)
            .map_err(|e| format!("create unix socket parent `{}`: {e}", parent.display()))?;
    }

    match std::fs::symlink_metadata(sock) {
        Ok(meta) => {
            if !meta.file_type().is_socket() {
                return Err(format!(
                    "refusing to replace non-socket path `{}`",
                    sock.display()
                ));
            }
            match std::os::unix::net::UnixStream::connect(sock) {
                Ok(_) => {
                    return Err(format!(
                        "unix socket `{}` is already in use by another process",
                        sock.display()
                    ));
                }
                Err(err) if err.kind() == std::io::ErrorKind::ConnectionRefused => {
                    std::fs::remove_file(sock).map_err(|e| {
                        format!("remove stale unix socket `{}`: {e}", sock.display())
                    })?;
                }
                Err(err) => {
                    return Err(format!(
                        "probe existing unix socket `{}`: {err}",
                        sock.display()
                    ));
                }
            }
        }
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
        Err(err) => {
            return Err(format!("stat unix socket `{}`: {err}", sock.display()));
        }
    }

    let listener = tokio::net::UnixListener::bind(sock)
        .map_err(|e| format!("bind unix socket `{}`: {e}", sock.display()))?;

    if let Err(err) = std::fs::set_permissions(sock, std::fs::Permissions::from_mode(0o660)) {
        let _ = std::fs::remove_file(sock);
        return Err(format!(
            "set permissions 0660 on unix socket `{}`: {err}",
            sock.display()
        ));
    }

    let meta = std::fs::symlink_metadata(sock).map_err(|e| {
        let _ = std::fs::remove_file(sock);
        format!("stat bound unix socket `{}`: {e}", sock.display())
    })?;
    let ident = UnixSocketIdentity {
        dev: meta.dev(),
        ino: meta.ino(),
    };
    Ok((listener, sock.to_path_buf(), ident))
}

#[cfg(unix)]
fn remove_unix_socket_if_owned(sock: &Path, expected: UnixSocketIdentity) {
    use std::os::unix::fs::{FileTypeExt, MetadataExt};
    if let Ok(meta) = std::fs::symlink_metadata(sock)
        && meta.file_type().is_socket()
        && meta.dev() == expected.dev
        && meta.ino() == expected.ino
    {
        let _ = std::fs::remove_file(sock);
    }
}

async fn handle_request(state: Arc<AppState>, req: Request<Incoming>) -> Response<Full<Bytes>> {
    let _guard = RequestGuard::enter(&state);
    let method = req.method().clone();
    let path = req.uri().path().to_owned();
    match (method, path.as_str()) {
        (Method::GET, "/healthz") => json_response(StatusCode::OK, &state.manager.health()),
        (Method::GET, "/stats") => json_response(StatusCode::OK, &state.manager.stats()),
        (Method::POST, "/v1/logs") => handle_otlp(&state, req, SignalPath::Logs).await,
        (Method::POST, "/v1/metrics") => handle_otlp(&state, req, SignalPath::Metrics).await,
        (Method::POST, "/v1/traces") => handle_otlp(&state, req, SignalPath::Traces).await,
        _ => plain_response(StatusCode::NOT_FOUND, "not found"),
    }
}

#[derive(Clone, Copy)]
enum SignalPath {
    Logs,
    Metrics,
    Traces,
}

impl SignalPath {
    const fn json_rejected_field(self) -> &'static str {
        match self {
            Self::Logs => "rejectedLogRecords",
            Self::Metrics => "rejectedDataPoints",
            Self::Traces => "rejectedSpans",
        }
    }
}

#[allow(clippy::too_many_lines)]
async fn handle_otlp(
    state: &AppState,
    req: Request<Incoming>,
    signal: SignalPath,
) -> Response<Full<Bytes>> {
    let content_type = req
        .headers()
        .get(header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("application/x-protobuf")
        .split(';')
        .next()
        .unwrap_or("")
        .trim()
        .to_ascii_lowercase();
    let is_json = content_type == "application/json";
    let is_proto = content_type.is_empty() || content_type == "application/x-protobuf";
    if !is_json && !is_proto {
        return plain_response(
            StatusCode::UNSUPPORTED_MEDIA_TYPE,
            "expected application/x-protobuf or application/json",
        );
    }

    let is_gzip = match req
        .headers()
        .get(header::CONTENT_ENCODING)
        .and_then(|v| v.to_str().ok())
        .map(|v| v.trim().to_ascii_lowercase())
    {
        None => false,
        Some(enc) if enc.is_empty() || enc == "identity" => false,
        Some(enc) if enc == "gzip" => true,
        Some(_) => {
            return plain_response(
                StatusCode::UNSUPPORTED_MEDIA_TYPE,
                "unsupported Content-Encoding; only identity and gzip are supported",
            );
        }
    };

    // Fast-fail declared oversized bodies before acquiring memory budget or reading.
    let declared_len: Option<usize> = req
        .headers()
        .get(header::CONTENT_LENGTH)
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.trim().parse::<usize>().ok());
    if let Some(len) = declared_len
        && len > state.max_request_bytes
    {
        return plain_response(StatusCode::PAYLOAD_TOO_LARGE, "request body exceeds limit");
    }

    // Reserve aggregate in-flight body memory budget before buffering.
    let reserve_bytes = declared_len
        .unwrap_or(state.max_request_bytes)
        .clamp(PERMIT_UNIT_BYTES, state.max_request_bytes);
    let reserve_units =
        u32::try_from(reserve_bytes.div_ceil(PERMIT_UNIT_BYTES)).unwrap_or(u32::MAX);
    let Ok(_budget_permit) =
        Arc::clone(&state.body_budget_kib).try_acquire_many_owned(reserve_units)
    else {
        return service_unavailable("server busy: in-flight body budget exhausted");
    };

    let limited = Limited::new(req.into_body(), state.max_request_bytes);
    let collected = match tokio::time::timeout(BODY_READ_TIMEOUT, limited.collect()).await {
        Ok(Ok(c)) => c.to_bytes(),
        Ok(Err(err)) => {
            if err.downcast_ref::<LengthLimitError>().is_some() {
                return plain_response(StatusCode::PAYLOAD_TOO_LARGE, "request body exceeds limit");
            }
            return plain_response(StatusCode::BAD_REQUEST, "failed to read request body");
        }
        Err(_) => {
            return plain_response(StatusCode::REQUEST_TIMEOUT, "request body read timed out");
        }
    };

    let payload = if is_gzip {
        let cap = state.max_request_bytes.saturating_mul(4);
        match decompress_gzip_bounded(&collected, cap) {
            Ok(bytes) => bytes,
            Err(DecompressError::TooLarge) => {
                return plain_response(
                    StatusCode::PAYLOAD_TOO_LARGE,
                    "decompressed gzip payload exceeds limit",
                );
            }
            Err(DecompressError::Invalid(msg)) => {
                return plain_response(StatusCode::BAD_REQUEST, &msg);
            }
        }
    } else {
        collected.to_vec()
    };

    let received_ns = now_epoch_ms().saturating_mul(1_000_000);
    let mgr = Arc::clone(&state.manager);
    let ingest_res = tokio::task::spawn_blocking(move || match signal {
        SignalPath::Logs => {
            let decoded = if is_json {
                std::str::from_utf8(&payload)
                    .map_err(|_| "invalid UTF-8".to_owned())
                    .and_then(|s| decode_request(s, received_ns).map_err(|e| e.to_string()))
            } else {
                decode_logs_protobuf(&payload, received_ns).map_err(|e| e.to_string())
            };
            decoded.map(|d| (d.rejected, mgr.ingest_logs(d.records)))
        }
        SignalPath::Metrics => {
            let decoded = if is_json {
                std::str::from_utf8(&payload)
                    .map_err(|_| "invalid UTF-8".to_owned())
                    .and_then(|s| decode_metrics_json(s, received_ns).map_err(|e| e.to_string()))
            } else {
                decode_metrics_protobuf(&payload, received_ns).map_err(|e| e.to_string())
            };
            decoded.map(|d| (d.rejected, mgr.ingest_metrics(d.points)))
        }
        SignalPath::Traces => {
            let decoded = if is_json {
                std::str::from_utf8(&payload)
                    .map_err(|_| "invalid UTF-8".to_owned())
                    .and_then(|s| decode_traces_json(s, received_ns).map_err(|e| e.to_string()))
            } else {
                decode_traces_protobuf(&payload, received_ns).map_err(|e| e.to_string())
            };
            decoded.map(|d| (d.rejected, mgr.ingest_traces(d.spans)))
        }
    })
    .await;

    let (decode_rejected, outcome) = match ingest_res {
        Ok(Ok(pair)) => pair,
        Ok(Err(err)) => return plain_response(StatusCode::BAD_REQUEST, &err),
        Err(_) => return service_unavailable("ingest worker failed"),
    };

    build_otlp_response(signal, is_json, decode_rejected, &outcome)
}

fn build_otlp_response(
    signal: SignalPath,
    is_json: bool,
    decode_rejected: u64,
    outcome: &IngestOutcome,
) -> Response<Full<Bytes>> {
    // Full local storage failure with zero accepted items -> 503 so compliant OTLP exporters retry.
    if outcome.storage_failed > 0 && outcome.accepted == 0 {
        let msg = outcome
            .error_message
            .as_deref()
            .unwrap_or("local telemetry storage unavailable");
        return service_unavailable(msg);
    }

    let total_rejected = decode_rejected
        .saturating_add(outcome.rejected)
        .saturating_add(outcome.storage_failed);

    if total_rejected > 0 {
        let err_msg = outcome
            .error_message
            .as_deref()
            .unwrap_or(if decode_rejected > 0 {
                "some items were rejected during OTLP decoding"
            } else {
                "some items could not be ingested"
            });
        if is_json {
            let body = serde_json::json!({
                "partialSuccess": {
                    signal.json_rejected_field(): total_rejected,
                    "errorMessage": err_msg,
                }
            });
            return json_response(StatusCode::OK, &body);
        }
        let bytes = encode_partial_success_protobuf(total_rejected, err_msg);
        let mut resp = Response::new(Full::new(Bytes::from(bytes)));
        resp.headers_mut().insert(
            header::CONTENT_TYPE,
            HeaderValue::from_static("application/x-protobuf"),
        );
        return resp;
    }

    if is_json {
        let mut resp = Response::new(Full::new(Bytes::from_static(b"{}")));
        resp.headers_mut().insert(
            header::CONTENT_TYPE,
            HeaderValue::from_static("application/json"),
        );
        resp
    } else {
        let mut resp = Response::new(Full::new(Bytes::new()));
        resp.headers_mut().insert(
            header::CONTENT_TYPE,
            HeaderValue::from_static("application/x-protobuf"),
        );
        resp
    }
}

enum DecompressError {
    TooLarge,
    Invalid(String),
}

fn decompress_gzip_bounded(input: &[u8], cap: usize) -> Result<Vec<u8>, DecompressError> {
    let decoder = MultiGzDecoder::new(input);
    let mut limited = decoder.take((cap as u64).saturating_add(1));
    let mut out = Vec::new();
    limited
        .read_to_end(&mut out)
        .map_err(|e| DecompressError::Invalid(format!("invalid gzip payload: {e}")))?;
    if out.len() > cap {
        return Err(DecompressError::TooLarge);
    }
    Ok(out)
}

fn service_unavailable(msg: &str) -> Response<Full<Bytes>> {
    let mut resp = plain_response(StatusCode::SERVICE_UNAVAILABLE, msg);
    resp.headers_mut()
        .insert(header::RETRY_AFTER, HeaderValue::from_static("1"));
    resp
}

fn json_response<T: serde::Serialize>(status: StatusCode, body: &T) -> Response<Full<Bytes>> {
    let bytes = serde_json::to_vec(body).unwrap_or_else(|_| b"{}".to_vec());
    let mut resp = Response::new(Full::new(Bytes::from(bytes)));
    *resp.status_mut() = status;
    resp.headers_mut().insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("application/json"),
    );
    resp
}

fn plain_response(status: StatusCode, msg: &str) -> Response<Full<Bytes>> {
    let mut resp = Response::new(Full::new(Bytes::from(msg.to_owned())));
    *resp.status_mut() = status;
    resp.headers_mut().insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("text/plain; charset=utf-8"),
    );
    resp
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::{
        ServerConfig, SignalsConfig, StorageConfig, TraceMode, TracesSignalConfig,
    };
    use crate::store_manager::{HealthResponse, StatsResponse};
    use clio_core::{Definition, LogRecord, Number, QuerySpec};
    use clio_fs::{MetricsQuery, read_metrics};
    use clio_otlp::{
        AggregationTemporality, OtlpMetricData, OtlpMetricPoint, encode_logs_protobuf,
        encode_metrics_protobuf,
    };
    use flate2::Compression;
    use flate2::write::GzEncoder;
    use std::io::Write;

    #[test]
    fn otlp_http_ingests_protobuf_json_gzip_and_metrics_are_readable_offline() {
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let dir = std::env::temp_dir().join(format!("clio-serve-test-{}", std::process::id()));
            let _ = std::fs::remove_dir_all(&dir);
            let cfg = ClioConfig {
                machine: "test-host".into(),
                server: ServerConfig {
                    http_listen: Some("127.0.0.1:0".into()),
                    unix_socket: None,
                    max_request_bytes: "1 MiB".into(),
                },
                storage: StorageConfig {
                    data_dir: dir.clone(),
                    global_max_bytes: "64 MiB".into(),
                    max_streams: 16,
                },
                signals: SignalsConfig {
                    traces: TracesSignalConfig {
                        mode: TraceMode::ErrorsSlow,
                        slow_threshold_ms: 500,
                        ..TracesSignalConfig::default()
                    },
                    ..SignalsConfig::default()
                },
                remote: crate::config::RemoteConfig::default(),
            };

            let srv = start_server(&cfg, None).await.expect("start server");
            let addr = srv.http_addr.expect("http addr");
            let base = format!("http://{addr}");

            // 1. /healthz
            let h: HealthResponse = ureq::get(&format!("{base}/healthz"))
                .call()
                .expect("healthz")
                .into_body()
                .read_json()
                .expect("health json");
            assert_eq!(h.status, "ok");

            // 2. Protobuf logs (multi-member gzipped)
            let def = Arc::new(Definition::service("payments"));
            let rec = LogRecord {
                time_unix_nano: Some(1_700_000_000_000_000_000),
                observed_time_unix_nano: None,
                received_unix_nano: 1_700_000_000_000_000_000,
                severity_number: Some(17),
                severity_text: Some("ERROR".into()),
                body: Some(serde_json::json!("payment failed")),
                attributes: serde_json::Map::new(),
                dropped_attributes_count: 0,
                trace_id: Some("0102030405060708090a0b0c0d0e0f10".into()),
                span_id: Some("0102030405060708".into()),
                flags: 0,
                event_name: Some("payment.failed".into()),
                res: None,
            };
            let pb = encode_logs_protobuf(&[(def, rec)]);
            let mid = pb.len() / 2;
            let mut gz_bytes = Vec::new();
            for chunk in [&pb[..mid], &pb[mid..]] {
                let mut enc = GzEncoder::new(Vec::new(), Compression::default());
                enc.write_all(chunk).unwrap();
                gz_bytes.extend_from_slice(&enc.finish().unwrap());
            }
            let r = ureq::post(&format!("{base}/v1/logs"))
                .header("Content-Type", "application/x-protobuf")
                .header("Content-Encoding", "gzip")
                .send(&gz_bytes[..])
                .expect("post logs");
            assert_eq!(r.status(), 200);

            // 3. Delta Sum & Gauge metrics -> verify offline `clio_fs::read_metrics` reads them back!
            let ts_base = 1_700_000_010_000_000_000_u64;
            let pts = vec![
                OtlpMetricPoint {
                    service: Arc::from("payments"),
                    name: Arc::from("http.requests"),
                    unit: Arc::from("1"),
                    attributes: std::collections::BTreeMap::new(),
                    start_time_unix_nano: ts_base - 1_000_000_000,
                    time_unix_nano: ts_base,
                    data: OtlpMetricData::Sum {
                        value: Number::int(42),
                        temporality: AggregationTemporality::Delta,
                        is_monotonic: true,
                    },
                },
                OtlpMetricPoint {
                    service: Arc::from("payments"),
                    name: Arc::from("queue.depth"),
                    unit: Arc::from("1"),
                    attributes: std::collections::BTreeMap::new(),
                    start_time_unix_nano: ts_base,
                    time_unix_nano: ts_base + 5_000_000_000,
                    data: OtlpMetricData::Gauge(Number::int(7)),
                },
                OtlpMetricPoint {
                    service: Arc::from("payments"),
                    name: Arc::from("queue.depth"),
                    unit: Arc::from("1"),
                    attributes: std::collections::BTreeMap::new(),
                    start_time_unix_nano: ts_base,
                    time_unix_nano: ts_base + 1_000_000_000,
                    data: OtlpMetricData::Gauge(Number::int(99)),
                },
            ];
            let mpb = encode_metrics_protobuf(&pts);
            let rm = ureq::post(&format!("{base}/v1/metrics"))
                .header("Content-Type", "application/x-protobuf")
                .send(&mpb[..])
                .expect("post metrics");
            assert_eq!(rm.status(), 200);

            // 4. JSON traces: one slow child + its fast root (both kept!), plus one unrelated fast span (dropped).
            let traces_json = r#"{"resourceSpans":[{"resource":{"attributes":[{"key":"service.name","value":{"stringValue":"payments"}}]},"scopeSpans":[{"spans":[
                {"traceId":"0102030405060708090a0b0c0d0e0f10","spanId":"1111111111111111","name":"root","startTimeUnixNano":"1700000000000000000","endTimeUnixNano":"1700000000050000000","status":{"code":1}},
                {"traceId":"0102030405060708090a0b0c0d0e0f10","spanId":"2222222222222222","parentSpanId":"1111111111111111","name":"slow-db","startTimeUnixNano":"1700000000000000000","endTimeUnixNano":"1700000001500000000","status":{"code":1}},
                {"traceId":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","spanId":"3333333333333333","name":"fast-ok","startTimeUnixNano":"1700000000000000000","endTimeUnixNano":"1700000000010000000","status":{"code":1}}
            ]}]}]}"#;
            let rt_resp = ureq::post(&format!("{base}/v1/traces"))
                .header("Content-Type", "application/json")
                .send(traces_json)
                .expect("post traces");
            assert_eq!(rt_resp.status(), 200);

            srv.manager.flush_all();

            // Verify logs query
            let (rows, _) = clio_fs::query_dir(dir.join("logs/payments"), &QuerySpec::default())
                .expect("query logs");
            assert_eq!(rows.len(), 1);
            assert_eq!(rows[0].msg, "payment failed");

            // Verify traces retained both slow child and its root span (2 kept, 1 dropped).
            let (trows, _) = clio_fs::query_dir(dir.join("traces/payments"), &QuerySpec::default())
                .expect("query traces");
            assert_eq!(trows.len(), 2);

            // Verify offline `clio_fs::read_metrics` reads back OTLP metrics with exact gauge ordering!
            let k = ts_base.saturating_sub(1) / (60_000 * 1_000_000);
            let report = read_metrics(
                &dir,
                &MetricsQuery {
                    from_ms: k * 60_000,
                    to_ms: (k + 1) * 60_000,
                    emitter: None,
                    names: Vec::new(),
                    combine_emitters: false,
                },
            )
            .expect("read_metrics");
            assert_eq!(report.intervals_complete, 1, "report: {report:?}");
            assert!(report.intervals_incomplete.is_empty(), "incomplete: {:?}", report.intervals_incomplete);
            let req_series = report
                .series
                .iter()
                .find(|s| s.name == "http.requests")
                .expect("http.requests series");
            assert_eq!(req_series.value, Some(serde_json::json!(42)));
            let gauge_series = report
                .series
                .iter()
                .find(|s| s.name == "queue.depth")
                .expect("queue.depth series");
            // Timestamp ts_base + 5s (value 7) is newer than ts_base + 1s (value 99)!
            assert_eq!(gauge_series.value, Some(serde_json::json!(7)));

            // Verify /stats
            let st: StatsResponse = ureq::get(&format!("{base}/stats"))
                .call()
                .expect("stats")
                .into_body()
                .read_json()
                .expect("stats json");
            assert_eq!(st.ingest.logs_accepted, 1);
            assert_eq!(st.ingest.metrics_accepted, 3);
            assert_eq!(st.ingest.traces_accepted, 2);
            assert_eq!(st.ingest.traces_dropped_by_policy, 1);

            srv.shutdown().await;
            let _ = std::fs::remove_dir_all(&dir);
        });
    }
}
