//! Lightweight local OTLP/HTTP server (`clio serve`) listening on loopback
//! TCP and/or a Unix domain socket.

use crate::config::{ClioConfig, parse_byte_size};
use crate::store_manager::{IngestObserver, StreamManager};
use bytes::Bytes;
use clio_fs::now_epoch_ms;
use clio_otlp::{
    decode_logs_protobuf, decode_metrics_json, decode_metrics_protobuf, decode_request,
    decode_traces_json, decode_traces_protobuf,
};
use flate2::read::GzDecoder;
use http::{HeaderValue, Method, Request, Response, StatusCode, header};
use http_body_util::{BodyExt, Full, Limited};
use hyper::body::Incoming;
use hyper::service::service_fn;
use hyper_util::rt::{TokioExecutor, TokioIo};
use hyper_util::server::conn::auto::Builder as AutoBuilder;
use std::io::Read;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;
use tokio::net::TcpListener;
use tokio::sync::watch;

struct AppState {
    manager: Arc<StreamManager>,
    max_request_bytes: usize,
}

/// Running server handle for tests and CLI lifecycle management.
pub struct RunningServer {
    pub http_addr: Option<SocketAddr>,
    pub unix_socket: Option<PathBuf>,
    pub manager: Arc<StreamManager>,
    shutdown_tx: watch::Sender<bool>,
    tasks: Vec<tokio::task::JoinHandle<()>>,
}

impl RunningServer {
    /// Gracefully stop accepting connections, flush all streams, and clean up Unix socket.
    pub async fn shutdown(self) {
        let _ = self.shutdown_tx.send(true);
        for task in &self.tasks {
            task.abort();
        }
        for task in self.tasks {
            let _ = tokio::time::timeout(Duration::from_secs(2), task).await;
        }
        self.manager.flush_all();
        if let Some(sock) = &self.unix_socket {
            let _ = std::fs::remove_file(sock);
        }
    }
}

/// Start `clio serve` with the validated configuration and optional remote observer.
pub async fn start_server(
    cfg: &ClioConfig,
    observer: Option<Arc<dyn IngestObserver>>,
) -> Result<RunningServer, String> {
    let max_request_bytes =
        usize::try_from(parse_byte_size(&cfg.server.max_request_bytes)?).unwrap_or(4 * 1024 * 1024);
    let manager = Arc::new(StreamManager::open(cfg, observer)?);
    let state = Arc::new(AppState {
        manager: Arc::clone(&manager),
        max_request_bytes,
    });

    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let mut tasks = Vec::new();
    let mut http_addr = None;
    let mut bound_unix = None;

    if let Some(listen) = &cfg.server.http_listen {
        let addr: SocketAddr = listen
            .parse()
            .map_err(|e| format!("invalid http_listen `{listen}`: {e}"))?;
        let listener = TcpListener::bind(addr)
            .await
            .map_err(|e| format!("bind {addr}: {e}"))?;
        let actual = listener
            .local_addr()
            .map_err(|e| format!("local_addr: {e}"))?;
        http_addr = Some(actual);
        let st = Arc::clone(&state);
        let rx = shutdown_rx.clone();
        tasks.push(tokio::spawn(async move {
            while !*rx.borrow() {
                let Ok((stream, _)) = listener.accept().await else {
                    continue;
                };
                let st = Arc::clone(&st);
                tokio::spawn(async move {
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
    if let Some(sock) = &cfg.server.unix_socket {
        if let Some(parent) = sock.parent()
            && !parent.as_os_str().is_empty()
        {
            std::fs::create_dir_all(parent)
                .map_err(|e| format!("create unix socket parent {}: {e}", parent.display()))?;
        }
        if sock.exists() {
            let _ = std::fs::remove_file(sock);
        }
        let listener = tokio::net::UnixListener::bind(sock)
            .map_err(|e| format!("bind unix socket {}: {e}", sock.display()))?;
        {
            use std::os::unix::fs::PermissionsExt;
            let _ = std::fs::set_permissions(sock, std::fs::Permissions::from_mode(0o660));
        }
        bound_unix = Some(sock.clone());
        let st = Arc::clone(&state);
        let rx = shutdown_rx.clone();
        tasks.push(tokio::spawn(async move {
            while !*rx.borrow() {
                let Ok((stream, _)) = listener.accept().await else {
                    continue;
                };
                let st = Arc::clone(&st);
                tokio::spawn(async move {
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

    // Periodic global disk-cap enforcement task.
    {
        let mgr = Arc::clone(&manager);
        let rx = shutdown_rx;
        tasks.push(tokio::spawn(async move {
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
        manager,
        shutdown_tx,
        tasks,
    })
}

async fn handle_request(state: Arc<AppState>, req: Request<Incoming>) -> Response<Full<Bytes>> {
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

    let is_gzip = req
        .headers()
        .get(header::CONTENT_ENCODING)
        .and_then(|v| v.to_str().ok())
        .is_some_and(|v| v.eq_ignore_ascii_case("gzip"));

    let limited = Limited::new(req.into_body(), state.max_request_bytes);
    let collected = match limited.collect().await {
        Ok(c) => c.to_bytes(),
        Err(_) => {
            return plain_response(StatusCode::PAYLOAD_TOO_LARGE, "request body exceeds limit");
        }
    };

    let payload = if is_gzip {
        let cap = state.max_request_bytes.saturating_mul(4);
        match decompress_gzip_bounded(&collected, cap) {
            Ok(bytes) => bytes,
            Err(msg) => return plain_response(StatusCode::BAD_REQUEST, &msg),
        }
    } else {
        collected.to_vec()
    };

    let received_ns = now_epoch_ms().saturating_mul(1_000_000);
    let result = match signal {
        SignalPath::Logs => {
            let decoded = if is_json {
                std::str::from_utf8(&payload)
                    .map_err(|_| "invalid UTF-8".to_owned())
                    .and_then(|s| decode_request(s, received_ns).map_err(|e| e.to_string()))
            } else {
                decode_logs_protobuf(&payload, received_ns).map_err(|e| e.to_string())
            };
            decoded.map(|d| state.manager.ingest_logs(d.records, d.rejected))
        }
        SignalPath::Metrics => {
            let decoded = if is_json {
                std::str::from_utf8(&payload)
                    .map_err(|_| "invalid UTF-8".to_owned())
                    .and_then(|s| decode_metrics_json(s, received_ns).map_err(|e| e.to_string()))
            } else {
                decode_metrics_protobuf(&payload, received_ns).map_err(|e| e.to_string())
            };
            decoded.map(|d| state.manager.ingest_metrics(d.points, d.rejected))
        }
        SignalPath::Traces => {
            let decoded = if is_json {
                std::str::from_utf8(&payload)
                    .map_err(|_| "invalid UTF-8".to_owned())
                    .and_then(|s| decode_traces_json(s, received_ns).map_err(|e| e.to_string()))
            } else {
                decode_traces_protobuf(&payload, received_ns).map_err(|e| e.to_string())
            };
            decoded.map(|d| state.manager.ingest_traces(d.spans, d.rejected))
        }
    };

    if let Err(err) = result {
        return plain_response(StatusCode::BAD_REQUEST, &err);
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

fn decompress_gzip_bounded(input: &[u8], cap: usize) -> Result<Vec<u8>, String> {
    let decoder = GzDecoder::new(input);
    let mut limited = decoder.take((cap as u64).saturating_add(1));
    let mut out = Vec::new();
    limited
        .read_to_end(&mut out)
        .map_err(|e| format!("invalid gzip payload: {e}"))?;
    if out.len() > cap {
        return Err("decompressed gzip payload exceeds limit".into());
    }
    Ok(out)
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
    use clio_core::{Definition, LogRecord, QuerySpec};
    use clio_otlp::{
        OtlpMetricKind, OtlpMetricPoint, encode_logs_protobuf, encode_metrics_protobuf,
    };
    use flate2::Compression;
    use flate2::write::GzEncoder;
    use std::io::Write;

    #[test]
    fn otlp_http_ingests_protobuf_json_gzip_and_serves_stats() {
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
        let dir = std::env::temp_dir().join(format!("clio-serve-test-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();

        let cfg = ClioConfig {
            machine: "node-1".into(),
            server: ServerConfig {
                http_listen: Some("127.0.0.1:0".into()),
                unix_socket: Some(dir.join("otlp.sock")),
                max_request_bytes: "1 MiB".into(),
            },
            storage: StorageConfig {
                data_dir: dir.clone(),
                global_max_bytes: "128 MiB".into(),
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

        let server = start_server(&cfg, None).await.expect("start server");
        let addr = server.http_addr.expect("bound addr");
        let base = format!("http://{addr}");

        // 1. /healthz
        let health: crate::store_manager::HealthResponse = ureq::get(&format!("{base}/healthz"))
            .call()
            .unwrap()
            .body_mut()
            .read_json()
            .unwrap();
        assert_eq!(health.status, "ok");

        // 2. POST /v1/logs with gzipped OTLP/Protobuf
        let mut res_attrs = serde_json::Map::new();
        res_attrs.insert("service.name".into(), serde_json::json!("billing"));
        let mut res = serde_json::Map::new();
        res.insert("attributes".into(), serde_json::Value::Object(res_attrs));
        let def = Arc::new(Definition {
            resource: Some(res),
            resource_schema_url: String::new(),
            scope: None,
            scope_schema_url: String::new(),
        });
        let rec = LogRecord {
            time_unix_nano: Some(now_epoch_ms() * 1_000_000),
            observed_time_unix_nano: None,
            received_unix_nano: now_epoch_ms() * 1_000_000,
            res: None,
            severity_number: Some(17),
            severity_text: Some("ERROR".into()),
            body: Some(serde_json::json!("payment failed")),
            attributes: serde_json::Map::new(),
            dropped_attributes_count: 0,
            flags: 0,
            trace_id: Some("4bf92f3577b34da6a3ce929d0e0e4736".into()),
            span_id: Some("00f067aa0ba902b7".into()),
            event_name: Some("billing.failed".into()),
        };
        let wire = encode_logs_protobuf(&[(def, rec)]);
        let mut gz = GzEncoder::new(Vec::new(), Compression::default());
        gz.write_all(&wire).unwrap();
        let gz_bytes = gz.finish().unwrap();

        let resp = ureq::post(&format!("{base}/v1/logs"))
            .header("Content-Type", "application/x-protobuf")
            .header("Content-Encoding", "gzip")
            .send(gz_bytes)
            .unwrap();
        assert_eq!(resp.status(), 200);

        // 3. POST /v1/metrics with OTLP/Protobuf
        let pt = OtlpMetricPoint {
            service: "billing".into(),
            name: "payments.amount".into(),
            unit: "usd".into(),
            kind: OtlpMetricKind::Sum,
            start_time_unix_nano: 0,
            time_unix_nano: now_epoch_ms() * 1_000_000,
            attributes: std::collections::BTreeMap::new(),
            value: 99.5,
            count: None,
            min: None,
            max: None,
        };
        let mresp = ureq::post(&format!("{base}/v1/metrics"))
            .header("Content-Type", "application/x-protobuf")
            .send(encode_metrics_protobuf(&[pt]))
            .unwrap();
        assert_eq!(mresp.status(), 200);

        // 4. POST /v1/traces with OTLP/JSON (one fast ok span dropped by policy, one error span kept)
        let now_ns = now_epoch_ms() * 1_000_000;
        let traces_json = serde_json::json!({
            "resourceSpans": [{
                "resource": {"attributes": [{"key": "service.name", "value": {"stringValue": "billing"}}]},
                "scopeSpans": [{
                    "spans": [
                        {
                            "traceId": "4bf92f3577b34da6a3ce929d0e0e4736",
                            "spanId": "1111111111111111",
                            "name": "fast-ok",
                            "startTimeUnixNano": now_ns.to_string(),
                            "endTimeUnixNano": (now_ns + 5_000_000).to_string(),
                            "status": {"code": "STATUS_CODE_OK"}
                        },
                        {
                            "traceId": "4bf92f3577b34da6a3ce929d0e0e4736",
                            "spanId": "00f067aa0ba902b7",
                            "name": "charge-card",
                            "startTimeUnixNano": now_ns.to_string(),
                            "endTimeUnixNano": (now_ns + 900_000_000).to_string(),
                            "status": {"code": "STATUS_CODE_ERROR", "message": "gateway timeout"}
                        }
                    ]
                }]
            }]
        });
        let tresp = ureq::post(&format!("{base}/v1/traces"))
            .header("Content-Type", "application/json")
            .send(traces_json.to_string())
            .unwrap();
        assert_eq!(tresp.status(), 200);

        server.manager.flush_all();

        // 5. /stats reflects exact counts
        let stats: crate::store_manager::StatsResponse = ureq::get(&format!("{base}/stats"))
            .call()
            .unwrap()
            .body_mut()
            .read_json()
            .unwrap();
        assert_eq!(stats.ingest.logs_accepted, 1);
        assert_eq!(stats.ingest.metrics_accepted, 1);
        assert_eq!(stats.ingest.traces_accepted, 1);
        assert_eq!(stats.ingest.traces_dropped_by_policy, 1);

        // 6. Shut down server — offline query still works (zero-SPOF proof!)
        server.shutdown().await;
        let (rows, _) =
            clio_fs::query_dir(dir.join("logs/billing"), &QuerySpec::default()).unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].msg, "payment failed");
        let (span_rows, _) =
            clio_fs::query_dir(dir.join("traces/billing"), &QuerySpec::default()).unwrap();
        assert_eq!(span_rows.len(), 1);
        assert_eq!(span_rows[0].msg, "charge-card");

        let _ = std::fs::remove_dir_all(&dir);
        });
    }
}
