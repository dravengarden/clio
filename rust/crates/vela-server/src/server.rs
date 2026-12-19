//! Lightweight local OTLP/HTTP server (`vela serve`) listening on loopback
//! TCP and/or a Unix domain socket.

use crate::config::{LoadedConfig, VelaConfig, parse_byte_size};
use crate::limits::Refused;
use crate::store_manager::{DiskStats, IngestObserver, IngestOutcome, Slice, StreamManager};
use bytes::Bytes;
use flate2::read::MultiGzDecoder;
use http::{HeaderValue, Method, Request, Response, StatusCode, header};
use http_body_util::{BodyExt, Full};
use hyper::body::Incoming;
use hyper::service::service_fn;
use hyper_util::rt::{TokioExecutor, TokioIo, TokioTimer};
use hyper_util::server::conn::auto::Builder as AutoBuilder;
use std::future::Future;
use std::io::Read;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::pin::pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::task::Poll;
use std::time::Duration;
use tokio::net::TcpListener;
use tokio::sync::{Notify, Semaphore, watch};
use vela_fs::now_epoch_ms;
use vela_otlp::{
    DecodeError, MAX_DECODED_BYTES, decode_log_entries_protobuf,
    decode_logs_json_request_with_budget, decode_logs_protobuf_with_budget,
    decode_metrics_json_with_budget, decode_metrics_protobuf_with_budget,
    decode_traces_json_with_budget, decode_traces_protobuf_with_budget,
    encode_partial_success_protobuf, encode_rpc_status_protobuf,
};

const MAX_HTTP2_CONCURRENT_STREAMS: u32 = 32;
const HEADER_READ_TIMEOUT: Duration = Duration::from_secs(10);
const BODY_READ_TIMEOUT: Duration = Duration::from_secs(10);
const CONNECTION_IDLE_TIMEOUT: Duration = Duration::from_mins(1);
const SHUTDOWN_DRAIN_TIMEOUT: Duration = Duration::from_secs(15);
const DISK_STATS_TTL: Duration = Duration::from_mins(1);
const UNIX_PROBE_TIMEOUT: Duration = Duration::from_millis(500);
const PERMIT_UNIT_BYTES: usize = 1024;

// Standard google.rpc.Code values for OTLP/HTTP Status responses.
const RPC_INVALID_ARGUMENT: i32 = 3;
const RPC_DEADLINE_EXCEEDED: i32 = 4;
const RPC_RESOURCE_EXHAUSTED: i32 = 8;
const RPC_INTERNAL: i32 = 13;
const RPC_UNAVAILABLE: i32 = 14;

#[derive(Clone, Copy, PartialEq, Eq)]
enum IngressTransport {
    Tcp,
    UnixSocket,
}

#[cfg(unix)]
#[derive(Clone, Copy)]
struct UnixSocketIdentity {
    dev: u64,
    ino: u64,
}

enum PayloadBuf {
    Identity(Bytes),
    Expanded(Vec<u8>),
}

impl std::ops::Deref for PayloadBuf {
    type Target = [u8];
    fn deref(&self) -> &[u8] {
        match self {
            Self::Identity(b) => b.as_ref(),
            Self::Expanded(v) => v.as_slice(),
        }
    }
}

struct StatsRefreshState {
    cached: Option<(tokio::time::Instant, DiskStats)>,
    in_flight: Option<watch::Receiver<Option<Result<DiskStats, ()>>>>,
}

struct AppState {
    manager: Arc<StreamManager>,
    max_request_bytes: usize,
    body_budget_kib: Arc<Semaphore>,
    /// For `limits.max_threads`.
    request_slots: Option<Arc<Semaphore>>,
    accepting: Arc<AtomicBool>,
    active_requests: Arc<AtomicUsize>,
    requests_drained: Arc<Notify>,
    stats_state: Arc<std::sync::Mutex<StatsRefreshState>>,
}

struct CounterGuard {
    counter: Arc<AtomicUsize>,
    drained: Arc<Notify>,
}

impl CounterGuard {
    fn enter(counter: &Arc<AtomicUsize>, drained: &Arc<Notify>) -> Self {
        counter.fetch_add(1, Ordering::AcqRel);
        Self {
            counter: Arc::clone(counter),
            drained: Arc::clone(drained),
        }
    }
}

impl Drop for CounterGuard {
    fn drop(&mut self) {
        if self.counter.fetch_sub(1, Ordering::AcqRel) == 1 {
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
    pub query_socket: Option<PathBuf>,
    #[cfg(unix)]
    query_socket_identity: Option<UnixSocketIdentity>,
    pub manager: Arc<StreamManager>,
    accepting: Arc<AtomicBool>,
    shutdown_tx: watch::Sender<bool>,
    accept_tasks: Vec<tokio::task::JoinHandle<()>>,
    active_requests: Arc<AtomicUsize>,
    requests_drained: Arc<Notify>,
    active_connections: Arc<AtomicUsize>,
    connections_drained: Arc<Notify>,
}

/// Outcome reported by [`RunningServer::shutdown`] so callers can detect and log
/// an interrupted drain instead of silently closing remote sinks early.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ServerShutdownReport {
    pub drained_cleanly: bool,
    pub remaining_requests: usize,
    pub remaining_connections: usize,
    pub flush_timed_out: bool,
    /// The last sync of a store failed: some of what was accepted may be lost.
    pub flush_failed: bool,
}

impl RunningServer {
    /// Gracefully close request admission, shut down active connections, wait for all
    /// in-flight blocking ingests (logs, traces, and metrics) to finish, stop further
    /// observer notifications, run a bounded writer flush, and clean up our Unix socket (#15).
    pub async fn shutdown(self) -> ServerShutdownReport {
        self.accepting.store(false, Ordering::Release);
        let _ = self.shutdown_tx.send(true);
        for task in &self.accept_tasks {
            task.abort();
        }
        for task in self.accept_tasks {
            let _ = tokio::time::timeout(Duration::from_secs(2), task).await;
        }

        let deadline = tokio::time::Instant::now() + SHUTDOWN_DRAIN_TIMEOUT;
        wait_counter_zero(&self.active_requests, &self.requests_drained, deadline).await;
        wait_counter_zero(
            &self.active_connections,
            &self.connections_drained,
            deadline,
        )
        .await;

        // Fence observer notifications and flush writers under a bounded shutdown budget,
        // treating either timeout or blocking-task join failure as an unclean drain (#15, #18).
        let teardown_budget = deadline
            .saturating_duration_since(tokio::time::Instant::now())
            .max(Duration::from_secs(3));
        let teardown_deadline = tokio::time::Instant::now() + teardown_budget;

        let mgr_close = Arc::clone(&self.manager);
        let close_ok = matches!(
            tokio::time::timeout(
                teardown_deadline.saturating_duration_since(tokio::time::Instant::now()),
                tokio::task::spawn_blocking(move || mgr_close.close_observer()),
            )
            .await,
            Ok(Ok(()))
        );

        let mgr_flush = Arc::clone(&self.manager);
        #[cfg(unix)]
        let sock_cleanup = self.unix_socket.clone().zip(self.unix_identity);
        #[cfg(unix)]
        let query_sock_cleanup = self.query_socket.clone().zip(self.query_socket_identity);
        let flushed = tokio::time::timeout(
            teardown_deadline.saturating_duration_since(tokio::time::Instant::now()),
            tokio::task::spawn_blocking(move || {
                mgr_flush.flush_all();
                let durable = mgr_flush.close_writers();
                #[cfg(unix)]
                if let Some((sock, ident)) = sock_cleanup {
                    remove_unix_socket_if_owned(&sock, ident);
                }
                #[cfg(unix)]
                if let Some((sock, ident)) = query_sock_cleanup {
                    remove_unix_socket_if_owned(&sock, ident);
                }
                durable
            }),
        )
        .await;
        let flush_timed_out = !close_ok || !matches!(flushed, Ok(Ok(_)));
        let flush_failed = matches!(flushed, Ok(Ok(false)));

        let remaining_requests = self.active_requests.load(Ordering::Acquire);
        let remaining_connections = self.active_connections.load(Ordering::Acquire);

        ServerShutdownReport {
            drained_cleanly: remaining_requests == 0
                && remaining_connections == 0
                && !flush_timed_out
                && !flush_failed,
            remaining_requests,
            remaining_connections,
            flush_timed_out,
            flush_failed,
        }
    }
}

async fn wait_counter_zero(counter: &AtomicUsize, notify: &Notify, deadline: tokio::time::Instant) {
    while counter.load(Ordering::Acquire) > 0 {
        let notified = notify.notified();
        if counter.load(Ordering::Acquire) == 0 {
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
}

/// Start `vela serve` with a preflight-validated [`LoadedConfig`] (reusing any
/// validated `query_policy` without TOCTOU re-reading) and optional remote observer.
pub async fn start_server_from_loaded(
    loaded: &LoadedConfig,
    observer: Option<Arc<dyn IngestObserver>>,
) -> Result<RunningServer, String> {
    start_server_inner(&loaded.config, loaded.query_policy.clone(), observer).await
}

/// Start `vela serve` with the validated configuration and optional remote observer.
pub async fn start_server(
    cfg: &VelaConfig,
    observer: Option<Arc<dyn IngestObserver>>,
) -> Result<RunningServer, String> {
    start_server_inner(cfg, None, observer).await
}

#[allow(clippy::too_many_lines)]
async fn start_server_inner(
    cfg: &VelaConfig,
    preloaded_query_policy: Option<vela_query::exec::ExecPolicy>,
    observer: Option<Arc<dyn IngestObserver>>,
) -> Result<RunningServer, String> {
    let max_request_bytes =
        usize::try_from(parse_byte_size(&cfg.server.max_request_bytes)?).unwrap_or(4 * 1024 * 1024);

    // Fail closed on invalid group delegation, overlapping secrets, query_socket config,
    // or missing listener BEFORE binding any socket or widening any directory (req-b20026, req-b20027, #8).
    let _evidence_access = cfg.resolve_evidence_access()?;
    let unix_socket_group = cfg.resolve_unix_socket_group()?;
    cfg.validate_query_socket_settings()?;
    let query_socket_group = cfg.resolve_query_socket_group()?;
    cfg.validate_secret_isolation()?;
    if cfg.server.effective_http_listen().is_none() && cfg.server.unix_socket.is_none() {
        return Err(
            "at least one of server.http_listen or server.unix_socket must be configured".into(),
        );
    }
    let resolved_query_policy = if cfg.server.query_socket.is_some() {
        match preloaded_query_policy {
            Some(pol) => Some(pol),
            None => Some(cfg.resolve_query_policy()?),
        }
    } else {
        None
    };

    // Bind ALL configured listeners before spawning any tasks so partial startup failures
    // never leak background loops or sockets.
    let tcp_bound: Option<(TcpListener, SocketAddr)> = if let Some(listen) =
        cfg.server.effective_http_listen()
    {
        let addr: SocketAddr = listen
            .parse()
            .map_err(|e| format!("invalid http_listen `{listen}`: {e}"))?;
        if !addr.ip().is_loopback() && !cfg.server.allow_non_loopback {
            return Err(format!(
                "refusing to bind unauthenticated http_listen `{listen}` outside loopback without `server.allow_non_loopback = true`"
            ));
        }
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
            Some(bind_unix_socket_safely(sock, unix_socket_group).await?)
        } else {
            None
        };
    #[cfg(not(unix))]
    let _ = unix_socket_group;

    #[cfg(unix)]
    let query_bound: Option<(tokio::net::UnixListener, PathBuf, UnixSocketIdentity)> =
        if let Some(qsock) = &cfg.server.query_socket {
            match bind_unix_socket_safely(qsock, query_socket_group).await {
                Ok(bound) => Some(bound),
                Err(err) => {
                    if let Some((_, sock, ident)) = unix_bound {
                        remove_unix_socket_if_owned(&sock, ident);
                    }
                    return Err(err);
                }
            }
        } else {
            None
        };
    #[cfg(not(unix))]
    {
        let _ = (query_socket_group, resolved_query_policy);
        if cfg.server.query_socket.is_some() {
            return Err("server.query_socket is unsupported on this platform".into());
        }
    }

    let manager = match StreamManager::open(cfg, observer) {
        Ok(m) => Arc::new(m),
        Err(err) => {
            #[cfg(unix)]
            if let Some((_, sock, ident)) = unix_bound {
                remove_unix_socket_if_owned(&sock, ident);
            }
            #[cfg(unix)]
            if let Some((_, sock, ident)) = query_bound {
                remove_unix_socket_if_owned(&sock, ident);
            }
            return Err(err);
        }
    };

    // Budget covers overlapping wire (chunked + contiguous), expanded, JSON parse tree,
    // and decoded output buffers so at least one max-size compressed JSON request fits (#12).
    let max_expand = max_request_bytes.saturating_mul(4).min(16 * 1024 * 1024);
    let max_decoded_one = max_expand
        .saturating_mul(2)
        .clamp(256 * 1024, MAX_DECODED_BYTES);
    let min_budget = max_request_bytes
        .saturating_mul(2)
        .saturating_add(max_expand)
        .max(max_expand.saturating_add(max_decoded_one.saturating_mul(2)))
        .max(16 * 1024 * 1024);
    let total_body_budget = max_request_bytes
        .saturating_mul(16)
        .clamp(min_budget, (128 * 1024 * 1024_usize).max(min_budget));
    let budget_units = total_body_budget.div_ceil(PERMIT_UNIT_BYTES);

    let accepting = Arc::new(AtomicBool::new(true));
    let active_requests = Arc::new(AtomicUsize::new(0));
    let requests_drained = Arc::new(Notify::new());
    let active_connections = Arc::new(AtomicUsize::new(0));
    let connections_drained = Arc::new(Notify::new());

    let state = Arc::new(AppState {
        manager: Arc::clone(&manager),
        max_request_bytes,
        body_budget_kib: Arc::new(Semaphore::new(budget_units)),
        request_slots: manager.limits.request_slots(),
        accepting: Arc::clone(&accepting),
        active_requests: Arc::clone(&active_requests),
        requests_drained: Arc::clone(&requests_drained),
        stats_state: Arc::new(std::sync::Mutex::new(StatsRefreshState {
            cached: None,
            in_flight: None,
        })),
    });

    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let mut accept_tasks = Vec::new();
    let http_addr = tcp_bound.as_ref().map(|(_, a)| *a);

    if let Some((listener, _)) = tcp_bound {
        let st = Arc::clone(&state);
        let limits = Arc::clone(&manager.limits);
        let rx = shutdown_rx.clone();
        let active_c = Arc::clone(&active_connections);
        let drained_c = Arc::clone(&connections_drained);
        accept_tasks.push(tokio::spawn(async move {
            while !*rx.borrow() {
                let Ok((stream, _)) = listener.accept().await else {
                    continue;
                };
                let Some(permit) = limits.connect() else {
                    drop(stream);
                    continue;
                };
                let st = Arc::clone(&st);
                let conn_rx = rx.clone();
                let conn_guard = CounterGuard::enter(&active_c, &drained_c);
                tokio::spawn(async move {
                    let _permit = permit;
                    let _conn_guard = conn_guard;
                    serve_connection_bounded(
                        TokioIo::new(stream),
                        st,
                        IngressTransport::Tcp,
                        conn_rx,
                    )
                    .await;
                });
            }
        }));
    }

    #[cfg(unix)]
    let (bound_unix, unix_identity) = if let Some((listener, sock, ident)) = unix_bound {
        let st = Arc::clone(&state);
        let limits = Arc::clone(&manager.limits);
        let rx = shutdown_rx.clone();
        let active_c = Arc::clone(&active_connections);
        let drained_c = Arc::clone(&connections_drained);
        accept_tasks.push(tokio::spawn(async move {
            while !*rx.borrow() {
                let Ok((stream, _)) = listener.accept().await else {
                    continue;
                };
                let Some(permit) = limits.connect() else {
                    drop(stream);
                    continue;
                };
                let st = Arc::clone(&st);
                let conn_rx = rx.clone();
                let conn_guard = CounterGuard::enter(&active_c, &drained_c);
                tokio::spawn(async move {
                    let _permit = permit;
                    let _conn_guard = conn_guard;
                    serve_connection_bounded(
                        TokioIo::new(stream),
                        st,
                        IngressTransport::UnixSocket,
                        conn_rx,
                    )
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

    #[cfg(unix)]
    let (bound_query_socket, query_socket_identity) = if let Some((listener, sock, ident)) =
        query_bound
    {
        let max_concurrent = cfg.server.effective_query_max_concurrent();
        let policy = resolved_query_policy.expect("query policy resolved when query_socket set");
        let qstate = match crate::query_socket::build_state(
            policy,
            query_socket_group,
            max_concurrent,
            cfg.query_socket_compute_limits(),
            Arc::clone(&accepting),
            Arc::clone(&active_requests),
            Arc::clone(&requests_drained),
        ) {
            Ok(s) => s,
            Err(err) => {
                if let Some(usock) = bound_unix.as_ref().zip(unix_identity) {
                    remove_unix_socket_if_owned(usock.0, usock.1);
                }
                remove_unix_socket_if_owned(&sock, ident);
                return Err(err);
            }
        };
        let max_query_conns = (max_concurrent * 4).clamp(16, 256);
        let query_conn_slots = Arc::new(Semaphore::new(max_query_conns));
        let rx = shutdown_rx.clone();
        let active_c = Arc::clone(&active_connections);
        let drained_c = Arc::clone(&connections_drained);
        accept_tasks.push(tokio::spawn(async move {
            while !*rx.borrow() {
                let Ok((stream, _)) = listener.accept().await else {
                    continue;
                };
                let Ok(conn_permit) = Arc::clone(&query_conn_slots).try_acquire_owned() else {
                    drop(stream);
                    continue;
                };
                let qst = Arc::clone(&qstate);
                let conn_rx = rx.clone();
                let conn_guard = CounterGuard::enter(&active_c, &drained_c);
                tokio::spawn(async move {
                    let _conn_permit = conn_permit;
                    let _conn_guard = conn_guard;
                    crate::query_socket::serve_query_connection(stream, qst, conn_rx).await;
                });
            }
        }));
        (Some(sock), Some(ident))
    } else {
        (None, None)
    };
    #[cfg(not(unix))]
    let bound_query_socket: Option<PathBuf> = None;

    if cfg.signals.traces.red_metrics.enabled {
        let period = Duration::from_millis(crate::parse_duration_ms(
            &cfg.signals.traces.red_metrics.flush_interval,
        )?);
        let mgr = manager.clone();
        let active = active_requests.clone();
        let drained = requests_drained.clone();
        let rx = shutdown_rx.clone();
        accept_tasks.push(tokio::spawn(async move {
            let mut ticks = tokio::time::interval_at(tokio::time::Instant::now() + period, period);
            ticks.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            loop {
                ticks.tick().await;
                if *rx.borrow() {
                    break;
                }
                let m = mgr.clone();
                let guard = CounterGuard::enter(&active, &drained);
                let _ = tokio::task::spawn_blocking(move || {
                    let _guard = guard;
                    m.flush_red();
                })
                .await;
            }
        }));
    }
    // Periodic global disk-cap and metric-retention enforcement task, tracked by the
    // active-request drain counter so shutdown waits for in-flight blocking maintenance (R9#11).
    {
        let mgr = Arc::clone(&manager);
        let rx = shutdown_rx;
        let active_m = Arc::clone(&active_requests);
        let drained_m = Arc::clone(&requests_drained);
        accept_tasks.push(tokio::spawn(async move {
            let mut next_sweep = tokio::time::Instant::now() + Duration::from_mins(1);
            let idle_period = mgr.idle_seal_tick_interval();
            let mut next_idle_seal = idle_period.map(|p| tokio::time::Instant::now() + p);
            let raw_sync_period = mgr.raw_sync_tick_interval();
            let mut next_raw_sync = raw_sync_period.map(|p| tokio::time::Instant::now() + p);
            let tick_ms =
                raw_sync_period.map_or(500, |p| (p.as_millis() as u64 / 2).clamp(50, 500));
            let mut slices = tokio::time::interval(Duration::from_millis(tick_ms));
            slices.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            let mut deferred = false;
            // Since when a slice of metric compaction waits for its turn.
            let mut waiting: Option<std::time::Instant> = None;
            let mut resting = tokio::time::Instant::now();
            let mut burst_raw = false;
            while !*rx.borrow() {
                let now = if burst_raw {
                    burst_raw = false;
                    tokio::task::yield_now().await;
                    tokio::time::Instant::now()
                } else {
                    slices.tick().await
                };
                let sweep = now >= next_sweep;
                if sweep {
                    next_sweep = now + Duration::from_mins(1);
                }
                let idle_due = next_idle_seal.is_some_and(|t| now >= t);
                if idle_due && let Some(period) = idle_period {
                    next_idle_seal = Some(now + period);
                }
                let raw_sync_due = next_raw_sync.is_some_and(|t| now >= t);
                if raw_sync_due && let Some(period) = raw_sync_period {
                    next_raw_sync = Some(now + period);
                }
                if mgr.limits.limits_memory() {
                    mgr.measure_memory();
                }
                let raw_due = !deferred && now >= resting;
                if !sweep && !idle_due && !raw_sync_due && !raw_due {
                    continue;
                }
                if *rx.borrow() {
                    break;
                }
                let m = Arc::clone(&mgr);
                let guard = CounterGuard::enter(&active_m, &drained_m);
                let waited = waiting
                    .get_or_insert_with(std::time::Instant::now)
                    .elapsed();
                let slice = tokio::task::spawn_blocking(move || {
                    let _guard = guard;
                    if raw_sync_due {
                        m.sync_raw_wal();
                    }
                    if sweep {
                        m.enforce_global_cap();
                        return Slice::Done(Duration::ZERO);
                    }
                    if idle_due {
                        let _ = m.seal_idle_streams();
                    }
                    if !raw_due {
                        return Slice::Done(Duration::ZERO);
                    }
                    m.drain_raw_slice(waited)
                })
                .await
                .unwrap_or(Slice::Failed);
                if raw_due || sweep {
                    deferred = matches!(slice, Slice::Failed);
                    if !matches!(slice, Slice::Waits) {
                        waiting = None;
                    }
                    if let Slice::Done(rest) = slice {
                        resting = now + rest;
                        if rest.is_zero() && !*rx.borrow() && mgr.has_pending_raw_promotion() {
                            burst_raw = true;
                        }
                    }
                }
            }
        }));
    }

    Ok(RunningServer {
        http_addr,
        unix_socket: bound_unix,
        #[cfg(unix)]
        unix_identity,
        query_socket: bound_query_socket,
        #[cfg(unix)]
        query_socket_identity,
        manager,
        accepting,
        shutdown_tx,
        accept_tasks,
        active_requests,
        requests_drained,
        active_connections,
        connections_drained,
    })
}

/// Serve a single HTTP/1.1 or HTTP/2 connection with header deadlines, bounded HTTP/2 streams,
/// idle connection eviction, and cooperative graceful shutdown.
async fn serve_connection_bounded<I>(
    io: I,
    state: Arc<AppState>,
    transport: IngressTransport,
    mut shutdown_rx: watch::Receiver<bool>,
) where
    I: hyper::rt::Read + hyper::rt::Write + Unpin + Send + 'static,
{
    let last_activity_ms = Arc::new(AtomicU64::new(now_epoch_ms()));
    let act = Arc::clone(&last_activity_ms);
    let svc = service_fn(move |req| {
        let st = Arc::clone(&state);
        let act = Arc::clone(&act);
        async move {
            act.store(now_epoch_ms(), Ordering::Relaxed);
            let resp = handle_request(st, transport, req).await;
            act.store(now_epoch_ms(), Ordering::Relaxed);
            Ok::<_, std::convert::Infallible>(resp)
        }
    });

    let mut builder = AutoBuilder::new(TokioExecutor::new());
    builder
        .http1()
        .timer(TokioTimer::new())
        .header_read_timeout(HEADER_READ_TIMEOUT);
    builder
        .http2()
        .timer(TokioTimer::new())
        .max_concurrent_streams(MAX_HTTP2_CONCURRENT_STREAMS);

    let mut conn = pin!(builder.serve_connection(io, svc));
    let mut graceful_sent = false;
    let mut idle_tick = pin!(tokio::time::sleep(Duration::from_secs(5)));
    let mut shutdown_wait = pin!(shutdown_rx.changed());

    let _ = std::future::poll_fn(|cx| {
        if let Poll::Ready(res) = conn.as_mut().poll(cx) {
            return Poll::Ready(res);
        }
        if !graceful_sent && shutdown_wait.as_mut().poll(cx).is_ready() {
            conn.as_mut().graceful_shutdown();
            graceful_sent = true;
            idle_tick
                .as_mut()
                .reset(tokio::time::Instant::now() + SHUTDOWN_DRAIN_TIMEOUT);
            let _ = idle_tick.as_mut().poll(cx);
            if let Poll::Ready(res) = conn.as_mut().poll(cx) {
                return Poll::Ready(res);
            }
        }
        if idle_tick.as_mut().poll(cx).is_ready() {
            if graceful_sent {
                return Poll::Ready(Ok(()));
            }
            let idle_expired = now_epoch_ms()
                .saturating_sub(last_activity_ms.load(Ordering::Relaxed))
                >= CONNECTION_IDLE_TIMEOUT.as_millis() as u64;
            if idle_expired {
                conn.as_mut().graceful_shutdown();
                graceful_sent = true;
                idle_tick
                    .as_mut()
                    .reset(tokio::time::Instant::now() + SHUTDOWN_DRAIN_TIMEOUT);
            } else {
                idle_tick
                    .as_mut()
                    .reset(tokio::time::Instant::now() + Duration::from_secs(5));
            }
            let _ = idle_tick.as_mut().poll(cx);
        }
        Poll::Pending
    })
    .await;
}

/// Walk and verify the entire directory hierarchy from `/` to `parent_dir` using descriptor-based
/// `openat(O_DIRECTORY | O_NOFOLLOW)` so no ancestor symlink or world-writable directory can
/// redirect pathname operations, returning a pinned descriptor for `parent_dir` (R15#19).
#[cfg(unix)]
fn pin_trusted_socket_parent(
    parent_dir: &Path,
    create_missing: bool,
) -> Result<std::fs::File, String> {
    use std::ffi::CString;
    use std::os::unix::ffi::OsStrExt;
    use std::os::unix::io::{AsRawFd, FromRawFd};
    use std::path::Component;

    let abs = if parent_dir.is_absolute() {
        parent_dir.to_path_buf()
    } else {
        std::env::current_dir()
            .map_err(|e| format!("resolve cwd for unix socket: {e}"))?
            .join(parent_dir)
    };
    // SAFETY: `geteuid` has no preconditions.
    let euid = unsafe { libc::geteuid() };
    let root_c = CString::new("/").expect("static root");
    // SAFETY: valid C string with standard flags.
    let root_fd = unsafe {
        libc::open(
            root_c.as_ptr(),
            libc::O_RDONLY | libc::O_DIRECTORY | libc::O_CLOEXEC,
        )
    };
    if root_fd < 0 {
        return Err(format!(
            "open root dir for unix socket verification: {}",
            std::io::Error::last_os_error()
        ));
    }
    // SAFETY: `root_fd` is a valid owned file descriptor.
    let mut cur = unsafe { std::fs::File::from_raw_fd(root_fd) };
    let mut parts: Vec<&std::ffi::OsStr> = Vec::new();
    for comp in abs.components() {
        match comp {
            Component::RootDir | Component::CurDir => {}
            Component::Normal(name) => parts.push(name),
            Component::ParentDir | Component::Prefix(_) => {
                return Err(format!(
                    "unix socket parent `{}` must not contain `..` components",
                    parent_dir.display()
                ));
            }
        }
    }
    for (idx, name) in parts.iter().enumerate() {
        let is_leaf = idx + 1 == parts.len();
        let cname = CString::new(name.as_bytes())
            .map_err(|_| "unix socket path contains interior NUL byte".to_owned())?;
        // SAFETY: `cur.as_raw_fd()` and `cname` are valid.
        let mut next_fd = unsafe {
            libc::openat(
                cur.as_raw_fd(),
                cname.as_ptr(),
                libc::O_RDONLY | libc::O_DIRECTORY | libc::O_NOFOLLOW | libc::O_CLOEXEC,
            )
        };
        if next_fd < 0 && create_missing {
            let err = std::io::Error::last_os_error();
            if err.kind() == std::io::ErrorKind::NotFound {
                // SAFETY: `cur` is a verified parent directory descriptor.
                let mk = unsafe { libc::mkdirat(cur.as_raw_fd(), cname.as_ptr(), 0o700) };
                if mk < 0 {
                    let me = std::io::Error::last_os_error();
                    if me.kind() != std::io::ErrorKind::AlreadyExists {
                        return Err(format!(
                            "create unix socket directory `{}`: {me}",
                            parent_dir.display()
                        ));
                    }
                }
                next_fd = unsafe {
                    libc::openat(
                        cur.as_raw_fd(),
                        cname.as_ptr(),
                        libc::O_RDONLY | libc::O_DIRECTORY | libc::O_NOFOLLOW | libc::O_CLOEXEC,
                    )
                };
            }
        }
        if next_fd < 0 {
            return Err(format!(
                "verify unix socket directory component `{}` under `{}`: {}",
                Path::new(name).display(),
                parent_dir.display(),
                std::io::Error::last_os_error()
            ));
        }
        // SAFETY: `next_fd` is a newly opened owned directory fd.
        let next = unsafe { std::fs::File::from_raw_fd(next_fd) };
        let mut st: libc::stat = unsafe { std::mem::zeroed() };
        if unsafe { libc::fstat(next.as_raw_fd(), &raw mut st) } != 0 {
            return Err(format!(
                "fstat unix socket ancestor `{}`: {}",
                Path::new(name).display(),
                std::io::Error::last_os_error()
            ));
        }
        let mode = st.st_mode & 0o7777;
        let is_dir = (st.st_mode & libc::S_IFMT) == libc::S_IFDIR;
        if !is_dir {
            return Err(format!(
                "unix socket ancestor `{}` is not a directory",
                Path::new(name).display()
            ));
        }
        if is_leaf {
            if st.st_uid != euid || (mode & 0o022) != 0 {
                return Err(format!(
                    "unix socket parent `{}` must be owned by uid {euid} and not group/world writable (mode {:04o})",
                    parent_dir.display(),
                    mode
                ));
            }
        } else {
            let safe_owner = st.st_uid == 0 || st.st_uid == euid;
            let safe_mode = (mode & 0o022) == 0 || (st.st_uid == 0 && (mode & 0o1000) != 0);
            if !safe_owner || !safe_mode {
                return Err(format!(
                    "unix socket ancestor `{}` is untrusted (uid {}, mode {:04o})",
                    Path::new(name).display(),
                    st.st_uid,
                    mode
                ));
            }
        }
        cur = next;
    }
    Ok(cur)
}

#[cfg(unix)]
fn fstatat_nofollow(
    parent_fd: std::os::unix::io::RawFd,
    name: &std::ffi::CStr,
) -> std::io::Result<libc::stat> {
    let mut st: libc::stat = unsafe { std::mem::zeroed() };
    // SAFETY: valid fd, C string, and stat buffer.
    if unsafe {
        libc::fstatat(
            parent_fd,
            name.as_ptr(),
            &raw mut st,
            libc::AT_SYMLINK_NOFOLLOW,
        )
    } != 0
    {
        return Err(std::io::Error::last_os_error());
    }
    Ok(st)
}

#[cfg(unix)]
static SOCKET_STAGE_SEQ: AtomicU64 = AtomicU64::new(0);

#[cfg(unix)]
struct SocketStageDirGuard<'a> {
    parent_fd: &'a std::fs::File,
    stage_fd: &'a std::fs::File,
    stage_c: &'a std::ffi::CString,
    stage_sock_c: &'a std::ffi::CStr,
    active: bool,
}

#[cfg(unix)]
impl Drop for SocketStageDirGuard<'_> {
    fn drop(&mut self) {
        use std::os::unix::io::AsRawFd;
        if self.active {
            let _ =
                unsafe { libc::unlinkat(self.stage_fd.as_raw_fd(), self.stage_sock_c.as_ptr(), 0) };
            let _ = unsafe {
                libc::unlinkat(
                    self.parent_fd.as_raw_fd(),
                    self.stage_c.as_ptr(),
                    libc::AT_REMOVEDIR,
                )
            };
        }
    }
}

/// Exclusive no-replace publication via `linkat` + `unlinkat` of the staged name; never
/// overwrites an existing entry at `final_sock_c` (`EEXIST`) and fails closed if unsupported (#3).
#[cfg(unix)]
fn publish_staged_socket_via_linkat(
    stage_fd: std::os::unix::io::RawFd,
    stage_sock_c: &std::ffi::CStr,
    parent_fd: std::os::unix::io::RawFd,
    final_sock_c: &std::ffi::CStr,
) -> std::io::Result<()> {
    if unsafe {
        libc::linkat(
            stage_fd,
            stage_sock_c.as_ptr(),
            parent_fd,
            final_sock_c.as_ptr(),
            0,
        )
    } != 0
    {
        return Err(std::io::Error::last_os_error());
    }
    let _ = unsafe { libc::unlinkat(stage_fd, stage_sock_c.as_ptr(), 0) };
    Ok(())
}

/// Atomically expose a staged listening socket at `final_sock_c` inside `parent_fd` without
/// replacing any concurrently-created destination entry (#3).
#[cfg(unix)]
fn publish_staged_socket_noreplace(
    stage_fd: std::os::unix::io::RawFd,
    stage_sock_c: &std::ffi::CStr,
    parent_fd: std::os::unix::io::RawFd,
    final_sock_c: &std::ffi::CStr,
) -> std::io::Result<()> {
    #[cfg(target_os = "linux")]
    {
        let rc = unsafe {
            libc::syscall(
                libc::SYS_renameat2,
                stage_fd,
                stage_sock_c.as_ptr(),
                parent_fd,
                final_sock_c.as_ptr(),
                libc::RENAME_NOREPLACE,
            )
        };
        if rc == 0 {
            return Ok(());
        }
        let err = std::io::Error::last_os_error();
        if matches!(
            err.raw_os_error(),
            Some(libc::ENOSYS | libc::EINVAL | libc::EOPNOTSUPP)
        ) {
            return publish_staged_socket_via_linkat(
                stage_fd,
                stage_sock_c,
                parent_fd,
                final_sock_c,
            );
        }
        Err(err)
    }
    #[cfg(not(target_os = "linux"))]
    {
        publish_staged_socket_via_linkat(stage_fd, stage_sock_c, parent_fd, final_sock_c)
    }
}

#[cfg(unix)]
async fn bind_unix_socket_safely(
    sock: &Path,
    socket_group_gid: Option<u32>,
) -> Result<(tokio::net::UnixListener, PathBuf, UnixSocketIdentity), String> {
    use std::ffi::CString;
    use std::os::unix::ffi::OsStrExt;
    use std::os::unix::io::{AsRawFd, FromRawFd};

    let parent_dir = match sock.parent() {
        Some(p) if !p.as_os_str().is_empty() => p,
        _ => Path::new("."),
    };
    let sock_name = sock
        .file_name()
        .ok_or_else(|| format!("unix socket `{}` has no filename", sock.display()))?;
    let sock_c = CString::new(sock_name.as_bytes())
        .map_err(|_| "unix socket filename contains NUL byte".to_owned())?;
    let mut lock_os = sock_name.to_os_string();
    lock_os.push(".lock");
    let lock_c = CString::new(lock_os.as_bytes())
        .map_err(|_| "unix socket lock filename contains NUL byte".to_owned())?;

    let parent_fd =
        if socket_group_gid.is_some() {
            vela_fs::fs_security::ensure_socket_parent_dir_fd(parent_dir, socket_group_gid)
                .map_err(|e| {
                    format!(
                        "verify delegated unix socket parent `{}`: {e}",
                        parent_dir.display()
                    )
                })?
        } else {
            let pfd = pin_trusted_socket_parent(parent_dir, true)?;
            vela_fs::fs_security::verify_socket_parent_default_acl_fd(&pfd, parent_dir, None)
                .map_err(|e| {
                    format!(
                        "verify private unix socket parent default ACL `{}`: {e}",
                        parent_dir.display()
                    )
                })?;
            pfd
        };
    // SAFETY: `geteuid` has no preconditions.
    let euid = unsafe { libc::geteuid() };

    let lock_path = parent_dir.join(&lock_os);
    let mut lock_created_here = false;
    let lock_raw_fd = {
        let excl = unsafe {
            libc::openat(
                parent_fd.as_raw_fd(),
                lock_c.as_ptr(),
                libc::O_RDWR | libc::O_CREAT | libc::O_EXCL | libc::O_NOFOLLOW | libc::O_CLOEXEC,
                0o600 as libc::c_uint,
            )
        };
        if excl >= 0 {
            lock_created_here = true;
            excl
        } else {
            let err = std::io::Error::last_os_error();
            if err.raw_os_error() != Some(libc::EEXIST) {
                return Err(format!(
                    "open unix socket lock for `{}`: {err}",
                    sock.display()
                ));
            }
            unsafe {
                libc::openat(
                    parent_fd.as_raw_fd(),
                    lock_c.as_ptr(),
                    libc::O_RDWR | libc::O_NOFOLLOW | libc::O_CLOEXEC,
                )
            }
        }
    };
    if lock_raw_fd < 0 {
        return Err(format!(
            "open unix socket lock for `{}`: {}",
            sock.display(),
            std::io::Error::last_os_error()
        ));
    }
    // SAFETY: `lock_raw_fd` is a newly opened owned descriptor.
    let lock_file = unsafe { std::fs::File::from_raw_fd(lock_raw_fd) };
    // Verify lock descriptor type, owner, mode (`0600`), and POSIX ACL BEFORE `try_lock` (#12).
    if let Err(err) = vela_fs::fs_security::verify_evidence_file_fd(
        &lock_file,
        &lock_path,
        vela_fs::EvidenceAccess::Private,
        lock_created_here,
        lock_created_here,
    ) {
        drop(lock_file);
        if lock_created_here {
            let _ = unsafe { libc::unlinkat(parent_fd.as_raw_fd(), lock_c.as_ptr(), 0) };
        }
        return Err(format!(
            "verify unix socket lock `{}`: {err}",
            lock_path.display()
        ));
    }
    match lock_file.try_lock() {
        Ok(()) => {}
        Err(std::fs::TryLockError::WouldBlock) => {
            return Err(format!(
                "another vela process is concurrently binding `{}`",
                sock.display()
            ));
        }
        Err(std::fs::TryLockError::Error(err)) => {
            return Err(format!("lock unix socket `{}`: {err}", sock.display()));
        }
    }

    match fstatat_nofollow(parent_fd.as_raw_fd(), &sock_c) {
        Ok(st) => {
            if (st.st_mode & libc::S_IFMT) != libc::S_IFSOCK {
                return Err(format!(
                    "refusing to replace non-socket path `{}`",
                    sock.display()
                ));
            }
            if st.st_uid != euid {
                return Err(format!(
                    "refusing to touch existing unix socket `{}` owned by uid {}, expected {euid}",
                    sock.display(),
                    st.st_uid
                ));
            }
            #[allow(clippy::unnecessary_cast)]
            let probed_ident = UnixSocketIdentity {
                dev: st.st_dev as u64,
                ino: st.st_ino as u64,
            };
            let anchored_sock = anchored_unix_socket_path(parent_fd.as_raw_fd(), sock_name, sock);
            match tokio::time::timeout(
                UNIX_PROBE_TIMEOUT,
                tokio::net::UnixStream::connect(&anchored_sock),
            )
            .await
            {
                Ok(Ok(_)) => {
                    return Err(format!(
                        "unix socket `{}` is already in use by another process",
                        sock.display()
                    ));
                }
                Err(_) => {
                    return Err(format!(
                        "unix socket `{}` timed out during liveness probe (assumed live)",
                        sock.display()
                    ));
                }
                Ok(Err(err)) if err.kind() == std::io::ErrorKind::ConnectionRefused => {
                    let cur = fstatat_nofollow(parent_fd.as_raw_fd(), &sock_c)
                        .map_err(|e| format!("re-stat stale socket `{}`: {e}", sock.display()))?;
                    if (cur.st_mode & libc::S_IFMT) != libc::S_IFSOCK
                        || cur.st_uid != euid
                        || (cur.st_dev as u64) != probed_ident.dev
                        || (cur.st_ino as u64) != probed_ident.ino
                    {
                        return Err(format!(
                            "unix socket `{}` changed concurrently; refusing unlink",
                            sock.display()
                        ));
                    }
                    if unsafe { libc::unlinkat(parent_fd.as_raw_fd(), sock_c.as_ptr(), 0) } != 0 {
                        return Err(format!(
                            "remove stale unix socket `{}`: {}",
                            sock.display(),
                            std::io::Error::last_os_error()
                        ));
                    }
                }
                Ok(Err(err)) => {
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

    // Stage the bound socket inside a strictly private (`0700` / ACL mask `---`) temporary
    // subdirectory under `parent_fd` so NO peer can connect to the socket while `fchownat`,
    // `fchmodat`, and effective ACL verification run, then atomically `renameat` into place (#4).
    let mut stage_created: Option<(CString, PathBuf, std::fs::File)> = None;
    for _ in 0..32 {
        let seq = SOCKET_STAGE_SEQ.fetch_add(1, Ordering::Relaxed);
        let stage_name = format!(
            ".cs-{:04x}{:04x}",
            std::process::id() & 0xffff,
            (now_epoch_ms() ^ seq.wrapping_mul(0x9e37_79b9)) & 0xffff
        );
        let stage_c = CString::new(stage_name.as_bytes())
            .map_err(|_| "NUL in socket staging dir name".to_owned())?;
        if unsafe { libc::mkdirat(parent_fd.as_raw_fd(), stage_c.as_ptr(), 0o700) } == 0 {
            let stage_raw = unsafe {
                libc::openat(
                    parent_fd.as_raw_fd(),
                    stage_c.as_ptr(),
                    libc::O_RDONLY | libc::O_DIRECTORY | libc::O_NOFOLLOW | libc::O_CLOEXEC,
                )
            };
            if stage_raw < 0 {
                let err = std::io::Error::last_os_error();
                let _ = unsafe {
                    libc::unlinkat(parent_fd.as_raw_fd(), stage_c.as_ptr(), libc::AT_REMOVEDIR)
                };
                return Err(format!(
                    "open socket staging directory under `{}`: {err}",
                    parent_dir.display()
                ));
            }
            let stage_fd = unsafe { std::fs::File::from_raw_fd(stage_raw) };
            stage_created = Some((stage_c, parent_dir.join(stage_name), stage_fd));
            break;
        }
        let err = std::io::Error::last_os_error();
        if err.raw_os_error() != Some(libc::EEXIST) {
            return Err(format!(
                "create socket staging directory under `{}`: {err}",
                parent_dir.display()
            ));
        }
    }
    let (stage_c, stage_path, stage_fd) = stage_created.ok_or_else(|| {
        format!(
            "failed to allocate unique socket staging directory under `{}`",
            parent_dir.display()
        )
    })?;

    // Bind a short fixed basename `"s"` inside the private staging directory so long configured
    // socket basenames never exceed `sockaddr_un` limits during staging (#4).
    let stage_sock_c = c"s";
    let mut stage_guard = SocketStageDirGuard {
        parent_fd: &parent_fd,
        stage_fd: &stage_fd,
        stage_c: &stage_c,
        stage_sock_c,
        active: true,
    };

    vela_fs::fs_security::verify_socket_staging_dir_fd(&stage_fd, &stage_path, socket_group_gid)
        .map_err(|e| format!("verify socket staging dir for `{}`: {e}", sock.display()))?;

    let stage_sock_fallback = stage_path.join("s");
    let anchored_bind = anchored_unix_socket_path(
        stage_fd.as_raw_fd(),
        std::ffi::OsStr::new("s"),
        &stage_sock_fallback,
    );
    let listener = tokio::net::UnixListener::bind(&anchored_bind)
        .map_err(|e| format!("bind unix socket `{}`: {e}", sock.display()))?;

    let pre = fstatat_nofollow(stage_fd.as_raw_fd(), stage_sock_c)
        .map_err(|e| format!("stat staged unix socket `{}`: {e}", sock.display()))?;
    if (pre.st_mode & libc::S_IFMT) != libc::S_IFSOCK || pre.st_uid != euid {
        return Err(format!(
            "staged unix socket `{}` failed ownership/type verification before setup",
            sock.display()
        ));
    }
    #[allow(clippy::unnecessary_cast)]
    let ident = UnixSocketIdentity {
        dev: pre.st_dev as u64,
        ino: pre.st_ino as u64,
    };

    let sock_access = socket_group_gid.map_or(
        vela_fs::EvidenceAccess::Private,
        vela_fs::EvidenceAccess::ReaderGroup,
    );
    let read_staged_socket_acl = || -> Result<Option<vela_fs::fs_security::PosixAcl>, String> {
        #[cfg(target_os = "linux")]
        {
            let path_raw = unsafe {
                libc::openat(
                    stage_fd.as_raw_fd(),
                    stage_sock_c.as_ptr(),
                    libc::O_PATH | libc::O_NOFOLLOW | libc::O_CLOEXEC,
                )
            };
            if path_raw < 0 {
                return Err(format!(
                    "open O_PATH descriptor for unix socket `{}`: {}",
                    sock.display(),
                    std::io::Error::last_os_error()
                ));
            }
            let path_fd = unsafe { std::fs::File::from_raw_fd(path_raw) };
            let mut st: libc::stat = unsafe { std::mem::zeroed() };
            if unsafe { libc::fstat(path_fd.as_raw_fd(), &raw mut st) } != 0 {
                return Err(format!(
                    "fstat O_PATH unix socket `{}`: {}",
                    sock.display(),
                    std::io::Error::last_os_error()
                ));
            }
            #[allow(clippy::unnecessary_cast)]
            if (st.st_mode & libc::S_IFMT) != libc::S_IFSOCK
                || st.st_uid != euid
                || (st.st_dev as u64) != ident.dev
                || (st.st_ino as u64) != ident.ino
            {
                return Err(format!(
                    "staged unix socket `{}` changed identity before ACL verification",
                    sock.display()
                ));
            }
            vela_fs::fs_security::read_path_fd_posix_acl_access(path_fd.as_raw_fd(), sock_access)
                .map_err(|e| format!("read POSIX ACL on unix socket `{}`: {e}", sock.display()))
        }
        #[cfg(not(target_os = "linux"))]
        {
            vela_fs::fs_security::enforce_acl_verification_support(false, sock_access).map_err(
                |e| format!("verify POSIX ACL on unix socket `{}`: {e}", sock.display()),
            )?;
            Ok(None)
        }
    };

    let initial_acl = read_staged_socket_acl()?;

    if let Some(gid) = socket_group_gid
        && unsafe {
            libc::fchownat(
                stage_fd.as_raw_fd(),
                stage_sock_c.as_ptr(),
                libc::uid_t::MAX,
                gid as libc::gid_t,
                libc::AT_SYMLINK_NOFOLLOW,
            )
        } != 0
    {
        let err = std::io::Error::last_os_error();
        return Err(format!(
            "set group gid {gid} on staged unix socket `{}`: {err}",
            sock.display()
        ));
    }

    if initial_acl.is_some() {
        // NEVER call `fchmodat` on an ACL-bearing socket (which would raise ACL_MASK and could
        // activate masked named writers). Verify effective ACL as-is before publishing (#1).
        let post = fstatat_nofollow(stage_fd.as_raw_fd(), stage_sock_c)
            .map_err(|e| format!("re-stat ACL-bearing unix socket `{}`: {e}", sock.display()))?;
        let Some(post_acl) = read_staged_socket_acl()? else {
            return Err(format!(
                "unix socket `{}` ACL disappeared during verification",
                sock.display()
            ));
        };
        #[allow(clippy::unnecessary_cast)]
        if (post.st_mode & libc::S_IFMT) != libc::S_IFSOCK
            || post.st_uid != euid
            || (post.st_dev as u64) != ident.dev
            || (post.st_ino as u64) != ident.ino
        {
            return Err(format!(
                "ACL-bearing unix socket `{}` failed identity verification before publish",
                sock.display()
            ));
        }
        if let Err(msg) = vela_fs::fs_security::validate_socket_access_acl(
            &post_acl,
            euid,
            post.st_gid,
            socket_group_gid,
        ) {
            return Err(format!("unix socket `{}`: {msg}", sock.display()));
        }
    } else {
        let target_mode: libc::mode_t = if socket_group_gid.is_some() {
            0o660
        } else {
            0o600
        };
        if unsafe { libc::fchmodat(stage_fd.as_raw_fd(), stage_sock_c.as_ptr(), target_mode, 0) }
            != 0
        {
            let err = std::io::Error::last_os_error();
            return Err(format!(
                "set permissions {:04o} on staged unix socket `{}`: {err}",
                target_mode,
                sock.display()
            ));
        }
        let post = fstatat_nofollow(stage_fd.as_raw_fd(), stage_sock_c)
            .map_err(|e| format!("re-stat staged unix socket `{}`: {e}", sock.display()))?;
        if read_staged_socket_acl()?.is_some() {
            return Err(format!(
                "unix socket `{}` acquired unexpected POSIX ACL during setup",
                sock.display()
            ));
        }
        let gid_ok = socket_group_gid.is_none_or(|gid| post.st_gid == gid);
        #[allow(clippy::unnecessary_cast)]
        if (post.st_mode & libc::S_IFMT) != libc::S_IFSOCK
            || post.st_uid != euid
            || !gid_ok
            || (post.st_mode & 0o7777) != target_mode
            || (post.st_dev as u64) != ident.dev
            || (post.st_ino as u64) != ident.ino
        {
            return Err(format!(
                "staged unix socket `{}` failed ownership/mode verification before publish (uid={}, gid={}, mode={:04o})",
                sock.display(),
                post.st_uid,
                post.st_gid,
                post.st_mode & 0o7777
            ));
        }
    }

    // Atomically expose the already-configured, already-verified listening socket at its final
    // configured basename inside `parent_fd`, never replacing an existing entry (#3, #4).
    publish_staged_socket_noreplace(
        stage_fd.as_raw_fd(),
        stage_sock_c,
        parent_fd.as_raw_fd(),
        &sock_c,
    )
    .map_err(|err| format!("publish unix socket `{}`: {err}", sock.display()))?;
    let _ = unsafe { libc::unlinkat(parent_fd.as_raw_fd(), stage_c.as_ptr(), libc::AT_REMOVEDIR) };
    stage_guard.active = false;
    drop(stage_guard);
    drop(stage_fd);
    let _ = parent_fd.sync_all();
    drop(lock_file);
    Ok((listener, sock.to_path_buf(), ident))
}

#[cfg(unix)]
fn anchored_unix_socket_path(
    parent_fd: std::os::unix::io::RawFd,
    sock_name: &std::ffi::OsStr,
    fallback_sock: &Path,
) -> PathBuf {
    #[cfg(target_os = "linux")]
    {
        let proc_dir = PathBuf::from(format!("/proc/self/fd/{parent_fd}"));
        if proc_dir.exists() {
            let anchored = proc_dir.join(sock_name);
            if anchored.as_os_str().len() < 104 {
                return anchored;
            }
        }
    }
    let _ = (parent_fd, sock_name);
    fallback_sock.to_path_buf()
}

#[cfg(unix)]
fn remove_unix_socket_if_owned(sock: &Path, expected: UnixSocketIdentity) {
    use std::ffi::CString;
    use std::os::unix::ffi::OsStrExt;
    use std::os::unix::io::{AsRawFd, FromRawFd};

    let parent_dir = match sock.parent() {
        Some(p) if !p.as_os_str().is_empty() => p,
        _ => Path::new("."),
    };
    let Some(sock_name) = sock.file_name() else {
        return;
    };
    let Ok(sock_c) = CString::new(sock_name.as_bytes()) else {
        return;
    };
    let mut lock_os = sock_name.to_os_string();
    lock_os.push(".lock");
    let Ok(lock_c) = CString::new(lock_os.as_bytes()) else {
        return;
    };
    let Ok(parent_fd) = pin_trusted_socket_parent(parent_dir, false) else {
        return;
    };
    let euid = unsafe { libc::geteuid() };
    let lock_raw_fd = unsafe {
        libc::openat(
            parent_fd.as_raw_fd(),
            lock_c.as_ptr(),
            libc::O_RDWR | libc::O_CREAT | libc::O_NOFOLLOW | libc::O_NONBLOCK | libc::O_CLOEXEC,
            0o600 as libc::c_uint,
        )
    };
    if lock_raw_fd < 0 {
        return;
    }
    let lock_file = unsafe { std::fs::File::from_raw_fd(lock_raw_fd) };
    if lock_file.try_lock().is_err() {
        return;
    }
    #[allow(clippy::unnecessary_cast)]
    if let Ok(st) = fstatat_nofollow(parent_fd.as_raw_fd(), &sock_c)
        && (st.st_mode & libc::S_IFMT) == libc::S_IFSOCK
        && st.st_uid == euid
        && (st.st_dev as u64) == expected.dev
        && (st.st_ino as u64) == expected.ino
    {
        let _ = unsafe { libc::unlinkat(parent_fd.as_raw_fd(), sock_c.as_ptr(), 0) };
    }
    drop(lock_file);
}

async fn handle_request(
    state: Arc<AppState>,
    transport: IngressTransport,
    req: Request<Incoming>,
) -> Response<Full<Bytes>> {
    let method = req.method().clone();
    let path = req.uri().path().to_owned();
    if !state.accepting.load(Ordering::Acquire) {
        if method == Method::POST
            && matches!(path.as_str(), "/v1/logs" | "/v1/metrics" | "/v1/traces")
        {
            let is_json = req
                .headers()
                .get(header::CONTENT_TYPE)
                .and_then(|v| v.to_str().ok())
                .is_some_and(|ct| ct.to_ascii_lowercase().starts_with("application/json"));
            return otlp_error_response(
                is_json,
                StatusCode::SERVICE_UNAVAILABLE,
                RPC_UNAVAILABLE,
                "server shutting down",
                true,
            );
        }
        let mut resp = plain_response(StatusCode::SERVICE_UNAVAILABLE, "server shutting down");
        resp.headers_mut()
            .insert(header::RETRY_AFTER, HeaderValue::from_static("1"));
        return resp;
    }
    let req_guard = CounterGuard::enter(&state.active_requests, &state.requests_drained);
    match (method, path.as_str()) {
        (Method::GET, "/healthz") => json_response(StatusCode::OK, &state.manager.health()),
        (Method::GET, "/stats") => handle_stats(&state).await,
        (Method::POST, "/v1/logs") => {
            handle_otlp(&state, transport, req, SignalPath::Logs, req_guard).await
        }
        (Method::POST, "/v1/metrics") => {
            handle_otlp(&state, transport, req, SignalPath::Metrics, req_guard).await
        }
        (Method::POST, "/v1/traces") => {
            handle_otlp(&state, transport, req, SignalPath::Traces, req_guard).await
        }
        _ => plain_response(StatusCode::NOT_FOUND, "not found"),
    }
}

/// Serve `/stats` with live counters and `synced_through` watermarks. Only the disk scan is
/// cached: pullers poll this for every batch, so a request never waits for a scan once one has
/// completed. A detached singleflight task refreshes an expired scan, so cancelling an HTTP
/// request never cancels it or spawns duplicates (#17).
async fn handle_stats(state: &AppState) -> Response<Full<Bytes>> {
    let (cached, mut rx) = {
        let mut guard = state
            .stats_state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let cached = guard.cached.map(|(_, disk)| disk);
        let expired = guard
            .cached
            .is_none_or(|(at, _)| at.elapsed() >= DISK_STATS_TTL);
        if expired && guard.in_flight.is_none() {
            let (tx, rx) = watch::channel(None);
            guard.in_flight = Some(rx);
            let stats_state = Arc::clone(&state.stats_state);
            let mgr = Arc::clone(&state.manager);
            tokio::spawn(async move {
                let result = tokio::task::spawn_blocking(move || mgr.scan_disk_stats())
                    .await
                    .map_err(|_| ());
                {
                    let mut st = stats_state
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner);
                    if let Ok(disk) = result {
                        st.cached = Some((tokio::time::Instant::now(), disk));
                    }
                    st.in_flight = None;
                }
                let _ = tx.send(Some(result));
            });
        }
        (cached, guard.in_flight.clone())
    };

    let mut disk = cached;
    if disk.is_none()
        && let Some(rx) = &mut rx
        && rx.wait_for(Option::is_some).await.is_ok()
    {
        disk = rx.borrow().and_then(Result::ok);
    }
    match disk {
        Some(disk) => json_response(StatusCode::OK, &state.manager.stats_with_disk(disk)),
        None => plain_response(StatusCode::SERVICE_UNAVAILABLE, "stats refresh failed"),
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

/// How much memory one request may use.
#[derive(Clone, Copy)]
pub(crate) struct RequestMemory {
    expand_cap: usize,
    decoded_cap: usize,
    pub(crate) total: usize,
}

pub(crate) fn request_memory(
    max_request_bytes: usize,
    wire_bytes: usize,
    is_gzip: bool,
    is_json: bool,
) -> RequestMemory {
    let wire_cap = wire_bytes.max(PERMIT_UNIT_BYTES).min(max_request_bytes);
    let expand_cap = max_request_bytes.saturating_mul(4).min(16 * 1024 * 1024);
    let decoded_cap = if is_gzip {
        expand_cap.saturating_mul(2)
    } else {
        // Decoding charges for heap structures, not only for wire bytes. Short attributes
        // cost about 3-12x their size on the wire in Protobuf and in JSON. A lower factor
        // rejects the tail of ordinary batches. Stay within the pre-budgeted per-request
        // ceiling (`expand_cap * 2`, max 16 MiB).
        wire_cap
            .saturating_mul(12)
            .min(expand_cap.saturating_mul(2))
    }
    .clamp(256 * 1024, MAX_DECODED_BYTES);
    // Account for overlapping live buffers (#12):
    // - Multi-frame collection can hold chunks + contiguous wire bytes (`wire_cap * 2`).
    // - JSON decoding retains the bounded JSON tree alongside the decoded output (`decoded_cap * 2`).
    let decode_peak = if is_json {
        decoded_cap.saturating_mul(2)
    } else {
        decoded_cap
    };
    let wire_peak = wire_cap.saturating_mul(2);
    let total = if is_gzip {
        wire_peak
            .saturating_add(expand_cap)
            .max(expand_cap.saturating_add(decode_peak))
    } else {
        wire_peak.saturating_add(decode_peak)
    };
    RequestMemory {
        expand_cap,
        decoded_cap,
        total,
    }
}

enum Failed {
    /// Send the same request again later.
    Later(Refused),
    Final(StatusCode, i32, String),
}

/// Read what is left of a request without keeping it. If the connection closed
/// earlier, the sender would see a reset instead of the answer, and could give
/// up instead of sending the request again.
async fn discard_body(mut body: Incoming, max_bytes: usize) {
    let mut left = max_bytes;
    let _ = tokio::time::timeout(BODY_READ_TIMEOUT, async {
        while left > 0
            && let Some(Ok(frame)) = body.frame().await
        {
            left = left.saturating_sub(frame.data_ref().map_or(0, Bytes::len));
        }
    })
    .await;
}

/// Ask for the whole request again later.
fn refuse(is_json: bool, refused: Refused) -> Response<Full<Bytes>> {
    let (status, code, msg, wait) = match refused {
        Refused::Memory => (
            StatusCode::SERVICE_UNAVAILABLE,
            RPC_UNAVAILABLE,
            "limits.max_memory_bytes reached",
            Duration::ZERO,
        ),
        Refused::Ingest(wait) => (
            StatusCode::TOO_MANY_REQUESTS,
            RPC_RESOURCE_EXHAUSTED,
            "limits.max_ingest_bytes_per_sec reached",
            wait,
        ),
        Refused::Write(wait) => (
            StatusCode::TOO_MANY_REQUESTS,
            RPC_RESOURCE_EXHAUSTED,
            "limits.max_write_bytes_per_sec reached",
            wait,
        ),
    };
    let mut response = otlp_error_response(is_json, status, code, msg, true);
    let seconds = wait.as_secs_f64().ceil().max(1.0) as u64;
    response
        .headers_mut()
        .insert(header::RETRY_AFTER, HeaderValue::from(seconds));
    response
}

#[allow(clippy::too_many_lines)]
async fn handle_otlp(
    state: &AppState,
    transport: IngressTransport,
    req: Request<Incoming>,
    signal: SignalPath,
    req_guard: CounterGuard,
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
        return otlp_error_response(
            false,
            StatusCode::UNSUPPORTED_MEDIA_TYPE,
            RPC_INVALID_ARGUMENT,
            "expected application/x-protobuf or application/json",
            false,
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
            return otlp_error_response(
                is_json,
                StatusCode::UNSUPPORTED_MEDIA_TYPE,
                RPC_INVALID_ARGUMENT,
                "unsupported Content-Encoding; only identity and gzip are supported",
                false,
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
        return otlp_error_response(
            is_json,
            StatusCode::PAYLOAD_TOO_LARGE,
            RPC_INVALID_ARGUMENT,
            "request body exceeds limit",
            false,
        );
    }

    // Reserve aggregate in-flight memory budget covering simultaneously live wire, expanded,
    // and decoded buffers BEFORE collecting the body (#2).
    let RequestMemory {
        expand_cap,
        decoded_cap,
        total: reserve_bytes,
    } = request_memory(
        state.max_request_bytes,
        declared_len.unwrap_or(state.max_request_bytes),
        is_gzip,
        is_json,
    );
    let reserve_units =
        u32::try_from(reserve_bytes.div_ceil(PERMIT_UNIT_BYTES)).unwrap_or(u32::MAX);
    let Ok(budget_permit) =
        Arc::clone(&state.body_budget_kib).try_acquire_many_owned(reserve_units)
    else {
        discard_body(req.into_body(), state.max_request_bytes).await;
        return otlp_error_response(
            is_json,
            StatusCode::SERVICE_UNAVAILABLE,
            RPC_UNAVAILABLE,
            "server busy: in-flight memory budget exhausted",
            true,
        );
    };
    let limits = &state.manager.limits;
    let memory = match limits.hold_memory(reserve_bytes) {
        Ok(memory) => memory,
        Err(refused) => {
            discard_body(req.into_body(), state.max_request_bytes).await;
            return refuse(is_json, refused);
        }
    };
    if let Some(len) = declared_len
        && let Err(refused) = limits.receive(len)
    {
        discard_body(req.into_body(), state.max_request_bytes).await;
        return refuse(is_json, refused);
    }

    let collected = match tokio::time::timeout(
        BODY_READ_TIMEOUT,
        read_body_bounded(req.into_body(), state.max_request_bytes, declared_len),
    )
    .await
    {
        Ok(Ok(bytes)) => bytes,
        Ok(Err(BodyReadError::TooLarge)) => {
            return otlp_error_response(
                is_json,
                StatusCode::PAYLOAD_TOO_LARGE,
                RPC_INVALID_ARGUMENT,
                "request body exceeds limit",
                false,
            );
        }
        Ok(Err(BodyReadError::Read)) => {
            return otlp_error_response(
                is_json,
                StatusCode::BAD_REQUEST,
                RPC_INVALID_ARGUMENT,
                "failed to read request body",
                false,
            );
        }
        Err(_) => {
            return otlp_error_response(
                is_json,
                StatusCode::REQUEST_TIMEOUT,
                RPC_DEADLINE_EXCEEDED,
                "request body read timed out",
                false,
            );
        }
    };

    if declared_len.is_none()
        && let Err(refused) = limits.receive(collected.len())
    {
        return refuse(is_json, refused);
    }
    limits.received(collected.len());

    // Writers, sync and reclamation never need one of these slots.
    let slot = match &state.request_slots {
        Some(slots) => {
            if slots.available_permits() == 0 {
                limits.waited_for_thread();
            }
            Arc::clone(slots).acquire_owned().await.ok()
        }
        None => None,
    };
    let limits = Arc::clone(limits);

    // Move BOTH `budget_permit` and `req_guard` into `spawn_blocking` so gzip expansion runs
    // off the Tokio runtime AND shutdown/admission wait until ingestion finishes (#2, #14).
    let received_ns = monotonic_received_ns();
    let mgr = Arc::clone(&state.manager);
    let ingest_res = tokio::task::spawn_blocking(move || {
        let _permit = (budget_permit, memory, slot, limits.work());
        let _guard = req_guard;

        let payload = if is_gzip {
            let expanded = match decompress_gzip_bounded(&collected, expand_cap) {
                Ok(bytes) => bytes,
                Err(DecompressError::TooLarge) => {
                    return Err(Failed::Final(
                        StatusCode::PAYLOAD_TOO_LARGE,
                        RPC_INVALID_ARGUMENT,
                        "decompressed gzip payload exceeds limit".to_owned(),
                    ));
                }
                Err(DecompressError::Invalid(msg)) => {
                    return Err(Failed::Final(
                        StatusCode::BAD_REQUEST,
                        RPC_INVALID_ARGUMENT,
                        msg,
                    ));
                }
            };
            drop(collected);
            PayloadBuf::Expanded(expanded)
        } else {
            PayloadBuf::Identity(collected)
        };
        // Nothing is visible yet, so the whole request can still come again.
        let _store = limits.store(payload.len()).map_err(Failed::Later)?;

        let map_decode_err = |err: DecodeError| match err {
            DecodeError::TooLarge => Failed::Final(
                StatusCode::PAYLOAD_TOO_LARGE,
                RPC_INVALID_ARGUMENT,
                "decoded OTLP payload exceeds memory limit".to_owned(),
            ),
            other => Failed::Final(
                StatusCode::BAD_REQUEST,
                RPC_INVALID_ARGUMENT,
                other.to_string(),
            ),
        };

        match signal {
            SignalPath::Logs => {
                let unix = transport == IngressTransport::UnixSocket;
                if !is_json && !mgr.keeps_log_records() {
                    let decoded = decode_log_entries_protobuf(&payload, received_ns, decoded_cap)
                        .map_err(map_decode_err)?;
                    drop(payload);
                    mgr.record_log_decode_rejections(decoded.rejected);
                    let outcome = mgr.ingest_transport_logs(decoded.records, unix);
                    return Ok((decoded.rejected, outcome));
                }
                let decoded = if is_json {
                    let s = std::str::from_utf8(&payload).map_err(|_| {
                        Failed::Final(
                            StatusCode::BAD_REQUEST,
                            RPC_INVALID_ARGUMENT,
                            "invalid UTF-8".to_owned(),
                        )
                    })?;
                    decode_logs_json_request_with_budget(s, received_ns, decoded_cap)
                        .map_err(map_decode_err)?
                } else {
                    decode_logs_protobuf_with_budget(&payload, received_ns, decoded_cap)
                        .map_err(map_decode_err)?
                };
                drop(payload);
                mgr.record_log_decode_rejections(decoded.rejected);
                let outcome = mgr.ingest_transport_logs(decoded.records, unix);
                Ok((decoded.rejected, outcome))
            }
            SignalPath::Metrics => {
                let result = if is_json {
                    std::str::from_utf8(&payload)
                        .map_err(|_| DecodeError::Malformed)
                        .and_then(|s| decode_metrics_json_with_budget(s, received_ns, decoded_cap))
                } else {
                    decode_metrics_protobuf_with_budget(&payload, received_ns, decoded_cap)
                };
                let decoded = match result {
                    Ok(decoded) => decoded,
                    Err(error) => {
                        // No trustworthy point count or service can be extracted.
                        let loss = mgr.record_malformed_metrics(received_ns);
                        if loss.nonretryable_storage_failure || loss.retryable_storage_failure {
                            return Ok((0, loss));
                        }
                        return Err(map_decode_err(error));
                    }
                };
                drop(payload);
                mgr.record_metric_decode_rejections(decoded.rejected);
                Ok((
                    decoded.rejected,
                    mgr.ingest_decoded_metrics(decoded, received_ns),
                ))
            }
            SignalPath::Traces => {
                let decoded = if is_json {
                    let s = std::str::from_utf8(&payload).map_err(|_| {
                        Failed::Final(
                            StatusCode::BAD_REQUEST,
                            RPC_INVALID_ARGUMENT,
                            "invalid UTF-8".to_owned(),
                        )
                    })?;
                    decode_traces_json_with_budget(s, received_ns, decoded_cap)
                        .map_err(map_decode_err)?
                } else {
                    decode_traces_protobuf_with_budget(&payload, received_ns, decoded_cap)
                        .map_err(map_decode_err)?
                };
                drop(payload);
                mgr.record_trace_decode_rejections(decoded.rejected);
                Ok((decoded.rejected, mgr.ingest_traces(decoded.spans)))
            }
        }
    })
    .await;

    let (decode_rejected, outcome) = match ingest_res {
        Ok(Ok(pair)) => pair,
        Ok(Err(Failed::Later(refused))) => return refuse(is_json, refused),
        Ok(Err(Failed::Final(status, rpc_code, msg))) => {
            return otlp_error_response(is_json, status, rpc_code, &msg, false);
        }
        // Some of it may be stored, so the sender must not repeat it.
        Err(_) => {
            return otlp_error_response(
                is_json,
                StatusCode::INTERNAL_SERVER_ERROR,
                RPC_INTERNAL,
                "ingest worker failed, the request may be stored in part",
                false,
            );
        }
    };

    build_otlp_response(signal, transport, is_json, decode_rejected, &outcome)
}

fn build_otlp_response(
    signal: SignalPath,
    transport: IngressTransport,
    is_json: bool,
    decode_rejected: u64,
    outcome: &IngestOutcome,
) -> Response<Full<Bytes>> {
    // If any delta from this request already became visible on disk (e.g. directory sync failed
    // after rename or a later loss-ledger write failed after a sibling bucket committed), return
    // NON-retryable HTTP 500 (OTLP INTERNAL) so OTLP exporters never retry and double-count
    // committed sums/histograms while still failing the request (R11#1).
    if outcome.nonretryable_storage_failure {
        let msg = outcome
            .error_message
            .as_deref()
            .unwrap_or("local telemetry storage durability error after visible update");
        return otlp_error_response(
            is_json,
            StatusCode::INTERNAL_SERVER_ERROR,
            RPC_INTERNAL,
            msg,
            false,
        );
    }

    // Full local storage failure with zero visible updates — OR a pre-commit loss-marker
    // failure before any bucket mutated disk — returns retryable 503 google.rpc.Status (R9#4, R11#1).
    if outcome.should_retry() {
        let msg = outcome
            .error_message
            .as_deref()
            .unwrap_or("local telemetry storage unavailable");
        return otlp_error_response(
            is_json,
            StatusCode::SERVICE_UNAVAILABLE,
            RPC_UNAVAILABLE,
            msg,
            true,
        );
    }

    let total_rejected = decode_rejected
        .saturating_add(outcome.rejected)
        .saturating_add(outcome.storage_failed);

    if total_rejected > 0 {
        let err_msg = outcome
            .error_message
            .as_deref()
            .unwrap_or(if decode_rejected > 0 {
                if matches!(signal, SignalPath::Metrics) {
                    "expected gauge, delta or cumulative sum, explicit or exponential histogram"
                } else {
                    "some items were rejected during OTLP decoding"
                }
            } else {
                "some items could not be ingested"
            });
        if is_json {
            // ProtoJSON encodes protobuf `int64` fields as decimal strings (R14#50).
            let body = serde_json::json!({
                "partialSuccess": {
                    signal.json_rejected_field(): total_rejected.to_string(),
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

    let mut resp = if is_json {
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
    };
    if matches!(signal, SignalPath::Metrics)
        && outcome.accepted > 0
        && let Some(p) = &outcome.metric_position
        && let Ok(header) = HeaderValue::from_str(&p.to_string())
    {
        resp.headers_mut().insert("vela-metric-position", header);
    }
    // Emit additive `Vela-Log-Position` header ONLY for fully accepted, single-stream,
    // non-overflow log batches arriving via the Unix pull socket (req-7m3q6v).
    if matches!(signal, SignalPath::Logs)
        && transport == IngressTransport::UnixSocket
        && outcome.accepted > 0
        && outcome.dropped_by_policy == 0
        && let Some(ref pos) = outcome.log_position
        && let Ok(val) = HeaderValue::from_str(&pos.to_header_value())
    {
        resp.headers_mut()
            .insert(header::HeaderName::from_static("vela-log-position"), val);
    }
    resp
}

/// Emit a compliant OTLP/HTTP `google.rpc.Status` error response in the request's encoding (#25).
fn otlp_error_response(
    is_json: bool,
    status: StatusCode,
    rpc_code: i32,
    msg: &str,
    retry_after: bool,
) -> Response<Full<Bytes>> {
    let mut resp = if is_json {
        let body = serde_json::json!({
            "code": rpc_code,
            "message": msg,
        });
        json_response(status, &body)
    } else {
        let bytes = encode_rpc_status_protobuf(rpc_code, msg);
        let mut r = Response::new(Full::new(Bytes::from(bytes)));
        *r.status_mut() = status;
        r.headers_mut().insert(
            header::CONTENT_TYPE,
            HeaderValue::from_static("application/x-protobuf"),
        );
        r
    };
    if retry_after {
        resp.headers_mut()
            .insert(header::RETRY_AFTER, HeaderValue::from_static("1"));
    }
    resp
}

enum DecompressError {
    TooLarge,
    Invalid(String),
}

enum BodyReadError {
    TooLarge,
    Read,
}

/// Read an HTTP request body frame-by-frame into a single capacity-bounded buffer,
/// dropping each incoming frame immediately so fragmented bodies cannot multiply heap
/// overhead past the ingress reservation (#3).
async fn read_body_bounded(
    mut body: Incoming,
    max_bytes: usize,
    declared_len: Option<usize>,
) -> Result<Bytes, BodyReadError> {
    let init_cap = declared_len.unwrap_or(0).min(max_bytes).min(64 * 1024);
    let mut out = Vec::with_capacity(init_cap);
    while let Some(frame_res) = body.frame().await {
        let frame = frame_res.map_err(|_| BodyReadError::Read)?;
        if let Ok(data) = frame.into_data() {
            let next_len = out.len().saturating_add(data.len());
            if next_len > max_bytes {
                return Err(BodyReadError::TooLarge);
            }
            if out.capacity() < next_len {
                let target = next_len
                    .max(out.capacity().saturating_mul(2))
                    .min(max_bytes);
                out.reserve_exact(target.saturating_sub(out.len()));
            }
            out.extend_from_slice(&data);
        }
    }
    Ok(Bytes::from(out))
}

fn decompress_gzip_bounded(input: &[u8], cap: usize) -> Result<Vec<u8>, DecompressError> {
    let mut decoder = MultiGzDecoder::new(input);
    let mut out = Vec::with_capacity(input.len().min(cap));
    let mut chunk = [0_u8; 16 * 1024];
    loop {
        let n = decoder
            .read(&mut chunk)
            .map_err(|e| DecompressError::Invalid(format!("invalid gzip payload: {e}")))?;
        if n == 0 {
            break;
        }
        let next_len = out.len().saturating_add(n);
        if next_len > cap {
            return Err(DecompressError::TooLarge);
        }
        // Grow strictly within `cap` instead of letting Vec double past the memory budget (#12).
        if out.capacity() < next_len {
            let target = next_len.max(out.capacity().saturating_mul(2)).min(cap);
            out.reserve_exact(target.saturating_sub(out.len()));
        }
        out.extend_from_slice(&chunk[..n]);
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

/// Receive time for an accepted request. It never goes backwards in this
/// process, so a continuation cursor's `as_of_received_ns` cut is not undone
/// by a wall-clock step back.
fn monotonic_received_ns() -> u64 {
    static LAST: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let now = now_epoch_ms().saturating_mul(1_000_000);
    LAST.fetch_max(now, std::sync::atomic::Ordering::Relaxed)
        .max(now)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::{
        ServerConfig, SignalsConfig, StorageConfig, TraceMode, TracesSignalConfig,
    };
    use crate::store_manager::{HealthResponse, StatsResponse};
    use vela_core::{Definition, LogRecord, Number, QuerySpec};

    use flate2::Compression;
    use flate2::write::GzEncoder;
    use std::io::Write;
    use vela_otlp::{
        AggregationTemporality, OtlpMetricData, OtlpMetricPoint, encode_logs_protobuf,
        encode_metrics_protobuf,
    };

    #[test]
    fn red_timer_overflow_ack_and_shutdown_flush() {
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let dir = std::env::temp_dir().join(format!("vela-red-http-{}", std::process::id()));
            let _ = std::fs::remove_dir_all(&dir);
            let mut cfg: VelaConfig = toml::from_str(
                r"
                machine='example'
                [server]
                http_listen='127.0.0.1:0'
                [signals.traces]
                mode='errors_slow'
                [signals.traces.red_metrics]
                enabled=true
                flush_interval='50ms'
                max_series_per_service=32
            ",
            )
            .unwrap();
            cfg.storage.data_dir = dir.clone();
            let srv = start_server(&cfg, None).await.unwrap();
            let url = format!("http://{}/v1/traces", srv.http_addr.unwrap());
            let spans = (0..18)
                .map(|i| {
                    serde_json::json!({
                        "traceId":"01".repeat(16),"spanId":format!("{:016x}",i+1),
                        "name":"call","kind":i/3,"status":{"code":i%3}
                    })
                })
                .collect::<Vec<_>>();
            let body =
                serde_json::json!({"resourceSpans":[{"scopeSpans":[{"spans":spans}]}]}).to_string();
            let send = || {
                let r = ureq::post(&url)
                    .header("Content-Type", "application/json")
                    .send(body.as_str())
                    .unwrap();
                assert_eq!(r.status(), 200);
                assert!(!r.headers().contains_key("retry-after"));
            };
            send();
            let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
            while srv.manager.stats().ingest.metrics_dropped < 2 {
                assert!(tokio::time::Instant::now() < deadline);
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            send();
            assert!(srv.shutdown().await.drained_cleanly);
            let snap = vela_fs::raw::read_raw(&dir, 0, u64::MAX);
            assert!(snap.losses.iter().any(|l| l.cause.contains("RED")));
            assert!(
                snap.records
                    .iter()
                    .any(|r| r.sample.value == vela_core::raw::SampleValue::Int(2))
            );
            std::fs::remove_dir_all(dir).unwrap();
        });
    }
    #[test]
    fn metric_http_retryability_matches_publication_state() {
        for visible in [false, true] {
            let outcome = IngestOutcome {
                storage_failed: 1,
                retryable_storage_failure: !visible,
                nonretryable_storage_failure: visible,
                ..IngestOutcome::default()
            };
            for json in [true, false] {
                let response = build_otlp_response(
                    SignalPath::Metrics,
                    IngressTransport::Tcp,
                    json,
                    0,
                    &outcome,
                );
                assert_eq!(response.status(), if visible { 500 } else { 503 });
                assert_eq!(
                    response.headers().contains_key(header::RETRY_AFTER),
                    !visible
                );
                assert!(!response.headers().contains_key("vela-metric-position"));
            }
        }
    }

    #[test]
    fn otlp_http_ingests_protobuf_json_gzip_and_metrics_are_readable_offline() {
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let dir = std::env::temp_dir().join(format!("vela-serve-test-{}", std::process::id()));
            let _ = std::fs::remove_dir_all(&dir);
            let cfg = VelaConfig {
                limits: crate::limits::LimitsConfig::default(),
                compute: vela_compute::ComputeConfig::default(),
                machine: "test-host".into(),
                server: ServerConfig {
                    http_listen: Some("127.0.0.1:0".into()),
                    allow_non_loopback: false,
                    unix_socket: None,
                    unix_socket_group: None,
                    max_request_bytes: "1 MiB".into(),
                    ..ServerConfig::default()
                },
                storage: StorageConfig {
                    data_dir: dir.clone(),
                    global_max_bytes: "64 MiB".into(),
                    max_streams: 16,
                    reader_group: None,
                },
                signals: SignalsConfig {
                    traces: TracesSignalConfig {
                        mode: TraceMode::ErrorsSlow,
                        slow_threshold_ms: 500,
                        ..TracesSignalConfig::default()
                    },
                    ..SignalsConfig::default()
                },
                streams: Vec::new(),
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
redaction:None,
                time_unix_nano: Some(1_700_000_000_000_000_000),
                observed_time_unix_nano: None,
                received_unix_nano: 1_700_000_000_000_000_000,
                res: None,
                vela_service_id: None,
                severity_number: Some(17),
                severity_text: Some("ERROR".into()),
                body: Some(serde_json::json!("payment failed")),
                attributes: serde_json::Map::new(),
                dropped_attributes_count: 0,
                trace_id: Some("0102030405060708090a0b0c0d0e0f10".into()),
                span_id: Some("0102030405060708".into()),
                flags: 0,
                event_name: Some("payment.failed".into()),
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

            // 3. Delta Sum & Gauge metrics -> verify the durable raw prefix offline.
            let ts_base = (now_epoch_ms() / 60_000) * 60_000 * 1_000_000 + 10_000_000_000;
            let pts = vec![
                OtlpMetricPoint {
                    service: Arc::from("payments"),
                    stream_fingerprint: Arc::from(""),
                    stream_identity: Arc::default(),
                    name: Arc::from("http.requests"),
                    unit: Arc::from("1"),
                    attributes: vela_otlp::Attributes::default(),
                    start_time_unix_nano: ts_base - 1_000_000_000,
                    has_explicit_time: true,
                    flags: 0,
                    received_unix_nano: 0,
                    time_unix_nano: ts_base,
                    data: OtlpMetricData::Sum {
                        value: Number::int(42),
                        temporality: AggregationTemporality::Delta,
                        is_monotonic: true,
                    },
                },
                OtlpMetricPoint {
                    service: Arc::from("payments"),
                    stream_fingerprint: Arc::from(""),
                    stream_identity: Arc::default(),
                    name: Arc::from("queue.depth"),
                    unit: Arc::from("1"),
                    attributes: vela_otlp::Attributes::default(),
                    start_time_unix_nano: ts_base,
                    has_explicit_time: true,
                    flags: 0,
                    received_unix_nano: 0,
                    time_unix_nano: ts_base + 5_000_000_000,
                    data: OtlpMetricData::Gauge(Number::int(7)),
                },
                OtlpMetricPoint {
                    service: Arc::from("payments"),
                    stream_fingerprint: Arc::from(""),
                    stream_identity: Arc::default(),
                    name: Arc::from("queue.depth"),
                    unit: Arc::from("1"),
                    attributes: vela_otlp::Attributes::default(),
                    start_time_unix_nano: ts_base,
                    has_explicit_time: true,
                    flags: 0,
                    received_unix_nano: 0,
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
            let receipt=rm.headers()["vela-metric-position"].to_str().unwrap();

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

            // 5. Verify non-2xx OTLP response returns google.rpc.Status JSON for JSON requests (#25).
            let bad_agent = ureq::Agent::config_builder()
                .http_status_as_error(false)
                .build()
                .new_agent();
            let bad = bad_agent
                .post(&format!("{base}/v1/logs"))
                .header("Content-Type", "application/json")
                .send("{not-json")
                .expect("post bad json");
            assert_eq!(bad.status(), 400);
            let bad_ct = bad
                .headers()
                .get("content-type")
                .and_then(|v| v.to_str().ok())
                .unwrap_or("");
            assert!(bad_ct.contains("application/json"), "ct={bad_ct}");
            let status_json: serde_json::Value = bad.into_body().read_json().expect("status json");
            assert_eq!(status_json["code"], 3);

            srv.manager.flush_all();

            // Verify logs query
            let (rows, _) = vela_fs::query_dir(dir.join("logs/payments"), &QuerySpec::default())
                .expect("query logs");
            assert_eq!(rows.len(), 1);
            assert_eq!(rows[0].msg, "payment failed");

            // Verify traces retained both slow child and its root span (2 kept, 1 dropped).
            let (trows, _) = vela_fs::query_dir(dir.join("traces/payments"), &QuerySpec::default())
                .expect("query traces");
            assert_eq!(trows.len(), 2);

            let snapshot = vela_fs::raw::read_raw(&dir, 0, u64::MAX);
            assert_eq!(snapshot.records.len(), 3, "{snapshot:?}");
            assert!(snapshot.records.iter().any(|r| r.sample.series.name.as_ref() == "http.requests"
                && r.sample.value == vela_core::raw::SampleValue::Int(42)));
            assert_eq!(snapshot.synced_through.unwrap().sequence, 3);
            assert!(!dir.join("metrics/otlp-payments").exists());
            // Verify /stats
            let st: StatsResponse = ureq::get(&format!("{base}/stats"))
                .call()
                .expect("stats")
                .into_body()
                .read_json()
                .expect("stats json");
            assert_eq!(st.ingest.logs_accepted, 1);
            assert_eq!(st.ingest.metrics_accepted, 3);
            let wm = st.storage.raw_synced_through.unwrap();
            assert_eq!(receipt, format!("{}:{}", wm.epoch, wm.sequence));
            let vector: serde_json::Value = serde_json::from_str(
                include_str!("../../../../spec/vectors/raw-metrics.json")
            ).unwrap();
            let partial = ureq::post(&format!("{base}/v1/metrics"))
                .header("Content-Type", "application/json")
                .send(vector["partial_request"].to_string().as_str()).unwrap();
            assert_eq!(partial.status(), 200);
            assert!(!partial.headers().contains_key("vela-metric-position"));
            let body: serde_json::Value = partial.into_body().read_json().unwrap();
            assert_eq!(body, vector["partial_response"]);
            let raw = vela_fs::raw::read_raw(&dir, 0, u64::MAX);
            assert_eq!(raw.losses.iter().map(|l| l.count).sum::<u64>(), 3);
            assert_eq!(raw.synced_through, Some(wm));
            assert_eq!(st.ingest.traces_accepted, 2);
            assert_eq!(st.ingest.traces_dropped_by_policy, 1);

            srv.shutdown().await;
            let _ = std::fs::remove_dir_all(&dir);
        });
    }
    #[derive(Default, Debug)]
    struct ParsedProp {
        types: Vec<String>,
        enum_vals: Vec<String>,
        ref_target: Option<String>,
        items_ref: Option<String>,
        items_types: Vec<String>,
    }

    #[derive(Default, Debug)]
    struct ParsedSchema {
        additional_false: bool,
        required: std::collections::BTreeSet<String>,
        properties: std::collections::BTreeMap<String, ParsedProp>,
    }

    fn parse_inline_list(raw: &str) -> Vec<String> {
        let t = raw.trim();
        if let Some(inner) = t.strip_prefix('[').and_then(|s| s.strip_suffix(']')) {
            inner
                .split(',')
                .map(|p| p.trim().trim_matches('"').trim_matches('\'').to_owned())
                .filter(|s| !s.is_empty())
                .collect()
        } else {
            vec![t.trim_matches('"').trim_matches('\'').to_owned()]
        }
    }

    fn parse_openapi_schemas(spec: &str) -> std::collections::BTreeMap<String, ParsedSchema> {
        let mut schemas: std::collections::BTreeMap<String, ParsedSchema> =
            std::collections::BTreeMap::new();
        let mut in_components = false;
        let mut in_schemas = false;
        let mut cur_schema: Option<String> = None;
        let mut cur_section: Option<&str> = None;
        let mut cur_prop: Option<String> = None;
        let mut in_items = false;

        for raw in spec.lines() {
            let trimmed = raw.trim();
            if trimmed.is_empty() || trimmed.starts_with('#') {
                continue;
            }
            let indent = raw.len() - raw.trim_start_matches(' ').len();
            if indent == 0 {
                in_components = trimmed == "components:";
                in_schemas = false;
                cur_schema = None;
                cur_section = None;
                cur_prop = None;
                in_items = false;
                continue;
            }
            if in_components && indent == 2 {
                in_schemas = trimmed == "schemas:";
                cur_schema = None;
                cur_section = None;
                cur_prop = None;
                in_items = false;
                continue;
            }
            if !in_schemas {
                continue;
            }
            if indent == 4
                && let Some(name) = trimmed.strip_suffix(':')
            {
                let name = name.trim().to_owned();
                schemas.entry(name.clone()).or_default();
                cur_schema = Some(name);
                cur_section = None;
                cur_prop = None;
                in_items = false;
                continue;
            }
            let Some(sc_name) = cur_schema.as_deref() else {
                continue;
            };
            let sc = schemas.get_mut(sc_name).expect("schema entry");
            if indent == 6 {
                cur_section = None;
                cur_prop = None;
                in_items = false;
                if trimmed == "additionalProperties: false" {
                    sc.additional_false = true;
                } else if trimmed == "required:" {
                    cur_section = Some("required");
                } else if trimmed == "properties:" {
                    cur_section = Some("properties");
                }
            } else if cur_section == Some("required") && indent == 8 {
                if let Some(req) = trimmed.strip_prefix("- ") {
                    sc.required
                        .insert(req.trim().trim_matches('"').trim_matches('\'').to_owned());
                }
            } else if cur_section == Some("properties") && indent == 8 {
                if let Some(prop_name) = trimmed.strip_suffix(':') {
                    let pname = prop_name.trim().to_owned();
                    sc.properties.entry(pname.clone()).or_default();
                    cur_prop = Some(pname);
                    in_items = false;
                }
            } else if cur_section == Some("properties") && indent == 10 {
                in_items = false;
                if let Some(pname) = cur_prop.as_deref()
                    && let Some(prop) = sc.properties.get_mut(pname)
                {
                    if trimmed == "items:" {
                        in_items = true;
                    } else if let Some((k, v)) = trimmed.split_once(':') {
                        let v_unquoted = v.trim().trim_matches('"').trim_matches('\'').to_owned();
                        match k.trim() {
                            "type" => prop.types = parse_inline_list(v),
                            "enum" => prop.enum_vals = parse_inline_list(v),
                            "$ref" => prop.ref_target = Some(v_unquoted),
                            _ => {}
                        }
                    }
                }
            } else if cur_section == Some("properties")
                && in_items
                && indent == 12
                && let Some(pname) = cur_prop.as_deref()
                && let Some(prop) = sc.properties.get_mut(pname)
                && let Some((k, v)) = trimmed.split_once(':')
            {
                let v_unquoted = v.trim().trim_matches('"').trim_matches('\'').to_owned();
                match k.trim() {
                    "type" => prop.items_types = parse_inline_list(v),
                    "$ref" => prop.items_ref = Some(v_unquoted),
                    _ => {}
                }
            }
        }
        schemas
    }

    fn resolve_schema_ref<'a>(
        schemas: &'a std::collections::BTreeMap<String, ParsedSchema>,
        ref_str: &str,
        path: &str,
    ) -> &'a ParsedSchema {
        let name = ref_str
            .strip_prefix("#/components/schemas/")
            .filter(|n| !n.is_empty() && !n.contains('/'))
            .unwrap_or_else(|| panic!("{path}: invalid $ref pointer `{ref_str}`"));
        schemas
            .get(name)
            .unwrap_or_else(|| panic!("{path}: unresolved $ref `{ref_str}`"))
    }

    fn assert_json_matches_schema(
        schemas: &std::collections::BTreeMap<String, ParsedSchema>,
        schema: &ParsedSchema,
        val: &serde_json::Value,
        path: &str,
    ) {
        let obj = val
            .as_object()
            .unwrap_or_else(|| panic!("{path}: expected JSON object, got {val:?}"));
        for req in &schema.required {
            assert!(
                obj.contains_key(req),
                "{path}: missing required key `{req}`"
            );
        }
        if schema.additional_false {
            for key in obj.keys() {
                assert!(
                    schema.properties.contains_key(key),
                    "{path}: unexpected extra key `{key}`"
                );
            }
        }
        for (key, v) in obj {
            if let Some(prop) = schema.properties.get(key) {
                assert_json_matches_prop(schemas, &format!("{path}.{key}"), v, prop);
            }
        }
    }

    fn assert_json_matches_prop(
        schemas: &std::collections::BTreeMap<String, ParsedSchema>,
        field: &str,
        val: &serde_json::Value,
        prop: &ParsedProp,
    ) {
        if let Some(ref_str) = prop.ref_target.as_deref() {
            let target = resolve_schema_ref(schemas, ref_str, field);
            assert_json_matches_schema(schemas, target, val, field);
            return;
        }
        assert!(
            !prop.types.is_empty(),
            "field `{field}` has neither `$ref` nor `type` in OpenAPI schema"
        );
        let ok = prop.types.iter().any(|ty| match ty.as_str() {
            "null" => val.is_null(),
            "integer" => val.is_i64() || val.is_u64(),
            "number" => val.is_number(),
            "string" => val.is_string(),
            "boolean" => val.is_boolean(),
            "array" => val.is_array(),
            "object" => val.is_object(),
            _ => false,
        });
        assert!(
            ok,
            "field `{field}` value {val:?} did not match OpenAPI types {:?}",
            prop.types
        );
        if !prop.enum_vals.is_empty()
            && let Some(s) = val.as_str()
        {
            assert!(
                prop.enum_vals.iter().any(|e| e == s),
                "field `{field}` value `{s}` not in OpenAPI enum {:?}",
                prop.enum_vals
            );
        }
        if let Some(arr) = val.as_array() {
            if let Some(item_ref) = prop.items_ref.as_deref() {
                let target = resolve_schema_ref(schemas, item_ref, &format!("{field}[]"));
                for (idx, elem) in arr.iter().enumerate() {
                    assert_json_matches_schema(schemas, target, elem, &format!("{field}[{idx}]"));
                }
            } else if !prop.items_types.is_empty() {
                let item_prop = ParsedProp {
                    types: prop.items_types.clone(),
                    ..ParsedProp::default()
                };
                for (idx, elem) in arr.iter().enumerate() {
                    assert_json_matches_prop(schemas, &format!("{field}[{idx}]"), elem, &item_prop);
                }
            }
        }
    }

    #[test]
    fn server_startup_initializes_persistent_node_id() {
        let dir = std::env::temp_dir().join(format!("vela-node-id-serve-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let cfg: VelaConfig = toml::from_str(&format!(
            "machine = 'test-host'\n[server]\nhttp_listen = '127.0.0.1:0'\n[storage]\ndata_dir = '{}'\n",
            dir.display()
        ))
        .unwrap();
        let node_file = dir.join(vela_fs::node_id::NODE_ID_FILE);
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let first = rt.block_on(async {
            let srv = start_server(&cfg, None).await.expect("start server");
            let id = std::fs::read_to_string(&node_file).expect("serve persists node-id");
            srv.shutdown().await;
            id
        });
        assert!(!first.trim().is_empty());
        assert_eq!(vela_fs::node_id::resolve(&dir).unwrap(), first.trim());
        // A restart keeps the persisted identity.
        rt.block_on(async {
            let srv = start_server(&cfg, None).await.expect("restart server");
            srv.shutdown().await;
        });
        assert_eq!(std::fs::read_to_string(&node_file).unwrap(), first);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn stats_response_with_configured_sink_matches_openapi_schema() {
        let spec_path =
            std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../../spec/openapi.yaml");
        let spec = std::fs::read_to_string(&spec_path).expect("read spec/openapi.yaml");
        let schemas = parse_openapi_schemas(&spec);
        for name in [
            "StatsResponse",
            "IngestStats",
            "StorageStats",
            "RemoteSinkStats",
            "LimitsStats",
            "LimitUse",
        ] {
            let sc = schemas
                .get(name)
                .unwrap_or_else(|| panic!("missing OpenAPI schema `{name}`"));
            assert!(
                sc.additional_false,
                "{name} must set additionalProperties: false"
            );
            assert!(!sc.properties.is_empty(), "{name} properties not parsed");
        }

        let mut limits = crate::limits::LimitsStats::default();
        limits.max_memory_bytes.limit = Some(1e8);
        limits.background_cpu_ratio.limit = Some(0.5);
        let stats = StatsResponse {
            limits,
            uptime_seconds: 12,
            ingest: crate::store_manager::IngestStats {
                logs_accepted: 10,
                logs_dropped: 1,
                metrics_accepted: 5,
                metrics_dropped: 2,
                traces_accepted: 3,
                traces_dropped_by_policy: 4,
                traces_dropped_overflow: 0,
            },
            storage: crate::store_manager::StorageStats {
                streams: 2,
                total_bytes: 4096,
                oldest_record_unix_ms: Some(1_796_000_000_000),
                actual_retention_hours: Some(1.5),
                write_errors: 0,
                raw_synced_through: None,
                synced_through: vec![crate::store_manager::StreamSyncPosition {
                    stream: "journal".into(),
                    epoch: "0123456789abcdef0123456789abcdef".into(),
                    generation: 1,
                    end_byte: 4096,
                }],
            },
            remote_sinks: vec![
                crate::store_manager::RemoteSinkStats {
                    name: "hook-prod".into(),
                    kind: "webhook".into(),
                    sent: 4,
                    retried: 1,
                    dropped: 0,
                    rejected: 2,
                    backlog: 0,
                    last_success_unix_ms: Some(1_796_000_000_000),
                    last_error: None,
                },
                crate::store_manager::RemoteSinkStats {
                    name: "hook-1".into(),
                    kind: "webhook".into(),
                    sent: 0,
                    retried: 0,
                    dropped: 1,
                    rejected: 0,
                    backlog: 0,
                    last_success_unix_ms: None,
                    last_error: Some("delivery failed".into()),
                },
            ],
        };
        let val = serde_json::to_value(&stats).expect("serialize stats");
        let root_schema = schemas.get("StatsResponse").expect("StatsResponse");
        assert_json_matches_schema(&schemas, root_schema, &val, "StatsResponse");
        assert_eq!(val["remote_sinks"][0]["rejected"].as_u64(), Some(2));
    }

    #[test]
    fn round14_empty_logs_json_string_partial_success_and_decode_drop_stats() {
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let dir = std::env::temp_dir().join(format!("vela-srv-r14-{}", std::process::id()));
            let _ = std::fs::remove_dir_all(&dir);
            std::fs::create_dir_all(&dir).unwrap();
            let cfg = VelaConfig {
                limits: crate::limits::LimitsConfig::default(),
                compute: vela_compute::ComputeConfig::default(),
                machine: "node-r14".into(),
                server: ServerConfig {
                    http_listen: Some("127.0.0.1:0".into()),
                    allow_non_loopback: false,
                    unix_socket: None,
                    unix_socket_group: None,
                    max_request_bytes: "1 MiB".into(),
                    ..ServerConfig::default()
                },
                storage: StorageConfig {
                    data_dir: dir.clone(),
                    global_max_bytes: "64 MiB".into(),
                    max_streams: 16,
                    reader_group: None,
                },
                signals: SignalsConfig::default(),
                streams: Vec::new(),
                remote: crate::config::RemoteConfig::default(),
            };
            let srv = start_server(&cfg, None).await.expect("start server");
            let addr = srv.http_addr.expect("http addr");
            let base = format!("http://{addr}");

            // R14#49: empty JSON `{}` at /v1/logs returns 200 OK.
            let resp_empty = ureq::post(&format!("{base}/v1/logs"))
                .header("content-type", "application/json")
                .send("{}")
                .expect("empty {} logs");
            assert_eq!(resp_empty.status(), 200);

            // R14#50 + R14#51: partial decode rejection emits ProtoJSON decimal string count and
            // increments /stats signals.logs.dropped.
            let bad_and_good = r#"{"resourceLogs":[{"scopeLogs":[{"logRecords":[{"body":{"stringValue":"ok"}},{"severityNumber":"not-a-number"}]}]}]}"#;
            let resp_partial = ureq::post(&format!("{base}/v1/logs"))
                .header("content-type", "application/json")
                .send(bad_and_good)
                .expect("partial logs");
            assert_eq!(resp_partial.status(), 200);
            let parsed: serde_json::Value = resp_partial.into_body().read_json().expect("json ack");
            assert_eq!(
                parsed["partialSuccess"]["rejectedLogRecords"],
                serde_json::Value::String("1".into()),
                "ProtoJSON int64 rejectedLogRecords must serialize as decimal string: {parsed}"
            );

            let stats_val: serde_json::Value = ureq::get(&format!("{base}/stats"))
                .call()
                .expect("stats")
                .into_body()
                .read_json()
                .expect("stats json");
            assert!(
                stats_val["ingest"]["logs_dropped"].as_u64().unwrap_or(0) >= 1,
                "decode rejections must increment signals.logs.dropped: {stats_val}"
            );

            srv.shutdown().await;
            let _ = std::fs::remove_dir_all(&dir);
        });
    }

    #[cfg(unix)]
    async fn unix_http_request(
        sock: &Path,
        method: &str,
        path: &str,
        content_type: Option<&str>,
        body: &[u8],
    ) -> (u16, std::collections::BTreeMap<String, String>, Vec<u8>) {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let mut stream = tokio::net::UnixStream::connect(sock)
            .await
            .expect("connect unix socket");
        let mut req = format!(
            "{method} {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\nContent-Length: {}\r\n",
            body.len()
        );
        if let Some(ct) = content_type {
            req.push_str("Content-Type: ");
            req.push_str(ct);
            req.push_str("\r\n");
        }
        req.push_str("\r\n");
        stream.write_all(req.as_bytes()).await.unwrap();
        if !body.is_empty() {
            stream.write_all(body).await.unwrap();
        }
        stream.flush().await.unwrap();
        let mut raw = Vec::new();
        stream.read_to_end(&mut raw).await.unwrap();
        let sep = raw
            .windows(4)
            .position(|w| w == b"\r\n\r\n")
            .expect("http header separator");
        let head = std::str::from_utf8(&raw[..sep]).unwrap();
        let body_bytes = raw[sep + 4..].to_vec();
        let mut lines = head.lines();
        let status_line = lines.next().expect("status line");
        let status: u16 = status_line
            .split_whitespace()
            .nth(1)
            .expect("status code")
            .parse()
            .unwrap();
        let mut headers = std::collections::BTreeMap::new();
        for line in lines {
            if let Some((k, v)) = line.split_once(':') {
                headers.insert(k.trim().to_ascii_lowercase(), v.trim().to_owned());
            }
        }
        (status, headers, body_bytes)
    }

    #[cfg(target_os = "linux")]
    fn test_assignable_groups() -> Vec<(u32, String)> {
        use std::ffi::CStr;
        let mut gids = vec![unsafe { libc::getegid() }];
        let count = unsafe { libc::getgroups(0, std::ptr::null_mut()) };
        if count > 0 {
            let mut extra = vec![0 as libc::gid_t; count as usize];
            let actual = unsafe { libc::getgroups(count, extra.as_mut_ptr()) };
            if actual > 0 {
                for g in &extra[..actual as usize] {
                    if !gids.contains(g) {
                        gids.push(*g);
                    }
                }
            }
        }
        let mut out = Vec::new();
        for gid in gids {
            let mut grp: libc::group = unsafe { std::mem::zeroed() };
            let mut buf = vec![0u8; 4096];
            let mut res: *mut libc::group = std::ptr::null_mut();
            let rc = unsafe {
                libc::getgrgid_r(
                    gid,
                    &raw mut grp,
                    buf.as_mut_ptr().cast::<libc::c_char>(),
                    buf.len(),
                    &raw mut res,
                )
            };
            if rc == 0
                && !res.is_null()
                && !grp.gr_name.is_null()
                && let Ok(name) = unsafe { CStr::from_ptr(grp.gr_name) }.to_str()
            {
                out.push((gid, name.to_owned()));
            }
        }
        out
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn pull_unix_socket_emits_log_position_receipt_and_stats_synced_through() {
        use crate::store_manager::{HEADER_LOG_POSITION, StreamSyncPosition};
        use std::os::unix::fs::{MetadataExt, PermissionsExt};

        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let groups = test_assignable_groups();
            assert!(!groups.is_empty());
            let (sock_gid, sock_group_name) = groups[0].clone();
            let reader_group_pair = groups.get(1).cloned();

            let base = std::env::temp_dir().join(format!(
                "vela-pull-sock-{}-{}",
                std::process::id(),
                now_epoch_ms()
            ));
            let _ = std::fs::remove_dir_all(&base);
            std::fs::create_dir_all(&base).unwrap();
            std::fs::set_permissions(&base, std::fs::Permissions::from_mode(0o700)).unwrap();

            // 1. Private Unix socket default uses 0600 mode (no group access).
            let priv_sock = base.join("priv-run/otlp.sock");
            let priv_cfg = VelaConfig {
                limits: crate::limits::LimitsConfig::default(),
                compute: vela_compute::ComputeConfig::default(),
                machine: "test-host".into(),
                server: ServerConfig {
                    http_listen: None,
                    allow_non_loopback: false,
                    unix_socket: Some(priv_sock.clone()),
                    unix_socket_group: None,
                    max_request_bytes: "1 MiB".into(),
                    ..ServerConfig::default()
                },
                storage: StorageConfig {
                    data_dir: base.join("priv-data"),
                    global_max_bytes: "64 MiB".into(),
                    max_streams: 4,
                    reader_group: None,
                },
                signals: SignalsConfig::default(),
                streams: Vec::new(),
                remote: crate::config::RemoteConfig::default(),
            };
            let priv_srv = start_server(&priv_cfg, None).await.expect("start private unix");
            assert!(priv_srv.http_addr.is_none(), "unix-only disables TCP");
            let pmeta = std::fs::symlink_metadata(&priv_sock).unwrap();
            assert_eq!(
                pmeta.mode() & 0o777,
                0o600,
                "private Unix socket default must be 0600"
            );
            priv_srv.shutdown().await;

            // 2. Delegated pull Unix socket + TCP listener: verify permissions, receipt header
            //    emission/withholding rules, idle grouped sync, and epoch rotation on restart.
            let pull_sock = base.join("pull-run/otlp.sock");
            let data_dir = base.join("pull-data");
            let cfg = VelaConfig {
                limits: crate::limits::LimitsConfig::default(),
                compute: vela_compute::ComputeConfig::default(),
                machine: "test-host".into(),
                server: ServerConfig {
                    http_listen: Some("127.0.0.1:0".into()),
                    allow_non_loopback: false,
                    unix_socket: Some(pull_sock.clone()),
                    unix_socket_group: Some(sock_group_name),
                    max_request_bytes: "1 MiB".into(),
                    ..ServerConfig::default()
                },
                storage: StorageConfig {
                    data_dir: data_dir.clone(),
                    global_max_bytes: "64 MiB".into(),
                    max_streams: 1,
                    reader_group: reader_group_pair.as_ref().map(|(_, n)| n.clone()),
                },
                signals: SignalsConfig::default(),
                streams: Vec::new(),
                remote: crate::config::RemoteConfig::default(),
            };
            let srv = start_server(&cfg, None).await.expect("start delegated pull server");
            let tcp_addr = srv.http_addr.expect("tcp addr");

            let smeta = std::fs::symlink_metadata(&pull_sock).unwrap();
            assert_eq!(smeta.mode() & 0o777, 0o660);
            assert_eq!(smeta.gid(), sock_gid);
            let pdir_meta = std::fs::symlink_metadata(pull_sock.parent().unwrap()).unwrap();
            assert_eq!(pdir_meta.mode() & 0o777, 0o750);
            assert_eq!(pdir_meta.gid(), sock_gid);
            let lock_meta =
                std::fs::symlink_metadata(pull_sock.with_file_name("otlp.sock.lock")).unwrap();
            assert_eq!(lock_meta.mode() & 0o777, 0o600, "socket lock must stay 0600");

            let hdr_key = HEADER_LOG_POSITION.to_ascii_lowercase();

            // 2a. Single-stream JSON log batch on TCP MUST NOT emit Vela-Log-Position.
            let single_json = r#"{"resourceLogs":[{"resource":{"attributes":[{"key":"service.name","value":{"stringValue":"journal"}}]},"scopeLogs":[{"logRecords":[{"body":{"stringValue":"from-tcp"}}]}]}]}"#;
            let tcp_resp = ureq::post(&format!("http://{tcp_addr}/v1/logs"))
                .header("content-type", "application/json")
                .send(single_json)
                .expect("tcp post");
            assert_eq!(tcp_resp.status(), 200);
            assert!(
                tcp_resp.headers().get(HEADER_LOG_POSITION).is_none(),
                "TCP listener must withhold Vela-Log-Position"
            );

            // 2b. Single-stream JSON batch on pull Unix socket emits Vela-Log-Position & preserves `{}`.
            let (st1, h1, b1) = unix_http_request(
                &pull_sock,
                "POST",
                "/v1/logs",
                Some("application/json"),
                single_json.as_bytes(),
            )
            .await;
            assert_eq!(st1, 200);
            assert_eq!(b1, b"{}");
            let raw_pos1 = h1
                .get(&hdr_key)
                .expect("pull socket must emit Vela-Log-Position on full single-stream accept");
            let pos1 = StreamSyncPosition::parse_header_value(raw_pos1).expect("parse pos1");
            assert_eq!(pos1.stream, "journal");
            assert_eq!(pos1.generation, 1);
            assert!(pos1.end_byte > 0);

            // 2c. Single-stream Protobuf batch on pull Unix socket advances end_byte & preserves empty body.
            let def = Arc::new(Definition::service("journal"));
            let rec = LogRecord {
redaction:None,
                time_unix_nano: Some(1_700_000_000_000_000_000),
                observed_time_unix_nano: None,
                received_unix_nano: 1_700_000_000_000_000_000,
                res: None,
                vela_service_id: None,
                severity_number: Some(9),
                severity_text: Some("INFO".into()),
                body: Some(serde_json::json!("secret-journal-line-never-in-stats")),
                attributes: serde_json::Map::new(),
                dropped_attributes_count: 0,
                trace_id: None,
                span_id: None,
                flags: 0,
                event_name: None,
            };
            let pb = encode_logs_protobuf(&[(def, rec)]);
            let (st2, h2, b2) = unix_http_request(
                &pull_sock,
                "POST",
                "/v1/logs",
                Some("application/x-protobuf"),
                &pb,
            )
            .await;
            assert_eq!(st2, 200);
            assert!(b2.is_empty(), "protobuf full success body must stay empty");
            let pos2 = StreamSyncPosition::parse_header_value(
                h2.get(&hdr_key).expect("protobuf receipt"),
            )
            .expect("parse pos2");
            assert_eq!(pos2.stream, "journal");
            assert_eq!(pos2.epoch, pos1.epoch);
            assert_eq!(pos2.generation, pos1.generation);
            assert!(pos2.end_byte > pos1.end_byte);

            // 2d. Empty batch `{}` on pull socket must withhold receipt.
            let (st_empty, h_empty, _) = unix_http_request(
                &pull_sock,
                "POST",
                "/v1/logs",
                Some("application/json"),
                b"{}",
            )
            .await;
            assert_eq!(st_empty, 200);
            assert!(!h_empty.contains_key(&hdr_key), "empty batch must withhold receipt");

            // 2e. Partial success (decode reject) on pull socket must withhold receipt.
            let partial_json = r#"{"resourceLogs":[{"resource":{"attributes":[{"key":"service.name","value":{"stringValue":"journal"}}]},"scopeLogs":[{"logRecords":[{"body":{"stringValue":"ok"}},{"severityNumber":"bad"}]}]}]}"#;
            let (st_part, h_part, _) = unix_http_request(
                &pull_sock,
                "POST",
                "/v1/logs",
                Some("application/json"),
                partial_json.as_bytes(),
            )
            .await;
            assert_eq!(st_part, 200);
            assert!(
                !h_part.contains_key(&hdr_key),
                "partial success must withhold receipt"
            );

            // 2f. Overflow routing (`max_streams = 1`, `journal` already occupies slot -> `overflow-svc` routes to `_other`) must withhold receipt.
            let overflow_json = r#"{"resourceLogs":[{"resource":{"attributes":[{"key":"service.name","value":{"stringValue":"overflow-svc"}}]},"scopeLogs":[{"logRecords":[{"body":{"stringValue":"overflowed"}}]}]}]}"#;
            let (st_ovf, h_ovf, _) = unix_http_request(
                &pull_sock,
                "POST",
                "/v1/logs",
                Some("application/json"),
                overflow_json.as_bytes(),
            )
            .await;
            assert_eq!(st_ovf, 200);
            assert!(
                !h_ovf.contains_key(&hdr_key),
                "overflow routing to _other must withhold receipt"
            );

            // 2g. Multi-stream batch on pull socket must withhold receipt.
            let multi_json = r#"{"resourceLogs":[{"resource":{"attributes":[{"key":"service.name","value":{"stringValue":"journal"}}]},"scopeLogs":[{"logRecords":[{"body":{"stringValue":"a"}}]}]},{"resource":{"attributes":[{"key":"service.name","value":{"stringValue":"other-svc"}}]},"scopeLogs":[{"logRecords":[{"body":{"stringValue":"b"}}]}]}]}"#;
            let (st_multi, h_multi, _) = unix_http_request(
                &pull_sock,
                "POST",
                "/v1/logs",
                Some("application/json"),
                multi_json.as_bytes(),
            )
            .await;
            assert_eq!(st_multi, 200);
            assert!(
                !h_multi.contains_key(&hdr_key),
                "multi-stream batch must withhold receipt"
            );

            // 2h. Poll GET /stats over the Unix socket until idle grouped sync covers `pos2`.
            let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
            let mut covered = false;
            while tokio::time::Instant::now() < deadline {
                let (st_s, _, body_s) =
                    unix_http_request(&pull_sock, "GET", "/stats", None, &[]).await;
                assert_eq!(st_s, 200);
                let body_text = std::str::from_utf8(&body_s).unwrap();
                assert!(
                    !body_text.contains("secret-journal-line-never-in-stats"),
                    "/stats must never contain log contents"
                );
                let stats: StatsResponse = serde_json::from_slice(&body_s).unwrap();
                assert!(
                    stats.storage.synced_through.iter().all(|s| s.stream != "_other"),
                    "_other overflow stream must never appear in synced_through"
                );
                if stats.storage.synced_through.iter().any(|wm| wm.covers(&pos2)) {
                    covered = true;
                    break;
                }
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
            assert!(covered, "idle grouped sync must cover pos2 in GET /stats");

            // 2h'. Counters stay live while the disk scan behind `/stats` is cached.
            let mut accepted = Vec::new();
            for _ in 0..2 {
                let (_, _, body) =
                    unix_http_request(&pull_sock, "GET", "/stats", None, &[]).await;
                let stats: StatsResponse = serde_json::from_slice(&body).unwrap();
                accepted.push(stats.ingest.logs_accepted);
                let (st, _, _) = unix_http_request(
                    &pull_sock,
                    "POST",
                    "/v1/logs",
                    Some("application/json"),
                    single_json.as_bytes(),
                )
                .await;
                assert_eq!(st, 200);
            }
            assert!(accepted[1] > accepted[0], "{accepted:?}");

            // Check reader_group permissions on data_dir if a second distinct group was available.
            if let Some((rgid, _)) = reader_group_pair {
                let stream_dir = data_dir.join("logs/journal");
                let dmeta = std::fs::symlink_metadata(&stream_dir).unwrap();
                assert_eq!(dmeta.mode() & 0o777, 0o750);
                assert_eq!(dmeta.gid(), rgid);
                let lmeta = std::fs::symlink_metadata(stream_dir.join("owner.lock")).unwrap();
                assert_eq!(lmeta.mode() & 0o777, 0o600);
            }

            // 2i. Restart server -> epoch changes; old receipt is NOT covered by new epoch.
            srv.shutdown().await;
            let srv2 = start_server(&cfg, None).await.expect("restart server");
            let (st3, h3, _) = unix_http_request(
                &pull_sock,
                "POST",
                "/v1/logs",
                Some("application/json"),
                single_json.as_bytes(),
            )
            .await;
            assert_eq!(st3, 200);
            let pos3 = StreamSyncPosition::parse_header_value(
                h3.get(&hdr_key).expect("receipt after restart"),
            )
            .unwrap();
            assert_ne!(
                pos3.epoch, pos2.epoch,
                "restart must change writer epoch"
            );
            srv2.manager.sync_all_logs().unwrap();
            let stats2 = srv2.manager.stats();
            let wm3 = stats2
                .storage
                .synced_through
                .iter()
                .find(|s| s.stream == "journal")
                .expect("synced watermark after restart");
            assert!(wm3.covers(&pos3));
            assert!(!wm3.covers(&pos2), "new epoch watermark must never cover old epoch receipt");

            srv2.shutdown().await;
            let _ = std::fs::remove_dir_all(&base);
        });
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn delegated_unix_socket_fails_closed_without_tcp_fallback() {
        use std::os::unix::fs::PermissionsExt;

        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let groups = test_assignable_groups();
            let (_, g1) = groups[0].clone();
            let base = std::env::temp_dir().join(format!(
                "vela-sock-failclosed-{}-{}",
                std::process::id(),
                now_epoch_ms()
            ));
            let _ = std::fs::remove_dir_all(&base);
            std::fs::create_dir_all(&base).unwrap();
            std::fs::set_permissions(&base, std::fs::Permissions::from_mode(0o700)).unwrap();

            // 1. World-accessible socket parent (0755) must fail closed without falling back to TCP.
            let bad_parent = base.join("bad-run");
            std::fs::create_dir(&bad_parent).unwrap();
            std::fs::set_permissions(&bad_parent, std::fs::Permissions::from_mode(0o755)).unwrap();
            let cfg_bad_parent = VelaConfig {
                limits: crate::limits::LimitsConfig::default(),
                compute: vela_compute::ComputeConfig::default(),
                machine: "test-host".into(),
                server: ServerConfig {
                    http_listen: Some("127.0.0.1:0".into()),
                    allow_non_loopback: false,
                    unix_socket: Some(bad_parent.join("otlp.sock")),
                    unix_socket_group: Some(g1.clone()),
                    max_request_bytes: "1 MiB".into(),
                    ..ServerConfig::default()
                },
                storage: StorageConfig {
                    data_dir: base.join("data-1"),
                    global_max_bytes: "64 MiB".into(),
                    max_streams: 4,
                    reader_group: None,
                },
                signals: SignalsConfig::default(),
                streams: Vec::new(),
                remote: crate::config::RemoteConfig::default(),
            };
            assert!(
                start_server(&cfg_bad_parent, None).await.is_err(),
                "unsafe socket parent must fail closed without TCP fallback"
            );

            // 2. Identical reader_group and unix_socket_group must fail closed at startup too.
            let good_parent = base.join("good-run");
            std::fs::create_dir(&good_parent).unwrap();
            std::fs::set_permissions(&good_parent, std::fs::Permissions::from_mode(0o700)).unwrap();
            let cfg_same_group = VelaConfig {
                limits: crate::limits::LimitsConfig::default(),
                compute: vela_compute::ComputeConfig::default(),
                machine: "test-host".into(),
                server: ServerConfig {
                    http_listen: Some("127.0.0.1:0".into()),
                    allow_non_loopback: false,
                    unix_socket: Some(good_parent.join("otlp.sock")),
                    unix_socket_group: Some(g1.clone()),
                    max_request_bytes: "1 MiB".into(),
                    ..ServerConfig::default()
                },
                storage: StorageConfig {
                    data_dir: base.join("data-2"),
                    global_max_bytes: "64 MiB".into(),
                    max_streams: 4,
                    reader_group: Some(g1),
                },
                signals: SignalsConfig::default(),
                streams: Vec::new(),
                remote: crate::config::RemoteConfig::default(),
            };
            assert!(
                start_server(&cfg_same_group, None).await.is_err(),
                "unix_socket_group == reader_group must fail closed without TCP fallback"
            );

            let _ = std::fs::remove_dir_all(&base);
        });
    }

    #[test]
    fn log_sync_receipt_vector_matches_openapi_and_parser() {
        use crate::store_manager::StreamSyncPosition;

        let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../..");
        let spec = std::fs::read_to_string(root.join("spec/openapi.yaml")).expect("read openapi");
        let schemas = parse_openapi_schemas(&spec);
        let vec_raw = std::fs::read_to_string(root.join("spec/vectors/log-sync-receipt.json"))
            .expect("read log-sync-receipt vector");
        let vec_val: serde_json::Value = serde_json::from_str(&vec_raw).expect("parse vector");

        let hdr_val = vec_val["receipt_header_value"].as_str().unwrap();
        let expected: StreamSyncPosition =
            serde_json::from_value(vec_val["parsed_receipt"].clone()).unwrap();
        let parsed = StreamSyncPosition::parse_header_value(hdr_val).expect("parse valid header");
        assert_eq!(parsed, expected);
        assert_eq!(parsed.to_header_value(), hdr_val);

        let stats_val = &vec_val["stats_covering_receipt"];
        let stats: StatsResponse =
            serde_json::from_value(stats_val.clone()).expect("deserialize stats vector");
        let root_schema = schemas.get("StatsResponse").expect("StatsResponse schema");
        assert_json_matches_schema(&schemas, root_schema, stats_val, "StatsResponse");
        assert!(
            stats
                .storage
                .synced_through
                .iter()
                .any(|wm| wm.covers(&parsed))
        );

        for wm_val in vec_val["covering_watermarks"].as_array().unwrap() {
            let wm: StreamSyncPosition = serde_json::from_value(wm_val.clone()).unwrap();
            assert!(
                wm.covers(&parsed),
                "expected watermark {wm:?} to cover {parsed:?}"
            );
        }
        for entry in vec_val["non_covering_watermarks"].as_array().unwrap() {
            let wm: StreamSyncPosition =
                serde_json::from_value(entry["watermark"].clone()).unwrap();
            assert!(
                !wm.covers(&parsed),
                "expected watermark {wm:?} ({}) NOT to cover {parsed:?}",
                entry["reason"]
            );
        }
        for bad in vec_val["invalid_receipt_headers"].as_array().unwrap() {
            let raw = bad.as_str().unwrap();
            assert!(
                StreamSyncPosition::parse_header_value(raw).is_err(),
                "invalid receipt header `{raw}` must be rejected"
            );
        }
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn delegated_unix_socket_validates_acl_inheritance_and_never_widens_mask() {
        use std::os::unix::fs::PermissionsExt;
        use std::os::unix::io::AsRawFd;
        use vela_fs::fs_security::{
            PosixAcl, encode_linux_posix_acl, validate_socket_access_acl,
            validate_socket_default_acl,
        };

        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let euid = unsafe { libc::geteuid() };
            let groups = test_assignable_groups();
            assert!(!groups.is_empty());
            let (sock_gid, sock_group_name) = groups[0].clone();

            // 1. Policy checks: reject masked/unmasked named peers and read-only owning group,
            //    accept owning-group `rw` with zero unintended peer access (#1).
            let compat_sock_acl = PosixAcl {
                user_obj: 0o6,
                group_obj: 0o6,
                other: 0o0,
                mask: Some(0o6),
                named_users: vec![(65534, 0o0)],
                named_groups: vec![],
            };
            validate_socket_access_acl(&compat_sock_acl, euid, sock_gid, Some(sock_gid))
                .expect("compatible socket ACL with owning-group rw must pass");
            assert!(
                validate_socket_access_acl(
                    &PosixAcl {
                        named_users: vec![(65534, 0o6)],
                        ..compat_sock_acl.clone()
                    },
                    euid,
                    sock_gid,
                    Some(sock_gid),
                )
                .is_err(),
                "unmasked named peer on socket ACL must be rejected"
            );
            assert!(
                validate_socket_access_acl(
                    &PosixAcl {
                        group_obj: 0o5,
                        ..compat_sock_acl.clone()
                    },
                    euid,
                    sock_gid,
                    Some(sock_gid),
                )
                .is_err(),
                "owning-group r-x (blocking connect) must be rejected"
            );
            assert!(
                validate_socket_default_acl(
                    &PosixAcl {
                        user_obj: 0o7,
                        group_obj: 0o5,
                        other: 0o0,
                        mask: Some(0o5),
                        named_users: vec![(65534, 0o6)],
                        named_groups: vec![],
                    },
                    euid,
                    Some(sock_gid),
                )
                .is_err(),
                "incompatible default ACL with masked named writer / missing group write must be rejected"
            );

            let base = std::env::temp_dir().join(format!(
                "vela-sock-acl-test-{}-{}",
                std::process::id(),
                now_epoch_ms()
            ));
            let _ = std::fs::remove_dir_all(&base);
            std::fs::create_dir_all(&base).unwrap();
            std::fs::set_permissions(&base, std::fs::Permissions::from_mode(0o700)).unwrap();

            let set_def_acl = |dir: &Path, acl: &PosixAcl| -> bool {
                let f = std::fs::OpenOptions::new().read(true).open(dir).unwrap();
                let raw = encode_linux_posix_acl(acl);
                unsafe {
                    libc::fsetxattr(
                        f.as_raw_fd(),
                        c"system.posix_acl_default".as_ptr(),
                        raw.as_ptr().cast::<libc::c_void>(),
                        raw.len(),
                        0,
                    ) == 0
                }
            };

            // 2. Live Linux test: parent with default ACL `g::r-x, m::r-x, u:65534:rw-` MUST fail
            //    closed BEFORE binding (no socket created, no TCP fallback) (#1).
            let ro_dir = base.join("ro-def-acl");
            vela_fs::fs_security::ensure_dir_with_access(
                &ro_dir,
                vela_fs::EvidenceAccess::ReaderGroup(sock_gid),
            )
            .unwrap();
            let ro_def = PosixAcl {
                user_obj: 0o7,
                group_obj: 0o5,
                other: 0o0,
                mask: Some(0o5),
                named_users: vec![(65534, 0o6)],
                named_groups: vec![],
            };
            if set_def_acl(&ro_dir, &ro_def) {
                let bad_sock = ro_dir.join("otlp.sock");
                let bad_cfg = VelaConfig {
                    limits: crate::limits::LimitsConfig::default(),
                    compute: vela_compute::ComputeConfig::default(),
                    machine: "test-host".into(),
                    server: ServerConfig {
                        http_listen: Some("127.0.0.1:0".into()),
                        allow_non_loopback: false,
                        unix_socket: Some(bad_sock.clone()),
                        unix_socket_group: Some(sock_group_name.clone()),
                        max_request_bytes: "1 MiB".into(),
                        ..ServerConfig::default()
                    },
                    storage: StorageConfig {
                        data_dir: base.join("data-ro"),
                        global_max_bytes: "32 MiB".into(),
                        max_streams: 4,
                        reader_group: None,
                    },
                    signals: SignalsConfig::default(),
                    streams: Vec::new(),
                remote: crate::config::RemoteConfig::default(),
                };
                assert!(
                    start_server(&bad_cfg, None).await.is_err(),
                    "incompatible socket default ACL must fail closed before binding without TCP fallback"
                );
                assert!(!bad_sock.exists(), "must not leave bound socket on ACL failure");

                // 3. Live Linux test: parent with default ACL `g::rw-, m::rw-, u:65534:rw-` where
                //    `u:65534` would gain write access MUST fail closed without widening mask (#1).
                let masked_dir = base.join("masked-writer-def-acl");
                vela_fs::fs_security::ensure_dir_with_access(
                    &masked_dir,
                    vela_fs::EvidenceAccess::ReaderGroup(sock_gid),
                )
                .unwrap();
                let masked_def = PosixAcl {
                    user_obj: 0o7,
                    group_obj: 0o6,
                    other: 0o0,
                    mask: Some(0o4),
                    named_users: vec![(65534, 0o6)],
                    named_groups: vec![],
                };
                assert!(set_def_acl(&masked_dir, &masked_def));
                let masked_sock = masked_dir.join("otlp.sock");
                let masked_cfg = VelaConfig {
                    limits: crate::limits::LimitsConfig::default(),
                    compute: vela_compute::ComputeConfig::default(),
                    machine: "test-host".into(),
                    server: ServerConfig {
                        http_listen: None,
                        allow_non_loopback: false,
                        unix_socket: Some(masked_sock.clone()),
                        unix_socket_group: Some(sock_group_name),
                        max_request_bytes: "1 MiB".into(),
                        ..ServerConfig::default()
                    },
                    storage: StorageConfig {
                        data_dir: base.join("data-masked"),
                        global_max_bytes: "32 MiB".into(),
                        max_streams: 4,
                        reader_group: None,
                    },
                    signals: SignalsConfig::default(),
                    streams: Vec::new(),
                remote: crate::config::RemoteConfig::default(),
                };
                assert!(
                    start_server(&masked_cfg, None).await.is_err(),
                    "masked named writer default ACL must fail closed instead of fchmodat(0660) unmasking it"
                );
                assert!(!masked_sock.exists());
            }

            let _ = std::fs::remove_dir_all(&base);
        });
    }

    #[cfg(unix)]
    #[test]
    fn unix_socket_bind_rejects_insecure_existing_lock_file() {
        use std::os::unix::fs::PermissionsExt;

        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let base = std::env::temp_dir().join(format!(
                "vela-sock-lock-check-{}-{}",
                std::process::id(),
                now_epoch_ms()
            ));
            let _ = std::fs::remove_dir_all(&base);
            std::fs::create_dir_all(&base).unwrap();
            std::fs::set_permissions(&base, std::fs::Permissions::from_mode(0o700)).unwrap();

            let run_dir = base.join("run");
            vela_fs::fs_security::ensure_private_dir(&run_dir).unwrap();
            let sock = run_dir.join("otlp.sock");
            let lock = run_dir.join("otlp.sock.lock");

            // Pre-existing group-readable 0640 lock file must be rejected BEFORE try_lock (#12).
            std::fs::write(&lock, b"").unwrap();
            std::fs::set_permissions(&lock, std::fs::Permissions::from_mode(0o640)).unwrap();

            let cfg = VelaConfig {
                limits: crate::limits::LimitsConfig::default(),
                compute: vela_compute::ComputeConfig::default(),
                machine: "test-host".into(),
                server: ServerConfig {
                    http_listen: Some("127.0.0.1:0".into()),
                    allow_non_loopback: false,
                    unix_socket: Some(sock.clone()),
                    unix_socket_group: None,
                    max_request_bytes: "1 MiB".into(),
                    ..ServerConfig::default()
                },
                storage: StorageConfig {
                    data_dir: base.join("data"),
                    global_max_bytes: "32 MiB".into(),
                    max_streams: 4,
                    reader_group: None,
                },
                signals: SignalsConfig::default(),
                streams: Vec::new(),
                remote: crate::config::RemoteConfig::default(),
            };
            assert!(
                start_server(&cfg, None).await.is_err(),
                "insecure existing 0640 socket lock file must fail closed before try_lock"
            );
            assert!(!sock.exists(), "socket must not be bound on lock failure");

            // Symlink at lock file path must also fail closed (#12).
            std::fs::remove_file(&lock).unwrap();
            let decoy = base.join("decoy.lock");
            std::fs::write(&decoy, b"").unwrap();
            std::os::unix::fs::symlink(&decoy, &lock).unwrap();
            assert!(
                start_server(&cfg, None).await.is_err(),
                "symlink socket lock file must fail closed"
            );
            assert!(!sock.exists());

            let _ = std::fs::remove_dir_all(&base);
        });
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn delegated_unix_socket_rejects_named_parent_traversal_and_stages_privately() {
        use std::os::unix::fs::{MetadataExt, PermissionsExt};
        use std::os::unix::io::AsRawFd;
        use vela_fs::fs_security::{
            PosixAcl, encode_linux_posix_acl, validate_socket_parent_chain_read_only,
        };

        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let groups = test_assignable_groups();
            assert!(!groups.is_empty());
            let (sock_gid, sock_group_name) = groups[0].clone();

            let base = std::env::temp_dir().join(format!(
                "vela-sock-stage-acl-{}-{}",
                std::process::id(),
                now_epoch_ms()
            ));
            let _ = std::fs::remove_dir_all(&base);
            std::fs::create_dir_all(&base).unwrap();
            std::fs::set_permissions(&base, std::fs::Permissions::from_mode(0o700)).unwrap();

            // 1. Socket parent directory with ACL granting `--x` traversal to an unrelated named
            //    user (`uid 65534`) MUST fail closed at both preflight and startup (#4 / #1).
            let bad_parent = base.join("named-traverse");
            vela_fs::fs_security::ensure_dir_with_access(
                &bad_parent,
                vela_fs::EvidenceAccess::ReaderGroup(sock_gid),
            )
            .unwrap();
            let pfd = std::fs::OpenOptions::new()
                .read(true)
                .open(&bad_parent)
                .unwrap();
            let named_trav_acl = PosixAcl {
                user_obj: 0o7,
                group_obj: 0o5,
                other: 0o0,
                mask: Some(0o5),
                named_users: vec![(65534, 0o1)],
                named_groups: vec![],
            };
            let raw_acl = encode_linux_posix_acl(&named_trav_acl);
            let rc = unsafe {
                libc::fsetxattr(
                    pfd.as_raw_fd(),
                    c"system.posix_acl_access".as_ptr(),
                    raw_acl.as_ptr().cast::<libc::c_void>(),
                    raw_acl.len(),
                    0,
                )
            };
            drop(pfd);
            if rc == 0 {
                assert!(
                    validate_socket_parent_chain_read_only(&bad_parent, Some(sock_gid)).is_err(),
                    "preflight must reject unrelated named-user traversal on socket parent"
                );
                let bad_sock = bad_parent.join("otlp.sock");
                let bad_cfg = VelaConfig {
                    limits: crate::limits::LimitsConfig::default(),
                    compute: vela_compute::ComputeConfig::default(),
                    machine: "test-host".into(),
                    server: ServerConfig {
                        http_listen: Some("127.0.0.1:0".into()),
                        allow_non_loopback: false,
                        unix_socket: Some(bad_sock.clone()),
                        unix_socket_group: Some(sock_group_name.clone()),
                        max_request_bytes: "1 MiB".into(),
                        ..ServerConfig::default()
                    },
                    storage: StorageConfig {
                        data_dir: base.join("data-bad"),
                        global_max_bytes: "32 MiB".into(),
                        max_streams: 4,
                        reader_group: None,
                    },
                    signals: SignalsConfig::default(),
                    streams: Vec::new(),
                    remote: crate::config::RemoteConfig::default(),
                };
                assert!(
                    start_server(&bad_cfg, None).await.is_err(),
                    "startup must reject unrelated named-user traversal on socket parent"
                );
                assert!(!bad_sock.exists());
            }

            // 2. Clean delegated socket parent stages privately, atomically publishes `0660`
            //    socket with `sock_gid`, removes staging dir, and accepts requests (#4 / #1).
            let ok_parent = base.join("clean-run");
            let ok_sock = ok_parent.join("otlp.sock");
            let ok_cfg = VelaConfig {
                limits: crate::limits::LimitsConfig::default(),
                compute: vela_compute::ComputeConfig::default(),
                machine: "test-host".into(),
                server: ServerConfig {
                    http_listen: None,
                    allow_non_loopback: false,
                    unix_socket: Some(ok_sock.clone()),
                    unix_socket_group: Some(sock_group_name),
                    max_request_bytes: "1 MiB".into(),
                    ..ServerConfig::default()
                },
                storage: StorageConfig {
                    data_dir: base.join("data-ok"),
                    global_max_bytes: "32 MiB".into(),
                    max_streams: 4,
                    reader_group: None,
                },
                signals: SignalsConfig::default(),
                streams: Vec::new(),
                remote: crate::config::RemoteConfig::default(),
            };
            let srv = start_server(&ok_cfg, None)
                .await
                .expect("staged delegated unix socket starts cleanly");
            let smeta = std::fs::symlink_metadata(&ok_sock).unwrap();
            assert_eq!(smeta.mode() & 0o777, 0o660);
            assert_eq!(smeta.gid(), sock_gid);
            let leftover_stages: Vec<_> = std::fs::read_dir(&ok_parent)
                .unwrap()
                .filter_map(Result::ok)
                .filter(|e| e.file_name().to_string_lossy().starts_with(".cs-"))
                .collect();
            assert!(
                leftover_stages.is_empty(),
                "staging subdirectory must be removed after atomic socket publication"
            );
            let (st, _, _) = unix_http_request(&ok_sock, "GET", "/healthz", None, b"").await;
            assert_eq!(st, 200);
            srv.shutdown().await;

            let _ = std::fs::remove_dir_all(&base);
        });
    }

    #[cfg(all(unix, not(target_os = "linux")))]
    #[test]
    fn non_linux_unix_startup_rejects_delegated_groups() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let base = std::env::temp_dir().join(format!(
                "vela-nonlinux-srv-{}-{}",
                std::process::id(),
                now_epoch_ms()
            ));
            let _ = std::fs::remove_dir_all(&base);
            let cfg = VelaConfig {
                limits: crate::limits::LimitsConfig::default(),
                compute: vela_compute::ComputeConfig::default(),
                machine: "test-host".into(),
                server: ServerConfig {
                    http_listen: None,
                    allow_non_loopback: false,
                    unix_socket: Some(base.join("run/otlp.sock")),
                    unix_socket_group: Some("wheel".into()),
                    max_request_bytes: "1 MiB".into(),
                    ..ServerConfig::default()
                },
                storage: StorageConfig {
                    data_dir: base.join("data"),
                    global_max_bytes: "32 MiB".into(),
                    max_streams: 4,
                    reader_group: Some("staff".into()),
                },
                signals: SignalsConfig::default(),
                streams: Vec::new(),
                remote: crate::config::RemoteConfig::default(),
            };
            assert!(
                start_server(&cfg, None).await.is_err(),
                "non-Linux Unix startup must fail closed for delegated groups"
            );
            let _ = std::fs::remove_dir_all(&base);
        });
    }

    #[cfg(unix)]
    #[test]
    fn unix_socket_noreplace_publication_refuses_existing_destination() {
        use std::os::unix::fs::PermissionsExt;
        use std::os::unix::io::AsRawFd;

        let base = std::env::temp_dir().join(format!(
            "vela-sock-noreplace-{}-{}",
            std::process::id(),
            now_epoch_ms()
        ));
        let _ = std::fs::remove_dir_all(&base);
        std::fs::create_dir_all(&base).unwrap();
        std::fs::set_permissions(&base, std::fs::Permissions::from_mode(0o700)).unwrap();

        let parent = base.join("run");
        let stage = parent.join(".cs-test");
        std::fs::create_dir_all(&stage).unwrap();
        let parent_fd = std::fs::File::open(&parent).unwrap();
        let stage_fd = std::fs::File::open(&stage).unwrap();

        let staged_sock = stage.join("s");
        let _listener = std::os::unix::net::UnixListener::bind(&staged_sock).unwrap();

        // Pre-existing destination must NOT be overwritten by either `publish_staged_socket_noreplace`
        // or the `linkat` fallback `publish_staged_socket_via_linkat` (#3).
        let dest = parent.join("otlp.sock");
        std::fs::write(&dest, b"keep-existing").unwrap();

        let err1 = publish_staged_socket_noreplace(
            stage_fd.as_raw_fd(),
            c"s",
            parent_fd.as_raw_fd(),
            c"otlp.sock",
        )
        .expect_err("noreplace publish must fail when destination already exists");
        assert_eq!(err1.kind(), std::io::ErrorKind::AlreadyExists);
        assert_eq!(std::fs::read(&dest).unwrap(), b"keep-existing");
        assert!(staged_sock.exists(), "staged socket untouched on EEXIST");

        let err2 = publish_staged_socket_via_linkat(
            stage_fd.as_raw_fd(),
            c"s",
            parent_fd.as_raw_fd(),
            c"otlp.sock",
        )
        .expect_err("linkat fallback must fail with EEXIST without replacing destination");
        assert_eq!(err2.kind(), std::io::ErrorKind::AlreadyExists);
        assert_eq!(std::fs::read(&dest).unwrap(), b"keep-existing");

        // Once destination is absent, `linkat` fallback publishes cleanly and unlinks staged `"s"`.
        std::fs::remove_file(&dest).unwrap();
        publish_staged_socket_via_linkat(
            stage_fd.as_raw_fd(),
            c"s",
            parent_fd.as_raw_fd(),
            c"otlp.sock",
        )
        .expect("linkat fallback publishes when destination is absent");
        assert!(dest.exists());
        assert!(!staged_sock.exists());

        let _ = std::fs::remove_dir_all(&base);
    }

    #[cfg(unix)]
    #[test]
    fn unix_socket_staging_supports_long_basename_near_sun_path_limit() {
        use std::os::unix::fs::PermissionsExt;

        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            // Use a short base directory + a long ~82-byte socket basename so repeating
            // `.cs-XXXXXXXX/<basename>` would exceed `sockaddr_un` limits while binding
            // short fixed `"s"` inside staging succeeds cleanly (#4).
            let base = std::env::temp_dir().join(format!("cs{}", std::process::id() % 10000));
            let _ = std::fs::remove_dir_all(&base);
            std::fs::create_dir_all(&base).unwrap();
            std::fs::set_permissions(&base, std::fs::Permissions::from_mode(0o700)).unwrap();

            let base_len = base.as_os_str().len();
            let target_total = 98_usize;
            let name_len = target_total.saturating_sub(base_len + 1).max(32);
            let long_name = format!("{}.sock", "a".repeat(name_len.saturating_sub(5)));
            let long_sock = base.join(&long_name);
            assert!(
                long_sock.as_os_str().len() <= 103,
                "test socket path {} must itself fit sockaddr_un",
                long_sock.display()
            );

            let cfg = VelaConfig {
                limits: crate::limits::LimitsConfig::default(),
                compute: vela_compute::ComputeConfig::default(),
                machine: "test-host".into(),
                server: ServerConfig {
                    http_listen: None,
                    allow_non_loopback: false,
                    unix_socket: Some(long_sock.clone()),
                    unix_socket_group: None,
                    max_request_bytes: "1 MiB".into(),
                    ..ServerConfig::default()
                },
                storage: StorageConfig {
                    data_dir: base.join("d"),
                    global_max_bytes: "32 MiB".into(),
                    max_streams: 4,
                    reader_group: None,
                },
                signals: SignalsConfig::default(),
                streams: Vec::new(),
                remote: crate::config::RemoteConfig::default(),
            };
            let srv = start_server(&cfg, None)
                .await
                .expect("short staged basename must allow long final unix socket basename");
            assert!(long_sock.exists());
            let (st, _, _) = unix_http_request(&long_sock, "GET", "/healthz", None, b"").await;
            assert_eq!(st, 200);
            srv.shutdown().await;
            assert!(!long_sock.exists());

            let _ = std::fs::remove_dir_all(&base);
        });
    }

    #[test]
    fn uncompressed_json_otlp_batch_above_128k_does_not_false_413() {
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let dir = std::env::temp_dir().join(format!("vela-json413-{}", std::process::id()));
            let _ = std::fs::remove_dir_all(&dir);
            std::fs::create_dir_all(&dir).unwrap();
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o700)).unwrap();
            }
            let sock = dir.join("ingest.sock");
            let cfg = VelaConfig {
                limits: crate::limits::LimitsConfig::default(),
                compute: vela_compute::ComputeConfig::default(),
                machine: "test-host".into(),
                server: ServerConfig {
                    http_listen: None,
                    allow_non_loopback: false,
                    unix_socket: Some(sock.clone()),
                    unix_socket_group: None,
                    max_request_bytes: "4 MiB".into(),
                    ..ServerConfig::default()
                },
                storage: StorageConfig {
                    data_dir: dir.join("data"),
                    global_max_bytes: "32 MiB".into(),
                    max_streams: 4,
                    reader_group: None,
                },
                signals: SignalsConfig::default(),
                streams: Vec::new(),
                remote: crate::config::RemoteConfig::default(),
            };
            let srv = start_server(&cfg, None).await.unwrap();

            // Build a >200 KiB uncompressed OTLP JSON batch with dense attribute wrappers
            // matching `vela pull` journald batches, where BoundedParser charges ~5x wire size.
            let mut records = Vec::with_capacity(300);
            for i in 0..300_u64 {
                records.push(serde_json::json!({
                    "timeUnixNano": (1_700_000_000_000_000_000_u64 + i * 1_000_000).to_string(),
                    "attributes": [
                        {"key": "journal.cursor", "value": {"stringValue": format!("s=0123456789abcdef;i={i:x};b=fedcba9876543210;m={i:x};t=600000;x=1234")}},
                        {"key": "journal.boot_id", "value": {"stringValue": "0123456789abcdef0123456789abcdef"}},
                        {"key": "journal.source", "value": {"stringValue": "test-journald"}},
                        {"key": "systemd.unit", "value": {"stringValue": "example-worker.service"}},
                        {"key": "a", "value": {"stringValue": "1"}},
                        {"key": "b", "value": {"stringValue": "2"}},
                        {"key": "c", "value": {"stringValue": "3"}},
                        {"key": "d", "value": {"stringValue": "4"}},
                        {"key": "e", "value": {"stringValue": "5"}},
                        {"key": "f", "value": {"stringValue": "6"}}
                    ],
                    "body": {"stringValue": format!("journald event line #{i}")}
                }));
            }
            let payload = serde_json::to_vec(&serde_json::json!({
                "resourceLogs": [{
                    "resource": {"attributes": [{"key": "service.name", "value": {"stringValue": "journald"}}]},
                    "scopeLogs": [{"logRecords": records}]
                }]
            }))
            .unwrap();
            assert!(
                payload.len() > 160 * 1024,
                "payload {} bytes should exceed 160 KiB so decoded_cap scales from wire_cap",
                payload.len()
            );

            let (status, headers, body) = unix_http_request(
                &sock,
                "POST",
                "/v1/logs",
                Some("application/json"),
                &payload,
            )
            .await;
            assert_eq!(
                status,
                200,
                "valid uncompressed OTLP JSON batch should not return 413: {}",
                String::from_utf8_lossy(&body)
            );
            assert!(
                headers.iter().any(|(k, _)| k.eq_ignore_ascii_case("vela-log-position")),
                "accepted pull socket batch must emit Vela-Log-Position header"
            );

            srv.shutdown().await;
            let _ = std::fs::remove_dir_all(&dir);
        });
    }

    /// Official SDKs send uncompressed Protobuf by default. A batch of ordinary records with
    /// short attributes decodes to several times its wire size and must be stored in full.
    #[test]
    fn uncompressed_protobuf_logs_with_short_attributes_are_not_rejected() {
        fn field(number: u8, payload: &[u8]) -> Vec<u8> {
            let mut out = vec![number << 3 | 2];
            let mut len = payload.len();
            while len > 127 {
                out.push((len & 127) as u8 | 128);
                len >>= 7;
            }
            out.push(len as u8);
            out.extend_from_slice(payload);
            out
        }
        fn attribute(key: &str, value: &str) -> Vec<u8> {
            let value = field(2, &field(1, value.as_bytes()));
            [field(1, key.as_bytes()), value].concat()
        }

        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let dir = std::env::temp_dir().join(format!("vela-pb-budget-{}", std::process::id()));
            let _ = std::fs::remove_dir_all(&dir);
            std::fs::create_dir_all(&dir).unwrap();
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o700)).unwrap();
            }
            let sock = dir.join("ingest.sock");
            let mut cfg: VelaConfig = toml::from_str(&format!(
                "machine = \"test-host\"\n[storage]\ndata_dir = \"{}\"\n",
                dir.join("data").display()
            ))
            .unwrap();
            cfg.server.http_listen = None;
            cfg.server.unix_socket = Some(sock.clone());
            let srv = start_server(&cfg, None).await.unwrap();

            let records: Vec<u8> = (0..1000_u64)
                .flat_map(|i| {
                    let mut record = vec![1 << 3 | 1];
                    record.extend((1_700_000_000_000_000_000 + i * 1_000_000).to_le_bytes());
                    record.extend(field(
                        5,
                        &field(1, format!("handled request {i}").as_bytes()),
                    ));
                    for (key, value) in [
                        ("http.request.method", "GET"),
                        ("http.route", "/v1/cart"),
                        ("http.response.status_code", "200"),
                        ("duration_ms", "12"),
                        ("user.id", "1042"),
                        ("region", "eu"),
                    ] {
                        record.extend(field(6, &attribute(key, value)));
                    }
                    field(2, &record)
                })
                .collect();
            let resource = field(1, &field(1, &attribute("service.name", "api")));
            let payload = field(1, &[resource, field(2, &records)].concat());
            assert!(payload.len() > 128 * 1024, "{} bytes", payload.len());

            let (status, _, body) = unix_http_request(
                &sock,
                "POST",
                "/v1/logs",
                Some("application/x-protobuf"),
                &payload,
            )
            .await;
            assert_eq!(status, 200);
            assert!(
                body.is_empty(),
                "partial success: {}",
                String::from_utf8_lossy(&body)
            );
            srv.shutdown().await;
            let _ = std::fs::remove_dir_all(&dir);
        });
    }

    #[test]
    fn live_idle_sealing_compresses_active_generation_in_serve() {
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let dir = std::env::temp_dir().join(format!(
                "vela-idle-seal-live-{}-{}",
                std::process::id(),
                vela_fs::now_epoch_ms()
            ));
            let _ = std::fs::remove_dir_all(&dir);
            std::fs::create_dir_all(&dir).unwrap();
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o700)).unwrap();
            }
            let data = dir.join("data");
            let mut cfg: VelaConfig = toml::from_str(&format!(
                r#"
machine = "idle-test"
[server]
http_listen = "127.0.0.1:0"
[storage]
data_dir = "{}"
[signals.logs]
seal_idle = "1s"
[signals.traces]
mode = "full"
seal_idle = "1s"
[[streams]]
service = "no-seal-svc"
seal_idle = "0s"
"#,
                data.display()
            ))
            .unwrap();
            cfg.server.http_listen = Some("127.0.0.1:0".into());
            let srv = start_server(&cfg, None).await.unwrap();
            let now_ns = vela_fs::now_epoch_ms().saturating_mul(1_000_000);
            let pad = "x".repeat(512);

            // Ingest > 64 KiB into idle-log-svc, no-seal-svc (logs), and idle-trace-svc (traces).
            let make_logs = |svc: &str| {
                let def = Arc::new(vela_core::Definition::service(svc));
                (0..200_u64)
                    .map(|i| {
                        (
                            Arc::clone(&def),
                            vela_core::LogRecord {
                                time_unix_nano: Some(now_ns + i * 1_000_000),
                                received_unix_nano: now_ns + i * 1_000_000,
                                severity_number: Some(9),
                                body: Some(serde_json::Value::String(format!("rec-{i}-{pad}"))),
                                ..Default::default()
                            },
                        )
                    })
                    .collect()
            };
            assert_eq!(
                srv.manager.ingest_logs(make_logs("idle-log-svc")).accepted,
                200
            );
            assert_eq!(
                srv.manager.ingest_logs(make_logs("no-seal-svc")).accepted,
                200
            );

            let trace_def = Arc::new(vela_core::Definition::service("idle-trace-svc"));
            let spans = (0..200_u64)
                .map(|i| {
                    (
                        Arc::clone(&trace_def),
                        vela_otlp::OtlpSpan {
                            trace_id: format!("{:032x}", i + 1),
                            span_id: format!("{:016x}", i + 1),
                            parent_span_id: None,
                            trace_state: None,
                            flags: 0,
                            name: format!("span-{i}-{pad}"),
                            kind: vela_otlp::SpanKind::Internal,
                            start_time_unix_nano: now_ns + i * 1_000_000,
                            end_time_unix_nano: now_ns + (i + 5) * 1_000_000,
                            received_unix_nano: now_ns + i * 1_000_000,
                            status_code: vela_otlp::SpanStatusCode::Ok,
                            status_message: None,
                            attributes: serde_json::Map::new(),
                            dropped_attributes_count: 0,
                            events: Vec::new(),
                            dropped_events_count: 0,
                            links: Vec::new(),
                            dropped_links_count: 0,
                        },
                    )
                })
                .collect();
            assert_eq!(srv.manager.ingest_traces(spans).accepted, 200);

            let has_segment = |stream_dir: &Path| {
                std::fs::read_dir(stream_dir).ok().is_some_and(|entries| {
                    entries.flatten().any(|e| {
                        e.file_name()
                            .to_str()
                            .is_some_and(|n| n.starts_with("seg-") && n.contains(".col"))
                    })
                })
            };

            let log_dir = data.join("logs/idle-log-svc");
            let trace_dir = data.join("traces/idle-trace-svc");
            let no_seal_dir = data.join("logs/no-seal-svc");
            let deadline = tokio::time::Instant::now() + Duration::from_secs(8);
            while tokio::time::Instant::now() < deadline {
                if has_segment(&log_dir) && has_segment(&trace_dir) {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
            assert!(
                has_segment(&log_dir),
                "idle log stream >= 64 KiB must auto-seal and compress while vela serve runs"
            );
            assert!(
                has_segment(&trace_dir),
                "idle trace stream >= 64 KiB must auto-seal and compress while vela serve runs"
            );
            assert!(
                !has_segment(&no_seal_dir),
                "stream with seal_idle = \"0s\" must NOT idle-seal"
            );

            srv.shutdown().await;
            let _ = std::fs::remove_dir_all(&dir);
        });
    }

    #[cfg(unix)]
    #[test]
    fn query_socket_persistent_plan_trace_metrics_and_concurrent_ingest() {
        use std::os::unix::fs::PermissionsExt;
        use vela_core::protocol::{
            OperationV1, OutputEncoding, QueryBudget, QueryDepth, QueryV1, TargetSelector,
            TimeRange,
        };
        use vela_query::exec::UnixExecClient;

        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(4)
            .enable_all()
            .build()
            .unwrap();
        let base =
            std::env::temp_dir().join(format!("vela-query-socket-int-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&base);
        let data = base.join("data");
        let run_dir = base.join("run");
        std::fs::create_dir_all(&data).unwrap();
        std::fs::create_dir_all(&run_dir).unwrap();
        std::fs::set_permissions(&base, std::fs::Permissions::from_mode(0o700)).unwrap();
        std::fs::set_permissions(&data, std::fs::Permissions::from_mode(0o700)).unwrap();
        std::fs::set_permissions(&run_dir, std::fs::Permissions::from_mode(0o700)).unwrap();
        let qsock = run_dir.join("query.sock");

        let cfg = VelaConfig {
            compute: vela_compute::ComputeConfig::default(),
            limits: crate::limits::LimitsConfig::default(),
            machine: "resident-node".into(),
            server: ServerConfig {
                http_listen: Some("127.0.0.1:0".into()),
                query_socket: Some(qsock.clone()),
                query_max_concurrent: Some(4),
                ..ServerConfig::default()
            },
            storage: StorageConfig {
                data_dir: data.clone(),
                global_max_bytes: "256 MiB".into(),
                max_streams: 32,
                reader_group: None,
            },
            signals: SignalsConfig {
                traces: TracesSignalConfig {
                    mode: TraceMode::Full,
                    ..TracesSignalConfig::default()
                },
                ..SignalsConfig::default()
            },
            streams: vec![],
            remote: crate::config::RemoteConfig::default(),
        };

        let now_ms = now_epoch_ms();
        let base_ms = now_ms - 120_000;
        let trace_id = "0123456789abcdef0123456789abcdef";

        // Establish the raw metrics manifest with a historical cutover before server start
        // so live OTLP metric samples ingested over [now-2m, now] evaluate with Complete coverage.
        {
            let mut raw = vela_fs::raw::Writer::open(
                &data,
                vela_fs::EvidenceAccess::Private,
                vela_fs::raw::Limits::default(),
                1,
            )
            .unwrap();
            let budget = vela_fs::raw::Budget {
                now_ns: now_ms * 1_000_000,
                cutoff_ns: 1,
                peak: 64 << 20,
                cap: 64 << 20,
                max_services: 64,
            };
            raw.append::<vela_core::raw::Sample>(std::iter::empty(), vec![], budget)
                .unwrap();
        }

        let srv = rt.block_on(start_server(&cfg, None)).unwrap();
        assert_eq!(srv.query_socket.as_deref(), Some(qsock.as_path()));
        // Private default 0600 permissions.
        let mode = std::fs::symlink_metadata(&qsock)
            .unwrap()
            .permissions()
            .mode()
            & 0o777;
        assert_eq!(mode, 0o600);

        // Ingest logs, full trace spans, and raw OTLP metrics through live HTTP OTLP ingress.
        let http_url = format!("http://{}", srv.http_addr.unwrap());
        let agent: ureq::Agent = ureq::Agent::new_with_defaults();

        let log_records: Vec<serde_json::Value> = (0..60_u64)
            .map(|i| {
                serde_json::json!({
                    "timeUnixNano": ((base_ms + i * 1_000) * 1_000_000).to_string(),
                    "severityNumber": if i % 2 == 0 { 17 } else { 9 },
                    "severityText": if i % 2 == 0 { "ERROR" } else { "INFO" },
                    "body": {"stringValue": if i % 4 == 0 { "db timeout" } else { "ok" }}
                })
            })
            .collect();
        let log_body = serde_json::json!({
            "resourceLogs": [{
                "resource": {"attributes": [{"key": "service.name", "value": {"stringValue": "checkout"}}]},
                "scopeLogs": [{"logRecords": log_records}]
            }]
        });
        assert_eq!(
            agent
                .post(&format!("{http_url}/v1/logs"))
                .header("Content-Type", "application/json")
                .send(&log_body.to_string())
                .unwrap()
                .status()
                .as_u16(),
            200
        );

        let trace_body = serde_json::json!({
            "resourceSpans": [{
                "resource": {"attributes": [{"key": "service.name", "value": {"stringValue": "checkout"}}]},
                "scopeSpans": [{
                    "spans": [
                        {
                            "traceId": trace_id,
                            "spanId": "0000000000000001",
                            "name": "POST /pay",
                            "kind": 2,
                            "startTimeUnixNano": ((base_ms + 1_000) * 1_000_000).to_string(),
                            "endTimeUnixNano": ((base_ms + 1_050) * 1_000_000).to_string(),
                            "status": {"code": 1}
                        },
                        {
                            "traceId": trace_id,
                            "spanId": "0000000000000002",
                            "parentSpanId": "0000000000000001",
                            "name": "SELECT orders",
                            "kind": 3,
                            "startTimeUnixNano": ((base_ms + 1_010) * 1_000_000).to_string(),
                            "endTimeUnixNano": ((base_ms + 1_040) * 1_000_000).to_string(),
                            "status": {"code": 1}
                        }
                    ]
                }]
            }]
        });
        assert_eq!(
            agent
                .post(&format!("{http_url}/v1/traces"))
                .header("Content-Type", "application/json")
                .send(&trace_body.to_string())
                .unwrap()
                .status()
                .as_u16(),
            200
        );

        let metric_points: Vec<serde_json::Value> = (0..=8_u64)
            .map(|i| {
                serde_json::json!({
                    "attributes": [{"key": "mode", "value": {"stringValue": "user"}}],
                    "startTimeUnixNano": (base_ms * 1_000_000).to_string(),
                    "timeUnixNano": ((base_ms + i * 15_000) * 1_000_000).to_string(),
                    "asDouble": (i * 15) as f64
                })
            })
            .collect();
        let metric_body = serde_json::json!({
            "resourceMetrics": [{
                "resource": {"attributes": [{"key": "service.name", "value": {"stringValue": "node"}}]},
                "scopeMetrics": [{
                    "metrics": [{
                        "name": "node_cpu_seconds_total",
                        "unit": "s",
                        "sum": {
                            "aggregationTemporality": 2,
                            "isMonotonic": true,
                            "dataPoints": metric_points
                        }
                    }]
                }]
            }]
        });
        assert_eq!(
            agent
                .post(&format!("{http_url}/v1/metrics"))
                .header("Content-Type", "application/json")
                .send(&metric_body.to_string())
                .unwrap()
                .status()
                .as_u16(),
            200
        );
        srv.manager.flush_all();

        // Single persistent connection executes Hello + Plan + Trace + PromQL instant + PromQL range.
        let mut client = UnixExecClient::connect(&qsock, Duration::from_secs(5)).unwrap();
        assert_eq!(client.hello()["node"], "resident-node");

        let plan_q = QueryV1 {
            v: 1,
            operation: OperationV1::Plan {
                plan: serde_json::json!({"version":1,"reduce":{"n":{"op":"count"}}}),
                signal: Some("logs".into()),
                service: Some("checkout".into()),
                min_level: Some("error".into()),
                contains: Some("timeout".into()),
            },
            targets: TargetSelector::Local,
            range: TimeRange {
                from_ms: base_ms,
                to_ms: base_ms + 120_000,
            },
            depth: QueryDepth::Summary,
            budget: QueryBudget {
                max_rows: 5,
                max_bytes: 65_536,
                ..QueryBudget::default()
            },
            encoding: OutputEncoding::Objects,
        };
        let plan_res = client.execute(&plan_q, Duration::from_secs(5)).unwrap();
        assert_eq!(plan_res.coverage, vela_core::Coverage::Complete);
        assert_eq!(plan_res.data["results"][0]["values"]["n"]["value"], 15);

        let trace_q = QueryV1 {
            v: 1,
            operation: OperationV1::Trace {
                trace_id: trace_id.into(),
                cursor: None,
            },
            targets: TargetSelector::Local,
            range: TimeRange {
                from_ms: base_ms,
                to_ms: base_ms + 120_000,
            },
            depth: QueryDepth::Summary,
            budget: QueryBudget::default(),
            encoding: OutputEncoding::Objects,
        };
        let trace_res = client.execute(&trace_q, Duration::from_secs(5)).unwrap();
        assert_eq!(trace_res.coverage, vela_core::Coverage::Complete);
        assert_eq!(trace_res.data["spans"].as_array().unwrap().len(), 2);

        let instant_q = QueryV1 {
            v: 1,
            operation: OperationV1::Metrics {
                query: Some("sum by (mode) (rate(node_cpu_seconds_total[1m]))".into()),
                metric: None,
                service: None,
                step_ms: None,
            },
            targets: TargetSelector::Local,
            range: TimeRange {
                from_ms: base_ms + 120_000,
                to_ms: base_ms + 120_000 + 1,
            },
            depth: QueryDepth::Summary,
            budget: QueryBudget::default(),
            encoding: OutputEncoding::Objects,
        };
        let instant_res = client.execute(&instant_q, Duration::from_secs(5)).unwrap();
        assert_eq!(
            instant_res.coverage,
            vela_core::Coverage::Complete,
            "{instant_res:?}"
        );
        let rate_val = instant_res.data["steps"][0]["rows"][0]["samples"][0]["value"]
            .as_f64()
            .unwrap();
        assert!((rate_val - 1.0).abs() < 1e-6, "got {rate_val}");

        let range_q = QueryV1 {
            v: 1,
            operation: OperationV1::Metrics {
                query: Some("sum by (mode) (rate(node_cpu_seconds_total[1m]))".into()),
                metric: None,
                service: None,
                step_ms: Some(30_000),
            },
            targets: TargetSelector::Local,
            range: TimeRange {
                from_ms: base_ms + 60_000,
                to_ms: base_ms + 120_000 + 1,
            },
            depth: QueryDepth::Summary,
            budget: QueryBudget::default(),
            encoding: OutputEncoding::Objects,
        };
        let range_res = client.execute(&range_q, Duration::from_secs(5)).unwrap();
        assert_eq!(range_res.coverage, vela_core::Coverage::Complete);
        assert_eq!(range_res.data["steps"].as_array().unwrap().len(), 3);

        // Concurrent queries across multiple connections alongside live OTLP ingest.
        std::thread::scope(|scope| {
            let qsock_ref = &qsock;
            let query_ref = &plan_q;
            let http_ref = &http_url;
            for _ in 0..4 {
                scope.spawn(move || {
                    let mut c = UnixExecClient::connect(qsock_ref, Duration::from_secs(5)).unwrap();
                    for _ in 0..5 {
                        let r = c.execute(query_ref, Duration::from_secs(5)).unwrap();
                        assert_eq!(r.coverage, vela_core::Coverage::Complete);
                    }
                });
            }
            scope.spawn(move || {
                let ag: ureq::Agent = ureq::Agent::new_with_defaults();
                let body = serde_json::json!({
                    "resourceLogs": [{
                        "resource": {"attributes": [{"key": "service.name", "value": {"stringValue": "other"}}]},
                        "scopeLogs": [{"logRecords": [{
                            "timeUnixNano": ((base_ms + 5_000) * 1_000_000).to_string(),
                            "severityNumber": 9,
                            "body": {"stringValue": "concurrent ingest"}
                        }]}]
                    }]
                })
                .to_string();
                for _ in 0..5 {
                    assert_eq!(
                        ag.post(&format!("{http_ref}/v1/logs"))
                            .header("Content-Type", "application/json")
                            .send(&body)
                            .unwrap()
                            .status()
                            .as_u16(),
                        200
                    );
                }
            });
        });

        // Keep `client` open while shutting down to verify idle persistent connections drain cleanly!
        let report = rt.block_on(srv.shutdown());
        assert!(report.drained_cleanly, "{report:?}");
        assert!(!qsock.exists(), "query_socket must be removed on shutdown");
        drop(client);
        let _ = std::fs::remove_dir_all(&base);
    }
}
