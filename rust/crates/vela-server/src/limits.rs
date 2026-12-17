//! `[limits]`: how much of the host one server process may use.
//!
//! Every field is optional. An absent field changes nothing, but its current
//! use is still counted for `GET /stats`.

use crate::config::{VelaConfig, parse_byte_size};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering::Relaxed};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

const DEFAULT_CONNECTIONS: usize = 128;
/// Memory that requests never get: buffers of writers, of compression and of
/// the metric store. A request that waits for them cannot take it from them.
const RESERVED_MEMORY: u64 = 32 << 20;
/// After this long, background work no longer waits for the write rate.
/// Uncompressed files would otherwise fill the store under a steady load.
const BACKGROUND_PATIENCE: Duration = Duration::from_mins(1);

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct LimitsConfig {
    pub max_threads: Option<usize>,
    pub max_memory_bytes: Option<String>,
    pub max_connections: Option<usize>,
    pub max_ingest_bytes_per_sec: Option<String>,
    pub max_write_bytes_per_sec: Option<String>,
    pub background_bytes_per_sec: Option<String>,
    pub background_cpu_ratio: Option<f64>,
}

/// Write whole numbers without a fraction.
#[allow(clippy::trivially_copy_pass_by_ref)]
fn short<S: serde::Serializer>(
    value: &(impl Copy + Into<Option<f64>>),
    serializer: S,
) -> Result<S::Ok, S::Error> {
    match (*value).into() {
        Some(n) if n.fract() == 0.0 && n >= 0.0 && n < u64::MAX as f64 => {
            serializer.serialize_u64(n as u64)
        }
        value => value.serialize(serializer),
    }
}

/// One limit in `GET /stats`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LimitUse {
    /// `null` means no limit.
    #[serde(serialize_with = "short")]
    pub limit: Option<f64>,
    #[serde(serialize_with = "short")]
    pub used: f64,
    /// How often work was refused or had to wait.
    pub reached: u64,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LimitsStats {
    pub max_threads: LimitUse,
    pub max_memory_bytes: LimitUse,
    pub max_connections: LimitUse,
    pub max_ingest_bytes_per_sec: LimitUse,
    pub max_write_bytes_per_sec: LimitUse,
    pub background_bytes_per_sec: LimitUse,
    pub background_cpu_ratio: LimitUse,
}

/// The field of a wrong value, and what is wrong.
type Wrong = (&'static str, String);

#[derive(Debug, Default)]
struct Values {
    threads: Option<usize>,
    memory: Option<u64>,
    connections: usize,
    ingest: Option<u64>,
    write: Option<u64>,
    background: Option<u64>,
    cpu_ratio: f64,
}

impl Values {
    fn background_rate(&self) -> u64 {
        self.background
            .unwrap_or_else(|| vela_fs::WriterOptions::default().compress_bytes_per_sec)
    }
    fn parse(config: &LimitsConfig) -> Result<Self, Wrong> {
        let bytes = |field: &'static str, value: &Option<String>| {
            let Some(value) = value else { return Ok(None) };
            match parse_byte_size(value) {
                Ok(0) => Err((field, "must not be 0".to_owned())),
                Ok(bytes) => Ok(Some(bytes)),
                Err(error) => Err((field, error)),
            }
        };
        let count = |field: &'static str, value: Option<usize>| match value {
            Some(n) if !(1..=65_536).contains(&n) => Err((field, "use 1 to 65536".to_owned())),
            value => Ok(value),
        };
        let cpu_ratio = config.background_cpu_ratio.unwrap_or(1.0);
        if !(cpu_ratio > 0.0 && cpu_ratio <= 1.0) {
            return Err((
                "background_cpu_ratio",
                "use more than 0 and at most 1".to_owned(),
            ));
        }
        Ok(Self {
            threads: count("max_threads", config.max_threads)?,
            memory: bytes("max_memory_bytes", &config.max_memory_bytes)?,
            connections: count("max_connections", config.max_connections)?
                .unwrap_or(DEFAULT_CONNECTIONS),
            ingest: bytes("max_ingest_bytes_per_sec", &config.max_ingest_bytes_per_sec)?,
            write: bytes("max_write_bytes_per_sec", &config.max_write_bytes_per_sec)?,
            background: bytes("background_bytes_per_sec", &config.background_bytes_per_sec)?,
            cpu_ratio,
        })
    }
}

/// Check `[limits]` together with the rest of the configuration.
pub(crate) fn check(config: &VelaConfig) -> Result<(), Wrong> {
    let values = Values::parse(&config.limits)?;
    let Some(memory) = values.memory else {
        return Ok(());
    };
    let max_request = parse_byte_size(&config.server.max_request_bytes).unwrap_or(0) as usize;
    let mut largest = crate::server::request_memory(max_request, max_request, true, true).total;
    for api in [&config.hub, &config.relay].into_iter().flatten() {
        largest = largest.max(api.max_body_bytes);
    }
    if let Some(api) = &config.query_api {
        largest = largest.max(api.max_body_bytes.min(65536) + query_memory(config));
    }
    let needed = RESERVED_MEMORY + fixed_memory(config) + largest as u64;
    if memory < needed {
        return Err((
            "max_memory_bytes",
            format!(
                "the largest allowed request needs at least {} MiB",
                needed.div_ceil(1 << 20)
            ),
        ));
    }
    Ok(())
}

/// What one stored-data query may hold.
pub(crate) fn query_memory(config: &VelaConfig) -> usize {
    config
        .compute
        .limits
        .resolve()
        .map_or(0, |budget| budget.max_memory_bytes)
}

/// Caches that have one size from start to end.
fn fixed_memory(config: &VelaConfig) -> u64 {
    let traces = &config.signals.traces;
    let red = if traces.red_metrics.enabled {
        parse_byte_size(&traces.red_metrics.max_memory_bytes).unwrap_or(0)
    } else {
        0
    };
    let pending = if traces.mode == crate::TraceMode::ErrorsSlow {
        crate::ancestors::memory(traces.pending_ancestor_max_entries) as u64
    } else {
        0
    };
    let rules = if config.compute.rules.is_empty() {
        0
    } else {
        config.compute.max_memory_bytes as u64
    };
    red + pending + rules
}

/// Bytes or microseconds during the last full second.
#[derive(Debug)]
struct Meter {
    start: Instant,
    now: u64,
    last: u64,
}

impl Meter {
    fn new() -> Self {
        Self {
            start: Instant::now(),
            now: 0,
            last: 0,
        }
    }
    fn add(&mut self, n: u64) {
        let elapsed = self.start.elapsed();
        if elapsed >= Duration::from_secs(1) {
            self.last = if elapsed < Duration::from_secs(2) {
                self.now
            } else {
                0
            };
            self.now = 0;
            // Keep the phase, so that a full second stays a second.
            self.start += Duration::from_secs(elapsed.as_secs());
        }
        self.now += n;
    }
    fn value(&mut self) -> u64 {
        self.add(0);
        self.last
    }
}

/// A rate that work may exceed once and then pays back.
///
/// Work starts while the balance is positive, and then takes its full size.
/// So one large request never waits for a balance that small ones keep low.
#[derive(Debug)]
struct Rate {
    per_sec: Option<u64>,
    state: Mutex<(f64, Instant, Meter)>,
    reached: AtomicU64,
}

impl Rate {
    fn new(per_sec: Option<u64>) -> Self {
        Self {
            per_sec,
            state: Mutex::new((per_sec.unwrap_or(0) as f64, Instant::now(), Meter::new())),
            reached: AtomicU64::new(0),
        }
    }
    /// Let `change` see the balance of now.
    fn with<R>(&self, change: impl FnOnce(&mut f64, &mut Meter) -> R) -> R {
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        let (balance, at, meter) = &mut *state;
        if let Some(per_sec) = self.per_sec {
            let now = Instant::now();
            let earned = now.duration_since(*at).as_secs_f64() * per_sec as f64;
            *balance = (*balance + earned).min(per_sec as f64);
            *at = now;
        }
        change(balance, meter)
    }
    /// Take `bytes`, or say how long it takes until something is left.
    fn take(&self, bytes: u64) -> Result<(), Duration> {
        let Some(per_sec) = self.per_sec else {
            return Ok(());
        };
        let result = self.with(|balance, _| {
            if *balance <= 0.0 {
                return Err(Duration::from_secs_f64((1.0 - *balance) / per_sec as f64));
            }
            *balance -= bytes as f64;
            Ok(())
        });
        if result.is_err() {
            self.reached.fetch_add(1, Relaxed);
        }
        result
    }
    fn give_back(&self, bytes: u64) {
        if self.per_sec.is_some() {
            self.with(|balance, _| *balance += bytes as f64);
        }
    }
    /// Count work that is done. `paid` means [`Self::take`] already took it.
    fn done(&self, bytes: u64, paid: bool) {
        self.with(|balance, meter| {
            meter.add(bytes);
            if !paid && self.per_sec.is_some() {
                *balance -= bytes as f64;
            }
        });
    }
    /// Is at least half of a second's worth left?
    fn is_calm(&self) -> bool {
        self.per_sec
            .is_none_or(|per_sec| self.with(|balance, _| *balance >= per_sec as f64 / 2.0))
    }
    fn usage(&self) -> LimitUse {
        LimitUse {
            limit: self.per_sec.map(|n| n as f64),
            used: self.with(|_, meter| meter.value()) as f64,
            reached: self.reached.load(Relaxed),
        }
    }
}

/// Why a request has to be sent again later.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Refused {
    Memory,
    Ingest(Duration),
    Write(Duration),
}

/// Enforces the limits of one server process.
#[derive(Debug)]
pub(crate) struct Limits {
    values: Values,
    /// Reserved by requests that are being handled.
    requests: AtomicU64,
    /// Caches, queues and indexes, as of the last measurement.
    resident: AtomicU64,
    fixed: u64,
    memory_reached: AtomicU64,
    connections: AtomicUsize,
    connections_reached: AtomicU64,
    ingest: Rate,
    write: Rate,
    /// Threads at work for requests, queries and the background.
    threads: AtomicUsize,
    threads_reached: AtomicU64,
    background: AtomicUsize,
    background_bytes: Mutex<Meter>,
    background_cpu: Mutex<Meter>,
    background_slept: AtomicU64,
    background_cpu_slept: AtomicU64,
}

/// Runs a closure when dropped.
pub(crate) struct OnDrop<F: FnOnce()>(Option<F>);
impl<F: FnOnce()> Drop for OnDrop<F> {
    fn drop(&mut self) {
        if let Some(run) = self.0.take() {
            run();
        }
    }
}
fn on_drop<F: FnOnce() + Send>(run: F) -> OnDrop<F> {
    OnDrop(Some(run))
}

impl Limits {
    pub(crate) fn new(config: &VelaConfig) -> Result<Arc<Self>, String> {
        check(config).map_err(|(field, why)| format!("limits.{field}: {why}"))?;
        let values = Values::parse(&config.limits).map_err(|(_, why)| why)?;
        let fixed = fixed_memory(config);
        Ok(Arc::new(Self {
            requests: AtomicU64::new(0),
            resident: AtomicU64::new(0),
            fixed,
            memory_reached: AtomicU64::new(0),
            connections: AtomicUsize::new(0),
            connections_reached: AtomicU64::new(0),
            ingest: Rate::new(values.ingest),
            write: Rate::new(values.write),
            threads: AtomicUsize::new(0),
            threads_reached: AtomicU64::new(0),
            background: AtomicUsize::new(0),
            background_bytes: Mutex::new(Meter::new()),
            background_cpu: Mutex::new(Meter::new()),
            background_slept: AtomicU64::new(0),
            background_cpu_slept: AtomicU64::new(0),
            values,
        }))
    }

    /// Requests decoded at the same time, if that is limited.
    pub(crate) fn request_slots(&self) -> Option<Arc<tokio::sync::Semaphore>> {
        self.values
            .threads
            .map(|n| Arc::new(tokio::sync::Semaphore::new(n)))
    }

    /// Count a thread that works until the result is dropped.
    pub(crate) fn work(self: &Arc<Self>) -> impl Send + use<> {
        self.threads.fetch_add(1, Relaxed);
        let limits = Arc::clone(self);
        on_drop(move || {
            limits.threads.fetch_sub(1, Relaxed);
        })
    }

    pub(crate) fn waited_for_thread(&self) {
        self.threads_reached.fetch_add(1, Relaxed);
    }

    /// Open a connection, unless there are too many.
    pub(crate) fn connect(self: &Arc<Self>) -> Option<impl Send + use<>> {
        let max = self.values.connections;
        if self
            .connections
            .fetch_update(Relaxed, Relaxed, |n| (n < max).then_some(n + 1))
            .is_err()
        {
            self.connections_reached.fetch_add(1, Relaxed);
            return None;
        }
        let limits = Arc::clone(self);
        Some(on_drop(move || {
            limits.connections.fetch_sub(1, Relaxed);
        }))
    }

    fn other_memory(&self) -> u64 {
        RESERVED_MEMORY + self.fixed + self.resident.load(Relaxed)
    }

    /// Hold `bytes` of memory for a request until the result is dropped.
    pub(crate) fn hold_memory(
        self: &Arc<Self>,
        bytes: usize,
    ) -> Result<impl Send + use<>, Refused> {
        let bytes = bytes as u64;
        let max = self
            .values
            .memory
            .map_or(u64::MAX, |max| max.saturating_sub(self.other_memory()));
        if self
            .requests
            .fetch_update(Relaxed, Relaxed, |n| {
                n.checked_add(bytes).filter(|&n| n <= max)
            })
            .is_err()
        {
            self.memory_reached.fetch_add(1, Relaxed);
            return Err(Refused::Memory);
        }
        let limits = Arc::clone(self);
        Ok(on_drop(move || {
            limits.requests.fetch_sub(bytes, Relaxed);
        }))
    }

    /// Say how much caches, queues and indexes hold now.
    pub(crate) fn measured(&self, resident: u64) {
        self.resident.store(resident, Relaxed);
    }

    pub(crate) fn limits_memory(&self) -> bool {
        self.values.memory.is_some()
    }

    pub(crate) fn receive(&self, bytes: usize) -> Result<(), Refused> {
        self.ingest.take(bytes as u64).map_err(Refused::Ingest)
    }

    /// Count what arrived. [`Self::receive`] came first.
    pub(crate) fn received(&self, bytes: usize) {
        self.ingest.done(bytes as u64, true);
    }

    /// Ask to store about `bytes`, before anything becomes visible. What is
    /// really written counts through [`Self::wrote`], so the estimate is given
    /// back when the result is dropped.
    pub(crate) fn store(self: &Arc<Self>, bytes: usize) -> Result<impl Send + use<>, Refused> {
        let bytes = bytes as u64;
        self.write.take(bytes).map_err(Refused::Write)?;
        let limits = Arc::clone(self);
        Ok(on_drop(move || limits.write.give_back(bytes)))
    }

    pub(crate) fn wrote(&self, bytes: u64) {
        if bytes > 0 {
            self.write.done(bytes, false);
        }
    }

    /// Start one piece of background work that writes, if it is its turn after
    /// `waited`. The work ends when the result is dropped.
    pub(crate) fn start_background(
        self: &Arc<Self>,
        waited: Duration,
    ) -> Option<impl Send + use<>> {
        if waited < BACKGROUND_PATIENCE && !self.write.is_calm() {
            if waited.is_zero() {
                self.write.reached.fetch_add(1, Relaxed);
            }
            return None;
        }
        self.start_background_read(waited)
    }

    /// Like [`Self::start_background`] for work that only reads.
    pub(crate) fn start_background_read(
        self: &Arc<Self>,
        waited: Duration,
    ) -> Option<impl Send + use<>> {
        // A quarter, so that most threads stay free for requests.
        let max = self.values.threads.map_or(usize::MAX, |n| n.div_ceil(4));
        if self
            .background
            .fetch_update(Relaxed, Relaxed, |n| (n < max).then_some(n + 1))
            .is_err()
        {
            if waited.is_zero() {
                self.waited_for_thread();
            }
            return None;
        }
        let work = self.work();
        let limits = Arc::clone(self);
        Some(on_drop(move || {
            drop(work);
            limits.background.fetch_sub(1, Relaxed);
        }))
    }

    /// How long to rest after background work on `bytes` that took `cpu`.
    pub(crate) fn rest(&self, bytes: u64, cpu: Duration) -> Duration {
        let meter = |meter: &Mutex<Meter>, n| {
            meter.lock().unwrap_or_else(PoisonError::into_inner).add(n);
        };
        meter(&self.background_bytes, bytes);
        meter(&self.background_cpu, cpu.as_micros() as u64);
        let rate = self.values.background_rate();
        let for_rate = Duration::from_secs_f64(bytes as f64 / rate as f64);
        let for_cpu = cpu.mul_f64(1.0 / self.values.cpu_ratio - 1.0);
        if for_cpu > for_rate {
            self.background_cpu_slept.fetch_add(1, Relaxed);
        } else if !for_rate.is_zero() {
            self.background_slept.fetch_add(1, Relaxed);
        }
        for_rate.max(for_cpu)
    }

    pub(crate) fn stats(&self) -> LimitsStats {
        let meter = |meter: &Mutex<Meter>| {
            meter.lock().unwrap_or_else(PoisonError::into_inner).value() as f64
        };
        LimitsStats {
            max_threads: LimitUse {
                limit: self.values.threads.map(|n| n as f64),
                used: self.threads.load(Relaxed) as f64,
                reached: self.threads_reached.load(Relaxed),
            },
            max_memory_bytes: LimitUse {
                limit: self.values.memory.map(|n| n as f64),
                used: (self.other_memory() + self.requests.load(Relaxed)) as f64,
                reached: self.memory_reached.load(Relaxed),
            },
            max_connections: LimitUse {
                limit: Some(self.values.connections as f64),
                used: self.connections.load(Relaxed) as f64,
                reached: self.connections_reached.load(Relaxed),
            },
            max_ingest_bytes_per_sec: self.ingest.usage(),
            max_write_bytes_per_sec: self.write.usage(),
            background_bytes_per_sec: LimitUse {
                limit: Some(self.values.background_rate() as f64),
                used: meter(&self.background_bytes),
                reached: self.background_slept.load(Relaxed),
            },
            background_cpu_ratio: LimitUse {
                limit: Some(self.values.cpu_ratio),
                used: meter(&self.background_cpu) / 1e6,
                reached: self.background_cpu_slept.load(Relaxed),
            },
        }
    }
}

/// The limits for `vela capabilities`: from the server that runs with this
/// configuration, or else only the configured values.
pub fn report(
    config: &LimitsConfig,
    server: &crate::config::ServerConfig,
) -> Result<Value, String> {
    let values = Values::parse(config).map_err(|(field, why)| format!("limits.{field}: {why}"))?;
    let running = server.effective_http_listen().and_then(|listen| {
        let agent: ureq::Agent = ureq::Agent::config_builder()
            .timeout_global(Some(Duration::from_secs(2)))
            .build()
            .into();
        let mut response = agent.get(format!("http://{listen}/stats")).call().ok()?;
        let stats: crate::StatsResponse = response.body_mut().read_json().ok()?;
        Some(stats.limits)
    });
    if let Some(stats) = running {
        return Ok(json!({"source": "server", "limits": stats}));
    }
    let limit = |limit: Value| json!({"limit": limit, "used": null, "reached": null});
    Ok(json!({"source": "config", "limits": {
        "max_threads": limit(json!(values.threads)),
        "max_memory_bytes": limit(json!(values.memory)),
        "max_connections": limit(json!(values.connections)),
        "max_ingest_bytes_per_sec": limit(json!(values.ingest)),
        "max_write_bytes_per_sec": limit(json!(values.write)),
        "background_bytes_per_sec": limit(json!(values.background_rate())),
        "background_cpu_ratio": limit(json!(values.cpu_ratio)),
    }}))
}

/// The compute limits for a query that someone else sent. `None` keeps the
/// defaults of the query.
pub(crate) fn for_queries(config: &VelaConfig) -> Option<vela_compute::Limits> {
    let given = &config.compute.limits;
    let most = config.limits.max_threads;
    if *given == vela_compute::Limits::default() {
        return None;
    }
    let mut limits = given.clone();
    if let (Some(most), Ok(budget)) = (most, limits.resolve()) {
        limits.max_threads = Some(budget.max_threads.min(most));
    }
    Some(limits)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{RunningServer, start_server};
    use std::path::PathBuf;

    struct Dir(PathBuf);
    impl Dir {
        fn new(name: &str) -> Self {
            let dir =
                std::env::temp_dir().join(format!("vela-limits-{name}-{}", std::process::id()));
            let _ = std::fs::remove_dir_all(&dir);
            std::fs::create_dir_all(&dir).unwrap();
            Self(dir)
        }
        fn config(&self, limits: &str) -> VelaConfig {
            toml::from_str(&format!(
                "machine = 'node'\n[storage]\ndata_dir = '{}'\n[server]\nhttp_listen = '127.0.0.1:0'\nmax_request_bytes = '1 MiB'\n[limits]\n{limits}",
                self.0.join("data").display()
            ))
            .unwrap()
        }
    }
    impl Drop for Dir {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    /// Run `test` while the server runs.
    fn with_server(config: &VelaConfig, test: impl FnOnce(&RunningServer, &str)) {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        let server = runtime.block_on(start_server(config, None)).unwrap();
        let url = format!("http://{}", server.http_addr.unwrap());
        test(&server, &url);
        assert!(runtime.block_on(server.shutdown()).drained_cleanly);
    }

    /// One request with `count` records for each of two streams.
    fn logs(request: usize, count: usize) -> String {
        let now = vela_fs::now_epoch_ms() * 1_000_000;
        let resource = |service: &str| {
            let records: Vec<Value> = (0..count)
                .map(|n| {
                    json!({
                        "timeUnixNano": now.to_string(),
                        "body": {"stringValue": format!("request {request} record {n}")}
                    })
                })
                .collect();
            json!({
                "resource": {"attributes": [
                    {"key": "service.name", "value": {"stringValue": service}}
                ]},
                "scopeLogs": [{"logRecords": records}]
            })
        };
        json!({"resourceLogs": [resource("first"), resource("second")]}).to_string()
    }

    /// The status and `Retry-After`.
    fn send(url: &str, body: &str) -> (u16, Option<u64>) {
        let agent: ureq::Agent = ureq::Agent::config_builder()
            .http_status_as_error(false)
            .build()
            .into();
        let response = agent
            .post(format!("{url}/v1/logs"))
            .header("Content-Type", "application/json")
            .send(body)
            .unwrap();
        let wait = response
            .headers()
            .get("Retry-After")
            .map(|v| v.to_str().unwrap().parse().unwrap());
        (response.status().as_u16(), wait)
    }

    fn stored(server: &RunningServer, stream: &str) -> Vec<String> {
        server.manager.flush_all();
        let dir = server.manager.data_dir().join("logs").join(stream);
        let spec = vela_core::QuerySpec {
            limit: 100_000,
            max_bytes: 1 << 30,
            ..Default::default()
        };
        let mut bodies: Vec<String> = vela_fs::query_dir_report(dir, &spec)
            .unwrap()
            .records
            .into_iter()
            .map(|row| row.msg)
            .collect();
        bodies.sort();
        bodies
    }

    /// Send requests until `refusals` were refused, and compare what the
    /// server accepted with what it stored.
    fn refuses_whole_requests(limits: &str, reached: impl Fn(&LimitsStats) -> LimitUse) {
        let dir = Dir::new(&limits[..12]);
        with_server(&dir.config(limits), |server, url| {
            let mut expected = Vec::new();
            let mut refused = 0;
            for request in 0.. {
                let body = logs(request, 200);
                let (status, wait) = send(url, &body);
                match status {
                    200 => {
                        expected.extend((0..200).map(|n| format!("request {request} record {n}")));
                    }
                    429 => {
                        assert!(wait.unwrap() >= 1);
                        refused += 1;
                        if refused > 1 {
                            break;
                        }
                        // The same request gets through after the wait.
                        std::thread::sleep(Duration::from_secs(wait.unwrap()));
                        assert_eq!(send(url, &body).0, 200);
                        expected.extend((0..200).map(|n| format!("request {request} record {n}")));
                    }
                    status => panic!("{status}"),
                }
                assert!(request < 1000, "the limit has no effect");
            }
            expected.sort();
            assert_eq!(stored(server, "first"), expected);
            assert_eq!(stored(server, "second"), expected);
            let stats = server.manager.stats();
            assert_eq!(stats.ingest.logs_accepted, 2 * expected.len() as u64);
            assert!(reached(&stats.limits).reached >= 2);
        });
    }

    #[test]
    fn ingest_rate_refuses_whole_requests() {
        refuses_whole_requests("max_ingest_bytes_per_sec = '64 KiB'", |stats| {
            stats.max_ingest_bytes_per_sec
        });
    }

    #[test]
    fn a_sender_gets_the_refusal_and_not_a_reset() {
        let dir = Dir::new("large");
        let config = dir.config("max_ingest_bytes_per_sec = '100'");
        with_server(&config, |_, url| {
            assert_eq!(send(url, &logs(0, 1)).0, 200);
            let large = logs(1, 4000);
            assert!(large.len() > 600_000, "{}", large.len());
            for _ in 0..20 {
                let (status, wait) = send(url, &large);
                assert_eq!(status, 429);
                assert!(wait.unwrap() >= 1);
            }
        });
    }

    #[test]
    fn write_rate_refuses_whole_requests() {
        refuses_whole_requests("max_write_bytes_per_sec = '64 KiB'", |stats| {
            stats.max_write_bytes_per_sec
        });
    }

    #[test]
    fn memory_is_counted_and_refused() {
        let dir = Dir::new("memory");
        let error = check(&dir.config("max_memory_bytes = '33 MiB'")).unwrap_err();
        assert_eq!(error.0, "max_memory_bytes");
        // 32 MiB of reserve, and 20 MiB for the largest request.
        let config = dir.config("max_memory_bytes = '52 MiB'");
        assert!(check(&dir.config("max_memory_bytes = '51 MiB'")).is_err());
        with_server(&config, |server, url| {
            let limits = &server.manager.limits;
            assert_eq!(send(url, &logs(0, 1)).0, 200);
            let other = limits.hold_memory(20 << 20).ok().unwrap();
            assert_eq!(send(url, &logs(1, 1)), (503, Some(1)));
            assert!(limits.stats().max_memory_bytes.used >= f64::from(52 << 20));
            drop(other);
            // A large cache leaves less for requests.
            limits.measured(20 << 20);
            assert_eq!(send(url, &logs(2, 1)).0, 503);
            server.manager.measure_memory();
            assert_eq!(send(url, &logs(3, 1)).0, 200);
            assert_eq!(limits.stats().max_memory_bytes.reached, 2);
            assert_eq!(limits.requests.load(Relaxed), 0);
            assert_eq!(
                stored(server, "first"),
                ["request 0 record 0", "request 3 record 0"]
            );
        });
    }

    #[test]
    fn connections_over_the_limit_are_closed() {
        use std::io::Read as _;
        let dir = Dir::new("connections");
        with_server(&dir.config("max_connections = 1"), |server, url| {
            let address = url.strip_prefix("http://").unwrap();
            let first = std::net::TcpStream::connect(address).unwrap();
            let limits = &server.manager.limits;
            while limits.stats().max_connections.used < 1.0 {
                std::thread::yield_now();
            }
            let mut second = std::net::TcpStream::connect(address).unwrap();
            assert_eq!(second.read(&mut [0]).unwrap_or(0), 0);
            assert_eq!(limits.stats().max_connections.reached, 1);
            drop(first);
            while limits.stats().max_connections.used > 0.0 {
                std::thread::yield_now();
            }
            assert_eq!(send(url, &logs(0, 1)).0, 200);
        });
    }

    #[test]
    fn one_thread_still_serves_everything() {
        let dir = Dir::new("threads");
        with_server(&dir.config("max_threads = 1"), |server, url| {
            std::thread::scope(|scope| {
                for client in 0..8 {
                    scope.spawn(move || {
                        for n in 0..10 {
                            assert_eq!(send(url, &logs(client * 10 + n, 50)).0, 200);
                        }
                    });
                }
                scope.spawn(|| {
                    // Reclamation and sync go on meanwhile.
                    for _ in 0..10 {
                        server.manager.enforce_global_cap();
                        server.manager.sync_all_logs().unwrap();
                    }
                });
            });
            assert_eq!(stored(server, "first").len(), 8 * 10 * 50);
            let limits = &server.manager.limits;
            // Background work has its own turn, one at a time.
            let turn = limits.start_background(Duration::ZERO);
            assert!(turn.is_some());
            assert!(limits.start_background(Duration::ZERO).is_none());
            assert!(limits.start_background(BACKGROUND_PATIENCE).is_none());
            assert_eq!(send(url, &logs(0, 1)).0, 200);
            drop(turn);
            assert!(limits.start_background(Duration::ZERO).is_some());
        });
    }

    #[test]
    fn background_work_yields_before_ingest_is_refused() {
        let dir = Dir::new("background");
        let limits = Limits::new(&dir.config(
            "max_write_bytes_per_sec = '1000000'\nbackground_bytes_per_sec = '1000'\nbackground_cpu_ratio = 0.25",
        ))
        .unwrap();
        assert!(limits.start_background(Duration::ZERO).is_some());
        limits.wrote(700_000);
        assert!(limits.start_background(Duration::ZERO).is_none());
        assert!(limits.store(1000).is_ok());
        // It does not wait forever.
        assert!(limits.start_background(BACKGROUND_PATIENCE).is_some());
        limits.wrote(2_000_000);
        assert!(matches!(limits.store(1), Err(Refused::Write(_))));

        let second = Duration::from_secs(1);
        assert_eq!(limits.rest(2000, Duration::ZERO), 2 * second);
        assert_eq!(limits.rest(10, second), 3 * second);
        let stats = limits.stats();
        assert_eq!(stats.background_bytes_per_sec.reached, 1);
        assert_eq!(stats.background_cpu_ratio.reached, 1);
        assert_eq!(stats.max_write_bytes_per_sec.reached, 2);
    }

    #[test]
    fn a_remote_query_uses_the_compute_limits() {
        let dir = Dir::new("query");
        let free = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let address = free.local_addr().unwrap();
        drop(free);
        let ask = |limits: &str| {
            let config = dir.config(&format!(
                "max_threads = 2\n[query_api]\nlisten = '{address}'\n{limits}"
            ));
            let mut answer = Value::Null;
            with_server(&config, |_, url| {
                assert_eq!(send(url, &logs(0, 10)).0, 200);
                let now = vela_fs::now_epoch_ms();
                let query = json!({
                    "v": 1,
                    "operation": {"op": "records"},
                    "range": {"from_ms": now - 60_000, "to_ms": now + 60_000}
                });
                answer = ureq::post(format!("http://{address}/v1/query"))
                    .send_json(query)
                    .unwrap()
                    .body_mut()
                    .read_json()
                    .unwrap();
            });
            answer
        };
        assert_eq!(ask("")["coverage"], "complete");
        let late = ask("[compute.limits]\nmax_wall_ms = 0");
        assert_eq!(late["coverage"], "partial");
        assert!(late.to_string().contains(vela_compute::EXHAUSTED), "{late}");

        let config = dir.config("max_threads = 2\n[compute.limits]\nmax_threads = 8");
        assert_eq!(for_queries(&config).unwrap().max_threads, Some(2));
    }

    #[test]
    fn an_estimate_is_replaced_by_what_was_written() {
        let dir = Dir::new("estimate");
        let limits = Limits::new(&dir.config("max_write_bytes_per_sec = '1000'")).unwrap();
        // One request may be larger than the rate, and is paid back later.
        let request = limits.store(50_000).ok().unwrap();
        assert!(limits.store(1).is_err());
        limits.wrote(400);
        drop(request);
        assert!(limits.store(1).is_ok());
    }

    #[test]
    fn absent_fields_change_nothing_and_wrong_ones_are_named() {
        let dir = Dir::new("absent");
        let limits = Limits::new(&dir.config("")).unwrap();
        assert!(limits.request_slots().is_none());
        for _ in 0..1000 {
            limits.wrote(1 << 40);
            assert!(limits.store(1 << 40).is_ok());
            assert!(limits.receive(1 << 40).is_ok());
            assert!(limits.start_background(Duration::ZERO).is_some());
        }
        assert_eq!(limits.stats().max_connections.limit, Some(128.0));
        assert_eq!(limits.stats().max_memory_bytes.limit, None);
        assert_eq!(for_queries(&dir.config("max_threads = 1")), None);
        for (wrong, field) in [
            ("max_threads = 0", "max_threads"),
            ("max_connections = 0", "max_connections"),
            ("max_write_bytes_per_sec = '0'", "max_write_bytes_per_sec"),
            ("background_cpu_ratio = 1.5", "background_cpu_ratio"),
            ("background_bytes_per_sec = 'x'", "background_bytes_per_sec"),
        ] {
            assert_eq!(check(&dir.config(wrong)).unwrap_err().0, field);
        }
    }
}
