//! The HTTP path only offers fixed-size updates. The accumulator worker
//! owns all tuples and never takes a storage lock. Snapshots cross a bounded
//! channel to the raw writer on the independent flush timer.
use crate::{
    ancestors::id,
    config::{RedMetricsConfig, parse_byte_size},
};
use clio_core::{Definition, ExplicitHistogram, Number, diagnostics::scrub_text};
use clio_otlp::{
    AggregationTemporality::Cumulative, MetricStreamIdentity, OtlpMetricData, OtlpMetricPoint,
    OtlpSpan, SpanKind, SpanStatusCode,
};
use std::{
    hash::{BuildHasher, Hash, Hasher, RandomState},
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering},
        mpsc::{self, SyncSender},
    },
    time::{SystemTime, UNIX_EPOCH},
};

const BOUNDS: [f64; 11] = [0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1., 2.5, 5., 10.];
const OTHER: &str = "__other__";
const PAIRS: usize = 6 * 3;

#[derive(Clone, Copy, Hash, PartialEq, Eq)]
struct Label([u8; 128]);
impl Label {
    fn new(s: &str) -> Self {
        let s = if s.is_empty()
            || s.len() > 128
            || s.contains(['\0', '?', '#'])
            || s.contains("://")
            || scrub_text(s) != s
        {
            OTHER
        } else {
            s
        };
        let mut b = [0; 128];
        b[..s.len()].copy_from_slice(s.as_bytes());
        Self(b)
    }
    fn text(&self) -> &str {
        std::str::from_utf8(&self.0).unwrap().trim_end_matches('\0')
    }
}

#[derive(Clone, Copy, Hash, PartialEq, Eq, Default)]
// Two compact enums plus this label fit the previous pair of string slices.
struct Release([u8; 30]);
impl Release {
    fn normalized(value: &str) -> Self {
        let mut bytes = [0; 30];
        let value = if !value.is_empty()
            && value.len() <= bytes.len()
            && value
                .bytes()
                .all(|c| c.is_ascii_alphanumeric() || b"._+-".contains(&c))
            && scrub_text(value) == value
        {
            value
        } else {
            "unknown"
        };
        bytes[..value.len()].copy_from_slice(value.as_bytes());
        Self(bytes)
    }
    fn text(&self) -> &str {
        std::str::from_utf8(&self.0).unwrap().trim_end_matches('\0')
    }
}
pub(crate) struct Update {
    release: Release,
    service: Label,
    name: Label,
    kind: SpanKind,
    status: SpanStatusCode,
    duration: f64,
    exemplar: Option<[u8; 16]>,
}
impl Update {
    pub(crate) fn new(def: &Definition, s: &OtlpSpan) -> Self {
        Self {
            release: Release::normalized(
                def.resource
                    .as_ref()
                    .and_then(|r| r.get("attributes"))
                    .and_then(|a| a.get("service.version"))
                    .and_then(serde_json::Value::as_str)
                    .unwrap_or("unknown"),
            ),
            service: Label::new(def.service_name().unwrap_or("unknown")),
            name: Label::new(&s.name),
            kind: s.kind,
            status: s.status_code,
            duration: s.duration_ms() / 1000.,
            exemplar: if s.is_failure() {
                id(&s.trace_id)
            } else {
                None
            },
        }
    }
}
struct Service {
    name: Label,
    ordinary: usize,
    overflow: usize,
}
#[derive(PartialEq, Eq)]
struct Key {
    release: Release,
    service: usize,
    name: Label,
    kind: SpanKind,
    status: SpanStatusCode,
}
impl Hash for Key {
    fn hash<H: Hasher>(&self, h: &mut H) {
        (
            self.service,
            self.name,
            self.kind as u8,
            self.status as u8,
            self.release,
        )
            .hash(h);
    }
}
struct Tuple {
    key: Key,
    next: usize,
    count: i64,
    buckets: [u64; 12],
    sum: f64,
    exemplar: Option<[u8; 16]>,
}
struct Accumulator {
    include_release: bool,
    services: Vec<Service>,
    tuples: Vec<Tuple>,
    heads: Box<[usize]>,
    hash: RandomState,
    per: usize,
    reserved: usize,
}
impl Accumulator {
    fn new(c: &RedMetricsConfig, bytes: usize) -> Self {
        // No strings, hash table growth, or heap-owned exemplar data in a slot.
        let per = c.max_series_per_service / 2;
        // Six kinds and three statuses need 36 series. At the allowed
        // 32-series minimum all 16 slots are overflow slots. Further
        // distinct pairs are reported as loss, never admitted past the cap.
        let reserve = PAIRS.min(per);
        let total = (c.max_global_series / 2).min(
            (bytes - size_of::<Service>())
                / (size_of::<Tuple>()
                    + size_of::<usize>()
                    + size_of::<Service>().div_ceil(reserve)),
        );
        let services = c.max_services.min(total.div_ceil(reserve));
        Self {
            include_release: c.include_release,
            services: Vec::with_capacity(services),
            tuples: Vec::with_capacity(total),
            heads: vec![usize::MAX; total].into_boxed_slice(),
            hash: RandomState::new(),
            per,
            reserved: 0,
        }
    }
    fn service(&mut self, mut name: Label) -> Option<usize> {
        if let Some(i) = self.services.iter().position(|s| s.name == name) {
            return Some(i);
        }
        if self.services.len() + 1 >= self.services.capacity() {
            name = Label::new(OTHER);
            if let Some(i) = self.services.iter().position(|s| s.name == name) {
                return Some(i);
            }
        }
        let reserve = PAIRS.min(self.per).min(self.tuples.capacity());
        if self.services.len() == self.services.capacity()
            || self.reserved + reserve > self.tuples.capacity()
        {
            return None;
        }
        self.reserved += reserve;
        self.services.push(Service {
            name,
            ordinary: 0,
            overflow: 0,
        });
        Some(self.services.len() - 1)
    }
    fn locate(&self, k: &Key) -> (usize, Option<usize>) {
        let b = self.hash.hash_one(k) as usize % self.heads.len();
        let mut i = self.heads[b];
        while i != usize::MAX {
            if self.tuples[i].key == *k {
                return (b, Some(i));
            }
            i = self.tuples[i].next;
        }
        (b, None)
    }
    fn add(&mut self, u: &Update) -> Option<()> {
        let service = self.service(u.service)?;
        let mut key = Key {
            release: if self.include_release {
                u.release
            } else {
                Release::default()
            },
            service,
            name: u.name,
            kind: u.kind,
            status: u.status,
        };
        let (mut b, mut slot) = self.locate(&key);
        let other = Label::new(OTHER);
        let reserve = PAIRS.min(self.per).min(self.tuples.capacity());
        if slot.is_none()
            && (self.reserved >= self.tuples.capacity()
                || self.services[service].ordinary >= self.per - reserve)
        {
            key.name = other;
            key.release = Release::default();
            (b, slot) = self.locate(&key);
        }
        let i = if let Some(i) = slot {
            i
        } else {
            if key.name == other {
                if self.services[service].overflow >= reserve {
                    return None;
                }
                self.services[service].overflow += 1;
            } else {
                self.services[service].ordinary += 1;
                self.reserved += 1;
            }
            let i = self.tuples.len();
            self.tuples.push(Tuple {
                key,
                next: self.heads[b],
                count: 0,
                buckets: [0; 12],
                sum: 0.,
                exemplar: None,
            });
            self.heads[b] = i;
            i
        };
        let t = &mut self.tuples[i];
        t.count = t.count.checked_add(1)?;
        t.sum += u.duration;
        t.buckets[BOUNDS.partition_point(|&b| u.duration > b)] += 1;
        if u.exemplar.is_some() {
            t.exemplar = u.exemplar;
        }
        Some(())
    }
    fn points(&self, t: &Tuple, start: u64, time: u64) -> [OtlpMetricPoint; 2] {
        let service = self.services[t.key.service].name.text();
        let (identity, stream_fingerprint) =
            MetricStreamIdentity::scoped_service("clio.span_red", "1");
        let mut calls = OtlpMetricPoint {
            service: service.into(),
            stream_fingerprint,
            stream_identity: Arc::new(identity),
            attributes: [
                ("service", service),
                ("span_name", t.key.name.text()),
                ("kind", t.key.kind.as_str()),
                ("status", t.key.status.as_str()),
            ]
            .into_iter()
            .map(|(k, v)| (k.into(), v.into()))
            .collect(),
            name: "clio_span_calls_total".into(),
            unit: "1".into(),
            start_time_unix_nano: start,
            time_unix_nano: time,
            received_unix_nano: time,
            has_explicit_time: true,
            flags: 0,
            data: OtlpMetricData::Sum {
                value: Number::int(t.count),
                temporality: Cumulative,
                is_monotonic: true,
            },
        };
        if self.include_release {
            let release = t.key.release.text();
            calls.attributes.insert(
                "service.version".into(),
                if release.is_empty() {
                    "unknown"
                } else {
                    release
                }
                .into(),
            );
        }
        let hist = OtlpMetricPoint {
            name: "clio_span_duration_seconds".into(),
            unit: "s".into(),
            data: OtlpMetricData::Histogram {
                temporality: Cumulative,
                histogram: ExplicitHistogram {
                    count: t.count as u64,
                    sum: Some(t.sum),
                    min: None,
                    max: None,
                    bounds: BOUNDS.to_vec(),
                    bucket_counts: t.buckets.to_vec(),
                },
            },
            ..calls.clone()
        };
        [calls, hist]
    }
}

#[allow(clippy::large_enum_variant)] // Inline updates keep queue allocations fixed.
enum Command {
    Add(Update),
    Flush(u64, SyncSender<Vec<OtlpMetricPoint>>),
}
pub(crate) struct Worker {
    tx: SyncSender<Command>,
    dropped: Arc<AtomicU64>,
    state: Mutex<FlushState>,
}
struct FlushState {
    last: u64,
    pending: u64,
    from: u64,
}

fn now() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos() as u64
}
impl Worker {
    pub(crate) fn start(c: &RedMetricsConfig) -> Result<Option<Self>, String> {
        if !c.enabled {
            return Ok(None);
        }
        let start = now();
        let bytes = parse_byte_size(&c.max_memory_bytes)? as usize;
        let slot = size_of::<Command>() + 32;
        let capacity = (bytes / 8 / slot).min(1024);
        let mut acc = Accumulator::new(c, bytes - capacity * slot - 4096);
        let (tx, rx) = mpsc::sync_channel(capacity);
        let dropped = Arc::new(AtomicU64::new(0));
        let losses = dropped.clone();
        std::thread::Builder::new()
            .name("span-red".into())
            .spawn(move || {
                while let Ok(cmd) = rx.recv() {
                    match cmd {
                        Command::Add(u) => {
                            if acc.add(&u).is_none() {
                                losses.fetch_add(1, Ordering::Relaxed);
                            }
                        }
                        Command::Flush(time, out) => {
                            for chunk in acc.tuples.chunks(128) {
                                let points = chunk
                                    .iter()
                                    .flat_map(|t| acc.points(t, start, time))
                                    .collect();
                                if out.send(points).is_err() {
                                    break;
                                }
                            }
                        }
                    }
                }
            })
            .map_err(|e| e.to_string())?;
        Ok(Some(Self {
            tx,
            dropped,
            state: Mutex::new(FlushState {
                last: start,
                pending: 0,
                from: start,
            }),
        }))
    }
    pub(crate) fn offer(&self, update: Update) {
        if self.tx.try_send(Command::Add(update)).is_err() {
            self.dropped.fetch_add(1, Ordering::Relaxed);
        }
    }
    pub(crate) fn flush(&self, manager: &crate::StreamManager) {
        let mut state = self.state.lock().unwrap();
        let time = now().max(state.last + 1);
        let (tx, rx) = mpsc::sync_channel(1);
        if self.tx.send(Command::Flush(time, tx)).is_err() {
            self.dropped.fetch_add(1, Ordering::Relaxed);
        }
        for points in rx {
            let out = manager.ingest_raw(points, vec![]);
            if out.storage_failed > 0 {
                state.pending = state.pending.saturating_add(out.storage_failed);
            }
        }
        let drops = self.dropped.swap(0, Ordering::Relaxed);
        manager.count_red_drops(drops);
        state.pending = state.pending.saturating_add(drops);
        if state.pending > 0 {
            let loss = clio_fs::raw::Loss {
                cause: "span RED overflow or flush failure".into(),
                source: "*".into(),
                from_ns: state.from,
                through_ns: time,
                count: state.pending,
            };
            if manager.ingest_raw(vec![], vec![loss]).storage_failed == 0 {
                state.pending = 0;
            }
        }
        if state.pending == 0 {
            state.from = time;
        }
        state.last = time;
    }
}

#[test]
fn red_preserves_http_operations_and_folds_raw_urls() {
    for (name, expected) in [
        ("GET /checkout", "GET /checkout"),
        ("POST /users/{id}", "POST /users/{id}"),
        ("/health", "/health"),
        ("https://host/a?token=x", OTHER),
        ("GET /checkout?customer=3", OTHER),
        ("/health#fragment", OTHER),
        ("GET /192.0.2.1", OTHER),
    ] {
        let mut acc = Accumulator::new(&RedMetricsConfig::default(), 16384);
        acc.add(&Update {
            release: Release::default(),
            service: Label::new("shop"),
            name: Label::new(name),
            kind: SpanKind::Server,
            status: SpanStatusCode::Ok,
            duration: 0.01,
            exemplar: None,
        })
        .unwrap();
        for p in acc.points(&acc.tuples[0], 1, 2) {
            assert_eq!(p.attributes["span_name"], expected);
        }
    }
}

#[test]
fn red_storm_reserves_pairs_and_bounds_services_and_exemplars() {
    let mut cfg = RedMetricsConfig {
        max_services: 2,
        max_series_per_service: 40,
        max_global_series: 80,
        ..Default::default()
    };
    let mut acc = Accumulator::new(&cfg, 16384);
    for i in 0..10000 {
        let u = Update {
            release: Release::default(),
            service: Label::new(&format!("app{}", i % 50)),
            name: Label::new(&format!("op{i}")),
            kind: SpanKind::Internal,
            status: SpanStatusCode::Error,
            duration: 0.005,
            exemplar: Some([i as u8; 16]),
        };
        acc.add(&u).unwrap();
    }
    assert_eq!(acc.services.len(), 2);
    assert_eq!(acc.services[1].name.text(), OTHER);
    assert_eq!(acc.tuples.len(), 6);
    assert_eq!(acc.reserved, 40);
    assert_eq!(acc.tuples.iter().map(|t| t.count).sum::<i64>(), 10000);
    assert!(
        acc.tuples
            .iter()
            .any(|t| t.exemplar == Some([9999u32 as u8; 16]))
    );
    assert_eq!(Label::new("GET https://example.org/raw").text(), OTHER);
    cfg.max_series_per_service = 32;
    let mut acc = Accumulator::new(&cfg, 16384);
    for i in 0..18 {
        let u = Update {
            release: Release::default(),
            service: Label::new("app"),
            name: Label::new("call"),
            kind: clio_otlp::SpanKind::from_proto(i / 3),
            status: clio_otlp::SpanStatusCode::from_proto(i % 3),
            duration: 0.01,
            exemplar: None,
        };
        assert_eq!(acc.add(&u).is_some(), i < 16);
    }
    assert_eq!(acc.tuples.len(), 16);
    assert!(acc.tuples.iter().all(|t| t.key.name.text() == OTHER));
}

#[test]
fn red_rate_and_histogram_quantile_across_reset() {
    use clio_compute::{
        Limits, Pacer,
        metric::{Dataset, Grid},
    };
    let mut samples = vec![];
    for start in [1_000_000_000, 3_500_000_000] {
        let mut acc = Accumulator::new(&RedMetricsConfig::default(), 16384);
        for at in if start == 1_000_000_000 {
            [2, 3]
        } else {
            [4, 5]
        } {
            acc.add(&Update {
                release: Release::default(),
                service: Label::new("shop"),
                name: Label::new("call"),
                kind: SpanKind::Internal,
                status: SpanStatusCode::Ok,
                duration: 0.005,
                exemplar: None,
            })
            .unwrap();
            samples.extend(
                acc.points(&acc.tuples[0], start, at * 1_000_000_000)
                    .map(|p| p.raw_sample().unwrap()),
            );
        }
    }
    let evaluate = |expr: &str| {
        let plan = clio_promql::compile(expr).unwrap();
        let mut data = Dataset::default();
        let pace = Pacer::new(Limits::default().resolve().unwrap(), false);
        data.load(&plan, samples.clone(), &pace).unwrap();
        let out = plan
            .run(
                Grid {
                    from_ms: 5000,
                    to_ms: 5000,
                    step_ms: 1000,
                },
                &data,
                &pace,
            )
            .unwrap();
        assert_eq!(out.steps[0].rows.len(), 1, "{out:?}");
        out.steps[0].rows[0].samples[0].value
    };
    assert!((evaluate("rate(clio_span_calls_total[5s])") - 1.).abs() < 1e-9);
    let latency = evaluate("histogram_quantile(0.95, rate(clio_span_duration_seconds[5s]))");
    assert!(latency > 0. && latency <= 0.005);
}

#[test]
fn red_release_is_bounded_and_folds_overflow() {
    for include_release in [false, true] {
        let cfg = RedMetricsConfig {
            include_release,
            max_series_per_service: 40,
            max_global_series: 40,
            ..Default::default()
        };
        let mut a = Accumulator::new(&cfg, 16384);
        for i in 0..500 {
            a.add(&Update {
                release: Release::normalized(&format!("v{i}")),
                service: Label::new("api"),
                name: Label::new("GET"),
                kind: SpanKind::Server,
                status: SpanStatusCode::Ok,
                duration: 0.1,
                exemplar: None,
            })
            .unwrap();
        }
        assert_eq!(a.tuples.len(), if include_release { 3 } else { 1 });
        for p in a.points(&a.tuples[0], 1, 2) {
            assert_eq!(
                p.attributes
                    .get("service.version")
                    .and_then(serde_json::Value::as_str),
                include_release.then_some("v0")
            );
        }
    }
    assert_eq!(Release::normalized("bad?token").text(), "unknown");
}
