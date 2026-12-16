//! Release-only sizing driver. Feed sorted backfill directly at the production
//! seal encoder boundary. Independent UTC days can compact in parallel.
use super::*;
use crate::raw::tests::Temp;
use std::cell::Cell;
use vela_core::raw::{Kind, SampleValue, Series};

const SECOND: u64 = 1_000_000_000;
const HOUR: u64 = 3600 * SECOND;
const START: u64 = 20000 * 24 * HOUR;
const CAP: u64 = 128 << 30;
const GLOBAL: u64 = 160 << 30;
const BASE: u64 = 43_200_000;
const EXTRAS: u64 = 10 * (2 * 5760 + 3 * 2880);
const B: Budget = Budget {
    now_ns: START,
    cutoff_ns: START,
    peak: GLOBAL,
    cap: CAP,
    max_services: 512,
};

#[derive(Default, Clone, Copy, Serialize, Deserialize)]
struct Space {
    live: u64,
    allocated: u64,
    temp_peak: u64,
    total_peak: u64,
}
thread_local! {static METER:Cell<Option<Space>>=const{Cell::new(None)};}
// Charge every scratch/output write and metadata/WAL reservation. Reconcile
// released bytes at slice boundaries, so these are conservative high waters.
pub(in crate::raw) fn reserve(bytes: u64) {
    if let Some(mut s) = METER.get() {
        s.allocated += bytes;
        s.temp_peak = s.temp_peak.max(s.allocated - s.live);
        s.total_peak = s.total_peak.max(s.allocated);
        METER.set(Some(s));
    }
}
fn reset(w: &Writer) {
    let mut s = METER.get().unwrap_or_default();
    s.live = w.m.frames.iter().map(|f| f.len).sum();
    s.allocated = w.bytes().unwrap();
    METER.set(Some(s));
    reserve(0);
}

fn series() -> Vec<(Arc<Series>, u64, u64, u64)> {
    let mut all = vec![];
    for (target, period) in [
        ("cgroup", 15),
        ("database", 30),
        ("disk", 30),
        ("host", 15),
        ("network", 15),
        ("unit", 30),
    ] {
        let pull = target != "cgroup";
        for i in 0..if pull { 2000 } else { 500 } {
            let churn = pull && i < 10;
            for generation in 0..=u64::from(churn) {
                let s = Series {
                    name: format!("{target}_usage").into(),
                    service: if pull { "prometheus" } else { "node" }.into(),
                    resource: Arc::default(),
                    resource_schema: "".into(),
                    scope: if pull { "vela.pull" } else { "" }.into(),
                    scope_version: String::new(),
                    scope_schema: String::new(),
                    scope_labels: BTreeMap::new(),
                    unit: "".into(),
                    kind: Kind::Gauge,
                    labels: [
                        ("target_id", target.to_owned()),
                        ("instance", "node".into()),
                        ("zone", "a".into()),
                        ("slot", i.to_string()),
                        ("pool", (i % 16).to_string()),
                        ("generation", generation.to_string()),
                    ]
                    .into_iter()
                    .map(|(k, v)| (k.to_owned(), v.into()))
                    .collect(),
                };
                all.push((
                    serde_json::to_vec(&s).unwrap(),
                    (Arc::new(s), period, i, if churn { generation } else { 2 }),
                ));
            }
        }
    }
    all.sort_unstable_by(|a, b| (&a.1.0.name, &a.0).cmp(&(&b.1.0.name, &b.0)));
    all.into_iter().map(|(_, s)| s).collect()
}
fn day(day: u64) {
    let mut w = Writer::open(
        Path::new("."),
        EvidenceAccess::Private,
        Limits::default(),
        START,
    )
    .unwrap();
    let prefix = day * (BASE + EXTRAS) - if day == 0 { 0 } else { 50 };
    w.m.high = prefix;
    w.m.pruned = prefix;
    w.m.pruned_through = (day > 0).then_some(START + day * 24 * HOUR - 1);
    let catalog = series();
    let mut base = 0;
    let mut markers = 0;
    let mut tail = vec![];
    for hour in day * 24..day * 24 + 24 {
        let now = START + (hour + 1) * HOUR - 1;
        let mut seq = w.m.high;
        let rows = catalog
            .iter()
            .flat_map(|(s, period, i, generation)| {
                let first = hour * 3600 / period;
                (first..first + 3600 / period).filter_map(move |tick| {
                    let stale = *generation < 2 && tick % 2 != *generation;
                    if stale && tick == 0 {
                        return None;
                    }
                    let t = START + tick * period * SECOND;
                    let v = (731 * i + tick + 1) % 1000;
                    Some(Sample {
                        series: s.clone(),
                        event_ns: t,
                        start_ns: 0,
                        received_ns: t,
                        explicit_time: true,
                        flags: u32::from(stale),
                        value: if stale {
                            SampleValue::Stale
                        } else if s.scope.is_empty() {
                            SampleValue::Int(v.cast_signed())
                        } else {
                            SampleValue::Double((v as f64 / 10.).to_bits())
                        },
                    })
                })
            })
            .filter_map(|sample| {
                if matches!(sample.value, SampleValue::Stale) {
                    markers += 1;
                } else {
                    base += 1;
                }
                if hour == 719
                    && sample.series.scope.is_empty()
                    && sample.event_ns + 15 * SECOND > now
                {
                    tail.push(sample);
                    return None;
                }
                seq += 1;
                Some(Ok(Record {
                    sequence: seq,
                    sample,
                }))
            });
        reset(&w);
        w.transaction(B, |w| {
            let f = w.seal_partition(B, 1, rows)?;
            assert_eq!(f.first, w.m.high + 1);
            w.m.high = f.last;
            w.m.frames.push(f);
            Ok(())
        })
        .unwrap();
        let now_ns = if hour == 719 { now } else { now + 1 };
        while w.pending_promotion(now_ns) {
            reset(&w);
            w.maintain(Budget { now_ns, ..B }).unwrap();
        }
    }
    assert_eq!(base, BASE);
    assert_eq!(markers, EXTRAS - if day == 0 { 50 } else { 0 });
    let now_ns = START + (day + 1) * 24 * HOUR + HOUR;
    if day < 29 {
        while w.pending_promotion(now_ns) {
            reset(&w);
            w.maintain(Budget { now_ns, ..B }).unwrap();
        }
        assert_eq!(w.m.frames.len(), 1);
        assert_eq!(w.m.frames[0].level, Some(2));
    } else {
        reset(&w);
        let b = Budget {
            now_ns: now_ns - HOUR - 1,
            ..B
        };
        assert_eq!(
            w.append(tail.into_iter().map(Ok), [], b)
                .unwrap()
                .accepted
                .len(),
            500
        );
        w.maintain(b).unwrap();
        assert!(!w.pending_promotion(b.now_ns));
    }
    let m = Manifest::load(&w.root).unwrap();
    assert_eq!(m.high, (day + 1) * (BASE + EXTRAS) - 50);
    assert_eq!(m.pruned, prefix);
    assert!(m.losses.is_empty() && m.damaged == 0);
    eprintln!("day {} drained", day + 1);
    fs::write(
        "space.json",
        serde_json::to_vec(&METER.take().unwrap()).unwrap(),
    )
    .unwrap();
}
#[test]
#[ignore = "full 30-day release gate, invoked by metric_sizing.py"]
#[allow(clippy::assertions_on_constants)] // Debug CI compiles this ignored release test.
fn full_density() {
    assert!(
        !cfg!(debug_assertions),
        "density gate requires cargo test --release"
    );
    if let Ok(index) = std::env::var("VELA_DENSITY_DAY") {
        day(index.parse().unwrap());
        return;
    }
    // Isolate each one-arena owner just like the live benchmark.
    let tasks: Vec<_> = (0..30)
        .map(|d| {
            std::thread::spawn(move || {
                let dir = Temp::new();
                let status = std::process::Command::new(std::env::current_exe().unwrap())
                    .args([
                        "--exact",
                        "raw::writer::density::full_density",
                        "--ignored",
                        "--nocapture",
                    ])
                    .current_dir(&dir.0)
                    .env("VELA_DENSITY_DAY", d.to_string())
                    .stdout(std::process::Stdio::null())
                    .status()
                    .unwrap();
                assert!(status.success());
                let m = Manifest::load(&dir.0.join(ROOT)).unwrap();
                let space: Space =
                    serde_json::from_slice(&fs::read(dir.0.join("space.json")).unwrap()).unwrap();
                (dir, m, space)
            })
        })
        .collect();
    let dir = Temp::new();
    let mut w = Writer::open(&dir.0, EvidenceAccess::Private, Limits::default(), START).unwrap();
    let (mut temp, mut total) = (0, 0);
    let mut frames = vec![];
    let days: Vec<_> = tasks
        .into_iter()
        .map(std::thread::JoinHandle::join)
        .collect();
    for result in days {
        let (source, m, space) = result.unwrap();
        temp += space.temp_peak;
        total += space.total_peak;
        for mut f in m.frames {
            let path = source.0.join(ROOT).join(f.name());
            f.generation = 1;
            f.file = frames.len() as u64 + 1;
            fs::rename(path, w.root.join(f.name())).unwrap();
            frames.push(f);
        }
    }
    frames.sort_by_key(|f| f.first);
    let mut high = 0;
    for f in &frames {
        assert_eq!(f.first, high + 1);
        assert_eq!(f.last, high + f.count);
        high = f.last;
    }
    assert_eq!(high, 1_296_000_000 + 30 * EXTRAS - 50);
    secure::sync_dir(&w.root).unwrap();
    // Use maximum-width generation and file numbers to project the
    // compacted inventory even for a long-running owner.
    let mut projected_frames = frames.clone();
    for (i, frame) in projected_frames.iter_mut().enumerate() {
        frame.generation = u64::MAX;
        frame.file = u64::MAX - i as u64;
    }
    let projected = serde_json::to_vec(&Manifest {
        generation: u64::MAX,
        frames: projected_frames,
        high,
        ..w.m.clone()
    })
    .unwrap()
    .len();
    reset(&w);
    w.transaction(B, |w| {
        w.m.frames = frames;
        w.m.high = high;
        Ok(())
    })
    .unwrap();
    let m = Manifest::load(&w.root).unwrap();
    let measured = w.root.join(m.name()).metadata().unwrap().len();
    let live = w.bytes().unwrap();
    let blocks: u64 = m.frames.iter().filter(|f| f.block).map(|f| f.len).sum();
    let wal: u64 = m.frames.iter().filter(|f| !f.block).map(|f| f.len).sum();
    let metadata = live - blocks - wal;
    let extra = METER.take().unwrap().total_peak - blocks - wal;
    total += extra;
    temp += extra;
    assert!(!w.pending_promotion(START + 720 * HOUR - 1));
    println!(
        "base 1296000000 extras {} retained {high} frames {} projected {projected} manifest {measured} live {live} blocks {blocks} wal {wal} metadata {metadata} bytes/sample {} peak temporary bound {temp} peak total bound {total}",
        high - 1_296_000_000,
        m.frames.len(),
        live as f64 / high as f64
    );
    assert_eq!(m.retained(), Some(high));
    assert!(wal > 0 && m.frames.len() <= 64 && projected < 128 << 10 && measured < 128 << 10);
    assert!(live <= 6 * high && total <= CAP.min(GLOBAL));
}
