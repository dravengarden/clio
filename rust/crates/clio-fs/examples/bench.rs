//! Benchmark gates (design/query.md §7), Linux only:
//!
//! - application impact: `Logger::log` p99 ≤ 2 µs at 10 000 records/s of
//!   ~200-byte records;
//! - writer CPU (all threads except the caller) ≤ 2 % of one core;
//! - bytes written per stored line byte (write amplification) ≤ 1.2; the
//!   size of `record` lines relative to legacy rows is reported too.
//!
//! `cargo run --release -p clio-fs --example bench [-- <seconds>]`; exits 1
//! when a gate fails.

use clio_core::{Attr, LegacyRowView, Resource, Row, Severity};
use clio_fs::{AsyncLogWriter, Policy, WriterOptions};
use std::collections::BTreeMap;
use std::time::{Duration, Instant};

const RATE: u64 = 10_000;

/// CPU seconds from a `/proc/.../stat` line (utime + stime).
fn cpu_secs(path: &str) -> f64 {
    let text = std::fs::read_to_string(path).unwrap_or_default();
    let after = text.rsplit_once(") ").map_or("", |(_, rest)| rest);
    let fields: Vec<&str> = after.split_whitespace().collect();
    let ticks: f64 = fields.get(11).and_then(|v| v.parse().ok()).unwrap_or(0.0)
        + fields.get(12).and_then(|v| v.parse().ok()).unwrap_or(0.0);
    ticks / 100.0
}

/// Bytes this process passed to write(2) (`wchar` in /proc/self/io).
fn written_bytes() -> u64 {
    std::fs::read_to_string("/proc/self/io")
        .unwrap_or_default()
        .lines()
        .find_map(|l| l.strip_prefix("wchar: "))
        .and_then(|v| v.trim().parse().ok())
        .unwrap_or(0)
}

fn record(i: u64) -> Row {
    let mut fields = BTreeMap::new();
    fields.insert(
        "http.route".to_owned(),
        serde_json::json!("/v1/orders/{id}"),
    );
    fields.insert(
        "latency_ms".to_owned(),
        serde_json::json!((i % 97) as f64 * 1.5),
    );
    Row {
        ts_ms: 1_796_000_000_000 + i,
        id: None,
        level: if i.is_multiple_of(50) {
            Severity::Error
        } else {
            Severity::Info
        },
        service: "bench-api".to_owned(),
        code: None,
        trace_id: None,
        msg: format!(
            "request {i} handled for tenant-{} in region eu-west",
            i % 13
        ),
        clio_service_id: None,
        fields,
    }
}

fn main() {
    let seconds: u64 = std::env::args()
        .nth(1)
        .and_then(|s| s.parse().ok())
        .unwrap_or(10);
    let dir = std::env::temp_dir().join(format!("clio-bench-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let policy = Policy {
        segment_bytes: 16 * 1024 * 1024,
        ..Policy::default()
    };
    let writer = AsyncLogWriter::open(&dir, Some(policy), &WriterOptions::default()).expect("open");
    let log = writer.logger(Resource::service("bench-api"));

    let total = RATE * seconds;
    let legacy_bytes: u64 = (0..total)
        .map(|i| serde_json::to_vec(&record(i)).map_or(0, |v| v.len() as u64 + 1))
        .sum();
    // Stored line size: the `record` line plus `,"res":1` and the newline.
    let line_bytes: u64 = (0..total)
        .map(|i| {
            let rec = record(i);
            let view = LegacyRowView {
                record: &rec,
                received_unix_nano: 1_796_000_000_000_000_000,
            };
            serde_json::to_vec(&view).map_or(0, |v| v.len() as u64 + 9)
        })
        .sum();
    let records: Vec<Row> = (0..total.min(100_000)).map(record).collect();
    let main_cpu0 = cpu_secs("/proc/thread-self/stat");
    let proc_cpu0 = cpu_secs("/proc/self/stat");
    let written0 = written_bytes();
    let mut lat = Vec::with_capacity(total as usize);
    let mut noise = Vec::with_capacity(total as usize);
    let start = Instant::now();
    let interval = Duration::from_nanos(1_000_000_000 / RATE);
    for i in 0..total {
        // Busy-wait pacing models an application doing work between log
        // calls. Sleeping instead lets the core idle and measures cache and
        // frequency wake-up (p99 ≈ 2 µs for serialization alone), not Clio.
        let due = start + interval * u32::try_from(i).unwrap_or(u32::MAX);
        while Instant::now() < due {
            std::hint::spin_loop();
        }
        let rec = &records[(i as usize) % records.len()];
        // The same timed region with no work: scheduler and timer noise.
        let t = Instant::now();
        std::hint::black_box(rec);
        noise.push(t.elapsed().as_nanos() as u64);
        let t = Instant::now();
        let ok = log.log(
            rec.level,
            &rec.msg,
            &[
                Attr::new("http.route", "/v1/orders/{id}"),
                Attr::float("latency_ms", (i % 97) as f64 * 1.5),
            ],
        );
        lat.push(t.elapsed().as_nanos() as u64);
        assert!(ok, "record dropped");
    }
    let elapsed = start.elapsed().as_secs_f64();
    let main_cpu = cpu_secs("/proc/thread-self/stat") - main_cpu0;
    drop(log);
    drop(writer); // drains, compresses in the background thread, and stops
    let proc_cpu = cpu_secs("/proc/self/stat") - proc_cpu0;
    let written = written_bytes() - written0;
    let writer_cpu_pct = (proc_cpu - main_cpu).max(0.0) / elapsed * 100.0;
    lat.sort_unstable();
    noise.sort_unstable();
    let noise_p99 = noise[((noise.len() - 1) as f64 * 0.99) as usize] as f64 / 1000.0;
    let pct = |p: f64| lat[((lat.len() - 1) as f64 * p) as usize] as f64 / 1000.0;
    let ratio = written as f64 / line_bytes as f64;
    let report = serde_json::json!({
        "records": total,
        "seconds": elapsed,
        "log_us": {"p50": pct(0.5), "p99": pct(0.99), "max": pct(1.0)},
        "empty_region_p99_us": noise_p99,
        "writer_cpu_pct": writer_cpu_pct,
        "write_amplification": ratio,
        "record_line_bytes_per_legacy_line_byte": line_bytes as f64 / legacy_bytes as f64,
        "line_bytes": line_bytes,
        "written_bytes": written,
    });
    println!("{}", serde_json::to_string_pretty(&report).expect("json"));
    let _ = std::fs::remove_dir_all(&dir);
    let mut failed = Vec::new();
    if pct(0.99) > 2.0 {
        failed.push("log p99 > 2 µs");
    }
    if writer_cpu_pct > 2.0 {
        failed.push("writer CPU > 2 %");
    }
    if ratio > 1.2 {
        failed.push("write amplification > 1.2");
    }
    if !failed.is_empty() {
        eprintln!("bench gates failed: {}", failed.join(", "));
        std::process::exit(1);
    }
}
