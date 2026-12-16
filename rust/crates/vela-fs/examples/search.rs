//! Linux: cargo run --release -p vela-fs --example search
//! Each worker has private fixture copies and its own constrained Pacer.
//! Cold runs request file-local page eviction, warm runs immediately repeat.
//! Every completed scan reads all indexes and all payloads once (including
//! tag-only reads). Equal-sized segments make decoded row counts an exact
//! decompression counter. RSS is the scan process high-water mark.
use std::{env, fs, path::Path, process::Command, time::Instant};
use vela_core::{LogRecord, QuerySpec};
use vela_fs::{
    LogFsStore, Policy, SegmentMeta,
    compute::{Limits, Pacer, filtered_history},
};

const ROWS: u64 = 72_000;
const SEGMENTS: u64 = 28;
const START: u64 = 1_700_000_000_000;
const SHARDS: usize = 4;
const PAIRS: usize = 5;

fn generate(dir: &Path) {
    let mut store = LogFsStore::open(
        dir,
        Some(Policy {
            segment_bytes: 32 << 20,
            retain_seconds: 15 * 86400,
            ..Policy::default()
        }),
    )
    .unwrap();
    let mut r = LogRecord {
        severity_number: Some(9),
        ..LogRecord::default()
    };
    for i in 0..ROWS * SEGMENTS {
        r.received_unix_nano = (START + i * 600) * 1_000_000;
        r.attributes.insert(
            "systemd.unit".into(),
            format!("worker-{}.service", i % 8).into(),
        );
        let event = if i == ROWS * 9 + 17 {
            "JournalCheckpointFailure"
        } else {
            "completed"
        };
        r.body = Some(format!("journal job {} {event} in {} ms", i % 1000, i % 113).into());
        store.write(&r, None).unwrap();
        if (i + 1).is_multiple_of(ROWS) {
            assert!(store.rotate_now(vela_fs::now_epoch_ms()).unwrap());
        }
    }
    assert_eq!(store.counters().1, 0);
}

fn copy_fixture(src: &Path, dir: &Path, v5: bool) {
    fs::create_dir(dir).unwrap();
    for e in fs::read_dir(src).unwrap() {
        let e = e.unwrap();
        let path = dir.join(e.file_name());
        let name = e.file_name();
        let name = name.to_str().unwrap();
        if path.extension().is_some_and(|ext| ext == "zst") {
            fs::copy(e.path(), path).unwrap();
        } else if name.ends_with(".idx.json") {
            let bytes = fs::read(e.path()).unwrap();
            let mut m: SegmentMeta = serde_json::from_slice(&bytes).unwrap();
            assert_eq!((m.version, m.record_count), (6, ROWS));
            if v5 {
                let extra: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
                m.catalog = Some(serde_json::from_value(extra["catalog"].clone()).unwrap());
                m.version = 5;
                m.search = None;
                m.seal_for_segment(&src.join(&m.file)).unwrap();
                fs::write(path, serde_json::to_vec_pretty(&m).unwrap()).unwrap();
            } else {
                fs::write(path, bytes).unwrap();
            }
        }
    }
}

#[cfg(target_os = "linux")]
fn cold(dir: &Path) {
    use std::os::fd::AsRawFd;
    for entry in fs::read_dir(dir).unwrap() {
        let f = fs::File::open(entry.unwrap().path()).unwrap();
        f.sync_all().unwrap();
        // SAFETY: the descriptor stays open for this synchronous advice call.
        assert_eq!(
            unsafe { libc::posix_fadvise(f.as_raw_fd(), 0, 0, libc::POSIX_FADV_DONTNEED) },
            0
        );
    }
}
#[cfg(not(target_os = "linux"))]
fn cold(_: &Path) {
    panic!("Linux required")
}

fn peak_kib() -> u64 {
    fs::read_to_string("/proc/self/status")
        .unwrap()
        .lines()
        .find_map(|s| s.strip_prefix("VmHWM:"))
        .unwrap()
        .split_whitespace()
        .next()
        .unwrap()
        .parse()
        .unwrap()
}

// rchar counts bytes returned to this process even on cache hits. Discount
// the first counter read itself before comparing with the fixture sizes.
fn read_counter() -> (u64, u64) {
    use std::io::Read;
    let mut buf = [0; 1024];
    let n = fs::File::open("/proc/self/io")
        .unwrap()
        .read(&mut buf)
        .unwrap();
    let value = std::str::from_utf8(&buf[..n])
        .unwrap()
        .lines()
        .find_map(|s| s.strip_prefix("rchar: "))
        .unwrap()
        .parse()
        .unwrap();
    (value, n as u64)
}

fn worker(dir: &Path, mode: &str, needle: &str) {
    let spec = QuerySpec {
        contains: Some(needle.into()),
        ..QuerySpec::default()
    };
    let full = QuerySpec::default();
    let hint = if mode == "forced" { &full } else { &spec };
    let limits = Limits {
        profile: Some("constrained".into()),
        ..Limits::default()
    }
    .resolve()
    .unwrap();
    let mut index = 0;
    let mut bytes = 0;
    for e in fs::read_dir(dir).unwrap() {
        let e = e.unwrap();
        let n = e.metadata().unwrap().len();
        if e.path().extension().unwrap() == "json" {
            index += n;
        }
        bytes += n;
    }
    for _ in 0..PAIRS {
        cold(dir);
        for cache in ["cold", "warm"] {
            let (before, overhead) = read_counter();
            let start = Instant::now();
            let pace = Pacer::new(limits.clone(), false);
            let mut decoded = 0u64;
            let mut matches = 0;
            let mut issues = filtered_history(dir, 0, &pace, hint, |r, _, _| {
                decoded += 1;
                if spec.matches(r) {
                    // Unique timestamps identify every expected result in order.
                    let ordinal = if needle == "checkpoint" {
                        ROWS * 9 + 17
                    } else {
                        matches
                    };
                    assert_eq!(r.ts_ms, START + ordinal * 600);
                    matches += 1;
                }
            })
            .unwrap();
            pace.report(&mut issues);
            let us = start.elapsed().as_micros();
            let read = read_counter().0 - before - overhead;
            assert_eq!(read, bytes);
            assert!(issues.is_empty(), "{issues:?}");
            assert_eq!(
                matches,
                match needle {
                    "journal" => ROWS * SEGMENTS,
                    "checkpoint" => 1,
                    _ => 0,
                }
            );
            assert!(decoded.is_multiple_of(ROWS));
            println!(
                "{mode} {needle} {cache} {index} {read} {} {} {} {us}",
                decoded / ROWS,
                peak_kib(),
                pace.throttled_ms()
            );
        }
    }
    let mut deadline = limits;
    deadline.max_wall_ms = Some(1);
    let pace = Pacer::new(deadline, false);
    let mut issues = filtered_history(dir, 0, &pace, &full, |_, _, _| {}).unwrap();
    pace.report(&mut issues);
    assert!(issues.iter().any(|s| s == vela_compute::EXHAUSTED));
}

fn main() {
    if let [_, dir, mode, needle] = env::args().collect::<Vec<_>>().as_slice() {
        worker(Path::new(dir), mode, needle);
        return;
    }
    let root = env::temp_dir().join(format!("vela-search-{}", std::process::id()));
    fs::create_dir(&root).unwrap();
    let src = root.join("source");
    generate(&src);
    let mut jobs = vec![];
    for shard in 0..SHARDS {
        for mode in ["v5", "v6", "forced"] {
            for needle in ["checkpoint", "missing", "journal"] {
                let dir = root.join(format!("{mode}-{needle}-{shard}"));
                copy_fixture(&src, &dir, mode == "v5");
                jobs.push(
                    Command::new(env::current_exe().unwrap())
                        .arg(dir)
                        .args([mode, needle])
                        .stdout(std::process::Stdio::piped())
                        .spawn()
                        .unwrap(),
                );
            }
        }
    }
    let mut samples = std::collections::BTreeMap::new();
    let results: Vec<_> = jobs
        .into_iter()
        .map(|job| job.wait_with_output().unwrap())
        .collect();
    fs::remove_dir_all(root).unwrap();
    for output in results {
        assert!(output.status.success());
        for line in String::from_utf8(output.stdout).unwrap().lines() {
            let cols: Vec<_> = line.split_whitespace().collect();
            let key = cols[..3].join(" ");
            let row: Vec<u64> = cols[3..].iter().map(|v| v.parse().unwrap()).collect();
            samples.entry(key).or_insert_with(Vec::new).push(row);
        }
    }
    println!("mode needle cache index_B read_B segments peak_KiB p95_throttle_ms p95_us");
    let mut scores = std::collections::BTreeMap::new();
    for (key, rows) in samples {
        assert_eq!(rows.len(), PAIRS * SHARDS);
        let percentile = |i: usize, p: usize| {
            let mut v: Vec<_> = rows.iter().map(|r| r[i]).collect();
            v.sort_unstable();
            v[(v.len() * p).div_ceil(100) - 1]
        };
        let [index, bytes, count, peak, throttle, us] = [
            percentile(0, 100),
            percentile(1, 100),
            percentile(2, 100),
            percentile(3, 100),
            percentile(4, 95),
            percentile(5, 95),
        ];
        println!("{key} {index} {bytes} {count} {peak} {throttle} {us}");
        scores.insert(key, (count, us));
    }
    for needle in ["checkpoint", "missing"] {
        let (old, t) = scores[&format!("v5 {needle} warm")];
        let (new, u) = scores[&format!("v6 {needle} warm")];
        assert!(new < old && u < t);
    }
}
