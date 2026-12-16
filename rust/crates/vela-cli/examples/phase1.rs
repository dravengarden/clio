//! cargo run --release -p vela-cli --example phase1
use serde_json::json;
use std::{fs, hint::black_box, sync::Arc, time::Instant};
use vela_compute::{Registers, RowSlots, Scalar};
use vela_core::{Coverage, Definition, LogRecord};
use vela_fs::{
    LogFsStore,
    compute::{optimized_scan, reference_scan},
};

fn main() {
    let plan = |expr: &str| {
        vela_cel::check(serde_json::from_value(json!({"version":1,"fields":{"n":{"type":"int","attr":"attributes.n"}},"select":expr,"reduce":{"matches":{"op":"count"}}})).unwrap()).unwrap()
    };
    let simple = plan("n >= 500");
    let arithmetic = plan("n * 2 >= 1000");
    let row = RowSlots(vec![Scalar::Int(501)]);
    for (name, p) in [("tier1", &simple), ("tier2", &arithmetic)] {
        let mut regs = Registers::default();
        let program = p.predicate.as_ref().unwrap();
        black_box(program.eval(&row, &mut regs));
        let start = Instant::now();
        for _ in 0..5_000_000 {
            black_box(program.eval(black_box(&row), &mut regs));
        }
        println!(
            "{name} {:.2} ns/eval",
            start.elapsed().as_secs_f64() * 200.0
        );
    }
    let dir = std::env::temp_dir().join(format!("vela-compute-bench-{}", std::process::id()));
    fs::create_dir(&dir).unwrap();
    let mut store = LogFsStore::open(&dir, None).unwrap();
    let def = Arc::new(Definition::service("bench"));
    let mut record = LogRecord {
        received_unix_nano: 1_800_000_000_000_000_000,
        body: Some("x".repeat(128).into()),
        ..LogRecord::default()
    };
    for i in 0..12 {
        record
            .attributes
            .insert(format!("other{i}"), json!("unselected value"));
    }
    for i in 0..100_000 {
        record.attributes.insert("n".into(), json!(i % 1000));
        record.received_unix_nano += 1000;
        store.write(&record, Some(&def)).unwrap();
        if i % 5000 == 4999 {
            store
                .rotate_now(record.received_unix_nano / 1_000_000)
                .unwrap();
        }
    }
    drop(store);
    let segments = vela_fs::list_dir(&dir).unwrap().segments;
    let raw = segments.iter().map(|(_, m)| m.raw_bytes).sum::<u64>();
    for (label, scan) in [
        (
            "reference",
            reference_scan
                as fn(
                    &std::path::Path,
                    &vela_compute::PhysicalPlan,
                ) -> Result<vela_compute::Output, vela_fs::FsError>,
        ),
        ("projected", optimized_scan),
    ] {
        let start = Instant::now();
        for _ in 0..3 {
            let result = scan(&dir, &simple).unwrap();
            assert_eq!(result.coverage, Coverage::Complete);
            assert_eq!(result.results[0].values["matches"].value, 50000);
        }
        let duration = start.elapsed().as_secs_f64() / 3.0;
        println!(
            "{label} {:.1} MiB/s ({:.0} rows/s)",
            raw as f64 / 1_048_576.0 / duration,
            100_000.0 / duration
        );
    }
    if let Ok(status) = fs::read_to_string("/proc/self/status") {
        for line in status
            .lines()
            .filter(|s| s.starts_with("VmHWM") || s.starts_with("VmRSS"))
        {
            println!("{line}");
        }
    }
    fs::remove_dir_all(dir).unwrap();
}
