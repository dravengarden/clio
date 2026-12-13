//! Run the same harness against a baseline checkout for an ingest comparison.
//! Time synchronous post-decode admission with no sinks and no compute rules.
use clio_core::{Definition, LogRecord};
use clio_server::{ClioConfig, StreamManager};
use std::{fs, sync::Arc, time::Instant};

fn main() {
    let mut cfg: ClioConfig = toml::from_str("machine='example'").unwrap();
    cfg.storage.data_dir =
        std::env::temp_dir().join(format!("clio-disabled-{}", std::process::id()));
    fs::create_dir(&cfg.storage.data_dir).unwrap();
    let mgr = StreamManager::open(&cfg, None).unwrap();
    let def = Arc::new(Definition::service("example"));
    let record = LogRecord {
        received_unix_nano: clio_fs::now_epoch_ms() * 1_000_000,
        body: Some("x".repeat(128).into()),
        ..LogRecord::default()
    };
    let batch = vec![(def, record); 128];
    let mut ns = vec![];
    for _ in 0..101 {
        let input = batch.clone();
        let start = Instant::now();
        let outcome = mgr.ingest_logs(input);
        ns.push(start.elapsed().as_nanos() / 128);
        assert_eq!(outcome.accepted, 128);
    }
    ns.sort_unstable();
    println!(
        "disabled ingest median {} ns/record, p95 {} ns/record",
        ns[50], ns[95]
    );
    mgr.close_writers();
    drop(mgr);
    fs::remove_dir_all(&cfg.storage.data_dir).unwrap();
}
