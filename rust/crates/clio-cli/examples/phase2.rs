//! cargo run --release -p clio-cli --example phase2
use clio_compute::{ComputeConfig, EvalContext, Signal};
use clio_core::LogRecord;
use serde_json::json;
use std::{hint::black_box, time::Instant};

fn main() {
    let mut cfg = ComputeConfig::default();
    let mut record = LogRecord::default();
    record.attributes.insert("x".into(), json!(3));
    let mut row = record.to_row(None);
    let ctx = EvalContext {
        event_time: 10,
        receive_time: 11,
        evaluation_time: 12,
    };
    for n in [0, 1, 100] {
        cfg.rules = (0..n)
            .map(|i| {
                serde_json::from_value(json!({
                "version":1,"id":format!("r{i}"),"input":"log","step_ms":1000,
                "fields":{"x":{"attr":"attributes.x","type":"int"}},"select":"x > 0",
                "reduce":{"s":{"op":"sum","expr":"x"}},"windows":{"w":{"width_ms":5000}},
                "when":format!("w_s > {i}")
                }))
                .unwrap()
            })
            .collect();
        let mut engine = (n != 0).then(|| clio_cel::live(&cfg, 0).unwrap());
        let start = Instant::now();
        for _ in 0..1_000_000 {
            if let Some(live) = black_box(&mut engine) {
                live.push(Signal::Log, ctx, black_box(&row), None, None);
            }
        }
        let elapsed = start.elapsed();
        if let Some(live) = engine {
            assert_eq!(live.dispatch_counts(), (1, 2, 1));
        }
        println!(
            "{n} rules: {:.2} ns/record (dispatch)",
            elapsed.as_secs_f64() * 1000.0
        );
    }
    cfg.rules.truncate(1);
    let r = &mut cfg.rules[0];
    r.group_by = Some("key".into());
    r.fields.insert(
        "key".into(),
        serde_json::from_value(json!({"attr":"service","type":"string"})).unwrap(),
    );
    r.max_groups = 1024;
    let mut live = clio_cel::live(&cfg, 0).unwrap();
    for i in 0..200_000 {
        row.service = i.to_string();
        let t = i % 5000;
        live.push(
            Signal::Log,
            EvalContext {
                event_time: t,
                receive_time: t,
                evaluation_time: t,
            },
            &row,
            None,
            None,
        );
    }
    let health = live.health("r0").unwrap();
    assert_eq!(health.overflow, 198_976);
    println!(
        "200000 keys, {} overflow, {} checkpoint bytes",
        health.overflow,
        live.checkpoint().unwrap().len()
    );
    if let Ok(status) = std::fs::read_to_string("/proc/self/status") {
        let peak = status.lines().find(|l| l.starts_with("VmHWM:")).unwrap();
        println!("{peak}");
        assert!(
            peak.split_whitespace()
                .nth(1)
                .unwrap()
                .parse::<usize>()
                .unwrap()
                < 32768
        );
    }
}
