//! Plans and queries on columnar segments give what they give on raw lines.

use serde_json::{Value, json};
use std::{path::PathBuf, sync::Arc};
use vela_compute::{Limits, Pacer, PhysicalPlan};
use vela_core::{Definition, LocalSink, LogRecord, QuerySpec, Severity};
use vela_fs::{LogFsStore, compute::filtered_scan};

const T0: u64 = 1_700_000_000_000;

struct Temp(PathBuf);
impl Temp {
    fn new(name: &str) -> Self {
        let path = std::env::temp_dir().join(format!("vela-col-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&path);
        Self(path)
    }
}
impl Drop for Temp {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

struct Random(u64);
impl Random {
    fn below(&mut self, below: u64) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0 % below
    }
    fn one<T: Clone>(&mut self, of: &[T]) -> T {
        of[self.below(of.len() as u64) as usize].clone()
    }
    fn value(&mut self) -> Value {
        let n = self.below(5);
        self.one(&[
            json!("plain"),
            json!(format!("v{n}")),
            json!("with \"quotes\" and \\ needle\n"),
            json!("Ünï NEEDLE"),
            json!("x".repeat(1500)),
            json!(n),
            json!(-7),
            json!(n as f64 / 3.0),
            json!(1e300),
            json!(u64::MAX),
            json!(true),
            json!(false),
            json!(null),
            json!({"a": {"b": n}, "needle": "needle"}),
            json!(["needle", n]),
            json!(""),
        ])
    }
}

/// Records with every kind of member that a plan can ask for.
fn record(random: &mut Random, i: u64, special: bool) -> LogRecord {
    let time = T0 * 1_000_000 + i * 1_000_000 + random.below(3_000_000);
    let mut rec = LogRecord {
        received_unix_nano: time + random.below(1_000_000_000),
        body: match random.below(12) {
            0 => None,
            1 => Some(random.value()),
            2 => Some(json!("the Needle is here")),
            n => Some(json!(format!("GET /cart/{} took {i} ms", n % 3))),
        },
        ..LogRecord::default()
    };
    match random.below(10) {
        0 => {}
        1 => rec.time_unix_nano = Some(0),
        2 => rec.observed_time_unix_nano = Some(time + 5),
        _ => {
            rec.time_unix_nano = Some(time);
            rec.observed_time_unix_nano = Some(time);
        }
    }
    match random.below(8) {
        0 => {}
        1 => rec.severity_text = Some(random.one(&["WARN", "error", "odd"]).into()),
        2 => rec.severity_number = Some(0),
        _ => {
            rec.severity_number = Some(random.one(&[5, 9, 9, 9, 13, 17, 21]));
            rec.severity_text = Some("INFO".into());
        }
    }
    let status = random.one(&[200, 200, 200, 404, 503]);
    rec.attributes.insert("status".into(), json!(status));
    rec.attributes.insert(
        "cache".into(),
        json!(random.one(&["hit", "miss", "bypass"])),
    );
    if random.below(3) == 0 {
        rec.attributes.insert("mixed".into(), random.value());
    }
    for key in ["rare.one", "rare.two"] {
        if random.below(60) == 0 {
            rec.attributes.insert(key.into(), random.value());
        }
    }
    if random.below(3) > 0 {
        rec.trace_id = Some(format!("{:032x}", i / 5));
        rec.span_id = Some(format!("{i:016x}"));
    }
    match random.below(4) {
        0 => rec.event_name = Some("needle.seen".into()),
        1 => {
            rec.event_name = Some("otel.span".into());
            let start = rec.time_unix_nano.unwrap_or(time);
            rec.attributes.insert(
                "otel.span".into(),
                json!({
                    "duration_ms": 2.5,
                    "end_unix_nano": (start + 2_500_000).to_string(),
                    "kind": "server",
                    "start_unix_nano": start.to_string(),
                    "status": "ok",
                }),
            );
        }
        _ => {}
    }
    if special {
        let key = random.one(&["span_id", "event_name", "resource.zone", "legacy.code"]);
        rec.attributes.insert(key.into(), json!("special needle"));
    }
    rec
}

fn definitions() -> Vec<Option<Arc<Definition>>> {
    let api = Definition::service("api");
    let mut worker = Definition::service("worker.service");
    worker.resource = Some(
        json!({"attributes": {"service.name": "worker.service", "zone": "Needle-1", "n": 3}})
            .as_object()
            .unwrap()
            .clone(),
    );
    worker.scope = Some(
        json!({"name": "lib", "version": "1.0"})
            .as_object()
            .unwrap()
            .clone(),
    );
    vec![None, Some(Arc::new(api)), Some(Arc::new(worker))]
}

fn plans() -> Vec<PhysicalPlan> {
    let string = |attr: &str| json!({"attr": attr, "type": "string", "missing": "exclude"});
    let int = |attr: &str| json!({"attr": attr, "type": "int", "invalid": "exclude"});
    let count = json!({"n": {"op": "count"}});
    let windows = json!({"all": {"width_ms": 10_000_000}, "some": {"width_ms": 4_000}});
    let evaluation = T0 + 9_500;
    [
        json!({"reduce": count}),
        json!({"fields": {"s": string("service"), "l": string("level")}, "group_by": ["s", "l"], "reduce": count}),
        json!({"fields": {"a": string("attributes.cache")}, "select": "a == 'bypass'", "reduce": count}),
        json!({"fields": {"a": int("attributes.status")}, "select": "a >= 400", "group_by": ["a"], "reduce": count}),
        json!({"fields": {"s": string("service"), "m": string("msg")}, "group_by": ["s", "m"], "max_groups": 40, "reduce": count}),
        json!({"fields": {"m": {"attr": "attributes.mixed", "type": "string"}}, "group_by": ["m"], "reduce": count}),
        json!({"fields": {"m": {"attr": "attributes.mixed", "type": "double", "missing": "default", "default": 1.5}},
            "reduce": {"h": {"op": "histogram", "expr": "m", "bounds": [0.5, 1.0, 2.0]}, "max": {"op": "max", "expr": "m"}}}),
        json!({"fields": {"r": string("attributes.rare.one"), "e": string("event_name")}, "group_by": ["e"],
            "reduce": {"n": {"op": "count"}, "last": {"op": "last", "expr": "r"}}}),
        json!({"fields": {"z": string("attributes.resource.zone"), "v": string("attributes.scope.version")}, "group_by": ["z", "v"], "reduce": count}),
        json!({"fields": {"t": string("trace_id"), "i": string("attributes.span_id"), "e": string("attributes.event_name")},
            "select": "i != '' && e == 'otel.span'", "group_by": ["t"], "reduce": count}),
        json!({"fields": {"ts": int("ts_ms"), "a": int("attributes.status")}, "select": "a == 503",
            "reduce": {"first": {"op": "min", "expr": "ts"}, "last": {"op": "max", "expr": "ts"}, "sum": {"op": "sum", "expr": "a"}}}),
        json!({"fields": {"a": string("attributes.cache")}, "group_by": ["a"], "reduce": count, "windows": windows, "evaluation_ms": evaluation}),
        json!({"fields": {"x": string("attributes.never")}, "group_by": ["x"], "reduce": count}),
        json!({"fields": {"o": {"attr": "attributes.otel.span", "type": "string"}}, "reduce": count}),
    ]
    .into_iter()
    .map(|mut plan| {
        plan["version"] = json!(1);
        vela_cel::check(serde_json::from_value(plan).unwrap()).unwrap()
    })
    .collect()
}

fn specs() -> Vec<QuerySpec> {
    let equal = |key: &str, value: &str| QuerySpec {
        field_equals: [(key.to_owned(), value.to_owned())].into(),
        ..QuerySpec::default()
    };
    let contains = |text: &str| QuerySpec {
        contains: Some(text.into()),
        ..QuerySpec::default()
    };
    let mut all = vec![
        QuerySpec::default(),
        QuerySpec {
            from_ms: Some(T0 + 1500),
            to_ms: Some(T0 + 6001),
            ..QuerySpec::default()
        },
        QuerySpec {
            min_level: Some(Severity::Error),
            ..QuerySpec::default()
        },
        QuerySpec {
            service: Some("worker".into()),
            from_ms: Some(T0 + 4999),
            ..QuerySpec::default()
        },
        QuerySpec {
            service: Some("unknown".into()),
            ..QuerySpec::default()
        },
        QuerySpec {
            code: Some("otel.span".into()),
            ..QuerySpec::default()
        },
        QuerySpec {
            code: Some("needle.seen".into()),
            min_level: Some(Severity::Warning),
            ..equal("cache", "hit")
        },
        QuerySpec {
            filter: Some(vela_core::Filter::parse("attributes.status = 503").unwrap()),
            ..QuerySpec::default()
        },
    ];
    for (key, value) in [
        ("status", "503"),
        ("cache", "bypass"),
        ("mixed", "null"),
        ("mixed", "v2"),
        ("mixed", r#"["needle",1]"#),
        ("rare.one", "true"),
        ("resource.zone", "Needle-1"),
        ("resource.n", "3"),
        ("event_name", "otel.span"),
        ("span_id", "0000000000000007"),
        ("never", "x"),
    ] {
        all.push(equal(key, value));
    }
    for text in [
        "needle",
        "Needle-1",
        "otel.sp",
        "took 7",
        "qzxwvj",
        "\"quotes\"",
        "ï n",
        "e",
    ] {
        all.push(contains(text));
    }
    all
}

/// Queries for few records, which the columns find.
fn selective() -> Vec<QuerySpec> {
    let trace = format!("{:032x}", 4399 / 5);
    let mut all: Vec<QuerySpec> = [
        format!("trace_id = \"{trace}\""),
        format!("trace_id in [\"{:032X}\", \"{trace}\"]", 3),
        "trace_id = \"none\"".to_owned(),
        "span_id = \"0000000000000007\"".to_owned(),
        "fields.span_id = \"special needle\"".to_owned(),
        format!("trace_id = \"{trace}\" or level >= critical"),
    ]
    .iter()
    .map(|text| QuerySpec {
        filter: Some(vela_core::Filter::parse(text).unwrap()),
        ..QuerySpec::default()
    })
    .collect();
    all.push(QuerySpec {
        from_ms: Some(T0 + 4398),
        to_ms: Some(T0 + 4402),
        ..QuerySpec::default()
    });
    all
}

#[test]
fn plans_on_columns_equal_plans_on_lines() {
    let mut random = Random(0x9e37_79b9_7f4a_7c15);
    let plans = plans();
    let definitions = definitions();
    // Attributes that columns alone cannot answer for make a segment fall back.
    for special in [false, true] {
        let dir = Temp::new(&format!("plans-{special}"));
        let raw = Temp::new(&format!("plans-raw-{special}"));
        std::fs::create_dir(&raw.0).unwrap();
        let mut store = LogFsStore::open(&dir.0, None).unwrap();
        for generation in 0..2 {
            // More than one block, and less.
            for i in 0..[4400, 600][generation as usize] {
                let rec = record(&mut random, generation * 5000 + i, special && i % 900 == 5);
                let definition = random.one(&definitions);
                store.write(&rec, definition.as_ref()).unwrap();
            }
            store.flush().unwrap();
            let name = format!("active-{:020}.jsonl", generation + 1);
            std::fs::copy(dir.0.join(&name), raw.0.join(&name)).unwrap();
            store.rotate_now(T0).unwrap();
            assert!(!dir.0.join(&name).exists());
        }
        let records = |dir: &Temp| {
            let queries = specs().into_iter().chain(selective());
            let query = |spec| {
                let found = vela_fs::query_dir_report(&dir.0, &spec).unwrap();
                assert!(!found.incomplete());
                json!([spec, found.records, found.truncated])
            };
            queries.map(query).collect::<Vec<_>>()
        };
        assert_eq!(records(&dir), records(&raw));
        let mut lines = Vec::new();
        for threads in [1, 3] {
            let limits = Limits {
                profile: Some("performance".into()),
                max_threads: Some(threads),
                ..Limits::default()
            };
            let pace = Pacer::new(limits.resolve().unwrap(), false);
            if lines.is_empty() {
                lines = outputs(&raw.0, &plans, &pace);
            }
            let columns = outputs(&dir.0, &plans, &pace);
            assert_eq!(columns.len(), lines.len());
            for (columns, lines) in columns.iter().zip(&lines) {
                assert_eq!(columns, lines, "{special} {threads}");
            }
        }
    }
}

fn outputs(dir: &std::path::Path, plans: &[PhysicalPlan], pace: &Pacer) -> Vec<Value> {
    let mut out = Vec::new();
    for (number, spec) in specs().iter().enumerate() {
        for (at, plan) in plans.iter().enumerate() {
            // Not every combination.
            if number > 3 && (number + at) % 5 != 0 {
                continue;
            }
            let output = filtered_scan(dir, plan, pace, spec).unwrap();
            out.push(json!([at, spec, output]));
        }
    }
    out
}

#[test]
fn a_segment_file_is_read_on_its_own_as_its_lines_are() {
    let dir = Temp::new("file");
    let mut random = Random(5);
    let mut store = LogFsStore::open(&dir.0, None).unwrap();
    let definitions = definitions();
    for i in 0..300 {
        let rec = record(&mut random, i, true);
        let definition = random.one(&definitions);
        store.write(&rec, definition.as_ref()).unwrap();
    }
    LocalSink::flush(&mut store).unwrap();
    let active = dir.0.join("active-00000000000000000001.jsonl");
    let lines = dir.0.join("copy.jsonl");
    std::fs::copy(&active, &lines).unwrap();
    assert!(store.rotate_now(T0 + 10_000).unwrap());
    drop(store);
    let query = |path: &std::path::Path| {
        let out = std::process::Command::new(env!("CARGO_BIN_EXE_vela"))
            .args(["query", "--limit", "1000", "--json", "--file"])
            .arg(path)
            .output()
            .unwrap();
        assert!(out.status.success(), "{out:?}");
        let result: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
        assert_eq!(result["coverage"], "complete");
        result["records"].as_array().unwrap().clone()
    };
    let records = query(&dir.0.join("seg-00000000000000000001.col"));
    assert_eq!(records.len(), 300);
    assert_eq!(records, query(&lines));
}
