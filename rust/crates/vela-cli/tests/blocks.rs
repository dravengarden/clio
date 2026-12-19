//! Every query gives the same answer with the block index, without it, and
//! with a damaged one, on any number of threads. These segments are of version
//! 7. `columns.rs` compares those of version 8.
use serde_json::{Value, json};
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use vela_core::{Definition, Filter, LocalSink, LogRecord, QuerySpec, Severity};
use vela_fs::compute::{Limits, Pacer};
use vela_fs::{AggregateSpec, Least, LogFsStore, Need};

const T0: u64 = 4_102_444_800_000;
const RECORDS: u64 = 6000;

struct Temp(PathBuf);
impl Drop for Temp {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn record(i: u64) -> LogRecord {
    let body = match i % 2000 {
        7 => "Connection POOL exhausted".into(),
        8 => "error42 and \"quoted\" pool".into(),
        9 => json!({"nested": ["pool", i]}),
        _ => Value::from(format!(
            "request {i} handled for customer {}",
            i * 7919 % 10_007
        )),
    };
    let mut attributes = json!({"duration_ms": i * 31 % 900, "n": i % 17, "text": "x".repeat(120)});
    if i % 1500 == 11 {
        attributes["duration_ms"] = json!({"duration_ms": 5000.5 + i as f64});
    }
    if i % 500 == 1 {
        attributes["systemd.unit"] = "pool.service".into();
    }
    LogRecord {
        // Blocks overlap in time, and some records come late.
        time_unix_nano: (i % 10 != 3).then_some((T0 + i * 10 - i % 7 * 900) * 1_000_000),
        received_unix_nano: (T0 + i * 10) * 1_000_000,
        severity_number: Some([9, 9, 9, 13, 9, 5, 9, 17, 9, 9, 21][(i % 11) as usize]),
        body: Some(body),
        attributes: attributes.as_object().unwrap().clone(),
        trace_id: (!i.is_multiple_of(5)).then(|| format!("{:032x}", i / 3)),
        span_id: (!i.is_multiple_of(5)).then(|| format!("{:016x}", i + 1)),
        event_name: (i % 900 == 5).then(|| "pool.event".into()),
        ..LogRecord::default()
    }
}

fn store(dir: &Path) {
    let defs: Vec<_> = ["api", "web", "api"]
        .iter()
        .enumerate()
        .map(|(i, name)| {
            let mut def = Definition::service(name);
            def.resource.as_mut().unwrap()["attributes"]["zone"] = format!("zone-{i}").into();
            Arc::new(def)
        })
        .collect();
    let mut store = LogFsStore::open(dir, None).unwrap();
    for i in 0..RECORDS {
        // The last service appears late, so that only some blocks name it.
        let def = if i % 2000 > 1800 {
            2
        } else {
            (i / 900 % 2) as usize
        };
        store.write(&record(i), Some(&defs[def])).unwrap();
        if i % 2500 == 2499 {
            store.flush().unwrap();
            store.rotate_now(T0).unwrap();
        }
    }
    store.flush().unwrap();
    drop(store);
    vela_fs::seal_as_version_7(dir).unwrap();
}

fn specs() -> Vec<QuerySpec> {
    let mut specs = vec![QuerySpec {
        limit: 100,
        max_bytes: 1 << 20,
        ..QuerySpec::default()
    }];
    let base = specs[0].clone();
    for text in [
        "pool",
        "POOL",
        "error",
        "error42",
        "ol exh",
        "exhausted",
        "\"quoted\"",
        "no such text",
        "42",
        "zone-2",
        "customer 17 ",
    ] {
        specs.push(QuerySpec {
            contains: Some(text.into()),
            ..base.clone()
        });
    }
    for text in [
        "trace_id = \"00000000000000000000000000000803\"",
        "trace_id = \"000000000000000000000000000FFFFF\"",
        "span_id = \"0000000000000001\" or span_id = \"0000000000001389\"",
        "level >= error and service = \"web\"",
        "resource.zone = \"zone-2\"",
        "event_name = \"pool.event\"",
        "fields.n = 3 and level = warning",
    ] {
        specs.push(QuerySpec {
            filter: Some(Filter::parse(text).unwrap()),
            ..base.clone()
        });
    }
    for (from, to) in [(0, 30), (24_000, 27_000), (0, 65_000), (37_777, 37_777)] {
        specs.push(QuerySpec {
            from_ms: Some(T0 + from),
            to_ms: Some(T0 + to),
            limit: 100_000,
            max_bytes: 1 << 30,
            ..base.clone()
        });
    }
    for level in [Severity::Debug, Severity::Error, Severity::Critical] {
        specs.push(QuerySpec {
            min_level: Some(level),
            service: Some("web".into()),
            ..base.clone()
        });
    }
    specs.push(QuerySpec {
        code: Some("pool.event".into()),
        limit: 2,
        ..base.clone()
    });
    for (key, value) in [("n", "3"), ("n", "30"), ("text", "x"), ("text", "y")] {
        specs.push(QuerySpec {
            field_equals: [(key.to_owned(), value.to_owned())].into(),
            ..base.clone()
        });
    }
    for text in [
        "attributes[\"systemd.unit\"] = \"pool.service\"",
        "attributes[\"systemd.unit\"] in [\"no.service\", \"none\"]",
        "resource.zone = \"zone-9\"",
    ] {
        specs.push(QuerySpec {
            filter: Some(Filter::parse(text).unwrap()),
            ..base.clone()
        });
    }
    specs.push(QuerySpec {
        field_equals: [("systemd.unit".to_owned(), "pool.service".to_owned())].into(),
        max_bytes: 700,
        ..base
    });
    specs
}

/// The answers to all kinds of queries.
fn answers(dir: &Path) -> Vec<Value> {
    let plans = plans();
    std::thread::scope(|scope| {
        let queries = specs()
            .into_iter()
            .map(|spec| scope.spawn(move || query_answers(dir, &spec)));
        let plans = plans
            .iter()
            .map(|plan| scope.spawn(move || plan_answers(dir, plan)));
        let tasks: Vec<_> = queries.chain(plans).collect();
        tasks
            .into_iter()
            .flat_map(|task| task.join().unwrap())
            .collect()
    })
}

fn limits(threads: usize) -> Pacer {
    let limits = Limits {
        profile: Some("performance".into()),
        max_threads: Some(threads),
        ..Default::default()
    };
    Pacer::new(limits.resolve().unwrap(), false)
}

fn query_answers(dir: &Path, spec: &QuerySpec) -> Vec<Value> {
    let one = answers_on(dir, spec, &limits(1));
    assert_eq!(one, answers_on(dir, spec, &limits(4)), "{spec:?}");
    one
}

fn answers_on(dir: &Path, spec: &QuerySpec, pace: &Pacer) -> Vec<Value> {
    let mut out = Vec::new();
    let report = vela_fs::query_dir_paced(dir, spec, pace).unwrap();
    out.push(json!([
        report.records,
        report.truncated,
        report.unreadable,
        report.discarded_max_ts
    ]));
    for need in [
        Need::Nothing,
        Need::Text("pool"),
        Need::AtLeast("duration_ms", &Least::new(5000.0)),
    ] {
        let mut rows = Vec::new();
        let report = vela_fs::visit_dir(dir, spec, need, pace, |row| {
            let long = row.fields.get("duration_ms").is_some_and(Value::is_object);
            let text = json!(row).to_string().contains("pool");
            if match need {
                Need::Nothing => row.ts_ms % 7 == 0,
                Need::Text(_) => text,
                Need::AtLeast(..) => long,
            } {
                rows.push(json!([row.ts_ms, row.service, row.msg]));
            }
        })
        .unwrap();
        out.push(json!([rows, report.unreadable]));
    }
    for (group_by, bucket_ms, metric_field) in [
        (vec!["service", "level"], None, None),
        (vec!["level"], Some(20_000), None),
        (vec![], Some(60_000), None),
        (vec!["service"], Some(60), None),
        (vec!["service"], None, Some("n")),
        (vec!["resource.zone"], None, None),
    ] {
        let spec = AggregateSpec {
            filter: spec.clone(),
            group_by: group_by.into_iter().map(str::to_owned).collect(),
            bucket_ms,
            metric_field: metric_field.map(str::to_owned),
            top: 0,
        };
        let mut result = vela_fs::aggregate_dir_paced(dir, &spec, pace).unwrap();
        // How much was read is the only difference.
        result.segments_pruned = 0;
        result.segments_scanned = 0;
        result.scanned_records = 0;
        out.push(json!(result));
    }
    out
}

fn plans() -> Vec<vela_compute::PhysicalPlan> {
    let windows = json!({"all":{"width_ms":10_000_000},"late":{"width_ms":40_000},"edge":{"width_ms":25_000,"offset_ms":20_123}});
    let fields =
        json!({"s":{"attr":"service","type":"string"},"l":{"attr":"level","type":"string"}});
    let mut plans = vec![
        json!({"version":1,"reduce":{"n":{"op":"count"}}}),
        json!({"version":1,"fields":fields,"windows":windows,"evaluation_ms":T0 + 60_000,"group_by":["s"],"select":"l != 'info'","reduce":{"n":{"op":"count"},"bad":{"op":"count_if","expr":"l == 'error'"},"top":{"op":"max","expr":"l"},"some":{"op":"first","expr":"l"}},"post":{"share":"double(bad) / double(n)"}}),
        json!({"version":1,"fields":fields,"windows":windows,"evaluation_ms":T0 + 60_000,"group_by":["s"],"max_groups":1,"reduce":{"h":{"op":"histogram","expr":"size(l)","bounds":[4,5]}}}),
        json!({"version":1,"fields":{"d":{"attr":"attributes.duration_ms","type":"int"},"s":{"attr":"service","type":"string"}},"group_by":["s"],"select":"d > 100","reduce":{"sum":{"op":"sum","expr":"d"},"last":{"op":"last","expr":"d"}}}),
        json!({"version":1,"fields":{"t":{"attr":"trace_id","type":"string"}},"select":"t == '00000000000000000000000000000803'","reduce":{"n":{"op":"count"}}}),
    ];
    let mut counted = plans[1].clone();
    counted["reduce"].as_object_mut().unwrap().remove("some");
    plans.push(counted);
    plans
        .into_iter()
        .map(|plan| vela_cel::check(serde_json::from_value(plan).unwrap()).unwrap())
        .collect()
}

fn plan_answers(dir: &Path, plan: &vela_compute::PhysicalPlan) -> Vec<Value> {
    let mut out = Vec::new();
    for threads in [1, 4] {
        let pace = || limits(threads);
        let all = vela_fs::compute::limited_scan(dir, plan, &pace()).unwrap();
        if threads == 1 {
            assert_eq!(
                json!(all),
                json!(vela_fs::compute::reference_scan(dir, plan).unwrap())
            );
        }
        out.push(json!(all));
        for spec in specs().iter().step_by(threads) {
            out.push(json!(
                vela_fs::compute::filtered_scan(dir, plan, &pace(), spec).unwrap()
            ));
        }
    }
    out
}

fn block_files(dir: &Path) -> Vec<PathBuf> {
    let mut files: Vec<PathBuf> = fs::read_dir(dir)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .filter(|path| path.extension().is_some_and(|ext| ext == "blocks"))
        .collect();
    files.sort();
    files
}

#[test]
fn answers_do_not_depend_on_the_block_index() {
    let dir = Temp(std::env::temp_dir().join(format!("vela-blocks-{}", std::process::id())));
    store(&dir.0);
    let files = block_files(&dir.0);
    assert!(files.len() > 1, "{files:?}");
    let indexed = answers(&dir.0);
    assert!(
        indexed
            .iter()
            .any(|a| a[0].as_array().is_some_and(|r| r.len() > 50))
    );

    // Damage one, and then remove both.
    let mut bytes = fs::read(&files[0]).unwrap();
    let middle = bytes.len() / 2;
    bytes[middle] ^= 1;
    fs::write(&files[0], bytes).unwrap();
    let damaged = answers(&dir.0);
    for (i, (a, b)) in indexed.iter().zip(&damaged).enumerate() {
        assert_eq!(a, b, "answer {i} with a damaged index");
    }
    for file in files {
        fs::remove_file(file).unwrap();
    }
    let without = answers(&dir.0);
    for (i, (a, b)) in indexed.iter().zip(&without).enumerate() {
        assert_eq!(a, b, "answer {i} without an index");
    }
}

/// The sealed payloads of a stream, with their block indexes.
fn sealed_files(dir: &Path) -> Vec<(PathBuf, PathBuf)> {
    block_files(dir)
        .into_iter()
        .map(|blocks| {
            let name = blocks.file_name().unwrap().to_str().unwrap();
            let payload = blocks.with_file_name(name.replace(".blocks", ".jsonl.zst"));
            (payload, blocks)
        })
        .collect()
}

fn splitmix64(mut x: u64) -> u64 {
    x = x.wrapping_add(0x9e37_79b9_7f4a_7c15);
    x = (x ^ (x >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    x = (x ^ (x >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    x ^ (x >> 31)
}

/// The check of a block index header.
fn digest(bytes: &[u8]) -> u64 {
    let mut h = 0x517c_c1b7_2722_0a95 ^ bytes.len() as u64;
    let mut words = bytes.chunks(8);
    let mut mix = |word: &[u8]| {
        let mut last = [0; 8];
        last[..word.len()].copy_from_slice(word);
        h = (h ^ u64::from_le_bytes(last))
            .wrapping_mul(0x9e37_79b9_7f4a_7c15)
            .rotate_left(29);
    };
    let whole = bytes.len() / 8 * 8;
    for word in words.by_ref().take(whole / 8) {
        mix(word);
    }
    mix(&bytes[whole..]);
    splitmix64(h)
}

/// Damage that comes after sealing, as bit rot does: the payload changes, and
/// its block index still claims it.
fn rot(payload: &Path, blocks: &Path, bytes: &[u8]) {
    fs::write(payload, bytes).unwrap();
    let mut file = fs::read(blocks).unwrap();
    let len = u64::from_le_bytes(file[8..16].try_into().unwrap()) as usize + 16;
    // After the seal id: generation, metadata checksum, payload and raw length.
    let mut at = 32;
    for _ in 0..4 {
        at += file[at..].iter().position(|&b| b < 128).unwrap() + 1;
    }
    let end = at + file[at..].iter().position(|&b| b < 128).unwrap() + 1;
    let mut sealed = Vec::new();
    let mut number = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64
        + 60_000;
    while number >= 128 {
        sealed.push(number as u8 | 128);
        number >>= 7;
    }
    sealed.push(number as u8);
    assert_eq!(sealed.len(), end - at);
    file.splice(at..end, sealed);
    let check = digest(&file[..len]).to_le_bytes();
    file[len..len + 8].copy_from_slice(&check);
    fs::write(blocks, file).unwrap();
}

/// Flip a byte in the middle of every data frame.
fn damage_every_frame(bytes: &mut [u8]) {
    let magic = 0xFD2F_B528_u32.to_le_bytes();
    let data = bytes.len() - 48;
    let mut starts: Vec<usize> = (0..data - 4)
        .filter(|&at| bytes[at..at + 4] == magic)
        .collect();
    starts.push(data);
    for pair in starts.windows(2) {
        bytes[usize::midpoint(pair[0], pair[1])] ^= 0x40;
    }
}

fn report(dir: &Path, spec: &QuerySpec) -> (usize, usize) {
    let report = vela_fs::query_dir_paced(dir, spec, &limits(2)).unwrap();
    (report.records.len(), report.unreadable)
}

#[test]
fn damage_in_a_skipped_block_does_not_change_a_complete_answer() {
    let dir = Temp(std::env::temp_dir().join(format!("vela-skipped-{}", std::process::id())));
    store(&dir.0);
    // Only the first block of the first segment has these records.
    let first = QuerySpec {
        from_ms: Some(T0),
        to_ms: Some(T0 + 30),
        ..QuerySpec::default()
    };
    let wanted = vela_fs::query_dir_paced(&dir.0, &first, &limits(1)).unwrap();
    assert!(!wanted.records.is_empty() && !wanted.incomplete());
    let files = sealed_files(&dir.0);
    let (payload, blocks) = &files[0];
    let mut bytes = fs::read(payload).unwrap();
    let last = bytes.len() - 48 - 200;
    bytes[last] ^= 0x40;
    rot(payload, blocks, &bytes);
    for threads in [1, 4] {
        let report = vela_fs::query_dir_paced(&dir.0, &first, &limits(threads)).unwrap();
        assert_eq!(report.records, wanted.records);
        assert!(!report.incomplete(), "{threads}");
    }
    // A query that reads the damaged block reports it.
    let all = QuerySpec {
        limit: 100_000,
        max_bytes: 1 << 30,
        ..QuerySpec::default()
    };
    let (records, unreadable) = report(&dir.0, &all);
    assert_eq!(unreadable, 1);
    assert!(records < RECORDS as usize, "{records}");
}

#[test]
fn maintain_verify_reports_damage_while_the_owner_runs() {
    let dir = Temp(std::env::temp_dir().join(format!("vela-verify-{}", std::process::id())));
    store(&dir.0);
    let owner = LogFsStore::open(&dir.0, None).unwrap();
    let verify = || {
        let output = std::process::Command::new(env!("CARGO_BIN_EXE_vela"))
            .args(["maintain", "--verify", "--json", "--dir"])
            .arg(&dir.0)
            .output()
            .unwrap();
        let report: Value = serde_json::from_slice(&output.stdout).unwrap();
        (output.status.success(), report)
    };
    let names = || {
        let mut names: Vec<_> = fs::read_dir(&dir.0)
            .unwrap()
            .map(|entry| entry.unwrap().file_name())
            .collect();
        names.sort();
        names
    };
    let before = names();
    let (ok, report) = verify();
    assert!(ok, "{report}");
    assert_eq!(report["verified"]["segments"], 2);
    assert_eq!(report["verified"]["damaged"], json!([]));

    let files = sealed_files(&dir.0);
    let (payload, blocks) = &files[1];
    let mut bytes = fs::read(payload).unwrap();
    let middle = bytes.len() / 2;
    bytes[middle] ^= 0x40;
    rot(payload, blocks, &bytes);
    let (ok, report) = verify();
    assert!(!ok);
    assert_eq!(report["verified"]["damaged"], json!([2]));
    // It records nothing.
    assert_eq!(names(), before);
    drop(owner);
}

#[test]
fn absent_attribute_values_prune_every_block() {
    let dir = Temp(std::env::temp_dir().join(format!("vela-absent-{}", std::process::id())));
    store(&dir.0);
    let equal = |key: &str, value: &str| QuerySpec {
        field_equals: [(key.to_owned(), value.to_owned())].into(),
        limit: 100_000,
        max_bytes: 1 << 30,
        ..QuerySpec::default()
    };
    let filter = |text: &str| QuerySpec {
        filter: Some(Filter::parse(text).unwrap()),
        limit: 100_000,
        max_bytes: 1 << 30,
        ..QuerySpec::default()
    };
    let present = [equal("n", "3"), filter("resource.zone = \"zone-1\"")];
    let absent = [
        equal("user.id", "nobody"),
        equal("n", "99"),
        equal("text", "y"),
        filter("attributes[\"user.id\"] = \"nobody\""),
        filter("attributes[\"systemd.unit\"] in [\"a.service\", \"b.service\"]"),
        filter("resource.zone = \"zone-9\""),
    ];
    let intact: Vec<_> = present.iter().map(|spec| report(&dir.0, spec)).collect();
    // A query that read any block of a sealed segment would find it damaged.
    for (payload, blocks) in sealed_files(&dir.0) {
        let mut bytes = fs::read(&payload).unwrap();
        damage_every_frame(&mut bytes);
        rot(&payload, &blocks, &bytes);
    }
    for spec in &absent {
        assert_eq!(report(&dir.0, spec), (0, 0), "{spec:?}");
    }
    for (spec, (records, _)) in present.iter().zip(intact) {
        let (_, unreadable) = report(&dir.0, spec);
        assert!(records > 0);
        assert_eq!(unreadable, 2, "{spec:?}");
    }
}

#[test]
fn maintain_verify_changes_nothing_without_the_owner() {
    let dir = Temp(std::env::temp_dir().join(format!("vela-verify-only-{}", std::process::id())));
    store(&dir.0);
    let files = sealed_files(&dir.0);
    let (payload, blocks) = &files[0];
    let mut bytes = fs::read(payload).unwrap();
    let middle = bytes.len() / 2;
    bytes[middle] ^= 0x40;
    rot(payload, blocks, &bytes);
    let state = || {
        let mut files: Vec<_> = fs::read_dir(&dir.0)
            .unwrap()
            .map(|entry| {
                let entry = entry.unwrap();
                let meta = entry.metadata().unwrap();
                (entry.file_name(), meta.len(), meta.modified().unwrap())
            })
            .collect();
        files.sort();
        files
    };
    let before = state();
    let vela = |args: &[&str]| {
        std::process::Command::new(env!("CARGO_BIN_EXE_vela"))
            .arg("maintain")
            .args(args)
            .arg("--dir")
            .arg(&dir.0)
            .output()
            .unwrap()
    };
    let output = vela(&["--verify", "--json"]);
    assert!(!output.status.success());
    let report: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(report["verified"]["damaged"], json!([1]), "{report}");
    assert_eq!(state(), before);
    // Maintenance that would remove segments is a separate operation.
    let output = vela(&["--verify", "--max-bytes", "1"]);
    assert_eq!(output.status.code(), Some(2));
    assert_eq!(state(), before);
}
