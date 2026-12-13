use clio_compute::{Engine, PhysicalPlan, RowSlots, Scalar as S};
use clio_core::{Coverage, Definition, LogRecord};
use clio_fs::{
    LogFsStore,
    compute::{optimized_scan, reference_scan},
};
use serde_json::{Value, json};
use std::{fs, path::PathBuf, process::Command, sync::Arc};
struct Temp(PathBuf);
impl Temp {
    fn new(name: &str) -> Self {
        let path = std::env::temp_dir().join(format!("clio-plan-{name}-{}", std::process::id()));
        fs::create_dir(&path).unwrap();
        Self(path)
    }
    fn run(&self, args: &[&str], code: i32) -> Value {
        let output = Command::new(env!("CARGO_BIN_EXE_clio"))
            .args(args)
            .arg("--json")
            .current_dir(&self.0)
            .output()
            .unwrap();
        assert_eq!(output.status.code(), Some(code), "{output:?}");
        serde_json::from_slice(&output.stdout).unwrap()
    }
    fn compare(&self, p: &PhysicalPlan) -> Value {
        let a = reference_scan(&self.0, p).unwrap();
        let b = optimized_scan(&self.0, p).unwrap();
        assert_eq!(json!(a), json!(b));
        json!(a)
    }
}
impl Drop for Temp {
    fn drop(&mut self) {
        fs::remove_dir_all(&self.0).unwrap();
    }
}
fn plan(v: Value) -> PhysicalPlan {
    clio_cel::check(serde_json::from_value(v).unwrap()).unwrap()
}
#[test]
fn discover_and_run() {
    let dir = Temp::new("cli");
    fs::write(dir.0.join("active.jsonl"),r#"{"received_unix_nano":1000000,"event_name":"seen","body":"secret","attributes":{"legacy.code":"secret","event_name":"secret","foo":"secret","n":3}}
{"received_unix_nano":2000000,"attributes":{"n":"secret"}}
"#).unwrap();
    let schema = dir.run(&["schema"], 0);
    assert!(!schema.to_string().contains("secret"));
    assert_eq!(schema["paths"]["event_name"]["top"], json!([["seen", 1]]));
    assert_eq!(schema["paths"]["attributes.foo"]["missing"], 1);
    assert_eq!(
        schema["paths"]["attributes.n"]["types"],
        json!({"int":1,"string":1})
    );
    assert_eq!(dir.run(&["capabilities"], 0)["profile"], "cel-v1");
    fs::write(
        dir.0.join("p.toml"),
        "version=1\n[reduce.total]\nop='count'",
    )
    .unwrap();
    assert_eq!(
        dir.run(&["plan", "run", "--file", "p.toml"], 0)["results"][0]["values"]["total"]["value"],
        2
    );
    let contract: Value =
        serde_json::from_str(include_str!("../../../../contracts/plan-v1.json")).unwrap();
    fs::write(dir.0.join("p.json"), contract["examples"][0].to_string()).unwrap();
    assert_eq!(
        dir.run(&["plan", "check", "--file", "p.json"], 0)["ok"],
        true
    );
    assert_eq!(
        dir.run(&["plan", "explain", "--file", "p.json"], 0)["logical"]["slots"]["n"],
        0
    );
    let result = dir.run(&["plan", "run", "--file", "p.json"], 3);
    assert_eq!(result["fields"]["n"]["invalid"], 1);
    assert_eq!(
        result["results"][0]["values"]["total"]["coverage"],
        "complete"
    );
    assert_eq!(
        result["results"][0]["values"]["share"]["coverage"],
        "partial"
    );
    fs::write(
        dir.0.join("p.toml"),
        "version=1\nselect='now()'\n[reduce.total]\nop='count'",
    )
    .unwrap();
    let e = dir.run(&["plan", "check", "--file", "p.toml"], 2);
    assert_eq!(e["diagnostics"][0]["code"], "CEL_CLOCK");
}
#[test]
fn projection_escapes_and_file_local_definitions() {
    let dir = Temp::new("escape");
    for i in 1..=2 {
        let lines = format!(
            "{}\n{}",
            Definition::service(&format!("svc{i}")).to_line(1),
            r#"{"received_unix_nano":1,"res":1,"attributes":{"\u006b":"a\u0062\"c","noise":[{"z":1}],"resource.a":4}}
{"received_unix_nano":1,"res":1,"attributes":{"k":"ab\"c"}}
{"received_unix_nano":1,"res":1,"attributes":{"k":"\ud83d\ude00"}}
{"ts_ms":1,"level":"info","service":"old","msg":"m","fields":{"k":"ab\"c"}}
"#
        );
        fs::write(dir.0.join(format!("active-{i:020}.jsonl")), lines).unwrap();
    }
    let p = plan(
        json!({"version":1,"fields":{"s":{"attr":"service","type":"string"},"k":{"attr":"attributes.k","type":"string"}},"group_by":["s"],"select":"k == 'ab\"c'","reduce":{"n":{"op":"count"}}}),
    );
    let result = dir.compare(&p);
    assert_eq!(result["coverage"], "complete");
    assert_eq!(result["results"].as_array().unwrap().len(), 3);
    assert_eq!(result["selection"]["valid"], 6);
    fs::write(
        dir.0.join("active-00000000000000000003.jsonl"),
        "{\"received_unix_nano\":1,\"res\":42}\ninvalid\n",
    )
    .unwrap();
    assert_eq!(dir.compare(&p)["coverage"], "partial");
}
#[test]
fn v5_full_payload_tag_and_pruning() {
    let dir = Temp::new("v5");
    let mut store = LogFsStore::open(&dir.0, None).unwrap();
    let def = Arc::new(Definition::service("test"));
    let record = LogRecord {
        received_unix_nano: 11_000_000,
        ..LogRecord::default()
    };
    store.write(&record, Some(&def)).unwrap();
    assert!(store.rotate_now(11).unwrap());
    drop(store);
    let (path, _) = clio_fs::list_dir(&dir.0).unwrap().segments.pop().unwrap();
    let make = |t| {
        plan(
            json!({"version":1,"windows":{"w":{"width_ms":10}},"evaluation_ms":t,"reduce":{"n":{"op":"count"}}}),
        )
    };
    assert_eq!(dir.compare(&make(20))["selection"]["valid"], 1);
    assert_eq!(dir.compare(&make(30))["selection"]["valid"], 0);
    // Re-encode identical records at a different level. Decoding still succeeds,
    // but the v5 payload tag must fail even for an out-of-window segment.
    let raw = zstd::stream::decode_all(fs::File::open(&path).unwrap()).unwrap();
    let mut changed = zstd::stream::encode_all(raw.as_slice(), 1).unwrap();
    changed.extend(zstd::stream::encode_all(&[][..], 1).unwrap());
    fs::write(path, changed).unwrap();
    for t in [20, 30] {
        assert_eq!(dir.compare(&make(t))["coverage"], "partial");
    }
}
#[test]
fn typed_policies_and_reducers() {
    let p = plan(
        json!({"version":1,"fields":{"n":{"attr":"attributes.n","type":"int","missing":"exclude"},"v":{"attr":"attributes.v","type":"int","invalid":"default","missing":"default","default":7}},
"windows":{"recent":{"width_ms":10},"prior":{"width_ms":10,"offset_ms":10}},"evaluation_ms":24,
"reduce":{"first":{"op":"first","expr":"n"},"last":{"op":"last","expr":"n"},"sum":{"op":"sum","expr":"n"},"defaulted":{"op":"sum","expr":"v"},"max":{"op":"max","expr":"n"},"min":{"op":"min","expr":"n"},"h":{"op":"histogram","expr":"n","bounds":[1,3]},"n":{"op":"count"},"pos":{"op":"count_if","expr":"n > 0"}},"post":{"ratio":"double(pos) / double(n)"}}),
    );
    let mut engine = Engine::new(&p);
    for (t, n) in [
        (5, S::Int(2)),
        (10, S::Int(4)),
        (10, S::Int(1)),
        (11, S::Missing),
        (12, S::text("1")),
        (20, S::Int(10)),
    ] {
        engine.push(t, &mut RowSlots(vec![n, S::Missing]));
    }
    let result = json!(engine.finish(vec![]));
    assert_eq!(result["results"][0]["values"]["sum"]["value"], 2);
    let v = &result["results"][1]["values"];
    for (name, value) in [
        ("min", 1),
        ("max", 4),
        ("first", 1),
        ("last", 4),
        ("n", 4),
        ("defaulted", 28),
        ("pos", 2),
        ("sum", 5),
    ] {
        assert_eq!(v[name]["value"], value);
    }
    assert_eq!(
        v["sum"]["population"],
        json!({"matched":4,"valid":2,"unknown":1,"excluded":1})
    );
    assert_eq!(v["ratio"]["value"], 0.5);
    assert_eq!(v["h"]["value"]["counts"], json!([1, 0, 1]));
    assert_eq!(v["defaulted"]["coverage"], "complete");
}
#[test]
fn deterministic_bounded_groups() {
    let mut spec = json!({"version":1,"fields":{"k":{"attr":"attributes.k","type":"int"}},"group_by":["k"],"max_groups":3,"reduce":{"n":{"op":"count"}}});
    let p = plan(spec.clone());
    let run = |reverse: bool| {
        let mut engine = Engine::new(&p);
        for i in 0..50000 {
            engine.push(
                1,
                &mut RowSlots(vec![S::Int(if reverse { 49999 - i } else { i })]),
            );
        }
        let out = engine.finish(vec![]);
        assert_eq!(out.coverage, Coverage::Partial);
        json!(out)
    };
    let result = run(true);
    assert_eq!(result, run(false));
    let rows = result["results"].as_array().unwrap();
    assert_eq!(rows.len(), 4);
    assert_eq!(rows[3]["values"]["n"]["quality"], "overflowed");
    assert_eq!(rows[3]["values"]["n"]["value"], 49997);
    spec["memory_bytes"] = json!(1024);
    assert!(clio_cel::check(serde_json::from_value(spec).unwrap()).is_err());
}

#[test]
fn structural_event_and_resource_precedence() {
    let dir = Temp::new("metadata");
    fs::write(dir.0.join("active.jsonl"),r#"{"clio_def":"res","id":1,"resource":{"attributes":{"zone":"a"}},"scope":{"name":"scope"}}
{"received_unix_nano":1,"res":1,"event_name":"original","attributes":{"legacy.code":"override","event_name":"shadow","resource.zone":"shadow"}}
"#).unwrap();
    let p = plan(
        json!({"version":1,"fields":{"e":{"attr":"event_name","type":"string"},"z":{"attr":"attributes.resource.zone","type":"string"},"s":{"attr":"attributes.scope.name","type":"string"}},"select":"e == 'original' && z == 'a' && s == 'scope'","reduce":{"n":{"op":"count"}}}),
    );
    assert_eq!(dir.compare(&p)["selection"]["valid"], 1);
    assert_eq!(
        dir.run(&["schema", "--dir", "absent"], 1)["coverage"],
        "unavailable"
    );
}

#[test]
fn joint_unknowns_and_raw_membership() {
    let p = plan(
        json!({"version":1,"fields":{"n":{"attr":"attributes.n","type":"int"},"v":{"attr":"attributes.v","type":"int","missing":"default","default":1}},
"reduce":{"a":{"op":"sum","expr":"n"},"b":{"op":"min","expr":"n"},"has_v":{"op":"count_if","expr":"'v' in attributes"}},"post":{"delta":"a - b"}}),
    );
    let mut engine = Engine::new(&p);
    for n in [S::Missing, S::Int(2)] {
        engine.push(1, &mut RowSlots(vec![n, S::Missing]));
    }
    let values = &json!(engine.finish(vec![]))["results"][0]["values"];
    assert_eq!(values["delta"]["population"]["unknown"], 1);
    assert_eq!(values["has_v"]["value"], 0);
}

#[test]
fn wide_time_and_exact_histogram_bound() {
    let p = plan(
        json!({"version":1,"reduce":{"t":{"op":"first","expr":"timestamp('9999-12-31T23:59:59Z')"},"h":{"op":"histogram","expr":"9007199254740993","bounds":[9_007_199_254_740_992.0]}}}),
    );
    let mut engine = Engine::new(&p);
    engine.push(0, &mut p.row());
    let values = &json!(engine.finish(vec![]))["results"][0]["values"];
    assert_eq!(values["t"]["value"], "253402300799000000000");
    assert_eq!(values["h"]["value"]["counts"], json!([0, 1]));
}

#[test]
fn predicate_gaps_only_degrade_affected_windows() {
    let p = plan(
        json!({"version":1,"evaluation_ms":20,"windows":{"a":{"width_ms":10},"b":{"width_ms":10,"offset_ms":10}},
"fields":{"n":{"attr":"attributes.n","type":"int"}},"select":"n > 0","reduce":{"total":{"op":"count"}}}),
    );
    let mut engine = Engine::new(&p);
    engine.push(1, &mut p.row());
    engine.push(11, &mut RowSlots(vec![S::Int(1)]));
    let result = engine.finish(vec![]);
    assert_eq!(result.coverage, Coverage::Partial);
    assert_eq!(
        result.results[0].values["total"].coverage,
        Coverage::Complete
    );
    assert_eq!(
        result.results[1].values["total"].coverage,
        Coverage::Partial
    );
}
