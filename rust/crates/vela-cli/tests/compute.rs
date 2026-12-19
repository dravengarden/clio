use serde_json::{Value, json};
use std::{fs, path::PathBuf, process::Command, sync::Arc};
use vela_compute::{Engine, PhysicalPlan, RowSlots, Scalar as S};
use vela_core::{Coverage, Definition, LogRecord};
use vela_fs::{
    LogFsStore,
    compute::{optimized_scan, reference_scan},
};
struct Temp(PathBuf);
impl Temp {
    fn new(name: &str) -> Self {
        let path = std::env::temp_dir().join(format!("vela-plan-{name}-{}", std::process::id()));
        fs::create_dir(&path).unwrap();
        Self(path)
    }
    fn run(&self, args: &[&str], code: i32) -> Value {
        let output = Command::new(env!("CARGO_BIN_EXE_vela"))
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
    vela_cel::check(serde_json::from_value(v).unwrap()).unwrap()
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
    vela_fs::seal_as_version_7(&dir.0).unwrap();
    let (path, _) = vela_fs::list_dir(&dir.0).unwrap().segments.pop().unwrap();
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
    assert!(vela_cel::check(serde_json::from_value(spec).unwrap()).is_err());
}

#[test]
fn structural_event_and_resource_precedence() {
    let dir = Temp::new("metadata");
    fs::write(dir.0.join("active.jsonl"),r#"{"vela_def":"res","id":1,"resource":{"attributes":{"zone":"a"}},"scope":{"name":"scope"}}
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

use vela_compute::{ComputeConfig, EvalContext, Live, Signal, Transition};

fn rules() -> ComputeConfig {
    serde_json::from_value(json!({"rules":[{
    "version":1,"id":"reading","step_ms":1000,"input":"log",
    "fields":{"v":{"attr":"attributes.v","type":"int"}},
    "windows":{"w":{"width_ms":1000}},
    "reduce":{"value":{"op":"max","expr":"v"}},
    "when":"w_value > 5","clear_when":"w_value < 3","for":1000,"clear_for":1000,"cooldown":10000
    }]}))
    .unwrap()
}
fn sample(live: &mut Live, time: u64, value: i64) -> Vec<Transition> {
    let mut rec = LogRecord {
        received_unix_nano: time * 1_000_000,
        ..LogRecord::default()
    };
    rec.attributes.insert("v".into(), json!(value));
    live.push(
        Signal::Log,
        EvalContext {
            event_time: time,
            receive_time: time,
            evaluation_time: time,
        },
        &rec.to_row(None),
        None,
        None,
    );
    live.advance(time + 1000).transitions
}
#[test]
fn hysteresis_restart_loss_and_cooldown() {
    let cfg = rules();
    let mut live = vela_cel::live(&cfg, 0).unwrap();
    assert!(sample(&mut live, 0, 6).is_empty());
    let fire = sample(&mut live, 1000, 7);
    assert_eq!(fire.len(), 1);
    assert!(fire[0].firing && fire[0].deliver);
    assert!(sample(&mut live, 2000, 4).is_empty());
    assert!(sample(&mut live, 3000, 1).is_empty());
    let bytes = live.checkpoint().unwrap();
    let mut live = vela_cel::live(&cfg, 5000).unwrap();
    assert!(!live.restore(&bytes[..bytes.len() - 1], 5000));
    assert!(live.restore(&bytes, 5000));
    assert!(live.health("reading").unwrap().warming);
    assert!(live.advance(6000).transitions.is_empty());
    assert!(sample(&mut live, 6000, 1).is_empty());
    live.gap(Signal::Log, 7000);
    assert!(sample(&mut live, 7000, 1).is_empty());
    let resolved = sample(&mut live, 8000, 2);
    assert_eq!(resolved.len(), 1);
    assert!(!resolved[0].firing && !resolved[0].deliver);
    assert_eq!(resolved[0].episode_key, fire[0].episode_key);
    assert_ne!(resolved[0].transition_id, fire[0].transition_id);
}
#[test]
fn silence_skew_lateness_and_limits() {
    let mut cfg = rules();
    let r = &mut cfg.rules[0];
    r.fields = serde_json::from_value(json!({"k":{"attr":"service","type":"string"}})).unwrap();
    r.group_by = Some("k".into());
    r.expected_keys = vec!["a".into()];
    r.missing_for = Some(2000);
    r.lateness_ms = 500;
    r.reduce = serde_json::from_value(json!({"n":{"op":"count"}})).unwrap();
    r.when = "missing".into();
    r.clear_when = None;
    let mut live = vela_cel::live(&cfg, 0).unwrap();
    assert!(live.advance(3499).transitions.is_empty());
    assert!(live.advance(3500).transitions[0].firing);
    let row = LogRecord::default().to_row(Some(&Definition::service("a")));
    for (event, receive) in [(3000, 4400), (3000, 4500), (5000, 4600)] {
        live.push(
            Signal::Log,
            EvalContext {
                event_time: event,
                receive_time: receive,
                evaluation_time: receive,
            },
            &row,
            None,
            None,
        );
    }
    let health = live.health("reading").unwrap();
    assert_eq!((health.late, health.future, health.gaps), (1, 1, 2));
    assert!(live.advance(7500).transitions.is_empty());
    cfg.max_memory_bytes = 65536;
    assert!(vela_cel::live(&cfg, 0).is_err());
    cfg.max_memory_bytes = 32 << 20;
    cfg.rules[0].memory_bytes = 100;
    assert!(vela_cel::live(&cfg, 0).is_err());
}
#[test]
fn rule_check_and_recompute_match_virtual_clock() {
    let dir = Temp::new("parity");
    let path = dir.0.join("logs/example");
    fs::create_dir_all(&path).unwrap();
    let mut store = LogFsStore::open(&path, None).unwrap();
    let cfg = rules();
    let mut live = vela_cel::live(&cfg, 0).unwrap();
    let mut expected = vec![];
    let def = Arc::new(Definition::service("example"));
    for (t, n) in [(1000, 6), (2000, 7), (3000, 2), (4000, 2)] {
        let mut rec = LogRecord {
            received_unix_nano: t * 1_000_000,
            ..LogRecord::default()
        };
        rec.attributes.insert("v".into(), json!(n));
        store.write(&rec, Some(&def)).unwrap();
        expected.extend(sample(&mut live, t, n));
    }
    drop(store);
    let config = format!(
        "machine='example'\n[storage]\ndata_dir='{}'\n[compute]\n{}",
        dir.0.display(),
        toml::to_string(&cfg)
            .unwrap()
            .replace("[[rules]]", "[[compute.rules]]")
            .replace("[rules.", "[compute.rules.")
    );
    fs::write(dir.0.join("c.toml"), &config).unwrap();
    assert_eq!(
        dir.run(&["rule", "check", "--config", "c.toml"], 0)["ok"],
        true
    );
    let out = dir.run(
        &[
            "replay", "--config", "c.toml", "--rule", "reading", "--since", "0", "--until", "5000",
        ],
        0,
    );
    assert_eq!(out["transitions"], json!(expected));
    assert_eq!(out["health"], json!(live.health("reading")));
    fs::write(dir.0.join("c.toml"), config.replace("w_value > 5", "now()")).unwrap();
    assert_eq!(
        dir.run(&["rule", "check", "--config", "c.toml"], 2)["ok"],
        false
    );
}
#[test]
fn published_examples_and_materialized_stale() {
    let schema: Value =
        serde_json::from_str(include_str!("../../../../contracts/rule-v1.json")).unwrap();
    let cfg: ComputeConfig = serde_json::from_value(json!({"rules":schema["examples"]})).unwrap();
    let (mut live, _) = vela_server::metric_rules::compile(&cfg, 0).unwrap();
    let mut out = live.advance(60000).intervals;
    let mut interval = out
        .drain(..)
        .find(|m| m.rule == "volume" && m.end_ms == 60000)
        .unwrap();
    assert!(interval.complete);
    let dir = Temp::new("materialized");
    fs::create_dir(dir.0.join("metrics")).unwrap();
    for _ in 0..2 {
        vela_fs::publish_rule(&dir.0, &cfg.rules[0], &interval, 60000, None).unwrap();
    }
    interval.complete = false;
    interval.points.clear();
    vela_fs::publish_rule(&dir.0, &cfg.rules[0], &interval, 60000, None).unwrap();
    let emitter = fs::read_dir(dir.0.join("metrics"))
        .unwrap()
        .next()
        .unwrap()
        .unwrap()
        .path();
    let file: vela_fs::IntervalFile =
        serde_json::from_slice(&fs::read(emitter.join("00000000000000000005.json")).unwrap())
            .unwrap();
    assert_eq!(file.status, vela_fs::IntervalStatus::Stale);
    assert_eq!(file.points.len(), 1);
}
#[test]
fn pre_storage_span_filter_and_replay_limit() {
    let dir = Temp::new("span");
    let raw = format!(
        r"machine='example'
[storage]
data_dir='{}'
[signals.traces]
mode='summary'
[signals.traces.retain_if]
fields={{keep={{attr='attributes.keep',type='bool'}}}}
select='keep'
[[compute.rules]]
version=1
id='spans'
input='span'
step_ms=1000
windows={{w={{width_ms=1000}}}}
reduce={{n={{op='count'}}}}
when='w_n > 0'
",
        dir.0.display()
    );
    fs::write(dir.0.join("c.toml"), &raw).unwrap();
    let cfg = toml::from_str(&raw).unwrap();
    let manager = vela_server::StreamManager::open(&cfg, None).unwrap();
    let now = vela_fs::now_epoch_ms();
    for keep in [true, false] {
        let decoded=vela_otlp::decode_traces_json(&json!({"resourceSpans":[{"scopeSpans":[{"spans":[{
 "traceId":"0123456789abcdef0123456789abcdef","spanId":"0123456789abcdef","name":"sample",
 "startTimeUnixNano":(now*1_000_000).to_string(),"endTimeUnixNano":(now*1_000_000+100).to_string(),
 "attributes":[{"key":"keep","value":{"boolValue":keep}}]
 }]}]}]}).to_string(),now*1_000_000).unwrap();
        let result = manager.ingest_traces(decoded.spans);
        assert_eq!(result.accepted, u64::from(keep));
        assert_eq!(result.dropped_by_policy, u64::from(!keep));
    }
    manager.close_observer();
    manager.flush_all();
    let out = dir.run(
        &[
            "replay",
            "--config",
            "c.toml",
            "--rule",
            "spans",
            "--since",
            &(now - 2000).to_string(),
            "--until",
            &(now + 2000).to_string(),
        ],
        0,
    );
    assert_eq!(out["population"]["valid"], 1);
    assert!(out["limitations"].to_string().contains("pre-storage"));
}

#[test]
fn metric_temporality_and_queue_loss() {
    let dir = Temp::new("metric-temporality");
    let mut cfg: vela_server::VelaConfig = toml::from_str("machine='example'").unwrap();
    cfg.storage.data_dir.clone_from(&dir.0);
    cfg.compute = rules();
    cfg.compute.max_memory_bytes = 65536;
    let manager = vela_server::StreamManager::open(&cfg, None).unwrap();
    let now = vela_fs::now_epoch_ms();
    let end = now - now % 60000;
    let mut data = vec![];
    for n in [1, 2] {
        let point =
            json!({"timeUnixNano":((end-10+n)*1_000_000).to_string(),"asInt":n.to_string()});
        data.push(json!({"name":"g","gauge":{"dataPoints":[point]}}));
        data.push(json!({"name":"d","sum":{"aggregationTemporality":1,"dataPoints":[point]}}));
    }
    let points = vela_otlp::decode_metrics_json(
        &json!({"resourceMetrics":[{"scopeMetrics":[{"metrics":data}]}]}).to_string(),
        now * 1_000_000,
    )
    .unwrap();
    assert_eq!(manager.ingest_metrics(points.points).accepted, 4);
    let mut observed = vec![];
    assert!(
        vela_fs::metric_minute(&dir.0, end, |row, name, kind| {
            observed.push((name, kind, row.fields["metric.value"].clone()));
        })
        .unwrap()
    );
    assert_eq!(observed.len(), 2);
    assert!(observed.contains(&("g".into(), vela_compute::Temporality::Gauge, json!(2))));
    assert!(observed.contains(&("d".into(), vela_compute::Temporality::Delta, json!(3))));
    // Every record exceeds this worker's queue byte cap, but fits local storage.
    let def = Arc::new(Definition::service("example"));
    let batch = (0..128)
        .map(|_| {
            (
                def.clone(),
                LogRecord {
                    body: Some("a".repeat(8192).into()),
                    received_unix_nano: now * 1_000_000,
                    ..LogRecord::default()
                },
            )
        })
        .collect();
    assert_eq!(manager.ingest_logs(batch).accepted, 128);
    manager.close_observer();
    let checkpoint = fs::read(dir.0.join("compute.checkpoint")).unwrap();
    let persisted: Value = serde_json::from_slice(&checkpoint[..checkpoint.len() - 32]).unwrap();
    assert!(persisted[2][0]["health"]["gaps"].as_u64().unwrap() > 0);
}

#[test]
fn shared_multiwindow_and_overflow_preserve_firing() {
    let mut cfg = rules();
    let rule = &mut cfg.rules[0];
    rule.group_by = Some("key".into());
    rule.max_groups = 1;
    rule.fields.insert(
        "key".into(),
        serde_json::from_value(json!({"type":"string","attr":"service"})).unwrap(),
    );
    rule.windows.insert(
        "long".into(),
        vela_compute::Window {
            width_ms: 2000,
            offset_ms: 0,
        },
    );
    rule.when = "long_value > 5 && w_value > 5".into();
    rule.for_ms = 0;
    rule.clear_ms = 0;
    let mut second = rule.clone();
    second.id = "second".into();
    cfg.rules.push(second);
    let mut live = vela_cel::live(&cfg, 0).unwrap();
    assert_eq!(live.dispatch_counts(), (2, 1, 1));
    assert!(sample(&mut live, 0, 8).is_empty());
    let firing = sample(&mut live, 1000, 9);
    assert_eq!(firing.len(), 2);
    for key in 0..10000 {
        let mut row = LogRecord::default().to_row(None);
        row.fields.insert("v".into(), json!(7));
        row.service = key.to_string();
        live.push(
            Signal::Log,
            EvalContext {
                event_time: 2000,
                receive_time: 2000,
                evaluation_time: 2000,
            },
            &row,
            None,
            None,
        );
    }
    assert_eq!(live.health("reading").unwrap().overflow, 10000);
    assert!(live.checkpoint().unwrap().len() < 8192);
    let resolved = sample(&mut live, 2000, 1);
    assert_eq!(resolved.len(), 2);
    assert_eq!(firing[0].episode_key, resolved[0].episode_key);
    assert!(!resolved[0].firing);
}

#[test]
fn track_patterns_virtual_clock_and_isolation() {
    for (pattern, events, elapsed) in [
        (
            json!({"pattern":"sequence","end":"v == 2"}),
            vec![(10, 1), (50, 1), (80, 2)],
            70,
        ),
        (
            json!({"pattern":"consecutive","count":2}),
            vec![(10, 1), (20, 0), (40, 1), (80, 1)],
            40,
        ),
        (
            json!({"pattern":"without","end":"v == 2","duration_ms":50}),
            vec![(10, 1), (20, 2), (30, 1)],
            50,
        ),
    ] {
        let mut track = json!({"key":"k","max_keys":1,"ttl_ms":100,"start":"v == 1"});
        track
            .as_object_mut()
            .unwrap()
            .extend(pattern.as_object().unwrap().clone());
        let mut spec = json!({"version":1,"evaluation_ms":100,"fields":{"k":{"attr":"service","type":"string"},"v":{"attr":"attributes.v","type":"int"}},"track":track,"reduce":{"duration":{"op":"sum","expr":"elapsed_ms"}}});
        let checked = plan(spec.clone());
        let mut engine = Engine::new(&checked);
        spec.as_object_mut().unwrap().remove("evaluation_ms");
        spec.as_object_mut().unwrap().extend(json!({"id":"track","input":"log","step_ms":100,"windows":{"w":{"width_ms":100}},"when":format!("w_duration == {elapsed}")}).as_object().unwrap().clone());
        let cfg: ComputeConfig = serde_json::from_value(json!({"rules":[spec]})).unwrap();
        let mut live = vela_cel::live(&cfg, 0).unwrap();
        for (t, v) in events {
            engine.push(t, &mut RowSlots(vec![S::text("unknown"), S::Int(v)]));
            let mut rec = LogRecord {
                received_unix_nano: t * 1_000_000,
                ..LogRecord::default()
            };
            rec.attributes.insert("v".into(), json!(v));
            live.push(
                Signal::Log,
                EvalContext {
                    event_time: t,
                    receive_time: t,
                    evaluation_time: t,
                },
                &rec.to_row(None),
                None,
                None,
            );
        }
        let out = engine.finish(vec![]);
        assert_eq!(out.results[0].values["duration"].value, elapsed);
        assert_eq!(live.advance(100).transitions.len(), 1);
    }
    let p = plan(
        json!({"version":1,"fields":{"k":{"attr":"service","type":"string"},"v":{"attr":"attributes.v","type":"int"}},"track":{"key":"k","max_keys":1,"ttl_ms":10,"pattern":"sequence","start":"v == 1","end":"v == 2"},"reduce":{"n":{"op":"count"}}}),
    );
    let mut engine = Engine::new(&p);
    for (t, key, v) in [(0, "one", 1), (1, "two", 1), (2, "two", 2), (10, "one", 2)] {
        engine.push(t, &mut RowSlots(vec![S::text(key), S::Int(v)]));
    }
    let out = engine.finish(vec![]);
    assert_eq!(out.coverage, Coverage::Partial);
    assert_eq!(out.track_loss["track max_keys exceeded"], 1);
    assert_eq!(out.results[0].values["n"].value, 0);
}

#[test]
fn catalog_ranges_cohorts_and_parallel_differential() {
    let dir = Temp::new("catalog");
    let mut store = LogFsStore::open(&dir.0, None).unwrap();
    for i in 1..=4 {
        let mut rec = LogRecord {
            received_unix_nano: i * 1_000_000,
            ..LogRecord::default()
        };
        rec.attributes.insert("v".into(), json!(i));
        store.write(&rec, None).unwrap();
        assert!(store.rotate_now(i).unwrap());
    }
    drop(store);
    let schema = dir.run(&["schema", "--profile", "performance"], 0);
    assert_eq!(schema["paths"]["attributes.v"]["types"]["int"], 4);
    let window = dir.run(&["schema", "--from", "2", "--to", "3"], 0);
    assert_eq!(window["paths"]["attributes.v"]["types"]["int"], 2);
    let mut spec = json!({"version":1,"fields":{"v":{"attr":"attributes.v","type":"int"}},"populations":{"low":"v <= 1","high":"v > 1"},"reduce":{"n":{"op":"count"}},"post":{"change":"high_n - low_n"}});
    let result = dir.compare(&plan(spec.clone()));
    assert_eq!(result["results"][0]["values"]["change"]["value"], 2);
    spec["select"] = json!("v >= 3");
    let checked = plan(spec.clone());
    let expected = dir.compare(&checked);
    let pace = vela_compute::Pacer::new(
        vela_compute::Limits {
            profile: Some("performance".into()),
            max_threads: Some(4),
            ..vela_compute::Limits::default()
        }
        .resolve()
        .unwrap(),
        false,
    );
    assert_eq!(
        expected,
        json!(vela_fs::compute::limited_scan(&dir.0, &checked, &pace).unwrap())
    );
    spec = json!({"version":1,"fields":{"v":{"attr":"attributes.v","type":"int"}},"group_by":["v"],"max_groups":1,"reduce":{"n":{"op":"count"}}});
    for reducer in [json!({"op":"count"}), json!({"op":"sum","expr":"v"})] {
        spec["reduce"]["n"] = reducer;
        let checked = plan(spec.clone());
        assert_eq!(
            dir.compare(&checked),
            json!(vela_fs::compute::limited_scan(&dir.0, &checked, &pace).unwrap())
        );
    }
    // The index of version 7 has the catalog as JSON. Nothing else changes.
    vela_fs::seal_as_version_7(&dir.0).unwrap();
    assert_eq!(dir.compare(&checked), expected);
    let idx = dir
        .0
        .read_dir()
        .unwrap()
        .flatten()
        .find(|e| e.file_name().to_string_lossy().ends_with(".idx.json"))
        .unwrap()
        .path();
    let mut meta: Value = serde_json::from_slice(&fs::read(&idx).unwrap()).unwrap();
    assert!(meta["catalog"]["fields"]["attributes.v"]["min"].is_number());
    meta["catalog"]["fields"]["attributes.v"]["max"] = json!(-1);
    fs::write(&idx, meta.to_string()).unwrap();
    assert_eq!(dir.compare(&checked), expected);
    meta.as_object_mut().unwrap().remove("catalog");
    fs::write(&idx, meta.to_string()).unwrap();
    assert_eq!(dir.compare(&checked), expected);
}

#[test]
fn profiles_wall_sources_and_decision_history() {
    let dir = Temp::new("limits");
    fs::write(
        dir.0.join("p.json"),
        r#"{"version":1,"reduce":{"n":{"op":"count"}}}"#,
    )
    .unwrap();
    let defaults = dir.run(&["capabilities"], 0);
    assert_eq!(defaults["limits"]["max_cpu_ratio"], 0.25);
    assert_eq!(defaults["limits"]["max_read_bytes_per_sec"], 32 << 20);
    fs::write(dir.0.join("c.toml"),"machine='example'\n[storage]\ndata_dir='.'\n[compute.limits]\nprofile='standard'\nmax_memory_bytes='12 MiB'\n[[compute.rules]]\nid='t'\nversion=1\nstep_ms=100\ninput='log'\nwhen='w_n > 0'\nwindows={w={width_ms=100}}\nreduce={n={op='count'}}").unwrap();
    let explain = dir.run(
        &[
            "plan",
            "explain",
            "--file",
            "p.json",
            "--config",
            "c.toml",
            "--max-threads",
            "3",
        ],
        0,
    );
    assert_eq!(explain["limits"]["max_threads"], 3);
    assert_eq!(explain["limits"]["max_memory_bytes"], 12 << 20);
    let replay = dir.run(
        &[
            "replay", "--config", "c.toml", "--rule", "t", "--since", "0", "--until", "100",
            "--mode", "decision",
        ],
        3,
    );
    assert!(
        replay["limitations"][0]
            .as_str()
            .unwrap()
            .contains("absent")
    );
    for (i, path) in ["a", "b"].iter().enumerate() {
        fs::create_dir(dir.0.join(path)).unwrap();
        fs::write(
            dir.0.join(path).join("active.jsonl"),
            format!("{{\"received_unix_nano\":1{i}000001}}\n"),
        )
        .unwrap();
    }
    fs::write(dir.0.join("sources.json"),r#"{"version":1,"sources":[{"name":"one","kind":"log_fs","path":"a"},{"name":"two","kind":"log_fs","path":"b"}]}"#).unwrap();
    let out = dir.run(
        &[
            "plan",
            "run",
            "--file",
            "p.json",
            "--sources",
            "sources.json",
        ],
        0,
    );
    assert_eq!(out["sources_tried"].as_array().unwrap().len(), 2);
    assert_eq!(out["results"][0]["values"]["n"]["value"], 2);
    let out = dir.run(
        &[
            "plan",
            "run",
            "--dir",
            "a",
            "--file",
            "p.json",
            "--max-read-bytes-per-sec",
            "1",
            "--max-wall-ms",
            "25",
        ],
        3,
    );
    assert!(
        out["reasons"]
            .as_array()
            .unwrap()
            .contains(&json!("compute_budget_exceeded"))
    );
    assert!(out["throttled_ms"].as_u64().unwrap() >= 10);
}

#[test]
fn durable_decisions_are_read_without_signal_history() {
    let dir = Temp::new("journal");
    let root = dir.0.join("data");
    let config = format!(
        r"machine='example'
[storage]
data_dir='{}'
[compute]
decision_journal=true
[[compute.rules]]
id='absence'
input='log'
version=1
step_ms=100
fields={{key={{attr='service',type='string'}}}}
group_by='key'
expected_keys=['example']
missing_for=100
when='missing'
windows={{w={{width_ms=100}}}}
reduce={{n={{op='count'}}}}",
        root.display()
    );
    fs::write(dir.0.join("rules.toml"), &config).unwrap();
    let cfg: vela_server::VelaConfig = toml::from_str(&config).unwrap();
    let start = (vela_fs::now_epoch_ms() - 1000).to_string();
    let manager = vela_server::StreamManager::open(&cfg, None).unwrap();
    std::thread::sleep(std::time::Duration::from_millis(400));
    let end = vela_fs::now_epoch_ms().to_string();
    manager.close_observer();
    let args = [
        "replay",
        "--mode",
        "decision",
        "--config",
        "rules.toml",
        "--rule",
        "absence",
        "--since",
        &start,
        "--until",
        &end,
    ];
    let out = dir.run(&args, 3);
    assert_eq!(out["transitions"][0]["firing"], true, "{out}");
    let journal = root.join("compute.decisions");
    assert!(journal.metadata().unwrap().len() <= 8 << 20);
    let mut data = fs::read(&journal).unwrap();
    let mut frames = data.as_slice();
    let mut checked = false;
    while !frames.is_empty() {
        let len = u32::from_le_bytes(frames[..4].try_into().unwrap()) as usize;
        let frame: Value = serde_json::from_slice(&frames[4..4 + len - 32]).unwrap();
        frames = &frames[4 + len..];
        if frame["output"]["transitions"][0]["firing"] == true {
            assert_eq!(frame["loss"], false);
            let since = frame["from"].to_string();
            let until = frame["tick"].to_string();
            let mut exact = args;
            exact[8] = &since;
            exact[10] = &until;
            let clean = dir.run(&exact, 0);
            assert_eq!(clean["transitions"], out["transitions"]);
            checked = true;
        }
    }
    assert!(checked);
    data[5] ^= 1;
    fs::write(&journal, data).unwrap();
    let damaged = dir.run(&args, 3);
    assert!(damaged["reasons"].to_string().contains("damaged"));
}

#[test]
#[ignore = "release benchmark with CPU time and peak RSS"]
fn phase3_benchmark() {
    let dir = Temp::new("perf");
    let mut store = LogFsStore::open(&dir.0, None).unwrap();
    let def = Arc::new(Definition::service("example"));
    for i in 1..=480_000_u64 {
        let mut rec = LogRecord {
            received_unix_nano: i * 1_000_000,
            ..LogRecord::default()
        };
        rec.attributes.insert("v".into(), json!(i % 100));
        rec.attributes
            .insert("noise".into(), json!(i.wrapping_mul(0x9e37_79b9_7f4a_7c15)));
        store.write(&rec, Some(&def)).unwrap();
        if i % 20_000 == 0 {
            assert!(store.rotate_now(i).unwrap());
        }
    }
    drop(store);
    let mut spec = json!({"version":1,"fields":{"v":{"attr":"attributes.v","type":"int"}},"select":"v >= 0","reduce":{"n":{"op":"count"}}});
    fs::write(dir.0.join("scan.json"), spec.to_string()).unwrap();
    spec["fields"]["k"] = json!({"attr":"service","type":"string"});
    spec["track"] = json!({"pattern":"consecutive","key":"k","start":"v >= 0","count":3,"max_keys":128,"ttl_ms":500});
    fs::write(dir.0.join("track.json"), spec.to_string()).unwrap();
    assert!(
        Command::new("python3")
            .args(["-c", include_str!("phase3.py"), env!("CARGO_BIN_EXE_vela")])
            .current_dir(&dir.0)
            .status()
            .unwrap()
            .success()
    );
}

#[test]
fn aligned_windows_and_combined_cohort_dependencies() {
    let mut spec = json!({"version":1,"evaluation_ms":200,"windows":{"old":{"width_ms":100,"offset_ms":100},"newest":{"width_ms":100}},"fields":{"v":{"attr":"attributes.v","type":"int"}},"reduce":{"n":{"op":"count"},"total":{"op":"sum","expr":"v"}},"post":{"change":"newest_total / newest_n - old_total / old_n"}});
    let p = plan(spec.clone());
    let mut engine = Engine::new(&p);
    for (t, n) in [(1, 3), (5, 1), (101, 7)] {
        engine.push(t, &mut RowSlots(vec![S::Int(n)]));
    }
    let output = json!(engine.finish(vec![]));
    for w in output["results"].as_array().unwrap() {
        assert_eq!(w["values"]["change"]["value"], 5);
        assert_eq!(w["values"]["change"]["population"]["matched"], 3);
    }
    spec.as_object_mut().unwrap().remove("windows");
    spec["populations"] = json!({"newest":"v > 3","old":"v <= 3"});
    let p = plan(spec);
    let mut engine = Engine::new(&p);
    for n in [S::Int(6), S::Int(2), S::Missing] {
        engine.push(10, &mut RowSlots(vec![n]));
    }
    assert_eq!(engine.finish(vec![]).coverage, Coverage::Partial);
}
#[test]
fn catalog_caps_names_and_falls_back_on_drift() {
    let dir = Temp::new("drift");
    let mut store = LogFsStore::open(&dir.0, None).unwrap();
    let mut rec = LogRecord {
        received_unix_nano: 1_000_000,
        ..LogRecord::default()
    };
    for n in 0..800 {
        rec.attributes.insert(format!("key{n}"), json!(n));
    }
    store.write(&rec, None).unwrap();
    rec.attributes.clear();
    rec.received_unix_nano += 1_000_000;
    rec.attributes.insert("key0".into(), json!("bad"));
    store.write(&rec, None).unwrap();
    assert!(store.rotate_now(3).unwrap());
    drop(store);
    let schema = dir.run(&["schema"], 3);
    assert!(schema["paths"].as_object().unwrap().len() <= 518);
    let p = plan(
        json!({"version":1,"fields":{"v":{"attr":"attributes.key0","type":"int"}},"select":"v > 100","reduce":{"n":{"op":"count"}}}),
    );
    let out = dir.compare(&p);
    assert_eq!(out["fields"]["v"]["invalid"], 1);
    assert_eq!(out["coverage"], "partial");
}
#[test]
fn pilot_ergonomics_kebab_range_replay_dir_and_schema() {
    use std::fmt::Write as _;
    let dir = Temp::new("pilot-ux");
    let logs = dir.0.join("logs");
    fs::create_dir_all(&logs).unwrap();
    let mut lines = String::new();
    for i in 0..40 {
        let _ = writeln!(
            lines,
            "{{\"ts_ms\":{},\"level\":\"error\",\"service\":\"api\",\"code\":\"evt.{}\",\"msg\":\"m\",\"fields\":{{\"duration_ms\":{},\"http.status\":500}}}}",
            1_000 + i * 1_000,
            i,
            100 + i
        );
    }
    fs::write(logs.join("active.jsonl"), lines).unwrap();

    // 1. Semantic binding names + top-10 structural values across 40 legacy event codes.
    let schema = dir.run(&["schema", "--dir", logs.to_str().unwrap()], 0);
    assert!(schema["fields"]["duration_ms"].is_object());
    assert!(schema["fields"]["http_status"].is_object());
    let top = schema["paths"]["event_name"]["top"].as_array().unwrap();
    assert_eq!(top.len(), 10);

    // 2. --from / --to bounds on plan run.
    let pfile = dir.0.join("range.toml");
    fs::write(
        &pfile,
        "version = 1\n[fields]\ne = { attr = \"event_name\", type = \"string\" }\n[reduce]\nn = { op = \"count\" }\n",
    )
    .unwrap();
    let ranged = dir.run(
        &[
            "plan",
            "run",
            "--file",
            pfile.to_str().unwrap(),
            "--dir",
            logs.to_str().unwrap(),
            "--from",
            "5000",
            "--to",
            "10000",
        ],
        0,
    );
    assert_eq!(ranged["results"][0]["values"]["n"]["value"], 6);

    // 3. Kebab-case rule id + episode_key + flat standalone stream replay (both auto and --dir).
    let cfg = dir.0.join("rule.toml");
    fs::write(
        &cfg,
        format!(
            "machine = \"node-1\"\n[storage]\ndata_dir = \"{}\"\n[[compute.rules]]\nversion = 1\nid = \"api-error-burst\"\ninput = \"log\"\nservice = \"api\"\nfields = {{ status = {{ attr = \"attributes.http.status\", type = \"int\" }} }}\nstep_ms = 1000\nlateness_ms = 0\nwindows = {{ w = {{ width_ms = 5000 }} }}\nreduce = {{ err = {{ op = \"count_if\", expr = \"status >= 500\" }} }}\nwhen = \"w_err >= 3\"\nclear_when = \"w_err == 0\"\nfor = 0\nclear_for = 1000\ncooldown = 0\nepisode_key = \"node-1:api:error-burst\"\nseverity = \"error\"\nactions = []\n",
            dir.0.display()
        ),
    )
    .unwrap();
    assert_eq!(
        dir.run(&["rule", "check", "--config", cfg.to_str().unwrap()], 0)["ok"],
        true
    );
    let rep = dir.run(
        &[
            "replay",
            "--config",
            cfg.to_str().unwrap(),
            "--rule",
            "api-error-burst",
            "--since",
            "0",
            "--until",
            "50000",
            "--dir",
            logs.to_str().unwrap(),
        ],
        0,
    );
    assert_eq!(rep["population"]["matched"], 40);
    assert!(!rep["transitions"].as_array().unwrap().is_empty());
}

#[test]
fn pilot_replay_dir_isolated_and_unrecognized_extra_logs_partial() {
    let dir = Temp::new("pilot-bugs");
    let stream = dir.0.join("standalone");
    fs::create_dir_all(&stream).unwrap();
    let mut store = LogFsStore::open(&stream, None).unwrap();
    let res = Arc::new(Definition::service("api"));
    for i in 0_u64..10 {
        let mut rec = LogRecord {
            time_unix_nano: Some((i + 1) * 1_000_000_000),
            received_unix_nano: (i + 1) * 1_000_000_000,
            severity_number: Some(17),
            event_name: Some("req".into()),
            ..LogRecord::default()
        };
        rec.attributes.insert("status".into(), json!(500));
        store.write(&rec, Some(&res)).unwrap();
    }
    drop(store);

    // 1. replay --dir works even when config storage.data_dir has no logs/ subdirectory.
    let unrelated_root = dir.0.join("unrelated-empty-root");
    fs::create_dir_all(&unrelated_root).unwrap();
    let cfg = dir.0.join("rule-isolated.toml");
    fs::write(
        &cfg,
        format!(
            "machine = \"node-1\"\n[storage]\ndata_dir = \"{}\"\n[[compute.rules]]\nversion = 1\nid = \"isolated-replay\"\ninput = \"log\"\nservice = \"api\"\nfields = {{ status = {{ attr = \"attributes.status\", type = \"int\" }} }}\nstep_ms = 1000\nlateness_ms = 0\nwindows = {{ w = {{ width_ms = 5000 }} }}\nreduce = {{ err = {{ op = \"count_if\", expr = \"status >= 500\" }} }}\nwhen = \"w_err >= 3\"\nclear_when = \"w_err == 0\"\nfor = 0\nclear_for = 1000\ncooldown = 0\nepisode_key = \"node-1:api:isolated\"\nseverity = \"error\"\nactions = []\n",
            unrelated_root.display()
        ),
    )
    .unwrap();
    let rep = dir.run(
        &[
            "replay",
            "--config",
            cfg.to_str().unwrap(),
            "--rule",
            "isolated-replay",
            "--since",
            "0",
            "--until",
            "20000",
            "--dir",
            stream.to_str().unwrap(),
        ],
        0,
    );
    assert_eq!(rep["population"]["matched"], 10);
    assert!(!rep["transitions"].as_array().unwrap().is_empty());

    // 2. Unrecognized rotated .jsonl files (e.g. active.prev.jsonl) must degrade coverage to partial.
    fs::write(
        stream.join("active.prev.jsonl"),
        "{\"ts\":1000,\"level\":\"error\",\"msg\":\"rotated\"}\n",
    )
    .unwrap();
    let plan = dir.0.join("count.toml");
    fs::write(
        &plan,
        "version = 1\n[fields]\ne = { attr = \"event_name\", type = \"string\" }\n[reduce]\nn = { op = \"count\" }\n",
    )
    .unwrap();
    let out = dir.run(
        &[
            "plan",
            "run",
            "--file",
            plan.to_str().unwrap(),
            "--dir",
            stream.to_str().unwrap(),
        ],
        3,
    );
    assert_eq!(out["coverage"], "partial");
    assert_eq!(out["results"][0]["values"]["n"]["value"], 10);
}

#[test]
fn source_filters_events_and_schema() {
    let dir = Temp::new("source-filters");
    fs::create_dir(dir.0.join("logs")).unwrap();
    fs::write(dir.0.join("logs/active.jsonl"),r#"{"ts_ms":1000,"service":"api.service","level":"error","code":"seen","msg":"Timeout","fields":{"ms":42}}
{"ts_ms":1100,"service":"other","level":"error","code":"seen","msg":"Timeout"}
{"ts_ms":1200,"service":"api.service","level":"info","code":"seen","msg":"Timeout"}
{"ts_ms":1300,"service":"api.service","level":"error","code":"seen","msg":"retry"}
{"ts_ms":2000,"service":"api.service","level":"error","msg":"Timeout","fields":{"late":true}}
"#).unwrap();
    fs::write(dir.0.join("sources.json"),r#"{"version":1,"sources":[{"name":"one","kind":"log_fs","path":"logs"},{"name":"two","kind":"log_fs","path":"logs"}]}"#).unwrap();
    fs::write(dir.0.join("plan.json"),json!({"version":1,"fields":{"event":{"attr":"event_name","type":"string"}},"select":"event == 'seen'","reduce":{"n":{"op":"count"}}}).to_string()).unwrap();
    for input in [
        &["--dir", "logs"][..],
        &["--sources", "sources.json", "--mode", "fallback"],
    ] {
        let filters = [
            "--service",
            "api",
            "--from",
            "1s",
            "--to",
            "2000",
            "--level",
            "err",
            "--contains",
            "timeout",
        ];
        let schema = dir.run(&[&["schema"][..], input, &filters].concat(), 0);
        assert_eq!(schema["records"], 2);
        assert_eq!(schema["paths"]["attributes.ms"]["types"], json!({"int":1}));
        assert_eq!(schema["fields"]["ms"]["attr"], "attributes.ms");
        assert_eq!(schema["paths"]["event_name"]["top"], json!([["seen", 1]]));
        assert_eq!(
            schema["paths"]["service"]["top"],
            json!([["api.service", 2]])
        );
        assert_eq!(schema["paths"]["level"]["top"], json!([["error", 2]]));
        assert_eq!(schema["sources_tried"].as_array().unwrap().len(), 1);
        assert!(schema["limits"].is_object() && schema["throttled_ms"].is_number());
        let run = dir.run(
            &[
                &["plan", "run", "--file", "plan.json"][..],
                input,
                &filters[..4],
                &["--to", "1999"],
                &filters[6..],
            ]
            .concat(),
            0,
        );
        assert_eq!(run["results"][0]["values"]["n"]["value"], 1);
        assert_eq!(run["reasons"], json!([]));
    }
    let schema = dir.run(
        &[
            "schema",
            "--sources",
            "sources.json",
            "--from",
            "1200",
            "--to",
            "1300",
            "--service",
            "api",
        ],
        0,
    );
    assert_eq!(schema["sources_tried"].as_array().unwrap().len(), 2);
    assert_eq!(schema["records"], 4);
    assert!(schema["paths"]["attributes.late"].is_null());
    let missing = dir.run(
        &[
            "plan",
            "run",
            "--file",
            "plan.json",
            "--sources",
            "sources.json",
            "--from",
            "2000",
        ],
        3,
    );
    assert!(missing["reasons"].to_string().contains("event_name"));
    assert_eq!(
        dir.run(&["schema", "--from", "2", "--to", "1"], 2)["diagnostics"][0]["code"],
        "PLAN_TIME"
    );
    fs::remove_dir_all(dir.0.join("logs")).unwrap();
    let unavailable = dir.run(&["schema", "--sources", "sources.json"], 1);
    assert_eq!(unavailable["coverage"], "unavailable");
    assert_eq!(unavailable["sources_tried"].as_array().unwrap().len(), 2);
}

#[test]
fn source_byte_budget_and_truncation() {
    let dir = Temp::new("source-budget");
    fs::write(
        dir.0.join("sources.json"),
        r#"{"version":1,"sources":[{"name":"one","kind":"log_fs","path":"."}]}"#,
    )
    .unwrap();
    fs::write(dir.0.join("plan.toml"), "version=1\n[reduce.n]\nop='count'").unwrap();
    let row = json!({"ts_ms":1,"level":"error","service":"api","msg":"x".repeat(12000)});
    fs::write(dir.0.join("active.jsonl"), format!("{row}\n").repeat(100)).unwrap();
    let args = [
        "--sources",
        "sources.json",
        "--service",
        "api.service",
        "--max-memory-bytes",
        "8 MiB",
    ];
    let run = dir.run(
        &[&["plan", "run", "--file", "plan.toml"][..], &args].concat(),
        0,
    );
    assert_eq!(run["results"][0]["values"]["n"]["value"], 100);
    let schema = dir.run(&[&["schema"][..], &args].concat(), 0);
    assert_eq!(schema["records"], 100);
    fs::write(dir.0.join("active.jsonl"), format!("{row}\n").repeat(200)).unwrap();
    let capped = dir.run(&[&["schema"][..], &args].concat(), 3);
    assert_eq!(capped["coverage"], "partial");
    assert_eq!(capped["sources_tried"][0]["truncated"], true);
}

#[test]
fn schema_over_configured_sources_applies_filters() {
    let dir = Temp::new("source-schema");
    fs::write(
        dir.0.join("app.ndjson"),
        r#"{"ts_ms":1234,"service":"api","level":"error","msg":"timeout","code":"slow"}
{"ts_ms":1235,"service":"api","level":"info","msg":"timeout","code":"info"}
{"ts_ms":1236,"service":"web","level":"error","msg":"timeout","code":"other"}
"#,
    )
    .unwrap();
    let config =
        json!({"version":1,"sources":[{"kind":"ndjson_file","name":"app","path":"app.ndjson"}]});
    fs::write(dir.0.join("sources.json"), config.to_string()).unwrap();
    let schema = dir.run(
        &[
            "schema",
            "--sources",
            "sources.json",
            "--service",
            "api",
            "--contains",
            "timeout",
            "--level",
            "error",
        ],
        0,
    );
    assert_eq!(schema["coverage"], "complete", "{schema}");
    assert_eq!(schema["records"], 1, "{schema}");
    assert_eq!(schema["paths"]["event_name"]["top"], json!([["slow", 1]]));
}

fn replay_config(dir: &Temp) -> ComputeConfig {
    let config = r#"
machine = "example"
[storage]
data_dir = "."
[[compute.rules]]
version = 1
id = "reading"
input = "log"
step_ms = 10000
select = "event == 'reading' && 10 / (v + 1) >= 0"
windows = { w = {width_ms = 10000} }
reduce = { value = {op = "max", expr = "v"} }
when = "w_value > 5"
emit_metric = "w_value"

[compute.rules.fields]
event = {attr = "event_name", type = "string"}
v = {attr = "attributes.v", type = "int", missing = "default", default = 0}
guard = {attr = "attributes.guard", type = "int", missing = "default", default = 1, invalid = "exclude"}
required = {attr = "attributes.required", type = "int", missing = "default", default = 1}
"#;
    fs::write(dir.0.join("c.toml"), config).unwrap();
    toml::from_str::<vela_server::VelaConfig>(config)
        .unwrap()
        .compute
}

fn replay_stream(dir: &Temp, path: &str, memory: &str, code: i32) -> Value {
    dir.run(
        &[
            "replay",
            "--config",
            "c.toml",
            "--rule",
            "reading",
            "--since",
            "0",
            "--until",
            "1000000",
            "--dir",
            path,
            "--max-memory-bytes",
            memory,
        ],
        code,
    )
}

#[cfg(unix)]
#[test]
fn replay_read_only_directory_and_invalid_paths() {
    use std::os::unix::fs::{PermissionsExt, symlink};
    let dir = Temp::new("replay-directory");
    replay_config(&dir);
    let stream = dir.0.join("stream");
    fs::create_dir(&stream).unwrap();
    fs::write(
        stream.join("active.jsonl"),
        r#"{"ts_ms":1,"level":"info","service":"api","msg":"","code":"reading"}
"#,
    )
    .unwrap();
    symlink(&stream, dir.0.join("link")).unwrap();
    fs::set_permissions(&stream, fs::Permissions::from_mode(0o555)).unwrap();
    let out = replay_stream(&dir, "stream", "1 MiB", 0);
    fs::set_permissions(&stream, fs::Permissions::from_mode(0o700)).unwrap();
    assert_eq!(out["population"]["valid"], 1);
    for path in ["link", "link/", "absent", "c.toml"] {
        let err = replay_stream(&dir, path, "1 MiB", 1);
        assert_eq!(
            err,
            json!({"limits":out["limits"],"throttled_ms":0,"mode":"recompute","rule":"reading","coverage":"unavailable","sources_tried":["logs"],"reasons":["missing or inaccessible signal directory"],"transitions":[]})
        );
    }
    fs::set_permissions(&stream, fs::Permissions::from_mode(0o000)).unwrap();
    if stream.read_dir().is_err() {
        assert_eq!(
            replay_stream(&dir, "stream", "1 MiB", 1)["coverage"],
            "unavailable"
        );
    }
    fs::set_permissions(&stream, fs::Permissions::from_mode(0o700)).unwrap();
}

#[test]
fn replay_select_preserves_clock_gaps_and_intervals() {
    assert!(size_of::<vela_compute::ReplayInput>() <= 24);
    for gaps in [false, true] {
        compare_select_replay(gaps);
    }
}

fn compare_select_replay(gaps: bool) {
    let dir = Temp::new("replay-select");
    let cfg = replay_config(&dir);
    let mut live = vela_cel::live(&cfg, 0).unwrap();
    let stream = dir.0.join("stream");
    fs::create_dir(&stream).unwrap();
    let mut store = LogFsStore::open(&stream, None).unwrap();
    let def = Arc::new(Definition::service("example"));
    let mut transitions = vec![];
    let mut intervals = vec![];
    // Compare against feeding every record to the full-budget live engine.
    let mut records = vec![];
    // The long tail spans more intervals than a single 128 KiB engine
    // advance can emit. Noise must neither fill the sort buffer nor hide ticks.
    for i in 0..5000 {
        let t = i * 200 + 1;
        let mut rec = LogRecord {
            received_unix_nano: t * 1_000_000,
            event_name: Some("noise".into()),
            body: Some(json!("x".repeat(256))),
            ..LogRecord::default()
        };
        match i {
            1 | 151 => {
                rec.event_name = Some("reading".into());
                rec.attributes.insert("v".into(), json!(8));
            }
            51 => rec.event_name = Some("reading".into()),
            110 if gaps => rec.event_name = None,
            115 if gaps => rec.time_unix_nano = Some(1_000_000),
            120 if gaps => rec.time_unix_nano = Some(30_000_000_000),
            125 if gaps => {
                rec.event_name = Some("reading".into());
                rec.attributes.insert("v".into(), json!(-1));
            }
            126 if gaps => {
                rec.event_name = Some("reading".into());
                rec.attributes.insert("required".into(), json!("bad"));
            }
            127 => {
                rec.event_name = Some("reading".into());
                rec.attributes.insert("guard".into(), json!("bad"));
            }
            128 if gaps => {
                rec.event_name = Some("reading".into());
                rec.attributes.insert("v".into(), json!("bad"));
            }
            _ => (),
        }
        let row = rec.to_row(Some(&def));
        let out = live.advance(t);
        transitions.extend(out.transitions);
        intervals.extend(out.intervals);
        live.push(
            Signal::Log,
            EvalContext {
                event_time: row.ts_ms,
                receive_time: t,
                evaluation_time: t,
            },
            &row,
            rec.event_name.as_deref(),
            None,
        );
        records.push(rec);
    }
    let out = live.advance(1_000_000);
    transitions.extend(out.transitions);
    intervals.extend(out.intervals);
    assert!(!transitions.is_empty() && !intervals.is_empty());
    // Reverse file order so prefiltering cannot apply gaps during the scan.
    for rec in records.iter().rev() {
        store.write(rec, Some(&def)).unwrap();
    }
    drop(store);
    for budget in ["128 KiB", "32 MiB"] {
        let replay = replay_stream(&dir, "stream", budget, if gaps { 3 } else { 0 });
        assert_eq!(replay["transitions"], json!(transitions));
        assert_eq!(replay["intervals"], json!(intervals));
        assert_eq!(replay["health"], json!(live.health("reading")));
        assert_eq!(
            replay["population"]["excluded"],
            if gaps { 4991 } else { 4997 }
        );
        assert_eq!(replay["health"]["late"], u64::from(gaps));
        assert_eq!(replay["health"]["future"], u64::from(gaps));
        assert_eq!(replay["health"]["gaps"], if gaps { 6 } else { 0 });
    }
}

#[test]
fn data_dir_streaming_compute() {
    let dir = Temp::new("data-compute");
    fs::create_dir_all(dir.0.join("data/logs")).unwrap();
    fs::write(
        dir.0.join("p.toml"),
        "version=1\n[reduce.total]\nop='count'",
    )
    .unwrap();
    let schema = ["schema", "--data-dir", "data", "--max-cpu-ratio", "1"];
    let plan = [
        "plan",
        "run",
        "--file",
        "p.toml",
        "--data-dir",
        "data",
        "--max-cpu-ratio",
        "1",
    ];
    assert_eq!(dir.run(&schema, 0)["records"], 0);
    assert_eq!(dir.run(&plan, 0)["coverage"], "complete");
    for service in ["a", "b"] {
        let path = dir.0.join("data/logs").join(service);
        fs::create_dir(&path).unwrap();
        fs::write(
            path.join("active.jsonl"),
            format!(
                "{{\"ts_ms\":1,\"service\":\"{service}\",\"level\":\"info\",\"msg\":\"ok\"}}\n"
            )
            .repeat(50_001),
        )
        .unwrap();
    }
    assert_eq!(dir.run(&schema, 0)["records"], 100_002);
    assert_eq!(
        dir.run(&plan, 0)["results"][0]["values"]["total"]["value"],
        100_002
    );
    let limited = dir.run(&[&schema[..], &["--max-wall-ms", "1"]].concat(), 3);
    assert!(
        limited["reasons"]
            .to_string()
            .contains("compute_budget_exceeded")
    );
}

#[test]
fn data_dir_query_and_sources() {
    let dir = Temp::new("data-query");
    fs::create_dir_all(dir.0.join("data/logs")).unwrap();
    let query = ["query", "--data-dir", "data/logs"];
    assert_eq!(dir.run(&query, 0)["records"], json!([]));
    for (name, service) in [("z", "api.service"), ("a", "api")] {
        let path = dir.0.join("data/logs").join(name);
        fs::create_dir(&path).unwrap();
        fs::write(path.join("active.jsonl"),format!("{{\"ts_ms\":2,\"service\":\"{service}\",\"level\":\"info\",\"msg\":\"{name}\"}}\n{{\"ts_ms\":1,\"service\":\"other\",\"level\":\"info\",\"msg\":\"other\"}}\n")).unwrap();
    }
    let one = dir.run(&[&query[..], &["--limit", "1"]].concat(), 0);
    assert_eq!(one["records"][0]["msg"], "z");
    assert_eq!(one["truncated"], true);
    fs::write(
        dir.0.join("p.toml"),
        "version=1\n[reduce.total]\nop='count'",
    )
    .unwrap();
    for path in ["data", "data/logs"] {
        fs::write(
            dir.0.join("s.json"),
            json!({"version":1,"sources":[{"name":"all","kind":"log_fs","path":path}]}).to_string(),
        )
        .unwrap();
        for input in [["--data-dir", path], ["--sources", "s.json"]] {
            let args = [&input[..], &["--service", "api"]].concat();
            let q = dir.run(&[&["query"][..], &args].concat(), 0);
            assert_eq!(q["records"].as_array().unwrap().len(), 2);
            assert_eq!(q["sources_tried"].as_array().unwrap().len(), 1);
            assert_eq!(dir.run(&[&["schema"][..], &args].concat(), 0)["records"], 2);
            assert_eq!(
                dir.run(
                    &[&["plan", "run", "--file", "p.toml"][..], &args].concat(),
                    0
                )["results"][0]["values"]["total"]["value"],
                2
            );
        }
    }
    fs::write(dir.0.join("data/logs/z/active.jsonl"), "bad\n").unwrap();
    for input in [["--data-dir", "data"], ["--sources", "s.json"]] {
        for cmd in [
            &["schema"][..],
            &["query"],
            &["plan", "run", "--file", "p.toml"],
        ] {
            let result = dir.run(&[cmd, &input].concat(), 3);
            assert_eq!(result["coverage"], "partial");
            assert!(result["reasons"].to_string().contains("damaged"));
        }
    }
}

#[cfg(unix)]
#[test]
fn data_dir_refuses_symlinks() {
    use std::os::unix::fs::symlink;
    let dir = Temp::new("data-links");
    fs::create_dir_all(dir.0.join("logs/api")).unwrap();
    fs::write(
        dir.0.join("logs/api/active.jsonl"),
        "{\"ts_ms\":1,\"service\":\"api\",\"level\":\"info\",\"msg\":\"one\"}\n",
    )
    .unwrap();
    symlink("api", dir.0.join("logs/link")).unwrap();
    symlink("logs", dir.0.join("alias")).unwrap();
    let q = dir.run(&["query", "--data-dir", "."], 3);
    assert_eq!(q["records"].as_array().unwrap().len(), 1);
    assert!(q["reasons"].to_string().contains("symlink"));
    assert_eq!(dir.run(&["schema", "--data-dir", "logs"], 3)["records"], 1);
    for path in ["alias/", "alias/api"] {
        assert_eq!(
            dir.run(&["schema", "--data-dir", path], 1)["coverage"],
            "unavailable"
        );
    }
    assert!(!dir.0.join("logs/api/owner.lock").exists());
}

#[test]
fn data_dir_flat_precedence_and_conflicts() {
    let dir = Temp::new("data-flat");
    fs::create_dir_all(dir.0.join("group/api")).unwrap();
    let mut store = LogFsStore::open(dir.0.join("group/api"), None).unwrap();
    let def = Arc::new(Definition::service("API/v2"));
    store
        .write(
            &LogRecord {
                received_unix_nano: 11_000_000,
                ..Default::default()
            },
            Some(&def),
        )
        .unwrap();
    assert!(store.rotate_now(11).unwrap());
    assert_eq!(
        dir.run(&["schema", "--data-dir", "group", "--service", "API/v2"], 0)["records"],
        1
    );
    fs::write(dir.0.join("group/policy.json"), "{}").unwrap();
    assert_eq!(dir.run(&["schema", "--data-dir", "group"], 0)["records"], 0);
    for command in [
        &["query"][..],
        &["plan", "run", "--file", "p.toml"],
        &["schema"],
    ] {
        for flag in ["--dir", "--sources"] {
            let out = Command::new(env!("CARGO_BIN_EXE_vela"))
                .args(command)
                .args(["--data-dir", "group", flag, "group"])
                .current_dir(&dir.0)
                .output()
                .unwrap();
            assert_eq!(out.status.code(), Some(2));
            assert!(String::from_utf8_lossy(&out.stderr).contains("cannot be used with"));
        }
    }
}

#[test]
fn raw_metric_cli_diagnostics_plans_and_privacy() {
    use vela_core::raw::{Kind, Sample, SampleValue, Series};
    use vela_fs::{
        EvidenceAccess,
        raw::{Budget, Limits, Writer},
    };
    let dir = Temp::new("raw-metric");
    assert_eq!(
        dir.run(&["metrics", "schema"], 1)["coverage"],
        "unavailable"
    );
    let mut w = Writer::open(&dir.0, EvidenceAccess::Private, Limits::default(), 1).unwrap();
    let budget = Budget {
        peak: 64 << 20,
        cap: 64 << 20,
        now_ns: 400_000_000_000,
        cutoff_ns: 1,
        max_services: 10,
    };
    let rows = [
        ("scrape_interval_ms", 5000),
        ("scrape_expected_ms", 400_000),
        ("up", 0),
        ("scrape_complete", 0),
        ("used", 8),
    ]
    .map(|(name, v)| {
        Ok(Sample {
            series: Arc::new(Series {
                service: "prometheus".into(),
                scope: "vela.pull".into(),
                scope_schema: String::new(),
                scope_version: String::new(),
                scope_labels: std::collections::BTreeMap::default(),
                resource: Arc::default(),
                resource_schema: "".into(),
                unit: "1".into(),
                kind: Kind::Gauge,
                name: name.into(),
                labels: [
                    ("target_id".into(), json!("sensitive-id")),
                    ("job".into(), json!("sensitive-value")),
                ]
                .into(),
            }),
            event_ns: budget.now_ns,
            received_ns: budget.now_ns,
            start_ns: 0,
            flags: 0,
            explicit_time: true,
            value: SampleValue::Int(v),
        })
    });
    w.append(rows, [], budget).unwrap();
    let cases = ["schema", "cardinality", "targets", "gaps"].map(|cmd| {
        let args = [
            "metrics",
            cmd,
            "--from",
            "395000",
            "--to",
            "400000",
            "--selector",
            r#"used{__service__="prometheus",job="sensitive-value"}"#,
        ];
        (args, dir.run(&args, 3))
    });
    w.compact(budget).unwrap();
    for (args, oracle) in cases {
        for profile in ["constrained", "performance"] {
            let indexed = dir.run(&[&args[..], &["--profile", profile]].concat(), 3);
            for key in ["results", "coverage", "reasons", "sources_tried"] {
                assert_eq!(indexed[key], oracle[key]);
            }
        }
    }
    drop(w);
    for cmd in ["schema", "cardinality", "targets", "gaps"] {
        let result = dir.run(&["metrics", cmd, "--from", "395000", "--to", "400000"], 3);
        assert!(!result.to_string().contains("sensitive"));
        assert!(
            !result["results"].as_array().unwrap().is_empty(),
            "{result}"
        );
        assert_eq!(result["coverage"], "partial");
    }
    assert_eq!(
        dir.run(&["metrics", "schema", "--limit", "1", "--to", "400000"], 3)["truncated"],
        true
    );
    let query = dir.run(
        &[
            "metrics",
            "query",
            "--expr",
            "absent(missing)",
            "--to",
            "400000",
        ],
        3,
    );
    assert_eq!(query["steps"][0]["rows"], json!([]));
    let plan = dir.run(&["plan", "check", "--expr", "used + 1"], 0);
    fs::write(dir.0.join("m.json"), plan["plan"].to_string()).unwrap();
    let explain = dir.run(
        &["plan", "explain", "--file", "m.json", "--to", "400000"],
        0,
    );
    assert_eq!(explain["cost"]["bounds"]["samples"], 5);
    let evaluated = dir.run(&["plan", "run", "--file", "m.json", "--to", "400000"], 3);
    assert_eq!(evaluated["steps"][0]["rows"][0]["samples"][0]["value"], 9.);
    fs::write(dir.0.join("m.toml"), "version=1\n[[nodes]]\nop='time'").unwrap();
    assert_eq!(
        dir.run(
            &[
                "metrics", "query", "--file", "m.toml", "--from", "1000", "--to", "3000", "--step",
                "1s"
            ],
            0
        )["steps"]
            .as_array()
            .unwrap()
            .len(),
        3
    );
    assert_eq!(
        dir.run(&["metrics", "query", "--expr", "unknown(x)"], 2)["diagnostics"][0]["code"],
        "METRIC_UNSUPPORTED"
    );
    assert_eq!(
        dir.run(&["capabilities"], 0)["metrics"]["schema"],
        "contracts/metric-plan-v1.json"
    );
}

fn metric_fixture(dir: &Temp, base: u64, arrivals: &[(u64, u64, i64)], gap_ms: Option<u64>) {
    use vela_core::raw::{Kind, Sample, SampleValue, Series};
    use vela_fs::{
        EvidenceAccess,
        raw::{Budget, Limits, Loss, Writer},
    };
    let mut writer = Writer::open(&dir.0, EvidenceAccess::Private, Limits::default(), 1).unwrap();
    let budget = Budget {
        peak: 64 << 20,
        cap: 64 << 20,
        now_ns: (base + 10000) * 1_000_000,
        cutoff_ns: 1,
        max_services: 4,
    };
    let series = Arc::new(Series {
        service: "test".into(),
        scope: String::new(),
        scope_version: String::new(),
        scope_schema: String::new(),
        scope_labels: std::collections::BTreeMap::default(),
        resource: Arc::default(),
        resource_schema: "".into(),
        name: "pressure".into(),
        unit: "1".into(),
        kind: Kind::Gauge,
        labels: [("id".into(), json!("a"))].into(),
    });
    let samples = arrivals.iter().map(|&(event, receive, v)| {
        Ok(Sample {
            series: series.clone(),
            event_ns: (base + event) * 1_000_000,
            received_ns: (base + receive) * 1_000_000,
            start_ns: 0,
            explicit_time: true,
            flags: 0,
            value: SampleValue::Int(v),
        })
    });
    let loss = gap_ms.map(|ms| Loss {
        source: "test".into(),
        cause: "damaged".into(),
        from_ns: (base + ms) * 1_000_000,
        through_ns: (base + ms) * 1_000_000,
        count: 1,
    });
    assert_eq!(
        writer.append(samples, loss, budget).unwrap().accepted.len(),
        arrivals.len()
    );
    writer.compact(budget).unwrap();
}

fn metric_config(dir: &Temp) -> vela_server::VelaConfig {
    let text = format!(
        r"machine='example'
[storage]
data_dir='{}'
[compute]
decision_journal=true
[[compute.rules]]
version=1
id='pressure'
input='metric'
metric_query='last_over_time(pressure[100ms])'
group_by='id'
step_ms=100
lateness_ms=20
when='value > 8.0'
clear_when='value < 3.0'
for=100
clear_for=100
cooldown=600",
        dir.0.display()
    );
    fs::write(dir.0.join("metrics.toml"), &text).unwrap();
    toml::from_str(&text).unwrap()
}

#[test]
fn metric_receive_order_and_episode_oracle() {
    use vela_compute::{Decisions, Pacer};
    let dir = Temp::new("metric-oracle");
    let base = 400_000;
    // An arrival one millisecond after close cannot rewrite that decision.
    let stream = [
        (100, 120, 9),
        (200, 220, 9),
        (300, 320, 1),
        (400, 420, 1),
        (400, 421, 10),
        (500, 520, 1),
        (600, 620, 1),
        (700, 720, 1),
        (800, 820, 9),
        (900, 920, 9),
        (250, 950, 10),
    ];
    metric_fixture(&dir, base, &stream, Some(500));
    let mut cfg = metric_config(&dir);
    let pace = Pacer::new(cfg.compute.limits.resolve().unwrap(), false);
    let (mut engine, queries) =
        vela_server::metric_rules::compile(&cfg.compute, base + 20).unwrap();
    let mut out = Decisions::default();
    // Independent two-successive-observation oracle, scanning the complete
    // input afresh at each tick. Unknown observations break a run.
    let (mut active, mut pending, mut delivery) = (false, false, 0);
    let mut expected = vec![];
    for tick in (100..=900).step_by(100) {
        let at = base + tick + 20;
        let visible = stream
            .iter()
            .enumerate()
            .filter(|&(_, &(e, recv, _))| e > tick - 100 && e <= tick && recv <= tick + 20)
            .max_by_key(|&(index, &(e, _, _))| (e, index));
        let change = tick != 500
            && visible.is_some_and(|(_, &(_, _, v))| if active { v < 3 } else { v > 8 });
        if change && pending {
            active = !active;
            let send = at - delivery >= 600;
            if send {
                delivery = at;
            }
            expected.push((at, active, send));
        }
        pending = change && !pending;
        let result = queries[0].advance(&dir.0, &mut engine, at, &pace, &mut out);
        assert_eq!(result.ticks, 1);
        assert_eq!(
            result.coverage,
            if tick == 500 {
                Coverage::Partial
            } else {
                Coverage::Complete
            }
        );
        if tick == 500 {
            assert_eq!(result.reasons, ["damaged".to_owned()].into());
        }
        if tick == 200 {
            let checkpoint = engine.checkpoint().unwrap();
            engine = vela_server::metric_rules::compile(&cfg.compute, at)
                .unwrap()
                .0;
            assert!(engine.restore(&checkpoint, at));
        }
    }
    assert_eq!(
        out.transitions
            .iter()
            .map(|t| (t.evaluation_time, t.firing, t.deliver))
            .collect::<Vec<_>>(),
        expected
    );
    let args = [
        "replay",
        "--rule",
        "pressure",
        "--config",
        "metrics.toml",
        "--since",
        "400020",
        "--until",
        "400920",
    ];
    let result = dir.run(&args, 3);
    assert_eq!(result["transitions"], json!(out.transitions));
    assert_eq!(result["coverage"], "partial");
    let rule = &mut cfg.compute.rules[0];
    rule.metric_plan = Some(vela_promql::parse(&rule.metric_query.take().unwrap()).unwrap());
    fs::write(dir.0.join("metrics.toml"), toml::to_string(&cfg).unwrap()).unwrap();
    assert_eq!(dir.run(&args, 3)["transitions"], result["transitions"]);
    cfg.compute.rules[0].metric_query = Some("pressure".into());
    assert!(vela_server::metric_rules::compile(&cfg.compute, 0).is_err());
}

#[test]
fn metric_journal_live_restart_and_recompute() {
    let dir = Temp::new("metric-journal");
    let base = vela_fs::now_epoch_ms() / 100 * 100 + 500;
    let stream = (1..=16)
        .map(|i| (i * 100, i * 100, if i < 10 { 10 } else { 1 }))
        .collect::<Vec<_>>();
    metric_fixture(&dir, base, &stream, None);
    let config = metric_config(&dir);
    for end in [base + 350, base + 1450] {
        let manager = vela_server::StreamManager::open(&config, None).unwrap();
        std::thread::sleep(std::time::Duration::from_millis(
            end.saturating_sub(vela_fs::now_epoch_ms()),
        ));
        manager.close_observer();
    }
    let args = [
        "replay",
        "--rule",
        "pressure",
        "--config",
        "metrics.toml",
        "--since",
        &(base + 20).to_string(),
        "--until",
        &(base + 1420).to_string(),
        "--mode",
        "decision",
    ];
    let recorded = dir.run(&args, 3);
    assert_eq!(
        recorded["transitions"].as_array().unwrap().len(),
        2,
        "{recorded}"
    );
    assert_eq!(recorded["transitions"][0]["evaluation_time"], base + 220);
    assert_eq!(recorded["transitions"][1]["evaluation_time"], base + 1120);
    let rerun = dir.run(&args[..9], 3);
    assert!(rerun["reasons"].to_string().contains("restart"));
    assert_eq!(rerun["transitions"], recorded["transitions"]);
    fs::remove_dir_all(dir.0.join(vela_fs::raw::ROOT)).unwrap();
    assert_eq!(dir.run(&args, 3)["transitions"], recorded["transitions"]);
    assert_eq!(dir.run(&args[..9], 1)["coverage"], "unavailable");
}

#[test]
fn metric_expected_keys_require_verified_membership() {
    use vela_compute::{Decisions, Pacer};
    use vela_core::raw::{Kind, Sample, SampleValue, Series};
    use vela_fs::{
        EvidenceAccess,
        raw::{Budget, Limits, Writer},
    };
    let dir = Temp::new("metric-membership");
    let base = 400_000;
    let mut config = metric_config(&dir).compute;
    let rule = &mut config.rules[0];
    rule.expected_keys = vec!["a".into()];
    rule.group_by = Some("target_id".into());
    rule.when = "missing".into();
    rule.clear_when = None;
    rule.missing_for = Some(100);
    rule.lateness_ms = 0;
    rule.for_ms = 100;
    rule.metric_query = Some("last_over_time(pressure{target_id=\"a\"}[100ms])".into());
    let mut writer = Writer::open(&dir.0, EvidenceAccess::Private, Limits::default(), 1).unwrap();
    let budget = Budget {
        peak: 64 << 20,
        cap: 64 << 20,
        now_ns: (base + 1000) * 1_000_000,
        cutoff_ns: 1,
        max_services: 4,
    };
    let (mut engine, queries) = vela_server::metric_rules::compile(&config, base).unwrap();
    let pace = Pacer::new(config.limits.resolve().unwrap(), true);
    let mut out = Decisions::default();
    for tick in 1..=7 {
        let ms = base + tick * 100;
        let mut entries = vec![
            ("scrape_interval_ms", 100),
            ("scrape_expected_ms", ms),
            ("up", 1),
        ];
        if tick != 2 {
            entries.push(("scrape_complete", 1));
        }
        if tick >= 5 {
            entries.push(("pressure", 10));
        }
        let points = entries.into_iter().map(|(name, v)| {
            Ok(Sample {
                series: Arc::new(Series {
                    service: "prometheus".into(),
                    scope: "vela.pull".into(),
                    scope_schema: String::new(),
                    scope_version: String::new(),
                    scope_labels: std::collections::BTreeMap::default(),
                    resource: Arc::default(),
                    resource_schema: "".into(),
                    unit: "1".into(),
                    kind: Kind::Gauge,
                    name: name.into(),
                    labels: [("target_id".into(), json!("a"))].into(),
                }),
                event_ns: ms * 1_000_000,
                received_ns: ms * 1_000_000,
                start_ns: 0,
                flags: 0,
                explicit_time: true,
                value: SampleValue::Int(v.cast_signed()),
            })
        });
        writer.append(points, [], budget).unwrap();
        let quality = queries[0].advance(&dir.0, &mut engine, ms, &pace, &mut out);
        assert_eq!(
            quality.coverage,
            if tick == 2 {
                Coverage::Partial
            } else {
                Coverage::Complete
            },
            "{:?}",
            quality.reasons
        );
    }
    assert_eq!(
        out.transitions
            .iter()
            .map(|t| (t.evaluation_time, t.firing, t.deliver))
            .collect::<Vec<_>>(),
        [(base + 400, true, true), (base + 600, false, false)]
    );
}

#[test]
fn metric_restart_warms_before_resolution() {
    let dir = Temp::new("metric-warm");
    let base = 400_000;
    metric_fixture(
        &dir,
        base,
        &[(100, 120, 10), (200, 220, 10), (300, 320, 1), (500, 520, 1)],
        None,
    );
    let mut cfg = metric_config(&dir).compute;
    cfg.rules[0].metric_query = Some("last_over_time(pressure[300ms])".into());
    cfg.rules[0].clear_ms = 0;
    let pace = vela_compute::Pacer::new(cfg.limits.resolve().unwrap(), true);
    let (mut live, queries) = vela_server::metric_rules::compile(&cfg, base + 20).unwrap();
    let mut out = vela_compute::Decisions::default();
    queries[0].advance(&dir.0, &mut live, base + 220, &pace, &mut out);
    let bytes = live.checkpoint().unwrap();
    assert!(live.restore(&bytes, base + 220));
    let evidence = queries[0].advance(&dir.0, &mut live, base + 520, &pace, &mut out);
    assert!(evidence.reasons.contains("metric history warming"));
    assert_eq!(
        out.transitions
            .iter()
            .map(|t| (t.evaluation_time, t.firing))
            .collect::<Vec<_>>(),
        [(base + 220, true), (base + 520, false)]
    );
    let (mut replay, mut drivers) = vela_server::metric_rules::compile(&cfg, base + 20).unwrap();
    drivers[0].set_restarts(vec![(base + 220, base + 220)]);
    let mut recomputed = vela_compute::Decisions::default();
    drivers[0].advance(&dir.0, &mut replay, base + 520, &pace, &mut recomputed);
    assert_eq!(out.transitions, recomputed.transitions);
}

#[test]
fn repeated_series_across_thirty_blocks_and_dotted_otlp_selectors() {
    use vela_core::raw::{Kind, Sample, SampleValue, Series};
    use vela_fs::{
        EvidenceAccess,
        raw::{Budget, Limits, Writer},
    };
    let dir = Temp::new("series-bounds");
    let mut writer = Writer::open(&dir.0, EvidenceAccess::Private, Limits::default(), 1).unwrap();
    let budget = Budget {
        peak: 128 << 20,
        cap: 128 << 20,
        now_ns: 2_400_000_000_000,
        cutoff_ns: 1,
        max_services: 10,
    };
    let series: Vec<_> = (0..512)
        .map(|i| {
            Arc::new(Series {
                service: "test".into(),
                scope: String::new(),
                scope_version: String::new(),
                scope_schema: String::new(),
                scope_labels: std::collections::BTreeMap::new(),
                resource: Arc::default(),
                resource_schema: "".into(),
                name: "cgroup.cpu.usage".into(),
                unit: "1".into(),
                kind: Kind::Gauge,
                labels: [
                    ("service.name".into(), json!("spool")),
                    ("host.id".into(), json!(i.to_string())),
                ]
                .into(),
            })
        })
        .collect();
    for block in 0..30 {
        let samples = (1..=10).flat_map(|tick| {
            let at = 600_000_000_000 + (block * 10 + tick) * 6_000_000_000;
            series.iter().map(move |id| {
                Ok(Sample {
                    series: id.clone(),
                    event_ns: at,
                    received_ns: at,
                    start_ns: 0,
                    explicit_time: true,
                    flags: 0,
                    value: SampleValue::Int(7),
                })
            })
        });
        assert_eq!(
            writer.append(samples, [], budget).unwrap().accepted.len(),
            5120
        );
        writer.compact(budget).unwrap();
    }
    let time = [
        "--from",
        "606000",
        "--to",
        "2400000",
        "--profile",
        "performance",
    ];
    for cmd in ["schema", "cardinality", "gaps"] {
        let result = dir.run(&[&["metrics", cmd][..], &time].concat(), 0);
        assert_eq!(result["coverage"], "complete");
        if cmd == "gaps" {
            assert_eq!(result["results"], json!([]));
        } else {
            let metric = &result["results"][0];
            assert_eq!(metric["series"], 512);
            assert_eq!(metric["samples"], 153_600);
            assert_eq!(metric["median_interval_ns"], 6_000_000_000u64);
        }
    }
    let query = [
        "metrics",
        "query",
        "--expr",
        r#"count({"cgroup.cpu.usage"})"#,
        "--step",
        "299s",
    ];
    let args = [&query[..], &time].concat();
    let explain = dir.run(&[&args[..], &["--explain"]].concat(), 0);
    assert_eq!(explain["cost"]["selected_series"], 512);
    assert_eq!(explain["cost"]["bounds"]["samples"], 153_600);
    let result = dir.run(&args, 0);
    assert_eq!(result["coverage"], "complete");
    assert_eq!(result["steps"][0]["rows"][0]["samples"][0]["value"], 512.);
    let expr = r#"{__name__="cgroup.cpu.usage","service.name"="spool","host.id"="42"}"#;
    let dotted = dir.run(
        &[
            "metrics",
            "query",
            "--expr",
            expr,
            "--to",
            "2400000",
            "--profile",
            "performance",
        ],
        0,
    );
    let row = &dotted["steps"][0]["rows"][0];
    assert_eq!(row["labels"]["host.id"], "42");
    assert_eq!(row["samples"][0]["value"], 7.);
}

#[test]
fn burn_rate_virtual_clock_matches_replay() {
    let dir = Temp::new("burn");
    let example = include_str!("../../../../examples/burn-rate-rule.toml");
    fs::write(dir.0.join("example.toml"), example).unwrap();
    dir.run(&["rule", "check", "--config", "example.toml"], 0);
    let config = example
        .replace("step_ms = 60000", "step_ms = 1000")
        .replace("width_ms = 300000", "width_ms = 1000")
        .replace("width_ms = 3600000", "width_ms = 2000")
        .replace("width_ms = 1800000", "width_ms = 2000")
        .replace("width_ms = 21600000", "width_ms = 3000")
        .replace("min_events = 100", "min_events = 1");
    fs::write(dir.0.join("c.toml"), &config).unwrap();
    let cfg = toml::from_str::<vela_server::VelaConfig>(&config).unwrap();
    let mut live = vela_cel::live(&cfg.compute, 0).unwrap();
    let mut transitions = vec![];
    let mut rows = String::new();
    for t in [100, 1100, 2100, 3100, 4100, 5100] {
        let row: vela_core::Row = serde_json::from_value(
            json!({"ts_ms":t,"level":"info","service":"api","msg":"","fields":{"failed":t<3000}}),
        )
        .unwrap();
        rows.push_str(&serde_json::to_string(&row).unwrap());
        rows.push('\n');
        live.push(
            vela_compute::Signal::Log,
            vela_compute::EvalContext {
                event_time: t,
                receive_time: t,
                evaluation_time: t,
            },
            &row,
            None,
            None,
        );
        transitions.extend(live.advance(t + 900).transitions);
    }
    assert_eq!(transitions.len(), 2);
    assert_eq!(transitions[0].priority, Some(2));
    assert_eq!(transitions[0].episode_key, transitions[1].episode_key);
    fs::create_dir(dir.0.join("stream")).unwrap();
    fs::write(dir.0.join("stream/active.jsonl"), rows).unwrap();
    let args = [
        "replay",
        "--config",
        "c.toml",
        "--rule",
        "availability",
        "--dir",
        "stream",
        "--since",
        "0",
        "--until",
        "6000",
    ];
    let out = dir.run(&args, 3);
    assert_eq!(out["transitions"], json!(transitions), "{out}");
    let mut rule = cfg.compute.rules[0].clone();
    rule.burn_rate.as_mut().unwrap().min_events = 0;
    let mut invalid = cfg.compute;
    invalid.rules[0] = rule;
    assert!(vela_cel::live(&invalid, 0).is_err());
}

#[test]
fn burn_plan_requires_both_windows_and_exact_population() {
    let dir = Temp::new("burn-plan");
    let mut spec = json!({
 "version":1,"evaluation_ms":3100,
 "fields":{"failed":{"attr":"attributes.failed","type":"bool"}},
 "reduce":{"bad":{"op":"count_if","expr":"failed"},"total":{"op":"count"}},
 "windows":{"short":{"width_ms":1000},"long":{"width_ms":2000}},
 "burn_rate":{"slo_target":990_000_000,"min_events":1,"pairs":[{"short_window":"short","long_window":"long","threshold_milli":2000,"priority":3}]}});
    let file = dir.0.join("p.json");
    fs::write(&file, spec.to_string()).unwrap();
    dir.run(&["plan", "check", "--file", "p.json"], 0);
    let physical = plan(spec.clone());
    let mut engine = Engine::new(&physical);
    let mut slots = physical.row();
    slots.0[0] = S::Bool(true);
    engine.push(3050, &mut slots);
    let out = engine.finish(vec![]);
    assert_eq!(out.results[0].burn_rate.as_ref().unwrap()["priority"], 3);
    let mut partial = Engine::new(&physical);
    partial.push(3050, &mut slots);
    let unknown = partial.finish(vec!["gap".into()]);
    assert_eq!(
        unknown.results[0].burn_rate.as_ref().unwrap()["unknown"],
        "unverified coverage"
    );
    spec["burn_rate"]["pairs"][0]["short_window"] = json!("long");
    fs::write(file, spec.to_string()).unwrap();
    dir.run(&["plan", "check", "--file", "p.json"], 2);
}

#[test]
fn plan_run_and_schema_data_dir_cover_traces_and_respect_signal_filter() {
    use vela_core::LocalSink as _;
    let dir = Temp::new("plan-traces-data-dir");
    let data = dir.0.join("data");
    let log_dir = data.join("logs/api");
    let trace_a = data.join("traces/checkout");
    let trace_b = data.join("traces/payment");
    fs::create_dir_all(&log_dir).unwrap();
    fs::create_dir_all(&trace_a).unwrap();
    fs::create_dir_all(&trace_b).unwrap();

    // Populate 3 log records under data/logs/api/.
    let mut log_store = vela_fs::LogFsStore::open(&log_dir, None).unwrap();
    let log_def = std::sync::Arc::new(vela_core::Definition::service("api"));
    for i in 0..3_u64 {
        let mut attrs = serde_json::Map::new();
        attrs.insert("log_only_attr".into(), json!("from_logs"));
        let rec = vela_core::LogRecord {
            time_unix_nano: Some((1_700_000_000_000 + i * 1000) * 1_000_000),
            received_unix_nano: (1_700_000_000_000 + i * 1000) * 1_000_000,
            severity_number: Some(9),
            body: Some(json!(format!("log-{i}"))),
            attributes: attrs,
            ..Default::default()
        };
        log_store.write(&rec, Some(&log_def)).unwrap();
    }
    log_store.flush().unwrap();
    drop(log_store);

    // Populate 3 trace spans under data/traces/checkout/ and 2 under data/traces/payment/.
    let write_spans = |stream: &std::path::Path, svc: &str, count: u64, status_code: i64| {
        let mut s = vela_fs::LogFsStore::open(stream, None).unwrap();
        let def = std::sync::Arc::new(vela_core::Definition::service(svc));
        for i in 0..count {
            let mut attrs = serde_json::Map::new();
            attrs.insert("http.response.status_code".into(), json!(status_code));
            attrs.insert("span_only_attr".into(), json!(svc));
            let rec = vela_core::LogRecord {
                time_unix_nano: Some((1_700_000_010_000 + i * 1000) * 1_000_000),
                received_unix_nano: (1_700_000_010_000 + i * 1000) * 1_000_000,
                severity_number: Some(17),
                body: Some(json!(format!("span-{svc}-{i}"))),
                event_name: Some("otel.span".into()),
                trace_id: Some(format!("{:032x}", i + 1)),
                span_id: Some(format!("{:016x}", i + 1)),
                attributes: attrs,
                ..Default::default()
            };
            s.write(&rec, Some(&def)).unwrap();
        }
        s.flush().unwrap();
    };
    write_spans(&trace_a, "checkout", 3, 503);
    write_spans(&trace_b, "payment", 2, 200);

    let count_plan = dir.0.join("count.json");
    fs::write(
        &count_plan,
        json!({"version": 1, "fields": {}, "reduce": {"n": {"op": "count"}}}).to_string(),
    )
    .unwrap();
    let status_503_plan = dir.0.join("status503.json");
    fs::write(
        &status_503_plan,
        json!({
            "version": 1,
            "fields": {"status": {"attr": "attributes.http.response.status_code", "type": "int", "missing": "exclude"}},
            "select": "status == 503",
            "reduce": {"n": {"op": "count"}}
        })
        .to_string(),
    )
    .unwrap();

    // 1. plan run --data-dir scans BOTH logs/ and traces/ (3 + 5 = 8).
    let all = dir.run(
        &["plan", "run", "--data-dir", "data", "--file", "count.json"],
        0,
    );
    assert_eq!(all["coverage"], "complete");
    assert_eq!(all["results"][0]["values"]["n"]["value"], 8);

    // 2. plan run --data-dir --signal traces scans only traces/ (5).
    let traces_only = dir.run(
        &[
            "plan",
            "run",
            "--data-dir",
            "data",
            "--signal",
            "traces",
            "--file",
            "count.json",
        ],
        0,
    );
    assert_eq!(traces_only["coverage"], "complete");
    assert_eq!(traces_only["results"][0]["values"]["n"]["value"], 5);

    // 3. plan run --data-dir --signal logs scans only logs/ (3).
    let logs_only = dir.run(
        &[
            "plan",
            "run",
            "--data-dir",
            "data",
            "--signal",
            "logs",
            "--file",
            "count.json",
        ],
        0,
    );
    assert_eq!(logs_only["coverage"], "complete");
    assert_eq!(logs_only["results"][0]["values"]["n"]["value"], 3);

    // 4. Attribute filter plan over traces/ matches exact count (3).
    let attr_match = dir.run(
        &[
            "plan",
            "run",
            "--data-dir",
            "data",
            "--signal",
            "traces",
            "--file",
            "status503.json",
        ],
        0,
    );
    assert_eq!(attr_match["coverage"], "complete");
    assert_eq!(attr_match["results"][0]["values"]["n"]["value"], 3);

    // 5. schema --data-dir covers both logs/ and traces/ fields.
    let schema_all = dir.run(&["schema", "--data-dir", "data"], 0);
    assert_eq!(schema_all["coverage"], "complete");
    assert_eq!(schema_all["records"], 8);
    assert!(
        schema_all["paths"]
            .get("attributes.log_only_attr")
            .is_some()
    );
    assert!(
        schema_all["paths"]
            .get("attributes.span_only_attr")
            .is_some()
    );

    // 6. schema --data-dir --signal traces covers only traces/ fields.
    let schema_traces = dir.run(&["schema", "--data-dir", "data", "--signal", "traces"], 0);
    assert_eq!(schema_traces["coverage"], "complete");
    assert_eq!(schema_traces["records"], 5);
    assert!(
        schema_traces["paths"]
            .get("attributes.span_only_attr")
            .is_some()
    );
    assert!(
        schema_traces["paths"]
            .get("attributes.log_only_attr")
            .is_none()
    );
}
