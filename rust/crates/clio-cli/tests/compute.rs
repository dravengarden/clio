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

use clio_compute::{ComputeConfig, EvalContext, Live, Signal, Transition};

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
    let mut live = clio_cel::live(&cfg, 0).unwrap();
    assert!(sample(&mut live, 0, 6).is_empty());
    let fire = sample(&mut live, 1000, 7);
    assert_eq!(fire.len(), 1);
    assert!(fire[0].firing && fire[0].deliver);
    assert!(sample(&mut live, 2000, 4).is_empty());
    assert!(sample(&mut live, 3000, 1).is_empty());
    let bytes = live.checkpoint().unwrap();
    let mut live = clio_cel::live(&cfg, 5000).unwrap();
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
    let mut live = clio_cel::live(&cfg, 0).unwrap();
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
    assert!(clio_cel::live(&cfg, 0).is_err());
    cfg.max_memory_bytes = 32 << 20;
    cfg.rules[0].memory_bytes = 100;
    assert!(clio_cel::live(&cfg, 0).is_err());
}
#[test]
fn rule_check_and_recompute_match_virtual_clock() {
    let dir = Temp::new("parity");
    let path = dir.0.join("logs/example");
    fs::create_dir_all(&path).unwrap();
    let mut store = LogFsStore::open(&path, None).unwrap();
    let cfg = rules();
    let mut live = clio_cel::live(&cfg, 0).unwrap();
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
    let mut live = clio_cel::live(&cfg, 0).unwrap();
    let mut out = live.advance(60000).intervals;
    let mut interval = out
        .drain(..)
        .find(|m| m.rule == "volume" && m.end_ms == 60000)
        .unwrap();
    assert!(interval.complete);
    let dir = Temp::new("materialized");
    fs::create_dir(dir.0.join("metrics")).unwrap();
    for _ in 0..2 {
        clio_fs::publish_rule(&dir.0, &cfg.rules[0], &interval, 60000, None).unwrap();
    }
    interval.complete = false;
    interval.points.clear();
    clio_fs::publish_rule(&dir.0, &cfg.rules[0], &interval, 60000, None).unwrap();
    let emitter = fs::read_dir(dir.0.join("metrics"))
        .unwrap()
        .next()
        .unwrap()
        .unwrap()
        .path();
    let file: clio_fs::IntervalFile =
        serde_json::from_slice(&fs::read(emitter.join("00000000000000000005.json")).unwrap())
            .unwrap();
    assert_eq!(file.status, clio_fs::IntervalStatus::Stale);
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
    let manager = clio_server::StreamManager::open(&cfg, None).unwrap();
    let now = clio_fs::now_epoch_ms();
    for keep in [true, false] {
        let decoded=clio_otlp::decode_traces_json(&json!({"resourceSpans":[{"scopeSpans":[{"spans":[{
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
    let mut cfg: clio_server::ClioConfig = toml::from_str("machine='example'").unwrap();
    cfg.storage.data_dir.clone_from(&dir.0);
    cfg.compute = rules();
    cfg.compute.max_memory_bytes = 65536;
    let manager = clio_server::StreamManager::open(&cfg, None).unwrap();
    let now = clio_fs::now_epoch_ms();
    let end = now - now % 60000;
    let mut data = vec![];
    for n in [1, 2] {
        let point =
            json!({"timeUnixNano":((end-10+n)*1_000_000).to_string(),"asInt":n.to_string()});
        data.push(json!({"name":"g","gauge":{"dataPoints":[point]}}));
        data.push(json!({"name":"d","sum":{"aggregationTemporality":1,"dataPoints":[point]}}));
    }
    let points = clio_otlp::decode_metrics_json(
        &json!({"resourceMetrics":[{"scopeMetrics":[{"metrics":data}]}]}).to_string(),
        now * 1_000_000,
    )
    .unwrap();
    assert_eq!(manager.ingest_metrics(points.points).accepted, 4);
    let mut observed = vec![];
    assert!(
        clio_fs::metric_minute(&dir.0, end, |row, name, kind| {
            observed.push((name, kind, row.fields["metric.value"].clone()));
        })
        .unwrap()
    );
    assert_eq!(observed.len(), 2);
    assert!(observed.contains(&("g".into(), clio_compute::Temporality::Gauge, json!(2))));
    assert!(observed.contains(&("d".into(), clio_compute::Temporality::Delta, json!(3))));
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
        clio_compute::Window {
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
    let mut live = clio_cel::live(&cfg, 0).unwrap();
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
