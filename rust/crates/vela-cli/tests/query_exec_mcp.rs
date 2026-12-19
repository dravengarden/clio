use serde_json::{Value, json};
use std::{
    fs,
    io::Write,
    path::PathBuf,
    process::{Command, Stdio},
};
use vela_core::{Row, Severity};
use vela_fs::{LogFsStore, now_epoch_ms};
const TRACE: &str = "0123456789abcdef0123456789abcdef";

struct Data(PathBuf);
impl Drop for Data {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}
impl Data {
    fn new(name: &str) -> Self {
        let root =
            std::env::temp_dir().join(format!("vela-protocol-{}-{name}", std::process::id()));
        fs::create_dir(&root).unwrap();
        let now = now_epoch_ms();
        for stream in ["logs/api", "traces/api"] {
            let mut w = LogFsStore::open(root.join(stream), None).unwrap();
            for (i, release) in [(1, "v1"), (2, "v2")] {
                let mut row = Row {
                    ts_ms: now - i * 1000,
                    id: None,
                    level: Severity::Info,
                    service: "api".into(),
                    code: None,
                    trace_id: Some(TRACE.into()),
                    msg: "GET /".into(),
                    vela_service_id: None,
                    fields: [
                        ("service.version".into(), json!(release)),
                        ("password".into(), json!("never-echo")),
                    ]
                    .into(),
                };
                if stream.starts_with("traces") {
                    row.fields
                        .insert("span_id".into(), json!(format!("{i:016x}")));
                    row.fields.insert(
                        "otel.span".into(),
                        json!({"duration_ms":1200+i,"status":"ok"}),
                    );
                }
                w.write_legacy_row(&row).unwrap();
            }
        }
        fs::write(
            root.join("jobs.toml"),
            "[[job]]\nid='sync'\nservice='api'\nexpected_interval_ms=10000\nmax_stale_ms=20000",
        )
        .unwrap();
        Self(root)
    }
    fn run(&self, args: &[&str], input: &str, code: i32) -> String {
        let mut child = Command::new(env!("CARGO_BIN_EXE_vela"))
            .current_dir(&self.0)
            .env("XDG_CONFIG_HOME", &self.0)
            .args(args)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        child
            .stdin
            .take()
            .unwrap()
            .write_all(input.as_bytes())
            .unwrap();
        let out = child.wait_with_output().unwrap();
        assert_eq!(out.status.code(), Some(code), "{args:?} {out:?}");
        String::from_utf8(out.stdout).unwrap()
    }
    fn query(&self, args: &[&str]) -> Value {
        let mut args = args.to_vec();
        args.extend(["--data-dir", ".", "--json"]);
        serde_json::from_str(&self.run(&args, "", 0)).unwrap()
    }
}

#[test]
fn exec_hello_policy_and_offline_roundtrip() {
    let d = Data::new("exec");
    fs::write(
        d.0.join("policy.toml"),
        "node='node-a'\ndata_dir='.'\nallowed_ops=['status','logs']\nmax_rows=1\nmax_bytes=2048",
    )
    .unwrap();
    let hello: Value =
        serde_json::from_str(&d.run(&["exec", "--hello", "--policy", "policy.toml"], "", 0))
            .unwrap();
    assert_eq!(hello["node"], "node-a");
    assert_eq!(hello["ops"], json!(["status", "logs"]));
    // Only features the allowed operations can use; never retired ones.
    assert_eq!(hello["features"], json!(["sum_exact_v1"]));
    assert_eq!(
        hello["store_node_id"],
        vela_fs::node_id::resolve(&d.0).unwrap()
    );
    let full: Value = serde_json::from_str(&d.run(&["exec", "--hello"], "", 0)).unwrap();
    for feature in [
        "plan_v1",
        "records_cursor_v1",
        "trace_cursor_v1",
        "sum_exact_v1",
    ] {
        assert!(
            full["features"]
                .as_array()
                .unwrap()
                .iter()
                .any(|f| f == feature),
            "{full}"
        );
    }
    for retired in ["assertions", "compare"] {
        assert!(!full["ops"].as_array().unwrap().iter().any(|f| f == retired));
    }
    let now = now_epoch_ms();
    let query = |op: &str| {
        json!({"v":1,"operation":{"op":op},"range":{"from_ms":now-60000,"to_ms":now}}).to_string()
    };
    let args = [
        "exec",
        "--policy",
        "policy.toml",
        "--data-dir",
        "missing",
        "--node",
        "other",
    ];
    let status: Value = serde_json::from_str(&d.run(&args, &query("status"), 0)).unwrap();
    assert_eq!(status["data"]["services"][0]["node"], "node-a");
    assert_eq!(status["data"]["services"][0]["state"], "healthy");
    assert_eq!(status["telemetry_untrusted"], true);
    let logs = d.run(&args, &query("logs"), 3);
    assert!(logs.len() <= 2048 && !logs.contains("never-echo"));
    let logs: Value = serde_json::from_str(&logs).unwrap();
    assert_eq!(logs["truncated"], true);
    assert_eq!(logs["data"]["rows"].as_array().unwrap().len(), 1);
    assert!(d.run(&args, &query("metrics"), 1).is_empty());
    assert!(d.run(&args, &" ".repeat(65537), 1).is_empty());
    let unavailable = d.run(&["exec", "--data-dir", "missing"], &query("status"), 3);
    assert_eq!(
        serde_json::from_str::<Value>(&unavailable).unwrap()["coverage"],
        "unavailable"
    );
}

#[test]
fn status_targets_slow_and_release_comparison() {
    let d = Data::new("offline");
    let unknown = d.query(&["status", "--service", "silent"]);
    assert_eq!(unknown["data"]["services"][0]["state"], "unknown");
    assert!(
        d.run(&["status", "--service", "api", "--data-dir", "."], "", 0)
            .contains("healthy")
    );
    assert_eq!(
        d.query(&["status", "--jobs", "jobs.toml"])["data"]["services"][0]["state"],
        "unknown"
    );
    let cfg = "[targets.a]\nvia=['local']\ndata_dir='.'\n[targets.b]\nvia=['local']\ndata_dir='.'\n[groups]\nall=['a','b']";
    fs::create_dir(d.0.join("vela")).unwrap();
    fs::write(d.0.join("vela/targets.toml"), cfg).unwrap();
    for flags in [
        vec!["--at", "a,b"],
        vec!["--target", "@all"],
        vec!["--target", "a", "--at", "b"],
    ] {
        let mut args = vec!["status", "--encoding", "rows"];
        args.extend(flags);
        let val = d.query(&args);
        assert_eq!(val["data"]["rows"][1][0], "b");
        assert_eq!(val["data"]["rows"][0][2], "healthy");
    }
    let named = d.run(
        &["status", "--target", "a", "--data-dir", "missing", "--json"],
        "",
        0,
    );
    assert_eq!(
        serde_json::from_str::<Value>(&named).unwrap()["data"]["services"][0]["node"],
        "a"
    );
    assert_eq!(
        d.query(&["slow", "top"])["data"]["spans"][0]["duration_ms"],
        1202
    );
    assert_eq!(
        d.query(&["slow", "show", TRACE])["data"]["slowest_spans"][0]["duration_ms"],
        1202
    );
    let mut args = vec![
        "compare",
        "--service",
        "api",
        "--release",
        "v2",
        "--against",
        "v1",
    ];
    let insufficient = d.query(&args);
    assert_eq!(insufficient["data"]["comparable"], false);
    assert!(insufficient["data"]["incomparable_reasons"][0].is_string());
    args.extend(["--min-samples", "1"]);
    assert_eq!(d.query(&args)["data"]["comparable"], true);
    vela_query::targets::TargetsConfig::parse_toml(include_str!(
        "../../../../examples/targets.toml"
    ))
    .unwrap();
    vela_query::exec::ExecPolicy::parse_toml(include_str!("../../../../examples/exec-policy.toml"))
        .unwrap();
}

#[test]
fn mcp_stdio_read_only_bounded_session() {
    let d = Data::new("mcp");
    let mut lines = vec![
        json!({"jsonrpc":"2.0","id":0,"method":"initialize"}),
        json!({"jsonrpc":"2.0","method":"notifications/initialized"}),
        json!({"jsonrpc":"2.0","id":1,"method":"tools/list"}),
    ];
    for (name, args) in [
        ("vela_describe", json!({})),
        ("vela_describe", json!({"topic":"logs"})),
        ("vela_status", json!({"service":"silent"})),
        ("vela_query", json!({"op":"logs"})),
        (
            "vela_query",
            json!({"op":"logs","encoding":"rows","limit":1}),
        ),
        ("vela_evidence", json!({"trace_id":TRACE})),
        ("vela_job", json!({"id":"sync"})),
        ("vela_query", json!({"op":"trace"})),
        (
            "vela_query",
            json!({"op":"logs","target":"unix:///tmp/example"}),
        ),
    ] {
        lines.push(json!({"jsonrpc":"2.0","id":lines.len()-1,"method":"tools/call","params":{"name":name,"arguments":args}}));
    }
    let input = lines
        .iter()
        .map(Value::to_string)
        .collect::<Vec<_>>()
        .join("\n");
    let out = d.run(
        &[
            "mcp",
            "--stdio",
            "--data-dir",
            ".",
            "--jobs",
            "jobs.toml",
            "--max-bytes",
            "4096",
        ],
        &input,
        0,
    );
    assert!(!out.contains("never-echo") && !out.contains("structuredContent"));
    let values: Vec<Value> = out
        .lines()
        .map(|s| serde_json::from_str(s).unwrap())
        .collect();
    assert_eq!(values.len(), 11);
    assert!(values[0]["result"]["protocolVersion"].is_string());
    assert_eq!(
        values[1]["result"]["tools"]
            .as_array()
            .unwrap()
            .iter()
            .map(|v| v["name"].as_str().unwrap())
            .collect::<Vec<_>>(),
        [
            "vela_describe",
            "vela_status",
            "vela_query",
            "vela_evidence",
            "vela_job"
        ]
    );
    let text = |i: usize| values[i]["result"]["content"][0]["text"].as_str().unwrap();
    assert!(text(2).len() <= 1024 && text(3).len() <= 1536);
    let result = |i| serde_json::from_str::<Value>(text(i)).unwrap();
    for i in 4..=8 {
        assert!(text(i).len() <= 4096);
        assert_eq!(result(i)["telemetry_untrusted"], true, "{}", text(i));
    }
    assert_eq!(result(4)["data"]["services"][0]["state"], "unknown");
    assert_eq!(
        result(5)["data"]["rows"][0]["fields"]["password"],
        "[redacted]"
    );
    assert!(result(6)["data"]["cols"].is_array());
    assert_eq!(result(6)["truncated"], true);
    assert_eq!(result(8)["data"]["state"], "unknown");
    assert!(text(9).contains("TraceArgs"));
    assert_eq!(values[10]["result"]["isError"], true);
}

#[test]
fn raw_job_probe_and_release_populations() {
    use std::sync::Arc;
    use vela_core::{
        ExplicitHistogram,
        raw::{Kind, Sample, SampleValue, Series, Temporality},
    };
    use vela_fs::raw::{Budget, Limits, Writer};
    let d = Data::new("raw");
    let now = now_epoch_ms();
    let mut w = Writer::open(&d.0, vela_fs::EvidenceAccess::Private, Limits::default(), 1).unwrap();
    let sample = |name: &str, key: &str, label: &str, at: u64, value: SampleValue| {
        let hist = matches!(value, SampleValue::Explicit(_));
        Sample {
            series: Arc::new(Series {
                service: "api".into(),
                resource: Arc::default(),
                resource_schema: "".into(),
                scope: if hist { "vela.span_red" } else { "vela.pull" }.into(),
                scope_version: "1".into(),
                scope_schema: String::new(),
                scope_labels: std::collections::BTreeMap::new(),
                name: name.into(),
                unit: if hist { "s" } else { "1" }.into(),
                labels: [
                    (key.into(), json!(label)),
                    ("span_name".into(), json!("GET")),
                    ("kind".into(), json!("server")),
                    ("status".into(), json!("ok")),
                ]
                .into(),
                kind: if hist {
                    Kind::Explicit(Temporality::Cumulative)
                } else {
                    Kind::Gauge
                },
            }),
            start_ns: 1,
            event_ns: at * 1_000_000,
            received_ns: at * 1_000_000,
            explicit_time: true,
            flags: 0,
            value,
        }
    };
    let mut rows = vec![];
    for (time, count) in [(now - 5000, 100), (now - 2000, 125)] {
        for v in ["v1", "v2"] {
            rows.push(sample(
                "vela_span_duration_seconds",
                "service.version",
                v,
                time,
                SampleValue::Explicit(Box::new(ExplicitHistogram {
                    count,
                    sum: None,
                    min: None,
                    max: None,
                    bounds: vec![0.1, 1.],
                    bucket_counts: vec![count, 0, 0],
                })),
            ));
        }
    }
    rows.push(sample(
        "last_success_timestamp",
        "job.id",
        "sync",
        now - 1500,
        SampleValue::Int(i64::try_from((now - 60000) / 1000).unwrap()),
    ));
    rows.push(sample(
        "vela_probe_success",
        "probe.id",
        "ready",
        now - 1000,
        SampleValue::Int(0),
    ));
    let budget = Budget {
        now_ns: now * 1_000_000,
        cutoff_ns: 1,
        peak: 64 << 20,
        cap: 64 << 20,
        max_services: 64,
    };
    w.append(rows.into_iter().map(Ok), vec![], budget).unwrap();
    let release = d.query(&[
        "compare",
        "--service",
        "api",
        "--release",
        "v2",
        "--against",
        "v1",
    ]);
    assert_eq!(release["data"]["samples"], json!([25, 25]), "{release}");
    assert_eq!(release["data"]["comparable"], true);
    let status = d.query(&["status", "--jobs", "jobs.toml"]);
    let service = &status["data"]["services"][0];
    assert_eq!(service["state"], "unhealthy", "{status}");
    assert!(service["reasons"].to_string().contains("job_stale"));
    let job = || {
        let out=d.run(&["mcp","--jobs","jobs.toml","--data-dir","."],&json!({"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"vela_job","arguments":{"id":"sync"}}}).to_string(),0);
        let rpc: Value = serde_json::from_str(&out).unwrap();
        serde_json::from_str::<Value>(rpc["result"]["content"][0]["text"].as_str().unwrap())
            .unwrap()
    };
    assert_eq!(job()["data"]["state"], "degraded");
    let failed = [
        sample(
            "failures_total",
            "job.id",
            "sync",
            now - 500,
            SampleValue::Int(0),
        ),
        sample(
            "failures_total",
            "job.id",
            "sync",
            now - 250,
            SampleValue::Int(1),
        ),
    ];
    w.append(
        failed.into_iter().map(Ok),
        vec![],
        Budget {
            now_ns: now * 1_000_000,
            cutoff_ns: 1,
            peak: 64 << 20,
            cap: 64 << 20,
            max_services: 64,
        },
    )
    .unwrap();
    assert_eq!(job()["data"]["state"], "unhealthy");
}

#[cfg(unix)]
#[test]
fn federation_retains_local_answer_on_timeout() {
    use std::os::unix::net::UnixListener;
    let d = Data::new("timeout");
    let socket = d.0.join("slow.sock");
    let _listener = UnixListener::bind(&socket).unwrap();
    let ctx = vela_query::QueryContext {
        data_dir: Some(d.0.clone()),
        targets: Some(
            vela_query::targets::TargetsConfig::parse_toml(&format!(
                "[targets.slow]\nvia=['unix://{}']",
                socket.display()
            ))
            .unwrap(),
        ),
        ..Default::default()
    };
    let now = now_epoch_ms();
    let q=serde_json::from_value(json!({"v":1,"operation":{"op":"status"},"range":{"from_ms":now-60000,"to_ms":now},"targets":{"mode":"ids","ids":["local","slow"]},"budget":{"deadline_ms":100}})).unwrap();
    let result = vela_query::execute(&q, &ctx).unwrap();
    assert_eq!(result.coverage, vela_core::Coverage::Partial);
    assert_eq!(result.scope.missing, ["slow"]);
    assert_eq!(result.next.unwrap().pending, ["slow"]);
    assert_eq!(result.data["services"][0]["state"], "healthy");
}

#[test]
fn records_preserve_stdout_and_private_state() {
    let data = Data::new("records");
    let before = fs::read_dir(&data.0).unwrap().count();
    let output = Command::new(env!("CARGO_BIN_EXE_vela"))
        .current_dir(&data.0)
        .args([
            "records",
            "--data-dir",
            ".",
            "--select",
            "origin,trace_id",
            "--json",
        ])
        .output()
        .unwrap();
    assert!(output.status.success(), "{output:?}");
    let result: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(result["data"]["records"].as_array().unwrap().len(), 4);
    assert!(output.stderr.is_empty(), "{output:?}");
    // Readers never write, not even the store identity.
    assert_eq!(fs::read_dir(&data.0).unwrap().count(), before);
    data.run(&["records", "--data-dir", ".", "--meta-report"], "", 2);
}

#[test]
fn retired_commands_fields_and_policies_are_refused() {
    let d = Data::new("retired");
    for args in [
        &["assert", "put", "--data-dir", "."][..],
        &["artifact", "put", "file", "--data-dir", "."],
        &["snapshot", "capture", "--data-dir", "."],
        &["pin", "list", "--data-dir", "."],
        &["ingest", "--stream", "logs/x"],
        &["serve", "--meta-state-dir", "."],
        &["pull", "--meta"],
        &["mcp", "--stdio", "--tenant-id", "b"],
        &["mcp", "--stdio", "--allow-artifact-evidence"],
    ] {
        d.run(args, "", 2);
    }
    let now = now_epoch_ms();
    for extra in [
        json!({"tenant_id":"other"}),
        json!({"capture_snapshot":true}),
        json!({"snapshot":{}}),
    ] {
        let mut q =
            json!({"v":1,"range":{"from_ms":now-1000,"to_ms":now},"operation":{"op":"status"}});
        q.as_object_mut()
            .unwrap()
            .extend(extra.as_object().unwrap().clone());
        assert!(
            d.run(&["exec", "--data-dir", "."], &q.to_string(), 1)
                .is_empty()
        );
    }
    for op in [
        json!({"op":"assertions","mode":"latest"}),
        json!({"op":"compare","baseline":{},"candidate":{}}),
    ] {
        let q = json!({"v":1,"range":{"from_ms":now-1000,"to_ms":now},"operation":op});
        assert!(
            d.run(&["exec", "--data-dir", "."], &q.to_string(), 1)
                .is_empty()
        );
    }
    fs::write(d.0.join("policy.toml"), "tenant_id='other'\ndata_dir='.'").unwrap();
    let q = json!({"v":1,"range":{"from_ms":now-1000,"to_ms":now},"operation":{"op":"status"}});
    assert!(
        d.run(&["exec", "--policy", "policy.toml"], &q.to_string(), 1)
            .is_empty()
    );
}

#[test]
fn final_rpc_preview_budget() {
    let d = Data::new("preview");
    let input=json!({"jsonrpc":"2.0","id":"quoted\"","method":"tools/call","params":{"name":"vela_evidence","arguments":{"artifact_id":"x".repeat(4096),"max_bytes":512}}}).to_string();
    let out = d.run(
        &["mcp", "--stdio", "--data-dir", ".", "--max-bytes", "512"],
        &input,
        0,
    );
    assert!(out.len() <= 512, "{out}");
    let rpc: Value = serde_json::from_str(&out).unwrap();
    assert_eq!(rpc["id"], "quoted\"");
    assert_eq!(rpc["result"]["isError"], true);
}

#[cfg(unix)]
#[test]
fn serve_query_socket_roundtrip_and_policy_enforcement() {
    use std::os::unix::fs::PermissionsExt;
    use std::time::{Duration, Instant};
    use vela_core::protocol::{
        OperationV1, OutputEncoding, QueryBudget, QueryDepth, QueryV1, TargetSelector, TimeRange,
    };
    use vela_query::exec::UnixExecClient;

    let d = Data::new("serve-qsock");
    fs::set_permissions(&d.0, fs::Permissions::from_mode(0o700)).unwrap();
    let run_dir = d.0.join("run");
    fs::create_dir(&run_dir).unwrap();
    fs::set_permissions(&run_dir, fs::Permissions::from_mode(0o700)).unwrap();
    let qsock = run_dir.join("query.sock");
    let policy_path = d.0.join("query-policy.toml");
    fs::write(
        &policy_path,
        format!(
            "version = 1\nnode = \"cli-node\"\ndata_dir = \"{}\"\nallowed_ops = [\"status\", \"plan\", \"trace\"]\nmax_rows = 200\nmax_groups = 1024\n",
            d.0.display()
        ),
    )
    .unwrap();
    let cfg_path = d.0.join("vela.toml");
    fs::write(
        &cfg_path,
        format!(
            "machine = \"cli-node\"\n[server]\nhttp_listen = \"127.0.0.1:0\"\nquery_socket = \"{}\"\nquery_policy = \"{}\"\nquery_max_concurrent = 4\n[storage]\ndata_dir = \"{}\"\n[signals.traces]\nmode = \"full\"\n",
            qsock.display(),
            policy_path.display(),
            d.0.display()
        ),
    )
    .unwrap();

    // `vela config check` validates query_socket + query_policy cleanly.
    let check_out = Command::new(env!("CARGO_BIN_EXE_vela"))
        .args(["config", "check", "--file"])
        .arg(&cfg_path)
        .output()
        .unwrap();
    assert!(
        check_out.status.success(),
        "config check failed: {check_out:?}"
    );

    let mut child = Command::new(env!("CARGO_BIN_EXE_vela"))
        .args(["serve", "--config"])
        .arg(&cfg_path)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();

    // Wait for query_socket to accept connections.
    let start = Instant::now();
    let mut client = loop {
        if let Some(status) = child.try_wait().unwrap() {
            let out = child.wait_with_output().unwrap();
            panic!("vela serve exited early ({status}): {out:?}");
        }
        if let Ok(c) = UnixExecClient::connect(&qsock, Duration::from_secs(2)) {
            break c;
        }
        assert!(
            start.elapsed() < Duration::from_secs(10),
            "timed out waiting for query_socket {}",
            qsock.display()
        );
        std::thread::sleep(Duration::from_millis(25));
    };

    assert_eq!(client.hello()["node"], "cli-node");
    let now = now_epoch_ms();
    let range = TimeRange {
        from_ms: now.saturating_sub(60_000),
        to_ms: now + 10_000,
    };

    // Execute Plan + Trace + Status over the same persistent connection.
    let plan_res = client
        .execute(
            &QueryV1 {
                v: 1,
                operation: OperationV1::Plan {
                    plan: json!({"version":1,"reduce":{"n":{"op":"count"}}}),
                    signal: Some("logs".into()),
                    service: Some("api".into()),
                    min_level: None,
                    contains: None,
                },
                targets: TargetSelector::Local,
                range,
                depth: QueryDepth::Summary,
                budget: QueryBudget::default(),
                encoding: OutputEncoding::Objects,
            },
            Duration::from_secs(5),
        )
        .unwrap();
    assert_eq!(plan_res.coverage, vela_core::Coverage::Complete);
    assert_eq!(plan_res.data["results"][0]["values"]["n"]["value"], 2);

    let trace_res = client
        .execute(
            &QueryV1 {
                v: 1,
                operation: OperationV1::Trace {
                    trace_id: TRACE.into(),
                    cursor: None,
                },
                targets: TargetSelector::Local,
                range,
                depth: QueryDepth::Summary,
                budget: QueryBudget::default(),
                encoding: OutputEncoding::Objects,
            },
            Duration::from_secs(5),
        )
        .unwrap();
    assert_eq!(trace_res.coverage, vela_core::Coverage::Complete);
    assert_eq!(trace_res.data["spans"].as_array().unwrap().len(), 2);

    // Operation excluded by query_policy fails cleanly.
    let denied = client
        .execute(
            &QueryV1 {
                v: 1,
                operation: OperationV1::Logs {
                    service: None,
                    level: None,
                    contains: None,
                    filter: None,
                },
                targets: TargetSelector::Local,
                range,
                depth: QueryDepth::Summary,
                budget: QueryBudget::default(),
                encoding: OutputEncoding::Objects,
            },
            Duration::from_secs(5),
        )
        .unwrap_err();
    assert_eq!(denied.to_string(), "unsupported_operation");

    drop(client);

    // Clean SIGTERM shutdown removes query_socket and exits 0.
    unsafe {
        libc::kill(child.id() as libc::pid_t, libc::SIGTERM);
    }
    let out = child.wait_with_output().unwrap();
    assert!(
        out.status.success(),
        "vela serve failed to shut down cleanly: {out:?}"
    );
    assert!(
        !qsock.exists(),
        "query_socket should be unlinked on shutdown"
    );
}
