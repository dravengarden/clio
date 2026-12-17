//! Every command that reads stored data accepts the compute limits.
use serde_json::{Value, json};
use std::path::PathBuf;
use std::process::Command;
use std::sync::Arc;
use vela_core::{Definition, LocalSink, LogRecord};
use vela_fs::{LogFsStore, now_epoch_ms};

struct Temp(PathBuf);
impl Drop for Temp {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn store(root: &Temp) {
    let now = now_epoch_ms();
    for stream in ["logs/api", "traces/api"] {
        let mut store = LogFsStore::open(root.0.join(stream), None).unwrap();
        let def = Arc::new(Definition::service("api"));
        for i in 0..3000_u64 {
            let mut record = LogRecord {
                time_unix_nano: Some((now - 60_000 + i * 10) * 1_000_000),
                received_unix_nano: now * 1_000_000,
                severity_number: Some(if i % 100 == 0 { 17 } else { 9 }),
                body: Some(format!("request {i}").into()),
                trace_id: Some(format!("{:032x}", i / 3 + 1)),
                span_id: Some(format!("{:016x}", i + 1)),
                ..LogRecord::default()
            };
            if i % 100 == 0 {
                record
                    .attributes
                    .insert("exception.type".into(), "Timeout".into());
                record
                    .attributes
                    .insert("exception.message".into(), "slow".into());
            }
            if stream.starts_with("traces") {
                record.attributes.insert(
                    "otel.span".into(),
                    json!({"name": "GET", "kind": 2, "start_unix_nano": ((now - 60_000) * 1_000_000).to_string(), "duration_ms": i}),
                );
            }
            store.write(&record, Some(&def)).unwrap();
            if i % 800 == 799 {
                store.flush().unwrap();
                store.rotate_now(now).unwrap();
            }
        }
        store.flush().unwrap();
    }
}

fn vela(args: &[&str]) -> (i32, String, String) {
    let out = Command::new(env!("CARGO_BIN_EXE_vela"))
        .args(args)
        .output()
        .unwrap();
    (
        out.status.code().unwrap(),
        String::from_utf8(out.stdout).unwrap(),
        String::from_utf8(out.stderr).unwrap(),
    )
}

/// The answer without the times of this run.
fn answer(text: &str) -> Value {
    fn clean(value: &mut Value) {
        match value {
            Value::Object(map) => {
                map.retain(|key, _| {
                    !matches!(
                        key.as_str(),
                        "as_of_ms"
                            | "latency_ms"
                            | "freshness_ms"
                            | "elapsed_ms"
                            | "limits"
                            | "throttled_ms"
                            | "actual_retention_seconds"
                            | "query_hash"
                            | "cursor"
                            | "from_ms"
                            | "to_ms"
                            | "range"
                    )
                });
                map.values_mut().for_each(clean);
            }
            Value::Array(values) => values.iter_mut().for_each(clean),
            _ => {}
        }
    }
    let mut value = serde_json::from_str(text).unwrap_or_else(|e| panic!("{e}: {text}"));
    clean(&mut value);
    value
}

#[test]
fn every_command_takes_limits_and_says_when_time_is_up() {
    let root = Temp(std::env::temp_dir().join(format!("vela-cli-limits-{}", std::process::id())));
    let _ = std::fs::remove_dir_all(&root.0);
    store(&root);
    let data = root.0.to_str().unwrap();
    let logs = root.0.join("logs/api");
    let logs = logs.to_str().unwrap();
    let trace = format!("{:032x}", 34);
    let in_data = |args: &[&str]| -> Vec<String> {
        args.iter()
            .copied()
            .chain(["--data-dir", data])
            .map(str::to_owned)
            .collect()
    };
    let in_stream = |args: &[&str]| -> Vec<String> {
        args.iter()
            .copied()
            .chain(["--dir", logs])
            .map(str::to_owned)
            .collect()
    };
    let commands = [
        in_data(&["query", "--limit", "50"]),
        in_data(&["trace", &trace]),
        in_data(&["errors", "top"]),
        in_data(&["status"]),
        in_data(&["slow", "top"]),
        in_data(&["records"]),
        in_data(&[
            "compare",
            "--service",
            "api",
            "--release",
            "a",
            "--against",
            "b",
        ]),
        in_data(&["schema"]),
        in_stream(&["query", "--limit", "50"]),
        in_stream(&["agg", "--group-by", "level"]),
        in_stream(&["stats"]),
        in_stream(&["tail", "--lines", "20"]),
    ];
    for command in &commands {
        let run = |limits: &[&str]| {
            let args: Vec<&str> = command
                .iter()
                .map(String::as_str)
                .chain(limits.iter().copied())
                .chain(["--json"])
                .collect();
            vela(&args)
        };
        let one = run(&["--max-threads", "1"]);
        let four = run(&["--max-threads", "4"]);
        assert_eq!(one.0, four.0, "{command:?}: {}", one.2);
        assert_eq!(answer(&one.1), answer(&four.1), "{command:?}");

        let (code, out, err) = run(&["--max-wall-ms", "0"]);
        assert_eq!(code, 3, "{command:?}: {out} {err}");
        assert!(
            format!("{out}{err}").contains("compute_budget_exceeded"),
            "{command:?}: {out} {err}"
        );
        if let Some(coverage) = serde_json::from_str::<Value>(&out).unwrap().get("coverage") {
            assert_eq!(coverage, "partial", "{command:?}");
        }
    }
}

#[test]
fn capabilities_show_the_limits_of_a_server() {
    let root =
        Temp(std::env::temp_dir().join(format!("vela-cli-capabilities-{}", std::process::id())));
    let _ = std::fs::remove_dir_all(&root.0);
    std::fs::create_dir_all(&root.0).unwrap();
    let (code, out, _) = vela(&["capabilities"]);
    assert_eq!(code, 0);
    let server = &serde_json::from_str::<Value>(&out).unwrap()["server"];
    assert_eq!(server["source"], "config");
    assert_eq!(server["limits"]["max_connections"]["limit"], 128);
    assert_eq!(server["limits"]["max_threads"]["limit"], Value::Null);
    assert_eq!(
        server["limits"]["background_bytes_per_sec"]["limit"],
        32 << 20
    );

    let free = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let address = free.local_addr().unwrap();
    drop(free);
    let file = root.0.join("vela.toml");
    std::fs::write(
        &file,
        format!(
            "machine = 'node'\n[server]\nhttp_listen = '{address}'\n[storage]\ndata_dir = '{}'\n[limits]\nmax_threads = 2\nmax_memory_bytes = '1 GiB'\n",
            root.0.join("data").display()
        ),
    )
    .unwrap();
    let ask = || {
        let (code, out, err) = vela(&["capabilities", "--config", file.to_str().unwrap()]);
        assert_eq!(code, 0, "{out} {err}");
        serde_json::from_str::<Value>(&out).unwrap()["server"].clone()
    };
    let stopped = ask();
    assert_eq!(stopped["source"], "config");
    assert_eq!(stopped["limits"]["max_memory_bytes"]["limit"], 1 << 30);
    assert_eq!(stopped["limits"]["max_memory_bytes"]["used"], Value::Null);

    let config = vela_server::load_and_check_config_file(&file)
        .unwrap()
        .0
        .config;
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let server = runtime
        .block_on(vela_server::start_server(&config, None))
        .unwrap();
    let running = ask();
    runtime.block_on(server.shutdown());
    assert_eq!(running["source"], "server");
    assert_eq!(running["limits"]["max_threads"]["limit"], 2);
    assert!(running["limits"]["max_memory_bytes"]["used"].as_u64() >= Some(32 << 20));
    assert_eq!(running["limits"]["max_memory_bytes"]["reached"], 0);
}
