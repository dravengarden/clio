use serde_json::json;
use std::process::Command;
use vela_sources::SourcesConfig;

#[test]
fn source_validation_matches_runtime_and_cli() {
    let path = std::env::temp_dir().join(format!(
        "vela-source-validation-{}.json",
        std::process::id()
    ));
    let base = json!({"version": 1, "sources": [{"name": "journal", "kind": "journald"}]});
    for (field, invalid) in [
        ("version", json!(2)),
        ("priority", json!(1001)),
        ("priority", json!(-1)),
        ("name", json!("é".repeat(129))),
        ("name", json!("")),
        ("kind", json!("unknown")),
        ("kind", json!("log_fs")),
        ("kind", json!("victoria_logs")),
        ("kind", json!("command")),
    ] {
        let mut value = base.clone();
        if field == "version" {
            value[field] = invalid;
        } else {
            value["sources"][0][field] = invalid;
        }
        std::fs::write(&path, value.to_string()).unwrap();
        let expected = SourcesConfig::load(&path).unwrap_err().to_string();
        for args in [
            ["validate", "--kind", "sources", "--file"],
            ["query", "--json", "--sources", path.to_str().unwrap()],
        ] {
            let mut command = Command::new(env!("CARGO_BIN_EXE_vela"));
            command.args(args);
            if args[0] == "validate" {
                command.arg(&path);
            }
            let output = command.output().unwrap();
            assert!(!output.status.success(), "{value}");
            assert!(
                String::from_utf8_lossy(&output.stderr).contains(&expected),
                "{value}: expected {expected}, got {:?}",
                output.stderr
            );
        }
    }
    let _ = std::fs::remove_file(path);
}

#[test]
fn aggregate_group_limit_exits_partial() {
    use std::io::Write;
    let dir = std::env::temp_dir().join(format!("vela-agg-validation-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let mut file = std::fs::File::create(dir.join("active.jsonl")).unwrap();
    for i in 0..1025 {
        writeln!(
            file,
            "{}",
            json!({"ts_ms": i, "level": "info", "service": format!("svc-{i}"), "msg": ""})
        )
        .unwrap();
    }
    drop(file);
    let output = Command::new(env!("CARGO_BIN_EXE_vela"))
        .args(["agg", "--dir"])
        .arg(&dir)
        .args(["--json", "--group-by", "service", "--top", "0"])
        .output()
        .unwrap();
    std::fs::remove_dir_all(dir).unwrap();
    assert_eq!(output.status.code(), Some(3));
    let result: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(result["coverage"], "partial");
    assert_eq!(result["truncated"], true);
    assert_eq!(result["dropped_group_records"], 1);
    assert_eq!(result["groups"].as_array().unwrap().len(), 1024);
}

/// The parent of a stream used to answer with a complete count of zero.
#[test]
fn single_stream_commands_refuse_a_collection() {
    let data = std::env::temp_dir().join(format!("vela-collection-{}", std::process::id()));
    let stream = data.join("logs/api");
    std::fs::create_dir_all(&stream).unwrap();
    std::fs::write(
        stream.join("active.jsonl"),
        "{\"ts_ms\":1,\"level\":\"info\",\"service\":\"api\",\"msg\":\"\"}\n",
    )
    .unwrap();
    let run = |command: &str, dir: &std::path::Path| {
        Command::new(env!("CARGO_BIN_EXE_vela"))
            .args([command, "--dir"])
            .arg(dir)
            .arg("--json")
            .output()
            .unwrap()
    };
    for command in ["agg", "stats", "tail"] {
        assert!(run(command, &stream).status.success(), "{command}");
        for parent in [data.join("logs"), data.clone()] {
            let output = run(command, &parent);
            assert!(!output.status.success(), "{command}");
            assert!(output.stdout.is_empty(), "{command}");
            assert!(String::from_utf8_lossy(&output.stderr).contains("logs/api"));
        }
    }
    std::fs::remove_dir_all(data).unwrap();
}

#[test]
fn reference_config_passes_preflight() {
    // The example's `/tmp` data_dir is deliberately refused by the storage
    // preflight, so check it against a private directory instead.
    let dir = std::env::temp_dir().join(format!("vela-reference-{}", std::process::id()));
    std::fs::create_dir_all(dir.join("data")).unwrap();
    let example = std::fs::read_to_string(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../../examples/vela.toml"
    ))
    .unwrap();
    let data_dir = format!("data_dir = {:?}", dir.join("data").to_str().unwrap());
    assert!(example.contains("data_dir = \"/tmp/vela-example\""));
    let config = dir.join("vela.toml");
    std::fs::write(
        &config,
        example.replace("data_dir = \"/tmp/vela-example\"", &data_dir),
    )
    .unwrap();
    let output = Command::new(env!("CARGO_BIN_EXE_vela"))
        .args(["config", "check", "--json", "--file"])
        .arg(&config)
        .output()
        .unwrap();
    let report: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    std::fs::remove_dir_all(&dir).unwrap();
    assert!(output.status.success(), "{report}");
    assert_eq!(report["ok"], true);
}
