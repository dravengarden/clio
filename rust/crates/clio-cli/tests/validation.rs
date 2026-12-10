use clio_sources::SourcesConfig;
use serde_json::json;
use std::process::Command;

#[test]
fn source_validation_matches_runtime_and_cli() {
    let path = std::env::temp_dir().join(format!(
        "clio-source-validation-{}.json",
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
            let mut command = Command::new(env!("CARGO_BIN_EXE_clio"));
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
    let dir = std::env::temp_dir().join(format!("clio-agg-validation-{}", std::process::id()));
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
    let output = Command::new(env!("CARGO_BIN_EXE_clio"))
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
