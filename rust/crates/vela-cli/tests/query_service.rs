#![cfg(target_os = "linux")]
use serde_json::{Value, json};
use std::{fs, net::TcpListener, process::Command, time::Duration};

fn agent() -> ureq::Agent {
    ureq::Agent::config_builder()
        .proxy(None)
        .http_status_as_error(false)
        .timeout_global(Some(Duration::from_secs(5)))
        .build()
        .new_agent()
}
fn post(host: &str, path: &str, token: &str, v: &Value, status: u16) -> Value {
    let mut response = agent()
        .post(format!("http://{host}/v1/{path}"))
        .header("Authorization", format!("Bearer {token}"))
        .send_json(v)
        .unwrap();
    assert_eq!(response.status(), status, "{path} {v}");
    serde_json::from_str(&response.body_mut().read_to_string().unwrap()).unwrap_or(Value::Null)
}
#[test]
fn listener_preflight_fails_closed() {
    for options in [
        "",
        "allow_non_loopback=true",
        "allow_non_loopback=true\nbearer_token_file=''",
        "allow_non_loopback=true\nbearer_token_file='absent'",
    ] {
        let cfg = toml::from_str(&format!(
            "machine='edge'\n[query_api]\nlisten='0.0.0.0:4320'\n{options}"
        ))
        .unwrap();
        assert!(vela_server::services::validate(&cfg).is_err());
    }
    let cfg:vela_server::VelaConfig=toml::from_str("machine='edge'\n[storage]\ndata_dir='/var/lib/vela'\nreader_group='readers'\n[query_api]\nlisten='127.0.0.1:4320'\nbearer_token_file='/var/lib/vela/reader.token'").unwrap();
    assert!(cfg.validate_secret_isolation().is_err());
}
#[test]
fn authenticated_http_requires_verified_origin() {
    use vela_query::targets::TargetsConfig;
    for (origin, valid) in [
        ("https://node.example", true),
        ("http://localhost", true),
        ("http://[::1]", true),
        ("http://node.example", false),
        ("http://localhost@node.example", false),
    ] {
        assert_eq!(
            TargetsConfig::parse_toml(&format!(
                "[targets.edge]\nvia=['{origin}']\nbearer_token_file='key'"
            ))
            .is_ok(),
            valid
        );
    }
}
#[test]
fn isolated_query_api_and_mcp() {
    let root = std::env::temp_dir().join(format!("vela-services-{}", std::process::id()));
    fs::create_dir_all(&root).unwrap();
    let dir = root.display();
    for name in ["reader", "restricted"] {
        fs::write(root.join(name), name).unwrap();
    }
    let socket = TcpListener::bind("127.0.0.1:0").unwrap();
    let api = socket.local_addr().unwrap().to_string();
    let cfg: vela_server::VelaConfig = toml::from_str(&format!(
        r#"
machine="edge"
[storage]
data_dir="{dir}/local"
[server]
http_listen="127.0.0.1:0"
[query_api]
listen="{api}"
enable_mcp=true
[[query_api.tokens]]
token_file="{dir}/reader"
tenant_id="a"
allowed_targets=["local"]
[[query_api.tokens]]
token_file="{dir}/restricted"
tenant_id="b"
allowed_targets=[]
"#
    ))
    .unwrap();
    assert_eq!(cfg.configured_secret_paths().len(), 2);
    let rt = tokio::runtime::Runtime::new().unwrap();
    drop(socket);
    let server = rt.block_on(vela_server::start_server(&cfg, None)).unwrap();
    let otlp = server.http_addr.unwrap();
    let query = json!({"v":1,"operation":{"op":"aggregate"},"range":{"from_ms":1,"to_ms":5},"tenant_id":"b"});
    post(&otlp.to_string(), "query", "reader", &query, 404);
    post(&api, "query", "wrong", &query, 401);
    post(&api, "query", "restricted", &query, 403);
    // The removed Hub and relay routes are gone from every listener.
    for path in ["import/batch", "relay/push", "relay/lease", "relay/ack"] {
        post(&api, path, "reader", &query, 404);
    }
    for (path, code) in [("mcp", 405), ("capabilities", 200)] {
        assert_eq!(
            agent()
                .get(format!("http://{api}/v1/{path}"))
                .header("Authorization", "Bearer reader")
                .call()
                .unwrap()
                .status()
                .as_u16(),
            code
        );
    }
    for (key, value, code) in [
        ("Origin", "http://untrusted.example", 403),
        ("MCP-Protocol-Version", "invalid", 400),
    ] {
        assert_eq!(
            agent()
                .post(format!("http://{api}/v1/mcp"))
                .header("Authorization", "Bearer reader")
                .header(key, value)
                .send_json(json!({}))
                .unwrap()
                .status()
                .as_u16(),
            code
        );
    }
    post(
        &api,
        "mcp",
        "reader",
        &json!({"jsonrpc":"2.0","method":"notifications/initialized"}),
        202,
    );
    // The token binds the tenant, whatever the query names.
    let result = post(&api, "query", "reader", &query, 200);
    assert_eq!(result["resolution"], "l0");
    let mut same = query.clone();
    same["tenant_id"] = json!("a");
    assert_eq!(
        result["query_hash"],
        post(&api, "query", "reader", &same, 200)["query_hash"]
    );
    for (name, args) in [
        ("vela_query", query.clone()),
        ("vela_status", json!({})),
        ("vela_evidence", json!({"episode_key":"sample"})),
        ("vela_job", json!({"id":"private"})),
        ("vela_describe", json!({"topic":"targets"})),
    ] {
        let request = json!({"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":name,"arguments":args}});
        let denied = post(&api, "mcp", "restricted", &request, 200);
        if name == "vela_describe" {
            assert!(!denied.to_string().contains("local"));
        } else {
            assert_eq!(denied["result"]["isError"], true, "{denied}");
        }
        if name == "vela_query" {
            let allowed = post(&api, "mcp", "reader", &request, 200);
            assert_ne!(allowed["result"]["isError"], true, "{allowed}");
        }
    }
    let res = vela_query::exec::exec_remote_http(
        &format!("http://{api}"),
        Some(&root.join("reader")),
        &serde_json::from_value(query).unwrap(),
        Duration::from_secs(3),
    )
    .unwrap();
    assert_eq!(res.query_hash, result["query_hash"]);
    rt.block_on(server.shutdown());
    fs::remove_dir_all(root).unwrap();
}
#[test]
fn removed_hub_and_relay_settings_fail_with_a_migration_message() {
    let root = std::env::temp_dir().join(format!("vela-removed-{}", std::process::id()));
    fs::create_dir_all(&root).unwrap();
    for (body, field, code) in [
        ("[hub]\nlisten='127.0.0.1:4323'", "hub", "removed_section"),
        (
            "[relay]\nlisten='127.0.0.1:4325'",
            "relay",
            "removed_section",
        ),
        (
            "[query_api]\nlisten='127.0.0.1:4320'\nallow_raw_l0=false",
            "query_api.allow_raw_l0",
            "removed_field",
        ),
        (
            "[query_api]\nlisten='127.0.0.1:4320'\n[[query_api.tokens]]\ntoken_file='t'\ntenant_id='a'\nauthorized_node_ids=['n']",
            "query_api.tokens[0].authorized_node_ids",
            "removed_field",
        ),
        (
            "[pins_api]\nlisten='127.0.0.1:4321'\nraw_l0_max_age='24h'",
            "pins_api.raw_l0_max_age",
            "removed_field",
        ),
    ] {
        let path = root.join("vela.toml");
        fs::write(&path, format!("machine='edge'\n{body}\n")).unwrap();
        let out = Command::new(env!("CARGO_BIN_EXE_vela"))
            .args(["config", "check", "--json", "--file"])
            .arg(&path)
            .output()
            .unwrap();
        assert!(!out.status.success(), "{body}");
        let report: Value = serde_json::from_slice(&out.stdout).unwrap();
        let diagnostic = &report["diagnostics"][0];
        assert_eq!(diagnostic["field"], field, "{report}");
        assert_eq!(diagnostic["code"], code, "{report}");
        assert!(
            diagnostic["message"]
                .as_str()
                .unwrap()
                .contains("removed in 0.4"),
            "{report}"
        );
        assert!(
            diagnostic["hint"].as_str().unwrap().contains("vela uplink"),
            "{report}"
        );
        // `vela serve` refuses the same file before it binds anything.
        let serve = Command::new(env!("CARGO_BIN_EXE_vela"))
            .args(["serve", "--config"])
            .arg(&path)
            .output()
            .unwrap();
        assert!(!serve.status.success(), "{body}");
        let stderr = String::from_utf8_lossy(&serve.stderr);
        assert!(stderr.contains("removed in 0.4"), "{serve:?}");
        assert!(stderr.contains("vela uplink"), "{serve:?}");
    }
    fs::remove_dir_all(root).unwrap();
}
