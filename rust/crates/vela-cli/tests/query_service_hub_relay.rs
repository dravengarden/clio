#![cfg(target_os = "linux")]
use serde_json::{Value, json};
use std::{fs, net::TcpListener, process::Command, time::Duration};
use vela_core::batch::{Batch, BatchEnvelopeV1};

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
fn isolated_query_mcp_hub_and_fenced_relay() {
    let root = std::env::temp_dir().join(format!("vela-services-{}", std::process::id()));
    fs::create_dir_all(root.join("hub")).unwrap();
    fs::write(root.join("hub/debris.tmp"), "unfinished").unwrap();
    let dir = root.display();
    for name in ["producer", "other", "drain", "reader", "restricted"] {
        fs::write(root.join(name), name).unwrap();
    }
    let sockets = [(); 3].map(|()| TcpListener::bind("127.0.0.1:0").unwrap());
    let [api, hub, relay] = sockets
        .each_ref()
        .map(|s| s.local_addr().unwrap().to_string());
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
[hub]
listen="{hub}"
data_dir="{dir}/hub"
tenant_max_batches=1
[[hub.tokens]]
token_file="{dir}/producer"
tenant_id="a"
authorized_node_ids=["edge"]
[[hub.tokens]]
token_file="{dir}/other"
tenant_id="b"
authorized_node_ids=["edge"]
[relay]
listen="{relay}"
data_dir="{dir}/relay"
lease_ttl_ms=400
[[relay.tokens]]
token_file="{dir}/producer"
tenant_id="a"
authorized_node_ids=["edge"]
role="producer"
[[relay.tokens]]
token_file="{dir}/drain"
tenant_id="a"
authorized_node_ids=["edge"]
role="drainer"
"#
    ))
    .unwrap();
    assert_eq!(cfg.configured_secret_paths().len(), 6);
    let rt = tokio::runtime::Runtime::new().unwrap();
    drop(sockets);
    let server = rt.block_on(vela_server::start_server(&cfg, None)).unwrap();
    assert!(!root.join("hub/debris.tmp").exists());
    let otlp = server.http_addr.unwrap();
    let query = json!({"v":1,"operation":{"op":"aggregate"},"range":{"from_ms":1,"to_ms":5},"tenant_id":"b"});
    post(&otlp.to_string(), "query", "reader", &query, 404);
    post(&api, "query", "wrong", &query, 401);
    post(&api, "query", "restricted", &query, 403);
    post(&api, "import/batch", "reader", &query, 404);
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
    let schema: Value =
        serde_json::from_str(include_str!("../../../../contracts/batch-envelope-v1.json")).unwrap();
    let envelope: BatchEnvelopeV1 = serde_json::from_value(schema["examples"][0].clone()).unwrap();
    let batch = json!(Batch::seal(
        envelope.clone(),
        br#"{"service":"api","count":1}"#
    ));
    let mut changed = json!(Batch::seal(envelope, b"{}"));
    let another = changed.clone();
    changed["envelope"]["batch_id"] = batch["envelope"]["batch_id"].clone();
    for (host, path) in [(&hub, "import/batch"), (&relay, "relay/push")] {
        for duplicate in [false, true] {
            assert_eq!(
                post(host, path, "producer", &batch, 200)["deduplicated"],
                duplicate
            );
        }
        post(host, path, "producer", &changed, 409);
    }
    post(&hub, "import/batch", "producer", &another, 429);
    assert_eq!(
        post(&hub, "import/batch", "other", &changed, 200)["tenant_id"],
        "b"
    );
    let result = post(&api, "query", "reader", &query, 200);
    assert_eq!(result["resolution"], "l1");
    assert_eq!(result["data"]["groups"][0]["service"], "api");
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
            assert!(
                post(&api, "mcp", "reader", &request, 200)
                    .to_string()
                    .contains("api")
            );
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
    let empty = json!({});
    post(&relay, "relay/lease", "producer", &empty, 403);
    post(&relay, "relay/push", "drain", &batch, 403);
    let mut lease = post(&relay, "relay/lease", "drain", &empty, 200);
    assert!(post(&relay, "relay/lease", "drain", &empty, 200).is_null());
    for key in ["envelope", "payload_b64", "lease_expires_ms"] {
        lease.as_object_mut().unwrap().remove(key);
    }
    let wait = Duration::from_millis(450);
    std::thread::sleep(wait);
    post(&relay, "relay/ack", "drain", &lease, 409);
    let next = post(&relay, "relay/lease", "drain", &empty, 200);
    assert!(next["lease_id"].as_u64() > lease["lease_id"].as_u64());
    post(&relay, "relay/ack", "drain", &lease, 409);
    std::thread::sleep(wait);
    fs::write(root.join("ship.toml"),format!("hub_url='http://{hub}'\nrelay_pull_url='http://{relay}'\nspool_dir='{dir}/queue'\nbearer_token_file='{dir}/producer'\nrelay_token_file='{dir}/drain'\npriority_isolation=false")).unwrap();
    let out = Command::new(env!("CARGO_BIN_EXE_vela"))
        .args(["ship", "drain", "--config", "ship.toml", "--once", "--json"])
        .current_dir(&root)
        .output()
        .unwrap();
    assert!(out.status.success(), "{out:?}");
    std::thread::sleep(wait);
    assert!(post(&relay, "relay/lease", "drain", &empty, 200).is_null());
    rt.block_on(server.shutdown());
    fs::remove_dir_all(root).unwrap();
}
