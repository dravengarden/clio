#![cfg(target_os = "linux")]
//! Opt-in raw L0 from a local store, through a relay or directly, to a Hub
//! that answers bounded queries over it (ADR-0009).
use serde_json::{Value, json};
use std::{fs, net::TcpListener, path::PathBuf, process::Command, sync::Arc, time::Duration};
use vela_core::{Definition, LocalSink, LogRecord, batch::Batch};

struct Root(PathBuf);
impl Drop for Root {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}
fn agent() -> ureq::Agent {
    ureq::Agent::config_builder()
        .proxy(None)
        .http_status_as_error(false)
        .timeout_global(Some(Duration::from_secs(5)))
        .build()
        .new_agent()
}
fn call(host: &str, path: &str, token: &str, body: Option<&Value>) -> (u16, Value) {
    let (url, auth) = (
        format!("http://{host}/v1/{path}"),
        format!("Bearer {token}"),
    );
    let mut r = match body {
        Some(v) => agent().post(url).header("Authorization", auth).send_json(v),
        None => agent().get(url).header("Authorization", auth).call(),
    }
    .unwrap();
    let text = r.body_mut().read_to_string().unwrap();
    (
        r.status().as_u16(),
        serde_json::from_str(&text).unwrap_or(Value::Null),
    )
}
impl Root {
    fn new(label: &str) -> Self {
        let p = std::env::temp_dir().join(format!("vela-raw-l0-{label}-{}", std::process::id()));
        let _ = fs::remove_dir_all(&p);
        fs::create_dir_all(p.join("edge")).unwrap();
        fs::write(p.join("edge/node-id"), "canonical").unwrap();
        for t in ["producer", "plain", "drain", "reader"] {
            fs::write(p.join(t), t).unwrap();
        }
        Self(p)
    }
    fn write(&self, stream: &str, numbers: &[u64]) {
        let mut store = vela_fs::LogFsStore::open(self.0.join("edge").join(stream), None).unwrap();
        for n in numbers {
            let rec = LogRecord {
                time_unix_nano: Some(n * 1_000_000),
                received_unix_nano: n * 1_000_000,
                trace_id: Some(format!("{n:032x}")),
                attributes: json!({ "n": n }).as_object().unwrap().clone(),
                ..Default::default()
            };
            store
                .write(&rec, Some(&Arc::new(Definition::service("api"))))
                .unwrap();
        }
        store.flush().unwrap();
    }
    fn ship(&self, queue: &str, destination: &str) -> Value {
        let dir = self.0.display();
        fs::write(
            self.0.join("ship.toml"),
            format!(
                "spool_dir='{dir}/{queue}'\npriority_isolation=false\nallow_raw_relay=true\n\
                 raw_relay_ack_privacy=true\nraw_relay_streams=['logs/api']\n\
                 max_rate_bytes_per_sec=10485760\nbearer_token_file='{dir}/producer'\n{destination}"
            ),
        )
        .unwrap();
        let out = Command::new(env!("CARGO_BIN_EXE_vela"))
            .args(["ship", "drain", "--config", "ship.toml", "--json"])
            .current_dir(&self.0)
            .output()
            .unwrap();
        assert!(out.status.success(), "{out:?}");
        serde_json::from_slice(&out.stdout).unwrap()
    }
    fn config(&self, [api, hub, relay]: &[String; 3], raw: &str) -> vela_server::VelaConfig {
        let dir = self.0.display();
        toml::from_str(&format!(
            r#"
machine="central"
[storage]
data_dir="{dir}/central"
[server]
http_listen="127.0.0.1:0"
[query_api]
listen="{api}"
[[query_api.tokens]]
token_file="{dir}/reader"
tenant_id="a"
[hub]
listen="{hub}"
data_dir="{dir}/hub"
tenant_max_batches=3
{raw}
[[hub.tokens]]
token_file="{dir}/producer"
tenant_id="a"
authorized_node_ids=["canonical"]
allow_raw_l0=true
[[hub.tokens]]
token_file="{dir}/plain"
tenant_id="b"
authorized_node_ids=["canonical"]
[relay]
listen="{relay}"
data_dir="{dir}/relay"
[[relay.tokens]]
token_file="{dir}/producer"
tenant_id="a"
authorized_node_ids=["canonical"]
role="producer"
[[relay.tokens]]
token_file="{dir}/plain"
tenant_id="b"
authorized_node_ids=["canonical"]
role="producer"
allow_raw_l0=false
[[relay.tokens]]
token_file="{dir}/drain"
tenant_id="a"
authorized_node_ids=["canonical"]
role="drainer"
"#
        ))
        .unwrap()
    }
    /// The only raw file held by the Hub.
    fn raw_file(&self) -> Option<PathBuf> {
        fs::read_dir(self.0.join("hub"))
            .unwrap()
            .map(|e| e.unwrap().path())
            .find(|p| {
                p.extension().is_some_and(|e| e == "batch") && p.to_string_lossy().contains("~l0-")
            })
    }
}
const CAPS: &str = "allow_raw_l0=true\nraw_l0_max_bytes=1048576\nraw_l0_tenant_max_bytes=1048576\nraw_l0_max_batches=2\nraw_l0_tenant_max_batches=2";
fn ports() -> [String; 3] {
    let sockets = [(); 3].map(|()| TcpListener::bind("127.0.0.1:0").unwrap());
    sockets
        .each_ref()
        .map(|s| s.local_addr().unwrap().to_string())
}

#[test]
fn raw_hub_preflight_needs_every_cap() {
    let root = Root::new("preflight");
    let ok = |raw: &str| vela_server::services::validate(&root.config(&ports(), raw)).is_ok();
    assert!(ok(""));
    assert!(ok(CAPS));
    assert!(!ok("allow_raw_l0=true"));
    for cap in [
        "raw_l0_max_bytes",
        "raw_l0_tenant_max_bytes",
        "raw_l0_max_batches",
        "raw_l0_tenant_max_batches",
    ] {
        assert!(!ok(&CAPS.replace(&format!("\n{cap}="), "\n#")), "{cap}");
    }
    assert!(!ok(&format!("{CAPS}\nraw_l0_max_age='0s'")));
}

#[test]
fn raw_records_travel_to_the_hub_and_expire_explained() {
    let root = Root::new("flow");
    root.write("logs/api", &[100, 200, 300]);
    root.write("logs/other", &[150, 250]);
    let hosts = ports();
    let [api, hub, relay] = &hosts;
    let rt = tokio::runtime::Runtime::new().unwrap();
    let start = |raw: &str| {
        rt.block_on(vela_server::start_server(&root.config(&hosts, raw), None))
            .unwrap()
    };
    let query = |op: Value, from: u64| {
        let (code, v) = call(
            api,
            "query",
            "reader",
            Some(&json!({"v":1,"operation":op,"budget":{"max_bytes":65536},
                "range":{"from_ms":from,"to_ms":1000}})),
        );
        assert_eq!(code, 200, "{v}");
        v
    };
    let features =
        |host: &str, token: &str| call(host, "capabilities", token, None).1["features"].clone();

    // Off by default: the shipper keeps its raw batch and everything else flows.
    let server = start("");
    assert_eq!(features(hub, "producer"), json!(["source_range_v1"]));
    let source = format!("data_dir='{}/edge'\nnode_id='alias'", root.0.display());
    let direct = format!("{source}\nhub_url='http://{hub}'");
    let s = root.ship("queue-off", &direct);
    assert_eq!(s["rejected"]["count"], 1, "{s}");
    assert!(root.raw_file().is_none());
    let rejected = fs::read_dir(root.0.join("queue-off"))
        .unwrap()
        .map(|e| e.unwrap().path())
        .find(|p| p.extension().is_some_and(|e| e == "rejected"))
        .unwrap();
    let batch: Value = serde_json::from_slice(&fs::read(rejected).unwrap()).unwrap();
    let batch = json!({"envelope":batch["envelope"],"payload_b64":batch["payload_b64"]});
    assert_eq!(call(hub, "import/batch", "producer", Some(&batch)).0, 403);
    rt.block_on(server.shutdown());

    let server = start(CAPS);
    assert_eq!(
        features(hub, "producer"),
        json!(["source_range_v1", "raw_l0_import_v1"])
    );
    for token in ["producer", "drain"] {
        assert_eq!(features(relay, token), json!(["source_range_v1"]));
    }
    // Both keys are needed, at the Hub and per token.
    assert_eq!(call(hub, "import/batch", "plain", Some(&batch)).0, 403);
    assert_eq!(call(relay, "relay/push", "plain", Some(&batch)).0, 403);
    for path in ["/source_range", "/source_range/epoch"] {
        let mut v = batch.clone();
        *v["envelope"].pointer_mut(path).unwrap() = Value::Null;
        assert_eq!(call(hub, "import/batch", "producer", Some(&v)).0, 422);
    }
    // The raw batch arrives through the relay, with its provenance intact.
    assert_eq!(call(relay, "relay/push", "producer", Some(&batch)).0, 200);
    let s = root.ship(
        "queue-drain",
        &format!(
            "hub_url='http://{hub}'\nrelay_pull_url='http://{relay}'\nrelay_token_file='{}/drain'",
            root.0.display()
        ),
    );
    assert_eq!(s["rejected"]["count"], 0, "{s}");
    assert!(
        call(relay, "relay/lease", "drain", Some(&json!({})))
            .1
            .is_null()
    );
    let (code, v) = call(hub, "import/batch", "producer", Some(&batch));
    assert_eq!((code, &v["deduplicated"]), (200, &json!(true)));

    let r = query(json!({"op":"records"}), 200);
    let records = r["data"]["records"].as_array().unwrap();
    assert_eq!(records.len(), 2);
    assert_eq!(records[0]["origin"]["node_id"], "canonical");
    assert_eq!(r["resolution"], "l0");
    let count = |r: &Value| -> i64 {
        let groups = r["data"]["groups"].as_array().unwrap();
        groups.iter().map(|g| g["count"].as_i64().unwrap()).sum()
    };
    let r = query(json!({"op":"aggregate"}), 1);
    assert_eq!(
        (count(&r), &r["resolution"]),
        (3 + 2, &json!("mixed")),
        "{r}"
    );
    let r = query(json!({"op":"aggregate","metric_field":"n"}), 1);
    assert_eq!((count(&r), &r["coverage"]), (3, &json!("partial")));
    assert_eq!(r["data"]["groups"][0]["sum_exact"], "600");
    let trace = format!("{:032x}", 300);
    let r = query(json!({"op":"trace","trace_id":trace}), 1);
    assert_eq!(r["data"]["logs"].as_array().unwrap().len(), 1);

    // A full raw pool never blocks ordinary tiers, and the reverse.
    let variant = |n: u64, tier: &str| {
        let mut b: Batch = serde_json::from_value(batch.clone()).unwrap();
        let mut items: Value =
            serde_json::from_slice(&b.verified_bytes(1 << 20, 1 << 20).unwrap()).unwrap();
        let r = b.envelope.source_range.as_mut().unwrap();
        (r.start_generation, r.end_generation) = (n, n);
        for i in items.as_array_mut().unwrap() {
            i["origin"]["generation"] = json!(n.to_string());
        }
        b.envelope.tier = serde_json::from_value(json!(tier)).unwrap();
        json!(Batch::seal(b.envelope, items.to_string().as_bytes()))
    };
    let import = |v: &Value| call(hub, "import/batch", "producer", Some(v)).0;
    assert_eq!(import(&variant(50, "raw_relay")), 200);
    assert_eq!(import(&variant(51, "raw_relay")), 429);
    let mut accepted = 0;
    while import(&variant(60 + accepted, "l3_alert")) == 200 {
        accepted += 1;
    }
    assert_eq!(accepted, 1, "two L1 batches were already imported");
    rt.block_on(server.shutdown());

    // Expiry leaves a ledger: the gap and the receipt outlive the data.
    let server = start(&format!("{CAPS}\nraw_l0_max_age='1ms'"));
    let (code, v) = call(hub, "import/batch", "producer", Some(&batch));
    assert_eq!((code, &v["deduplicated"]), (200, &json!(true)));
    assert!(root.raw_file().is_none());
    rt.block_on(server.shutdown());
    let server = start(CAPS);
    let (code, v) = call(hub, "import/batch", "producer", Some(&batch));
    assert_eq!((code, &v["deduplicated"]), (200, &json!(true)));
    assert!(root.raw_file().is_none(), "never accepted as new");
    let r = query(json!({"op":"records"}), 1);
    assert_eq!(r["coverage"], "partial");
    assert!(r["reasons"].to_string().contains("l0_hub_retention_gap"));
    let r = query(json!({"op":"records"}), 301);
    assert!(!r["reasons"].to_string().contains("l0_hub_retention_gap"));
    // A damaged ledger stops raw imports without touching the other tiers.
    rt.block_on(server.shutdown());
    fs::write(root.0.join("hub/l0-expiry.json"), "{").unwrap();
    let server = start(CAPS);
    assert_eq!(import(&variant(70, "raw_relay")), 503);
    let alert = variant(60, "l3_alert");
    assert_eq!(import(&alert), 200);
    rt.block_on(server.shutdown());
}

#[test]
fn full_hub_raw_pool_does_not_stall_relay_l3_drain() {
    let root = Root::new("relay-no-stall");
    root.write("logs/api", &[100]);
    let hosts = ports();
    let [_, hub, relay] = &hosts;
    let rt = tokio::runtime::Runtime::new().unwrap();
    let server = rt
        .block_on(vela_server::start_server(&root.config(&hosts, CAPS), None))
        .unwrap();
    let dir = root.0.display();
    // Produce one valid raw_relay template batch via shipper -> relay.
    root.ship(
        "seed",
        &format!("data_dir='{dir}/edge'\nnode_id='ignored'\nrelay_url='http://{relay}'\n"),
    );
    let template = loop {
        let (code, leased) = call(relay, "relay/lease", "drain", Some(&json!({})));
        assert_eq!(code, 200);
        assert!(!leased.is_null(), "expected seeded raw_relay batch");
        if leased["envelope"]["tier"] == "raw_relay" {
            break json!({"envelope": leased["envelope"], "payload_b64": leased["payload_b64"]});
        }
        // Ack non-raw seed batches so only our explicit test batches remain.
        let _ = call(
            relay,
            "relay/ack",
            "drain",
            Some(&json!({
                "batch_id": leased["batch_id"],
                "node_id": leased["node_id"],
                "lease_id": leased["lease_id"],
                "payload_sha256": leased["payload_sha256"],
            })),
        );
    };
    let variant = |n: u64, tier: &str| {
        let mut b: Batch = serde_json::from_value(template.clone()).unwrap();
        let mut items: Value =
            serde_json::from_slice(&b.verified_bytes(1 << 20, 1 << 20).unwrap()).unwrap();
        let r = b.envelope.source_range.as_mut().unwrap();
        (r.start_generation, r.end_generation) = (n, n);
        for i in items.as_array_mut().unwrap() {
            i["origin"]["generation"] = json!(n.to_string());
        }
        b.envelope.tier = serde_json::from_value(json!(tier)).unwrap();
        json!(Batch::seal(b.envelope, items.to_string().as_bytes()))
    };
    // Fill Hub's isolated raw L0 pool to capacity (raw_l0_tenant_max_batches=2).
    assert_eq!(
        call(
            hub,
            "import/batch",
            "producer",
            Some(&variant(10, "raw_relay"))
        )
        .0,
        200
    );
    assert_eq!(
        call(
            hub,
            "import/batch",
            "producer",
            Some(&variant(11, "raw_relay"))
        )
        .0,
        200
    );
    assert_eq!(
        call(
            hub,
            "import/batch",
            "producer",
            Some(&variant(12, "raw_relay"))
        )
        .0,
        429
    );
    // Queue several raw batches plus one L3 alert in the relay (guaranteeing raw hashes sort before L3).
    for n in 20..28 {
        assert_eq!(
            call(
                relay,
                "relay/push",
                "producer",
                Some(&variant(n, "raw_relay"))
            )
            .0,
            200
        );
    }
    let alert = variant(30, "l3_alert");
    assert_eq!(call(relay, "relay/push", "producer", Some(&alert)).0, 200);
    // Draining from relay to Hub must immediately deliver the L3 alert despite the full raw pool.
    let s = root.ship(
        "pull-no-stall",
        &format!(
            "relay_pull_url='http://{relay}'\nrelay_token_file='{dir}/drain'\n\
             hub_url='http://{hub}'\n"
        ),
    );
    assert_eq!(s["rejected"]["count"], 0, "{s}");
    let (code, dup) = call(hub, "import/batch", "producer", Some(&alert));
    assert_eq!(
        (code, &dup["deduplicated"]),
        (200, &json!(true)),
        "L3 alert must drain past full Hub raw L0 pool: {dup}"
    );
    rt.block_on(server.shutdown());
}
