use serde_json::{Value, json};
use std::{
    fs,
    io::{BufRead, BufReader, Read, Write},
    net::TcpListener,
    path::Path,
    process::Command,
};
fn ship(root: &Path, action: &str) -> Value {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_vela"));
    cmd.current_dir(root)
        .args(["ship", action, "--config", "ship.toml", "--json"]);
    if action == "drain" {
        cmd.arg("--once");
    }
    let out = cmd.output().unwrap();
    assert!(out.status.success(), "{out:?}");
    serde_json::from_slice(&out.stdout).unwrap()
}
#[test]
fn ship_recovers_ambiguous_write_and_quarantines_partial() {
    let root = std::env::temp_dir().join(format!("vela-ship-{}", std::process::id()));
    let spool = root.join("queue");
    let source = root.join("source");
    fs::create_dir_all(&source).unwrap();
    let server = TcpListener::bind("127.0.0.1:0").unwrap();
    fs::write(root.join("ship.toml"),format!("profile='tiny'\nnode_id='edge'\ndata_dir='source'\nspool_dir='queue'\nhub_url='http://{}'\npriority_isolation=false\nmax_rate_bytes_per_sec=1048576",server.local_addr().unwrap())).unwrap();
    let check = ship(&root, "check");
    assert_eq!(check["concurrency"], 1);
    assert_eq!(check["max_rate_bytes_per_sec"], 1_048_576);
    let write = |n: u64| {
        let row = json!({"received_unix_nano":n*1_000_000,"body":"private message","attributes":{"unlisted":"private field"}});
        let mut store = vela_fs::LogFsStore::open(&source, None).unwrap();
        store
            .write(&serde_json::from_value(row).unwrap(), None)
            .unwrap();
        vela_core::LocalSink::flush(&mut store).unwrap();
    };
    let worker = std::thread::spawn(move || {
        let mut first = None;
        let mut requests = 0;
        while requests < 3 {
            let (mut stream, _) = server.accept().unwrap();
            let mut reader = BufReader::new(&stream);
            let mut len = 0;
            loop {
                let mut line = String::new();
                reader.read_line(&mut line).unwrap();
                if line.trim().is_empty() {
                    break;
                }
                if let Some(n) = line.to_lowercase().strip_prefix("content-length:") {
                    len = n.trim().parse().unwrap();
                }
            }
            if len == 0 {
                let capabilities = if requests > 0 {
                    r#"{"features":["source_range_v1"]}"#
                } else {
                    "{}"
                };
                write!(
                    stream,
                    "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{capabilities}", capabilities.len()
                )
                .unwrap();
                continue;
            }
            let i = requests;
            requests += 1;
            let mut bytes = vec![0; len];
            reader.read_exact(&mut bytes).unwrap();
            let b: vela_core::batch::Batch = serde_json::from_slice(&bytes).unwrap();
            let payload = String::from_utf8(b.verified_bytes(1 << 20, 1 << 20).unwrap()).unwrap();
            assert!(!payload.contains("private"));
            let e = b.envelope;
            assert_eq!(e.source_range.is_some(), i > 0);
            if i == 0 {
                first = Some(e.batch_id);
                continue;
            }
            let reply=if first.as_ref()==Some(&e.batch_id){json!({"accepted":true,"deduplicated":true,"batch_id":e.batch_id,"node_id":e.node_id,"payload_sha256":e.payload_sha256,"tenant_id":"a"})}else{json!({"partial":true,"accepted":true})}.to_string();
            write!(
                stream,
                "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{reply}",
                reply.len()
            )
            .unwrap();
        }
    });
    write(1);
    let first = ship(&root, "drain");
    assert_eq!(first["inflight"]["count"], 1, "{first}");
    assert_eq!(first["cursors"].as_object().unwrap().len(), 3);
    let mut state: Value =
        serde_json::from_slice(&fs::read(spool.join("ship-state.json")).unwrap()).unwrap();
    state["retries"] = json!({});
    fs::write(spool.join("ship-state.json"), state.to_string()).unwrap();
    write(2);
    let result = ship(&root, "drain");
    assert_eq!(result["rejected"]["count"], 1, "{result}");
    assert_eq!(result["inflight"]["count"], 0);
    worker.join().unwrap();
    assert_eq!(ship(&root, "drain")["rejected"]["count"], 1);
    assert!(ship(&root, "status").get("watermark").is_none());
    fs::remove_dir_all(root).unwrap();
}
