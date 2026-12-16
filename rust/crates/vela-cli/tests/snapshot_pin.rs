#![cfg(target_os = "linux")]
//! `vela snapshot` and `vela pin`, offline and against a live `[pins_api]`.
use serde_json::{Value, json};
use std::{
    fs,
    path::{Path, PathBuf},
    process::Command,
    sync::{Arc, Mutex, MutexGuard, PoisonError},
};
use vela_core::{Definition, LocalSink, LogRecord};
use vela_fs::{LogFsStore, now_epoch_ms, pins};

// A child forked by a parallel test briefly inherits open owner locks, which makes
// an unrelated reopen report StreamBusy. Run these tests one at a time.
static SERIAL: Mutex<()> = Mutex::new(());

struct Root {
    dir: PathBuf,
    _guard: Option<MutexGuard<'static, ()>>,
}
impl Drop for Root {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.dir);
    }
}
impl Root {
    fn new(label: &str) -> Self {
        let guard = SERIAL.lock().unwrap_or_else(PoisonError::into_inner);
        let p = std::env::temp_dir().join(format!("vela-cli-{label}-{}", std::process::id()));
        let _ = fs::remove_dir_all(&p);
        fs::create_dir_all(&p).unwrap();
        Self {
            dir: p,
            _guard: Some(guard),
        }
    }
    fn write(&self, stream: &str, sealed: bool) {
        let mut s = LogFsStore::open(self.dir.join(stream), None).unwrap();
        s.write(
            &LogRecord {
                received_unix_nano: now_epoch_ms() * 1_000_000,
                ..Default::default()
            },
            Some(&Arc::new(Definition::service("api"))),
        )
        .unwrap();
        s.flush().unwrap();
        if sealed {
            assert!(s.rotate_now(now_epoch_ms()).unwrap());
        }
    }
    fn held(&self, stream: &str) -> usize {
        pins::read(&self.dir.join(stream)).unwrap().pins.len()
    }
}
fn vela(args: &[&str]) -> (i32, Value, String) {
    let out = Command::new(env!("CARGO_BIN_EXE_vela"))
        .args(args)
        .output()
        .unwrap();
    (
        out.status.code().unwrap(),
        serde_json::from_slice(&out.stdout).unwrap_or(Value::Null),
        String::from_utf8(out.stderr).unwrap(),
    )
}
fn s(p: &Path) -> &str {
    p.to_str().unwrap()
}

#[test]
fn pinned_capture_covers_everything_and_verifies_offline() {
    let root = Root::new("snapshot");
    root.write("logs/api", true);
    root.write("logs/api", false);
    root.write("traces/api", false);
    let dir = s(&root.dir);
    let (code, plain, _) = vela(&["snapshot", "capture", "--data-dir", dir]);
    assert_eq!((code, root.held("logs/api")), (0, 0), "{plain}");
    let (code, doc, err) = vela(&[
        "snapshot",
        "capture",
        "--data-dir",
        dir,
        "--pin",
        "--ttl",
        "1h",
        "--reason",
        "incident",
    ]);
    assert_eq!(code, 0, "{err}");
    let mut ids: Vec<_> = ["logs/api", "traces/api"]
        .iter()
        .flat_map(|d| pins::read(&root.dir.join(d)).unwrap().pins)
        .collect();
    assert_eq!((ids.len(), ids[0].max_generation), (2, 2));
    assert_eq!(ids[0].reason.as_deref(), Some("incident"));
    ids.sort_by(|a, b| a.pin_id.cmp(&b.pin_id));
    assert_eq!(
        doc["snapshot"]["pin_ids"],
        json!(ids.iter().map(|p| &p.pin_id).collect::<Vec<_>>())
    );
    let file = root.dir.join("frontier.json");
    fs::write(&file, doc.to_string()).unwrap();
    let verify = || vela(&["snapshot", "verify", "--data-dir", dir, s(&file)]);
    root.write("logs/api", false);
    let (code, v, _) = verify();
    assert_eq!((code, &v["snapshot_status"]), (0, &json!("reproducible")));
    fs::remove_dir_all(root.dir.join("traces/api")).unwrap();
    let (code, v, _) = verify();
    assert_eq!(
        (code, &v["snapshot_reasons"]),
        (3, &json!(["traces/api:stream_missing"]))
    );
    let mut forged = doc.clone();
    forged["snapshot"]["as_of_ms"] = json!(1);
    fs::write(&file, forged.to_string()).unwrap();
    assert_eq!(verify().0, 1);
}

#[test]
fn failed_pinned_capture_releases_what_it_created() {
    let root = Root::new("rollback");
    root.write("logs/a", true);
    root.write("logs/b", true);
    let dir = s(&root.dir);
    let capture = |extra: &[&str]| {
        let mut args = vec![
            "snapshot",
            "capture",
            "--data-dir",
            dir,
            "--pin",
            "--ttl",
            "1h",
        ];
        args.extend(extra);
        vela(&args)
    };
    // The second stream is owned by somebody else, after the first was pinned.
    let busy = LogFsStore::open(root.dir.join("logs/b"), None).unwrap();
    let (code, _, err) = capture(&[]);
    assert_eq!(code, 1);
    assert!(err.contains("stream_busy"), "{err}");
    drop(busy);
    assert_eq!((root.held("logs/a"), root.held("logs/b")), (0, 0));
    // A chain pin that cannot be created rolls the stream pins back too.
    let bad = r#"{"target":{"type":"entity","kind":"job","id":"1"},"key":"","lineage_id":"x"}"#;
    assert_eq!(capture(&["--pin-assertion", bad]).0, 1);
    assert_eq!((root.held("logs/a"), root.held("logs/b")), (0, 0));

    let (code, put, _) = {
        let body = root.dir.join("body");
        fs::write(&body, "evidence").unwrap();
        vela(&["artifact", "--data-dir", dir, "put", s(&body)])
    };
    assert_eq!(code, 0);
    let id = put["artifact_id"].as_str().unwrap();
    let chain = bad.replace("\"key\":\"\"", "\"key\":\"ok\"");
    let (code, doc, err) = capture(&["--pin-assertion", &chain, "--artifact-id", id]);
    assert_eq!(code, 0, "{err}");
    let target = &doc["snapshot"]["targets"][0];
    assert_eq!(target["artifacts"]["pinned_artifact_ids"], json!([id]));
    assert!(target["assertions"].is_object());
}

#[test]
fn pin_commands_work_offline_and_through_the_live_api() {
    let root = Root::new("pin");
    let data = Root {
        dir: root.dir.join("data"),
        _guard: None,
    };
    data.write("logs/api", true);
    let dir = s(&data.dir);
    let make = |place: &[&str], max: &str, id: &str| {
        let mut args = vec!["pin", "create"];
        args.extend(place);
        args.extend([
            "--kind",
            "logs",
            "--stream",
            "api",
            "--min-generation",
            "1",
            "--max-generation",
            max,
            "--ttl",
            "1h",
            "--pin-id",
            id,
        ]);
        vela(&args)
    };
    let run = |verb: &str, place: &[&str], rest: &[&str]| {
        let mut args = vec!["pin", verb];
        args.extend(place);
        args.extend(rest);
        vela(&args)
    };
    let scope = ["--kind", "logs", "--stream", "api"];
    let offline = ["--data-dir", dir];
    assert_eq!(make(&offline, "1", "one").0, 0);
    let (code, _, err) = make(&offline, "7", "two");
    assert_eq!(code, 1);
    assert!(err.contains("pin_generation_not_found"), "{err}");
    assert_eq!(run("list", &offline, &scope).1["pins"][0]["pin_id"], "one");
    let release = [&scope[..], &["one"]].concat();
    assert_eq!(run("release", &offline, &release).0, 0);
    assert_eq!(data.held("logs/api"), 0);
    // Storage limits come from the daemon's own configuration.
    let config = root.dir.join("vela.toml");
    fs::write(&config, "machine='m'\n[storage]\nmax_pinned_bytes='0'\n").unwrap();
    let (code, _, err) = make(&["--data-dir", dir, "--config", s(&config)], "1", "off");
    assert_eq!(code, 1);
    assert!(err.contains("pin_budget_exceeded"), "{err}");

    let token = root.dir.join("token");
    fs::write(&token, "secret").unwrap();
    let port = std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port();
    let origin = format!("http://127.0.0.1:{port}");
    let cfg = toml::from_str(&format!(
        "machine='m'\n[server]\nhttp_listen='127.0.0.1:0'\n[storage]\ndata_dir='{dir}'\n\
         [pins_api]\nlisten='127.0.0.1:{port}'\n\
         [[pins_api.tokens]]\ntoken_file='{}'\nrole='pin_admin'\n",
        s(&token)
    ))
    .unwrap();
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    let server = rt.block_on(vela_server::start_server(&cfg, None)).unwrap();
    let live = ["--api-url", origin.as_str(), "--token-file", s(&token)];
    let (code, _, err) = make(&live, "1", "one");
    assert_eq!(code, 0, "{err}");
    assert_eq!(run("list", &live, &scope).1["pins"][0]["stream"], "api");
    assert_eq!(run("release", &live, &release).0, 0);
    let (code, _, err) = run("release", &live, &release);
    assert_eq!(code, 1);
    assert!(err.contains("pin_not_found"), "{err}");
    let mut args = vec!["snapshot", "capture", "--data-dir", dir];
    args.extend(live);
    args.extend(["--pin", "--ttl", "1h"]);
    let (code, doc, err) = vela(&args);
    assert_eq!(code, 0, "{err}");
    assert_eq!(doc["snapshot"]["pin_ids"].as_array().unwrap().len(), 1);
    let remote = [
        "--api-url",
        "http://node.example",
        "--token-file",
        s(&token),
    ];
    assert!(make(&remote, "1", "x").2.contains("require HTTPS"));
    rt.block_on(server.shutdown());
}
