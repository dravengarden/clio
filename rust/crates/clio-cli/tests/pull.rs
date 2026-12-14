#![cfg(target_os = "linux")]
use serde_json::{Value, json};
use std::{
    fs,
    io::{BufRead, BufReader, Read, Write},
    os::unix::{
        fs::PermissionsExt,
        net::{UnixListener, UnixStream},
    },
    path::PathBuf,
    process::{Child, Command, Output, Stdio},
    thread::sleep,
    time::{Duration, Instant},
};
const BIN: &str = env!("CARGO_BIN_EXE_clio");
const EPOCH: &str = "abcdabcdabcdabcd";
const ENTRY: &str = r#"{"__CURSOR":"a","_BOOT_ID":"one","__REALTIME_TIMESTAMP":"1700000000000123","MESSAGE":"hello","_SYSTEMD_UNIT":"app.service"}"#;

struct Fixture(PathBuf);
impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}
struct Running(Child);
impl Drop for Running {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}
impl Fixture {
    fn new(label: &str) -> Self {
        let dir = std::env::temp_dir().join(format!("pull-{label}-{}", std::process::id()));
        fs::create_dir(&dir).unwrap();
        let base = dir.display();
        fs::write(dir.join("pull.toml"),format!("source='local'\nsocket='{base}/run/sock'\nstate_dir='{base}/state'\njournalctl='{base}/fake'\npull_unit='pull.service'\nserve_unit='serve.service'\nchild_timeout_ms=500")).unwrap();
        let f = Self(dir);
        f.script(&format!("echo '{ENTRY}'"));
        f
    }
    fn script(&self, s: &str) {
        let p = self.0.join("fake");
        fs::write(&p, format!("#!/bin/sh\n{s}\n")).unwrap();
        fs::set_permissions(&p, fs::Permissions::from_mode(0o700)).unwrap();
    }
    fn pull(&self, args: &[&str]) -> Command {
        let mut cmd = Command::new(BIN);
        cmd.current_dir(&self.0)
            .arg("pull")
            .args(args)
            .args(["--config", "pull.toml"]);
        cmd
    }
    fn failed(&self, reason: &str) {
        let out = self.pull(&[]).output().unwrap();
        assert!(
            !out.status.success() && String::from_utf8_lossy(&out.stderr).contains(reason),
            "{out:?}"
        );
    }
    fn state(&self) -> String {
        String::from_utf8(fs::read(self.0.join("state/checkpoint")).unwrap()[32..].to_vec())
            .unwrap()
    }
    fn start(&self) -> Running {
        let group = Command::new("id").arg("-gn").output().unwrap();
        let base = self.0.display();
        fs::write(self.0.join("serve.toml"),format!("machine='test'\n[server]\nunix_socket='{base}/run/sock'\nunix_socket_group='{}'\n[storage]\ndata_dir='{base}/data'\n",String::from_utf8(group.stdout).unwrap().trim())).unwrap();
        let mut srv = Running(
            Command::new(BIN)
                .current_dir(&self.0)
                .args(["serve", "--config", "serve.toml"])
                .spawn()
                .unwrap(),
        );
        for _ in 0..200 {
            if UnixStream::connect(self.0.join("run/sock")).is_ok() {
                return srv;
            }
            assert!(srv.0.try_wait().unwrap().is_none());
            sleep(Duration::from_millis(20));
        }
        panic!("serve timeout");
    }
    fn listener(&self) -> UnixListener {
        fs::create_dir(self.0.join("run")).unwrap();
        let listener = UnixListener::bind(self.0.join("run/sock")).unwrap();
        listener.set_nonblocking(true).unwrap();
        listener
    }
}

fn expect_ok(out: &Output) {
    assert!(out.status.success(), "{out:?}");
}

#[test]
fn journal_reboot_vacuum_rebase_and_offline_coverage() {
    let f = Fixture::new("vacuum");
    expect_ok(&f.pull(&["check"]).output().unwrap());
    assert!(!f.0.join("state").exists());
    let srv = f.start();
    let next =
        |cursor: &str, unit: &str| ENTRY.replace("\"a\"", cursor).replace("app.service", unit);
    let pull_row = next("\"b\"", "pull.service");
    let serve_row = next("\"c\"", "serve.service");
    let new_boot = next("\"d\"", "api.service").replace("one", "two");
    f.script(&format!(
        r#"case "$*" in
        *--cursor=c) echo '{serve_row}'; echo '{new_boot}' ;;
        *--cursor=d) exit 7 ;;
        *) echo '{ENTRY}'; echo '{pull_row}'; echo '{serve_row}' ;;
    esac"#
    ));
    f.failed("exit status: 7");
    assert!(f.state().contains(r#""cursor":"d","boot_id":"two""#));
    f.script(&format!("echo '{ENTRY}'"));
    f.failed("mismatch");
    assert!(f.state().contains("\"Gap\""));
    f.failed("rebase required");
    assert!(
        !f.pull(&["rebase", "--source", "other"])
            .output()
            .unwrap()
            .status
            .success()
    );
    expect_ok(&f.pull(&["rebase", "--source", "local"]).output().unwrap());
    assert!(f.state().contains("Start"));
    f.script(&format!(
        "case \"$*\" in *--cursor=a) exit 7;; *) echo '{ENTRY}';; esac"
    ));
    f.failed("exit status: 7");
    assert!(f.state().contains("\"cursor\":\"a\""));
    fs::write(f.0.join("state/checkpoint"), "damage").unwrap();
    f.failed("damaged");
    drop(srv);
    let dir = f.0.join("data/logs/journald");
    fs::write(dir.join("p.toml"), "version=1\n[reduce.total]\nop='count'").unwrap();
    for args in [
        &["query"][..],
        &["schema"],
        &["plan", "run", "--file", "p.toml"],
    ] {
        let out = Command::new(BIN)
            .current_dir(&dir)
            .args(args)
            .args(["--dir", ".", "--json"])
            .output()
            .unwrap();
        assert_eq!(out.status.code(), Some(3), "{out:?}");
        let v: Value = serde_json::from_slice(&out.stdout).unwrap();
        assert_eq!(v["coverage"], "partial", "{v}");
        assert!(v.to_string().contains("journal pull gap"), "{v}");
        if args[0] == "query" {
            let result = v.to_string();
            assert!(
                result.contains("api.service")
                    && result.contains("systemd.unit")
                    && result.contains("clio.pull.gap"),
                "{v}"
            );
            assert!(!result.contains("serve.service") && !result.contains("pull.service"));
        }
    }
    let out = Command::new(BIN)
        .current_dir(&dir)
        .args([
            "query",
            "--dir",
            ".",
            "--contains",
            "absent",
            "--to",
            "2",
            "--json",
        ])
        .output()
        .unwrap();
    assert_eq!(out.status.code(), Some(3), "{out:?}");
}

fn receive(listener: &UnixListener, method: &str) -> UnixStream {
    let deadline = Instant::now() + Duration::from_secs(6);
    let mut s = loop {
        if let Ok((s, _)) = listener.accept() {
            break s;
        }
        assert!(Instant::now() < deadline, "missing {method}");
        sleep(Duration::from_millis(10));
    };
    s.set_read_timeout(Some(Duration::from_secs(2))).unwrap();
    let mut input = BufReader::new(&mut s);
    let mut line = String::new();
    input.read_line(&mut line).unwrap();
    assert!(line.starts_with(method), "{line}");
    let mut len = 0;
    loop {
        line.clear();
        assert_ne!(input.read_line(&mut line).unwrap(), 0);
        if line == "\r\n" {
            break;
        }
        if let Some(n) = line.strip_prefix("Content-Length: ") {
            len = n.trim().parse().unwrap();
        }
    }
    let mut bytes = vec![0; len];
    input.read_exact(&mut bytes).unwrap();
    if method.starts_with("POST") {
        let body = String::from_utf8(bytes).unwrap();
        assert!(
            body.contains("1700000000000123000")
                && body.contains("journal.cursor")
                && body.contains("journald")
        );
    }
    s
}
fn reply(mut s: UnixStream, status: u16, headers: &str, body: &str) {
    write!(
        s,
        "HTTP/1.1 {status} Test\r\n{headers}Content-Length: {}\r\n\r\n{body}",
        body.len()
    )
    .unwrap();
}
#[test]
fn retry_then_wait_for_same_epoch_and_crash_before_checkpoint() {
    let f = Fixture::new("retry");
    let l = f.listener();
    let receipt = format!(
        "Clio-Log-Position: stream=journald; epoch={EPOCH}; generation=1; end_byte=100\r\n"
    );
    let mut child = Running(f.pull(&[]).spawn().unwrap());
    let s = receive(&l, "POST /v1/logs");
    let start = Instant::now();
    reply(s, 503, "Retry-After: 1\r\n", "{}");
    reply(receive(&l, "POST"), 200, &receipt, "{}");
    assert!(start.elapsed() >= Duration::from_secs(1));
    for (epoch, end) in [("aaaaaaaaaaaaaaaa", 200), (EPOCH, 99)] {
        reply(receive(&l,"GET /stats"),200,"",&json!({"storage":{"synced_through":[{"stream":"journald","epoch":epoch,"generation":1,"end_byte":end}]}}).to_string());
    }
    let _pending = receive(&l, "GET /stats");
    f.failed("locked");
    child.0.kill().unwrap();
    child.0.wait().unwrap();
    assert!(f.state().contains("Start"));
    for (status, body) in [
        (200, r#"{"partialSuccess":{"rejectedLogRecords":"1"}}"#),
        (400, "{}"),
        (200, "{}"),
    ] {
        let mut run = Running(f.pull(&[]).stderr(Stdio::null()).spawn().unwrap());
        reply(receive(&l, "POST"), status, "", body);
        assert!(!run.0.wait().unwrap().success());
        assert!(f.state().contains("Start"));
    }
}
#[test]
fn outage_hung_child_caps_and_strict_config() {
    let f = Fixture::new("caps");
    f.failed("Unix socket");
    f.script("echo $$ > pid; sleep 10; exit 0");
    f.failed("timed out");
    let pid = fs::read_to_string(f.0.join("pid")).unwrap();
    assert!(!PathBuf::from(format!("/proc/{}", pid.trim())).exists());
    f.script("head -c 150000 /dev/zero");
    f.failed("oversized");
    f.script("head -c 9000 /dev/zero >&2");
    f.failed("stderr cap");
    assert!(f.state().contains("Start"));
    writeln!(
        fs::OpenOptions::new()
            .append(true)
            .open(f.0.join("pull.toml"))
            .unwrap(),
        "secret='forbidden'"
    )
    .unwrap();
    assert!(!f.pull(&["check"]).output().unwrap().status.success());
}

#[test]
fn bounded_filtered_prefix_and_pending_gap_need_durable_evidence() {
    let f = Fixture::new("prefix");
    let filtered = ENTRY
        .replace("app.service", "pull.service")
        .replace("\"a\"", "\"$i\"")
        .replace('"', "\\\"");
    f.script(&format!(
        r#"case "$*" in
        *--cursor=64) exit 7 ;;
        *) i=1; while [ "$i" -le 70 ]; do echo "{filtered}"; i=$((i+1)); done ;;
    esac"#
    ));
    f.failed("exit status: 7");
    let saved = f.state();
    assert!(saved.contains("\"cursor\":\"64\""), "{saved}");
    f.script("exit 0");
    f.failed("gap pending");
    assert!(f.state().contains("GapPending"));
    assert!(
        !f.pull(&["rebase", "--source", "local"])
            .output()
            .unwrap()
            .status
            .success()
    );
    let _server = f.start();
    expect_ok(&f.pull(&["rebase", "--source", "local"]).output().unwrap());
    assert!(f.state().contains("Start"));
    let self_entry = ENTRY.replace("app.service", "pull.service");
    f.script(&format!(
        "case \"$*\" in *--cursor=a) echo '{}';; *) echo '{self_entry}';; esac",
        self_entry.replace("one", "two")
    ));
    f.failed("boot mismatch");
}
