#![cfg(target_os = "linux")]
use serde_json::{Value, json};
use std::fmt::Write as _;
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
const BIN: &str = env!("CARGO_BIN_EXE_vela");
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
    /// Waits until a running worker logs `reason` and announces a retry.
    fn retries(&self, reason: &str) {
        let mut run = Running(self.pull(&[]).stderr(Stdio::piped()).spawn().unwrap());
        let mut seen = String::new();
        for line in BufReader::new(run.0.stderr.take().unwrap()).lines() {
            let line = line.unwrap();
            if line.contains(reason) && line.contains("Retrying") {
                return;
            }
            seen += &line;
        }
        panic!("no retry for {reason}: {seen}");
    }
    fn status(&self, args: &[&str]) -> (bool, Value) {
        let out = self
            .pull(&[&["status", "--json"], args].concat())
            .output()
            .unwrap();
        (
            out.status.success(),
            serde_json::from_slice(&out.stdout).unwrap_or_else(|_| panic!("{out:?}")),
        )
    }
    fn wait_state(&self, state: &str) -> Value {
        for _ in 0..500 {
            let (_, v) = self.status(&[]);
            if v["status"]["state"] == state {
                return v;
            }
            sleep(Duration::from_millis(20));
        }
        panic!("never reached {state}: {:?}", self.status(&[]));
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
    f.retries("exit status: 7");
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
    f.retries("exit status: 7");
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
                    && result.contains("vela.pull.gap"),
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
    request(listener, method).0
}
fn request(listener: &UnixListener, method: &str) -> (UnixStream, Vec<u8>) {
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
    if method.starts_with("POST") && !method.contains("metrics") {
        let body = std::str::from_utf8(&bytes).unwrap();
        assert!(
            body.contains("1700000000000123000")
                && body.contains("journal.cursor")
                && body.contains("journald")
        );
    }
    (s, bytes)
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
        "Vela-Log-Position: stream=journald; epoch={EPOCH}; generation=1; end_byte=100\r\n"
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
}

#[test]
fn refused_groups_stop_only_the_journal_worker() {
    let f = Fixture::new("refused");
    let l = f.listener();
    for (status, body) in [
        (200, r#"{"partialSuccess":{"rejectedLogRecords":"1"}}"#),
        (400, "{}"),
    ] {
        let mut run = Running(f.pull(&[]).stderr(Stdio::null()).spawn().unwrap());
        reply(receive(&l, "POST"), status, "", body);
        assert!(!run.0.wait().unwrap().success());
        assert!(f.state().contains("Start"));
        let (healthy, v) = f.status(&[]);
        assert!(!healthy && v["status"]["state"] == "stopped", "{v}");
        assert_eq!(v["status"]["last_failure"], "refused");
    }
    // Another adapter keeps the process alive and scraping.
    let path = f.0.join("pull.toml");
    let journal = fs::read_to_string(&path).unwrap();
    let http = f.target("");
    let config = fs::read_to_string(&path).unwrap();
    let target = config[config.find("[[prometheus]]").unwrap()..]
        .replace("interval_ms=300", "interval_ms=3000")
        .replace("timeout_ms=200", "timeout_ms=2500");
    fs::write(path, format!("{journal}\n{target}")).unwrap();
    let mut run = Running(f.pull(&[]).stderr(Stdio::null()).spawn().unwrap());
    // Leave the scrape unanswered so the journal group arrives first.
    reply(receive(&l, "POST /v1/logs"), 400, "", "{}");
    f.wait_state("stopped");
    expose(&http, "live 7\n");
    let (reply_to, body) = request(&l, "POST /v1/metrics");
    assert!(!body.is_empty());
    reply(reply_to, 400, "", "{}");
    assert!(run.0.try_wait().unwrap().is_none());
}

#[test]
fn uncertain_delivery_retries_are_bounded() {
    let f = Fixture::new("uncertain");
    let l = f.listener();
    let mut run = Running(
        f.pull(&[])
            .env("VELA_PULL_TEST_BACKOFF_MS", "10")
            .stderr(Stdio::null())
            .spawn()
            .unwrap(),
    );
    // One attempt and ten retries: lost connection, storage error, no receipt.
    for attempt in 0..11 {
        let s = receive(&l, "POST /v1/logs");
        match attempt % 3 {
            0 => drop(s),
            1 => reply(s, 500, "", "{}"),
            _ => reply(s, 200, "", "{}"),
        }
    }
    assert!(!run.0.wait().unwrap().success());
    assert!(l.accept().is_err(), "unexpected extra delivery");
    assert!(f.state().contains("Start"));
    let (healthy, v) = f.status(&[]);
    assert!(!healthy && v["status"]["state"] == "stopped", "{v}");
    assert_eq!(v["status"]["last_failure"], "uncertain");
    assert_eq!(v["status"]["consecutive_failures"], 11);
}

#[test]
fn journal_recovers_after_outage_and_failed_reads_without_restart() {
    let f = Fixture::new("recover");
    let second = ENTRY.replace("\"a\"", "\"b\"");
    f.script(&format!(
        "[ -e broken ] && exit 7\ncase \"$*\" in\n*--cursor=b) echo '{second}';;\n*--cursor=a) echo '{ENTRY}'; [ -e more ] && echo '{second}';;\n*) echo '{ENTRY}';;\nesac\nexit 0"
    ));
    let mut run = Running(
        f.pull(&[])
            .env("VELA_PULL_TEST_BACKOFF_MS", "10")
            .stderr(Stdio::null())
            .spawn()
            .unwrap(),
    );
    let v = f.wait_state("retrying");
    assert_eq!(v["status"]["last_failure"], "undelivered");
    assert!(v["status"]["caught_up_ms"].is_null(), "{v}");
    // More failures than the uncertain limit must not stop the worker.
    while f.status(&[]).1["status"]["consecutive_failures"]
        .as_u64()
        .unwrap()
        < 5
    {
        sleep(Duration::from_millis(20));
    }
    let srv = f.start();
    let v = f.wait_state("running");
    assert!(v["status"]["caught_up_ms"].is_u64(), "{v}");
    assert!(f.state().contains("\"cursor\":\"a\""));
    fs::write(f.0.join("broken"), "").unwrap();
    f.wait_state("retrying");
    fs::write(f.0.join("more"), "").unwrap();
    fs::remove_file(f.0.join("broken")).unwrap();
    f.wait_state("running");
    let start = Instant::now();
    while !f.state().contains("\"cursor\":\"b\"") {
        assert!(start.elapsed() < Duration::from_secs(6));
        sleep(Duration::from_millis(20));
    }
    assert!(run.0.try_wait().unwrap().is_none());
    drop(run);
    drop(srv);
}

#[test]
fn status_reports_lag_stopped_gap_and_dead_worker() {
    let f = Fixture::new("status");
    let (healthy, v) = f.status(&[]);
    assert!(!healthy && v["status"].is_null(), "{v}");
    assert!(!f.0.join("state").exists(), "status must not write");
    let srv = f.start();
    let run = Running(f.pull(&[]).stderr(Stdio::null()).spawn().unwrap());
    let start = Instant::now();
    while f.status(&[]).1["status"]["caught_up_ms"].is_null() {
        assert!(start.elapsed() < Duration::from_secs(6));
        sleep(Duration::from_millis(20));
    }
    assert!(f.status(&[]).0);
    drop(run);
    sleep(Duration::from_millis(50));
    // A dead worker leaves its last state behind, so only the clock reveals it.
    let (healthy, v) = f.status(&["--max-behind", "10ms"]);
    assert!(!healthy && v["status"]["state"] == "running", "{v}");
    assert_eq!(v["problem"], "journal acquisition is behind");
    let path = f.0.join("state/journal.status");
    let raw = fs::read_to_string(&path).unwrap();
    assert!(!raw.contains("hello") && !raw.contains("cursor"), "{raw}");
    let mut future: Value = serde_json::from_str(&raw).unwrap();
    future["caught_up_ms"] = json!(u64::MAX);
    for bad in [future.to_string(), "damage".into()] {
        fs::write(&path, bad).unwrap();
        assert!(!f.status(&[]).0);
    }
    f.script("exit 0");
    f.failed("gap");
    let (healthy, v) = f.status(&[]);
    assert!(!healthy && v["status"]["state"] == "gap", "{v}");
    drop(srv);
}

#[test]
fn unread_body_503_honors_retry_after_despite_connection_reset() {
    let f = Fixture::new("early-503");
    let l = f.listener();
    // Exceed the socket buffer so the client also fails while still writing.
    let big = ENTRY.replace("hello", &"x".repeat(100_000));
    fs::write(
        f.0.join("big"),
        (0..8)
            .map(|i| big.replace("\"a\"", &format!("\"a{i}\"")) + "\n")
            .collect::<String>(),
    )
    .unwrap();
    for script in [format!("echo '{ENTRY}'"), "cat big".to_owned()] {
        f.script(&script);
        let mut child = Running(f.pull(&[]).spawn().unwrap());
        let start = Instant::now();
        let busy = loop {
            if let Ok((s, _)) = l.accept() {
                break s;
            }
            assert!(start.elapsed() < Duration::from_secs(6));
            sleep(Duration::from_millis(5));
        };
        sleep(Duration::from_millis(100));
        let answered = Instant::now();
        // Dropping a Unix socket with unread input resets the peer.
        reply(busy, 503, "Retry-After: 1\r\n", "{}");
        let (_retry, body) = request(&l, "POST /v1/logs");
        assert!(answered.elapsed() >= Duration::from_secs(1));
        assert!(!body.is_empty());
        assert!(child.0.try_wait().unwrap().is_none());
    }
}

#[test]
fn outage_hung_child_caps_and_strict_config() {
    let f = Fixture::new("caps");
    f.retries("Unix socket");
    f.script("echo $$ > pid; sleep 10; exit 0");
    f.retries("timed out");
    let pid = fs::read_to_string(f.0.join("pid")).unwrap();
    assert!(!PathBuf::from(format!("/proc/{}", pid.trim())).exists());
    f.script("head -c 150000 /dev/zero");
    f.retries("oversized");
    f.script("head -c 9000 /dev/zero >&2");
    f.retries("stderr cap");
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
fn oversized_entries_keep_metadata_and_do_not_stop_acquisition() {
    let f = Fixture::new("oversized");
    let srv = f.start();
    let row = |cursor: &str| ENTRY.replace("\"a\"", &format!("\"{cursor}\""));
    // b and c are adjacent oversized entries, so each also becomes an oversized anchor.
    for cursor in ["a", "b", "c", "d"] {
        let mut full = row(cursor);
        if matches!(cursor, "b" | "c") {
            full = full.replace("hello", &"x".repeat(300_000));
        }
        fs::write(f.0.join(format!("{cursor}.full")), full + "\n").unwrap();
        let mut meta: Value = serde_json::from_str(&row(cursor)).unwrap();
        meta.as_object_mut().unwrap().remove("MESSAGE");
        fs::write(f.0.join(format!("{cursor}.meta")), format!("{meta}\n")).unwrap();
    }
    f.script(
        r#"case "$*" in *fields=MESSAGE,*) k=full ;; *) k=meta ;; esac
    case "$*" in
        *--cursor=d) exit 7 ;;
        *--cursor=c) cat c.$k d.$k ;;
        *--cursor=b) cat b.$k c.$k d.$k ;;
        *) cat a.$k b.$k c.$k d.$k ;;
    esac"#,
    );
    f.retries("exit status: 7");
    assert!(f.state().contains("\"cursor\":\"d\""), "{}", f.state());
    // An oversized entry can also be the first one available.
    fs::remove_dir_all(f.0.join("state")).unwrap();
    f.script(
        r#"case "$*" in *fields=MESSAGE,*) k=full ;; *) k=meta ;; esac
    case "$*" in *--cursor=b) exit 7 ;; *) cat b.$k ;; esac"#,
    );
    f.retries("exit status: 7");
    assert!(f.state().contains("\"cursor\":\"b\""), "{}", f.state());
    drop(srv);
    let out = Command::new(BIN)
        .current_dir(&f.0)
        .args(["query", "--data-dir", "data", "--json"])
        .output()
        .unwrap();
    let result: Value = serde_json::from_slice(&out.stdout).unwrap();
    let rows = result["records"].as_array().unwrap();
    let got = rows
        .iter()
        .map(|r| {
            let fields = &r["fields"];
            (
                fields["journal.cursor"].as_str().unwrap(),
                fields["journal.message_omitted"].as_str(),
                r["msg"].as_str().unwrap().contains("omitted"),
            )
        })
        .collect::<Vec<_>>();
    let omitted = Some("oversized");
    assert_eq!(
        got,
        [
            ("a", None, false),
            ("b", omitted, true),
            ("c", omitted, true),
            ("d", None, false),
            ("b", omitted, true),
        ],
        "{result}"
    );
    assert!(
        rows.iter()
            .all(|r| r["fields"]["systemd.unit"] == "app.service")
    );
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
    f.retries("exit status: 7");
    let saved = f.state();
    assert!(saved.contains("\"cursor\":\"64\""), "{saved}");
    f.script("exit 0");
    f.retries("gap pending");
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

use SampleValue::{Int, Stale};
use std::net::{TcpListener, TcpStream};
use vela_core::raw::{Kind, SampleValue, Temporality};

impl Fixture {
    fn target(&self, limits: &str) -> TcpListener {
        let http = TcpListener::bind("127.0.0.1:0").unwrap();
        http.set_nonblocking(true).unwrap();
        let base = self.0.display();
        fs::write(self.0.join("pull.toml"),format!("socket='{base}/run/sock'\nstate_dir='{base}/state'\n[[prometheus]]\nid='test'\nurl='http://{}/metrics'\ninterval_ms=300\ntimeout_ms=200\n{limits}",http.local_addr().unwrap())).unwrap();
        http
    }
}

fn scrape(http: &TcpListener) -> TcpStream {
    let start = Instant::now();
    let mut stream = loop {
        if let Ok((s, _)) = http.accept() {
            break s;
        }
        assert!(start.elapsed() < Duration::from_secs(6), "missing scrape");
        sleep(Duration::from_millis(5));
    };
    stream
        .set_read_timeout(Some(Duration::from_secs(2)))
        .unwrap();
    let mut reader = BufReader::new(&mut stream);
    let mut line = String::new();
    reader.read_line(&mut line).unwrap();
    assert!(line.starts_with("GET /metrics "));
    loop {
        line.clear();
        assert!(reader.read_line(&mut line).unwrap() > 0);
        if line == "\r\n" {
            break;
        }
    }
    stream
}

fn expose(http: &TcpListener, body: &str) {
    let mut stream = scrape(http);
    let mime = if body.contains("# EOF") {
        "application/openmetrics-text"
    } else {
        "text/plain"
    };
    write!(
        stream,
        "HTTP/1.1 200 OK\r\nContent-Type: {mime}\r\nContent-Length: {}\r\n\r\n{body}",
        body.len()
    )
    .unwrap();
}

#[test]
fn scrape_restart_disappearance_and_failure_offline() {
    let f = Fixture::new("metrics");
    let http = f.target("");
    expect_ok(&f.pull(&["check"]).output().unwrap());
    let srv = f.start();
    let pull = Running(f.pull(&[]).spawn().unwrap());
    expose(
        &http,
        r#"# TYPE jobs counter
jobs_total{queue="a"} 9007199254740993
# TYPE depth gauge
depth 3
# TYPE latency histogram
latency_bucket{le="1",queue="a"} 2
latency_bucket{queue="a",le="2"} 5
latency_bucket{le="+Inf",queue="a"} 6
latency_sum{queue="a"} 9.5
latency_count{queue="a"} 6
# EOF
"#,
    );
    let pending = scrape(&http);
    drop(pull);
    drop(pending);
    drop(srv);
    let srv = f.start();
    let pull = Running(f.pull(&[]).spawn().unwrap());
    expose(&http, "# TYPE depth gauge\ndepth 2\n");
    write!(
        scrape(&http),
        "HTTP/1.1 500 Error\r\nContent-Length: 0\r\n\r\n"
    )
    .unwrap();
    let _pending = scrape(&http);
    drop(pull);
    drop(srv);
    let snapshot = vela_fs::raw::read_raw(&f.0.join("data"), 0, u64::MAX);
    let rows = snapshot
        .records
        .iter()
        .map(|r| &r.sample)
        .collect::<Vec<_>>();
    let values = |name: &str| {
        rows.iter()
            .filter(|r| r.series.name.as_ref() == name)
            .map(|r| r.value.clone())
            .collect::<Vec<_>>()
    };
    assert_eq!(values("up"), [Int(1), Int(1), Int(0)]);
    assert_eq!(values("scrape_complete"), [Int(1), Int(1), Int(0)]);
    assert_eq!(values("scrape_samples_scraped"), [Int(7), Int(1), Int(0)]);
    assert_eq!(values("scrape_series_added"), [Int(3), Int(0), Int(0)]);
    assert_eq!(values("depth"), [Int(3), Int(2), Stale]);
    assert_eq!(values("jobs_total"), [Int(9_007_199_254_740_993), Stale]);
    assert!(rows.iter().any(|r| r.series.name.as_ref() == "jobs_total"
        && r.series.kind
            == Kind::Sum {
                temporality: Temporality::Cumulative,
                monotonic: true
            }
        && r.series.labels["queue"] == "a"));
    assert!(
        matches!(values("latency").as_slice(),[SampleValue::Explicit(h),Stale] if h.bounds==[1.,2.] && h.bucket_counts==[2,3,1] && h.sum==Some(9.5))
    );
    assert!(rows.iter().all(|s| s.series.labels["target_id"] == "test"));
}

#[test]
fn scrape_caps_deadline_and_recovery() {
    let f = Fixture::new("scrape-caps");
    let http = f.target("max_wire_bytes=100\nmax_expanded_bytes=60\nmax_samples=1");
    let srv = f.start();
    let pull = Running(f.pull(&[]).spawn().unwrap());
    expose(&http, "a 1\nb 2\n");
    expose(&http, &" ".repeat(120));
    let mut encoder = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::fast());
    encoder.write_all(&[b' '; 200]).unwrap();
    let gzip = encoder.finish().unwrap();
    let mut stream = scrape(&http);
    write!(
        stream,
        "HTTP/1.1 200 OK\r\nContent-Encoding: gzip\r\nContent-Length: {}\r\n\r\n",
        gzip.len()
    )
    .unwrap();
    stream.write_all(&gzip).unwrap();
    let mut hung = scrape(&http);
    write!(hung, "HTTP/1.1 200 OK\r\nContent-Length: 6\r\n\r\na ").unwrap();
    expose(&http, "ok 1\n");
    let _pending = scrape(&http);
    drop(pull);
    drop(srv);
    let records = vela_fs::raw::read_raw(&f.0.join("data"), 0, u64::MAX).records;
    let up = records
        .iter()
        .filter(|r| r.sample.series.name.as_ref() == "up")
        .map(|r| r.sample.value.clone())
        .collect::<Vec<_>>();
    assert_eq!(up, [0, 0, 0, 0, 1].map(SampleValue::Int));
    for (name, expected) in [
        ("scrape_body_rejections", 2),
        ("scrape_sample_rejections", 1),
        ("scrape_target_errors", 1),
    ] {
        assert_eq!(
            records
                .iter()
                .filter(|r| r.sample.series.name.as_ref() == name && r.sample.value == Int(1))
                .count(),
            expected
        );
    }
    assert!(!records.iter().any(|r| r.sample.series.name.as_ref() == "a"));
}

#[test]
fn prometheus_preflight() {
    let f = Fixture::new("preflight");
    let path = f.0.join("pull.toml");
    let journal = fs::read_to_string(&path).unwrap();
    let _http = f.target("");
    let valid = fs::read_to_string(&path).unwrap();
    let target = &valid[valid.find("[[prometheus]]").unwrap()..];
    fs::write(&path, format!("{journal}\n{target}")).unwrap();
    expect_ok(&f.pull(&["check"]).output().unwrap());
    for bad in [
        valid.replace("200", "300"),
        valid.replace("127.0.0.1", "192.0.2.1"),
        valid.replace("/metrics", "/stats"),
        format!("{valid}{target}"),
        format!("{valid}secret='bad'"),
        format!("{valid}max_labels=0"),
        format!("{valid}max_series=9999999"),
    ] {
        fs::write(&path, bad).unwrap();
        assert!(!f.pull(&["check"]).output().unwrap().status.success());
    }
    assert!(!f.0.join("state").exists());
}

#[test]
fn metric_retry_after_then_partial_does_not_commit_membership() {
    let f = Fixture::new("metric-retry");
    let http = f.target("");
    let l = f.listener();
    let pull = Running(f.pull(&[]).spawn().unwrap());
    expose(&http, "depth 1\n");
    let post = "POST /v1/metrics";
    let stream = receive(&l, post);
    let start = Instant::now();
    reply(stream, 503, "Retry-After: 1\r\n", "{}");
    let epoch = EPOCH.repeat(2);
    reply(
        receive(&l, post),
        200,
        &format!("Vela-Metric-Position: {epoch}:10\r\n"),
        "{}",
    );
    assert!(start.elapsed() >= Duration::from_secs(1));
    for seq in [9, 10] {
        reply(
            receive(&l, "GET /stats"),
            200,
            "",
            &json!({"storage":{"raw_synced_through":{"epoch":epoch,"sequence":seq}}}).to_string(),
        );
    }
    reply(
        receive(&l, post),
        200,
        "",
        r#"{"partialSuccess":{"rejectedDataPoints":"1"}}"#,
    );
    let _pending = scrape(&http);
    drop(pull);
    assert!(l.accept().is_err());
    let data = fs::read(f.0.join("state/prometheus-test")).unwrap();
    let state: Value = serde_json::from_slice(&data[32..]).unwrap();
    assert_eq!(state[1]["members"], json!([]));
    assert!(state[1]["missed"].as_u64().unwrap() >= 3);
}

#[test]
fn interrupted_split_and_socket_outage_persist_gaps_without_replay() {
    use std::fmt::Write as _;
    let f = Fixture::new("split");
    let http = f.target("max_series=12000\nmax_samples=12000");
    let l = f.listener();
    let pull = Running(f.pull(&[]).spawn().unwrap());
    let mut body = String::new();
    for i in 0..11000 {
        writeln!(body, "load{{idx=\"{i}\"}} 1").unwrap();
    }
    expose(&http, &body);
    let epoch = EPOCH.repeat(2);
    let post = "POST /v1/metrics";
    for sequence in [12, 6012] {
        let (s, bytes) = request(&l, post);
        let json: Value = serde_json::from_slice(&bytes).unwrap();
        let n = json["resourceMetrics"][0]["scopeMetrics"][0]["metrics"]
            .as_array()
            .unwrap()
            .len();
        assert!(bytes.len() <= 1 << 20 && (1..=10000).contains(&n));
        reply(
            s,
            200,
            &format!("Vela-Metric-Position: {epoch}:{sequence}\r\n"),
            "{}",
        );
        reply(
            receive(&l, "GET /stats"),
            200,
            "",
            &json!({"storage":{"raw_synced_through":{"epoch":epoch,"sequence":sequence}}})
                .to_string(),
        );
    }
    let (pending, bytes) = request(&l, post);
    assert!(std::str::from_utf8(&bytes).unwrap().contains("\"load\""));
    drop(pull);
    drop(pending);
    drop(l);
    fs::remove_file(f.0.join("run/sock")).unwrap();
    fs::remove_dir(f.0.join("run")).unwrap();
    let pull = Running(f.pull(&[]).spawn().unwrap());
    expose(&http, "up 1\n");
    let _pending = scrape(&http);
    drop(pull);
    let srv = f.start();
    let pull = Running(f.pull(&[]).spawn().unwrap());
    expose(&http, "recovered 1\n");
    let _next = scrape(&http);
    drop(pull);
    drop(srv);
    let records = vela_fs::raw::read_raw(&f.0.join("data"), 0, u64::MAX).records;
    assert!(
        records
            .iter()
            .any(|r| r.sample.series.name.as_ref() == "scrape_gaps"
                && matches!(r.sample.value,Int(n) if n>=2))
    );
    assert!(records.iter().any(
        |r| r.sample.series.name.as_ref() == "scrape_target_errors" && r.sample.value == Int(1)
    ));
    assert!(
        !records
            .iter()
            .any(|r| r.sample.series.name.as_ref() == "load")
    );
}

#[test]
fn hung_target_does_not_block_other_targets_or_journal() {
    let f = Fixture::new("isolation");
    let path = f.0.join("pull.toml");
    let journal = fs::read_to_string(&path).unwrap();
    let fast = f.target("");
    let config = fs::read_to_string(&path).unwrap();
    let target = &config[config.find("[[prometheus]]").unwrap()..];
    let slow = TcpListener::bind("127.0.0.1:0").unwrap();
    slow.set_nonblocking(true).unwrap();
    // Start slow first and leave its response body open.
    fs::write(path,format!("{journal}\n[[prometheus]]\nid='slow'\nurl='http://{}/metrics'\ninterval_ms=1000\ntimeout_ms=900\n{target}",slow.local_addr().unwrap())).unwrap();
    let srv = f.start();
    let pull = Running(f.pull(&[]).spawn().unwrap());
    let _hung = scrape(&slow);
    // Drain requests which might have timed out before the slow tick.
    while fast.accept().is_ok() {}
    expose(&fast, "live 7\n");
    let _next = scrape(&fast);
    for _ in 0..500 {
        if f.state().contains("\"cursor\":\"a\"") {
            break;
        }
        sleep(Duration::from_millis(20));
    }
    assert!(f.state().contains("\"cursor\":\"a\""));
    drop(pull);
    drop(srv);
    assert!(
        vela_fs::raw::read_raw(&f.0.join("data"), 0, u64::MAX)
            .records
            .iter()
            .any(|r| r.sample.series.name.as_ref() == "live" && r.sample.value == Int(7))
    );
}

#[test]
fn probe_preflight_bounds_and_examples() {
    let f = Fixture::new("probe-check");
    let path = f.0.join("pull.toml");
    let good = include_str!("../../../../examples/pull-probes.toml");
    fs::write(&path, good).unwrap();
    expect_ok(&f.pull(&["check"]).output().unwrap());
    for (key, bad) in [
        ("worker.service", "--help"),
        ("127.0.0.1:8080", "host:0"),
        ("30000", "90"),
        ("4096", "65537"),
        ("5000\n\n[[probe]]", "31000\n\n[[probe]]"),
        ("expected_status", "unexpected_status"),
        ("180000", "1"),
        ("example.invalid:443", "-bad:443"),
    ] {
        let text = good.replace(key, bad);
        assert_ne!(text, good);
        fs::write(&path, text).unwrap();
        assert!(
            !f.pull(&["check"]).output().unwrap().status.success(),
            "{key}"
        );
    }
    let mut many = String::from("socket='/run/vela/pull.sock'\nstate_dir='/var/lib/vela-pull'\n");
    for i in 0..65 {
        write!(many,"[[probe]]\nid='id{i}'\nkind='dns'\ntarget='localhost'\ninterval_ms=2000\ntimeout_ms=200\n").unwrap();
    }
    fs::write(path, many).unwrap();
    assert!(!f.pull(&["check"]).output().unwrap().status.success());
}

#[test]
fn probes_emit_bounded_socket_gauges_and_timeout() {
    let f = Fixture::new("probe-run");
    let listener = f.listener();
    let tcp = TcpListener::bind("127.0.0.1:0").unwrap();
    let http = TcpListener::bind("127.0.0.1:0").unwrap();
    http.set_nonblocking(true).unwrap();
    let base = f.0.display();
    f.script(
        r#"if [ "$3" = "slow.service" ]; then exec sleep 30; fi
test "$*" = "is-active --quiet api.service""#,
    );
    let mut config = format!("socket='{base}/run/sock'\nstate_dir='{base}/state'\n");
    for (id, kind, target) in [
        (
            "web",
            "http",
            format!("http://{}/metrics", http.local_addr().unwrap()),
        ),
        (
            "large",
            "http",
            format!("http://{}/metrics", http.local_addr().unwrap()),
        ),
        ("tcp", "tcp", tcp.local_addr().unwrap().to_string()),
        ("unit", "systemd_unit", "api.service".to_owned()),
        ("slow", "systemd_unit", "slow.service".to_owned()),
        ("dns", "dns", "localhost".to_owned()),
    ] {
        write!(config,"[[probe]]\nid='{id}'\nkind='{kind}'\nservice='api'\ntarget='{target}'\ninterval_ms=10000\ntimeout_ms=800\n").unwrap();
        if kind == "systemd_unit" {
            writeln!(config, "systemctl='{base}/fake'").unwrap();
        }
        if id == "large" {
            config.push_str("max_body_bytes=1\n");
        }
    }
    fs::write(f.0.join("pull.toml"), config).unwrap();
    expect_ok(&f.pull(&["check"]).output().unwrap());
    let _running = Running(f.pull(&[]).spawn().unwrap());
    for _ in 0..2 {
        expose(&http, "OK");
    }
    let mut ids = std::collections::BTreeSet::new();
    for _ in 0..6 {
        let (_stream, body) = request(&listener, "POST /v1/metrics");
        let payload: Value = serde_json::from_slice(&body).unwrap();
        let m = &payload["resourceMetrics"][0]["scopeMetrics"][0]["metrics"];
        assert_eq!(m[0]["name"], "vela_probe_success");
        assert_eq!(m[1]["name"], "vela_probe_duration_seconds");
        let p = &m[0]["gauge"]["dataPoints"][0];
        let attrs = &p["attributes"];
        assert_eq!(attrs[0]["key"], "probe.id");
        assert_eq!(attrs[1]["key"], "probe.kind");
        assert_eq!(attrs[2]["value"]["stringValue"], "api");
        let id = attrs[0]["value"]["stringValue"].as_str().unwrap();
        assert!(ids.insert(id.to_owned()));
        assert_eq!(
            p["asDouble"],
            f64::from(!matches!(id, "large" | "slow")),
            "{id}"
        );
    }
}

#[test]
fn failed_probe_reaches_offline_status() {
    let f = Fixture::new("probe-health");
    f.script("exit 3");
    let base = f.0.display();
    fs::write(f.0.join("pull.toml"),format!("socket='{base}/run/sock'\nstate_dir='{base}/state'\n[[probe]]\nkind='systemd_unit'\nid='test'\ntarget='api.service'\nservice='api'\nsystemctl='{base}/fake'\ninterval_ms=2000\ntimeout_ms=500")).unwrap();
    let srv = f.start();
    let pull = Running(f.pull(&[]).spawn().unwrap());
    let deadline = Instant::now() + Duration::from_secs(8);
    let status = || {
        let out = Command::new(BIN)
            .current_dir(&f.0)
            .args(["status", "--service", "api", "--data-dir", "data", "--json"])
            .output()
            .unwrap();
        serde_json::from_slice::<Value>(&out.stdout).unwrap()
    };
    loop {
        sleep(Duration::from_millis(100));
        let result = status();
        if result["data"]["services"][0]["state"] == "unhealthy" {
            break;
        }
        assert!(Instant::now() < deadline, "{result}");
    }
    drop(pull);
    drop(srv);
    assert_eq!(status()["data"]["services"][0]["state"], "unhealthy");
}
