//! Zero-daemon remote execution protocol (`vela exec`): line-delimited
//! `QueryV1` -> `ResultV1<Value>` over stdin/stdout or Unix domain sockets,
//! with `--hello` capability advertisement and `--policy <file>` read-only
//! enforcement (suitable for SSH `authorized_keys` `ForceCommand` sandboxing).

use crate::QueryContext;
use anyhow::{Context, Result, bail};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::BTreeSet;
use std::io::{BufRead, BufReader, Read, Write};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};
use vela_core::protocol::{
    HARD_MAX_RESULT_BYTES, OperationV1, PROTOCOL_VERSION, QueryBudget, QueryV1,
    ReadAdmissionPolicy, ResultV1, TargetSelector,
};

/// Every capability a peer must advertise before it receives `query`, with
/// the typed refusal. Empty for queries any Phase 1 peer understands.
fn required(query: &QueryV1) -> Vec<(&'static str, &'static str)> {
    match &query.operation {
        OperationV1::Plan { .. } => vec![("plan_v1", "unsupported_operation")],
        // A continuation fence names the peer's canonical store and retention
        // watermark, so even page 1 needs a peer that negotiates cursors.
        OperationV1::Trace { .. } => vec![("trace_cursor_v1", "incompatible_peer")],
        OperationV1::Records { .. } => vec![("records_cursor_v1", "incompatible_peer")],
        _ => vec![],
    }
}
/// Fail closed on the first capability the peer does not advertise.
fn capable(query: &QueryV1, hello: &Value) -> Result<()> {
    if !hello["ops"]
        .as_array()
        .is_none_or(|v| v.iter().any(|s| s == query.operation.op_name()))
    {
        bail!("unsupported_operation")
    }
    for (feature, refusal) in required(query) {
        if !hello["features"]
            .as_array()
            .is_some_and(|v| v.iter().any(|s| s == feature))
        {
            bail!(refusal)
        }
    }
    Ok(())
}
pub const MAX_EXEC_REQUEST_BYTES: usize = 65_536;
pub const MAX_EXEC_RESPONSE_BYTES: usize = HARD_MAX_RESULT_BYTES as usize + 256 * 1024;

pub const ALL_SUPPORTED_OPS: &[&str] = &[
    "status",
    "logs",
    "records",
    "plan",
    "aggregate",
    "metrics",
    "trace",
    "errors.top",
    "errors.show",
    "errors.compare",
    "slow.top",
    "slow.show",
    "perf.compare",
    "episodes",
    "job",
];

/// Optional features a leaf negotiates in its hello.
pub const FEATURES: &[&str] = &[
    "plan_v1",
    "records_cursor_v1",
    "trace_cursor_v1",
    "sum_exact_v1",
];

/// First line a client sends on a `unix://` connection to negotiate before
/// sending its `QueryV1`.
pub const HELLO_REQUEST: &str = r#"{"hello":1}"#;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExecHello {
    #[serde(default)]
    pub features: Vec<String>,
    pub proto: Vec<u8>,
    pub version: String,
    pub node: String,
    /// Canonical identity of the store behind this policy.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub store_node_id: Option<String>,
    /// Newest effective time (ms) retention has removed from this store.
    #[serde(default)]
    pub pruned_through_ms: u64,
    pub ops: Vec<String>,
    pub limits: ExecLimits,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExecLimits {
    pub max_window_ms: u64,
    pub max_bytes: u32,
    pub max_rows: u32,
    pub max_groups: u32,
}

/// Read-only sandbox policy loaded by `vela exec --policy <file>` (e.g. from
/// SSH `authorized_keys` `ForceCommand="vela exec --policy /etc/vela/read.toml"`).
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ExecPolicy {
    #[serde(default = "default_version")]
    pub version: u8,
    #[serde(default = "default_node")]
    pub node: String,
    #[serde(default)]
    pub data_dir: Option<PathBuf>,
    #[serde(default)]
    pub sources: Option<PathBuf>,
    pub jobs: Option<PathBuf>,
    #[serde(default = "default_max_window_ms")]
    pub max_window_ms: u64,
    #[serde(default = "default_policy_max_bytes")]
    pub max_bytes: u32,
    #[serde(default = "default_policy_max_rows")]
    pub max_rows: u32,
    #[serde(default = "default_policy_max_groups")]
    pub max_groups: u32,
    #[serde(default)]
    pub allowed_ops: Option<Vec<String>>,
    /// Always true in remote read policy: untrusted remote callers cannot
    /// disable redaction or invoke arbitrary `command` sources.
    #[serde(default = "default_true")]
    pub force_redact: bool,
    #[serde(default)]
    pub allow_command_source: bool,
}

const fn default_version() -> u8 {
    1
}
fn default_node() -> String {
    "local".into()
}
const fn default_max_window_ms() -> u64 {
    86_400_000 // 24h
}
const fn default_policy_max_bytes() -> u32 {
    HARD_MAX_RESULT_BYTES
}
const fn default_policy_max_rows() -> u32 {
    200
}
const fn default_policy_max_groups() -> u32 {
    1_024
}
const fn default_true() -> bool {
    true
}

impl Default for ExecPolicy {
    fn default() -> Self {
        Self {
            version: 1,
            node: default_node(),
            data_dir: None,
            sources: None,
            jobs: None,
            max_window_ms: default_max_window_ms(),
            max_bytes: default_policy_max_bytes(),
            max_rows: default_policy_max_rows(),
            max_groups: default_policy_max_groups(),
            allowed_ops: None,
            force_redact: true,
            allow_command_source: false,
        }
    }
}

impl ExecPolicy {
    pub fn load_file(path: &Path) -> Result<Self> {
        let text = std::fs::read_to_string(path)
            .with_context(|| format!("read exec policy {}", path.display()))?;
        Self::parse_toml(&text)
    }

    pub fn parse_toml(text: &str) -> Result<Self> {
        let policy: Self = toml::from_str(text).context("parse exec policy TOML")?;
        if policy.version != 1 {
            bail!(
                "unsupported exec policy version {} (expected 1)",
                policy.version
            );
        }
        if !policy.force_redact {
            bail!("exec policy refuses `force_redact = false` for remote reads");
        }
        if policy.allow_command_source {
            bail!("exec policy refuses `allow_command_source = true` for remote reads");
        }
        if policy.max_window_ms == 0
            || policy.max_bytes < 256
            || policy.max_rows == 0
            || policy.max_groups == 0
        {
            bail!("exec policy limits must be positive (max_bytes >= 256)");
        }
        if let Some(ops) = &policy.allowed_ops {
            if ops.is_empty() {
                bail!("exec policy `allowed_ops` must not be empty");
            }
            for op in ops {
                if !ALL_SUPPORTED_OPS.contains(&op.as_str()) {
                    bail!("exec policy contains unsupported operation `{op}`");
                }
            }
        }
        Ok(policy)
    }

    /// The single-owner read-admission ceiling this policy enforces on every
    /// transport (stdio MCP, `vela exec`, SSH, and `unix://`).
    #[must_use]
    pub fn admission(&self) -> ReadAdmissionPolicy {
        ReadAdmissionPolicy {
            max_budget: QueryBudget {
                deadline_ms: 30_000,
                max_targets: 1,
                max_rows: self.max_rows,
                max_bytes: self.max_bytes.min(HARD_MAX_RESULT_BYTES),
                max_groups: self.max_groups,
            },
            allowed_ops: self
                .allowed_ops
                .as_ref()
                .map(|ops| ops.iter().cloned().collect::<BTreeSet<_>>()),
            max_window_ms: Some(self.max_window_ms),
            force_redact: self.force_redact,
        }
    }

    #[must_use]
    pub fn hello(&self, version: &str) -> ExecHello {
        let ops = self
            .allowed_ops
            .clone()
            .unwrap_or_else(|| ALL_SUPPORTED_OPS.iter().map(|s| (*s).to_owned()).collect());
        let fence = self
            .data_dir
            .as_deref()
            .filter(|d| d.is_dir())
            .and_then(|d| crate::pages::store_fence(d).ok());
        ExecHello {
            features: FEATURES
                .iter()
                .filter(|f| match **f {
                    "plan_v1" => ops.iter().any(|op| op == "plan"),
                    "records_cursor_v1" => ops.iter().any(|op| op == "records"),
                    "trace_cursor_v1" => ops.iter().any(|op| op == "trace"),
                    _ => true,
                })
                .map(|f| (*f).to_owned())
                .collect(),
            proto: vec![PROTOCOL_VERSION],
            version: version.to_owned(),
            node: self.node.clone(),
            pruned_through_ms: fence.as_ref().map_or(0, |f| f.1),
            store_node_id: fence.map(|f| f.0),
            ops,
            limits: ExecLimits {
                max_window_ms: self.max_window_ms,
                max_bytes: self.max_bytes.min(HARD_MAX_RESULT_BYTES),
                max_rows: self.max_rows,
                max_groups: self.max_groups,
            },
        }
    }
}

/// Build a local leaf `QueryContext` from an [`ExecPolicy`].
pub fn build_leaf_context(
    policy: &ExecPolicy,
    default_data_dir: Option<PathBuf>,
    limits: Option<vela_compute::Limits>,
) -> Result<QueryContext> {
    Ok(QueryContext {
        node_id: policy.node.clone(),
        jobs: policy
            .jobs
            .as_deref()
            .map(crate::jobs::load)
            .transpose()?
            .unwrap_or_default(),
        data_dir: policy.data_dir.clone().or(default_data_dir),
        dirs: Vec::new(),
        sources: policy.sources.clone(),
        targets: None,
        policy: policy.admission(),
        limits,
    })
}

/// Parse, validate, force `TargetSelector::Local`, and execute one `QueryV1`
/// JSON line against a local leaf `QueryContext`.
pub fn execute_exec_query_line(trimmed: &str, ctx: &QueryContext) -> Result<ResultV1<Value>> {
    let mut query: QueryV1 = serde_json::from_str(trimmed).context("decode QueryV1 JSON")?;
    query.validate().map_err(|e| anyhow::anyhow!("{e}"))?;
    // Exec leaves execute locally only (single-level federation invariant).
    query.targets = TargetSelector::Local;
    crate::execute_local_query(&query, ctx)
}

/// Read one bounded JSON `QueryV1` from `reader`, enforce `policy`, execute
/// locally (refusing recursive remote fan-out from an exec leaf), and write
/// compact JSON `ResultV1<Value>` to `writer`.
///
/// A first line equal to [`HELLO_REQUEST`] is answered with the policy's
/// hello before the query line is read (the `unix://` negotiation).
pub fn serve_exec_once<R: Read, W: Write>(
    reader: R,
    mut writer: W,
    policy: &ExecPolicy,
    default_data_dir: Option<PathBuf>,
) -> Result<ResultV1<Value>> {
    let mut reader = BufReader::new(reader);
    let mut trimmed = read_request(&mut reader)?;
    if trimmed == HELLO_REQUEST {
        let mut leaf = policy.clone();
        leaf.data_dir = leaf.data_dir.or_else(|| default_data_dir.clone());
        let hello = serde_json::to_string(&leaf.hello(env!("CARGO_PKG_VERSION")))?;
        writer.write_all(hello.as_bytes())?;
        writer.write_all(b"\n")?;
        writer.flush()?;
        trimmed = read_request(&mut reader)?;
    }
    let ctx = build_leaf_context(policy, default_data_dir, None)?;
    let result = execute_exec_query_line(&trimmed, &ctx)?;
    let line = serde_json::to_string(&result).context("encode ResultV1 JSON")?;
    writer.write_all(line.as_bytes())?;
    writer.write_all(b"\n")?;
    writer.flush()?;
    Ok(result)
}

/// Serve a persistent multi-request line-framed `QueryV1` -> `ResultV1` stream
/// until clean EOF. Accepts optional [`HELLO_REQUEST`] frames and arbitrarily
/// many `QueryV1` requests over the same connection, enforcing
/// [`MAX_EXEC_REQUEST_BYTES`], `TargetSelector::Local`, and `policy`.
///
/// Malformed JSON, validation failures, and policy denials within framing
/// bounds return a structured `{"error":"..."}` JSON line without panicking.
/// Returns the number of queries answered before EOF.
pub fn serve_exec_stream<R: Read, W: Write>(
    reader: R,
    mut writer: W,
    policy: &ExecPolicy,
    default_data_dir: Option<PathBuf>,
    limits: Option<vela_compute::Limits>,
) -> Result<usize> {
    let ctx = build_leaf_context(policy, default_data_dir.clone(), limits)?;
    let mut leaf = policy.clone();
    leaf.data_dir = leaf.data_dir.or(default_data_dir);

    let mut reader = BufReader::new(reader);
    let mut served = 0_usize;
    loop {
        let Some(trimmed) = read_request_opt(&mut reader)? else {
            return Ok(served);
        };
        if trimmed == HELLO_REQUEST {
            let hello = serde_json::to_string(&leaf.hello(env!("CARGO_PKG_VERSION")))?;
            writer.write_all(hello.as_bytes())?;
            writer.write_all(b"\n")?;
            writer.flush()?;
            continue;
        }
        let line = match execute_exec_query_line(&trimmed, &ctx) {
            Ok(result) => {
                served += 1;
                serde_json::to_string(&result).context("encode ResultV1 JSON")?
            }
            Err(err) => serde_json::json!({ "error": err.to_string() }).to_string(),
        };
        writer.write_all(line.as_bytes())?;
        writer.write_all(b"\n")?;
        writer.flush()?;
    }
}

fn read_request_opt(reader: &mut impl BufRead) -> Result<Option<String>> {
    let mut raw = Vec::new();
    let n = reader
        .take((MAX_EXEC_REQUEST_BYTES + 1) as u64)
        .read_until(b'\n', &mut raw)
        .context("read QueryV1 from stream")?;
    if n == 0 {
        return Ok(None);
    }
    if raw.len() > MAX_EXEC_REQUEST_BYTES {
        bail!("QueryV1 request exceeds max {MAX_EXEC_REQUEST_BYTES} bytes");
    }
    let trimmed = std::str::from_utf8(&raw)
        .context("QueryV1 request is not valid UTF-8")?
        .trim();
    if trimmed.is_empty() {
        bail!("empty QueryV1 request");
    }
    Ok(Some(trimmed.to_owned()))
}

fn read_request(reader: &mut impl BufRead) -> Result<String> {
    read_request_opt(reader)?.ok_or_else(|| anyhow::anyhow!("empty QueryV1 request"))
}

/// Build the fixed argv for SSH remote `vela exec` with mandatory `BatchMode=yes`
/// and zero shell interpolation of query parameters.
#[must_use]
pub fn ssh_exec_argv(destination: &str, vela_bin: &str, connect_timeout_secs: u64) -> Vec<String> {
    vec![
        "-o".into(),
        "BatchMode=yes".into(),
        "-o".into(),
        format!("ConnectTimeout={}", connect_timeout_secs.max(1)),
        "-o".into(),
        "ServerAliveInterval=15".into(),
        "--".into(),
        destination.to_owned(),
        vela_bin.to_owned(),
        "exec".into(),
    ]
}

/// Execute `query` on a remote host via `ssh -o BatchMode=yes -- <dest> vela exec`
/// sending JSON over stdin and reading one bounded JSON `ResultV1` from stdout.
pub fn exec_remote_ssh(
    destination: &str,
    vela_bin: &str,
    query: &QueryV1,
    deadline: Duration,
) -> Result<ResultV1<Value>> {
    crate::targets::validate_ssh_destination(destination)?;
    let connect_secs = deadline.as_secs().clamp(1, 30);
    let args = ssh_exec_argv(destination, vela_bin, connect_secs);

    if !required(query).is_empty() {
        let hello = ssh_hello(&args)?;
        capable(query, &hello)?;
    }
    let mut leaf_query = query.clone();
    leaf_query.targets = TargetSelector::Local;
    let payload = serde_json::to_vec(&leaf_query).context("serialize QueryV1 for SSH")?;

    let mut child = Command::new("ssh")
        .args(&args)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .with_context(|| format!("spawn ssh to {destination}"))?;

    // Drain both pipes while ssh is running. A valid response can exceed the
    // kernel pipe capacity. The deadline also covers a blocked stdin write.
    let mut stdin = child.stdin.take().context("missing ssh stdin")?;
    let stdout = child.stdout.take().context("missing ssh stdout")?;
    let stderr = child.stderr.take().context("missing ssh stderr")?;
    let writer = std::thread::spawn(move || -> std::io::Result<()> {
        stdin.write_all(&payload)?;
        stdin.write_all(b"\n")
    });
    let read = |reader: Box<dyn Read + Send>, limit: u64| {
        std::thread::spawn(move || -> std::io::Result<Vec<u8>> {
            let mut buf = Vec::new();
            reader.take(limit).read_to_end(&mut buf)?;
            Ok(buf)
        })
    };
    let output = read(Box::new(stdout), (MAX_EXEC_RESPONSE_BYTES + 1) as u64);
    let errors = read(Box::new(stderr), 4096);
    let start = Instant::now();
    let status = loop {
        if let Some(status) = child.try_wait().context("poll ssh child")?
            && writer.is_finished()
            && output.is_finished()
            && errors.is_finished()
        {
            break status;
        }
        if start.elapsed() >= deadline {
            let _ = child.kill();
            let _ = child.wait();
            bail!(
                "ssh target `{destination}` timed out after {}ms",
                deadline.as_millis()
            );
        }
        std::thread::sleep(Duration::from_millis(20));
    };

    writer.join().ok().context("ssh writer failed")??;
    let stdout_buf = output.join().ok().context("ssh stdout failed")??;
    let stderr_buf = errors.join().ok().context("ssh stderr failed")??;
    if stdout_buf.len() > MAX_EXEC_RESPONSE_BYTES {
        bail!("ssh target `{destination}` response exceeded {MAX_EXEC_RESPONSE_BYTES} bytes");
    }
    // Exit codes 0 (complete) and 3 (partial/unverified) both emit a valid ResultV1.
    let code = status.code().unwrap_or(1);
    if !matches!(code, 0 | 3) {
        let err = String::from_utf8_lossy(&stderr_buf).trim().to_owned();
        bail!("ssh target `{destination}` failed (exit {code}): {err}");
    }
    let text = std::str::from_utf8(&stdout_buf).context("remote ResultV1 is not UTF-8")?;
    let result: ResultV1<Value> =
        serde_json::from_str(text.trim()).context("decode remote ResultV1 JSON")?;
    Ok(result)
}

/// Reusable persistent `unix://` client that negotiates [`HELLO_REQUEST`] once
/// on connect and reuses the open Unix stream across sequential queries,
/// reconnecting once on broken pipe or EOF (remaining compatible with
/// single-request servers such as [`serve_exec_once`]).
#[cfg(unix)]
pub struct UnixExecClient {
    socket: PathBuf,
    hello: Value,
    stream: Option<BufReader<std::os::unix::net::UnixStream>>,
}

#[cfg(unix)]
impl UnixExecClient {
    /// Connect to `socket` and negotiate capabilities via [`HELLO_REQUEST`].
    pub fn connect(socket: impl Into<PathBuf>, deadline: Duration) -> Result<Self> {
        let socket = socket.into();
        let (hello, stream) = unix_hello(&socket, deadline)?;
        Ok(Self {
            socket,
            hello,
            stream: Some(stream),
        })
    }

    /// Negotiated `ExecHello` payload advertised by the peer.
    #[must_use]
    pub fn hello(&self) -> &Value {
        &self.hello
    }

    /// Execute `query` over the persistent connection, reconnecting once if the
    /// peer closed the previous connection (e.g. a single-request server or restart).
    pub fn execute(&mut self, query: &QueryV1, deadline: Duration) -> Result<ResultV1<Value>> {
        let start = Instant::now();
        capable(query, &self.hello)?;
        let mut leaf_query = query.clone();
        leaf_query.targets = TargetSelector::Local;
        let payload = serde_json::to_vec(&leaf_query)?;

        for attempt in 0..2 {
            let remaining = deadline
                .checked_sub(start.elapsed())
                .filter(|d| !d.is_zero())
                .ok_or_else(|| anyhow::anyhow!("unix target timed out"))?;
            if self.stream.is_none() {
                let (hello, stream) = unix_hello(&self.socket, remaining)?;
                self.hello = hello;
                self.stream = Some(stream);
                capable(query, &self.hello)?;
            }
            let remaining = deadline
                .checked_sub(start.elapsed())
                .filter(|d| !d.is_zero())
                .ok_or_else(|| anyhow::anyhow!("unix target timed out"))?;
            let stream = self.stream.as_mut().expect("stream initialized");
            stream.get_ref().set_read_timeout(Some(remaining))?;
            stream.get_ref().set_write_timeout(Some(remaining))?;

            let write_res = {
                let out = stream.get_mut();
                out.write_all(&payload)
                    .and_then(|()| out.write_all(b"\n"))
                    .and_then(|()| out.flush())
            };
            let line = match write_res {
                Ok(()) => match read_line_raw(stream, MAX_EXEC_RESPONSE_BYTES) {
                    Ok(line) if !line.trim().is_empty() => line,
                    Ok(_) if attempt == 0 => {
                        self.stream = None;
                        continue;
                    }
                    Ok(_) => bail!("unix target closed connection before responding"),
                    Err(err) if attempt == 0 && is_reconnectable_io(&err) => {
                        self.stream = None;
                        continue;
                    }
                    Err(err) => return Err(err),
                },
                Err(err) if attempt == 0 && is_reconnectable_err_kind(err.kind()) => {
                    self.stream = None;
                    continue;
                }
                Err(err) => return Err(err.into()),
            };
            return decode_unix_response(&line);
        }
        bail!("unix target closed connection")
    }
}

#[cfg(unix)]
fn is_reconnectable_err_kind(kind: std::io::ErrorKind) -> bool {
    matches!(
        kind,
        std::io::ErrorKind::BrokenPipe
            | std::io::ErrorKind::ConnectionReset
            | std::io::ErrorKind::UnexpectedEof
            | std::io::ErrorKind::ConnectionAborted
    )
}

#[cfg(unix)]
fn is_reconnectable_io(err: &anyhow::Error) -> bool {
    err.downcast_ref::<std::io::Error>()
        .is_some_and(|e| is_reconnectable_err_kind(e.kind()))
}

#[cfg(unix)]
fn decode_unix_response(line: &str) -> Result<ResultV1<Value>> {
    let trimmed = line.trim();
    match serde_json::from_str::<ResultV1<Value>>(trimmed) {
        Ok(res) => Ok(res),
        Err(parse_err) => {
            if let Ok(val) = serde_json::from_str::<Value>(trimmed)
                && let Some(msg) = val.get("error").and_then(Value::as_str)
            {
                bail!("{msg}");
            }
            Err(parse_err).context("decode unix ResultV1 JSON")
        }
    }
}

/// Execute `query` against a local Unix socket speaking line-framed
/// `QueryV1` -> `ResultV1`, after the same versioned hello negotiation as
/// `ssh://` (operations, features, canonical `node_id`, and limits).
#[cfg(unix)]
pub fn exec_remote_unix(
    socket: &Path,
    query: &QueryV1,
    deadline: Duration,
) -> Result<ResultV1<Value>> {
    let start = Instant::now();
    let (hello, mut stream) = unix_hello(socket, deadline)?;
    capable(query, &hello)?;
    let remaining = deadline
        .checked_sub(start.elapsed())
        .filter(|d| !d.is_zero())
        .ok_or_else(|| anyhow::anyhow!("unix target timed out"))?;
    stream.get_ref().set_read_timeout(Some(remaining))?;
    stream.get_ref().set_write_timeout(Some(remaining))?;

    let mut leaf_query = query.clone();
    leaf_query.targets = TargetSelector::Local;
    let payload = serde_json::to_vec(&leaf_query)?;
    let out = stream.get_mut();
    out.write_all(&payload)?;
    out.write_all(b"\n")?;
    out.flush()?;
    let _ = out.shutdown(std::net::Shutdown::Write);

    let line = read_line(&mut stream, MAX_EXEC_RESPONSE_BYTES)?;
    decode_unix_response(&line)
}

/// Connect and negotiate. The connection stays open for the query.
#[cfg(unix)]
fn unix_hello(
    socket: &Path,
    deadline: Duration,
) -> Result<(Value, BufReader<std::os::unix::net::UnixStream>)> {
    use std::os::unix::net::UnixStream;
    let mut stream = UnixStream::connect(socket)
        .with_context(|| format!("connect unix query socket {}", socket.display()))?;
    stream.set_read_timeout(Some(deadline))?;
    stream.set_write_timeout(Some(deadline))?;
    stream.write_all(HELLO_REQUEST.as_bytes())?;
    stream.write_all(b"\n")?;
    stream.flush()?;
    let mut reader = BufReader::new(stream);
    let line = read_line(&mut reader, 65_536)?;
    let hello: Value = serde_json::from_str(line.trim()).context("decode unix hello")?;
    if !hello["proto"].as_array().is_some_and(|v| {
        v.iter()
            .any(|p| p.as_u64() == Some(u64::from(PROTOCOL_VERSION)))
    }) {
        bail!("incompatible_peer")
    }
    Ok((hello, reader))
}

#[cfg(unix)]
fn read_line_raw(reader: &mut impl BufRead, limit: usize) -> Result<String> {
    let mut line = String::new();
    reader
        .take((limit + 1) as u64)
        .read_line(&mut line)
        .map_err(|err| match err.kind() {
            std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut => {
                anyhow::anyhow!("unix target timed out")
            }
            _ => err.into(),
        })?;
    if line.len() > limit {
        bail!("unix target response exceeded {limit} bytes");
    }
    Ok(line)
}

#[cfg(unix)]
fn read_line(reader: &mut impl BufRead, limit: usize) -> Result<String> {
    read_line_raw(reader, limit)
}

/// Ask a remote leaf which store it reads and how far its retention reached.
/// `None` is unverifiable.
pub(crate) fn store_fence(
    via: &crate::targets::Transport,
    deadline: Duration,
) -> Option<(String, u64)> {
    use crate::targets::Transport;
    let hello = match via {
        Transport::Ssh {
            destination,
            vela_bin,
        } => {
            crate::targets::validate_ssh_destination(destination).ok()?;
            let connect_secs = deadline.as_secs().clamp(1, 30);
            ssh_hello(&ssh_exec_argv(destination, vela_bin, connect_secs)).ok()?
        }
        #[cfg(unix)]
        Transport::Unix { socket } => unix_hello(socket, deadline).ok()?.0,
        _ => return None,
    };
    let node = hello["store_node_id"]
        .as_str()
        .filter(|s| !s.is_empty())?
        .to_owned();
    Some((node, hello["pruned_through_ms"].as_u64().unwrap_or(0)))
}
fn ssh_hello(args: &[String]) -> Result<Value> {
    let output = Command::new("ssh")
        .args(args)
        .arg("--hello")
        .stdin(Stdio::null())
        .output()?;
    // An older peer may not know `--hello`; that is also a refusal.
    Ok(if output.status.success() {
        serde_json::from_slice(&output.stdout)?
    } else {
        Value::Null
    })
}

#[cfg(not(unix))]
pub fn exec_remote_unix(
    socket: &Path,
    _query: &QueryV1,
    _deadline: Duration,
) -> Result<ResultV1<Value>> {
    bail!(
        "unix query socket {} is unsupported on this platform",
        socket.display()
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use vela_core::protocol::{OperationV1, OutputEncoding, QueryDepth, TimeRange};

    #[test]
    fn exec_policy_rejects_unsafe_options_and_enforces_allowed_ops() {
        assert!(ExecPolicy::parse_toml("version = 1\nforce_redact = false\n").is_err());
        assert!(ExecPolicy::parse_toml("version = 1\nallow_command_source = true\n").is_err());

        let policy = ExecPolicy::parse_toml(
            r#"
version = 1
node = "edge-1"
max_window_ms = 900000
max_bytes = 8192
max_rows = 20
allowed_ops = ["status", "errors.top"]
"#,
        )
        .unwrap();
        let hello = policy.hello("0.3.0");
        assert_eq!(hello.proto, vec![1]);
        assert_eq!(hello.node, "edge-1");
        assert_eq!(hello.ops, vec!["status", "errors.top"]);

        // Denied operation fails cleanly over stdio without panic.
        let denied_query = QueryV1 {
            v: 1,
            operation: OperationV1::Logs {
                service: None,
                level: None,
                contains: None,
                filter: None,
            },
            targets: TargetSelector::Local,
            range: TimeRange {
                from_ms: 1_000,
                to_ms: 2_000,
            },
            depth: QueryDepth::Summary,
            budget: QueryBudget::default(),
            encoding: OutputEncoding::Objects,
        };
        let input = serde_json::to_vec(&denied_query).unwrap();
        let mut out = Vec::new();
        let err = serve_exec_once(&input[..], &mut out, &policy, None).unwrap_err();
        assert!(err.to_string().contains("denied by policy"), "{err}");
    }

    #[test]
    fn ssh_argv_enforces_batch_mode_and_fixed_command() {
        let argv = ssh_exec_argv("ops@node-a.example", "vela", 5);
        assert!(argv.windows(2).any(|w| w == ["-o", "BatchMode=yes"]));
        assert_eq!(argv.last().map(String::as_str), Some("exec"));
        assert!(argv.contains(&"--".to_owned()));
    }
}

#[test]
fn trace_continuation_requires_explicit_feature() {
    let hello = serde_json::json!(ExecPolicy::default().hello("test"));
    for (op, refusal) in [
        (
            serde_json::json!({"op":"trace","trace_id":"a".repeat(32),"cursor":"x"}),
            "incompatible_peer",
        ),
        (serde_json::json!({"op":"records"}), "incompatible_peer"),
        (
            serde_json::json!({"op":"plan","plan":{}}),
            "unsupported_operation",
        ),
    ] {
        let query: QueryV1 = serde_json::from_value(
            serde_json::json!({"v":1,"operation":op,"range":{"from_ms":0,"to_ms":1}}),
        )
        .unwrap();
        let old = serde_json::json!({"ops":["trace","records","plan"]});
        assert_eq!(capable(&query, &old).unwrap_err().to_string(), refusal);
        assert!(capable(&query, &hello).is_ok());
    }
    let features = hello["features"].as_array().unwrap();
    for f in FEATURES {
        assert!(features.iter().any(|v| v == f), "{f}");
    }
    for retired in [
        "assertions_v1",
        "compare_v1",
        "snapshot_v1",
        "assertion_joins_v1",
    ] {
        assert!(!features.iter().any(|v| v == retired));
    }
    let narrow = ExecPolicy::parse_toml("version = 1\nallowed_ops = [\"status\"]\n").unwrap();
    assert!(
        narrow
            .hello("t")
            .features
            .iter()
            .all(|f| f == "sum_exact_v1")
    );
    for retired in ["assertions", "compare"] {
        assert!(
            ExecPolicy::parse_toml(&format!("version = 1\nallowed_ops = [\"{retired}\"]\n"))
                .is_err()
        );
    }
    assert!(ExecPolicy::parse_toml("version = 1\ntenant_id = \"a\"\n").is_err());
}

#[cfg(unix)]
#[test]
fn unix_transport_negotiates_hello_then_answers() {
    use std::os::unix::net::UnixListener;
    let dir = std::env::temp_dir().join(format!("vela-unix-hello-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(dir.join("data/logs")).unwrap();
    let socket = dir.join("q.sock");
    let listener = UnixListener::bind(&socket).unwrap();
    let policy = ExecPolicy {
        node: "leaf".into(),
        data_dir: Some(dir.join("data")),
        allowed_ops: Some(vec!["status".into(), "records".into()]),
        ..ExecPolicy::default()
    };
    let serve = |policy: ExecPolicy| {
        let (conn, _) = listener.accept().unwrap();
        let _ = serve_exec_once(conn.try_clone().unwrap(), conn, &policy, None);
    };
    let query = |op: Value| -> QueryV1 {
        serde_json::from_value(
            serde_json::json!({"v":1,"operation":op,"range":{"from_ms":0,"to_ms":1000}}),
        )
        .unwrap()
    };
    std::thread::scope(|s| {
        let p = policy.clone();
        s.spawn(move || serve(p));
        let r = exec_remote_unix(
            &socket,
            &query(serde_json::json!({"op":"records"})),
            Duration::from_secs(5),
        )
        .unwrap();
        assert_eq!(r.op, "records");
    });
    std::thread::scope(|s| {
        let p = policy.clone();
        s.spawn(move || serve(p));
        // The peer does not advertise `plan`: refused before the query is sent.
        let err = exec_remote_unix(
            &socket,
            &query(serde_json::json!({"op":"plan","plan":{}})),
            Duration::from_secs(5),
        )
        .unwrap_err();
        assert_eq!(err.to_string(), "unsupported_operation");
    });
    std::thread::scope(|s| {
        let p = policy.clone();
        s.spawn(move || serve(p));
        let (node, pruned) = store_fence(
            &crate::targets::Transport::Unix {
                socket: socket.clone(),
            },
            Duration::from_secs(5),
        )
        .unwrap();
        assert_eq!(node, vela_fs::node_id::resolve(&dir.join("data")).unwrap());
        assert_eq!(pruned, 0);
    });
    let _ = std::fs::remove_dir_all(&dir);
}

#[cfg(unix)]
#[test]
fn persistent_exec_stream_and_unix_client_reuse_and_reconnect() {
    use std::os::unix::net::UnixListener;
    use std::sync::atomic::{AtomicUsize, Ordering};

    let dir = std::env::temp_dir().join(format!("vela-unix-persist-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(dir.join("data/logs")).unwrap();
    let socket = dir.join("q.sock");
    let listener = UnixListener::bind(&socket).unwrap();
    let policy = ExecPolicy {
        node: "leaf".into(),
        data_dir: Some(dir.join("data")),
        allowed_ops: Some(vec!["status".into(), "records".into()]),
        ..ExecPolicy::default()
    };
    let query = |op: Value| -> QueryV1 {
        serde_json::from_value(
            serde_json::json!({"v":1,"operation":op,"range":{"from_ms":0,"to_ms":1000}}),
        )
        .unwrap()
    };

    // 1) Persistent server: 3 sequential queries reuse a single accepted connection.
    let accepts = AtomicUsize::new(0);
    std::thread::scope(|s| {
        let p = policy.clone();
        let accepts_ref = &accepts;
        let listener_ref = &listener;
        s.spawn(move || {
            let (conn, _) = listener_ref.accept().unwrap();
            accepts_ref.fetch_add(1, Ordering::SeqCst);
            let served =
                serve_exec_stream(conn.try_clone().unwrap(), conn, &p, None, None).unwrap();
            assert_eq!(served, 3);
        });
        let mut client = UnixExecClient::connect(&socket, Duration::from_secs(5)).unwrap();
        assert_eq!(client.hello()["node"], "leaf");
        for _ in 0..3 {
            let res = client
                .execute(
                    &query(serde_json::json!({"op":"records"})),
                    Duration::from_secs(5),
                )
                .unwrap();
            assert_eq!(res.op, "records");
        }
        // Capability refusal happens client-side without tearing down the connection.
        let err = client
            .execute(
                &query(serde_json::json!({"op":"plan","plan":{}})),
                Duration::from_secs(5),
            )
            .unwrap_err();
        assert_eq!(err.to_string(), "unsupported_operation");
        drop(client);
    });
    assert_eq!(accepts.load(Ordering::SeqCst), 1);

    // 2) Single-request server (`serve_exec_once`): client transparently reconnects once.
    let oneshot_accepts = AtomicUsize::new(0);
    std::thread::scope(|s| {
        let p = policy.clone();
        let accepts_ref = &oneshot_accepts;
        let listener_ref = &listener;
        s.spawn(move || {
            for _ in 0..2 {
                let (conn, _) = listener_ref.accept().unwrap();
                accepts_ref.fetch_add(1, Ordering::SeqCst);
                let _ = serve_exec_once(conn.try_clone().unwrap(), conn, &p, None);
            }
        });
        let mut client = UnixExecClient::connect(&socket, Duration::from_secs(5)).unwrap();
        let r1 = client
            .execute(
                &query(serde_json::json!({"op":"status"})),
                Duration::from_secs(5),
            )
            .unwrap();
        assert_eq!(r1.op, "status");
        let r2 = client
            .execute(
                &query(serde_json::json!({"op":"records"})),
                Duration::from_secs(5),
            )
            .unwrap();
        assert_eq!(r2.op, "records");
    });
    assert_eq!(oneshot_accepts.load(Ordering::SeqCst), 2);

    // 3) Malformed JSON and denied ops on persistent stream return structured JSON errors without panicking.
    let mut input = String::new();
    input.push_str(HELLO_REQUEST);
    input.push('\n');
    input.push_str("{not-json\n");
    input.push_str(
        &serde_json::json!({"v":1,"operation":{"op":"logs"},"range":{"from_ms":0,"to_ms":1000}})
            .to_string(),
    );
    input.push('\n');
    input.push_str(
        &serde_json::json!({"v":1,"operation":{"op":"status"},"range":{"from_ms":0,"to_ms":1000}})
            .to_string(),
    );
    input.push('\n');
    let mut out = Vec::new();
    let served = serve_exec_stream(input.as_bytes(), &mut out, &policy, None, None).unwrap();
    assert_eq!(served, 1);
    let lines: Vec<Value> = String::from_utf8(out)
        .unwrap()
        .lines()
        .map(|l| serde_json::from_str(l).unwrap())
        .collect();
    assert_eq!(lines.len(), 4);
    assert_eq!(lines[0]["node"], "leaf");
    assert!(
        lines[1]["error"]
            .as_str()
            .unwrap()
            .contains("decode QueryV1")
    );
    assert!(
        lines[2]["error"]
            .as_str()
            .unwrap()
            .contains("denied by policy")
    );
    assert_eq!(lines[3]["op"], "status");

    let _ = std::fs::remove_dir_all(&dir);
}
