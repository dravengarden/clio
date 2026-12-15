//! Zero-daemon remote execution protocol (`clio exec`): line-delimited
//! `QueryV1` -> `ResultV1<Value>` over stdin/stdout or Unix domain sockets,
//! with `--hello` capability advertisement and `--policy <file>` read-only
//! enforcement (suitable for SSH `authorized_keys` `ForceCommand` sandboxing).

use crate::{QueryContext, execute_local_query};
use anyhow::{Context, Result, bail};
use clio_core::protocol::{
    HARD_MAX_RESULT_BYTES, PROTOCOL_VERSION, QueryBudget, QueryV1, ResultV1, StaticQuotaPolicy,
    TargetSelector,
};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::BTreeSet;
use std::io::{BufRead, BufReader, Read, Write};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

fn capable(query: &QueryV1, hello: &Value) -> bool {
    if matches!(query.operation.op_name(), "assertions" | "plan" | "compare") {
        let feature = format!("{}_v1", query.operation.op_name());
        return hello["features"]
            .as_array()
            .is_some_and(|v| v.iter().any(|s| s == &feature));
    }
    let (key, feature) = if query.operation.op_name() == "trace" {
        ("features", "trace_cursor_v1")
    } else {
        ("ops", "records")
    };
    hello[key]
        .as_array()
        .is_some_and(|v| v.iter().any(|s| s == feature))
}
pub const MAX_EXEC_REQUEST_BYTES: usize = 65_536;
pub const MAX_EXEC_RESPONSE_BYTES: usize = 512 * 1024;

pub const ALL_SUPPORTED_OPS: &[&str] = &[
    "status",
    "logs",
    "records",
    "assertions",
    "plan",
    "compare",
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

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExecHello {
    #[serde(default)]
    pub features: Vec<String>,
    pub proto: Vec<u8>,
    pub version: String,
    pub node: String,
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

/// Read-only sandbox policy loaded by `clio exec --policy <file>` (e.g. from
/// SSH `authorized_keys` `ForceCommand="clio exec --policy /etc/clio/read.toml"`).
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ExecPolicy {
    #[serde(default)]
    pub allow_artifact_evidence: bool,
    #[serde(skip)]
    pub artifact_root: Option<PathBuf>,
    pub tenant_id: Option<String>,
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
            tenant_id: None,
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
            allow_artifact_evidence: false,
            artifact_root: None,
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
        if policy
            .tenant_id
            .as_deref()
            .is_some_and(|s| !clio_core::batch::safe_id(s))
        {
            bail!("invalid tenant_id")
        }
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

    #[must_use]
    pub fn to_quota_policy(&self) -> StaticQuotaPolicy {
        StaticQuotaPolicy {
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
        }
    }

    #[must_use]
    pub fn hello(&self, version: &str) -> ExecHello {
        let ops = self
            .allowed_ops
            .clone()
            .unwrap_or_else(|| ALL_SUPPORTED_OPS.iter().map(|s| (*s).to_owned()).collect());
        ExecHello {
            features: [
                "trace_cursor_v1",
                "sum_exact_v1",
                "plan_v1",
                "compare_v1",
                "assertions_v1",
            ]
            .into_iter()
            .filter(|f| {
                f.starts_with("trace")
                    || f.starts_with("sum")
                    || ops.iter().any(|op| format!("{op}_v1") == *f)
            })
            .map(str::to_string)
            .collect(),
            proto: vec![PROTOCOL_VERSION],
            version: version.to_owned(),
            node: self.node.clone(),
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

/// Read one bounded JSON `QueryV1` from `reader`, enforce `policy`, execute
/// locally (refusing recursive remote fan-out from an exec leaf), and write
/// compact JSON `ResultV1<Value>` to `writer`.
pub fn serve_exec_once<R: Read, W: Write>(
    reader: R,
    mut writer: W,
    policy: &ExecPolicy,
    default_data_dir: Option<PathBuf>,
) -> Result<ResultV1<Value>> {
    let mut raw = Vec::new();
    BufReader::new(reader.take((MAX_EXEC_REQUEST_BYTES + 1) as u64))
        .read_until(b'\n', &mut raw)
        .context("read QueryV1 from stdin")?;
    if raw.len() > MAX_EXEC_REQUEST_BYTES {
        bail!("QueryV1 request exceeds max {MAX_EXEC_REQUEST_BYTES} bytes");
    }
    let trimmed = std::str::from_utf8(&raw)
        .context("QueryV1 request is not valid UTF-8")?
        .trim();
    if trimmed.is_empty() {
        bail!("empty QueryV1 request");
    }
    let mut query: QueryV1 = serde_json::from_str(trimmed).context("decode QueryV1 JSON")?;
    query.validate().map_err(|e| anyhow::anyhow!("{e}"))?;
    // Exec leaves execute locally only (single-level federation invariant).
    query.targets = TargetSelector::Local;
    query.tenant_id = None;

    let ctx = QueryContext {
        auth: crate::AuthContext::bind(
            policy.tenant_id.clone(),
            None,
            policy.clone(),
            None,
            crate::targets::TargetsConfig::default(),
        )
        .auth,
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
        policy: Box::new(policy.to_quota_policy()),
    };
    let result = execute_local_query(&query, &ctx)?;
    let line = serde_json::to_string(&result).context("encode ResultV1 JSON")?;
    writer.write_all(line.as_bytes())?;
    writer.write_all(b"\n")?;
    writer.flush()?;
    Ok(result)
}

/// Build the fixed argv for SSH remote `clio exec` with mandatory `BatchMode=yes`
/// and zero shell interpolation of query parameters.
#[must_use]
pub fn ssh_exec_argv(destination: &str, clio_bin: &str, connect_timeout_secs: u64) -> Vec<String> {
    vec![
        "-o".into(),
        "BatchMode=yes".into(),
        "-o".into(),
        format!("ConnectTimeout={}", connect_timeout_secs.max(1)),
        "-o".into(),
        "ServerAliveInterval=15".into(),
        "--".into(),
        destination.to_owned(),
        clio_bin.to_owned(),
        "exec".into(),
    ]
}

/// Execute `query` on a remote host via `ssh -o BatchMode=yes -- <dest> clio exec`
/// sending JSON over stdin and reading one bounded JSON `ResultV1` from stdout.
pub fn exec_remote_ssh(
    destination: &str,
    clio_bin: &str,
    query: &QueryV1,
    deadline: Duration,
) -> Result<ResultV1<Value>> {
    crate::targets::validate_ssh_destination(destination)?;
    let connect_secs = deadline.as_secs().clamp(1, 30);
    let args = ssh_exec_argv(destination, clio_bin, connect_secs);

    if query.operation.cursor().is_some()
        || matches!(query.operation.op_name(), "assertions" | "compare" | "plan")
    {
        let output = Command::new("ssh")
            .args(&args)
            .arg("--hello")
            .stdin(Stdio::null())
            .output()?;
        if !output.status.success() || !capable(query, &serde_json::from_slice(&output.stdout)?) {
            if matches!(query.operation.op_name(), "assertions" | "plan" | "compare") {
                bail!("unsupported_operation")
            }
            bail!("unsupported_cursor");
        }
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

/// Execute `query` against a local Unix socket speaking line-framed `QueryV1` -> `ResultV1`.
#[cfg(unix)]
pub fn exec_remote_unix(
    socket: &Path,
    query: &QueryV1,
    deadline: Duration,
) -> Result<ResultV1<Value>> {
    use std::os::unix::net::UnixStream;
    if query.operation.cursor().is_some()
        || matches!(query.operation.op_name(), "assertions" | "compare" | "plan")
    {
        if matches!(query.operation.op_name(), "assertions" | "plan" | "compare") {
            bail!("unsupported_operation")
        }
        bail!("unsupported_cursor");
    }

    let mut stream = UnixStream::connect(socket)
        .with_context(|| format!("connect unix query socket {}", socket.display()))?;
    stream.set_read_timeout(Some(deadline))?;
    stream.set_write_timeout(Some(deadline))?;

    let mut leaf_query = query.clone();
    leaf_query.targets = TargetSelector::Local;
    let payload = serde_json::to_vec(&leaf_query)?;
    stream.write_all(&payload)?;
    stream.write_all(b"\n")?;
    stream.flush()?;
    let _ = stream.shutdown(std::net::Shutdown::Write);

    let mut reader = BufReader::new(stream.take((MAX_EXEC_RESPONSE_BYTES + 1) as u64));
    let mut line = String::new();
    reader
        .read_line(&mut line)
        .map_err(|err| match err.kind() {
            std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut => {
                anyhow::anyhow!("unix target timed out")
            }
            _ => err.into(),
        })?;
    if line.len() > MAX_EXEC_RESPONSE_BYTES {
        bail!("unix target response exceeded {MAX_EXEC_RESPONSE_BYTES} bytes");
    }
    let result: ResultV1<Value> =
        serde_json::from_str(line.trim()).context("decode unix ResultV1 JSON")?;
    Ok(result)
}

pub fn exec_remote_http(
    origin: &str,
    bearer: Option<&Path>,
    query: &QueryV1,
    deadline: Duration,
) -> Result<ResultV1<Value>> {
    crate::targets::validate_origin(origin, bearer.is_some())?;
    let agent = ureq::Agent::config_builder()
        .proxy(None)
        .max_redirects(0)
        .timeout_global(Some(deadline))
        .build()
        .new_agent();
    if query.operation.cursor().is_some()
        || matches!(query.operation.op_name(), "assertions" | "compare" | "plan")
    {
        let mut get = agent.get(format!("{origin}/v1/capabilities"));
        if let Some(path) = bearer {
            get = get.header(
                "Authorization",
                format!("Bearer {}", crate::targets::token(path)?),
            );
        }
        let hello: Value = serde_json::from_slice(
            &get.call()?
                .body_mut()
                .with_config()
                .limit(65536)
                .read_to_vec()?,
        )?;
        if !capable(query, &hello) {
            if matches!(query.operation.op_name(), "assertions" | "plan" | "compare") {
                bail!("unsupported_operation")
            }
            bail!("unsupported_cursor");
        }
    }
    let mut req = agent.post(format!("{origin}/v1/query"));
    if let Some(path) = bearer {
        req = req.header(
            "Authorization",
            format!("Bearer {}", crate::targets::token(path)?),
        );
    }
    let mut leaf = query.clone();
    leaf.targets = TargetSelector::Local;
    let mut resp = req.send_json(&leaf)?;
    if resp.status() != 200 {
        bail!("query HTTP {}", resp.status())
    }
    let bytes = resp
        .body_mut()
        .with_config()
        .limit(u64::from(query.budget.max_bytes))
        .read_to_vec()?;
    let result: ResultV1<Value> = serde_json::from_slice(&bytes)?;
    if result.v != PROTOCOL_VERSION
        || result.op != query.operation.op_name()
        || !result.telemetry_untrusted
    {
        bail!("invalid query response")
    }
    Ok(result)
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
    use clio_core::protocol::{OperationV1, OutputEncoding, QueryDepth, TimeRange};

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
            tenant_id: None,
        };
        let input = serde_json::to_vec(&denied_query).unwrap();
        let mut out = Vec::new();
        let err = serve_exec_once(&input[..], &mut out, &policy, None).unwrap_err();
        assert!(err.to_string().contains("denied by policy"), "{err}");
    }

    #[test]
    fn ssh_argv_enforces_batch_mode_and_fixed_command() {
        let argv = ssh_exec_argv("ops@node-a.example", "clio", 5);
        assert!(argv.windows(2).any(|w| w == ["-o", "BatchMode=yes"]));
        assert_eq!(argv.last().map(String::as_str), Some("exec"));
        assert!(argv.contains(&"--".to_owned()));
    }
}

#[test]
fn trace_continuation_requires_explicit_feature() {
    let query:QueryV1=serde_json::from_value(serde_json::json!({"v":1,"operation":{"op":"trace","trace_id":"a".repeat(32),"cursor":"x"},"range":{"from_ms":1,"to_ms":2}})).unwrap();
    assert!(!capable(&query, &serde_json::json!({"ops":["trace"]})));
    assert!(capable(
        &query,
        &serde_json::json!(ExecPolicy::default().hello("1"))
    ));
}

#[test]
fn assertion_capability_negotiation() {
    for op in [
        serde_json::json!({"op":"assertions","mode":"lookup"}),
        serde_json::json!({"op":"plan","plan":{}}),
        serde_json::json!({"op":"compare","baseline":{"time_range":{"from_ms":0,"to_ms":1}},"candidate":{"time_range":{"from_ms":0,"to_ms":1}},"metric_fields":["a"]}),
    ] {
        let query: QueryV1 = serde_json::from_value(
            serde_json::json!({"v":1,"operation":op,"range":{"from_ms":0,"to_ms":1}}),
        )
        .unwrap();
        assert!(!capable(&query, &serde_json::json!({"ops":["records"]})));
        assert!(capable(
            &query,
            &serde_json::json!(ExecPolicy::default().hello("test"))
        ));
    }
}
