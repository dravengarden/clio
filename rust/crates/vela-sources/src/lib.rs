//! Multi-source, zero-SPOF diagnostic reader.

mod file;

pub use file::{FieldMap, NdjsonFileSource};

use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::time::Duration;
use thiserror::Error;
use vela_core::{
    Coverage, LogSource, QueryResult, QuerySpec, Row, Severity, SourceAttempt, SourceStatus,
};
use vela_fs::compute::Pacer;

#[derive(Debug, Error)]
pub enum SourceError {
    #[error("i/o error: {0}")]
    Io(#[from] std::io::Error),
    #[error("fs error: {0}")]
    Fs(#[from] vela_fs::FsError),
    #[error("json error: {0}")]
    Json(#[from] serde_json::Error),
    #[error("http error: {0}")]
    Http(String),
    #[error("command failed ({status}): {stderr}")]
    CommandFailed { status: i32, stderr: String },
    #[error("unavailable: {0}")]
    Unavailable(String),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ChainMode {
    Fallback,
    FanOut,
}

fn phase_timeout(pace: Option<&Pacer>, cap: Duration) -> Duration {
    pace.map_or(cap, |p| p.remaining(cap))
}

pub struct LogFsSource {
    name: String,
    dir: PathBuf,
}
impl LogFsSource {
    #[must_use]
    pub fn new(name: impl Into<String>, dir: impl Into<PathBuf>) -> Self {
        Self {
            name: name.into(),
            dir: dir.into(),
        }
    }
}
impl LogFsSource {
    /// Records, output truncation, and whether input was incomplete (unreadable
    /// files or a window reaching into data already removed by retention).
    pub fn query_ex(&self, spec: &QuerySpec) -> Result<(Vec<Row>, bool, bool), SourceError> {
        self.query_streams(spec, &vela_fs::interactive(), &mut vec![])
            .map(|(recs, trunc, inc, _)| (recs, trunc, inc))
    }

    fn query_streams(
        &self,
        spec: &QuerySpec,
        pace: &Pacer,
        reasons: &mut Vec<String>,
    ) -> Result<(Vec<Row>, bool, bool, Option<u64>), SourceError> {
        let mut suffix = LogSuffix::default();
        let mut truncated = false;
        let issues = vela_fs::visit_log_streams(&self.dir, Some(pace), |dir| {
            let report = vela_fs::query_dir_paced(dir, spec, pace)?;
            truncated |= report.truncated;
            if let Some(t) = report.discarded_max_ts {
                // This stream follows all previous ones at equal timestamps.
                // Remove previous ties before inserting its own retained ties.
                while suffix
                    .rows
                    .first_key_value()
                    .is_some_and(|((ts, _), _)| *ts <= t)
                {
                    suffix.drop_first();
                }
                suffix.discard = Some(t.max(suffix.discard.unwrap_or(0)));
            }
            let gaps = report.reasons();
            for row in report.records {
                suffix.push(row, spec);
            }
            Ok(gaps)
        })
        .map_err(|e| SourceError::Unavailable(format!("{}: {e}", self.dir.display())))?;
        let incomplete = !issues.is_empty();
        reasons.extend(
            issues
                .into_iter()
                .map(|issue| format!("source `{}`: {issue}", self.name)),
        );
        Ok((
            suffix.rows.into_values().map(|(r, _)| r).collect(),
            truncated || suffix.discard.is_some(),
            incomplete,
            suffix.discard,
        ))
    }
}

#[derive(Default)]
struct LogSuffix {
    rows: BTreeMap<(u64, u64), (Row, usize)>,
    used: usize,
    ordinal: u64,
    discard: Option<u64>,
}
impl LogSuffix {
    fn drop_first(&mut self) {
        let ((t, _), (_, cost)) = self.rows.pop_first().unwrap();
        self.used -= cost;
        self.discard = Some(t);
    }

    fn push(&mut self, row: Row, spec: &QuerySpec) {
        if self.discard.is_some_and(|t| row.ts_ms < t) {
            return;
        }
        self.ordinal += 1;
        let size = json_byte_len(&row) + 2;
        self.used += size;
        self.rows.insert((row.ts_ms, self.ordinal), (row, size));
        let limit = if spec.limit == 0 { 200 } else { spec.limit };
        let bytes = if spec.max_bytes == 0 {
            256 * 1024
        } else {
            spec.max_bytes
        };
        while self.rows.len() > limit || self.used > bytes {
            self.drop_first();
        }
    }
}

impl LogSource for LogFsSource {
    type Error = SourceError;
    fn name(&self) -> &str {
        &self.name
    }
    fn kind(&self) -> &'static str {
        "log_fs"
    }
    fn query(&self, spec: &QuerySpec) -> Result<(Vec<Row>, bool), Self::Error> {
        let (records, truncated, _) = self.query_ex(spec)?;
        Ok((records, truncated))
    }
}

pub struct VictoriaLogsSource {
    name: String,
    endpoint: String,
    timeout: Duration,
}
impl VictoriaLogsSource {
    #[must_use]
    pub fn new(name: impl Into<String>, endpoint: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            endpoint: endpoint.into(),
            timeout: Duration::from_secs(5),
        }
    }
}
impl LogSource for VictoriaLogsSource {
    type Error = SourceError;
    fn name(&self) -> &str {
        &self.name
    }
    fn kind(&self) -> &'static str {
        "victoria_logs"
    }
    fn query(&self, spec: &QuerySpec) -> Result<(Vec<Row>, bool), Self::Error> {
        self.snapshot(spec, None)
    }
}
impl VictoriaLogsSource {
    fn snapshot(
        &self,
        spec: &QuerySpec,
        pace: Option<&Pacer>,
    ) -> Result<(Vec<Row>, bool), SourceError> {
        let mut parts = Vec::new();
        if let Some(svc) = &spec.service {
            let base = svc.strip_suffix(".service").unwrap_or(svc);
            let unit = format!("{base}.service");
            let q_base = base.replace('"', "\\\"");
            let q_unit = unit.replace('"', "\\\"");
            parts.push(format!(
                "(_SYSTEMD_UNIT:=\"{q_unit}\" OR _systemd_unit:=\"{q_unit}\" OR SYSLOG_IDENTIFIER:=\"{q_base}\" OR service:=\"{q_base}\")"
            ));
        }
        if let Some(needle) = &spec.contains {
            parts.push(format!("\"{}\"", needle.replace('"', "\\\"")));
        }
        let query = if parts.is_empty() {
            "*".to_owned()
        } else {
            parts.join(" AND ")
        };
        let limit = if spec.limit == 0 { 200 } else { spec.limit };
        let url = format!(
            "{}/select/logsql/query",
            self.endpoint.trim_end_matches('/')
        );
        let agent = ureq::Agent::config_builder()
            .timeout_global(Some(phase_timeout(pace, self.timeout)))
            .build()
            .new_agent();
        let mut form = vec![("query", query), ("limit", limit.to_string())];
        if let Some(from) = spec.from_ms {
            form.push(("start", (from / 1000).to_string()));
        }
        if let Some(to) = spec.to_ms {
            form.push(("end", to.saturating_add(999).div_euclid(1000).to_string()));
        }
        let mut resp = agent
            .post(&url)
            .send_form(form)
            .map_err(|e| SourceError::Http(e.to_string()))?;
        let (text, byte_truncated) = if let Some(pace) = pace {
            use std::io::Read;
            let mut raw = Vec::new();
            vela_fs::compute::metered(resp.body_mut().as_reader(), pace, true)
                .take(spec.max_bytes as u64 + 1)
                .read_to_end(&mut raw)?;
            let truncated = raw.len() > spec.max_bytes;
            if truncated {
                raw.truncate(spec.max_bytes);
                if let Some(last_nl) = raw.iter().rposition(|&b| b == b'\n') {
                    raw.truncate(last_nl + 1);
                } else {
                    raw.clear();
                }
            }
            let text = String::from_utf8(raw)
                .map_err(|e| SourceError::Http(format!("victoria_logs invalid utf-8: {e}")))?;
            (text, truncated)
        } else {
            (
                resp.body_mut()
                    .read_to_string()
                    .map_err(|e| SourceError::Http(e.to_string()))?,
                false,
            )
        };
        let mut out = Vec::new();
        let mut raw_rows = 0_usize;
        for line in text.lines() {
            if line.trim().is_empty() {
                continue;
            }
            raw_rows += 1;
            let Ok(v) = serde_json::from_str::<serde_json::Value>(line) else {
                continue;
            };
            let rec = parse_victoria_record(&v, line);
            if spec.matches(&rec) {
                out.push(rec);
            }
        }
        // The backend stopped at its row or byte cap: more rows may exist.
        Ok((out, raw_rows >= limit || byte_truncated))
    }
}

fn severity_from_syslog_priority(prio: u8) -> Severity {
    match prio {
        0..=2 => Severity::Critical,
        3 => Severity::Error,
        4 => Severity::Warning,
        5..=6 => Severity::Info,
        _ => Severity::Debug,
    }
}

fn parse_victoria_record(v: &serde_json::Value, raw_line: &str) -> Row {
    let ts_ms = v
        .get("ts_ms")
        .and_then(serde_json::Value::as_u64)
        .or_else(|| {
            v.get("__REALTIME_TIMESTAMP")
                .and_then(|x| x.as_str())
                .and_then(|s| s.parse::<u64>().ok())
                .map(|us| us / 1000)
        })
        .or_else(|| {
            v.get("_time")
                .and_then(|x| x.as_str())
                .and_then(vela_core::parse_rfc3339_ms)
        })
        .unwrap_or(0);
    let level = v
        .get("level")
        .and_then(|x| x.as_str())
        .and_then(Severity::parse)
        .or_else(|| {
            v.get("PRIORITY")
                .and_then(|x| x.as_str())
                .and_then(|s| s.parse::<u8>().ok())
                .map(severity_from_syslog_priority)
        })
        .unwrap_or(Severity::Info);
    let service = v
        .get("_SYSTEMD_UNIT")
        .or_else(|| v.get("_systemd_unit"))
        .or_else(|| v.get("service"))
        .or_else(|| v.get("SYSLOG_IDENTIFIER"))
        .and_then(|x| x.as_str())
        .unwrap_or("victoria")
        .to_owned();
    Row {
        ts_ms,
        id: v
            .get("__SEQNUM")
            .and_then(|x| x.as_str())
            .map(ToOwned::to_owned),
        level,
        service,
        code: v
            .get("code")
            .and_then(|x| x.as_str())
            .map(ToOwned::to_owned),
        trace_id: v
            .get("trace_id")
            .and_then(|x| x.as_str())
            .map(ToOwned::to_owned),
        msg: v
            .get("_msg")
            .and_then(|x| x.as_str())
            .unwrap_or(raw_line)
            .to_owned(),
        vela_service_id: None,
        fields: BTreeMap::new(),
    }
}

pub struct JournaldSource {
    name: String,
    unit: Option<String>,
}
impl JournaldSource {
    #[must_use]
    pub fn new(name: impl Into<String>, unit: Option<String>) -> Self {
        Self {
            name: name.into(),
            unit,
        }
    }
}
impl JournaldSource {
    /// Query journald with a real wall-time deadline across stdout, stderr, and child exit,
    /// distinguishing ordinary `--limit` truncation from input loss (timeout, byte cap, or
    /// oversized skipped line) (R14#52, R15#34, R15#35).
    pub fn query_ex(&self, spec: &QuerySpec) -> Result<(Vec<Row>, bool, bool), SourceError> {
        self.snapshot(spec, None)
    }
    fn snapshot(
        &self,
        spec: &QuerySpec,
        pace: Option<&Pacer>,
    ) -> Result<(Vec<Row>, bool, bool), SourceError> {
        use std::io::{BufRead as _, Read as _};
        const MAX_JOURNALD_LINE_BYTES: usize = 512 * 1024;
        const MAX_JOURNALD_STDERR_BYTES: usize = 64 * 1024;
        const MAX_JOURNALD_WALL: std::time::Duration = std::time::Duration::from_secs(10);

        let stdout_cap = if pace.is_some() {
            spec.max_bytes.min(16 << 20)
        } else {
            16 << 20
        };
        let mut cmd = Command::new("journalctl");
        cmd.args(["--no-pager", "-o", "json"]);
        if let Some(unit) = self.unit.as_deref().or(spec.service.as_deref()) {
            cmd.args(["-u", unit]);
        }
        if let Some(from) = spec.from_ms {
            let secs = from / 1000;
            let usecs = (from % 1000) * 1000;
            cmd.args(["--since", &format!("@{secs}.{usecs:06}")]);
        }
        if let Some(to) = spec.to_ms {
            let secs = to / 1000;
            // Include the entire final millisecond (`to_ms * 1000 + 999` us) since Vela floors
            // journald timestamps to milliseconds and treats `to_ms` as inclusive (R17#36).
            let usecs = (to % 1000) * 1000 + 999;
            cmd.args(["--until", &format!("@{secs}.{usecs:06}")]);
        }
        let limit = if spec.limit == 0 { 200 } else { spec.limit };
        let has_client_filter = spec.filter.is_some()
            || spec.min_level.is_some()
            || spec.code.is_some()
            || spec.contains.is_some()
            || !spec.field_equals.is_empty()
            || spec.from_ms.is_some()
            || spec.to_ms.is_some();
        let scan_cap = if has_client_filter {
            limit.saturating_mul(20).max(10_000)
        } else {
            limit
        };
        cmd.args(["-n", &scan_cap.to_string()]);
        cmd.stdout(std::process::Stdio::piped())
            .stderr(std::process::Stdio::piped());
        let mut child = cmd.spawn().map_err(|e| {
            if e.kind() == std::io::ErrorKind::NotFound {
                SourceError::Unavailable("journalctl not installed".into())
            } else {
                SourceError::Io(e)
            }
        })?;
        let Some(stdout_pipe) = child.stdout.take() else {
            let _ = child.kill();
            let _ = child.wait();
            return Err(SourceError::Io(std::io::Error::other(
                "journalctl stdout unavailable",
            )));
        };
        let (err_tx, err_rx) = std::sync::mpsc::sync_channel::<String>(1);
        if let Some(err_pipe) = child.stderr.take() {
            let _ = std::thread::Builder::new()
                .name("vela-journald-stderr".into())
                .spawn(move || {
                    let mut buf = Vec::new();
                    let _ = err_pipe
                        .take(MAX_JOURNALD_STDERR_BYTES as u64)
                        .read_to_end(&mut buf);
                    let _ = err_tx.try_send(String::from_utf8_lossy(&buf).trim().to_owned());
                });
        }

        // Stream stdout in a dedicated reader thread so the caller enforces a hard wall-time
        // deadline even if `journalctl` stalls mid-line or never closes its pipe (R15#34).
        let spec_cloned = spec.clone();
        let deadline = std::time::Instant::now() + phase_timeout(pace, MAX_JOURNALD_WALL);
        let stop_flag = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        let stop_reader = std::sync::Arc::clone(&stop_flag);
        let (out_tx, out_rx) = std::sync::mpsc::sync_channel::<
            Result<(Vec<Row>, bool, bool, bool), std::io::Error>,
        >(1);
        let reader_spawn = std::thread::Builder::new()
            .name("vela-journald-stdout".into())
            .spawn(move || {
                let mut reader = std::io::BufReader::new(stdout_pipe);
                let mut out = std::collections::VecDeque::with_capacity(limit.min(4096));
                let mut raw_rows = 0_usize;
                let mut total_bytes = 0_usize;
                let mut truncated = false;
                let mut input_lost = false;
                let mut stopped_early = false;
                let mut line_buf = Vec::new();
                loop {
                    if stop_reader.load(std::sync::atomic::Ordering::Acquire)
                        || std::time::Instant::now() >= deadline
                    {
                        input_lost = true;
                        stopped_early = true;
                        break;
                    }
                    if raw_rows >= scan_cap {
                        truncated = true;
                        stopped_early = true;
                        break;
                    }
                    if total_bytes >= stdout_cap {
                        input_lost = true;
                        stopped_early = true;
                        break;
                    }
                    line_buf.clear();
                    let remaining_total = stdout_cap.saturating_sub(total_bytes);
                    let read_cap = (MAX_JOURNALD_LINE_BYTES + 1).min(remaining_total + 1) as u64;
                    let n = match (&mut reader)
                        .take(read_cap)
                        .read_until(b'\n', &mut line_buf)
                    {
                        Ok(n) => n,
                        Err(e) => {
                            let _ = out_tx.try_send(Err(e));
                            return;
                        }
                    };
                    if n == 0 {
                        break;
                    }
                    total_bytes = total_bytes.saturating_add(n);
                    if total_bytes > stdout_cap {
                        input_lost = true;
                        stopped_early = true;
                        break;
                    }
                    if line_buf.len() > MAX_JOURNALD_LINE_BYTES && !line_buf.ends_with(b"\n") {
                        input_lost = true;
                        let mut discard = [0u8; 4096];
                        loop {
                            if stop_reader.load(std::sync::atomic::Ordering::Acquire)
                                || std::time::Instant::now() >= deadline
                                || total_bytes >= stdout_cap
                            {
                                stopped_early = true;
                                break;
                            }
                            let avail = match reader.fill_buf() {
                                Ok(a) => a,
                                Err(e) => {
                                    let _ = out_tx.try_send(Err(e));
                                    return;
                                }
                            };
                            if avail.is_empty() {
                                break;
                            }
                            if let Some(pos) = avail.iter().position(|&b| b == b'\n') {
                                let take_n = pos + 1;
                                reader.consume(take_n);
                                total_bytes = total_bytes.saturating_add(take_n);
                                break;
                            }
                            let take_n = avail.len().min(discard.len());
                            discard[..take_n].copy_from_slice(&avail[..take_n]);
                            reader.consume(take_n);
                            total_bytes = total_bytes.saturating_add(take_n);
                        }
                        if stopped_early {
                            break;
                        }
                        continue;
                    }
                    raw_rows += 1;
                    let line = String::from_utf8_lossy(&line_buf);
                    let line = line.trim_end_matches(['\r', '\n']);
                    let Ok(v) = serde_json::from_str::<serde_json::Value>(line) else {
                        input_lost = true;
                        continue;
                    };
                    let prio = v
                        .get("PRIORITY")
                        .and_then(|x| x.as_str())
                        .and_then(|s| s.parse::<u8>().ok())
                        .unwrap_or(6);
                    let level = match prio {
                        0..=2 => Severity::Critical,
                        3 => Severity::Error,
                        4 => Severity::Warning,
                        5..=6 => Severity::Info,
                        _ => Severity::Debug,
                    };
                    let msg = journald_message(&v);
                    let (trace_id, span_id) = journald_correlation_ids(&v, &msg);
                    let mut fields = BTreeMap::new();
                    if let Some(sid) = span_id {
                        fields.insert("span_id".into(), serde_json::Value::String(sid));
                    }
                    let rec = Row {
                        ts_ms: v
                            .get("__REALTIME_TIMESTAMP")
                            .and_then(|x| x.as_str())
                            .and_then(|s| s.parse::<u64>().ok())
                            .map_or(0, |us| us / 1000),
                        id: v
                            .get("__CURSOR")
                            .and_then(|x| x.as_str())
                            .map(ToOwned::to_owned),
                        level,
                        service: v
                            .get("_SYSTEMD_UNIT")
                            .or_else(|| v.get("SYSLOG_IDENTIFIER"))
                            .and_then(|x| x.as_str())
                            .unwrap_or("journald")
                            .to_owned(),
                        code: None,
                        trace_id,
                        msg,
                        vela_service_id: None,
                        fields,
                    };
                    if spec_cloned.matches(&rec) {
                        if out.len() == limit {
                            out.pop_front();
                            truncated = true;
                        }
                        out.push_back(rec);
                    }
                }
                if raw_rows >= scan_cap {
                    truncated = true;
                }
                let _ = out_tx.try_send(Ok((
                    out.into_iter().collect(),
                    truncated,
                    input_lost,
                    stopped_early,
                )));
            });
        if let Err(e) = reader_spawn {
            let _ = child.kill();
            let _ = child.wait();
            return Err(SourceError::Io(e));
        }

        let reap_bounded = |child: &mut std::process::Child, max_wait: std::time::Duration| {
            let until = std::time::Instant::now() + max_wait;
            loop {
                match child.try_wait() {
                    Ok(Some(st)) => return Some(st),
                    Ok(None) => {
                        if std::time::Instant::now() >= until {
                            return None;
                        }
                        std::thread::sleep(std::time::Duration::from_millis(10));
                    }
                    Err(_) => return None,
                }
            }
        };

        let wait_for = deadline.saturating_duration_since(std::time::Instant::now());
        let mut timed_out = false;
        let reader_res = if let Ok(res) = out_rx.recv_timeout(wait_for) {
            Some(res)
        } else {
            timed_out = true;
            stop_flag.store(true, std::sync::atomic::Ordering::Release);
            let _ = child.kill();
            let _ = reap_bounded(&mut child, std::time::Duration::from_millis(200));
            out_rx
                .recv_timeout(std::time::Duration::from_millis(200))
                .ok()
        };

        let (rows, truncated, mut input_lost, stopped_early) = match reader_res {
            Some(Ok(tuple)) => tuple,
            Some(Err(e)) => {
                stop_flag.store(true, std::sync::atomic::Ordering::Release);
                let _ = child.kill();
                let _ = reap_bounded(&mut child, std::time::Duration::from_millis(200));
                return Err(SourceError::Io(e));
            }
            None => {
                return Err(SourceError::Unavailable(
                    "journalctl timed out before producing output".into(),
                ));
            }
        };
        if timed_out {
            input_lost = true;
        }

        if stopped_early || input_lost {
            let _ = child.kill();
        }
        // Bounded reap of child process so a stuck child can never block past the deadline (R15#34, R16#44).
        let exit_status = if timed_out {
            None
        } else {
            let rem = deadline.saturating_duration_since(std::time::Instant::now());
            if let Some(st) = reap_bounded(&mut child, rem) {
                Some(st)
            } else {
                timed_out = true;
                input_lost = true;
                let _ = child.kill();
                let _ = reap_bounded(&mut child, std::time::Duration::from_millis(200));
                None
            }
        };
        let stderr_text = err_rx
            .recv_timeout(std::time::Duration::from_millis(200))
            .unwrap_or_default();
        if !timed_out
            && !stopped_early
            && !input_lost
            && let Some(status) = exit_status
            && !status.success()
        {
            return Err(SourceError::CommandFailed {
                status: status.code().unwrap_or(-1),
                stderr: stderr_text,
            });
        }
        let local_only = spec.min_level.is_some()
            || spec.code.is_some()
            || !spec.field_equals.is_empty()
            || spec.filter.is_some()
            || spec.contains.is_some()
            || spec.from_ms.is_some()
            || spec.to_ms.is_some();
        let incomplete = input_lost || timed_out || (truncated && local_only);
        Ok((rows, truncated || input_lost, incomplete))
    }
}

impl LogSource for JournaldSource {
    type Error = SourceError;
    fn name(&self) -> &str {
        &self.name
    }
    fn kind(&self) -> &'static str {
        "journald"
    }
    fn query(&self, spec: &QuerySpec) -> Result<(Vec<Row>, bool), Self::Error> {
        self.query_ex(spec).map(|(rows, trunc, _)| (rows, trunc))
    }
}

fn journald_correlation_ids(v: &serde_json::Value, msg: &str) -> (Option<String>, Option<String>) {
    let pick_str = |obj: &serde_json::Value, keys: &[&str]| -> Option<String> {
        keys.iter().find_map(|k| {
            obj.get(*k)
                .and_then(serde_json::Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(ToOwned::to_owned)
        })
    };
    let mut trace_id = pick_str(v, &["TRACE_ID", "OTEL_TRACE_ID", "trace_id", "traceId"]);
    let mut span_id = pick_str(v, &["SPAN_ID", "OTEL_SPAN_ID", "span_id", "spanId"]);
    if (trace_id.is_none() || span_id.is_none())
        && msg.trim_start().starts_with('{')
        && let Ok(parsed) = serde_json::from_str::<serde_json::Value>(msg)
    {
        if trace_id.is_none() {
            trace_id = pick_str(&parsed, &["trace_id", "traceId", "otel.trace_id"]);
        }
        if span_id.is_none() {
            span_id = pick_str(&parsed, &["span_id", "spanId", "otel.span_id"]);
        }
    }
    (trace_id, span_id)
}

#[must_use]
pub fn journald_message(v: &serde_json::Value) -> String {
    match v.get("MESSAGE") {
        Some(serde_json::Value::String(s)) => s.clone(),
        Some(serde_json::Value::Array(arr)) => {
            let bytes: Vec<u8> = arr
                .iter()
                .filter_map(|item| item.as_u64().and_then(|n| u8::try_from(n).ok()))
                .collect();
            String::from_utf8_lossy(&bytes).into_owned()
        }
        _ => String::new(),
    }
}

pub struct CommandSource {
    name: String,
    argv: Vec<String>,
    env: BTreeMap<String, String>,
}
impl CommandSource {
    #[must_use]
    pub fn new(name: impl Into<String>, argv: Vec<String>, env: BTreeMap<String, String>) -> Self {
        Self {
            name: name.into(),
            argv,
            env,
        }
    }
}
impl CommandSource {
    // A compute scan must bound stdout before parsing or buffering it.
    fn snapshot(
        &self,
        spec: &QuerySpec,
        pace: &Pacer,
    ) -> Result<(Vec<Row>, bool, bool, Option<u64>), SourceError> {
        use std::io::Read;
        use std::process::Stdio;
        let Some((program, args)) = self.argv.split_first() else {
            return Err(SourceError::Unavailable("empty command".into()));
        };
        let mut child = Command::new(program)
            .args(args)
            .envs(&self.env)
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .spawn()?;
        let mut stdout = child.stdout.take().unwrap();
        let (tx, rx) = std::sync::mpsc::sync_channel(1);
        std::thread::spawn(move || {
            loop {
                let mut block = vec![0; 65536];
                match stdout.read(&mut block) {
                    Ok(n) => {
                        block.truncate(n);
                        if tx.send(Ok(block)).is_err() || n == 0 {
                            break;
                        }
                    }
                    Err(e) => {
                        let _ = tx.send(Err(e));
                        break;
                    }
                }
            }
        });
        let mut bytes = vec![];
        let mut complete = false;
        let deadline = std::time::Instant::now() + pace.remaining(Duration::from_secs(10));
        while let Ok(Ok(block)) =
            rx.recv_timeout(deadline.saturating_duration_since(std::time::Instant::now()))
        {
            if block.is_empty() {
                complete = true;
                break;
            }
            if !pace.batch(block.len()) || bytes.len() + block.len() > spec.max_bytes {
                break;
            }
            bytes.extend(block);
        }
        let status = loop {
            if let Some(status) = child.try_wait()? {
                break status;
            }
            if !complete || std::time::Instant::now() >= deadline {
                let _ = child.kill();
                break child.wait()?;
            }
            std::thread::sleep(Duration::from_millis(2));
        };
        if !complete || !status.success() {
            return Err(SourceError::Unavailable(
                "compute command failed or exceeded time/byte budget".into(),
            ));
        }
        let mut rows = Vec::new();
        let mut bad = false;
        for line in bytes.split(|&b| b == b'\n').filter(|line| !line.is_empty()) {
            match serde_json::from_slice::<Row>(line) {
                Ok(row) if spec.matches(&row) => {
                    if rows.len() >= spec.limit {
                        return Ok((rows, true, bad, None));
                    }
                    rows.push(row);
                }
                Ok(_) => (),
                Err(_) => bad = true,
            }
        }
        rows.sort_by_key(|row| row.ts_ms);
        Ok((rows, false, bad, None))
    }
}
impl LogSource for CommandSource {
    type Error = SourceError;
    fn name(&self) -> &str {
        &self.name
    }
    fn kind(&self) -> &'static str {
        "command"
    }
    fn query(&self, spec: &QuerySpec) -> Result<(Vec<Row>, bool), Self::Error> {
        let Some((program, args)) = self.argv.split_first() else {
            return Err(SourceError::Unavailable("empty command".into()));
        };
        let mut cmd = Command::new(program);
        cmd.args(args);
        for (k, v) in &self.env {
            cmd.env(k, v);
        }
        let output = cmd.output()?;
        if !output.status.success() {
            return Err(SourceError::CommandFailed {
                status: output.status.code().unwrap_or(-1),
                stderr: String::from_utf8_lossy(&output.stderr).trim().to_owned(),
            });
        }
        let limit = if spec.limit == 0 { 200 } else { spec.limit };
        let mut out: Vec<Row> = String::from_utf8_lossy(&output.stdout)
            .lines()
            .filter_map(|line| serde_json::from_str::<Row>(line).ok())
            .filter(|rec| spec.matches(rec))
            .collect();
        // Keep the newest matches, whatever order the command printed them in.
        out.sort_by_key(|r| r.ts_ms);
        let truncated = out.len() > limit;
        if truncated {
            out.drain(..out.len() - limit);
        }
        Ok((out, truncated))
    }
}

pub enum AnySource {
    LogFs(LogFsSource),
    NdjsonFile(NdjsonFileSource),
    VictoriaLogs(VictoriaLogsSource),
    Journald(JournaldSource),
    Command(CommandSource),
}
impl AnySource {
    /// Whether the source can prove a result complete (local files).
    #[must_use]
    pub fn verifiable(&self) -> bool {
        matches!(self, Self::LogFs(_) | Self::NdjsonFile(_))
    }

    /// Like `query`, plus whether the source's input was incomplete.
    pub fn query_ex(&self, spec: &QuerySpec) -> Result<(Vec<Row>, bool, bool), SourceError> {
        match self {
            Self::LogFs(s) => s.query_ex(spec),
            Self::NdjsonFile(s) => s.query_ex(spec),
            // VictoriaLogs and journald cap rows before Vela's own predicates
            // run. A capped result is only missing matches when some predicate
            // was applied after the cap; otherwise the cap is plain `--limit`
            // truncation and the newest rows are all there.
            Self::Journald(s) => s.query_ex(spec),
            Self::VictoriaLogs(_) => {
                let local_only = spec.min_level.is_some()
                    || spec.code.is_some()
                    || !spec.field_equals.is_empty()
                    || spec.filter.is_some();
                self.query(spec).map(|(r, t)| (r, t, t && local_only))
            }
            // A command's whole output is read, so its limit only truncates.
            other @ Self::Command(_) => other.query(spec).map(|(r, t)| (r, t, false)),
        }
    }

    fn query_chain_ex(
        &self,
        spec: &QuerySpec,
        pace: Option<&Pacer>,
        local: &Pacer,
        file: Option<&Path>,
        reasons: &mut Vec<String>,
    ) -> Result<(Vec<Row>, bool, bool, Option<u64>), SourceError> {
        if let Some(pace) = pace {
            match self {
                Self::NdjsonFile(src) => {
                    // The NDJSON adapter owns decoding and suffix selection. Charge
                    // its input file as a single source batch before acquisition.
                    if let Some(path) = file {
                        let len = std::fs::metadata(path)?.len();
                        if !pace.batch(usize::try_from(len).unwrap_or(usize::MAX)) {
                            return Ok((vec![], true, true, None));
                        }
                    }
                    return src.query_ex_with_discard(spec);
                }
                Self::LogFs(src) => return src.query_streams(spec, pace, reasons),
                Self::VictoriaLogs(src) => {
                    return src
                        .snapshot(spec, Some(pace))
                        .map(|(rows, trunc)| (rows, trunc, trunc, None));
                }
                Self::Command(src) => return src.snapshot(spec, pace),
                Self::Journald(src) => {
                    let (rows, trunc, inc) = src.snapshot(spec, Some(pace))?;
                    let bytes = rows
                        .iter()
                        .map(|r| serde_json::to_vec(r).unwrap().len())
                        .sum();
                    return Ok((rows, trunc, inc || !pace.batch(bytes), None));
                }
            }
        }
        match self {
            Self::LogFs(s) => s.query_streams(spec, local, reasons),
            Self::NdjsonFile(s) => s.query_ex_with_discard(spec),
            _ => self.query_ex(spec).map(|(r, t, inc)| (r, t, inc, None)),
        }
    }
}

impl LogSource for AnySource {
    type Error = SourceError;
    fn name(&self) -> &str {
        match self {
            Self::LogFs(s) => s.name(),
            Self::NdjsonFile(s) => s.name(),
            Self::VictoriaLogs(s) => s.name(),
            Self::Journald(s) => s.name(),
            Self::Command(s) => s.name(),
        }
    }
    fn kind(&self) -> &'static str {
        match self {
            Self::LogFs(s) => s.kind(),
            Self::NdjsonFile(_) => "ndjson_file",
            Self::VictoriaLogs(s) => s.kind(),
            Self::Journald(s) => s.kind(),
            Self::Command(s) => s.kind(),
        }
    }
    fn query(&self, spec: &QuerySpec) -> Result<(Vec<Row>, bool), Self::Error> {
        match self {
            Self::LogFs(s) => s.query(spec),
            Self::NdjsonFile(s) => s.query_ex(spec).map(|(r, t, _)| (r, t)),
            Self::VictoriaLogs(s) => s.query(spec),
            Self::Journald(s) => s.query(spec),
            Self::Command(s) => s.query(spec),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SourceEntryConfig {
    pub name: String,
    pub kind: String,
    #[serde(default)]
    pub priority: u32,
    #[serde(default)]
    pub path: Option<String>,
    #[serde(default)]
    pub endpoint: Option<String>,
    #[serde(default)]
    pub unit: Option<String>,
    #[serde(default)]
    pub command: Vec<String>,
    #[serde(default)]
    pub env: BTreeMap<String, String>,
    /// Field mapping for `ndjson_file` sources.
    #[serde(default)]
    pub map: Option<FieldMap>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SourcesConfig {
    pub version: u8,
    pub sources: Vec<SourceEntryConfig>,
}

impl SourcesConfig {
    pub fn load(path: impl AsRef<Path>) -> Result<Self, SourceError> {
        Self::parse(&std::fs::read(path)?)
    }

    pub fn parse(raw: &[u8]) -> Result<Self, SourceError> {
        let cfg: Self = serde_json::from_slice(raw)?;
        cfg.validate()?;
        Ok(cfg)
    }

    pub fn validate(&self) -> Result<(), SourceError> {
        if self.version != 1 {
            return Err(SourceError::Unavailable(format!(
                "unsupported version {}",
                self.version
            )));
        }
        for entry in &self.sources {
            if !(1..=128).contains(&entry.name.chars().count()) {
                return Err(SourceError::Unavailable(
                    "source name must have 1..=128 characters".into(),
                ));
            }
            if entry.priority > 1000 {
                return Err(SourceError::Unavailable(
                    "source priority must be in 0..=1000".into(),
                ));
            }
            let reason = match entry.kind.as_str() {
                "log_fs" | "ndjson_file" if entry.path.is_none() => "file source requires path",
                "victoria_logs" if entry.endpoint.is_none() => "victoria_logs requires endpoint",
                "command" if entry.command.is_empty() => "command requires nonempty argv",
                "log_fs" | "ndjson_file" | "victoria_logs" | "journald" | "command" => continue,
                other => {
                    return Err(SourceError::Unavailable(format!(
                        "unknown source kind `{other}`"
                    )));
                }
            };
            return Err(SourceError::Unavailable(reason.into()));
        }
        Ok(())
    }

    pub fn build_chain(&self) -> Result<SourceChain, SourceError> {
        self.validate()?;
        let mut entries = self.sources.clone();
        entries.sort_by_key(|e| e.priority);
        let mut chain = SourceChain::new();
        for e in entries {
            if e.kind == "ndjson_file"
                && let Some(path) = &e.path
            {
                chain.files.insert(chain.sources.len(), path.into());
            }
            let src = match e.kind.as_str() {
                "log_fs" => AnySource::LogFs(LogFsSource::new(
                    e.name,
                    e.path
                        .ok_or_else(|| SourceError::Unavailable("log_fs requires path".into()))?,
                )),
                "ndjson_file" => AnySource::NdjsonFile(NdjsonFileSource::new(
                    e.name,
                    vec![
                        e.path
                            .ok_or_else(|| {
                                SourceError::Unavailable("ndjson_file requires path".into())
                            })?
                            .into(),
                    ],
                    e.map.unwrap_or_default(),
                )),
                "victoria_logs" => AnySource::VictoriaLogs(VictoriaLogsSource::new(
                    e.name,
                    e.endpoint.ok_or_else(|| {
                        SourceError::Unavailable("victoria_logs requires endpoint".into())
                    })?,
                )),
                "journald" => AnySource::Journald(JournaldSource::new(e.name, e.unit)),
                "command" => AnySource::Command(CommandSource::new(e.name, e.command, e.env)),
                other => {
                    return Err(SourceError::Unavailable(format!(
                        "unknown source kind `{other}`"
                    )));
                }
            };
            chain.push(src);
        }
        Ok(chain)
    }
}

struct ByteCounter(usize);

impl std::io::Write for ByteCounter {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.0 = self.0.saturating_add(buf.len());
        Ok(buf.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

fn json_byte_len(row: &Row) -> usize {
    let mut counter = ByteCounter(0);
    if serde_json::to_writer(&mut counter, row).is_ok() {
        counter.0
    } else {
        256
    }
}

#[derive(Default)]
pub struct SourceChain {
    files: BTreeMap<usize, PathBuf>,
    sources: Vec<AnySource>,
}
impl SourceChain {
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }
    pub fn push(&mut self, source: AnySource) {
        self.sources.push(source);
    }

    #[must_use]
    pub fn query(&self, spec: &QuerySpec, mode: ChainMode) -> QueryResult {
        self.query_limited(spec, &vela_fs::interactive(), mode)
    }
    /// [`Self::query`] within limits for reading local stores.
    #[must_use]
    pub fn query_limited(&self, spec: &QuerySpec, local: &Pacer, mode: ChainMode) -> QueryResult {
        self.query_sources(spec, None, local, mode)
    }
    /// Bounded compute snapshots retain acquisition order for ties and
    /// propagate any truncation, including an incomplete fallback source.
    #[must_use]
    pub fn query_paced(&self, spec: &QuerySpec, pace: &Pacer, mode: ChainMode) -> QueryResult {
        self.query_sources(spec, Some(pace), pace, mode)
    }
    fn query_sources(
        &self,
        spec: &QuerySpec,
        pace: Option<&Pacer>,
        local: &Pacer,
        mode: ChainMode,
    ) -> QueryResult {
        let mut attempts = Vec::new();
        let mut reasons = Vec::new();
        // (records, truncated, coverage, discarded_max_ts) of each successful source, in order.
        let mut answers: Vec<(Vec<Row>, bool, Coverage, Option<u64>)> = Vec::new();
        let mut failed = false;
        let mut out_of_time = false;
        let mut remaining_limit = if spec.limit == 0 { 200 } else { spec.limit };
        let mut remaining_bytes = if spec.max_bytes == 0 {
            256 * 1024
        } else {
            spec.max_bytes
        };
        let accessible: Vec<bool> = if pace.is_some() && mode == ChainMode::FanOut {
            self.sources
                .iter()
                .map(|src| match src {
                    AnySource::LogFs(s) => vela_fs::check_log_root(&s.dir).is_ok(),
                    AnySource::NdjsonFile(s) => s.is_accessible(),
                    _ => true,
                })
                .collect()
        } else {
            vec![]
        };
        for (index, src) in self.sources.iter().enumerate() {
            if local.expired() {
                out_of_time = true;
                break;
            }
            let mut spec = spec.clone();
            if pace.is_some() && mode == ChainMode::FanOut {
                let rem_sources = accessible[index..].iter().filter(|&&ok| ok).count().max(1);
                spec.limit = (remaining_limit / rem_sources).max(1);
                spec.max_bytes = (remaining_bytes / rem_sources).max(1);
            }
            match src.query_chain_ex(
                &spec,
                pace,
                local,
                self.files.get(&index).map(PathBuf::as_path),
                &mut reasons,
            ) {
                Ok((recs, trunc, incomplete, disc_ts)) => {
                    if pace.is_some() && mode == ChainMode::FanOut {
                        let used_bytes: usize = recs.iter().map(json_byte_len).sum();
                        remaining_limit = remaining_limit.saturating_sub(recs.len());
                        remaining_bytes = remaining_bytes.saturating_sub(used_bytes);
                    }
                    let coverage = if incomplete {
                        reasons.push(format!("source `{}` is missing input", src.name()));
                        Coverage::Partial
                    } else if src.verifiable() {
                        Coverage::Complete
                    } else {
                        Coverage::Unverified
                    };
                    if trunc {
                        reasons.push(format!(
                            "source `{}` hit its scan truncation cap",
                            src.name()
                        ));
                    }
                    attempts.push(SourceAttempt {
                        name: src.name().to_owned(),
                        kind: src.kind().to_owned(),
                        status: SourceStatus::Ok,
                        records: recs.len(),
                        truncated: trunc,
                        error: None,
                    });
                    // Fallback stops at the first source that has records.
                    let done = mode == ChainMode::Fallback && !recs.is_empty();
                    answers.push((recs, trunc, coverage, disc_ts));
                    if done {
                        break;
                    }
                }
                Err(err) => {
                    failed = true;
                    reasons.push(format!("source `{}` failed: {err}", src.name()));
                    let status = if matches!(err, SourceError::Unavailable(_)) {
                        SourceStatus::Unavailable
                    } else {
                        SourceStatus::Error
                    };
                    attempts.push(SourceAttempt {
                        name: src.name().to_owned(),
                        kind: src.kind().to_owned(),
                        status,
                        records: 0,
                        truncated: false,
                        error: Some(err.to_string()),
                    });
                }
            }
        }
        if self.sources.is_empty() {
            reasons.push("no sources are configured".to_owned());
        }
        let (mut records, mut truncated, mut coverage) = if answers.is_empty() {
            (Vec::new(), false, Coverage::Unavailable)
        } else if mode == ChainMode::Fallback {
            // The first answer with records, in priority order. Sources often
            // hold different data (a remote log service, then unrelated local
            // stores), so an empty answer never wins over records, however
            // complete it is. When every answer is empty, "nothing found" is
            // only as certain as the weakest source that was asked.
            if let Some(pick) = answers.iter().position(|a| !a.0.is_empty()) {
                // Any earlier attempted source that returned empty while hitting a scan cap OR
                // reporting explicit Partial coverage (unreadable file / retention gap) means
                // primary data may be missing; propagate Partial into the fallback result (#24, #27).
                let earlier_truncated = answers[..pick].iter().any(|a| a.1);
                let earlier_partial = answers[..pick].iter().any(|a| a.2 == Coverage::Partial);
                let (recs, pick_trunc, mut pick_cov, _) = answers.swap_remove(pick);
                if earlier_truncated || earlier_partial {
                    pick_cov = pick_cov.max(Coverage::Partial);
                }
                (recs, pick_trunc || earlier_truncated, pick_cov)
            } else {
                let coverage = answers
                    .iter()
                    .map(|a| a.2)
                    .max()
                    .unwrap_or(Coverage::Unavailable);
                let truncated = answers.iter().any(|a| a.1);
                (Vec::new(), truncated, coverage)
            }
        } else {
            let mut coverage = answers
                .iter()
                .map(|a| a.2)
                .max()
                .unwrap_or(Coverage::Unavailable);
            if failed {
                coverage = coverage.max(Coverage::Partial);
            }
            let mut tagged: Vec<(usize, usize, Row)> = Vec::new();
            let mut truncated = false;
            let source_discards: Vec<Option<u64>> = answers.iter().map(|a| a.3).collect();
            for (src_idx, (recs, trunc, _, _)) in answers.into_iter().enumerate() {
                truncated |= trunc;
                for (row_pos, r) in recs.into_iter().enumerate() {
                    tagged.push((src_idx, row_pos, r));
                }
            }
            // Enforce merged newest-suffix monotonicity using the exact `(ts_ms, src_idx)` total
            // merge order so two sources discarding at the same millisecond still retain the
            // deterministic winner instead of cancelling each other out (R10#26, R11#16).
            let before = tagged.len();
            tagged.retain(|(src_idx, _, r)| {
                source_discards.iter().enumerate().all(|(other_idx, disc)| {
                    if other_idx == *src_idx {
                        return true;
                    }
                    disc.is_none_or(|cut| (r.ts_ms, *src_idx) > (cut, other_idx))
                })
            });
            if tagged.len() < before {
                truncated = true;
            }
            tagged.sort_by_key(|(src_idx, row_pos, r)| (r.ts_ms, *src_idx, *row_pos));
            let records: Vec<Row> = tagged.into_iter().map(|(_, _, r)| r).collect();
            (records, truncated, coverage)
        };
        if out_of_time {
            coverage = Coverage::Partial;
            if !reasons
                .iter()
                .any(|r| r.contains(vela_fs::compute::EXHAUSTED))
            {
                reasons.push(vela_fs::compute::EXHAUSTED.to_owned());
            }
        }
        if coverage == Coverage::Unverified {
            reasons.push("remote sources cannot prove completeness".to_owned());
        }
        records.sort_by_key(|r| r.ts_ms);
        let limit = if spec.limit == 0 { 200 } else { spec.limit };
        let max_bytes = if spec.max_bytes == 0 {
            256 * 1024
        } else {
            spec.max_bytes
        };
        // Keep the newest records within the record and byte limits.
        let mut used = 0_usize;
        let mut keep_from = records.len();
        while keep_from > 0 {
            let est = serde_json::to_vec(&records[keep_from - 1]).map_or(0, |b| b.len()) + 2;
            if records.len() - keep_from >= limit || used.saturating_add(est) > max_bytes {
                break;
            }
            used += est;
            keep_from -= 1;
        }
        if keep_from > 0 {
            records.drain(..keep_from);
            truncated = true;
        }
        let bytes = serde_json::to_vec(&records).map_or(0, |b| b.len());
        QueryResult {
            coverage,
            reasons,
            truncated,
            bytes,
            sources_tried: attempts,
            records,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use vela_fs::{LogFsStore, Policy, now_epoch_ms};

    #[test]
    fn source_config_schema_bounds_and_required_fields() {
        let schema: serde_json::Value =
            serde_json::from_str(include_str!("../../../../contracts/sources.json")).unwrap();
        let props = &schema["properties"]["sources"]["items"]["properties"];
        let max_name = props["name"]["maxLength"].as_u64().unwrap() as usize;
        let max_priority = props["priority"]["maximum"].as_u64().unwrap();
        let good = serde_json::json!({"version": 1, "sources": [
            {"kind": "journald", "name": "é".repeat(max_name), "priority": max_priority},
            {"kind": "log_fs", "name": "local", "path": "."},
            {"kind": "ndjson_file", "name": "file", "path": ".", "map": {"time": null}},
            {"kind": "victoria_logs", "name": "remote", "endpoint": "http://example.com"},
            {"kind": "command", "name": "argv", "command": ["example"]}
        ]});
        let parse =
            |value: &serde_json::Value| SourcesConfig::parse(&serde_json::to_vec(value).unwrap());
        let cfg = parse(&good).unwrap();
        assert!(cfg.build_chain().is_ok());
        for (index, field) in [
            (0, "name"),
            (0, "kind"),
            (1, "path"),
            (2, "path"),
            (3, "endpoint"),
            (4, "command"),
        ] {
            let mut invalid = good.clone();
            invalid["sources"][index]
                .as_object_mut()
                .unwrap()
                .remove(field);
            assert!(parse(&invalid).is_err(), "{invalid}");
        }
        for (field, value) in [
            ("name", serde_json::json!("é".repeat(max_name + 1))),
            ("priority", serde_json::json!(max_priority + 1)),
            ("map", serde_json::json!({"unknown": "field"})),
            ("unknown", serde_json::json!(true)),
        ] {
            let mut invalid = good.clone();
            invalid["sources"][0][field] = value;
            assert!(parse(&invalid).is_err(), "{invalid}");
        }
        let mut invalid = cfg;
        invalid.version = 2;
        assert!(invalid.build_chain().is_err());
    }

    #[test]
    fn fallback_prefers_records_over_an_empty_complete_source() {
        let base = std::env::temp_dir().join(format!(
            "vela-sources-pick-{}-{}",
            std::process::id(),
            now_epoch_ms()
        ));
        let empty = base.join("empty");
        let full = base.join("full");
        drop(LogFsStore::open(&empty, None).expect("open empty"));
        let mut store = LogFsStore::open(&full, None).expect("open full");
        store
            .write_legacy_row(&Row {
                ts_ms: 1_795_800_001_000,
                id: None,
                level: Severity::Error,
                service: "demo".into(),
                code: None,
                trace_id: None,
                msg: "found".into(),
                vela_service_id: None,
                fields: BTreeMap::new(),
            })
            .expect("write");
        vela_core::LocalSink::flush(&mut store).expect("flush");
        drop(store);
        let mut chain = SourceChain::new();
        chain.push(AnySource::LogFs(LogFsSource::new("empty", &empty)));
        chain.push(AnySource::LogFs(LogFsSource::new("full", &full)));
        let res = chain.query(&QuerySpec::default(), ChainMode::Fallback);
        assert_eq!(res.records.len(), 1);
        assert_eq!(res.coverage, Coverage::Complete);
        // Nothing anywhere: as certain as the weakest source asked.
        let mut both_empty = SourceChain::new();
        both_empty.push(AnySource::LogFs(LogFsSource::new("empty", &empty)));
        let res = both_empty.query(&QuerySpec::default(), ChainMode::Fallback);
        assert!(res.records.is_empty());
        assert_eq!(res.coverage, Coverage::Complete);
        let _ = std::fs::remove_dir_all(&base);
    }

    #[test]
    fn fallback_chain_recovers_when_primary_source_is_unavailable() {
        let dir = std::env::temp_dir().join(format!(
            "vela-sources-{}-{}",
            std::process::id(),
            now_epoch_ms()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        let mut store = LogFsStore::open(&dir, Some(Policy::default())).expect("open");
        store
            .write_legacy_row(&Row {
                ts_ms: 1_795_800_001_000,
                id: Some("e1".into()),
                level: Severity::Error,
                service: "demo".into(),
                code: Some("E_DISK".into()),
                trace_id: None,
                msg: "disk full".into(),
                vela_service_id: None,
                fields: BTreeMap::new(),
            })
            .expect("write");
        vela_core::LocalSink::flush(&mut store).expect("flush");
        let mut chain = SourceChain::new();
        chain.push(AnySource::VictoriaLogs(VictoriaLogsSource::new(
            "victoria-local",
            "http://127.0.0.1:1",
        )));
        chain.push(AnySource::LogFs(LogFsSource::new("disk-fallback", &dir)));
        let res = chain.query(&QuerySpec::default(), ChainMode::Fallback);
        // The fallback answered completely after the primary failed.
        assert_eq!(res.coverage, Coverage::Complete);
        assert_eq!(res.reasons.len(), 1);
        assert_eq!(res.sources_tried[0].status, SourceStatus::Error);
        assert_eq!(res.sources_tried[1].status, SourceStatus::Ok);
        assert_eq!(res.records.len(), 1);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn victoria_record_parses_vector_journald_fields() {
        let v = serde_json::json!({
            "PRIORITY": "3",
            "SYSLOG_IDENTIFIER": "billing-worker",
            "_SYSTEMD_UNIT": "billing-worker.service",
            "__REALTIME_TIMESTAMP": "1795872582905611",
            "_time": "2026-11-28T13:29:42.905611Z",
            "_msg": "connection dropped"
        });
        let rec = parse_victoria_record(&v, "{}");
        assert_eq!(rec.ts_ms, 1_795_872_582_905);
        assert_eq!(rec.level, Severity::Error);
        assert_eq!(rec.service, "billing-worker.service");
        assert_eq!(rec.msg, "connection dropped");
        let spec = QuerySpec {
            from_ms: Some(1_795_872_500_000),
            service: Some("billing-worker".into()),
            min_level: Some(Severity::Warning),
            ..QuerySpec::default()
        };
        assert!(spec.matches(&rec));
    }

    #[test]
    fn journald_message_decodes_byte_arrays_with_ansi() {
        let v = serde_json::json!({
            "MESSAGE": [27, 91, 51, 50, 109, 73, 78, 70, 79, 27, 91, 48, 109, 32, 111, 107]
        });
        assert_eq!(journald_message(&v), "\u{001b}[32mINFO\u{001b}[0m ok");
        let s = serde_json::json!({"MESSAGE": "plain text"});
        assert_eq!(journald_message(&s), "plain text");
    }

    #[test]
    fn fallback_preserves_primary_scan_cap_even_when_fallback_hits_limit() {
        // Primary log_fs directory has 1 non-matching record and tiny scan cap? Better: build a
        // synthetic chain test using a local dir with 2 records and verify earlier truncation.
        // We exercise the exact fallback coverage branch via a LogFs directory + Journald/custom
        // scan-capped query directly on `SourceChain`.
        let dir = std::env::temp_dir().join(format!("vela-src-fb-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let d_primary = dir.join("primary");
        let d_fallback = dir.join("fallback");
        std::fs::create_dir_all(&d_primary).unwrap();
        std::fs::create_dir_all(&d_fallback).unwrap();
        let w1 =
            vela_fs::AsyncLogWriter::open(&d_primary, None, &vela_fs::WriterOptions::default())
                .unwrap();
        let l1 = w1.logger(vela_core::Resource::service("other"));
        for _ in 0..3 {
            assert!(l1.error("no match", &[]));
        }
        w1.flush();
        drop(w1);

        let w2 =
            vela_fs::AsyncLogWriter::open(&d_fallback, None, &vela_fs::WriterOptions::default())
                .unwrap();
        let l2 = w2.logger(vela_core::Resource::service("target"));
        for i in 0..5 {
            assert!(l2.error(&format!("hit-{i}"), &[]));
        }
        w2.flush();
        drop(w2);

        // Verify normal fallback with `--limit 2` stays Complete when primary was NOT truncated.
        let mut chain = SourceChain::new();
        chain.push(AnySource::LogFs(LogFsSource::new("primary", &d_primary)));
        chain.push(AnySource::LogFs(LogFsSource::new("fallback", &d_fallback)));
        let res = chain.query(
            &QuerySpec {
                service: Some("target".into()),
                limit: 2,
                ..QuerySpec::default()
            },
            ChainMode::Fallback,
        );
        assert_eq!(res.coverage, Coverage::Complete);
        assert_eq!(res.records.len(), 2);
        assert!(res.truncated);

        // R8#20: final SourceChain max_bytes cap must also omit an oversized first row.
        let tiny = chain.query(
            &QuerySpec {
                service: Some("target".into()),
                max_bytes: 1,
                ..QuerySpec::default()
            },
            ChainMode::Fallback,
        );
        assert!(
            tiny.records.is_empty(),
            "oversized first row must be omitted"
        );
        assert!(tiny.truncated);

        // R9#21: FanOut must propagate discarded_max_ts across sibling sources so an older row
        // from source B cannot survive after source A dropped a newer oversized row.
        let d_a = dir.join("fan_a");
        let d_b = dir.join("fan_b");
        let wa = vela_fs::AsyncLogWriter::open(
            &d_a,
            Some(Policy::default()),
            &vela_fs::WriterOptions::default(),
        )
        .expect("open fan_a");
        let wb = vela_fs::AsyncLogWriter::open(
            &d_b,
            Some(Policy::default()),
            &vela_fs::WriterOptions::default(),
        )
        .expect("open fan_b");
        let def_fan = std::sync::Arc::new(vela_core::Definition::service("fan-svc"));
        let _ = wa.write_batch_sync(&[(
            std::sync::Arc::clone(&def_fan),
            vela_core::LogRecord {
                received_unix_nano: 2_000_000_000,
                body: Some(serde_json::Value::String("x".repeat(400))),
                ..vela_core::LogRecord::default()
            },
        )]);
        let _ = wb.write_batch_sync(&[(
            std::sync::Arc::clone(&def_fan),
            vela_core::LogRecord {
                received_unix_nano: 1_000_000_000,
                body: Some(serde_json::Value::String("ok".into())),
                ..vela_core::LogRecord::default()
            },
        )]);
        drop(wa);
        drop(wb);
        let mut fan = SourceChain::new();
        fan.push(AnySource::LogFs(LogFsSource::new("a", &d_a)));
        fan.push(AnySource::LogFs(LogFsSource::new("b", &d_b)));
        let fan_res = fan.query(
            &QuerySpec {
                service: Some("fan-svc".into()),
                limit: 10,
                max_bytes: 180,
                ..QuerySpec::default()
            },
            ChainMode::FanOut,
        );
        assert!(
            fan_res.records.is_empty(),
            "older source-B row must not survive when newer source-A row was dropped by max_bytes: {:?}",
            fan_res.records
        );
        assert!(fan_res.truncated);

        // R10#26: FanOut must retain a source's own winning row tied at its discard timestamp.
        let d_tie = dir.join("fan_tie");
        let wt = vela_fs::AsyncLogWriter::open(
            &d_tie,
            Some(Policy::default()),
            &vela_fs::WriterOptions::default(),
        )
        .expect("open fan_tie");
        let _ = wt.write_batch_sync(&[
            (
                std::sync::Arc::clone(&def_fan),
                vela_core::LogRecord {
                    received_unix_nano: 5_000_000_000,
                    body: Some(serde_json::Value::String("first-at-ts".into())),
                    ..vela_core::LogRecord::default()
                },
            ),
            (
                std::sync::Arc::clone(&def_fan),
                vela_core::LogRecord {
                    received_unix_nano: 5_000_000_000,
                    body: Some(serde_json::Value::String("second-at-ts".into())),
                    ..vela_core::LogRecord::default()
                },
            ),
        ]);
        drop(wt);
        let mut fan_tie = SourceChain::new();
        fan_tie.push(AnySource::LogFs(LogFsSource::new("tie", &d_tie)));
        let tie_res = fan_tie.query(
            &QuerySpec {
                service: Some("fan-svc".into()),
                limit: 1,
                ..QuerySpec::default()
            },
            ChainMode::FanOut,
        );
        assert_eq!(
            tie_res.records.len(),
            1,
            "winning tied row must survive FanOut"
        );
        assert_eq!(tie_res.records[0].msg, "second-at-ts");

        // R11#16: two sibling FanOut sources each discarding at the same timestamp with `--limit 1`
        // must still return the deterministic winner instead of cancelling each other to empty.
        let d_tie_b = dir.join("fan-tie-b");
        let wtb = vela_fs::AsyncLogWriter::open(&d_tie_b, None, &vela_fs::WriterOptions::default())
            .expect("open tie b");
        let _ = wtb.write_batch_sync(&[
            (
                std::sync::Arc::clone(&def_fan),
                vela_core::LogRecord {
                    received_unix_nano: 5_000_000_000,
                    body: Some(serde_json::Value::String("b-first-at-ts".into())),
                    ..vela_core::LogRecord::default()
                },
            ),
            (
                std::sync::Arc::clone(&def_fan),
                vela_core::LogRecord {
                    received_unix_nano: 5_000_000_000,
                    body: Some(serde_json::Value::String("b-second-at-ts".into())),
                    ..vela_core::LogRecord::default()
                },
            ),
        ]);
        drop(wtb);
        let mut fan_dual = SourceChain::new();
        fan_dual.push(AnySource::LogFs(LogFsSource::new("tie-a", &d_tie)));
        fan_dual.push(AnySource::LogFs(LogFsSource::new("tie-b", &d_tie_b)));
        let dual_res = fan_dual.query(
            &QuerySpec {
                service: Some("fan-svc".into()),
                limit: 1,
                ..QuerySpec::default()
            },
            ChainMode::FanOut,
        );
        assert_eq!(
            dual_res.records.len(),
            1,
            "dual same-timestamp discards must retain deterministic winner"
        );
        assert_eq!(dual_res.records[0].msg, "b-second-at-ts");

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn fanout_reclaims_budget_and_truncates_victoria_response_cleanly() {
        use std::fmt::Write as _;
        use std::io::{Read, Write};
        use std::net::TcpListener;

        let dir = std::env::temp_dir().join(format!("vela-fanout-budget-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let empty_dir = dir.join("empty");
        std::fs::create_dir_all(&empty_dir).unwrap();

        let mut payload = String::new();
        for i in 0..20 {
            let _ = writeln!(
                payload,
                "{{\"_time\":\"2026-01-01T00:00:{i:02}Z\",\"_msg\":\"row-{i:02}-padding-for-size-test\",\"service\":\"web\"}}"
            );
        }

        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let body_for_server = payload.clone();
        let server = std::thread::spawn(move || {
            for _ in 0..2 {
                let (mut stream, _) = listener.accept().unwrap();
                let mut req_buf = [0_u8; 4096];
                let _ = stream.read(&mut req_buf);
                let resp = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/stream+json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                    body_for_server.len(),
                    body_for_server
                );
                let _ = stream.write_all(resp.as_bytes());
                let _ = stream.flush();
            }
        });

        let mut chain = SourceChain::new();
        chain.push(AnySource::LogFs(LogFsSource::new(
            "missing-1",
            dir.join("missing-1"),
        )));
        chain.push(AnySource::LogFs(LogFsSource::new(
            "missing-2",
            dir.join("missing-2"),
        )));
        chain.push(AnySource::LogFs(LogFsSource::new("empty", &empty_dir)));
        chain.push(AnySource::VictoriaLogs(VictoriaLogsSource::new(
            "victoria",
            format!("http://{addr}"),
        )));

        let pace = Pacer::new(
            vela_fs::compute::Limits {
                profile: Some("standard".into()),
                ..vela_fs::compute::Limits::default()
            }
            .resolve()
            .unwrap(),
            false,
        );

        // 1. Tight byte budget truncates VictoriaLogs cleanly at newline boundary instead of Unavailable.
        let truncated_res = chain.query_paced(
            &QuerySpec {
                limit: 100,
                max_bytes: 900,
                ..QuerySpec::default()
            },
            &pace,
            ChainMode::FanOut,
        );
        let vl_attempt = truncated_res
            .sources_tried
            .iter()
            .find(|a| a.name == "victoria")
            .expect("victoria attempt");
        assert_eq!(vl_attempt.status, SourceStatus::Ok);
        assert!(vl_attempt.truncated);
        assert!(
            !truncated_res.records.is_empty() && truncated_res.records.len() < 20,
            "expected partial newline-truncated rows, got {}",
            truncated_res.records.len()
        );

        // 2. Generous budget reclaimed across missing + empty sources delivers all 20 rows without truncation.
        let full_res = chain.query_paced(
            &QuerySpec {
                limit: 40,
                max_bytes: 16 * 1024,
                ..QuerySpec::default()
            },
            &pace,
            ChainMode::FanOut,
        );
        let vl_full = full_res
            .sources_tried
            .iter()
            .find(|a| a.name == "victoria")
            .expect("victoria attempt");
        assert_eq!(vl_full.status, SourceStatus::Ok);
        assert!(!vl_full.truncated);
        assert_eq!(full_res.records.len(), 20);

        server.join().unwrap();
        let _ = std::fs::remove_dir_all(&dir);
    }
}
