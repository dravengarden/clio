//! Decoupled outbound `RemoteSink` trait and async per-sink `RemotePipeline`.
//!
//! Remote uploads never block OTLP ingress or local `vela-fs` storage: each
//! configured sink owns a bounded item + byte queue and dedicated worker thread
//! that runs allowlist filtering, key-aware redaction, `<= 4 KiB` webhook capping,
//! delivery-settled `EpisodeBudget` storm protection, `flush_interval` OTLP
//! batching, send-boundary hourly byte budgets, per-attempt HMAC signing,
//! process-group command timeouts, and `Retry-After`-compliant backoff retries.

use crate::config::{
    CommandRemoteConfig, CompressionKind, LoadedConfig, OtlpEncoding, RemoteSignal, VelaConfig,
    WebhookRemoteConfig, parse_byte_size, parse_duration_ms,
};
use crate::store_manager::{IngestObserver, RemoteSinkStats};
use crate::webhook::{HEADER_DELIVERY_ID, HEADER_SIGNATURE, HEADER_TIMESTAMP, sign_webhook};
use flate2::Compression;
use flate2::write::GzEncoder;
use std::collections::{BTreeMap, HashSet};
use std::io::{Read, Write};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::mpsc::{self, RecvTimeoutError, SyncSender, TrySendError};
use std::sync::{Arc, Mutex};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};
use vela_core::{
    AlertSeverity, AlertState, BudgetDecision, Definition, EpisodeBudget, EvidenceHint,
    EvidenceHintKind, EvidenceRef, LogRecord, MAX_WEBHOOK_PAYLOAD_BYTES, ScalarAttr, Severity,
    WebhookEvent, WebhookKind, is_sensitive_key, redact_json_value, redact_str,
};
use vela_fs::now_epoch_ms;
use vela_otlp::{
    MetricStreamIdentity, OtlpMetricPoint, decode_partial_success_protobuf, encode_logs_protobuf,
    encode_metrics_protobuf, estimate_metric_point_bytes,
};

const MAX_OTLP_BATCH_ITEMS: usize = 128;
const MAX_SINK_QUEUED_BYTES: u64 = 8 * 1024 * 1024;
const MAX_COMMAND_STDERR_BYTES: usize = 4096;
const MAX_COMMAND_DIAG_READ_BYTES: usize = 64 * 1024;
const MAX_OTLP_RESPONSE_BYTES: usize = 16 * 1024;
const MAX_RETRY_WAIT_MS: u64 = 30_000;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OtlpSignalKind {
    Logs,
    Metrics,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DeliveryOutcome {
    Delivered,
    /// HTTP 2xx where the downstream OTLP receiver reported a valid `partialSuccess`.
    Partial {
        rejected: u64,
        reason: String,
    },
    /// HTTP 2xx whose acknowledgment body could not be read or validated (#26).
    /// Recorded in `last_error` without incrementing `sent`, advancing `last_success_unix_ms`, or retrying.
    Indeterminate {
        reason: String,
    },
    Retryable {
        reason: String,
        retry_after_ms: Option<u64>,
    },
    Permanent {
        reason: String,
    },
}

#[derive(Debug, Clone)]
pub enum OutboundPayload {
    OtlpBytes {
        signal: OtlpSignalKind,
        content_type: &'static str,
        gzip: bool,
        body: Vec<u8>,
    },
    Webhook {
        delivery_id: String,
        timestamp: String,
        signature: String,
        body: Vec<u8>,
    },
    CommandJson {
        body: Vec<u8>,
    },
}

/// Pluggable outbound delivery interface (`otlp_http`, `webhook`, `command`, or custom).
pub trait RemoteSink: Send + Sync {
    fn name(&self) -> &str;
    fn kind(&self) -> &'static str;
    fn send(&self, payload: &OutboundPayload) -> DeliveryOutcome;
    fn send_with_cancel(&self, payload: &OutboundPayload, cancel: &AtomicBool) -> DeliveryOutcome {
        let _ = cancel;
        self.send(payload)
    }
}

/// Standard OTLP/HTTP outbound sink (`application/x-protobuf`).
pub struct OtlpHttpSink {
    name: String,
    endpoint: String,
    bearer_token: Option<String>,
    agent: ureq::Agent,
}

impl OtlpHttpSink {
    #[must_use]
    pub fn new(name: String, endpoint: String, bearer_token: Option<String>) -> Self {
        let agent = ureq::Agent::config_builder()
            .timeout_global(Some(Duration::from_secs(10)))
            .http_status_as_error(false)
            .build()
            .new_agent();
        Self {
            name,
            endpoint,
            bearer_token,
            agent,
        }
    }
}

impl RemoteSink for OtlpHttpSink {
    fn name(&self) -> &str {
        &self.name
    }

    fn kind(&self) -> &'static str {
        "otlp_http"
    }

    fn send(&self, payload: &OutboundPayload) -> DeliveryOutcome {
        let OutboundPayload::OtlpBytes {
            signal,
            content_type,
            gzip,
            body,
        } = payload
        else {
            return DeliveryOutcome::Permanent {
                reason: "unsupported payload kind for otlp_http".into(),
            };
        };
        let mut req = self
            .agent
            .post(&self.endpoint)
            .header("Content-Type", *content_type);
        if *gzip {
            req = req.header("Content-Encoding", "gzip");
        }
        if let Some(tok) = &self.bearer_token {
            req = req.header("Authorization", &format!("Bearer {tok}"));
        }
        map_otlp_response(req.send(body.as_slice()), *signal)
    }
}

/// Signed Vela webhook sink (HMAC-SHA256 headers + `<= 4 KiB` JSON body).
pub struct WebhookHttpSink {
    name: String,
    url: String,
    agent: ureq::Agent,
}

impl WebhookHttpSink {
    #[must_use]
    pub fn new(name: String, url: String) -> Self {
        let agent = ureq::Agent::config_builder()
            .timeout_global(Some(Duration::from_secs(10)))
            .http_status_as_error(false)
            .build()
            .new_agent();
        Self { name, url, agent }
    }
}

impl RemoteSink for WebhookHttpSink {
    fn name(&self) -> &str {
        &self.name
    }

    fn kind(&self) -> &'static str {
        "webhook"
    }

    fn send(&self, payload: &OutboundPayload) -> DeliveryOutcome {
        let OutboundPayload::Webhook {
            delivery_id,
            timestamp,
            signature,
            body,
        } = payload
        else {
            return DeliveryOutcome::Permanent {
                reason: "unsupported payload kind for webhook".into(),
            };
        };
        let req = self
            .agent
            .post(&self.url)
            .header("Content-Type", "application/json")
            .header(HEADER_DELIVERY_ID, delivery_id)
            .header(HEADER_TIMESTAMP, timestamp)
            .header(HEADER_SIGNATURE, signature);
        map_ureq_response(req.send(body.as_slice()))
    }
}

/// Extensible external command sink: writes one JSON payload to stdin inside an isolated
/// process group with strict timeout enforcement and non-blocking, drained, redacted stderr.
pub struct CommandSink {
    name: String,
    argv: Vec<String>,
    timeout: Duration,
}

impl CommandSink {
    #[must_use]
    pub fn new(name: String, argv: Vec<String>, timeout: Duration) -> Self {
        Self {
            name,
            argv,
            timeout: timeout.max(Duration::from_millis(100)),
        }
    }
}

impl RemoteSink for CommandSink {
    fn name(&self) -> &str {
        &self.name
    }

    fn kind(&self) -> &'static str {
        "command"
    }

    fn send(&self, payload: &OutboundPayload) -> DeliveryOutcome {
        let never_cancel = AtomicBool::new(false);
        self.send_with_cancel(payload, &never_cancel)
    }

    fn send_with_cancel(&self, payload: &OutboundPayload, cancel: &AtomicBool) -> DeliveryOutcome {
        let body = match payload {
            OutboundPayload::CommandJson { body }
            | OutboundPayload::Webhook { body, .. }
            | OutboundPayload::OtlpBytes { body, .. } => body.clone(),
        };
        let Some((program, args)) = self.argv.split_first() else {
            return DeliveryOutcome::Permanent {
                reason: "empty command argv".into(),
            };
        };
        if cancel.load(Ordering::Acquire) {
            return DeliveryOutcome::Permanent {
                reason: "cancelled during shutdown".into(),
            };
        }
        let mut cmd = Command::new(program);
        cmd.args(args)
            .stdin(Stdio::piped())
            .stdout(Stdio::null())
            .stderr(Stdio::piped());
        #[cfg(unix)]
        {
            use std::os::unix::process::CommandExt;
            cmd.process_group(0);
        }
        let mut child = match cmd.spawn() {
            Ok(c) => c,
            Err(err) => {
                return DeliveryOutcome::Retryable {
                    reason: format!("spawn {program}: {err}"),
                    retry_after_ms: None,
                };
            }
        };
        let child_pid = child.id();
        let mut stdin = child.stdin.take();
        let mut stderr = child.stderr.take();
        #[cfg(unix)]
        {
            if let Some(ref s) = stdin {
                set_nonblocking_fd(s);
            }
            if let Some(ref s) = stderr {
                set_nonblocking_fd(s);
            }
        }

        let deadline = Instant::now() + self.timeout;
        let mut killed_group = false;
        let mut stdin_pos = 0_usize;
        let mut stdin_outcome: Result<(), String> = if stdin.is_some() {
            Ok(())
        } else {
            Err("stdin pipe unavailable".into())
        };
        let mut stderr_bytes = Vec::new();
        let mut stderr_truncated = false;
        let mut read_buf = [0_u8; 1024];
        let mut exit_status: Option<Result<std::process::ExitStatus, String>> = None;
        let mut pipe_timed_out = false;

        loop {
            let mut progressed = false;

            if let Some(ref mut sin) = stdin {
                if stdin_pos >= body.len() {
                    let _ = sin.flush();
                    stdin = None;
                    progressed = true;
                } else {
                    match sin.write(&body[stdin_pos..]) {
                        Ok(0) => {
                            stdin_outcome = Err("stdin closed early".into());
                            stdin = None;
                            progressed = true;
                        }
                        Ok(n) => {
                            stdin_pos += n;
                            progressed = true;
                            if stdin_pos >= body.len() {
                                let _ = sin.flush();
                                stdin = None;
                            }
                        }
                        Err(err) if err.kind() == std::io::ErrorKind::WouldBlock => {}
                        Err(err) if err.kind() == std::io::ErrorKind::Interrupted => {
                            progressed = true;
                        }
                        Err(err) => {
                            stdin_outcome = Err(err.to_string());
                            stdin = None;
                            progressed = true;
                        }
                    }
                }
            }

            if let Some(ref mut serr) = stderr {
                match serr.read(&mut read_buf) {
                    Ok(0) => {
                        stderr = None;
                        progressed = true;
                    }
                    Ok(n) => {
                        progressed = true;
                        if stderr_bytes.len() < MAX_COMMAND_DIAG_READ_BYTES {
                            let take = (MAX_COMMAND_DIAG_READ_BYTES - stderr_bytes.len()).min(n);
                            stderr_bytes.extend_from_slice(&read_buf[..take]);
                            if take < n {
                                stderr_truncated = true;
                            }
                        } else {
                            stderr_truncated = true;
                        }
                    }
                    Err(err) if err.kind() == std::io::ErrorKind::WouldBlock => {}
                    Err(err) if err.kind() == std::io::ErrorKind::Interrupted => {
                        progressed = true;
                    }
                    Err(_) => {
                        stderr = None;
                        progressed = true;
                    }
                }
            }

            if exit_status.is_none() {
                match child.try_wait() {
                    Ok(Some(status)) => {
                        exit_status = Some(Ok(status));
                        progressed = true;
                    }
                    Ok(None) => {}
                    Err(err) => {
                        kill_process_group(child_pid);
                        killed_group = true;
                        let _ = child.kill();
                        let _ = child.wait();
                        exit_status = Some(Err(format!("wait command `{program}`: {err}")));
                        progressed = true;
                    }
                }
            }

            // Done once child exited and pipes reached EOF/closed.
            if exit_status.is_some()
                && stderr.is_none()
                && (stdin.is_none() || stdin_outcome.is_err())
            {
                break;
            }

            if cancel.load(Ordering::Acquire) {
                if !killed_group {
                    kill_process_group(child_pid);
                }
                if exit_status.is_none() {
                    let _ = child.kill();
                    reap_child_bounded(child);
                    return DeliveryOutcome::Retryable {
                        reason: "cancelled during shutdown".to_owned(),
                        retry_after_ms: None,
                    };
                }
                pipe_timed_out = true;
                break;
            }

            if Instant::now() >= deadline {
                if !killed_group {
                    kill_process_group(child_pid);
                }
                if exit_status.is_none() {
                    let _ = child.kill();
                    reap_child_bounded(child);
                    return DeliveryOutcome::Retryable {
                        reason: format!(
                            "command `{program}` timed out after {}ms",
                            self.timeout.as_millis()
                        ),
                        retry_after_ms: None,
                    };
                }
                pipe_timed_out = true;
                break;
            }

            if !progressed {
                std::thread::sleep(Duration::from_millis(5));
            }
        }

        // Drop parent pipe endpoints immediately at deadline without blocking on detached descendants (#14).
        drop(stdin);
        drop(stderr);
        if stdin_pos < body.len() && stdin_outcome.is_ok() {
            stdin_outcome = Err("stdin delivery did not complete".into());
        }
        let exit_status = exit_status
            .unwrap_or_else(|| Err(format!("command `{program}` exited without status")));

        match exit_status {
            Ok(status) if status.success() => {
                if let Err(err) = stdin_outcome {
                    return DeliveryOutcome::Retryable {
                        reason: format!("command `{program}` failed writing stdin: {err}"),
                        retry_after_ms: None,
                    };
                }
                // Command received full stdin and exited 0: do not retry external side effects
                // just because a detached descendant inherited stderr (#24).
                let _ = pipe_timed_out;
                DeliveryOutcome::Delivered
            }
            Ok(status) => {
                let raw_err = String::from_utf8_lossy(&stderr_bytes);
                let scrubbed = redact_diagnostic_text(raw_err.trim(), stderr_truncated);
                DeliveryOutcome::Retryable {
                    reason: if scrubbed.is_empty() {
                        format!("command exited {status}")
                    } else {
                        format!("command exited {status}: {scrubbed}")
                    },
                    retry_after_ms: None,
                }
            }
            Err(reason) => {
                if cancel.load(Ordering::Acquire) {
                    DeliveryOutcome::Permanent { reason }
                } else {
                    DeliveryOutcome::Retryable {
                        reason,
                        retry_after_ms: None,
                    }
                }
            }
        }
    }
}

#[cfg(unix)]
#[cfg(unix)]
fn set_nonblocking_fd<T: std::os::unix::io::AsRawFd>(fd_owner: &T) {
    let fd = fd_owner.as_raw_fd();
    unsafe {
        let flags = libc::fcntl(fd, libc::F_GETFL);
        if flags >= 0 {
            let _ = libc::fcntl(fd, libc::F_SETFL, flags | libc::O_NONBLOCK);
        }
    }
}

/// Bound child reaping after kill so an uninterruptible/stuck child never stalls the sink worker
/// indefinitely; if still alive after 200ms, hand off reaping to a detached bounded reaper (R17#43).
fn reap_child_bounded(mut child: std::process::Child) {
    let deadline = Instant::now() + Duration::from_millis(200);
    loop {
        match child.try_wait() {
            Ok(Some(_)) | Err(_) => return,
            Ok(None) if Instant::now() >= deadline => break,
            Ok(None) => std::thread::sleep(Duration::from_millis(5)),
        }
    }
    let _ = std::thread::Builder::new()
        .name("vela-cmd-reap".into())
        .spawn(move || {
            let max_wait = Instant::now() + Duration::from_secs(30);
            loop {
                match child.try_wait() {
                    Ok(Some(_)) | Err(_) => break,
                    Ok(None) if Instant::now() >= max_wait => {
                        let _ = child.kill();
                        let _ = child.try_wait();
                        break;
                    }
                    Ok(None) => std::thread::sleep(Duration::from_millis(50)),
                }
            }
        });
}

fn kill_process_group(pid: u32) {
    if let Ok(pgid) = i32::try_from(pid)
        && pgid > 0
    {
        unsafe {
            let _ = libc::kill(-pgid, libc::SIGKILL);
        }
    }
}

#[cfg(not(unix))]
fn kill_process_group(_pid: u32) {}

fn is_bracketed_log_prefix(trimmed: &str) -> bool {
    let Some(rest) = trimmed.strip_prefix('[') else {
        return false;
    };
    let Some(end) = rest.find(']') else {
        return false;
    };
    let tag = &rest[..end];
    if tag.is_empty()
        || !tag.bytes().all(|b| {
            b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b':' | b'.' | b'+' | b'/' | b' ')
        })
    {
        return false;
    }
    let after = &rest[end + 1..];
    if !after.starts_with([' ', '\t']) {
        return false;
    }
    let body = after.trim_start();
    !body.starts_with('{') && !body.starts_with('[')
}

/// Return `true` when `s` contains an unclosed `{` or `[` (outside JSON strings), catching
/// plaintext-prefixed multiline structured fragments such as `adapter response: {` (R14#12).
fn has_unclosed_structured_opener(s: &str) -> bool {
    let mut brace_depth = 0_i32;
    let mut bracket_depth = 0_i32;
    let mut in_str = false;
    let mut escaped = false;
    for b in s.bytes() {
        if in_str {
            if escaped {
                escaped = false;
            } else if b == b'\\' {
                escaped = true;
            } else if b == b'"' {
                in_str = false;
            }
            continue;
        }
        match b {
            b'"' => in_str = true,
            b'{' => brace_depth += 1,
            b'}' => brace_depth = (brace_depth - 1).max(0),
            b'[' => bracket_depth += 1,
            b']' => bracket_depth = (bracket_depth - 1).max(0),
            _ => {}
        }
    }
    brace_depth > 0 || bracket_depth > 0
}

fn is_malformed_structured_diagnostic(trimmed: &str, was_truncated: bool) -> bool {
    if trimmed.starts_with('{') {
        return true;
    }
    if trimmed.starts_with('[') && !is_bracketed_log_prefix(trimmed) {
        return true;
    }
    if trimmed.contains("{\"") {
        return true;
    }
    let body_after_prefix = if is_bracketed_log_prefix(trimmed) {
        trimmed
            .find(']')
            .map_or(trimmed, |idx| trimmed[idx + 1..].trim_start())
    } else {
        trimmed
    };
    if has_unclosed_structured_opener(body_after_prefix) {
        return true;
    }
    was_truncated && trimmed.contains("\":")
}

/// Hard upper bound on diagnostic text inspected by the redactor to bound CPU work (R15#41).
const MAX_DIAGNOSTIC_SCAN_BYTES: usize = 16 * 1024;

fn redact_diagnostic_text(raw: &str, was_truncated: bool) -> String {
    if raw.is_empty() {
        return String::new();
    }
    let (raw, was_truncated) = if raw.len() > MAX_DIAGNOSTIC_SCAN_BYTES {
        let mut end = MAX_DIAGNOSTIC_SCAN_BYTES;
        while end > 0 && !raw.is_char_boundary(end) {
            end -= 1;
        }
        (&raw[..end], true)
    } else {
        (raw, was_truncated)
    };
    let trimmed = raw.trim();
    if let Ok(val) = serde_json::from_str::<serde_json::Value>(trimmed) {
        return truncate_utf8(
            &redact_diagnostic_json(&val).to_string(),
            MAX_COMMAND_STDERR_BYTES,
        );
    }
    if (trimmed.starts_with('{') || trimmed.starts_with('[')) && was_truncated {
        return "[redacted truncated structured diagnostic]".into();
    }

    let mut out_lines = Vec::new();
    let mut plain_block: Vec<&str> = Vec::new();
    let flush_plain = |block: &mut Vec<&str>, out: &mut Vec<String>, pending_sens: &mut bool| {
        if block.is_empty() {
            return;
        }
        let scrubbed = redact_str(&block.join("\n"));
        block.clear();
        for sline in scrubbed.lines() {
            let indented = sline.starts_with([' ', '\t']);
            let t = sline.trim();
            if t.is_empty() {
                continue;
            }
            if *pending_sens && (indented || !line_starts_new_key_value(t)) {
                out.push("[REDACTED]".into());
                *pending_sens = indented;
                continue;
            }
            let (clean_line, open_sensitive) = redact_structured_text_line(t);
            out.push(clean_line);
            *pending_sens = open_sensitive;
        }
    };
    let mut in_credential_header = false;
    let mut in_malformed_structured = false;
    let mut pending_sensitive_continuation = false;
    for line in raw.lines() {
        let indented = line.starts_with([' ', '\t']);
        let t = line.trim();
        if t.is_empty() {
            if in_malformed_structured {
                continue;
            }
            if !plain_block.is_empty() {
                plain_block.push(line);
            }
            continue;
        }
        if in_credential_header && indented {
            plain_block.push(line);
            continue;
        }
        // Carry sensitive-key continuation state across line classification (including indented
        // JSON strings/numbers and YAML block scalars, R16#15).
        if !in_malformed_structured {
            let prev_opens_sensitive = pending_sensitive_continuation
                || plain_block
                    .iter()
                    .rev()
                    .find(|l| !l.trim().is_empty())
                    .is_some_and(|last| redact_structured_text_line(last.trim()).1);
            if prev_opens_sensitive && (indented || !line_starts_new_key_value(t)) {
                flush_plain(
                    &mut plain_block,
                    &mut out_lines,
                    &mut pending_sensitive_continuation,
                );
                out_lines.push("[REDACTED]".into());
                pending_sensitive_continuation = indented;
                continue;
            }
        }
        if in_malformed_structured {
            // Keep suppressing ALL lines inside a malformed multiline JSON fragment.
        } else if let Ok(val) = serde_json::from_str::<serde_json::Value>(t) {
            flush_plain(
                &mut plain_block,
                &mut out_lines,
                &mut pending_sensitive_continuation,
            );
            in_credential_header = false;
            if pending_sensitive_continuation && (indented || !line_starts_new_key_value(t)) {
                out_lines.push("[REDACTED]".into());
                pending_sensitive_continuation = indented;
            } else {
                pending_sensitive_continuation = false;
                out_lines.push(redact_diagnostic_json(&val).to_string());
            }
        } else if is_malformed_structured_diagnostic(t, was_truncated) {
            flush_plain(
                &mut plain_block,
                &mut out_lines,
                &mut pending_sensitive_continuation,
            );
            in_credential_header = false;
            pending_sensitive_continuation = false;
            in_malformed_structured = true;
            out_lines.push("[redacted incomplete structured diagnostic]".into());
        } else if vela_core::line_has_credential_header(line) {
            in_credential_header = true;
            plain_block.push(line);
        } else {
            in_credential_header = false;
            plain_block.push(line);
        }
    }
    flush_plain(
        &mut plain_block,
        &mut out_lines,
        &mut pending_sensitive_continuation,
    );
    let joined = out_lines.join(" | ");
    truncate_utf8(&joined, MAX_COMMAND_STDERR_BYTES)
}

fn redact_diagnostic_json(val: &serde_json::Value) -> serde_json::Value {
    fn scrub_strings(v: serde_json::Value) -> serde_json::Value {
        match v {
            serde_json::Value::String(s) => {
                let mut lines = Vec::new();
                let mut pending_cont = false;
                for line in s.lines() {
                    let indented = line.starts_with([' ', '\t']);
                    let trimmed = line.trim();
                    if pending_cont && (indented || !line_starts_new_key_value(trimmed)) {
                        lines.push("[REDACTED]".to_owned());
                        pending_cont = indented;
                        continue;
                    }
                    let (clean, open_sens) = redact_structured_text_line(line);
                    lines.push(clean);
                    pending_cont = open_sens;
                }
                serde_json::Value::String(lines.join("\n"))
            }
            serde_json::Value::Array(arr) => {
                serde_json::Value::Array(arr.into_iter().map(scrub_strings).collect())
            }
            serde_json::Value::Object(map) => serde_json::Value::Object(
                map.into_iter()
                    .map(|(k, v)| (k, scrub_strings(v)))
                    .collect(),
            ),
            other => other,
        }
    }
    scrub_strings(redact_json_value(val, None))
}

fn line_starts_new_key_value(trimmed: &str) -> bool {
    let bytes = trimmed.as_bytes();
    if bytes.is_empty() {
        return false;
    }
    let mut j = 0;
    if bytes[0] == b'"' {
        j = 1;
        while j < bytes.len() && bytes[j] != b'"' {
            j += 1;
        }
        if j >= bytes.len() {
            return false;
        }
        j += 1;
    } else if bytes[0].is_ascii_alphabetic() || bytes[0] == b'_' {
        while j < bytes.len()
            && (bytes[j].is_ascii_alphanumeric() || matches!(bytes[j], b'_' | b'-' | b'.'))
        {
            j += 1;
        }
    } else {
        return false;
    }
    while j < bytes.len() && bytes[j].is_ascii_whitespace() {
        j += 1;
    }
    j < bytes.len() && matches!(bytes[j], b':' | b'=')
}

fn redact_structured_text_line(line: &str) -> (String, bool) {
    let bytes = line.as_bytes();
    let mut out = String::with_capacity(line.len());
    let mut pending_multiline = false;
    let mut i = 0;
    while i < bytes.len() {
        let ch = line[i..].chars().next().unwrap_or(' ');
        if ch == '"' || ch.is_ascii_alphabetic() || ch == '_' {
            let start = i;
            let quoted = ch == '"';
            let key_start = if quoted { i + 1 } else { i };
            let mut j = key_start;
            while j < bytes.len() {
                let b = bytes[j];
                if quoted {
                    if b == b'"' {
                        break;
                    }
                    j += 1;
                } else if b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-' | b'.') {
                    j += 1;
                } else {
                    break;
                }
            }
            let key = &line[key_start..j];
            let after_key = if quoted && j < bytes.len() && bytes[j] == b'"' {
                j + 1
            } else {
                j
            };
            let mut k = after_key;
            while k < bytes.len() && bytes[k].is_ascii_whitespace() {
                k += 1;
            }
            if !key.is_empty()
                && is_sensitive_key(key)
                && k < bytes.len()
                && matches!(bytes[k], b':' | b'=')
            {
                let mut v_start = k + 1;
                while v_start < bytes.len() && bytes[v_start].is_ascii_whitespace() {
                    v_start += 1;
                }
                let mut v_end = v_start;
                let mut unclosed_quote = false;
                if v_end < bytes.len() && matches!(bytes[v_end], b'"' | b'\'') {
                    let q = bytes[v_end];
                    v_end += 1;
                    let mut closed = false;
                    while v_end < bytes.len() {
                        if bytes[v_end] == b'\\' && v_end + 1 < bytes.len() {
                            v_end += 2;
                        } else if bytes[v_end] == q {
                            v_end += 1;
                            closed = true;
                            break;
                        } else {
                            v_end += 1;
                        }
                    }
                    if !closed {
                        unclosed_quote = true;
                    }
                } else {
                    let key_lower = key.to_ascii_lowercase();
                    let full_header_value = matches!(
                        key_lower.as_str(),
                        "authorization"
                            | "proxy-authorization"
                            | "cookie"
                            | "set-cookie"
                            | "x-api-key"
                            | "x-auth-token"
                    );
                    if full_header_value {
                        // Consume complete unquoted header value (e.g. `Bearer <jwt>` or multi-value `Cookie: a=1; b=2`) (#7).
                        while v_end < bytes.len() && !matches!(bytes[v_end], b'\r' | b'\n') {
                            v_end += 1;
                        }
                    } else {
                        let rest = &line[v_start..];
                        let has_auth_scheme = [
                            "bearer ",
                            "basic ",
                            "token ",
                            "digest ",
                            "apikey ",
                            "aws4-hmac-sha256 ",
                        ]
                        .iter()
                        .any(|p| {
                            rest.len() >= p.len()
                                && rest.is_char_boundary(p.len())
                                && rest[..p.len()].eq_ignore_ascii_case(p)
                        });
                        if has_auth_scheme {
                            // Consume scheme + whitespace + credential token(s).
                            while v_end < bytes.len()
                                && !bytes[v_end].is_ascii_whitespace()
                                && !matches!(bytes[v_end], b',' | b';' | b'}' | b']')
                            {
                                v_end += 1;
                            }
                            while v_end < bytes.len() && bytes[v_end].is_ascii_whitespace() {
                                v_end += 1;
                            }
                        }
                        while v_end < bytes.len()
                            && !bytes[v_end].is_ascii_whitespace()
                            && !matches!(bytes[v_end], b',' | b';' | b'}' | b']')
                        {
                            v_end += 1;
                        }
                    }
                }
                let val_slice = line[v_start..v_end].trim();
                let is_yaml_block_scalar =
                    matches!(val_slice, "|" | ">" | "|-" | "|+" | ">-" | ">+")
                        || ((val_slice.starts_with('|') || val_slice.starts_with('>'))
                            && val_slice[1..]
                                .bytes()
                                .all(|b| b.is_ascii_digit() || matches!(b, b'+' | b'-')));
                out.push_str(&line[start..v_start]);
                out.push_str("[REDACTED]");
                if v_start >= bytes.len() || unclosed_quote || is_yaml_block_scalar {
                    pending_multiline = true;
                }
                i = v_end;
                continue;
            }
            // Single-pass O(N) advance over non-sensitive identifiers (R15#41).
            if !quoted && j > start {
                out.push_str(&line[start..j]);
                i = j;
                continue;
            }
        }
        out.push(ch);
        i += ch.len_utf8();
    }
    (redact_str(&out), pending_multiline)
}

fn truncate_utf8(s: &str, max_bytes: usize) -> String {
    if s.len() <= max_bytes {
        return s.to_owned();
    }
    let mut end = max_bytes;
    while end > 0 && !s.is_char_boundary(end) {
        end -= 1;
    }
    format!("{}...", &s[..end])
}

fn map_otlp_response(
    result: Result<http::Response<ureq::Body>, ureq::Error>,
    signal: OtlpSignalKind,
) -> DeliveryOutcome {
    match result {
        Ok(resp) => {
            let code = resp.status().as_u16();
            if (200..300).contains(&code) {
                let is_json = resp
                    .headers()
                    .get("content-type")
                    .and_then(|v| v.to_str().ok())
                    .is_some_and(|ct| ct.to_ascii_lowercase().contains("application/json"));
                let mut body = Vec::new();
                let read_res = resp
                    .into_body()
                    .into_reader()
                    .take((MAX_OTLP_RESPONSE_BYTES + 1) as u64)
                    .read_to_end(&mut body);
                if let Err(err) = read_res {
                    return DeliveryOutcome::Indeterminate {
                        reason: format!(
                            "downstream OTLP 2xx acknowledgment read error (indeterminate): {err}"
                        ),
                    };
                }
                if body.len() > MAX_OTLP_RESPONSE_BYTES {
                    return DeliveryOutcome::Indeterminate {
                        reason: "downstream OTLP 2xx acknowledgment truncated beyond cap (indeterminate)".into(),
                    };
                }
                match parse_otlp_partial_success(&body, is_json, signal) {
                    Ok(Some((rejected, msg))) => {
                        // Redact and bound downstream OTLP error text before storing in `/stats` (R14#13).
                        let safe_msg = redact_diagnostic_text(&msg, false);
                        let reason = if rejected > 0 {
                            if safe_msg.is_empty() {
                                format!(
                                    "downstream OTLP partialSuccess rejected {rejected} item(s)"
                                )
                            } else {
                                format!(
                                    "downstream OTLP partialSuccess ({rejected} rejected): {safe_msg}"
                                )
                            }
                        } else if safe_msg.is_empty() {
                            "downstream OTLP partialSuccess warning".into()
                        } else {
                            format!("downstream OTLP partialSuccess warning: {safe_msg}")
                        };
                        DeliveryOutcome::Partial { rejected, reason }
                    }
                    Ok(None) => DeliveryOutcome::Delivered,
                    Err(err) => DeliveryOutcome::Indeterminate {
                        reason: format!(
                            "downstream OTLP 2xx acknowledgment unreadable (indeterminate): {err}"
                        ),
                    },
                }
            } else {
                // OTLP/HTTP retryable codes exclude HTTP 500 so committed metric deltas are never
                // replayed and double-counted after a receiver-side post-commit durability error (R14#5).
                map_otlp_non_2xx_response(code, resp.headers())
            }
        }
        Err(err) => {
            let definitely_before_send = matches!(
                err,
                ureq::Error::HostNotFound
                    | ureq::Error::ConnectionFailed
                    | ureq::Error::BadUri(_)
                    | ureq::Error::Tls(_)
                    | ureq::Error::Timeout(ureq::Timeout::Resolve | ureq::Timeout::Connect)
            );
            if matches!(signal, OtlpSignalKind::Metrics) && !definitely_before_send {
                // Ambiguous post-send transport error on replay-sensitive metric deltas (R16#43).
                DeliveryOutcome::Indeterminate {
                    reason: format!("ambiguous post-send OTLP metrics transport error: {err}"),
                }
            } else {
                DeliveryOutcome::Retryable {
                    reason: err.to_string(),
                    retry_after_ms: None,
                }
            }
        }
    }
}

/// Exact decimal/scientific parser for nonnegative `int64` (`0..=i64::MAX`) without any `f64`
/// rounding or underflow so values like `1.0000000000000001` or `1e-400` are rejected (R16#42).
fn parse_exact_nonneg_decimal_i64(raw: &str) -> Option<u64> {
    let s = raw.trim();
    if s.is_empty() || s.len() > 128 {
        return None;
    }
    let (neg, unsigned) = if let Some(rest) = s.strip_prefix('-') {
        (true, rest)
    } else if let Some(rest) = s.strip_prefix('+') {
        (false, rest)
    } else {
        (false, s)
    };
    let (mantissa, exp): (&str, i64) = match unsigned.find(['e', 'E']) {
        Some(pos) => {
            let exp_str = &unsigned[pos + 1..];
            if exp_str.is_empty() {
                return None;
            }
            let e: i64 = exp_str.parse().ok()?;
            (&unsigned[..pos], e)
        }
        None => (unsigned, 0),
    };
    let (int_part, frac_part) = match mantissa.split_once('.') {
        Some((a, b)) => (a, b),
        None => (mantissa, ""),
    };
    if (int_part.is_empty() && frac_part.is_empty())
        || !int_part.bytes().all(|b| b.is_ascii_digit())
        || !frac_part.bytes().all(|b| b.is_ascii_digit())
    {
        return None;
    }
    let mut digits = Vec::with_capacity(int_part.len() + frac_part.len());
    digits.extend_from_slice(int_part.as_bytes());
    digits.extend_from_slice(frac_part.as_bytes());
    let first_nz = digits.iter().position(|&b| b != b'0');
    let Some(first_nz) = first_nz else {
        return Some(0);
    };
    if neg {
        return None;
    }
    let last_nz = digits.iter().rposition(|&b| b != b'0')?;
    let sig = &digits[first_nz..=last_nz];
    let trailing_zeros = i64::try_from(digits.len() - 1 - last_nz).ok()?;
    let frac_len = i64::try_from(frac_part.len()).ok()?;
    let scale = exp.checked_sub(frac_len)?.checked_add(trailing_zeros)?;
    if scale < 0 {
        return None;
    }
    let total_digits = i64::try_from(sig.len()).ok()?.checked_add(scale)?;
    if total_digits > 19 {
        return None;
    }
    let mut acc: u64 = 0;
    for &b in sig {
        acc = acc.checked_mul(10)?.checked_add(u64::from(b - b'0'))?;
    }
    for _ in 0..scale {
        acc = acc.checked_mul(10)?;
    }
    i64::try_from(acc).ok().map(|_| acc)
}

/// Parse a `ProtoJSON` nonnegative `int64` (`0..=i64::MAX`) without float rounding/underflow (R15#40, R16#42).
fn parse_protojson_nonneg_i64(val: &serde_json::Value) -> Option<u64> {
    if let Some(i) = val.as_i64() {
        return u64::try_from(i).ok();
    }
    if let Some(u) = val.as_u64() {
        return i64::try_from(u).ok().map(|_| u);
    }
    if let serde_json::Value::Number(n) = val {
        return parse_exact_nonneg_decimal_i64(&n.to_string());
    }
    parse_exact_nonneg_decimal_i64(val.as_str()?)
}

fn parse_otlp_partial_success(
    body: &[u8],
    is_json: bool,
    signal: OtlpSignalKind,
) -> Result<Option<(u64, String)>, String> {
    if body.is_empty() {
        if is_json {
            return Err("empty OTLP JSON response body".into());
        }
        return Ok(None);
    }
    if is_json {
        let body_str = std::str::from_utf8(body).map_err(|e| format!("invalid UTF-8 JSON: {e}"))?;
        // Reject duplicate JSON keys so a trailing zero cannot hide an earlier rejection (R16#42).
        let v = vela_otlp::parse_json_bounded_strict_numbers(
            body_str,
            MAX_OTLP_RESPONSE_BYTES,
            vela_otlp::MAX_JSON_DEPTH,
        )
        .map_err(|e| format!("invalid JSON: {e}"))?;
        let Some(root) = v.as_object() else {
            return Err("OTLP JSON response root is not an object".into());
        };
        if root.contains_key("partialSuccess") && root.contains_key("partial_success") {
            return Err("conflicting `partialSuccess` and `partial_success` keys".into());
        }
        let Some(ps) = root
            .get("partialSuccess")
            .or_else(|| root.get("partial_success"))
        else {
            return Ok(None);
        };
        if ps.is_null() {
            return Ok(None);
        }
        let Some(ps_obj) = ps.as_object() else {
            return Err("partialSuccess is not an object".into());
        };
        let (camel_field, snake_field, forbidden_fields): (&str, &str, &[&str]) = match signal {
            OtlpSignalKind::Logs => (
                "rejectedLogRecords",
                "rejected_log_records",
                &[
                    "rejectedDataPoints",
                    "rejected_data_points",
                    "rejectedSpans",
                    "rejected_spans",
                ],
            ),
            OtlpSignalKind::Metrics => (
                "rejectedDataPoints",
                "rejected_data_points",
                &[
                    "rejectedLogRecords",
                    "rejected_log_records",
                    "rejectedSpans",
                    "rejected_spans",
                ],
            ),
        };
        for wrong in forbidden_fields {
            if ps_obj.contains_key(*wrong) {
                return Err(format!("wrong-signal partialSuccess field `{wrong}`"));
            }
        }
        if ps_obj.contains_key(camel_field) && ps_obj.contains_key(snake_field) {
            return Err(format!(
                "conflicting `{camel_field}` and `{snake_field}` keys in partialSuccess"
            ));
        }
        if ps_obj.contains_key("errorMessage") && ps_obj.contains_key("error_message") {
            return Err(
                "conflicting `errorMessage` and `error_message` keys in partialSuccess".into(),
            );
        }
        let rej = if let Some(val) = ps_obj.get(camel_field).or_else(|| ps_obj.get(snake_field)) {
            if val.is_null() {
                0
            } else {
                parse_protojson_nonneg_i64(val)
                    .ok_or_else(|| format!("invalid `{camel_field}` int64 value"))?
            }
        } else {
            0
        };
        let msg = if let Some(val) = ps_obj
            .get("errorMessage")
            .or_else(|| ps_obj.get("error_message"))
        {
            if val.is_null() {
                String::new()
            } else if let Some(s) = val.as_str() {
                s.to_owned()
            } else {
                return Err("partialSuccess.errorMessage is not a string".into());
            }
        } else {
            String::new()
        };
        if rej > 0 || !msg.is_empty() {
            return Ok(Some((rej, msg)));
        }
        Ok(None)
    } else {
        decode_partial_success_protobuf(body).map_err(|e| e.to_string())
    }
}

fn map_ureq_response(result: Result<http::Response<ureq::Body>, ureq::Error>) -> DeliveryOutcome {
    match result {
        Ok(resp) => {
            let code = resp.status().as_u16();
            if (200..300).contains(&code) {
                DeliveryOutcome::Delivered
            } else {
                map_non_2xx_response(code, resp.headers())
            }
        }
        Err(err) => DeliveryOutcome::Retryable {
            reason: err.to_string(),
            retry_after_ms: None,
        },
    }
}

/// OTLP/HTTP retry classification per OTLP spec: only 429, 502, 503, and 504 are retryable;
/// HTTP 500 is treated as permanent so delta metrics are never double-counted on replay (R14#5).
fn map_otlp_non_2xx_response(code: u16, headers: &http::HeaderMap) -> DeliveryOutcome {
    if matches!(code, 429 | 502 | 503 | 504) {
        let retry_after_ms = headers
            .get("retry-after")
            .and_then(|v| v.to_str().ok())
            .and_then(|s| parse_retry_after_ms(s, now_epoch_ms()));
        DeliveryOutcome::Retryable {
            reason: format!("HTTP {code}"),
            retry_after_ms,
        }
    } else {
        DeliveryOutcome::Permanent {
            reason: format!("HTTP {code}"),
        }
    }
}

fn map_non_2xx_response(code: u16, headers: &http::HeaderMap) -> DeliveryOutcome {
    if code == 429 || code >= 500 {
        let retry_after_ms = headers
            .get("retry-after")
            .and_then(|v| v.to_str().ok())
            .and_then(|s| parse_retry_after_ms(s, now_epoch_ms()));
        DeliveryOutcome::Retryable {
            reason: format!("HTTP {code}"),
            retry_after_ms,
        }
    } else {
        DeliveryOutcome::Permanent {
            reason: format!("HTTP {code}"),
        }
    }
}

fn parse_retry_after_ms(raw: &str, now_ms: u64) -> Option<u64> {
    let trimmed = raw.trim();
    if let Ok(secs) = trimmed.parse::<u64>() {
        return Some(secs.saturating_mul(1000));
    }
    let now_secs = now_ms / 1000;
    let target_secs = parse_http_date_unix_secs(trimmed, now_secs)?;
    Some(target_secs.saturating_sub(now_secs).saturating_mul(1000))
}

fn parse_http_date_unix_secs(raw: &str, now_secs: u64) -> Option<u64> {
    parse_imf_fixdate_unix_secs(raw)
        .or_else(|| parse_rfc850_date_unix_secs(raw, now_secs))
        .or_else(|| parse_asctime_date_unix_secs(raw))
}

fn civil_from_unix_secs(unix_secs: u64) -> (i64, u32, u32, u64) {
    let tod = unix_secs % 86_400;
    let z = (unix_secs / 86_400).cast_signed() + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = (z - era * 146_097) as u64;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let y = yoe.cast_signed() + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = (doy - (153 * mp + 2) / 5 + 1) as u32;
    let m = (if mp < 10 { mp + 3 } else { mp - 9 }) as u32;
    (y + i64::from(m <= 2), m, d, tod)
}

fn add_calendar_years_utc(unix_secs: u64, delta_years: i64) -> u64 {
    let (y, m, d, tod) = civil_from_unix_secs(unix_secs);
    let target_y = y + delta_years;
    let is_leap = (target_y % 4 == 0 && target_y % 100 != 0) || target_y % 400 == 0;
    let clamped_d = if m == 2 && d == 29 && !is_leap { 28 } else { d };
    let days = days_from_civil(target_y, m, clamped_d).max(0) as u64;
    days.saturating_mul(86_400).saturating_add(tod)
}

fn parse_month_abbr(m: &str) -> Option<u32> {
    match m {
        "Jan" => Some(1),
        "Feb" => Some(2),
        "Mar" => Some(3),
        "Apr" => Some(4),
        "May" => Some(5),
        "Jun" => Some(6),
        "Jul" => Some(7),
        "Aug" => Some(8),
        "Sep" => Some(9),
        "Oct" => Some(10),
        "Nov" => Some(11),
        "Dec" => Some(12),
        _ => None,
    }
}

const fn days_in_month(year: i64, month: u32) -> u32 {
    match month {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        2 => {
            if (year % 4 == 0 && year % 100 != 0) || year % 400 == 0 {
                29
            } else {
                28
            }
        }
        _ => 0,
    }
}

fn assemble_utc_secs(year: i64, month: u32, day: u32, hms: &str) -> Option<u64> {
    let time_parts: Vec<&str> = hms.split(':').collect();
    if time_parts.len() != 3 {
        return None;
    }
    let hour: u64 = time_parts[0].parse().ok()?;
    let min: u64 = time_parts[1].parse().ok()?;
    let sec: u64 = time_parts[2].parse().ok()?;
    let max_day = days_in_month(year, month);
    if max_day == 0 || day == 0 || day > max_day || hour > 23 || min > 59 || sec > 60 {
        return None;
    }
    let days = days_from_civil(year, month, day);
    if days < 0 {
        return None;
    }
    (days as u64)
        .checked_mul(86_400)?
        .checked_add(hour * 3600 + min * 60 + sec)
}

fn parse_imf_fixdate_unix_secs(raw: &str) -> Option<u64> {
    let (_, rest) = raw.split_once(',')?;
    let parts: Vec<&str> = rest.split_whitespace().collect();
    if parts.len() != 5 || !parts[4].eq_ignore_ascii_case("GMT") {
        return None;
    }
    let day: u32 = parts[0].parse().ok()?;
    let month = parse_month_abbr(parts[1])?;
    let year: i64 = parts[2].parse().ok()?;
    assemble_utc_secs(year, month, day, parts[3])
}

fn parse_rfc850_date_unix_secs(raw: &str, now_secs: u64) -> Option<u64> {
    let (_, rest) = raw.split_once(',')?;
    let parts: Vec<&str> = rest.split_whitespace().collect();
    if parts.len() != 3 || !parts[2].eq_ignore_ascii_case("GMT") {
        return None;
    }
    let dmy: Vec<&str> = parts[0].split('-').collect();
    if dmy.len() != 3 {
        return None;
    }
    let day: u32 = dmy[0].parse().ok()?;
    let month = parse_month_abbr(dmy[1])?;
    let yy: i64 = dmy[2].parse().ok()?;
    if !(0..=99).contains(&yy) {
        return None;
    }
    // RFC 9110 §5.6.7: compare exact candidate timestamp against now + 50 calendar years (#26).
    let (now_year, _, _, _) = civil_from_unix_secs(now_secs);
    let century = (now_year / 100) * 100;
    let limit_secs = add_calendar_years_utc(now_secs, 50);
    let mut year = century + yy;
    if let Some(next_c) = assemble_utc_secs(year + 100, month, day, parts[1])
        && next_c <= limit_secs
    {
        return Some(next_c);
    }
    if let Some(cur_c) = assemble_utc_secs(year, month, day, parts[1]) {
        if cur_c > limit_secs {
            year -= 100;
            return assemble_utc_secs(year, month, day, parts[1]);
        }
        return Some(cur_c);
    }
    assemble_utc_secs(year - 100, month, day, parts[1])
}

fn parse_asctime_date_unix_secs(raw: &str) -> Option<u64> {
    let parts: Vec<&str> = raw.split_whitespace().collect();
    if parts.len() != 5 {
        return None;
    }
    let month = parse_month_abbr(parts[1])?;
    let day: u32 = parts[2].parse().ok()?;
    let year: i64 = parts[4].parse().ok()?;
    assemble_utc_secs(year, month, day, parts[3])
}

fn days_from_civil(year: i64, month: u32, day: u32) -> i64 {
    let y = if month <= 2 { year - 1 } else { year };
    let era = if y >= 0 { y } else { y - 399 } / 400;
    let yoe = (y - era * 400) as u64;
    let m = u64::from(month);
    let doy = (153 * (if m > 2 { m - 3 } else { m + 9 }) + 2) / 5 + u64::from(day) - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + doe.cast_signed() - 719_468
}

// ---------------------------------------------------------------------------
// Per-sink worker state & RemotePipeline

/// Single lock-protected job lifecycle ledger ensuring every admitted job is settled
/// exactly once and shutdown snapshots are consistent without double-counting or gaps (#19).
#[derive(Default)]
struct SettlementTracker {
    unsettled: u64,
    abandoned: u64,
}

struct SinkMetrics {
    name: String,
    kind: &'static str,
    sent: AtomicU64,
    retried: AtomicU64,
    dropped: AtomicU64,
    rejected: AtomicU64,
    backlog: AtomicU64,
    settlement: Arc<Mutex<SettlementTracker>>,
    queued_bytes: AtomicU64,
    last_success_unix_ms: AtomicU64,
    last_error: Mutex<Option<String>>,
}

impl SinkMetrics {
    fn new(name: String, kind: &'static str, settlement: Arc<Mutex<SettlementTracker>>) -> Self {
        Self {
            name,
            kind,
            sent: AtomicU64::new(0),
            retried: AtomicU64::new(0),
            dropped: AtomicU64::new(0),
            rejected: AtomicU64::new(0),
            backlog: AtomicU64::new(0),
            settlement,
            queued_bytes: AtomicU64::new(0),
            last_success_unix_ms: AtomicU64::new(0),
            last_error: Mutex::new(None),
        }
    }

    fn set_error(&self, err: String) {
        *self
            .last_error
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(err);
    }

    fn snapshot(&self) -> RemoteSinkStats {
        let last_ok = self.last_success_unix_ms.load(Ordering::Relaxed);
        let last_error = self
            .last_error
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone();
        RemoteSinkStats {
            name: self.name.clone(),
            kind: self.kind.to_owned(),
            sent: self.sent.load(Ordering::Relaxed),
            retried: self.retried.load(Ordering::Relaxed),
            dropped: self.dropped.load(Ordering::Relaxed),
            rejected: self.rejected.load(Ordering::Relaxed),
            backlog: self.backlog.load(Ordering::Relaxed),
            last_success_unix_ms: (last_ok > 0).then_some(last_ok),
            last_error,
        }
    }
}

struct HourByteBudget {
    window_start_ms: u64,
    used_bytes: u64,
    max_bytes_per_hour: u64,
}

impl HourByteBudget {
    fn new(max_bytes_per_hour: u64) -> Self {
        Self {
            window_start_ms: now_epoch_ms(),
            used_bytes: 0,
            max_bytes_per_hour,
        }
    }

    fn allow_and_debit(&mut self, now_ms: u64, bytes: u64) -> bool {
        if now_ms.saturating_sub(self.window_start_ms) >= 3_600_000 {
            self.window_start_ms = now_ms;
            self.used_bytes = 0;
        }
        if self.used_bytes.saturating_add(bytes) > self.max_bytes_per_hour {
            return false;
        }
        self.used_bytes = self.used_bytes.saturating_add(bytes);
        true
    }
}

/// RAII charge holding a queued/in-flight item's byte footprint in `SinkMetrics::queued_bytes`
/// through worker batch accumulation and delivery (#14).
struct QueueBytePermit {
    bytes: u64,
    metrics: Arc<SinkMetrics>,
    settled: bool,
}

impl QueueBytePermit {
    fn settle(mut self, abandoned: bool) {
        if !self.settled {
            let mut s = self
                .metrics
                .settlement
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            s.unsettled = s.unsettled.saturating_sub(1);
            if abandoned {
                s.abandoned = s.abandoned.saturating_add(1);
            }
            self.settled = true;
        }
    }

    fn settle_batch(permits: &mut Vec<Self>, abandoned: bool) {
        let mut count = 0_u64;
        let tracker = permits.first().map(|p| Arc::clone(&p.metrics.settlement));
        for p in permits.iter_mut() {
            if !p.settled {
                p.settled = true;
                count += 1;
            }
        }
        if count > 0
            && let Some(tr) = tracker
        {
            let mut s = tr.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
            s.unsettled = s.unsettled.saturating_sub(count);
            if abandoned {
                s.abandoned = s.abandoned.saturating_add(count);
            }
        }
        permits.clear();
    }
}

impl Drop for QueueBytePermit {
    fn drop(&mut self) {
        if !self.settled {
            // Unsettled drop (channel drain on cancel or worker panic) counts as abandoned once (#19).
            let mut s = self
                .metrics
                .settlement
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            s.unsettled = s.unsettled.saturating_sub(1);
            s.abandoned = s.abandoned.saturating_add(1);
            self.settled = true;
        }
        self.metrics
            .queued_bytes
            .fetch_sub(self.bytes, Ordering::AcqRel);
    }
}

trait HasPermit {
    fn settle_not_admitted(self);
}

struct RawLogJob {
    def: Arc<Definition>,
    record: Arc<LogRecord>,
    permit: QueueBytePermit,
}

fn apply_transition(
    mut event: WebhookEvent,
    transition: Option<&vela_compute::Transition>,
    cap: usize,
) -> Result<WebhookEvent, vela_core::ValidationError> {
    let Some(t) = transition else {
        return Ok(event);
    };
    event.state = if t.firing {
        AlertState::Firing
    } else {
        AlertState::Resolved
    };
    event.episode_key.clone_from(&t.episode_key);
    event.event_id.clone_from(&t.transition_id);
    event.evidence_ref.from = format_rfc3339_utc(t.evidence_from_ms);
    event.evidence_ref.to = format_rfc3339_utc(t.evidence_to_ms);
    if let Some(priority) = t.priority {
        event.tier = Some(if priority >= 2 {
            vela_core::DeliveryTier::L3
        } else {
            vela_core::DeliveryTier::L2
        });
        event
            .routing_hints
            .insert("priority".into(), priority.to_string());
        event.suggested_queries.push(vela_core::SuggestedQueryRef {
            op: "episodes".into(),
            episode_key: Some(t.episode_key.clone()),
            target: None,
            service: None,
            error_group: None,
            trace_id: None,
            from: Some(event.evidence_ref.from.clone()),
            to: Some(event.evidence_ref.to.clone()),
        });
    }
    event.sanitized(cap)
}

struct RawAlertJob {
    transition: Option<vela_compute::Transition>,
    service: Arc<str>,
    stream_dir: Arc<PathBuf>,
    record: Arc<LogRecord>,
    severity: AlertSeverity,
    permit: QueueBytePermit,
}

struct MetricJob {
    point: Arc<OtlpMetricPoint>,
    permit: QueueBytePermit,
}

impl HasPermit for RawLogJob {
    fn settle_not_admitted(self) {
        self.permit.settle(false);
    }
}

impl HasPermit for RawAlertJob {
    fn settle_not_admitted(self) {
        self.permit.settle(false);
    }
}

impl HasPermit for MetricJob {
    fn settle_not_admitted(self) {
        self.permit.settle(false);
    }
}

/// Outcome returned by [`RemotePipeline::shutdown`] reporting whether all queued jobs
/// drained cleanly before the shutdown deadline (#29).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RemoteShutdownReport {
    pub drained_cleanly: bool,
    pub abandoned_jobs: u64,
}

struct OtlpLogRoute {
    min_severity: AlertSeverity,
    tx: Mutex<Option<SyncSender<RawLogJob>>>,
    metrics: Arc<SinkMetrics>,
    thread: Mutex<Option<JoinHandle<()>>>,
}

struct OtlpMetricRoute {
    allow_metrics: HashSet<String>,
    tx: Mutex<Option<SyncSender<MetricJob>>>,
    metrics: Arc<SinkMetrics>,
    thread: Mutex<Option<JoinHandle<()>>>,
}

struct AlertRoute {
    min_severity: AlertSeverity,
    tx: Mutex<Option<SyncSender<RawAlertJob>>>,
    metrics: Arc<SinkMetrics>,
    thread: Mutex<Option<JoinHandle<()>>>,
}

/// Coordinates all configured remote sinks behind `IngestObserver`.
pub struct RemotePipeline {
    otlp_logs: Vec<OtlpLogRoute>,
    otlp_metrics: Vec<OtlpMetricRoute>,
    webhooks: Vec<AlertRoute>,
    commands: Vec<AlertRoute>,
    cancel: Arc<AtomicBool>,
    settlement: Arc<Mutex<SettlementTracker>>,
}

impl RemotePipeline {
    /// Construct and spawn worker threads from a pre-validated `LoadedConfig` (no secret re-read).
    pub fn from_loaded_config(loaded: &LoadedConfig) -> Result<Self, String> {
        Self::build(
            &loaded.config,
            &loaded.otlp_bearer_tokens,
            &loaded.webhook_secrets,
        )
    }

    /// Construct and spawn worker threads directly from a `VelaConfig` (reads configured secret files).
    pub fn from_config(cfg: &VelaConfig) -> Result<Self, String> {
        let mut otlp_tokens = BTreeMap::new();
        for oc in &cfg.remote.otlp {
            if let Some(path) = &oc.bearer_token_file {
                let tok = std::fs::read_to_string(path)
                    .map_err(|e| format!("read bearer_token_file {}: {e}", path.display()))?
                    .trim()
                    .to_owned();
                if tok.is_empty() {
                    return Err(format!("bearer_token_file {} is empty", path.display()));
                }
                otlp_tokens.insert(oc.name.clone(), tok);
            }
        }
        let mut webhook_secrets = BTreeMap::new();
        for wc in &cfg.remote.webhook {
            let secret = std::fs::read_to_string(&wc.signing_secret_file)
                .map_err(|e| {
                    format!(
                        "read signing_secret_file {}: {e}",
                        wc.signing_secret_file.display()
                    )
                })?
                .trim()
                .to_owned();
            if secret.is_empty() {
                return Err(format!(
                    "signing_secret_file {} is empty",
                    wc.signing_secret_file.display()
                ));
            }
            webhook_secrets.insert(wc.name.clone(), secret);
        }
        Self::build(cfg, &otlp_tokens, &webhook_secrets)
    }

    fn build(
        cfg: &VelaConfig,
        otlp_tokens: &BTreeMap<String, String>,
        webhook_secrets: &BTreeMap<String, String>,
    ) -> Result<Self, String> {
        let cancel = Arc::new(AtomicBool::new(false));
        let settlement = Arc::new(Mutex::new(SettlementTracker::default()));
        let mut otlp_logs = Vec::new();
        let mut otlp_metrics = Vec::new();
        for oc in &cfg.remote.otlp {
            if oc.encoding == OtlpEncoding::Json {
                return Err(format!(
                    "remote.otlp `{}`: JSON encoding is not supported yet; use protobuf",
                    oc.name
                ));
            }
            let bearer = otlp_tokens.get(&oc.name).cloned();
            let max_bytes = parse_byte_size(&oc.max_bytes_per_hour)?;
            let flush_interval = Duration::from_millis(parse_duration_ms(&oc.flush_interval)?);
            let gzip = oc.compression == CompressionKind::Gzip;
            let allow_attrs: HashSet<String> = oc.allow_attributes.iter().cloned().collect();
            let sink: Arc<dyn RemoteSink> = Arc::new(OtlpHttpSink::new(
                oc.name.clone(),
                oc.endpoint.clone(),
                bearer,
            ));

            match oc.signal {
                RemoteSignal::Logs => {
                    let min_severity = oc.min_severity.unwrap_or(AlertSeverity::Fatal);
                    otlp_logs.push(spawn_otlp_log_route(
                        sink,
                        min_severity,
                        gzip,
                        flush_interval,
                        max_bytes,
                        allow_attrs,
                        oc.queue_capacity,
                        Arc::clone(&cancel),
                        Arc::clone(&settlement),
                    )?);
                }
                RemoteSignal::Metrics => {
                    otlp_metrics.push(spawn_otlp_metric_route(
                        sink,
                        oc.allow_metrics.iter().cloned().collect(),
                        gzip,
                        flush_interval,
                        max_bytes,
                        allow_attrs,
                        oc.queue_capacity,
                        Arc::clone(&cancel),
                        Arc::clone(&settlement),
                    )?);
                }
                RemoteSignal::Traces => {
                    return Err(format!(
                        "remote.otlp `{}`: trace export is not supported",
                        oc.name
                    ));
                }
            }
        }

        let mut webhooks = Vec::new();
        for wc in &cfg.remote.webhook {
            let secret = webhook_secrets.get(&wc.name).cloned().ok_or_else(|| {
                format!("missing preloaded signing secret for webhook `{}`", wc.name)
            })?;
            webhooks.push(spawn_webhook_route(
                &cfg.machine,
                wc,
                secret,
                Arc::clone(&cancel),
                Arc::clone(&settlement),
            )?);
        }

        let mut commands = Vec::new();
        for cc in &cfg.remote.command {
            commands.push(spawn_command_route(
                &cfg.machine,
                cc,
                Arc::clone(&cancel),
                Arc::clone(&settlement),
            )?);
        }

        Ok(Self {
            otlp_logs,
            otlp_metrics,
            webhooks,
            commands,
            cancel,
            settlement,
        })
    }

    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.otlp_logs.is_empty()
            && self.otlp_metrics.is_empty()
            && self.webhooks.is_empty()
            && self.commands.is_empty()
    }

    /// Close all sink queues and wait up to `timeout` for worker threads to drain pending
    /// OTLP batches and alerts. If the deadline expires, signals cancellation so retries and
    /// command children terminate promptly and accounts all undelivered jobs (#29).
    #[must_use]
    pub fn shutdown(&self, timeout: Duration) -> RemoteShutdownReport {
        let mut handles = Vec::new();
        for r in &self.otlp_logs {
            let _ = r.tx.lock().map(|mut g| g.take());
            if let Ok(mut g) = r.thread.lock()
                && let Some(h) = g.take()
            {
                handles.push(h);
            }
        }
        for r in &self.otlp_metrics {
            let _ = r.tx.lock().map(|mut g| g.take());
            if let Ok(mut g) = r.thread.lock()
                && let Some(h) = g.take()
            {
                handles.push(h);
            }
        }
        for r in &self.webhooks {
            let _ = r.tx.lock().map(|mut g| g.take());
            if let Ok(mut g) = r.thread.lock()
                && let Some(h) = g.take()
            {
                handles.push(h);
            }
        }
        for r in &self.commands {
            let _ = r.tx.lock().map(|mut g| g.take());
            if let Ok(mut g) = r.thread.lock()
                && let Some(h) = g.take()
            {
                handles.push(h);
            }
        }

        let deadline = Instant::now() + timeout;
        let mut remaining = Vec::new();
        let mut failed_workers = 0_usize;
        for h in handles {
            while !h.is_finished() && Instant::now() < deadline {
                std::thread::sleep(Duration::from_millis(20));
            }
            if h.is_finished() {
                if h.join().is_err() {
                    failed_workers += 1;
                }
            } else {
                remaining.push(h);
            }
        }

        let mut unjoined = 0_usize;
        if !remaining.is_empty() {
            self.cancel.store(true, Ordering::Release);
            let cancel_deadline = Instant::now() + Duration::from_secs(2);
            for h in remaining {
                while !h.is_finished() && Instant::now() < cancel_deadline {
                    std::thread::sleep(Duration::from_millis(20));
                }
                if h.is_finished() {
                    if h.join().is_err() {
                        failed_workers += 1;
                    }
                } else {
                    unjoined += 1;
                }
            }
        }

        // Consistent single-lock snapshot of abandoned + still-unsettled jobs (#19).
        let abandoned = {
            let s = self
                .settlement
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            s.abandoned.saturating_add(s.unsettled)
        };
        RemoteShutdownReport {
            drained_cleanly: abandoned == 0 && unjoined == 0 && failed_workers == 0,
            abandoned_jobs: abandoned,
        }
    }
}

impl IngestObserver for RemotePipeline {
    fn on_transition(
        &self,
        rule: &vela_compute::RuleV1,
        event: &vela_compute::Transition,
        root: &Path,
    ) {
        let service: Arc<str> = rule.service.as_deref().unwrap_or("all").into();
        let dir = root.join(match rule.input {
            vela_compute::Signal::Log => "logs",
            vela_compute::Signal::Span => "traces",
            vela_compute::Signal::Metric => "metrics",
        });
        let stream_dir = Arc::new(rule.service.as_ref().map_or_else(
            || dir.clone(),
            |name| {
                let slug = crate::sanitize_service_slug(name);
                if rule.input == vela_compute::Signal::Metric {
                    dir.join(format!("otlp-{slug}"))
                } else {
                    dir.join(slug)
                }
            },
        ));
        let record = Arc::new(LogRecord {
            received_unix_nano: event.evaluation_time.saturating_mul(1_000_000),
            event_name: Some(rule.id.clone()),
            body: Some(
                format!(
                    "rule {} {}",
                    rule.id,
                    if event.firing { "firing" } else { "resolved" }
                )
                .into(),
            ),
            ..LogRecord::default()
        });
        for route in self.webhooks.iter().chain(&self.commands) {
            if rule.severity >= route.min_severity && rule.actions.contains(&route.metrics.name) {
                enqueue_bounded(&route.tx, &route.metrics, 2048, |permit| RawAlertJob {
                    service: service.clone(),
                    stream_dir: stream_dir.clone(),
                    record: record.clone(),
                    severity: rule.severity,
                    permit,
                    transition: Some(event.clone()),
                });
            }
        }
    }
    fn on_log(
        &self,
        service: &str,
        stream_dir: &Path,
        def: &Arc<Definition>,
        record: &Arc<LogRecord>,
    ) {
        let Some(sev) = alert_severity_of(record) else {
            return;
        };

        let need_otlp_logs = self.otlp_logs.iter().any(|r| sev >= r.min_severity);
        if need_otlp_logs {
            let est_bytes = estimate_log_job_bytes(def, record);
            for route in &self.otlp_logs {
                if sev < route.min_severity {
                    continue;
                }
                enqueue_bounded(&route.tx, &route.metrics, est_bytes, |permit| RawLogJob {
                    def: Arc::clone(def),
                    record: Arc::clone(record),
                    permit,
                });
            }
        }

        let need_alerts = self.webhooks.iter().any(|r| sev >= r.min_severity)
            || self.commands.iter().any(|r| sev >= r.min_severity);
        if !need_alerts {
            return;
        }
        let service_arc: Arc<str> = Arc::from(service);
        let dir_arc = Arc::new(stream_dir.to_path_buf());
        let alert_bytes = estimate_record_bytes(record) + service.len() as u64 + 64;

        for route in &self.webhooks {
            if sev < route.min_severity {
                continue;
            }
            enqueue_bounded(&route.tx, &route.metrics, alert_bytes, |permit| {
                RawAlertJob {
                    transition: None,
                    service: Arc::clone(&service_arc),
                    stream_dir: Arc::clone(&dir_arc),
                    record: Arc::clone(record),
                    severity: sev,
                    permit,
                }
            });
        }

        for route in &self.commands {
            if sev < route.min_severity {
                continue;
            }
            enqueue_bounded(&route.tx, &route.metrics, alert_bytes, |permit| {
                RawAlertJob {
                    transition: None,
                    service: Arc::clone(&service_arc),
                    stream_dir: Arc::clone(&dir_arc),
                    record: Arc::clone(record),
                    severity: sev,
                    permit,
                }
            });
        }
    }

    fn on_metric(&self, point: &Arc<OtlpMetricPoint>) {
        let est_bytes = estimate_metric_point_bytes(point) as u64;
        for route in &self.otlp_metrics {
            if !route.allow_metrics.contains(point.name.as_ref()) {
                continue;
            }
            enqueue_bounded(&route.tx, &route.metrics, est_bytes, |permit| MetricJob {
                point: Arc::clone(point),
                permit,
            });
        }
    }

    fn queued_bytes(&self) -> u64 {
        let logs = self.otlp_logs.iter().map(|r| &r.metrics);
        let metrics = self.otlp_metrics.iter().map(|r| &r.metrics);
        let hooks = self.webhooks.iter().map(|r| &r.metrics);
        let commands = self.commands.iter().map(|r| &r.metrics);
        logs.chain(metrics)
            .chain(hooks)
            .chain(commands)
            .map(|m| m.queued_bytes.load(Ordering::Relaxed))
            .sum()
    }

    fn sink_stats(&self) -> Vec<RemoteSinkStats> {
        let mut out = Vec::new();
        for r in &self.otlp_logs {
            out.push(r.metrics.snapshot());
        }
        for r in &self.otlp_metrics {
            out.push(r.metrics.snapshot());
        }
        for r in &self.webhooks {
            out.push(r.metrics.snapshot());
        }
        for r in &self.commands {
            out.push(r.metrics.snapshot());
        }
        out
    }
}

fn estimate_record_bytes(rec: &LogRecord) -> u64 {
    let body = rec.body.as_ref().map_or(0, |v| v.to_string().len() as u64);
    let attrs: u64 = rec
        .attributes
        .iter()
        .map(|(k, v)| k.len() as u64 + v.to_string().len() as u64 + 16)
        .sum();
    let owned_strings = rec.severity_text.as_deref().map_or(0, str::len) as u64
        + rec.event_name.as_deref().map_or(0, str::len) as u64
        + rec.trace_id.as_deref().map_or(0, str::len) as u64
        + rec.span_id.as_deref().map_or(0, str::len) as u64;
    128_u64
        .saturating_add(body)
        .saturating_add(attrs)
        .saturating_add(owned_strings)
}

fn estimate_value_bytes(v: &serde_json::Value) -> u64 {
    match v {
        serde_json::Value::Null | serde_json::Value::Bool(_) | serde_json::Value::Number(_) => 16,
        serde_json::Value::String(s) => 24_u64.saturating_add(s.len() as u64),
        serde_json::Value::Array(arr) => 24_u64.saturating_add(
            arr.iter()
                .map(estimate_value_bytes)
                .fold(0_u64, u64::saturating_add),
        ),
        serde_json::Value::Object(map) => 48_u64.saturating_add(
            map.iter()
                .map(|(k, val)| {
                    (k.len() as u64)
                        .saturating_add(estimate_value_bytes(val))
                        .saturating_add(16)
                })
                .fold(0_u64, u64::saturating_add),
        ),
    }
}

fn estimate_definition_bytes(def: &Definition) -> u64 {
    let res = def.resource.as_ref().map_or(0_u64, |m| {
        m.iter()
            .map(|(k, v)| {
                (k.len() as u64)
                    .saturating_add(estimate_value_bytes(v))
                    .saturating_add(8)
            })
            .sum()
    });
    let scope = def.scope.as_ref().map_or(0_u64, |m| {
        m.iter()
            .map(|(k, v)| {
                (k.len() as u64)
                    .saturating_add(estimate_value_bytes(v))
                    .saturating_add(8)
            })
            .sum()
    });
    64_u64
        .saturating_add(res)
        .saturating_add(scope)
        .saturating_add(def.resource_schema_url.len() as u64)
        .saturating_add(def.scope_schema_url.len() as u64)
}

/// Charge retained arcs without serializing records on the ingest thread.
pub(crate) fn compute_bytes(def: &Definition, record: &LogRecord) -> u64 {
    let attributes = record
        .attributes
        .iter()
        .map(|(k, v)| 64 + k.len() as u64 + estimate_value_bytes(v))
        .sum::<u64>();
    let strings = [
        &record.severity_text,
        &record.event_name,
        &record.trace_id,
        &record.span_id,
        &record.vela_service_id,
    ]
    .into_iter()
    .flatten()
    .map(|s| s.capacity() as u64)
    .sum::<u64>();
    512 + strings
        + 4 * (estimate_definition_bytes(def)
            + attributes
            + record.body.as_ref().map_or(0, estimate_value_bytes))
}
fn estimate_log_job_bytes(def: &Definition, rec: &LogRecord) -> u64 {
    estimate_definition_bytes(def).saturating_add(estimate_record_bytes(rec))
}

fn enqueue_bounded<T: HasPermit>(
    tx_slot: &Mutex<Option<SyncSender<T>>>,
    metrics: &Arc<SinkMetrics>,
    est_bytes: u64,
    build_job: impl FnOnce(QueueBytePermit) -> T,
) {
    // Acquire `tx_slot` BEFORE incrementing `settlement.unsettled` so `shutdown`
    // (which closes `tx_slot` before reading `settlement`) can never observe a
    // pre-admission or rejected job as abandoned (#24).
    let guard = tx_slot
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let Some(tx) = guard.as_ref() else {
        metrics.dropped.fetch_add(1, Ordering::Relaxed);
        return;
    };
    let prev = metrics.queued_bytes.fetch_add(est_bytes, Ordering::AcqRel);
    if prev.saturating_add(est_bytes) > MAX_SINK_QUEUED_BYTES {
        metrics.queued_bytes.fetch_sub(est_bytes, Ordering::AcqRel);
        metrics.dropped.fetch_add(1, Ordering::Relaxed);
        return;
    }
    {
        let mut s = metrics
            .settlement
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        s.unsettled = s.unsettled.saturating_add(1);
    }
    let permit = QueueBytePermit {
        bytes: est_bytes,
        metrics: Arc::clone(metrics),
        settled: false,
    };
    metrics.backlog.fetch_add(1, Ordering::Relaxed);
    match tx.try_send(build_job(permit)) {
        Ok(()) => {}
        Err(TrySendError::Full(job) | TrySendError::Disconnected(job)) => {
            job.settle_not_admitted();
            metrics.backlog.fetch_sub(1, Ordering::Relaxed);
            metrics.dropped.fetch_add(1, Ordering::Relaxed);
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn spawn_otlp_log_route(
    sink: Arc<dyn RemoteSink>,
    min_severity: AlertSeverity,
    gzip: bool,
    flush_interval: Duration,
    max_bytes_per_hour: u64,
    allow_attributes: HashSet<String>,
    queue_capacity: usize,
    cancel: Arc<AtomicBool>,
    settlement: Arc<Mutex<SettlementTracker>>,
) -> Result<OtlpLogRoute, String> {
    let metrics = Arc::new(SinkMetrics::new(
        sink.name().to_owned(),
        sink.kind(),
        settlement,
    ));
    let (tx, rx) = mpsc::sync_channel::<RawLogJob>(queue_capacity.max(1));
    let worker_metrics = Arc::clone(&metrics);
    let thread = std::thread::Builder::new()
        .name(format!("vela-otlp-log-{}", sink.name()))
        .spawn(move || {
            let mut budget = HourByteBudget::new(max_bytes_per_hour);
            let mut batch: Vec<(Arc<Definition>, LogRecord)> = Vec::new();
            let mut permits: Vec<QueueBytePermit> = Vec::new();
            let mut deadline: Option<Instant> = None;

            loop {
                if cancel.load(Ordering::Acquire) {
                    if !batch.is_empty() {
                        worker_metrics
                            .dropped
                            .fetch_add(batch.len() as u64, Ordering::Relaxed);
                    }
                    batch.clear();
                    QueueBytePermit::settle_batch(&mut permits, true);
                    let _ = drain_abandoned(&rx, &worker_metrics);
                    break;
                }
                let recv_res = if let Some(dl) = deadline {
                    let wait = dl
                        .saturating_duration_since(Instant::now())
                        .min(Duration::from_millis(100));
                    rx.recv_timeout(wait)
                } else {
                    rx.recv_timeout(Duration::from_millis(100))
                };

                match recv_res {
                    Ok(job) => {
                        worker_metrics.backlog.fetch_sub(1, Ordering::Relaxed);
                        let (def, rec) = sanitize_otlp_log(
                            (*job.def).clone(),
                            (*job.record).clone(),
                            &allow_attributes,
                        );
                        if batch.is_empty() {
                            deadline = Some(Instant::now() + flush_interval);
                        }
                        batch.push((Arc::new(def), rec));
                        permits.push(job.permit);
                        if batch.len() >= MAX_OTLP_BATCH_ITEMS {
                            flush_otlp_logs_batch(
                                sink.as_ref(),
                                &mut batch,
                                &mut permits,
                                gzip,
                                &mut budget,
                                &worker_metrics,
                                &cancel,
                            );
                            deadline = None;
                        }
                    }
                    Err(RecvTimeoutError::Timeout) => {
                        if let Some(dl) = deadline
                            && Instant::now() >= dl
                        {
                            if !batch.is_empty() {
                                flush_otlp_logs_batch(
                                    sink.as_ref(),
                                    &mut batch,
                                    &mut permits,
                                    gzip,
                                    &mut budget,
                                    &worker_metrics,
                                    &cancel,
                                );
                            }
                            deadline = None;
                        }
                    }
                    Err(RecvTimeoutError::Disconnected) => {
                        if !batch.is_empty() {
                            flush_otlp_logs_batch(
                                sink.as_ref(),
                                &mut batch,
                                &mut permits,
                                gzip,
                                &mut budget,
                                &worker_metrics,
                                &cancel,
                            );
                        }
                        break;
                    }
                }
            }
        })
        .map_err(|e| format!("spawn otlp log worker: {e}"))?;

    Ok(OtlpLogRoute {
        min_severity,
        tx: Mutex::new(Some(tx)),
        metrics,
        thread: Mutex::new(Some(thread)),
    })
}

#[allow(clippy::too_many_arguments)]
fn flush_otlp_logs_batch(
    sink: &dyn RemoteSink,
    batch: &mut Vec<(Arc<Definition>, LogRecord)>,
    permits: &mut Vec<QueueBytePermit>,
    gzip: bool,
    budget: &mut HourByteBudget,
    metrics: &SinkMetrics,
    cancel: &AtomicBool,
) {
    let raw = encode_logs_protobuf(batch);
    let body = if gzip { gzip_bytes(&raw) } else { raw };
    let payload = OutboundPayload::OtlpBytes {
        signal: OtlpSignalKind::Logs,
        content_type: "application/x-protobuf",
        gzip,
        body,
    };
    let was_abandoned = deliver_otlp_with_budget(sink, &payload, budget, metrics, cancel);
    batch.clear();
    QueueBytePermit::settle_batch(permits, was_abandoned);
}

#[allow(clippy::too_many_arguments)]
fn spawn_otlp_metric_route(
    sink: Arc<dyn RemoteSink>,
    allow_metrics: HashSet<String>,
    gzip: bool,
    flush_interval: Duration,
    max_bytes_per_hour: u64,
    allow_attributes: HashSet<String>,
    queue_capacity: usize,
    cancel: Arc<AtomicBool>,
    settlement: Arc<Mutex<SettlementTracker>>,
) -> Result<OtlpMetricRoute, String> {
    let metrics = Arc::new(SinkMetrics::new(
        sink.name().to_owned(),
        sink.kind(),
        settlement,
    ));
    let (tx, rx) = mpsc::sync_channel::<MetricJob>(queue_capacity.max(1));
    let worker_metrics = Arc::clone(&metrics);
    let thread = std::thread::Builder::new()
        .name(format!("vela-otlp-met-{}", sink.name()))
        .spawn(move || {
            let mut budget = HourByteBudget::new(max_bytes_per_hour);
            let mut batch: Vec<OtlpMetricPoint> = Vec::new();
            let mut permits: Vec<QueueBytePermit> = Vec::new();
            let mut deadline: Option<Instant> = None;

            loop {
                if cancel.load(Ordering::Acquire) {
                    if !batch.is_empty() {
                        worker_metrics
                            .dropped
                            .fetch_add(batch.len() as u64, Ordering::Relaxed);
                    }
                    batch.clear();
                    QueueBytePermit::settle_batch(&mut permits, true);
                    let _ = drain_abandoned(&rx, &worker_metrics);
                    break;
                }
                let recv_res = if let Some(dl) = deadline {
                    let wait = dl
                        .saturating_duration_since(Instant::now())
                        .min(Duration::from_millis(100));
                    rx.recv_timeout(wait)
                } else {
                    rx.recv_timeout(Duration::from_millis(100))
                };

                match recv_res {
                    Ok(job) => {
                        worker_metrics.backlog.fetch_sub(1, Ordering::Relaxed);
                        let sanitized =
                            sanitize_otlp_metric((*job.point).clone(), &allow_attributes);
                        if batch.is_empty() {
                            deadline = Some(Instant::now() + flush_interval);
                        }
                        batch.push(sanitized);
                        permits.push(job.permit);
                        if batch.len() >= MAX_OTLP_BATCH_ITEMS {
                            flush_otlp_metrics_batch(
                                sink.as_ref(),
                                &mut batch,
                                &mut permits,
                                gzip,
                                &mut budget,
                                &worker_metrics,
                                &cancel,
                            );
                            deadline = None;
                        }
                    }
                    Err(RecvTimeoutError::Timeout) => {
                        if let Some(dl) = deadline
                            && Instant::now() >= dl
                        {
                            if !batch.is_empty() {
                                flush_otlp_metrics_batch(
                                    sink.as_ref(),
                                    &mut batch,
                                    &mut permits,
                                    gzip,
                                    &mut budget,
                                    &worker_metrics,
                                    &cancel,
                                );
                            }
                            deadline = None;
                        }
                    }
                    Err(RecvTimeoutError::Disconnected) => {
                        if !batch.is_empty() {
                            flush_otlp_metrics_batch(
                                sink.as_ref(),
                                &mut batch,
                                &mut permits,
                                gzip,
                                &mut budget,
                                &worker_metrics,
                                &cancel,
                            );
                        }
                        break;
                    }
                }
            }
        })
        .map_err(|e| format!("spawn otlp metrics worker: {e}"))?;

    Ok(OtlpMetricRoute {
        allow_metrics,
        tx: Mutex::new(Some(tx)),
        metrics,
        thread: Mutex::new(Some(thread)),
    })
}

#[allow(clippy::too_many_arguments)]
fn flush_otlp_metrics_batch(
    sink: &dyn RemoteSink,
    batch: &mut Vec<OtlpMetricPoint>,
    permits: &mut Vec<QueueBytePermit>,
    gzip: bool,
    budget: &mut HourByteBudget,
    metrics: &SinkMetrics,
    cancel: &AtomicBool,
) {
    let raw = encode_metrics_protobuf(batch);
    let body = if gzip { gzip_bytes(&raw) } else { raw };
    let payload = OutboundPayload::OtlpBytes {
        signal: OtlpSignalKind::Metrics,
        content_type: "application/x-protobuf",
        gzip,
        body,
    };
    let was_abandoned = deliver_otlp_with_budget(sink, &payload, budget, metrics, cancel);
    batch.clear();
    QueueBytePermit::settle_batch(permits, was_abandoned);
}

fn drain_abandoned<T>(rx: &mpsc::Receiver<T>, metrics: &SinkMetrics) -> u64 {
    let mut n = 0_u64;
    while let Ok(job) = rx.try_recv() {
        drop(job);
        metrics.backlog.fetch_sub(1, Ordering::Relaxed);
        metrics.dropped.fetch_add(1, Ordering::Relaxed);
        n += 1;
    }
    n
}

fn sleep_cancellable(ms: u64, cancel: &AtomicBool) -> bool {
    let deadline = Instant::now() + Duration::from_millis(ms);
    while Instant::now() < deadline {
        if cancel.load(Ordering::Acquire) {
            return false;
        }
        let step = deadline
            .saturating_duration_since(Instant::now())
            .min(Duration::from_millis(50));
        std::thread::sleep(step);
    }
    !cancel.load(Ordering::Acquire)
}

/// Deliver an OTLP batch with bounded retry/budget. Returns `true` if cancelled/abandoned (#19).
fn deliver_otlp_with_budget(
    sink: &dyn RemoteSink,
    payload: &OutboundPayload,
    budget: &mut HourByteBudget,
    metrics: &SinkMetrics,
    cancel: &AtomicBool,
) -> bool {
    const MAX_ATTEMPTS: usize = 3;
    let payload_bytes = match payload {
        OutboundPayload::OtlpBytes { body, .. }
        | OutboundPayload::Webhook { body, .. }
        | OutboundPayload::CommandJson { body } => body.len() as u64,
    };

    for attempt in 0..MAX_ATTEMPTS {
        if cancel.load(Ordering::Acquire) {
            metrics.dropped.fetch_add(1, Ordering::Relaxed);
            return true;
        }
        if !budget.allow_and_debit(now_epoch_ms(), payload_bytes) {
            metrics.dropped.fetch_add(1, Ordering::Relaxed);
            metrics.set_error("hourly byte budget exhausted".into());
            return false;
        }
        match sink.send_with_cancel(payload, cancel) {
            DeliveryOutcome::Delivered => {
                metrics.sent.fetch_add(1, Ordering::Relaxed);
                metrics
                    .last_success_unix_ms
                    .store(now_epoch_ms(), Ordering::Relaxed);
                *metrics
                    .last_error
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner) = None;
                return false;
            }
            DeliveryOutcome::Partial { rejected, reason } => {
                metrics.sent.fetch_add(1, Ordering::Relaxed);
                metrics.rejected.fetch_add(rejected, Ordering::Relaxed);
                metrics
                    .last_success_unix_ms
                    .store(now_epoch_ms(), Ordering::Relaxed);
                metrics.set_error(reason);
                return false;
            }
            DeliveryOutcome::Indeterminate { reason } => {
                metrics.set_error(reason);
                return false;
            }
            DeliveryOutcome::Permanent { reason } => {
                metrics.dropped.fetch_add(1, Ordering::Relaxed);
                metrics.set_error(reason);
                return cancel.load(Ordering::Acquire);
            }
            DeliveryOutcome::Retryable {
                reason,
                retry_after_ms,
            } => {
                metrics.set_error(reason);
                if attempt + 1 >= MAX_ATTEMPTS {
                    metrics.dropped.fetch_add(1, Ordering::Relaxed);
                    return false;
                }
                let Some(sleep_ms) = compute_retry_sleep_ms(attempt, retry_after_ms) else {
                    metrics.dropped.fetch_add(1, Ordering::Relaxed);
                    metrics.set_error("Retry-After exceeded allowed retry budget".into());
                    return false;
                };
                metrics.retried.fetch_add(1, Ordering::Relaxed);
                if !sleep_cancellable(sleep_ms, cancel) {
                    metrics.dropped.fetch_add(1, Ordering::Relaxed);
                    return true;
                }
            }
        }
    }
    false
}

fn spawn_webhook_route(
    machine: &str,
    wc: &WebhookRemoteConfig,
    signing_secret: String,
    cancel: Arc<AtomicBool>,
    settlement: Arc<Mutex<SettlementTracker>>,
) -> Result<AlertRoute, String> {
    let cooldown_ms = parse_duration_ms(&wc.cooldown)?;
    let sink: Arc<dyn RemoteSink> = Arc::new(WebhookHttpSink::new(wc.name.clone(), wc.url.clone()));
    let metrics = Arc::new(SinkMetrics::new(
        sink.name().to_owned(),
        sink.kind(),
        settlement,
    ));
    let (tx, rx) = mpsc::sync_channel::<RawAlertJob>(wc.queue_capacity.max(1));
    let worker_metrics = Arc::clone(&metrics);
    let machine = machine.to_owned();
    let episode_key_attr = wc.episode_key_attr.clone();
    let allow_attributes: HashSet<String> = wc.allow_attributes.iter().cloned().collect();
    let max_payload_bytes = wc.max_payload_bytes.min(MAX_WEBHOOK_PAYLOAD_BYTES);
    let max_events_per_hour = u64::from(wc.max_events_per_hour);

    let thread = std::thread::Builder::new()
        .name(format!("vela-webhook-{}", sink.name()))
        .spawn(move || {
            let mut budget = EpisodeBudget::new(cooldown_ms, 3_600_000, max_events_per_hour);
            loop {
                if cancel.load(Ordering::Acquire) {
                    let _ = drain_abandoned(&rx, &worker_metrics);
                    break;
                }
                let job = match rx.recv_timeout(Duration::from_millis(100)) {
                    Ok(j) => j,
                    Err(RecvTimeoutError::Timeout) => continue,
                    Err(RecvTimeoutError::Disconnected) => break,
                };
                worker_metrics.backlog.fetch_sub(1, Ordering::Relaxed);
                let permit = job.permit;
                let delivery_id = match new_delivery_id() {
                    Ok(id) => id,
                    Err(err) => {
                        worker_metrics.dropped.fetch_add(1, Ordering::Relaxed);
                        worker_metrics.set_error(format!("OS randomness failure: {err}"));
                        permit.settle(false);
                        continue;
                    }
                };
                let event = match build_webhook_event(
                    delivery_id,
                    &machine,
                    &job.service,
                    &job.stream_dir,
                    &episode_key_attr,
                    &allow_attributes,
                    &job.record,
                    job.severity,
                    max_payload_bytes,
                )
                .and_then(|ev| apply_transition(ev, job.transition.as_ref(), max_payload_bytes))
                {
                    Ok(ev) => ev,
                    Err(err) => {
                        worker_metrics.dropped.fetch_add(1, Ordering::Relaxed);
                        worker_metrics.set_error(format!("webhook payload rejected: {err}"));
                        permit.settle(false);
                        continue;
                    }
                };

                if budget.check(&event.episode_key, now_epoch_ms()) != BudgetDecision::Allow {
                    worker_metrics.dropped.fetch_add(1, Ordering::Relaxed);
                    permit.settle(false);
                    continue;
                }

                let Ok(body) = serde_json::to_vec(&event) else {
                    worker_metrics.dropped.fetch_add(1, Ordering::Relaxed);
                    permit.settle(false);
                    continue;
                };

                let (delivered, was_abandoned) =
                    deliver_alert_with_backoff(&worker_metrics, &cancel, || {
                        let ts = (now_epoch_ms() / 1000).to_string();
                        let sig = sign_webhook(signing_secret.as_bytes(), &ts, &body);
                        let payload = OutboundPayload::Webhook {
                            delivery_id: event.event_id.clone(),
                            timestamp: ts,
                            signature: sig,
                            body: body.clone(),
                        };
                        sink.send_with_cancel(&payload, &cancel)
                    });
                if delivered {
                    budget.record(&event.episode_key, now_epoch_ms());
                }
                permit.settle(was_abandoned);
            }
        })
        .map_err(|e| format!("spawn webhook worker: {e}"))?;

    Ok(AlertRoute {
        min_severity: wc.min_severity,
        tx: Mutex::new(Some(tx)),
        metrics,
        thread: Mutex::new(Some(thread)),
    })
}

fn spawn_command_route(
    machine: &str,
    cc: &CommandRemoteConfig,
    cancel: Arc<AtomicBool>,
    settlement: Arc<Mutex<SettlementTracker>>,
) -> Result<AlertRoute, String> {
    let timeout = Duration::from_millis(parse_duration_ms(&cc.timeout)?);
    let sink: Arc<dyn RemoteSink> =
        Arc::new(CommandSink::new(cc.name.clone(), cc.argv.clone(), timeout));
    let metrics = Arc::new(SinkMetrics::new(
        sink.name().to_owned(),
        sink.kind(),
        settlement,
    ));
    let (tx, rx) = mpsc::sync_channel::<RawAlertJob>(cc.queue_capacity.max(1));
    let worker_metrics = Arc::clone(&metrics);
    let machine = machine.to_owned();
    let allow_attributes: HashSet<String> = cc.allow_attributes.iter().cloned().collect();

    let thread = std::thread::Builder::new()
        .name(format!("vela-cmd-{}", sink.name()))
        .spawn(move || {
            let mut budget = EpisodeBudget::new(300_000, 3_600_000, 30);
            loop {
                if cancel.load(Ordering::Acquire) {
                    let _ = drain_abandoned(&rx, &worker_metrics);
                    break;
                }
                let job = match rx.recv_timeout(Duration::from_millis(100)) {
                    Ok(j) => j,
                    Err(RecvTimeoutError::Timeout) => continue,
                    Err(RecvTimeoutError::Disconnected) => break,
                };
                worker_metrics.backlog.fetch_sub(1, Ordering::Relaxed);
                let permit = job.permit;
                let delivery_id = match new_delivery_id() {
                    Ok(id) => id,
                    Err(err) => {
                        worker_metrics.dropped.fetch_add(1, Ordering::Relaxed);
                        worker_metrics.set_error(format!("OS randomness failure: {err}"));
                        permit.settle(false);
                        continue;
                    }
                };
                let event = match build_webhook_event(
                    delivery_id,
                    &machine,
                    &job.service,
                    &job.stream_dir,
                    "vela.episode_key",
                    &allow_attributes,
                    &job.record,
                    job.severity,
                    MAX_WEBHOOK_PAYLOAD_BYTES,
                )
                .and_then(|ev| {
                    apply_transition(ev, job.transition.as_ref(), MAX_WEBHOOK_PAYLOAD_BYTES)
                }) {
                    Ok(ev) => ev,
                    Err(err) => {
                        worker_metrics.dropped.fetch_add(1, Ordering::Relaxed);
                        worker_metrics.set_error(format!("command payload rejected: {err}"));
                        permit.settle(false);
                        continue;
                    }
                };
                if budget.check(&event.episode_key, now_epoch_ms()) != BudgetDecision::Allow {
                    worker_metrics.dropped.fetch_add(1, Ordering::Relaxed);
                    permit.settle(false);
                    continue;
                }
                let Ok(body) = serde_json::to_vec(&event) else {
                    worker_metrics.dropped.fetch_add(1, Ordering::Relaxed);
                    permit.settle(false);
                    continue;
                };
                let payload = OutboundPayload::CommandJson { body };
                let (delivered, was_abandoned) =
                    deliver_alert_with_backoff(&worker_metrics, &cancel, || {
                        sink.send_with_cancel(&payload, &cancel)
                    });
                if delivered {
                    budget.record(&event.episode_key, now_epoch_ms());
                }
                permit.settle(was_abandoned);
            }
        })
        .map_err(|e| format!("spawn command worker: {e}"))?;

    Ok(AlertRoute {
        min_severity: cc.min_severity,
        tx: Mutex::new(Some(tx)),
        metrics,
        thread: Mutex::new(Some(thread)),
    })
}

fn compute_retry_sleep_ms(attempt: usize, retry_after_ms: Option<u64>) -> Option<u64> {
    let base = (500_u64 << attempt).min(5_000);
    match retry_after_ms {
        Some(requested) if requested > MAX_RETRY_WAIT_MS => None,
        Some(requested) => Some(requested.max(base)),
        None => Some(base),
    }
}

fn deliver_alert_with_backoff(
    metrics: &SinkMetrics,
    cancel: &AtomicBool,
    mut attempt_fn: impl FnMut() -> DeliveryOutcome,
) -> (bool, bool) {
    const MAX_ATTEMPTS: usize = 3;
    for attempt in 0..MAX_ATTEMPTS {
        if cancel.load(Ordering::Acquire) {
            metrics.dropped.fetch_add(1, Ordering::Relaxed);
            return (false, true);
        }
        match attempt_fn() {
            DeliveryOutcome::Delivered => {
                metrics.sent.fetch_add(1, Ordering::Relaxed);
                metrics
                    .last_success_unix_ms
                    .store(now_epoch_ms(), Ordering::Relaxed);
                *metrics
                    .last_error
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner) = None;
                return (true, false);
            }
            DeliveryOutcome::Partial { rejected, reason } => {
                metrics.sent.fetch_add(1, Ordering::Relaxed);
                metrics.rejected.fetch_add(rejected, Ordering::Relaxed);
                metrics.set_error(reason);
                return (true, false);
            }
            DeliveryOutcome::Indeterminate { reason } => {
                metrics.set_error(reason);
                return (false, false);
            }
            DeliveryOutcome::Permanent { reason } => {
                metrics.dropped.fetch_add(1, Ordering::Relaxed);
                metrics.set_error(reason);
                return (false, cancel.load(Ordering::Acquire));
            }
            DeliveryOutcome::Retryable {
                reason,
                retry_after_ms,
            } => {
                metrics.set_error(reason);
                if attempt + 1 >= MAX_ATTEMPTS {
                    metrics.dropped.fetch_add(1, Ordering::Relaxed);
                    return (false, false);
                }
                let Some(sleep_ms) = compute_retry_sleep_ms(attempt, retry_after_ms) else {
                    metrics.dropped.fetch_add(1, Ordering::Relaxed);
                    metrics.set_error("Retry-After exceeded allowed retry budget".into());
                    return (false, false);
                };
                metrics.retried.fetch_add(1, Ordering::Relaxed);
                if !sleep_cancellable(sleep_ms, cancel) {
                    metrics.dropped.fetch_add(1, Ordering::Relaxed);
                    return (false, true);
                }
            }
        }
    }
    (false, false)
}

fn alert_severity_of(rec: &LogRecord) -> Option<AlertSeverity> {
    if let Some(num) = rec.severity_number
        && num > 0
    {
        return match num {
            21..=24 => Some(AlertSeverity::Fatal),
            17..=20 => Some(AlertSeverity::Error),
            _ => None,
        };
    }
    rec.severity_text
        .as_deref()
        .and_then(Severity::parse)
        .and_then(|sev| match sev {
            Severity::Critical => Some(AlertSeverity::Fatal),
            Severity::Error => Some(AlertSeverity::Error),
            _ => None,
        })
}

fn sanitize_otlp_log(
    mut def: Definition,
    mut rec: LogRecord,
    allow_attributes: &HashSet<String>,
) -> (Definition, LogRecord) {
    if let Some(res) = def.resource.as_mut()
        && let Some(serde_json::Value::Object(attrs)) = res.get_mut("attributes")
    {
        *attrs = filter_and_redact_map(attrs, allow_attributes, true);
    }
    if !def.resource_schema_url.is_empty() {
        def.resource_schema_url = redact_str(&def.resource_schema_url);
    }
    if let Some(scope) = def.scope.as_mut() {
        if let Some(serde_json::Value::Object(attrs)) = scope.get_mut("attributes") {
            *attrs = filter_and_redact_map(attrs, allow_attributes, false);
        }
        if let Some(serde_json::Value::String(name)) = scope.get_mut("name") {
            *name = redact_str(name);
        }
        if let Some(serde_json::Value::String(version)) = scope.get_mut("version") {
            *version = redact_str(version);
        }
    }
    if !def.scope_schema_url.is_empty() {
        def.scope_schema_url = redact_str(&def.scope_schema_url);
    }
    rec.attributes = filter_and_redact_map(&rec.attributes, allow_attributes, false);
    rec.body = rec.body.as_ref().map(|v| redact_json_value(v, None));
    rec.severity_text = rec.severity_text.as_deref().map(redact_str);
    rec.event_name = rec.event_name.as_deref().map(redact_str);
    (def, rec)
}

fn sanitize_otlp_metric(
    mut pt: OtlpMetricPoint,
    allow_attributes: &HashSet<String>,
) -> OtlpMetricPoint {
    pt.service = Arc::from(redact_str(&pt.service));
    pt.name = Arc::from(redact_str(&pt.name));
    pt.unit = Arc::from(redact_str(&pt.unit));
    pt.attributes = pt
        .attributes
        .into_iter()
        .filter(|(k, _)| allow_attributes.contains(k) && !is_sensitive_key(k))
        .map(|(k, v)| {
            let rv = redact_json_value(&v, Some(&k));
            (k, rv)
        })
        .collect();
    let id = &pt.stream_identity;
    if !id.is_empty() {
        let mut res_attrs = BTreeMap::new();
        for (k, v) in id.resource_attributes.as_ref() {
            let keep = k == "service.name" || allow_attributes.contains(k);
            if keep && !is_sensitive_key(k) {
                res_attrs.insert(k.clone(), redact_json_value(v, Some(k)));
            }
        }
        let mut scope_attrs = BTreeMap::new();
        for (k, v) in &id.scope_attributes {
            if allow_attributes.contains(k) && !is_sensitive_key(k) {
                scope_attrs.insert(k.clone(), redact_json_value(v, Some(k)));
            }
        }
        pt.stream_identity = Arc::new(MetricStreamIdentity {
            resource_attributes: Arc::new(res_attrs),
            resource_schema_url: Arc::from(redact_str(&id.resource_schema_url)),
            scope_name: redact_str(&id.scope_name),
            scope_version: redact_str(&id.scope_version),
            scope_attributes: scope_attrs,
            scope_schema_url: redact_str(&id.scope_schema_url),
        });
    }
    pt
}

fn filter_and_redact_map(
    src: &serde_json::Map<String, serde_json::Value>,
    allow_attributes: &HashSet<String>,
    keep_service_name: bool,
) -> serde_json::Map<String, serde_json::Value> {
    let mut out = serde_json::Map::new();
    for (k, v) in src {
        let keep = (keep_service_name && k == "service.name") || allow_attributes.contains(k);
        if !keep || is_sensitive_key(k) {
            continue;
        }
        out.insert(k.clone(), redact_json_value(v, Some(k)));
    }
    out
}

fn fnv1a64_hex(s: &str) -> String {
    let mut h: u64 = 0xcbf2_9ce4_8422_2325;
    for b in s.as_bytes() {
        h ^= u64::from(*b);
        h = h.wrapping_mul(0x0100_0000_01b3);
    }
    format!("{h:016x}")
}

#[allow(clippy::too_many_arguments)]
fn build_webhook_event(
    delivery_id: String,
    machine: &str,
    service: &str,
    stream_dir: &Path,
    episode_key_attr: &str,
    allow_attributes: &HashSet<String>,
    rec: &LogRecord,
    severity: AlertSeverity,
    max_bytes: usize,
) -> Result<WebhookEvent, vela_core::ValidationError> {
    let ts_ms = rec
        .time_unix_nano
        .or(rec.observed_time_unix_nano)
        .unwrap_or(rec.received_unix_nano)
        / 1_000_000;
    let occurred_at = format_rfc3339_utc(ts_ms);
    let from = format_rfc3339_utc(ts_ms.saturating_sub(300_000));
    let to = format_rfc3339_utc(ts_ms.saturating_add(60_000));

    let scrubbed_machine = redact_str(machine);
    let scrubbed_service = redact_str(service);
    let service_redacted = scrubbed_service != service;
    let evidence_service = if service_redacted {
        format!("redacted-{}", fnv1a64_hex(service))
    } else {
        scrubbed_service.clone()
    };
    let evidence_locator = redact_str(&stream_dir.display().to_string());

    let scrubbed_event_name = rec.event_name.as_deref().map(redact_str);
    let episode_key = if is_sensitive_key(episode_key_attr) {
        None
    } else {
        rec.attributes
            .get(episode_key_attr)
            .and_then(serde_json::Value::as_str)
            .filter(|s| !s.trim().is_empty())
            .map(redact_str)
    }
    .unwrap_or_else(|| {
        let tag = scrubbed_event_name.as_deref().unwrap_or(match severity {
            AlertSeverity::Fatal => "fatal",
            AlertSeverity::Error => "error",
        });
        format!("{scrubbed_machine}:{scrubbed_service}:{tag}")
    });

    let summary = rec
        .body
        .as_ref()
        .map(|v| match redact_json_value(v, None) {
            serde_json::Value::String(s) => s,
            other => other.to_string(),
        })
        .filter(|s| !s.trim().is_empty())
        .unwrap_or_else(|| format!("{scrubbed_service} emitted {severity:?} alert"));

    let mut attributes = BTreeMap::new();
    for (k, v) in &rec.attributes {
        if !allow_attributes.contains(k) || is_sensitive_key(k) {
            continue;
        }
        if let Some(scalar) = value_to_scalar(&redact_json_value(v, Some(k))) {
            attributes.insert(k.clone(), scalar);
        }
    }

    let event = WebhookEvent {
        event_id: delivery_id,
        kind: WebhookKind::Alert,
        state: AlertState::Firing,
        severity,
        occurred_at,
        machine: scrubbed_machine.clone(),
        service: scrubbed_service,
        event_name: scrubbed_event_name,
        episode_key,
        summary,
        generation: None,
        tier: None,
        routing_hints: BTreeMap::new(),
        suggested_queries: Vec::new(),
        attributes,
        evidence_ref: EvidenceRef {
            machine: scrubbed_machine,
            service: evidence_service,
            service_redacted,
            from,
            to,
            trace_id: rec.trace_id.clone(),
            hints: vec![EvidenceHint {
                kind: EvidenceHintKind::LogFs,
                locator: evidence_locator,
            }],
        },
    };
    event.sanitized(max_bytes)
}

fn value_to_scalar(v: &serde_json::Value) -> Option<ScalarAttr> {
    match v {
        serde_json::Value::Bool(b) => Some(ScalarAttr::Bool(*b)),
        serde_json::Value::Number(n) => {
            if let Some(i) = n.as_i64() {
                Some(ScalarAttr::Int(i))
            } else {
                n.as_f64().filter(|f| f.is_finite()).map(ScalarAttr::Float)
            }
        }
        serde_json::Value::String(s) => Some(ScalarAttr::String(s.clone())),
        _ => None,
    }
}

fn gzip_bytes(raw: &[u8]) -> Vec<u8> {
    let mut enc = GzEncoder::new(Vec::new(), Compression::default());
    let _ = enc.write_all(raw);
    enc.finish().unwrap_or_else(|_| raw.to_vec())
}

fn fill_os_random(buf: &mut [u8]) -> Result<(), String> {
    #[cfg(target_os = "linux")]
    {
        let mut filled = 0_usize;
        while filled < buf.len() {
            let ret = unsafe {
                libc::getrandom(buf[filled..].as_mut_ptr().cast(), buf.len() - filled, 0)
            };
            if ret < 0 {
                let err = std::io::Error::last_os_error();
                if err.kind() == std::io::ErrorKind::Interrupted {
                    continue;
                }
                return Err(format!("getrandom failed: {err}"));
            }
            if ret == 0 {
                return Err("getrandom returned 0 bytes".into());
            }
            filled += ret as usize;
        }
        Ok(())
    }
    #[cfg(any(
        target_os = "macos",
        target_os = "freebsd",
        target_os = "openbsd",
        target_os = "netbsd"
    ))]
    {
        unsafe {
            libc::arc4random_buf(buf.as_mut_ptr().cast(), buf.len());
        }
        Ok(())
    }
    #[cfg(not(any(
        target_os = "linux",
        target_os = "macos",
        target_os = "freebsd",
        target_os = "openbsd",
        target_os = "netbsd"
    )))]
    {
        std::fs::File::open("/dev/urandom")
            .and_then(|mut f| f.read_exact(buf))
            .map_err(|e| format!("OS CSPRNG unavailable: {e}"))
    }
}

/// Generate a globally unique `UUIDv4` delivery/event identifier strictly from OS CSPRNG (#39).
pub fn new_delivery_id() -> Result<String, String> {
    let mut bytes = [0u8; 16];
    fill_os_random(&mut bytes)?;
    bytes[6] = (bytes[6] & 0x0f) | 0x40;
    bytes[8] = (bytes[8] & 0x3f) | 0x80;
    Ok(format!(
        "{:02x}{:02x}{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}{:02x}{:02x}{:02x}{:02x}",
        bytes[0],
        bytes[1],
        bytes[2],
        bytes[3],
        bytes[4],
        bytes[5],
        bytes[6],
        bytes[7],
        bytes[8],
        bytes[9],
        bytes[10],
        bytes[11],
        bytes[12],
        bytes[13],
        bytes[14],
        bytes[15],
    ))
}

/// Send one synthetic signed `kind = "test"` webhook using a pre-validated `LoadedConfig`.
pub fn send_test_webhook(
    loaded: &LoadedConfig,
    sink_name: &str,
) -> Result<DeliveryOutcome, String> {
    let cfg = &loaded.config;
    let wc = cfg
        .remote
        .webhook
        .iter()
        .find(|w| w.name == sink_name)
        .ok_or_else(|| format!("unknown webhook sink `{sink_name}` in config"))?;
    let secret = loaded
        .webhook_secrets
        .get(&wc.name)
        .ok_or_else(|| format!("missing preloaded signing secret for webhook `{}`", wc.name))?;
    let now_ms = now_epoch_ms();
    let occurred_at = format_rfc3339_utc(now_ms);
    let from = format_rfc3339_utc(now_ms.saturating_sub(300_000));
    let to = format_rfc3339_utc(now_ms.saturating_add(60_000));
    let delivery_id = new_delivery_id()?;
    let event = WebhookEvent {
        event_id: delivery_id.clone(),
        kind: WebhookKind::Test,
        state: AlertState::Firing,
        severity: AlertSeverity::Error,
        occurred_at,
        machine: cfg.machine.clone(),
        service: "vela".into(),
        event_name: Some("vela.webhook.test".into()),
        episode_key: format!("{}:vela:webhook-test", cfg.machine),
        summary: format!("Synthetic Vela webhook verification for sink `{sink_name}`"),
        generation: None,
        tier: None,
        routing_hints: BTreeMap::new(),
        suggested_queries: Vec::new(),
        attributes: BTreeMap::new(),
        evidence_ref: EvidenceRef {
            machine: cfg.machine.clone(),
            service: "vela".into(),
            service_redacted: false,
            from,
            to,
            trace_id: None,
            hints: vec![EvidenceHint {
                kind: EvidenceHintKind::LogFs,
                locator: cfg.storage.data_dir.join("logs").display().to_string(),
            }],
        },
    }
    .sanitized(wc.max_payload_bytes.min(MAX_WEBHOOK_PAYLOAD_BYTES))
    .map_err(|e| format!("synthetic test webhook cannot fit configured max_payload_bytes: {e}"))?;

    let body = serde_json::to_vec(&event).map_err(|e| format!("serialize test webhook: {e}"))?;
    let ts = (now_ms / 1000).to_string();
    let sig = sign_webhook(secret.as_bytes(), &ts, &body);
    let sink = WebhookHttpSink::new(wc.name.clone(), wc.url.clone());
    let payload = OutboundPayload::Webhook {
        delivery_id,
        timestamp: ts,
        signature: sig,
        body,
    };
    Ok(sink.send(&payload))
}

/// Format an epoch millisecond timestamp as RFC 3339 UTC (`YYYY-MM-DDTHH:MM:SSZ`).
#[must_use]
pub fn format_rfc3339_utc(epoch_ms: u64) -> String {
    let secs = epoch_ms / 1000;
    let days = (secs / 86_400).cast_signed();
    let rem = secs % 86_400;
    let hour = rem / 3600;
    let minute = (rem % 3600) / 60;
    let second = rem % 60;
    let (year, month, day) = civil_from_days(days);
    format!("{year:04}-{month:02}-{day:02}T{hour:02}:{minute:02}:{second:02}Z")
}

const fn civil_from_days(days_since_epoch: i64) -> (i64, u32, u32) {
    let z = days_since_epoch + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = (z - era * 146_097) as u64;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let y = yoe.cast_signed() + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = if m <= 2 { y + 1 } else { y };
    (year, m as u32, d as u32)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::{RemoteConfig, ServerConfig, StorageConfig};
    use crate::webhook::verify_and_parse_webhook;
    use std::io::Read;
    use std::net::TcpListener;

    #[test]
    fn diagnostic_redactor_scrubs_spaced_keys_and_suppresses_truncated_json() {
        let spaced = r#"err: "authorization" : "Bearer supersecret123" api_key = "sk-live-abc""#;
        let out = redact_diagnostic_text(spaced, false);
        assert!(!out.contains("supersecret123"), "{out}");
        assert!(!out.contains("sk-live-abc"), "{out}");

        let trunc = r#"{"error":"failed","token":"secret-xyz-999"#;
        let out2 = redact_diagnostic_text(trunc, true);
        assert!(!out2.contains("secret-xyz-999"), "{out2}");
        assert!(out2.contains("redacted"), "{out2}");
    }

    #[test]
    fn retry_after_parses_all_rfc7231_dates_and_obeys_backoff_floor() {
        let now_ms = 784_111_770_000_u64; // 1994-11-06T08:49:30Z
        // IMF-fixdate (+7s)
        assert_eq!(
            parse_retry_after_ms("Sun, 06 Nov 1994 08:49:37 GMT", now_ms),
            Some(7_000)
        );
        // RFC 850 (+7s)
        assert_eq!(
            parse_retry_after_ms("Sunday, 06-Nov-94 08:49:37 GMT", now_ms),
            Some(7_000)
        );
        // ANSI C asctime() (+7s)
        assert_eq!(
            parse_retry_after_ms("Sun Nov  6 08:49:37 1994", now_ms),
            Some(7_000)
        );
        // Zero Retry-After still obeys regular exponential backoff floor (500ms at attempt 0)
        assert_eq!(compute_retry_sleep_ms(0, Some(0)), Some(500));
        assert_eq!(compute_retry_sleep_ms(1, Some(200)), Some(1_000));
        assert_eq!(compute_retry_sleep_ms(0, Some(7_000)), Some(7_000));
        assert_eq!(compute_retry_sleep_ms(0, Some(60_000)), None);
    }

    #[test]
    fn alert_metadata_redacts_credential_in_service_and_uses_opaque_evidence_id() {
        let rec = LogRecord {
            redaction: None,
            time_unix_nano: Some(1_796_000_000_000_000_000),
            observed_time_unix_nano: None,
            received_unix_nano: 1_796_000_000_000_000_000,
            res: None,
            vela_service_id: None,
            severity_number: Some(21),
            severity_text: Some("FATAL".into()),
            body: Some(serde_json::json!("boom")),
            attributes: serde_json::Map::new(),
            dropped_attributes_count: 0,
            flags: 0,
            trace_id: None,
            span_id: None,
            event_name: None,
        };
        let raw_service = "svc Bearer tok1234567890";
        let slug = crate::store_manager::sanitize_service_slug(raw_service);
        let stream_dir = PathBuf::from("/tmp/logs").join(&slug);
        let ev = build_webhook_event(
            "01950000-0000-7000-8000-000000000001".into(),
            "host-a",
            raw_service,
            &stream_dir,
            "vela.episode_key",
            &HashSet::new(),
            &rec,
            AlertSeverity::Fatal,
            MAX_WEBHOOK_PAYLOAD_BYTES,
        )
        .expect("event");
        let json = serde_json::to_string(&ev).expect("serialize");
        assert!(
            !json.contains("tok1234567890"),
            "credential leaked in event: {json}"
        );
        assert!(ev.evidence_ref.service.starts_with("redacted-"));
        assert!(
            ev.evidence_ref.hints[0].locator.contains("_enc-redacted-"),
            "{:?}",
            ev.evidence_ref.hints
        );
        let argv = ev.evidence_ref.to_query_argv();
        assert!(!argv.iter().any(|a| a == "--service"), "argv={argv:?}");
        assert!(
            argv.iter().any(|a| a == &ev.evidence_ref.hints[0].locator),
            "argv={argv:?}"
        );
    }

    #[test]
    fn partial_success_preserves_zero_rejected_warning_and_rejects_corrupt_body() {
        let warn_json =
            br#"{"partialSuccess":{"rejectedLogRecords":0,"errorMessage":"slow downstream"}}"#;
        let parsed =
            parse_otlp_partial_success(warn_json, true, OtlpSignalKind::Logs).expect("valid");
        assert_eq!(parsed, Some((0, "slow downstream".to_owned())));
        assert!(parse_otlp_partial_success(b"{not-json", true, OtlpSignalKind::Logs).is_err());
    }

    #[test]
    fn formats_rfc3339_utc_and_parses_retry_after() {
        assert_eq!(format_rfc3339_utc(0), "1970-01-01T00:00:00Z");
        assert_eq!(
            format_rfc3339_utc(1_776_754_800_000),
            "2026-04-21T07:00:00Z"
        );
        assert_eq!(parse_retry_after_ms("12", 1_000_000), Some(12_000));
        assert_eq!(
            parse_retry_after_ms("Tue, 21 Apr 2026 07:00:10 GMT", 1_776_754_800_000),
            Some(10_000)
        );
        assert_eq!(compute_retry_sleep_ms(0, Some(60_000)), None);
        assert_eq!(compute_retry_sleep_ms(0, Some(10_000)), Some(10_000));
    }

    #[test]
    fn text_only_severity_triggers_alert_and_redacts_nested_secrets() {
        let mut attrs = serde_json::Map::new();
        attrs.insert("authorization".into(), serde_json::json!("raw-secret"));
        attrs.insert("region".into(), serde_json::json!("us-east-1"));
        attrs.insert("dropped_key".into(), serde_json::json!("not-allowlisted"));
        let rec = LogRecord {
            redaction: None,
            time_unix_nano: Some(1_700_000_000_000_000_000),
            observed_time_unix_nano: None,
            received_unix_nano: 1_700_000_000_000_000_000,
            res: None,
            vela_service_id: None,
            severity_number: None,
            severity_text: Some("ERROR".into()),
            body: Some(serde_json::json!({"msg": "db failed", "api_key": "supersecret"})),
            attributes: attrs,
            dropped_attributes_count: 0,
            trace_id: None,
            span_id: None,
            flags: 0,
            event_name: Some("db.failed".into()),
        };
        assert_eq!(alert_severity_of(&rec), Some(AlertSeverity::Error));
        let allow = HashSet::from(["region".to_owned(), "authorization".to_owned()]);
        let ev = build_webhook_event(
            new_delivery_id().unwrap(),
            "node-1",
            "api",
            Path::new("/var/lib/vela/logs/api"),
            "vela.episode_key",
            &allow,
            &rec,
            AlertSeverity::Error,
            MAX_WEBHOOK_PAYLOAD_BYTES,
        )
        .expect("sanitized");
        assert!(
            !ev.summary.contains("supersecret"),
            "summary: {}",
            ev.summary
        );
        assert!(ev.attributes.contains_key("region"));
        assert!(!ev.attributes.contains_key("authorization"));
        assert!(!ev.attributes.contains_key("dropped_key"));
    }

    #[test]
    fn webhook_sink_signs_verifies_and_respects_budget_only_on_delivery() {
        verify_delivery(false);
        verify_delivery(true);
    }

    fn verify_delivery(live: bool) {
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind mock webhook");
        let addr = listener.local_addr().unwrap();
        let captured = Arc::new(Mutex::new(Vec::<(String, String, String, Vec<u8>)>::new()));
        let cap_clone = Arc::clone(&captured);

        let srv = std::thread::spawn(move || {
            if let Ok((mut stream, _)) = listener.accept() {
                let mut buf = Vec::new();
                let mut tmp = [0u8; 4096];
                let _ = stream.set_read_timeout(Some(Duration::from_secs(2)));
                while let Ok(n) = stream.read(&mut tmp) {
                    if n == 0 {
                        break;
                    }
                    buf.extend_from_slice(&tmp[..n]);
                    if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                        let headers = String::from_utf8_lossy(&buf[..pos]).to_string();
                        let content_len = headers
                            .lines()
                            .find_map(|l| {
                                let (k, v) = l.split_once(':')?;
                                k.eq_ignore_ascii_case("content-length")
                                    .then(|| v.trim().parse::<usize>().ok())
                                    .flatten()
                            })
                            .unwrap_or(0);
                        if buf.len() >= pos + 4 + content_len {
                            let body = buf[pos + 4..pos + 4 + content_len].to_vec();
                            let find = |name: &str| {
                                headers
                                    .lines()
                                    .find_map(|l| {
                                        let (k, v) = l.split_once(':')?;
                                        k.eq_ignore_ascii_case(name).then(|| v.trim().to_owned())
                                    })
                                    .unwrap_or_default()
                            };
                            cap_clone.lock().unwrap().push((
                                find(HEADER_DELIVERY_ID),
                                find(HEADER_TIMESTAMP),
                                find(HEADER_SIGNATURE),
                                body,
                            ));
                            break;
                        }
                    }
                }
                let _ = stream.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok");
            }
        });

        let dir = std::env::temp_dir().join(format!("vela-remote-test-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let secret_file = dir.join("secret");
        std::fs::write(&secret_file, "test-signing-secret").unwrap();

        let cfg = VelaConfig {
            limits: crate::limits::LimitsConfig::default(),
            compute: vela_compute::ComputeConfig::default(),
            query_api: None,
            artifacts_api: None,
            artifacts: None,
            assertions_api: None,
            pins_api: None,
            assertions: None,
            hub: None,
            relay: None,
            machine: "node-1".into(),
            server: ServerConfig::default(),
            storage: StorageConfig {
                data_dir: dir.clone(),
                ..StorageConfig::default()
            },
            signals: crate::config::SignalsConfig::default(),
            remote: RemoteConfig {
                otlp: Vec::new(),
                webhook: vec![WebhookRemoteConfig {
                    name: "alerts".into(),
                    url: format!("http://{addr}/webhook"),
                    signing_secret_file: secret_file,
                    min_severity: AlertSeverity::Error,
                    episode_key_attr: "vela.episode_key".into(),
                    allow_attributes: Vec::new(),
                    max_payload_bytes: MAX_WEBHOOK_PAYLOAD_BYTES,
                    max_events_per_hour: 10,
                    cooldown: "5m".into(),
                    queue_capacity: 16,
                }],
                command: Vec::new(),
            },
        };
        let loaded = LoadedConfig {
            config: cfg,
            otlp_bearer_tokens: BTreeMap::new(),
            webhook_secrets: BTreeMap::from([("alerts".into(), "test-signing-secret".into())]),
        };

        if live {
            let mut loaded = loaded;
            loaded.config.compute = serde_json::from_value(serde_json::json!({"rules":[{
                "id":"absence","input":"log","step_ms":100,"version":1,
                "fields":{"key":{"attr":"service","type":"string"}},
                "group_by":"key","expected_keys":["example"],"missing_for":100,
                "when":"missing","windows":{"w":{"width_ms":100}},"reduce":{"n":{"op":"count"}},
                "actions":["alerts"],"service":"example"
            }]}))
            .unwrap();
            let pipeline = Arc::new(RemotePipeline::from_loaded_config(&loaded).unwrap());
            let manager =
                crate::StreamManager::open(&loaded.config, Some(pipeline.clone())).unwrap();
            for _ in 0..200 {
                if !captured.lock().unwrap().is_empty() {
                    break;
                }
                std::thread::sleep(Duration::from_millis(20));
            }
            manager.close_observer();
            let _ = pipeline.shutdown(Duration::from_secs(1));
            assert!(dir.join("compute.checkpoint").exists());
            assert!(!captured.lock().unwrap().is_empty());
        } else {
            let outcome = send_test_webhook(&loaded, "alerts").expect("send_test_webhook");
            assert_eq!(outcome, DeliveryOutcome::Delivered);
        }
        srv.join().unwrap();

        let items = captured.lock().unwrap();
        assert_eq!(items.len(), 1);
        let (delivery_id, ts, sig, body) = &items[0];
        let parsed = verify_and_parse_webhook(
            b"test-signing-secret",
            delivery_id,
            ts,
            sig,
            body,
            now_epoch_ms() / 1000,
            300,
        )
        .expect("verified and delivery id matched");
        assert_eq!(parsed.event_id, *delivery_id);
        assert!(body.len() <= 4096);
        assert_eq!(
            parsed.kind,
            if live {
                WebhookKind::Alert
            } else {
                WebhookKind::Test
            }
        );
        if live {
            assert_eq!(parsed.event_name.as_deref(), Some("absence"));
            assert_eq!(parsed.state, AlertState::Firing);
        }
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn sanitize_otlp_metric_enforces_allowlist_on_resource_and_scope_attrs() {
        let mut res_attrs = BTreeMap::new();
        res_attrs.insert("service.name".into(), serde_json::json!("payments"));
        res_attrs.insert("host.name".into(), serde_json::json!("internal-host-01"));
        res_attrs.insert("env".into(), serde_json::json!("prod"));
        let mut scope_attrs = BTreeMap::new();
        scope_attrs.insert("tenant.id".into(), serde_json::json!("secret-tenant"));
        scope_attrs.insert("env".into(), serde_json::json!("prod"));

        let pt = OtlpMetricPoint {
            service: Arc::from("payments"),
            stream_fingerprint: Arc::from("fp"),
            stream_identity: Arc::new(MetricStreamIdentity {
                resource_attributes: Arc::new(res_attrs),
                resource_schema_url: Arc::from(""),
                scope_name: "meter".into(),
                scope_version: "1.0".into(),
                scope_attributes: scope_attrs,
                scope_schema_url: String::new(),
            }),
            name: Arc::from("http.requests"),
            unit: Arc::from("1"),
            attributes: BTreeMap::from([
                ("env".into(), serde_json::json!("prod")),
                ("user.email".into(), serde_json::json!("alice@example.com")),
            ]),
            start_time_unix_nano: 0,
            has_explicit_time: true,
            flags: 0,
            received_unix_nano: 0,
            time_unix_nano: 1,
            data: vela_otlp::OtlpMetricData::Gauge(vela_core::Number::int(1)),
        };

        // Empty allowlist: only `service.name` remains in resource_attributes; scope & point attrs are empty.
        let strict = sanitize_otlp_metric(pt.clone(), &HashSet::new());
        assert!(strict.attributes.is_empty());
        assert!(strict.stream_identity.scope_attributes.is_empty());
        assert_eq!(strict.stream_identity.resource_attributes.len(), 1);
        assert!(
            strict
                .stream_identity
                .resource_attributes
                .contains_key("service.name")
        );

        // Allowlist `env`: permitted across all three maps, while `host.name`, `tenant.id`, `user.email` stay dropped.
        let allow = HashSet::from(["env".to_owned()]);
        let filtered = sanitize_otlp_metric(pt, &allow);
        assert_eq!(filtered.attributes.len(), 1);
        assert!(filtered.attributes.contains_key("env"));
        assert!(
            filtered
                .stream_identity
                .resource_attributes
                .contains_key("env")
        );
        assert!(
            !filtered
                .stream_identity
                .resource_attributes
                .contains_key("host.name")
        );
        assert!(
            filtered
                .stream_identity
                .scope_attributes
                .contains_key("env")
        );
        assert!(
            !filtered
                .stream_identity
                .scope_attributes
                .contains_key("tenant.id")
        );
    }

    #[test]
    fn diagnostic_redactor_scrubs_full_unquoted_authorization_and_cookie_headers() {
        let auth_line = "Authorization: Bearer eyJhbGciOiJIUzI1NiJ9.payload.sig";
        let scrubbed_auth = redact_diagnostic_text(auth_line, false);
        assert!(
            !scrubbed_auth.contains("eyJhbGciOiJIUzI1NiJ9"),
            "{scrubbed_auth}"
        );
        assert!(!scrubbed_auth.contains("payload"), "{scrubbed_auth}");
        assert!(scrubbed_auth.contains("[REDACTED]"), "{scrubbed_auth}");

        let cookie_line = "Cookie: theme=dark; session=super_secret_cookie_val; lang=en";
        let scrubbed_cookie = redact_diagnostic_text(cookie_line, false);
        assert!(
            !scrubbed_cookie.contains("super_secret_cookie_val"),
            "{scrubbed_cookie}"
        );
        assert!(scrubbed_cookie.contains("[REDACTED]"), "{scrubbed_cookie}");
    }

    #[test]
    fn malformed_otlp_ack_is_indeterminate_and_does_not_increment_sent() {
        struct IndeterminateSink;
        impl RemoteSink for IndeterminateSink {
            fn name(&self) -> &'static str {
                "indet"
            }
            fn kind(&self) -> &'static str {
                "otlp_http"
            }
            fn send(&self, _payload: &OutboundPayload) -> DeliveryOutcome {
                DeliveryOutcome::Indeterminate {
                    reason: "unreadable 2xx body".into(),
                }
            }
        }
        assert!(parse_otlp_partial_success(b"[]", true, OtlpSignalKind::Logs).is_err());
        assert!(
            parse_otlp_partial_success(
                br#"{"partialSuccess":{"rejectedLogRecords":"bad"}}"#,
                true,
                OtlpSignalKind::Logs
            )
            .is_err()
        );
        assert!(
            parse_otlp_partial_success(
                br#"{"partialSuccess":{"rejectedLogRecords":-5}}"#,
                true,
                OtlpSignalKind::Logs
            )
            .is_err()
        );
        // Indeterminate delivery must NOT increment `sent` or `last_success_unix_ms`.
        let settlement = Arc::new(Mutex::new(SettlementTracker::default()));
        let metrics = SinkMetrics::new("indet".into(), "otlp_http", settlement);
        let cancel = AtomicBool::new(false);
        let mut budget = HourByteBudget::new(1024 * 1024);
        let payload = OutboundPayload::OtlpBytes {
            signal: OtlpSignalKind::Logs,
            content_type: "application/x-protobuf",
            gzip: false,
            body: vec![1, 2, 3],
        };
        assert!(!deliver_otlp_with_budget(
            &IndeterminateSink,
            &payload,
            &mut budget,
            &metrics,
            &cancel,
        ));
        let snap = metrics.snapshot();
        assert_eq!(snap.sent, 0);
        assert_eq!(snap.last_success_unix_ms, None);
        assert!(
            snap.last_error
                .as_deref()
                .unwrap_or("")
                .contains("unreadable 2xx")
        );
    }

    #[test]
    fn rfc850_date_uses_50_year_rolling_window_across_century_boundary() {
        // Clock at 2099-12-31T23:59:50Z; Retry-After is 2100-01-01T00:00:00Z (`01-Jan-00`).
        let dec_31_2099 = assemble_utc_secs(2099, 12, 31, "23:59:50").expect("2099 ts");
        let delay = parse_retry_after_ms("Friday, 01-Jan-00 00:00:00 GMT", dec_31_2099 * 1000);
        assert_eq!(delay, Some(10_000));
    }

    #[cfg(unix)]
    #[test]
    fn command_sink_returns_within_deadline_when_detached_descendant_holds_stderr() {
        let sink = CommandSink::new(
            "detached".into(),
            vec![
                "sh".into(),
                "-c".into(),
                "setsid sh -c 'sleep 3' </dev/null >/dev/null & exit 0".into(),
            ],
            Duration::from_millis(200),
        );
        let cancel = AtomicBool::new(false);
        let payload = OutboundPayload::CommandJson {
            body: b"{}".to_vec(),
        };
        let t0 = Instant::now();
        let outcome = sink.send_with_cancel(&payload, &cancel);
        let elapsed = t0.elapsed();
        assert!(
            elapsed < Duration::from_millis(1200),
            "command sink hung waiting on detached stderr descendant: {elapsed:?}"
        );
        assert!(
            outcome == DeliveryOutcome::Delivered,
            "expected Delivered when child exited 0, got {outcome:?}"
        );
    }

    #[test]
    fn diagnostic_redactor_handles_cookie_brackets_and_json_wrapped_headers() {
        let cookie = "Cookie: a=[1]; b={x}; session=secret_after_bracket; c=3";
        let scrubbed = redact_diagnostic_text(cookie, false);
        assert!(!scrubbed.contains("secret_after_bracket"), "{scrubbed}");

        let wrapped = r#"{"msg":"Authorization: Bearer eyJwrappedSecretToken123456","status":401}"#;
        let scrubbed_json = redact_diagnostic_text(wrapped, false);
        assert!(
            !scrubbed_json.contains("eyJwrappedSecretToken123456"),
            "{scrubbed_json}"
        );
    }

    #[test]
    fn wrong_signal_and_empty_json_otlp_acks_fail_validation() {
        assert!(parse_otlp_partial_success(b"", true, OtlpSignalKind::Logs).is_err());
        assert!(
            parse_otlp_partial_success(
                br#"{"partialSuccess":{"rejectedDataPoints":2}}"#,
                true,
                OtlpSignalKind::Logs
            )
            .is_err()
        );
        // Exact 50-year RFC 850 boundary: clock in Jan 2026, header in Dec 76 -> 1976 (past), not 2076!
        let jan_2026 = assemble_utc_secs(2026, 1, 15, "00:00:00").expect("2026 ts");
        assert_eq!(
            parse_rfc850_date_unix_secs("Friday, 15-Dec-76 00:00:00 GMT", jan_2026),
            assemble_utc_secs(1976, 12, 15, "00:00:00")
        );
    }

    #[test]
    fn partial_success_rejects_conflicting_aliases_and_null_wrong_signal_and_impossible_dates() {
        assert!(
            parse_otlp_partial_success(
                br#"{"partialSuccess":{},"partial_success":{}}"#,
                true,
                OtlpSignalKind::Logs
            )
            .is_err()
        );
        assert!(
            parse_otlp_partial_success(
                br#"{"partialSuccess":{"rejectedLogRecords":1,"rejected_log_records":1}}"#,
                true,
                OtlpSignalKind::Logs
            )
            .is_err()
        );
        assert!(
            parse_otlp_partial_success(
                br#"{"partialSuccess":{"errorMessage":"a","error_message":"b"}}"#,
                true,
                OtlpSignalKind::Logs
            )
            .is_err()
        );
        assert!(
            parse_otlp_partial_success(
                br#"{"partialSuccess":{"rejectedDataPoints":null}}"#,
                true,
                OtlpSignalKind::Logs
            )
            .is_err()
        );
        // Impossible calendar dates must be rejected instead of normalizing into March.
        assert_eq!(assemble_utc_secs(2026, 2, 29, "00:00:00"), None);
        assert_eq!(assemble_utc_secs(2026, 2, 31, "00:00:00"), None);
        assert!(assemble_utc_secs(2024, 2, 29, "00:00:00").is_some());
        assert_eq!(assemble_utc_secs(2026, 4, 31, "00:00:00"), None);

        // sanitize_otlp_log scrubs schema URLs with embedded credentials (#6).
        let mut def = Definition::service("billing");
        def.resource_schema_url = "https://user:topsecret@schemas.example/v1".into();
        def.scope_schema_url = "https://u:tok2@schemas.example/scope".into();
        let rec = LogRecord::default();
        let (clean_def, _) = sanitize_otlp_log(def, rec, &HashSet::new());
        assert!(!clean_def.resource_schema_url.contains("topsecret"));
        assert!(!clean_def.scope_schema_url.contains("tok2"));
    }

    #[test]
    fn outbound_otlp_sanitizers_redact_severity_text_and_metric_unit_in_protobuf() {
        let def = Definition::service("svc");
        let rec = LogRecord {
            received_unix_nano: 1_796_000_000_000_000_000,
            severity_text: Some("ERROR https://u:sev_secret@host/a".into()),
            ..LogRecord::default()
        };
        let (c_def, c_rec) = sanitize_otlp_log(def, rec, &HashSet::new());
        let log_pb = vela_otlp::encode_logs_protobuf(&[(Arc::new(c_def), c_rec)]);
        let log_lossy = String::from_utf8_lossy(&log_pb);
        assert!(!log_lossy.contains("sev_secret"), "{log_lossy}");

        let pt = OtlpMetricPoint {
            service: Arc::from("svc"),
            stream_fingerprint: Arc::from(""),
            stream_identity: Arc::default(),
            name: Arc::from("lat https://u:name_secret@host/m"),
            unit: Arc::from("ms Bearer eyJhbGciOiJIUzI1NiJ9.unit_secret"),
            attributes: std::collections::BTreeMap::new(),
            start_time_unix_nano: 0,
            has_explicit_time: true,
            flags: 0,
            received_unix_nano: 0,
            time_unix_nano: 1_796_000_000_000_000_000,
            data: vela_otlp::OtlpMetricData::Gauge(vela_core::Number::int(1)),
        };
        let clean_pt = sanitize_otlp_metric(pt, &HashSet::new());
        let met_pb = vela_otlp::encode_metrics_protobuf(&[clean_pt]);
        let met_lossy = String::from_utf8_lossy(&met_pb);
        assert!(!met_lossy.contains("name_secret"), "{met_lossy}");
        assert!(!met_lossy.contains("unit_secret"), "{met_lossy}");
    }

    #[test]
    fn round8_diagnostic_text_scrubs_folded_credential_header_continuations() {
        let raw = "Authorization: part1\n   \n  folded_secret_token\nX-Status: failed";
        let clean = redact_diagnostic_text(raw, false);
        assert!(!clean.contains("part1"), "{clean}");
        assert!(!clean.contains("folded_secret_token"), "{clean}");
        assert!(clean.contains("X-Status: failed"), "{clean}");

        // R9#1: JSON-shaped indented continuation lines after a credential header must stay in
        // header continuation mode and be scrubbed instead of re-parsed as standalone JSON.
        let json_cont = "Authorization: part1\n   \n  \"quoted_secret_token\"\n  {\"raw\":\"nested_secret\"}\nX-Status: ok";
        let clean_j = redact_diagnostic_text(json_cont, false);
        assert!(!clean_j.contains("quoted_secret_token"), "{clean_j}");
        assert!(!clean_j.contains("nested_secret"), "{clean_j}");
        assert!(clean_j.contains("X-Status: ok"), "{clean_j}");

        // R10#2: bracket-prefixed credential header (`[debug] Authorization: ...`) must NOT take
        // the incomplete-JSON branch and leak its folded continuation.
        let prefixed = "[debug] Authorization: part1\n  \"prefixed_folded_secret\"\nX-Ok: 1";
        let clean_p = redact_diagnostic_text(prefixed, false);
        assert!(!clean_p.contains("part1"), "{clean_p}");
        assert!(!clean_p.contains("prefixed_folded_secret"), "{clean_p}");
        assert!(clean_p.contains("X-Ok: 1"), "{clean_p}");

        // R11#2: malformed JSON containing an escaped secret key + embedded `Authorization:`
        // substring must stay on the fail-closed path rather than plaintext header parsing.
        let malformed_json = r#"{"pass\u0077ord":"supersecret99","msg":"Authorization: bearer tok"#;
        let scrubbed_malformed = redact_diagnostic_text(malformed_json, false);
        assert!(
            !scrubbed_malformed.contains("supersecret99"),
            "{scrubbed_malformed}"
        );
        assert!(
            scrubbed_malformed.contains("redacted incomplete structured diagnostic"),
            "{scrubbed_malformed}"
        );

        // R12#2: multiline malformed JSON whose opening `{` is on line 1 and escaped key
        // `"pass\u0077ord"` is on line 2 must suppress the entire fragment.
        let multiline_malformed =
            "{\n  \"pass\\u0077ord\": \"multiline_secret_77\",\n  \"msg\": \"boom\"";
        let scrubbed_multi = redact_diagnostic_text(multiline_malformed, false);
        assert!(
            !scrubbed_multi.contains("multiline_secret_77"),
            "{scrubbed_multi}"
        );
        assert!(
            scrubbed_multi.contains("redacted incomplete structured diagnostic"),
            "{scrubbed_multi}"
        );

        // R13#2: standalone JSON string value on its own line inside a malformed multiline object
        // must remain suppressed rather than clearing suppression and leaking the secret.
        let standalone_val = "{\n  \"token\":\n  \"standalone_secret_88\"\n";
        let scrubbed_standalone = redact_diagnostic_text(standalone_val, false);
        assert!(
            !scrubbed_standalone.contains("standalone_secret_88"),
            "{scrubbed_standalone}"
        );

        // R14#5: OTLP HTTP 500 is permanent (non-retryable to avoid delta double-counting),
        // while 429/502/503/504 remain retryable.
        let empty_hdrs = http::HeaderMap::new();
        assert!(matches!(
            map_otlp_non_2xx_response(500, &empty_hdrs),
            DeliveryOutcome::Permanent { .. }
        ));
        assert!(matches!(
            map_otlp_non_2xx_response(503, &empty_hdrs),
            DeliveryOutcome::Retryable { .. }
        ));

        // R14#12: plaintext-prefixed multiline malformed JSON opener suppresses continuation secrets.
        let prefixed = "adapter response: {\n  \"authorization\": \"Bearer prefixed_secret_91\"\n";
        let scrubbed_prefixed = redact_diagnostic_text(prefixed, false);
        assert!(
            !scrubbed_prefixed.contains("prefixed_secret_91"),
            "{scrubbed_prefixed}"
        );

        // R14#13: downstream partialSuccess.errorMessage is redacted before entering delivery reason.
        let ps_body = br#"{"partialSuccess":{"rejectedLogRecords":"1","errorMessage":"bad token=downstream_secret_92"}}"#;
        let ps = parse_otlp_partial_success(ps_body, true, OtlpSignalKind::Logs)
            .expect("valid partialSuccess ack");
        let (_, raw_msg) = ps.expect("partialSuccess tuple");
        let msg = redact_diagnostic_text(&raw_msg, false);
        assert!(!msg.contains("downstream_secret_92"), "{msg}");
    }

    #[test]
    fn round15_multiline_secret_linear_redaction_and_protojson_partial_success() {
        // R15#17: multiline secret value on next line is redacted.
        let multiline = "client_secret:\n  very_secret_nextline_token_42\nstatus: ok";
        let scrubbed = redact_diagnostic_text(multiline, false);
        assert!(
            !scrubbed.contains("very_secret_nextline_token_42"),
            "multiline secret leaked: {scrubbed}"
        );

        // R15#41: long benign token redacts in bounded linear time without quadratic slowdown.
        let long_benign = format!("detail: {}", "a".repeat(12 * 1024));
        let t0 = std::time::Instant::now();
        let out = redact_diagnostic_text(&long_benign, false);
        assert!(!out.is_empty());
        assert!(
            t0.elapsed() < std::time::Duration::from_secs(1),
            "long identifier redaction took too long: {:?}",
            t0.elapsed()
        );

        // R15#40: ProtoJSON partialSuccess accepts integer-valued floats/exponents and rejects > i64::MAX.
        let float_ack = br#"{"partialSuccess":{"rejectedLogRecords":1.0}}"#;
        let (cnt, _) = parse_otlp_partial_success(float_ack, true, OtlpSignalKind::Logs)
            .expect("1.0 valid")
            .expect("present");
        assert_eq!(cnt, 1);

        let exp_ack = br#"{"partialSuccess":{"rejectedLogRecords":"2e0"}}"#;
        let (cnt2, _) = parse_otlp_partial_success(exp_ack, true, OtlpSignalKind::Logs)
            .expect("2e0 valid")
            .expect("present");
        assert_eq!(cnt2, 2);

        let over_i64 = br#"{"partialSuccess":{"rejectedLogRecords":"9223372036854775808"}}"#;
        assert!(
            parse_otlp_partial_success(over_i64, true, OtlpSignalKind::Logs).is_err(),
            "value > i64::MAX must be rejected"
        );
    }
    #[test]
    fn round16_yaml_block_scalar_redaction_and_exact_partial_success_validation() {
        // R16#15: YAML block scalar secret continuation must be redacted.
        let yaml_body = "authorization: |\n  Bearer topsecret_yaml_tok_99\nstatus: ok\n";
        let scrubbed = redact_diagnostic_text(yaml_body, false);
        assert!(
            !scrubbed.contains("topsecret_yaml_tok_99"),
            "YAML block scalar continuation leaked: {scrubbed}"
        );

        // R16#42: duplicate partialSuccess keys and fractional scientific underflow rejected.
        let dup_ack = br#"{"partialSuccess":{"rejectedLogRecords":1,"rejectedLogRecords":0}}"#;
        assert!(
            parse_otlp_partial_success(dup_ack, true, OtlpSignalKind::Logs).is_err(),
            "duplicate partialSuccess key must fail validation"
        );
        let frac_ack = br#"{"partialSuccess":{"rejectedLogRecords":1e-5}}"#;
        assert!(
            parse_otlp_partial_success(frac_ack, true, OtlpSignalKind::Logs).is_err(),
            "fractional scientific rejected count must fail validation"
        );
        let exact_sci_ack = br#"{"partialSuccess":{"rejectedLogRecords":1e3}}"#;
        let parsed = parse_otlp_partial_success(exact_sci_ack, true, OtlpSignalKind::Logs)
            .expect("exact integer scientific count ok");
        assert_eq!(parsed.as_ref().map(|p| p.0), Some(1000));
    }
}

#[test]
fn burn_transition_preserves_webhook_contract() {
    let vector: serde_json::Value =
        serde_json::from_str(include_str!("webhook_vector.json")).unwrap();
    for (priority, tier) in [
        (1, vela_core::DeliveryTier::L2),
        (2, vela_core::DeliveryTier::L3),
    ] {
        let event = serde_json::from_value(vector["event"].clone()).unwrap();
        let transition = vela_compute::Transition {
            priority: Some(priority),
            rule: "availability".into(),
            episode_key: "availability:default:abc".into(),
            transition_id: "0123456789abcdef".into(),
            evaluation_time: 10000,
            evidence_from_ms: 1000,
            evidence_to_ms: 10000,
            firing: true,
            deliver: true,
        };
        let result = apply_transition(event, Some(&transition), 4096).unwrap();
        result.validate().unwrap();
        assert_eq!(result.tier, Some(tier));
        assert_eq!(result.routing_hints["priority"], priority.to_string());
        assert_eq!(result.suggested_queries[0].op, "episodes");
        assert_eq!(result.evidence_ref.from, format_rfc3339_utc(1000));
    }
}
