//! Vela core data model, filters, metrics, secret redaction, storm budgets,
//! outbound webhook contract, and backend-neutral observability ports.
//!
//! This crate intentionally performs no filesystem or network I/O and compiles
//! cleanly to `wasm32-unknown-unknown`.

pub mod assertion;
mod attr;
pub mod batch;
pub mod diagnostics;
mod filter;
mod metrics;
pub mod protocol;
pub mod raw;
mod record;
pub mod snapshot;
mod webhook;

pub use attr::{Attr, AttrMap, AttrValue, LogEvent, MAX_ATTR_DEPTH, Resource};
pub use filter::{Filter, FilterError, IndexHints};
pub use metrics::{
    Buckets, DataPoint, ExpHistogram, ExplicitHistogram,
    MAX_BUCKETS as MAX_EXPONENTIAL_HISTOGRAM_BUCKETS, MAX_EXPLICIT_HISTOGRAM_BOUNDS, Number,
    PointValue, compare_numbers_total,
};
pub use record::compact;
pub use record::{
    DecodedLine, Definition, FieldView, LegacyRowView, Line, LineDecoder, LogRecord, MAX_FILE_DEFS,
    RowView, classify, severity_from_number, severity_number,
};
pub use webhook::{
    AlertSeverity, AlertState, DeliveryTier, EvidenceHint, EvidenceHintKind, EvidenceRef,
    MAX_WEBHOOK_PAYLOAD_BYTES, ScalarAttr, SuggestedQueryRef, WebhookEvent, WebhookKind,
    is_sensitive_key, redact_json_value,
};

use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::{BTreeMap, HashMap};
use thiserror::Error;

pub const DEFAULT_MAX_EVENT_BYTES: usize = MAX_WEBHOOK_PAYLOAD_BYTES;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Severity {
    Trace,
    Debug,
    Info,
    Warning,
    Error,
    Critical,
}

impl Severity {
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Trace => "trace",
            Self::Debug => "debug",
            Self::Info => "info",
            Self::Warning => "warning",
            Self::Error => "error",
            Self::Critical => "critical",
        }
    }

    #[must_use]
    pub fn parse(value: &str) -> Option<Self> {
        match value.trim().to_ascii_lowercase().as_str() {
            "trace" => Some(Self::Trace),
            "debug" => Some(Self::Debug),
            "info" => Some(Self::Info),
            "warn" | "warning" => Some(Self::Warning),
            "error" | "err" => Some(Self::Error),
            "crit" | "critical" | "fatal" => Some(Self::Critical),
            _ => None,
        }
    }
}

/// Compact local log line stored in Vela segmented NDJSON/zstd files.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Row {
    pub ts_ms: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub id: Option<String>,
    pub level: Severity,
    pub service: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub code: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub trace_id: Option<String>,
    pub msg: String,
    /// Writer-owned opaque service selector for overflow `_other` streams (isolated from `fields`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub vela_service_id: Option<String>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub fields: BTreeMap<String, Value>,
}

/// Pre-aggregated low-cardinality metric point (L1).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct MetricPoint {
    pub bucket_ms: u64,
    pub name: String,
    pub value: f64,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub labels: BTreeMap<String, String>,
}

#[derive(Debug, Error, PartialEq, Eq)]
pub enum ValidationError {
    #[error("field `{0}` must be non-empty")]
    EmptyField(&'static str),
    #[error("field `{0}` exceeds max length {1}")]
    FieldTooLong(&'static str, usize),
    #[error("evidence_ref window start ({0}) must be <= end ({1})")]
    InvalidWindow(u64, u64),
    #[error("field `{0}` is not a valid RFC 3339 timestamp")]
    InvalidTimestamp(&'static str),
    #[error("field `{0}` has an invalid format")]
    InvalidFormat(&'static str),
    #[error("too many items in `{0}` (max {1})")]
    TooManyItems(&'static str, usize),
    #[error("payload size {0} exceeds max {1} bytes")]
    PayloadTooLarge(usize, usize),
}

pub(crate) fn check_non_empty(
    name: &'static str,
    value: &str,
    max_len: usize,
) -> Result<(), ValidationError> {
    let trimmed = value.trim();
    if trimmed.is_empty() {
        return Err(ValidationError::EmptyField(name));
    }
    if value.len() > max_len {
        return Err(ValidationError::FieldTooLong(name, max_len));
    }
    Ok(())
}

impl Row {
    pub fn validate(&self) -> Result<(), ValidationError> {
        if self.service.trim().is_empty() {
            return Err(ValidationError::EmptyField("service"));
        }
        for (name, value) in [
            ("service", Some(self.service.as_str())),
            ("id", self.id.as_deref()),
            ("code", self.code.as_deref()),
            ("trace_id", self.trace_id.as_deref()),
        ] {
            if value.is_some_and(|v| v.chars().count() > 128) {
                return Err(ValidationError::FieldTooLong(name, 128));
            }
        }
        Ok(())
    }
}

/// Truncate a string cleanly on a UTF-8 char boundary.
#[must_use]
pub fn truncate_utf8(input: &str, max_bytes: usize) -> String {
    if input.len() <= max_bytes {
        return input.to_owned();
    }
    let mut end = max_bytes;
    while end > 0 && !input.is_char_boundary(end) {
        end -= 1;
    }
    let mut out = input[..end].to_owned();
    if max_bytes >= 3 {
        while out.len() + 3 > max_bytes && !out.is_empty() {
            out.pop();
        }
        out.push_str("...");
    }
    out
}

/// Remove `user:pass@` credentials from HTTP/HTTPS URLs.
#[must_use]
fn is_scheme_byte(b: u8) -> bool {
    b.is_ascii_alphanumeric() || matches!(b, b'+' | b'-' | b'.')
}

fn is_valid_host_label_bytes(host: &[u8]) -> bool {
    if host.is_empty() {
        return false;
    }
    if host.starts_with(b"[") && host.ends_with(b"]") {
        let inner = &host[1..host.len() - 1];
        return !inner.is_empty()
            && inner
                .iter()
                .all(|b| b.is_ascii_hexdigit() || matches!(b, b':' | b'.'));
    }
    host.split(|&b| b == b'.').all(|label| {
        !label.is_empty()
            && label.first().is_some_and(u8::is_ascii_alphanumeric)
            && label.last().is_some_and(u8::is_ascii_alphanumeric)
            && label
                .iter()
                .all(|b| b.is_ascii_alphanumeric() || *b == b'-')
    })
}

fn is_unambiguous_non_userinfo_host(prefix: &[u8]) -> bool {
    if prefix.is_empty() || prefix.contains(&b'@') {
        return false;
    }
    if prefix.starts_with(b"[") {
        let Some(end) = prefix.iter().position(|&b| b == b']') else {
            return false;
        };
        if !is_valid_host_label_bytes(&prefix[..=end]) {
            return false;
        }
        let rest = &prefix[end + 1..];
        if rest.is_empty() {
            return true;
        }
        let Some(port) = rest.strip_prefix(b":") else {
            return false;
        };
        return std::str::from_utf8(port)
            .ok()
            .and_then(|s| s.parse::<u16>().ok())
            .is_some_and(|p| p > 0 && !port.starts_with(b"0"));
    }
    if let Some(pos) = prefix.iter().rposition(|&b| b == b':') {
        let host = &prefix[..pos];
        let port = &prefix[pos + 1..];
        // A single-label `alice:12345` before `'` is ambiguous with `user:numeric_pass` when
        // `@` follows later in the run; require a dotted FQDN/IPv4 or `localhost` + valid port (R11#3).
        let dotted_or_local = host.contains(&b'.') || host.eq_ignore_ascii_case(b"localhost");
        let valid_port = !port.is_empty()
            && port.len() <= 5
            && !port.starts_with(b"0")
            && std::str::from_utf8(port)
                .ok()
                .and_then(|s| s.parse::<u16>().ok())
                .is_some_and(|p| p > 0);
        return dotted_or_local && valid_port && is_valid_host_label_bytes(host);
    }
    is_valid_host_label_bytes(prefix)
}

/// O(1) per-quote check using precomputed `last_at` and `is_first_quote` so quoted authority
/// scanning never degrades to quadratic runtime on apostrophe-heavy inputs (R16#41).
fn is_closing_single_quote(
    authority_run: &[u8],
    idx: usize,
    last_at: Option<usize>,
    is_first_quote: bool,
    tail_after_run: &[u8],
    enclosing_bracket: Option<u8>,
) -> bool {
    let Some(&next) = authority_run.get(idx + 1) else {
        return true;
    };
    let has_later_at = last_at.is_some_and(|at| at > idx);
    if has_later_at {
        // If a URL path/query/fragment immediately follows the authority run, fail closed (R11#3).
        if matches!(tail_after_run.first(), Some(b'/' | b'?' | b'#')) {
            return false;
        }
        // Any prefix containing an earlier `'` can never be a valid host label, so
        // `is_unambiguous_non_userinfo_host` can only hold for the first `'` in the run (R16#41).
        if !is_first_quote {
            return false;
        }
        let prefix = &authority_run[..idx];
        if !is_unambiguous_non_userinfo_host(prefix) {
            return false;
        }
        // When `prefix` contains `:` (e.g. `'https://user.name:12345','sample@example.test'`),
        // `host:port` is syntactically indistinguishable from `user:numeric_pass`; fail closed
        // unless an explicit matching outer bracket (`('https://...'),'bob@corp'`) establishes a
        // separate quoted field (R12#3).
        let prefix_has_colon = prefix.contains(&b':');
        if prefix_has_colon {
            let expected_close = match enclosing_bracket {
                Some(b'(') => Some(b')'),
                Some(b'[') => Some(b']'),
                _ => None,
            };
            if expected_close != Some(next) {
                return false;
            }
        }
    }
    if matches!(next, b',' | b';')
        && authority_run
            .get(idx + 2)
            .is_none_or(|&n| matches!(n, b'\'' | b'"') || n.is_ascii_whitespace())
    {
        return !has_later_at || authority_run.last() == Some(&b'\'');
    }
    if matches!(next, b')' | b']') {
        return match authority_run.get(idx + 2) {
            None => true,
            Some(b',' | b';') => {
                authority_run
                    .get(idx + 3)
                    .is_none_or(|&n| matches!(n, b'\'' | b'"') || n.is_ascii_whitespace())
                    && (!has_later_at || authority_run.last() == Some(&b'\''))
            }
            _ => false,
        };
    }
    false
}

fn is_authority_byte(b: u8, stop_on_single_quote: bool) -> bool {
    if stop_on_single_quote && b == b'\'' {
        return false;
    }
    // RFC 3986 authority = [ userinfo "@" ] host [ ":" port ]
    // userinfo/host allow unreserved, pct-encoded, sub-delims (`!$&'()*+,;=`), `:`, `@`, `[`, `]`.
    b.is_ascii_alphanumeric()
        || matches!(
            b,
            b'-' | b'.'
                | b'_'
                | b'~'
                | b'%'
                | b':'
                | b'@'
                | b'['
                | b']'
                | b'!'
                | b'$'
                | b'&'
                | b'\''
                | b'('
                | b')'
                | b'*'
                | b'+'
                | b','
                | b';'
                | b'='
        )
}

/// Strip `userinfo@` from any RFC 3986 URL (`scheme://user:pass@host`) OR protocol-relative
/// URL (`//user:pass@host`) even when embedded after delimiters such as quotes or `endpoint=...`,
/// preserving RFC 3986 sub-delims (including commas and semicolons) inside userinfo before `@`
/// in strictly linear time (#6, R7#1, R16#14, R16#41).
#[must_use]
pub fn strip_url_userinfo(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    let mut cursor = 0;
    let bytes = input.as_bytes();
    while let Some(rel) = input[cursor..].find("//") {
        let slash = cursor + rel;
        let url_start = if slash > cursor && bytes[slash - 1] == b':' {
            let sep = slash - 1;
            let mut scheme_start = sep;
            while scheme_start > cursor && is_scheme_byte(bytes[scheme_start - 1]) {
                scheme_start -= 1;
            }
            if scheme_start < sep && bytes[scheme_start].is_ascii_alphabetic() {
                Some(scheme_start)
            } else {
                None
            }
        } else if slash == 0
            || matches!(
                bytes[slash - 1],
                b' ' | b'\t'
                    | b'\r'
                    | b'\n'
                    | b'('
                    | b'['
                    | b'{'
                    | b'<'
                    | b'"'
                    | b'\''
                    | b'='
                    | b','
                    | b';'
            )
        {
            Some(slash)
        } else {
            None
        };
        let rest_start = slash + 2;
        let Some(url_start) = url_start else {
            out.push_str(&input[cursor..rest_start]);
            cursor = rest_start;
            continue;
        };
        let rest = &input[rest_start..];
        let rbytes = rest.as_bytes();
        let single_quoted = url_start > 0 && bytes[url_start - 1] == b'\'';
        let mut raw_end = rbytes.len();
        for (idx, &b) in rbytes.iter().enumerate() {
            if !is_authority_byte(b, false) {
                raw_end = idx;
                break;
            }
        }
        let mut authority_end = raw_end;
        if single_quoted {
            let enclosing_bracket = (url_start >= 2)
                .then(|| bytes[url_start - 2])
                .filter(|&b| matches!(b, b'(' | b'['));
            let run = &rbytes[..raw_end];
            let tail = &rbytes[raw_end..];
            let last_at = run.iter().rposition(|&b| b == b'@');
            let mut seen_quote = false;
            for (idx, &b) in run.iter().enumerate() {
                if b == b'\'' {
                    let first = !seen_quote;
                    seen_quote = true;
                    if is_closing_single_quote(run, idx, last_at, first, tail, enclosing_bracket) {
                        authority_end = idx;
                        break;
                    }
                }
            }
        }
        let authority = &rest[..authority_end];
        if let Some(at_pos) = authority.rfind('@') {
            out.push_str(&input[cursor..rest_start]);
            out.push_str("[REDACTED]@");
            cursor = rest_start + at_pos + 1;
        } else {
            out.push_str(&input[cursor..rest_start]);
            cursor = rest_start;
        }
    }
    out.push_str(&input[cursor..]);
    out
}

const FULL_LINE_CREDENTIAL_HEADERS: &[&str] = &[
    "authorization",
    "proxy-authorization",
    "cookie",
    "set-cookie",
    "x-api-key",
    "x-auth-token",
];

/// Return true if `line` contains a credential header (`Authorization`, `Cookie`, etc.)
/// whose value may continue across subsequent indented lines (R9#1).
#[must_use]
pub fn line_has_credential_header(line: &str) -> bool {
    scrub_credential_headers_line(line).1
}

fn scrub_credential_headers_line(line: &str) -> (String, bool) {
    let lower = line.to_ascii_lowercase();
    let bytes = lower.as_bytes();
    let mut earliest: Option<usize> = None;
    for hdr in FULL_LINE_CREDENTIAL_HEADERS {
        let mut pos = 0;
        while let Some(rel) = lower[pos..].find(hdr) {
            let idx = pos + rel;
            let left_ok = idx == 0
                || !(bytes[idx - 1].is_ascii_alphanumeric()
                    || matches!(bytes[idx - 1], b'_' | b'-' | b'.'));
            let after = idx + hdr.len();
            let mut colon = after;
            while colon < bytes.len() && matches!(bytes[colon], b' ' | b'\t') {
                colon += 1;
            }
            if left_ok && colon < bytes.len() && matches!(bytes[colon], b':' | b'=') {
                let mut v_start = colon + 1;
                while v_start < bytes.len() && matches!(bytes[v_start], b' ' | b'\t') {
                    v_start += 1;
                }
                earliest = Some(earliest.map_or(v_start, |cur| cur.min(v_start)));
                break;
            }
            pos = after;
        }
    }
    if let Some(v_start) = earliest {
        let mut out = String::with_capacity(v_start + 10);
        out.push_str(&line[..v_start]);
        out.push_str("[REDACTED]");
        (out, true)
    } else {
        (line.to_owned(), false)
    }
}

/// Deterministic FNV-1a 64-bit hex digest used for opaque redacted service selectors.
#[must_use]
pub(crate) fn fnv1a64_hex(s: &str) -> String {
    let mut h: u64 = 0xcbf2_9ce4_8422_2325;
    for b in s.as_bytes() {
        h ^= u64::from(*b);
        h = h.wrapping_mul(0x0100_0000_01b3);
    }
    format!("{h:016x}")
}

/// Fast, allocation-light, regex-free secret redactor suitable for hot paths and WASM.
#[must_use]
pub fn redact_str(input: &str) -> String {
    // 1. Strip RFC 3986 URL userinfo FIRST so passwords containing header-like substrings
    //    such as `cookie=` do not lose their `@` delimiter before URL redaction (R8#2).
    let url_scrubbed = if input.contains("//") && input.contains('@') {
        strip_url_userinfo(input)
    } else {
        input.to_owned()
    };

    // 2. Scrub line-scoped credential headers (`Authorization:`, `Cookie:`, `X-Api-Key:`, etc.)
    //    preserving continuation state across EVERY line starting with space or tab, including
    //    whitespace-only folded continuation lines (#7, R7#18, R8#3).
    let header_scrubbed = if url_scrubbed.contains(':') || url_scrubbed.contains('=') {
        let mut out = String::with_capacity(url_scrubbed.len());
        let mut in_credential_header = false;
        for seg in url_scrubbed.split_inclusive('\n') {
            let (body, nl) = if let Some(b) = seg.strip_suffix("\r\n") {
                (b, "\r\n")
            } else if let Some(b) = seg.strip_suffix('\n') {
                (b, "\n")
            } else {
                (seg, "")
            };
            if in_credential_header
                && body
                    .as_bytes()
                    .first()
                    .is_some_and(|&b| matches!(b, b' ' | b'\t'))
            {
                if body.trim().is_empty() {
                    out.push_str(body);
                } else {
                    let indent_len = body
                        .as_bytes()
                        .iter()
                        .take_while(|&&b| matches!(b, b' ' | b'\t'))
                        .count();
                    out.push_str(&body[..indent_len]);
                    out.push_str("[REDACTED]");
                }
                out.push_str(nl);
                continue;
            }
            let (scrubbed, matched) = scrub_credential_headers_line(body);
            in_credential_header = matched;
            out.push_str(&scrubbed);
            out.push_str(nl);
        }
        out
    } else {
        url_scrubbed
    };

    let mut tokens = Vec::new();
    let mut idx = 0;
    let bytes = header_scrubbed.as_bytes();
    while idx < bytes.len() {
        let ws_start = idx;
        while idx < bytes.len() && bytes[idx].is_ascii_whitespace() {
            idx += 1;
        }
        if idx > ws_start {
            tokens.push(header_scrubbed[ws_start..idx].to_owned());
        }
        let tok_start = idx;
        while idx < bytes.len() && !bytes[idx].is_ascii_whitespace() {
            idx += 1;
        }
        if idx > tok_start {
            tokens.push(redact_token(&header_scrubbed[tok_start..idx]));
        }
    }

    // Handle `Bearer <token>` / `Basic <token>` pairs and spaced sensitive `key: value` / `key= value`
    // pairs (including inline JSON/YAML like `{"password": "secret"}` or `api_key: secret`, R17#11).
    let mut i = 0;
    while i + 2 < tokens.len() {
        if (tokens[i].eq_ignore_ascii_case("bearer") || tokens[i].eq_ignore_ascii_case("basic"))
            && tokens[i + 1].bytes().all(|b| b.is_ascii_whitespace())
            && tokens[i + 2].len() >= 10
        {
            "[REDACTED]".clone_into(&mut tokens[i + 2]);
            i += 3;
            continue;
        }
        if let Some(key) = tokens[i]
            .strip_suffix(':')
            .or_else(|| tokens[i].strip_suffix('='))
            && is_sensitive_param_name(key)
            && !tokens[i + 1].is_empty()
            && tokens[i + 1].bytes().all(|b| b == b' ' || b == b'\t')
        {
            let val_tok = &tokens[i + 2];
            let trimmed_v = val_tok.trim_matches(['"', '\'', ',', ';', '}', ']', ')']);
            if !trimmed_v.is_empty() && !matches!(trimmed_v, "{" | "[" | "null" | "true" | "false")
            {
                let lead_quote = if val_tok.starts_with('"') { "\"" } else { "" };
                let suffix: String = val_tok
                    .chars()
                    .rev()
                    .take_while(|c| matches!(c, '"' | '\'' | ',' | ';' | '}' | ']' | ')'))
                    .collect::<Vec<_>>()
                    .into_iter()
                    .rev()
                    .collect();
                tokens[i + 2] = format!("{lead_quote}[REDACTED]{suffix}");
                i += 3;
                continue;
            }
        }
        i += 1;
    }

    tokens.concat()
}

fn redact_token(tok: &str) -> String {
    if tok.contains("://") {
        let stripped = strip_url_userinfo(tok);
        if stripped != tok {
            return stripped;
        }
    }
    let trimmed = tok.trim_matches(|c| matches!(c, '"' | '\'' | ',' | ';' | ')' | '('));
    for prefix in [
        "sk-",
        "ghp_",
        "gho_",
        "ghu_",
        "ghs_",
        "github_pat_",
        "xoxb-",
        "xoxp-",
        "AKIA",
    ] {
        if trimmed.starts_with(prefix) && trimmed.len() >= prefix.len() + 12 {
            return "[REDACTED]".to_owned();
        }
    }
    if tok.contains('?') || (tok.contains('&') && tok.contains('=')) {
        let redacted = redact_query_params_in_token(tok);
        if redacted != tok {
            return redacted;
        }
    }
    if let Some((key, val)) = tok.split_once('=').or_else(|| tok.split_once(':'))
        && is_sensitive_param_name(key)
        && val
            .trim_matches(|c| matches!(c, '"' | '\'' | ',' | ';'))
            .len()
            >= 6
    {
        let sep = if tok.contains('=') { '=' } else { ':' };
        return format!("{key}{sep}[REDACTED]");
    }
    tok.to_owned()
}

fn is_sensitive_param_name(raw: &str) -> bool {
    let decoded = percent_decode_ascii_lossy(raw);
    let lower = decoded.to_ascii_lowercase();
    [
        "token",
        "secret",
        "password",
        "passwd",
        "api_key",
        "apikey",
        "api-key",
        "authorization",
        "credential",
        "signature",
        "sig",
        "cookie",
        "session",
        "x-api-key",
    ]
    .iter()
    .any(|needle| lower.contains(needle))
}

fn percent_decode_ascii_lossy(raw: &str) -> String {
    let bytes = raw.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%'
            && i + 2 < bytes.len()
            && let (Some(hi), Some(lo)) = (hex_nibble(bytes[i + 1]), hex_nibble(bytes[i + 2]))
        {
            out.push((hi << 4) | lo);
            i += 3;
            continue;
        }
        out.push(bytes[i]);
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

fn hex_nibble(b: u8) -> Option<u8> {
    match b {
        b'0'..=b'9' => Some(b - b'0'),
        b'a'..=b'f' => Some(b - b'a' + 10),
        b'A'..=b'F' => Some(b - b'A' + 10),
        _ => None,
    }
}

/// Redact sensitive URL query parameters anywhere in a token (`?a=1&token=secret#frag`) (R17#40).
fn redact_query_params_in_token(tok: &str) -> String {
    let (before_frag, frag) = match tok.find('#') {
        Some(pos) => (&tok[..pos], &tok[pos..]),
        None => (tok, ""),
    };
    let (prefix, query) = match before_frag.find('?') {
        Some(pos) => (&before_frag[..=pos], &before_frag[pos + 1..]),
        None => ("", before_frag),
    };
    let mut out = String::with_capacity(tok.len());
    out.push_str(prefix);
    let mut first = true;
    for pair in query.split('&') {
        if !first {
            out.push('&');
        }
        first = false;
        if let Some((k, v)) = pair.split_once('=')
            && is_sensitive_param_name(k)
            && !v.starts_with("[REDACTED]")
            && !v
                .trim_matches(|c| matches!(c, '"' | '\'' | ',' | ';' | ')' | ']'))
                .is_empty()
        {
            let trimmed_v = v.trim_end_matches(['"', '\'', ',', ';', ')', ']']);
            let suffix = &v[trimmed_v.len()..];
            out.push_str(k);
            out.push_str("=[REDACTED]");
            out.push_str(suffix);
        } else {
            out.push_str(pair);
        }
    }
    out.push_str(frag);
    out
}

/// Redact a log message body that may contain serialized JSON (including OTLP `kvlistValue`
/// structures) or plain text, running key-aware JSON redaction before falling back to text
/// scrubbing (R16#12, R17#11).
#[must_use]
pub fn redact_structured_str(val: &str) -> String {
    const MAX_JSON_REDACT_BYTES: usize = 2 * 1024 * 1024;
    let trimmed = val.trim();
    let looks_json = (trimmed.starts_with('{') && trimmed.ends_with('}'))
        || (trimmed.starts_with('[') && trimmed.ends_with(']'));
    if looks_json
        && trimmed.len() <= MAX_JSON_REDACT_BYTES
        && let Ok(parsed) = serde_json::from_str::<serde_json::Value>(trimmed)
    {
        let redacted = redact_json_value(&parsed, None);
        if let Ok(serialized) = serde_json::to_string(&redacted) {
            return serialized;
        }
    }
    if val.len() <= MAX_JSON_REDACT_BYTES
        && let (Some(start), Some(end)) = (val.find('{'), val.rfind('}'))
        && start < end
        && let Ok(parsed) = serde_json::from_str::<serde_json::Value>(&val[start..=end])
    {
        let redacted = redact_json_value(&parsed, None);
        if let Ok(serialized) = serde_json::to_string(&redacted) {
            return format!(
                "{}{}{}",
                redact_str(&val[..start]),
                serialized,
                redact_str(&val[end + 1..])
            );
        }
    }
    redact_str(val)
}

/// Storm-protection episode budget: deduplicates repeating alerts within a
/// cooldown window and enforces a hard per-window write cap (e.g. Cloudflare D1 budget).
#[derive(Debug, Clone)]
pub struct EpisodeBudget {
    cooldown_ms: u64,
    window_ms: u64,
    max_writes_per_window: u64,
    window_start_ms: u64,
    window_writes: u64,
    last_sent_ms: HashMap<String, u64>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BudgetDecision {
    Allow,
    Deduplicated,
    QuotaExceeded,
}

impl EpisodeBudget {
    #[must_use]
    pub fn new(cooldown_ms: u64, window_ms: u64, max_writes_per_window: u64) -> Self {
        Self {
            cooldown_ms,
            window_ms: window_ms.max(1),
            max_writes_per_window,
            window_start_ms: 0,
            window_writes: 0,
            last_sent_ms: HashMap::new(),
        }
    }

    /// Check whether `episode_key` is eligible at `now_ms` without consuming budget.
    pub fn check(&mut self, episode_key: &str, now_ms: u64) -> BudgetDecision {
        if now_ms.saturating_sub(self.window_start_ms) >= self.window_ms {
            self.window_start_ms = now_ms;
            self.window_writes = 0;
            self.last_sent_ms
                .retain(|_, ts| now_ms.saturating_sub(*ts) < self.cooldown_ms);
        }
        if let Some(&prev) = self.last_sent_ms.get(episode_key)
            && now_ms.saturating_sub(prev) < self.cooldown_ms
        {
            return BudgetDecision::Deduplicated;
        }
        if self.window_writes >= self.max_writes_per_window {
            return BudgetDecision::QuotaExceeded;
        }
        BudgetDecision::Allow
    }

    /// Commit a delivered alert for `episode_key` at `now_ms`.
    pub fn record(&mut self, episode_key: &str, now_ms: u64) {
        if now_ms.saturating_sub(self.window_start_ms) >= self.window_ms {
            self.window_start_ms = now_ms;
            self.window_writes = 0;
            self.last_sent_ms
                .retain(|_, ts| now_ms.saturating_sub(*ts) < self.cooldown_ms);
        }
        self.window_writes += 1;
        self.last_sent_ms.insert(episode_key.to_owned(), now_ms);
    }

    pub fn admit(&mut self, episode_key: &str, now_ms: u64) -> BudgetDecision {
        let decision = self.check(episode_key, now_ms);
        if decision == BudgetDecision::Allow {
            self.record(episode_key, now_ms);
        }
        decision
    }

    #[must_use]
    pub fn window_writes(&self) -> u64 {
        self.window_writes
    }
}

/// Bounded multi-source query specification.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct QuerySpec {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub from_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub to_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub min_level: Option<Severity>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub service: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub code: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub contains: Option<String>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub field_equals: BTreeMap<String, String>,
    /// Boolean `--filter` expression, evaluated after the simple predicates.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub filter: Option<Filter>,
    #[serde(default = "default_limit")]
    pub limit: usize,
    #[serde(default = "default_max_bytes")]
    pub max_bytes: usize,
}

const fn default_limit() -> usize {
    200
}
const fn default_max_bytes() -> usize {
    256 * 1024
}

impl QuerySpec {
    #[must_use]
    pub fn matches(&self, rec: &Row) -> bool {
        if let Some(from) = self.from_ms
            && rec.ts_ms < from
        {
            return false;
        }
        if let Some(to) = self.to_ms
            && rec.ts_ms > to
        {
            return false;
        }
        if let Some(min_lvl) = self.min_level
            && rec.level < min_lvl
        {
            return false;
        }
        if let Some(svc) = &self.service
            && !service_matches(&rec.service, svc)
        {
            return false;
        }
        if let Some(code) = &self.code
            && rec.code.as_deref() != Some(code.as_str())
        {
            return false;
        }
        if let Some(needle) = &self.contains {
            let needle_lower = needle.to_ascii_lowercase();
            let in_msg = rec.msg.to_ascii_lowercase().contains(&needle_lower);
            let in_code = rec
                .code
                .as_deref()
                .is_some_and(|c| c.to_ascii_lowercase().contains(&needle_lower));
            let in_fields = !in_msg
                && !in_code
                && rec.fields.values().any(|v| {
                    v.as_str()
                        .is_some_and(|s| s.to_ascii_lowercase().contains(&needle_lower))
                });
            if !(in_msg || in_code || in_fields) {
                return false;
            }
        }
        for (k, expected) in &self.field_equals {
            let Some(val) = rec.fields.get(k) else {
                return false;
            };
            let matches = match val {
                Value::String(s) => s == expected,
                other => other.to_string().as_str() == expected.as_str(),
            };
            if !matches {
                return false;
            }
        }
        if let Some(filter) = &self.filter
            && !filter.matches(rec)
        {
            return false;
        }
        true
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SourceStatus {
    Ok,
    Unavailable,
    Error,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SourceAttempt {
    pub name: String,
    pub kind: String,
    pub status: SourceStatus,
    pub records: usize,
    #[serde(default)]
    pub truncated: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

/// How completely a query result covers what was asked.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Coverage {
    /// Nothing is known to be missing (also when a fallback source answered
    /// completely after an earlier source failed).
    Complete,
    /// The source cannot prove completeness (journald, `VictoriaLogs`, command).
    Unverified,
    /// Some input is known to be missing (unreadable files, retention, caps,
    /// failed sources in fan-out).
    Partial,
    /// No source answered.
    Unavailable,
}

impl Coverage {
    /// CLI exit code: `0` complete, `3` partial or unverified, `1` failure.
    #[must_use]
    pub fn exit_code(self) -> i32 {
        match self {
            Self::Complete => 0,
            Self::Unverified | Self::Partial => 3,
            Self::Unavailable => 1,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct QueryResult {
    pub coverage: Coverage,
    /// Why coverage is not complete, or which sources failed before a
    /// fallback answered.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub reasons: Vec<String>,
    pub truncated: bool,
    pub bytes: usize,
    pub sources_tried: Vec<SourceAttempt>,
    pub records: Vec<Row>,
}

/// Self-observability health metrics reported by any `LocalSink`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct SinkHealth {
    pub written_records: u64,
    pub dropped_records: u64,
    pub store_errors: u64,
    pub hot_bytes: u64,
    pub cold_bytes: u64,
    pub segment_count: usize,
    pub oldest_ts_ms: Option<u64>,
    pub newest_ts_ms: Option<u64>,
    pub actual_retention_seconds: u64,
}

/// Extensible local storage port.
pub trait LocalSink {
    type Error;
    /// Write one record with its resource/scope definition.
    fn write(
        &mut self,
        record: &LogRecord,
        definition: Option<&std::sync::Arc<Definition>>,
    ) -> Result<(), Self::Error>;
    fn flush(&mut self) -> Result<(), Self::Error>;
    fn maintain(&mut self, now_ms: u64) -> Result<(), Self::Error>;
    fn health(&self) -> Result<SinkHealth, Self::Error>;
}

/// Extensible read-only log backend port (filesystem, `SQLite`, journald, `VictoriaLogs`, SSH, ...).
pub trait LogSource {
    type Error;
    fn name(&self) -> &str;
    fn kind(&self) -> &'static str;
    fn query(&self, spec: &QuerySpec) -> Result<(Vec<Row>, bool), Self::Error>;
}

/// Match service names treating an optional `.service` systemd unit suffix as equivalent.
#[must_use]
pub fn service_matches(record_service: &str, wanted: &str) -> bool {
    if record_service == wanted {
        return true;
    }
    let norm_rec = record_service
        .strip_suffix(".service")
        .unwrap_or(record_service);
    let norm_want = wanted.strip_suffix(".service").unwrap_or(wanted);
    norm_rec == norm_want
}

/// Zero-dependency RFC 3339 / ISO-8601 UTC/offset timestamp parser returning epoch milliseconds.
#[must_use]
pub fn parse_rfc3339_ms(raw: &str) -> Option<u64> {
    let s = raw.trim();
    if s.len() < 20 {
        return None;
    }
    let bytes = s.as_bytes();
    if bytes[4] != b'-'
        || bytes[7] != b'-'
        || (bytes[10] != b'T' && bytes[10] != b't' && bytes[10] != b' ')
        || bytes[13] != b':'
        || bytes[16] != b':'
    {
        return None;
    }
    let year: i64 = s[0..4].parse().ok()?;
    let month: u32 = s[5..7].parse().ok()?;
    let day: u32 = s[8..10].parse().ok()?;
    let hour: u32 = s[11..13].parse().ok()?;
    let minute: u32 = s[14..16].parse().ok()?;
    let second: u32 = s[17..19].parse().ok()?;
    if !(1..=12).contains(&month)
        || !(1..=31).contains(&day)
        || hour > 23
        || minute > 59
        || second > 60
    {
        return None;
    }

    let mut rest = &s[19..];
    let mut millis: u64 = 0;
    if let Some(after_dot) = rest.strip_prefix('.') {
        let digits_len = after_dot.bytes().take_while(u8::is_ascii_digit).count();
        if digits_len == 0 {
            return None;
        }
        let frac = &after_dot[..digits_len];
        let mut scale = 100_u64;
        for b in frac.bytes().take(3) {
            millis += u64::from(b - b'0') * scale;
            scale /= 10;
        }
        rest = &after_dot[digits_len..];
    }

    let offset_secs: i64 = if rest == "Z" || rest == "z" {
        0
    } else if rest.len() == 6
        && (rest.starts_with('+') || rest.starts_with('-'))
        && rest.as_bytes()[3] == b':'
    {
        let sign: i64 = if rest.starts_with('+') { 1 } else { -1 };
        let oh: i64 = rest[1..3].parse().ok()?;
        let om: i64 = rest[4..6].parse().ok()?;
        if oh > 23 || om > 59 {
            return None;
        }
        sign * (oh * 3600 + om * 60)
    } else {
        return None;
    };

    // Howard Hinnant civil-to-days algorithm (days since 1970-01-01).
    let y = year - i64::from(month <= 2);
    let era = if y >= 0 { y } else { y - 399 } / 400;
    let yoe = (y - era * 400) as u64;
    let m = u64::from(month);
    let d = u64::from(day);
    let doy = (153 * (if m > 2 { m - 3 } else { m + 9 }) + 2) / 5 + d - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    let days = era * 146_097 + doe.cast_signed() - 719_468;
    let secs = days * 86_400 + i64::from(hour) * 3600 + i64::from(minute) * 60 + i64::from(second)
        - offset_secs;
    if secs < 0 {
        return None;
    }
    Some(
        secs.cast_unsigned()
            .saturating_mul(1000)
            .saturating_add(millis),
    )
}

/// Sanitize a `service.name` into a collision-resistant, disjoint single-component slug.
///
/// Only raw, untrimmed lowercase ASCII names (matching `[a-z0-9._-]`, `<= 64` bytes,
/// not starting with `_` or `.`, not ending with `.`) pass through unchanged. Any name
/// with surrounding whitespace, uppercase, punctuation, or leading `_` is encoded under
/// the strictly disjoint `_enc-<prefix>-<16-hex-fnv1a64>` namespace using the raw bytes.
#[must_use]
pub fn sanitize_service_slug(raw: &str) -> String {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return "unknown".into();
    }

    let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
    for b in raw.as_bytes() {
        hash ^= u64::from(*b);
        hash = hash.wrapping_mul(0x0100_0000_01b3);
    }

    // Never embed credential-bearing service names into on-disk directory slugs (#5).
    if redact_str(raw) != raw {
        return format!("_enc-redacted-{hash:016x}");
    }

    let clean_direct = raw.len() <= 64
        && !raw.starts_with('_')
        && !raw.starts_with('.')
        && !raw.ends_with('.')
        && raw.bytes().all(|b| {
            b.is_ascii_lowercase() || b.is_ascii_digit() || matches!(b, b'.' | b'_' | b'-')
        });
    if clean_direct {
        return raw.to_owned();
    }

    let mut prefix = String::with_capacity(42);
    for ch in trimmed.chars() {
        if prefix.len() >= 42 {
            break;
        }
        let lower = ch.to_ascii_lowercase();
        if lower.is_ascii_lowercase() || lower.is_ascii_digit() || matches!(lower, '.' | '_' | '-')
        {
            prefix.push(lower);
        } else {
            prefix.push('_');
        }
    }
    let clean = prefix.trim_matches(|c| c == '.' || c == '_');
    let base = if clean.is_empty() { "svc" } else { clean };
    format!("_enc-{base}-{hash:016x}")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn legacy_row_length_bounds_match_schema() {
        let schema: Value =
            serde_json::from_str(include_str!("../../../../contracts/legacy-row.json")).unwrap();
        let base = serde_json::json!({"ts_ms": 0, "level": "info", "service": "api", "msg": ""});
        let validate = |value: Value| serde_json::from_value::<Row>(value).unwrap().validate();
        for field in ["service", "id", "code", "trace_id"] {
            let max = schema["properties"][field]["maxLength"].as_u64().unwrap() as usize;
            assert_eq!(max, 128);
            for character in ["a", "é"] {
                let mut value = base.clone();
                value[field] = Value::String(character.repeat(max));
                assert_eq!(validate(value.clone()), Ok(()));
                value[field] = Value::String(character.repeat(max + 1));
                assert_eq!(
                    validate(value),
                    Err(ValidationError::FieldTooLong(field, max))
                );
            }
            let mut value = base.clone();
            value[field] = Value::String(String::new());
            if field == "service" {
                assert_eq!(schema["properties"][field]["minLength"], 1);
                assert_eq!(validate(value), Err(ValidationError::EmptyField(field)));
            } else {
                assert_eq!(validate(value.clone()), Ok(()));
                value[field] = Value::Null;
                assert_eq!(validate(value), Ok(()));
            }
        }
        let mut blank = base;
        blank["service"] = Value::String("  ".into());
        assert_eq!(validate(blank), Err(ValidationError::EmptyField("service")));
    }

    #[test]
    fn redacts_secrets_and_url_userinfo() {
        let raw = "auth failed Bearer eyJhbGciOiJIUzI1NiJ9.abc api_key=sk-1234567890abcdef https://alice:s3cr3t@example.com/path";
        let clean = redact_str(raw);
        assert!(!clean.contains("eyJhbGciOiJIUzI1NiJ9"));
        assert!(!clean.contains("sk-1234567890abcdef"));
        assert!(!clean.contains("s3cr3t"));
        assert!(clean.contains("https://[REDACTED]@example.com/path"));
    }

    #[test]
    fn episode_budget_deduplicates_and_enforces_quota() {
        let mut budget = EpisodeBudget::new(60_000, 3_600_000, 2);
        assert_eq!(budget.admit("ep-1", 1000), BudgetDecision::Allow);
        assert_eq!(budget.admit("ep-1", 10_000), BudgetDecision::Deduplicated);
        assert_eq!(budget.admit("ep-2", 15_000), BudgetDecision::Allow);
        assert_eq!(budget.admit("ep-3", 20_000), BudgetDecision::QuotaExceeded);
        assert_eq!(budget.admit("ep-1", 4_000_000), BudgetDecision::Allow);
    }

    #[test]
    fn rfc3339_and_service_matching_work() {
        assert_eq!(parse_rfc3339_ms("1970-01-01T00:00:00Z"), Some(0));
        assert_eq!(
            parse_rfc3339_ms("2026-11-28T13:29:42.905611Z"),
            Some(1_795_872_582_905)
        );
        assert_eq!(
            parse_rfc3339_ms("2026-11-28T21:29:42.5+08:00"),
            Some(1_795_872_582_500)
        );
        assert_eq!(parse_rfc3339_ms("not-a-timestamp"), None);
        assert!(service_matches("billing-worker.service", "billing-worker"));
        assert!(service_matches("billing-worker", "billing-worker.service"));
        assert!(service_matches("gateway.service", "gateway.service"));
        assert!(!service_matches("gateway.service", "billing-worker"));
    }

    #[test]
    fn redact_str_handles_delimited_urls_and_credential_headers() {
        let u = redact_str(r#"connect endpoint="HTTPS://alice:s3cr3t@db.example:5432/app" failed"#);
        assert!(!u.contains("s3cr3t"), "{u}");
        assert!(u.contains("HTTPS://[REDACTED]@db.example:5432/app"), "{u}");

        let hdr = redact_str("Cookie: session=abc123; csrf=xyz\nX-Api-Key: live_secret_999\nOK");
        assert!(!hdr.contains("abc123"), "{hdr}");
        assert!(!hdr.contains("live_secret_999"), "{hdr}");
        assert!(hdr.contains("OK"), "{hdr}");

        assert!(is_sensitive_key("X-Api-Key"));
        assert!(is_sensitive_key("Proxy-Authorization"));
        assert!(is_sensitive_key("set-cookie"));
    }

    #[test]
    fn redact_str_handles_rfc3986_subdelim_userinfo_and_header_continuations() {
        // Standalone & embedded URLs with legal RFC 3986 userinfo sub-delims (`;`, `,`, `)`).
        let standalone = strip_url_userinfo("https://user:p;a,s)s@db.example/v1");
        assert_eq!(standalone, "https://[REDACTED]@db.example/v1");
        let embedded = redact_str("see (https://user:p)ass,1;2@api.example/v2) ok");
        assert!(!embedded.contains("ass"), "{embedded}");
        assert!(
            embedded.contains("https://[REDACTED]@api.example/v2"),
            "{embedded}"
        );
        // Single-quoted URL followed by unrelated email does not cross the closing quote.
        let single_quoted = strip_url_userinfo("'https://example.com','bob@corp.com'");
        assert_eq!(single_quoted, "'https://example.com','bob@corp.com'");

        // Multiline RFC 7230 credential header continuations (space and tab folding).
        let multiline = redact_str(
            "Authorization: part1
  part2_secret
	part3_secret
User-Agent: vela-test",
        );
        assert!(!multiline.contains("part1"), "{multiline}");
        assert!(!multiline.contains("part2_secret"), "{multiline}");
        assert!(!multiline.contains("part3_secret"), "{multiline}");
        assert!(multiline.contains("User-Agent: vela-test"), "{multiline}");

        // R8#2: URL userinfo containing `cookie=` must redact the whole userinfo up to `@`.
        let url_cookie = redact_str("https://alice:prefix!cookie=tail@example.test/path");
        assert!(!url_cookie.contains("alice"), "{url_cookie}");
        assert!(!url_cookie.contains("prefix"), "{url_cookie}");
        assert!(!url_cookie.contains("tail"), "{url_cookie}");
        assert!(
            url_cookie.contains("https://[REDACTED]@example.test/path"),
            "{url_cookie}"
        );

        // R8#3: whitespace-only continuation line must NOT clear `in_credential_header`.
        let ws_cont = redact_str("Authorization: a\n   \n  secret_after_blank\nX-Ok: yes");
        assert!(!ws_cont.contains("secret_after_blank"), "{ws_cont}");
        assert!(ws_cont.contains("X-Ok: yes"), "{ws_cont}");

        // R9#2: single-quoted URL whose password contains an apostrophe must redact up to `@`,
        // while preserving adjacent single-quoted URLs and email addresses.
        let sq_pw = redact_str("'https://alice:p'ass@example.test/v1'");
        assert!(!sq_pw.contains("alice"), "{sq_pw}");
        assert!(!sq_pw.contains("p'ass"), "{sq_pw}");
        assert!(
            sq_pw.contains("'https://[REDACTED]@example.test/v1'"),
            "{sq_pw}"
        );

        let sq_pair = redact_str("'https://example.test:8443/api','bob@corp.test'");
        assert!(
            sq_pair.contains("https://example.test:8443/api"),
            "{sq_pair}"
        );
        assert!(sq_pair.contains("bob@corp.test"), "{sq_pair}");

        // R12#3: ambiguous `'https://user.name:12345','sample@example.test'` (no path, no outer
        // bracket) must fail closed and redact up to `@`.
        let sq_ambig = redact_str("'https://user.name:12345','sample@example.test'");
        assert!(!sq_ambig.contains("12345"), "{sq_ambig}");
        assert!(!sq_ambig.contains("sample@"), "{sq_ambig}");
        assert!(sq_ambig.contains("[REDACTED]@example.test"), "{sq_ambig}");

        // R10#1: password containing `')` before `@` must still redact up to `@`.
        let sq_paren = redact_str("'https://alice:p')ass@example.test/v1'");
        assert!(!sq_paren.contains("alice"), "{sq_paren}");
        assert!(!sq_paren.contains("ass@"), "{sq_paren}");
        assert!(
            sq_paren.contains("'https://[REDACTED]@example.test/v1'"),
            "{sq_paren}"
        );

        let sq_num_paren = redact_str("'https://alice:12345')ass@example.test/v1'");
        assert!(!sq_num_paren.contains("12345"), "{sq_num_paren}");
        assert!(
            sq_num_paren.contains("'https://[REDACTED]@example.test/v1'"),
            "{sq_num_paren}"
        );

        let sq_wrapped = redact_str("('https://example.test:8443'),'bob@corp.test'");
        assert!(
            sq_wrapped.contains("https://example.test:8443"),
            "{sq_wrapped}"
        );
        assert!(sq_wrapped.contains("bob@corp.test"), "{sq_wrapped}");

        // R11#3: single-quoted URL whose password contains `','` after numeric digits must still
        // redact up to `@` instead of mistaking `alice:12345` for `host:port`.
        for raw_url in [
            "'https://alice:12345','sample@example.test/v1'",
            "'https://alice:12345','sample@example.test'",
            "'https://user.name:12345','sample@example.test/v1'",
        ] {
            let scrubbed = redact_str(raw_url);
            assert!(!scrubbed.contains("12345"), "{raw_url} -> {scrubbed}");
            assert!(!scrubbed.contains("sample@"), "{raw_url} -> {scrubbed}");
            assert!(
                scrubbed.contains("[REDACTED]@example.test"),
                "{raw_url} -> {scrubbed}"
            );
        }
    }
    #[test]
    fn round16_url_userinfo_commas_protocol_relative_and_explicit_histogram_extrema() {
        // R16#14 + R16#41: protocol-relative & comma/semicolon userinfo scrubbed linearly.
        let s1 = redact_str("upstream //alice:s3cr,et;pw@proxy.example.com/v1?x=1");
        assert!(!s1.contains("s3cr,et;pw"), "got: {s1}");
        assert!(s1.contains("proxy.example.com/v1"), "got: {s1}");
        let s2 = redact_str("https://bob:p,a;s@api.example.com/ingest");
        assert!(!s2.contains("p,a;s"), "got: {s2}");
        assert!(s2.contains("api.example.com/ingest"), "got: {s2}");

        // R16#39 + R16#40: count-and-sum ExplicitHistogram & extrema-clamped quantile.
        let mut h1 = crate::ExplicitHistogram {
            count: 3,
            sum: Some(30.0),
            min: Some(10.0),
            max: Some(10.0),
            bounds: vec![],
            bucket_counts: vec![],
        };
        let h2 = crate::ExplicitHistogram {
            count: 2,
            sum: Some(20.0),
            min: Some(10.0),
            max: Some(10.0),
            bounds: vec![],
            bucket_counts: vec![],
        };
        assert!(h1.is_valid());
        assert!(h1.merge(&h2));
        assert_eq!(h1.count, 5);
        assert_eq!(h1.sum, Some(50.0));
        assert_eq!(h1.quantile(0.5), Some(10.0));

        // When bounds/buckets are empty and min != max, quantile must return None (not 0.0).
        let h_span = crate::ExplicitHistogram {
            count: 2,
            sum: Some(15.0),
            min: Some(5.0),
            max: Some(10.0),
            bounds: vec![],
            bucket_counts: vec![],
        };
        assert_eq!(h_span.quantile(0.5), None);

        // Bucket interpolation must clamp within observed [min, max].
        let h_clamped = crate::ExplicitHistogram {
            count: 2,
            sum: Some(11.0),
            min: Some(5.0),
            max: Some(6.0),
            bounds: vec![10.0],
            bucket_counts: vec![2, 0],
        };
        let q50 = h_clamped.quantile(0.5).expect("clamped quantile");
        assert!(
            (5.0..=6.0).contains(&q50),
            "expected q50 in [5,6], got {q50}"
        );
    }

    #[test]
    fn round17_redaction_histograms_and_webhook_sanitization() {
        // R17#40: later and percent-encoded URL query params are redacted.
        let red =
            redact_str("https://example.com/a?foo=1&access_token=tok123&api%5Fkey=sec456&bar=2");
        assert!(
            !red.contains("tok123"),
            "later token must be redacted: {red}"
        );
        assert!(
            !red.contains("sec456"),
            "percent-encoded param must be redacted: {red}"
        );
        assert!(red.contains("foo=1") && red.contains("bar=2"));

        // R17#11: JSON-formatted secret string values are redacted before truncation.
        let mut attrs = BTreeMap::new();
        attrs.insert(
            "payload".into(),
            crate::ScalarAttr::String(r#"{"password": "super-secret-pw-99"}"#.into()),
        );
        let ev = crate::WebhookEvent {
            event_id: "01234567-89ab-cdef-0123-456789abcdef".into(),
            kind: crate::WebhookKind::Alert,
            state: crate::AlertState::Firing,
            severity: crate::AlertSeverity::Error,
            occurred_at: "2026-01-01T00:00:00Z".into(),
            machine: "node-a".into(),
            service: "svc".into(),
            event_name: Some("log.alert".into()),
            episode_key: "ep-1".into(),
            summary: r#"failed: {"password": "summary-secret-42"}"#.into(),
            generation: None,
            tier: None,
            routing_hints: BTreeMap::new(),
            suggested_queries: Vec::new(),
            attributes: attrs,
            evidence_ref: crate::EvidenceRef {
                machine: "node-a".into(),
                service: "svc".into(),
                service_redacted: false,
                from: "2026-01-01T00:00:00Z".into(),
                to: "2026-01-01T00:01:00Z".into(),
                trace_id: None,
                hints: vec![crate::EvidenceHint {
                    kind: crate::EvidenceHintKind::LogFs,
                    locator: "/var/lib/vela/logs/svc".into(),
                }],
            },
        }
        .sanitized(crate::MAX_WEBHOOK_PAYLOAD_BYTES)
        .expect("sanitize webhook event");
        assert!(!ev.summary.contains("summary-secret-42"));
        match &ev.attributes["payload"] {
            crate::ScalarAttr::String(v) => assert!(!v.contains("super-secret-pw-99")),
            other => panic!("expected string attr, got {other:?}"),
        }

        // R17#31: ExplicitHistogram::merge fails without mutating self on sum overflow.
        let mut h1 = crate::ExplicitHistogram {
            count: 1,
            sum: Some(f64::MAX),
            min: Some(1.0),
            max: Some(10.0),
            bounds: vec![10.0],
            bucket_counts: vec![1, 0],
        };
        let h2 = crate::ExplicitHistogram {
            count: 2,
            sum: Some(f64::MAX),
            min: Some(0.5),
            max: Some(20.0),
            bounds: vec![10.0],
            bucket_counts: vec![1, 1],
        };
        let orig = h1.clone();
        assert!(!h1.merge(&h2));
        assert_eq!(h1, orig);

        // R17#32: ExplicitHistogram::quantile stays finite across extreme opposite-sign bounds.
        let wide = crate::ExplicitHistogram {
            count: 2,
            sum: Some(0.0),
            min: Some(-1e308),
            max: Some(1e308),
            bounds: vec![-1e308, 1e308],
            bucket_counts: vec![0, 2, 0],
        };
        assert!(wide.quantile(0.5).is_some_and(f64::is_finite));

        // R17#33: ExpHistogram::relative_error stays finite at scale -10.
        let eh = crate::ExpHistogram {
            scale: -10,
            count: 1,
            zero_count: 0,
            zero_threshold: 0.0,
            positive: crate::Buckets {
                offset: 0,
                bucket_counts: vec![1],
            },
            negative: crate::Buckets::default(),
            sum: f64::NAN,
            min: f64::NAN,
            max: f64::NAN,
        };
        assert!(eh.relative_error().is_finite());
    }
}
pub mod artifact;
