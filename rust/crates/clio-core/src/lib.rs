//! Clio core contracts, validation, secret redaction, storm budgets, D1 chunked
//! rotation helpers, and backend-neutral observability ports.
//!
//! This crate intentionally performs no filesystem or network I/O and compiles
//! cleanly to `wasm32-unknown-unknown` for edge runtimes such as Cloudflare Workers.

mod filter;
mod metrics;
mod record_v2;

pub use filter::{Filter, FilterError};
pub use metrics::{Buckets, DataPoint, ExpHistogram, Number, PointValue};
pub use record_v2::{
    Definition, Line, LineDecoder, MAX_FILE_DEFS, RecordV2, V1AsV2, classify, severity_from_number,
    severity_number,
};

use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::{BTreeMap, HashMap};
use thiserror::Error;

pub const CONTRACT_VERSION: u8 = 1;
pub const DEFAULT_MAX_EVENT_BYTES: usize = 4096;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub enum Tier {
    /// Local-only full logs and process traces (zero cloud egress).
    L0,
    /// Low-cardinality aggregated metrics (pre-computed at edge/client).
    L1,
    /// Important state transitions and audit summaries (quiet in edge/cloud).
    L2,
    /// Critical faults requiring AI triage or immediate human escalation.
    L3,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Kind {
    Alert,
    Incident,
    Change,
    Deployment,
    Digest,
    Health,
}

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

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TriagePolicy {
    #[default]
    None,
    AiFirst,
    HumanDirect,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Action {
    pub label: String,
    pub url: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EvidenceHint {
    pub kind: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub locator: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub query: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EvidenceRef {
    pub machine: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub service: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub unit: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub evidence_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub scope: Option<String>,
    pub window_ms: [u64; 2],
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub hints: Vec<EvidenceHint>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Event {
    pub version: u8,
    pub id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub episode_key: Option<String>,
    pub source: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub machine: Option<String>,
    pub tier: Tier,
    pub kind: Kind,
    pub severity: Severity,
    #[serde(default)]
    pub triage_policy: TriagePolicy,
    pub title: String,
    pub body: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target_url: Option<String>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub labels: BTreeMap<String, String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub actions: Vec<Action>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub evidence_ref: Option<EvidenceRef>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub attrs: BTreeMap<String, Value>,
    pub created_at: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum VerdictKind {
    ResolvedByAi,
    SuppressNoise,
    EscalateHuman,
    NeedsApproval,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Verdict {
    pub version: u8,
    pub episode_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub dispatch_id: Option<String>,
    pub verdict: VerdictKind,
    pub summary: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub actions_taken: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub recommended_next_step: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session_url: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub sources_checked: Vec<String>,
    pub created_at: String,
}

/// Compact local log line stored in Clio segmented NDJSON/zstd files.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Record {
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
    #[error("unsupported contract version: expected {CONTRACT_VERSION}, got {0}")]
    UnsupportedVersion(u8),
    #[error("field `{0}` must be non-empty")]
    EmptyField(&'static str),
    #[error("field `{0}` exceeds max length {1}")]
    FieldTooLong(&'static str, usize),
    #[error("evidence_ref window_ms start ({0}) must be <= end ({1})")]
    InvalidWindow(u64, u64),
    #[error("url field `{0}` must use http:// or https://")]
    InvalidUrl(&'static str),
    #[error("too many items in `{0}` (max {1})")]
    TooManyItems(&'static str, usize),
}

fn check_non_empty(name: &'static str, value: &str, max_len: usize) -> Result<(), ValidationError> {
    let trimmed = value.trim();
    if trimmed.is_empty() {
        return Err(ValidationError::EmptyField(name));
    }
    if value.len() > max_len {
        return Err(ValidationError::FieldTooLong(name, max_len));
    }
    Ok(())
}

fn check_http_url(name: &'static str, url: &str) -> Result<(), ValidationError> {
    if !(url.starts_with("https://") || url.starts_with("http://")) {
        return Err(ValidationError::InvalidUrl(name));
    }
    if url.len() > 1024 {
        return Err(ValidationError::FieldTooLong(name, 1024));
    }
    Ok(())
}

impl EvidenceRef {
    pub fn validate(&self) -> Result<(), ValidationError> {
        check_non_empty("evidence_ref.machine", &self.machine, 128)?;
        if self.window_ms[0] > self.window_ms[1] {
            return Err(ValidationError::InvalidWindow(
                self.window_ms[0],
                self.window_ms[1],
            ));
        }
        if self.hints.len() > 16 {
            return Err(ValidationError::TooManyItems("evidence_ref.hints", 16));
        }
        for hint in &self.hints {
            check_non_empty("evidence_ref.hints[].kind", &hint.kind, 64)?;
        }
        Ok(())
    }
}

impl Event {
    pub fn validate(&self) -> Result<(), ValidationError> {
        if self.version != CONTRACT_VERSION {
            return Err(ValidationError::UnsupportedVersion(self.version));
        }
        check_non_empty("id", &self.id, 128)?;
        if self.id.len() < 8 {
            return Err(ValidationError::EmptyField("id"));
        }
        check_non_empty("source", &self.source, 128)?;
        check_non_empty("title", &self.title, 256)?;
        check_non_empty("body", &self.body, 4096)?;
        check_non_empty("created_at", &self.created_at, 64)?;
        if let Some(ep) = &self.episode_key
            && ep.len() > 256
        {
            return Err(ValidationError::FieldTooLong("episode_key", 256));
        }
        if let Some(url) = &self.target_url {
            check_http_url("target_url", url)?;
        }
        if self.actions.len() > 8 {
            return Err(ValidationError::TooManyItems("actions", 8));
        }
        for action in &self.actions {
            check_non_empty("actions[].label", &action.label, 64)?;
            check_http_url("actions[].url", &action.url)?;
        }
        if let Some(ev) = &self.evidence_ref {
            ev.validate()?;
        }
        Ok(())
    }

    /// Return a sanitized copy with common credentials/tokens redacted and body
    /// bounded to `max_body_bytes`.
    #[must_use]
    pub fn sanitized(&self, max_body_bytes: usize) -> Self {
        let mut copy = self.clone();
        copy.title = truncate_utf8(&redact_str(&copy.title), 256);
        copy.body = truncate_utf8(&redact_str(&copy.body), max_body_bytes.min(4096));
        if let Some(url) = &copy.target_url {
            copy.target_url = Some(strip_url_userinfo(url));
        }
        for action in &mut copy.actions {
            action.url = strip_url_userinfo(&action.url);
        }
        for value in copy.labels.values_mut() {
            *value = truncate_utf8(&redact_str(value), 256);
        }
        copy
    }
}

impl Verdict {
    pub fn validate(&self) -> Result<(), ValidationError> {
        if self.version != CONTRACT_VERSION {
            return Err(ValidationError::UnsupportedVersion(self.version));
        }
        check_non_empty("episode_id", &self.episode_id, 128)?;
        check_non_empty("summary", &self.summary, 2048)?;
        check_non_empty("created_at", &self.created_at, 64)?;
        if let Some(url) = &self.session_url {
            check_http_url("session_url", url)?;
        }
        Ok(())
    }
}

impl Record {
    pub fn validate(&self) -> Result<(), ValidationError> {
        check_non_empty("service", &self.service, 128)?;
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
pub fn strip_url_userinfo(url: &str) -> String {
    for scheme in ["https://", "http://"] {
        if let Some(rest) = url.strip_prefix(scheme) {
            let authority_end = rest.find(['/', '?', '#']).unwrap_or(rest.len());
            let authority = &rest[..authority_end];
            if let Some(at_pos) = authority.rfind('@') {
                return format!("{scheme}[REDACTED]@{}", &rest[at_pos + 1..]);
            }
        }
    }
    url.to_owned()
}

/// Fast, allocation-light, regex-free secret redactor suitable for hot paths and WASM.
#[must_use]
pub fn redact_str(input: &str) -> String {
    let mut tokens = Vec::new();
    let mut idx = 0;
    let bytes = input.as_bytes();
    while idx < bytes.len() {
        let ws_start = idx;
        while idx < bytes.len() && bytes[idx].is_ascii_whitespace() {
            idx += 1;
        }
        if idx > ws_start {
            tokens.push(input[ws_start..idx].to_owned());
        }
        let tok_start = idx;
        while idx < bytes.len() && !bytes[idx].is_ascii_whitespace() {
            idx += 1;
        }
        if idx > tok_start {
            tokens.push(redact_token(&input[tok_start..idx]));
        }
    }

    // Handle `Bearer <token>` pairs.
    let mut i = 0;
    while i + 2 < tokens.len() {
        if tokens[i].eq_ignore_ascii_case("bearer")
            && tokens[i + 1].bytes().all(|b| b.is_ascii_whitespace())
            && tokens[i + 2].len() >= 10
        {
            "[REDACTED]".clone_into(&mut tokens[i + 2]);
            i += 3;
            continue;
        }
        i += 1;
    }

    tokens.concat()
}

fn redact_token(tok: &str) -> String {
    if tok.starts_with("http://") || tok.starts_with("https://") {
        return strip_url_userinfo(tok);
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
    if let Some((key, val)) = tok.split_once('=').or_else(|| tok.split_once(':')) {
        let lower = key.to_ascii_lowercase();
        let sensitive = [
            "token",
            "secret",
            "password",
            "passwd",
            "api_key",
            "apikey",
            "authorization",
        ]
        .iter()
        .any(|needle| lower.contains(needle));
        if sensitive
            && val
                .trim_matches(|c| matches!(c, '"' | '\'' | ',' | ';'))
                .len()
                >= 6
        {
            let sep = if tok.contains('=') { '=' } else { ':' };
            return format!("{key}{sep}[REDACTED]");
        }
    }
    tok.to_owned()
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

    pub fn admit(&mut self, episode_key: &str, now_ms: u64) -> BudgetDecision {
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
        self.window_writes += 1;
        self.last_sent_ms.insert(episode_key.to_owned(), now_ms);
        BudgetDecision::Allow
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
    pub fn matches(&self, rec: &Record) -> bool {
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

/// Version marker of the query JSON output.
pub const QUERY_OUTPUT_VERSION: u8 = 2;

const fn query_output_version() -> u8 {
    QUERY_OUTPUT_VERSION
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct QueryResult {
    #[serde(default = "query_output_version")]
    pub clio_output: u8,
    pub coverage: Coverage,
    /// Why coverage is not complete, or which sources failed before a
    /// fallback answered.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub reasons: Vec<String>,
    pub truncated: bool,
    pub bytes: usize,
    pub sources_tried: Vec<SourceAttempt>,
    pub records: Vec<Record>,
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
    fn write_record(&mut self, record: &Record) -> Result<(), Self::Error>;
    fn flush(&mut self) -> Result<(), Self::Error>;
    fn maintain(&mut self, now_ms: u64) -> Result<(), Self::Error>;
    fn health(&self) -> Result<SinkHealth, Self::Error>;
}

/// Extensible read-only log backend port (filesystem, `SQLite`, journald, `VictoriaLogs`, SSH, ...).
pub trait LogSource {
    type Error;
    fn name(&self) -> &str;
    fn kind(&self) -> &'static str;
    fn query(&self, spec: &QuerySpec) -> Result<(Vec<Record>, bool), Self::Error>;
}

/// Extensible outbound event transport port (HTTP webhook, Service Binding, Unix socket, ...).
pub trait EventTransport {
    type Error;
    fn send_event(&self, event: &Event) -> Result<(), Self::Error>;
}

/// Stateless plan for bounded Cloudflare D1 (or `SQLite`) chunked retention cleanup.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct D1RotatePlan {
    pub table: String,
    pub ts_column: String,
    pub cutoff_ms: u64,
    pub batch_size: u64,
    pub max_batches: u32,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct D1RotateReport {
    pub table: String,
    pub deleted_rows: u64,
    pub batches_run: u32,
    pub has_more: bool,
}

impl D1RotatePlan {
    /// Validate identifiers and return the safe parameterized SQLite/D1 chunked delete SQL.
    /// Bind `?1 = cutoff_ms`, `?2 = batch_size`.
    pub fn chunk_delete_sql(&self) -> Result<String, ValidationError> {
        let valid_ident = |s: &str| {
            !s.is_empty()
                && s.len() <= 64
                && s.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_')
                && !s.as_bytes()[0].is_ascii_digit()
        };
        if !valid_ident(&self.table) {
            return Err(ValidationError::EmptyField("table"));
        }
        if !valid_ident(&self.ts_column) {
            return Err(ValidationError::EmptyField("ts_column"));
        }
        Ok(format!(
            "DELETE FROM {} WHERE rowid IN (SELECT rowid FROM {} WHERE {} < ?1 ORDER BY {} ASC LIMIT ?2)",
            self.table, self.table, self.ts_column, self.ts_column
        ))
    }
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn validates_shared_fixtures() {
        let valid_event: Event = serde_json::from_str(include_str!(
            "../../../../contracts/fixtures/valid-event-critical.json"
        ))
        .expect("parse valid event");
        assert_eq!(valid_event.validate(), Ok(()));
        assert_eq!(valid_event.tier, Tier::L3);
        assert_eq!(valid_event.triage_policy, TriagePolicy::AiFirst);

        let invalid_event: Event = serde_json::from_str(include_str!(
            "../../../../contracts/fixtures/invalid-event-empty-title.json"
        ))
        .expect("parse invalid event");
        assert_eq!(
            invalid_event.validate(),
            Err(ValidationError::EmptyField("title"))
        );

        let valid_verdict: Verdict = serde_json::from_str(include_str!(
            "../../../../contracts/fixtures/valid-verdict.json"
        ))
        .expect("parse verdict");
        assert_eq!(valid_verdict.validate(), Ok(()));
        assert_eq!(valid_verdict.verdict, VerdictKind::EscalateHuman);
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
    fn d1_rotate_sql_rejects_injection() {
        let ok = D1RotatePlan {
            table: "provider_calls".into(),
            ts_column: "created_at_ms".into(),
            cutoff_ms: 100,
            batch_size: 500,
            max_batches: 10,
        };
        assert!(ok.chunk_delete_sql().is_ok());
        let bad = D1RotatePlan {
            table: "events; DROP TABLE users".into(),
            ts_column: "ts".into(),
            cutoff_ms: 100,
            batch_size: 500,
            max_batches: 10,
        };
        assert!(bad.chunk_delete_sql().is_err());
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
}
