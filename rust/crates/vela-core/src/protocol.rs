//! Canonical `QueryV1` / `ResultV1` protocol, deterministic federation merge,
//! application health derivation, and quota admission hooks.
//!
//! Zero filesystem or network I/O; compiles identically to native Rust and
//! `wasm32-unknown-unknown`.

use crate::diagnostics::Sha256Digest;
use crate::{Coverage, ExpHistogram, Row, Severity, SuggestedQueryRef, ValidationError};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use std::collections::{BTreeMap, BTreeSet};

pub const PROTOCOL_VERSION: u8 = 1;
pub const DEFAULT_DEADLINE_MS: u32 = 3_000;
pub const DEFAULT_MAX_TARGETS: u16 = 32;
pub const DEFAULT_MAX_ROWS: u32 = 50;
pub const DEFAULT_MAX_BYTES: u32 = 16_384;
pub const HARD_MAX_RESULT_BYTES: u32 = 4_194_304;
pub const DEFAULT_MAX_GROUPS: u32 = 1_024;
pub const MAX_TRACE_BFS_HOPS: u8 = 3;
pub const MAX_TRACE_BFS_TARGETS: usize = 16;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OutputEncoding {
    #[default]
    Objects,
    Rows,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum QueryDepth {
    #[default]
    Summary,
    Evidence,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Resolution {
    L0,
    L1,
    L2,
    Mixed,
}

/// Optional provenance marker distinguishing operational estimates from
/// platform-metered or authoritative billing/reconciled figures.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DataAuthority {
    Estimated,
    Metered,
    Authoritative,
}

/// UTC half-open time interval `[from_ms, to_ms)`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TimeRange {
    pub from_ms: u64,
    pub to_ms: u64,
}

impl TimeRange {
    pub fn validate(self) -> Result<(), ValidationError> {
        if self.from_ms >= self.to_ms {
            return Err(ValidationError::InvalidWindow(self.from_ms, self.to_ms));
        }
        Ok(())
    }

    /// Translate half-open `[from_ms, to_ms)` into inclusive millisecond bounds
    /// `[from_ms, to_ms - 1]` for local `QuerySpec` scanners so adjacent windows
    /// never double-count events on `to_ms`.
    pub fn to_inclusive_ms(self) -> Result<(u64, u64), ValidationError> {
        self.validate()?;
        Ok((self.from_ms, self.to_ms - 1))
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", tag = "mode")]
pub enum TargetSelector {
    #[default]
    Local,
    Ids {
        ids: Vec<String>,
    },
    Group {
        name: String,
    },
}

impl TargetSelector {
    pub fn validate(&self) -> Result<(), ValidationError> {
        match self {
            Self::Local => Ok(()),
            Self::Ids { ids } => {
                if ids.is_empty() {
                    return Err(ValidationError::EmptyField("targets.ids"));
                }
                if ids.len() > usize::from(DEFAULT_MAX_TARGETS) * 4 {
                    return Err(ValidationError::TooManyItems(
                        "targets.ids",
                        usize::from(DEFAULT_MAX_TARGETS) * 4,
                    ));
                }
                for id in ids {
                    crate::check_non_empty("targets.ids[]", id, 128)?;
                }
                Ok(())
            }
            Self::Group { name } => crate::check_non_empty("targets.group", name, 128),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct QueryBudget {
    #[serde(default = "default_deadline_ms")]
    pub deadline_ms: u32,
    #[serde(default = "default_max_targets")]
    pub max_targets: u16,
    #[serde(default = "default_max_rows")]
    pub max_rows: u32,
    #[serde(default = "default_max_bytes")]
    pub max_bytes: u32,
    #[serde(default = "default_max_groups")]
    pub max_groups: u32,
}

const fn default_deadline_ms() -> u32 {
    DEFAULT_DEADLINE_MS
}
const fn default_max_targets() -> u16 {
    DEFAULT_MAX_TARGETS
}
const fn default_max_rows() -> u32 {
    DEFAULT_MAX_ROWS
}
const fn default_max_bytes() -> u32 {
    DEFAULT_MAX_BYTES
}
const fn default_max_groups() -> u32 {
    DEFAULT_MAX_GROUPS
}

impl Default for QueryBudget {
    fn default() -> Self {
        Self {
            deadline_ms: DEFAULT_DEADLINE_MS,
            max_targets: DEFAULT_MAX_TARGETS,
            max_rows: DEFAULT_MAX_ROWS,
            max_bytes: DEFAULT_MAX_BYTES,
            max_groups: DEFAULT_MAX_GROUPS,
        }
    }
}

impl QueryBudget {
    /// Intersect caller budget with coordinator / target policy limits.
    #[must_use]
    pub fn intersect(self, cap: Self) -> Self {
        Self {
            deadline_ms: self.deadline_ms.min(cap.deadline_ms).max(100),
            max_targets: self.max_targets.min(cap.max_targets).max(1),
            max_rows: self.max_rows.min(cap.max_rows).max(1),
            max_bytes: self
                .max_bytes
                .min(cap.max_bytes)
                .clamp(256, HARD_MAX_RESULT_BYTES),
            max_groups: self.max_groups.min(cap.max_groups).max(1),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "op")]
pub enum OperationV1 {
    #[serde(rename = "plan")]
    Plan {
        plan: Value,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        signal: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        service: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        min_level: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        contains: Option<String>,
    },
    #[serde(rename = "status")]
    Status {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        service: Option<String>,
    },
    #[serde(rename = "logs")]
    Logs {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        service: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        level: Option<Severity>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        contains: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        filter: Option<String>,
    },
    #[serde(rename = "aggregate")]
    Aggregate {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        service: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        group_by: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        bucket_ms: Option<u64>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        metric_field: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        filter: Option<String>,
    },
    #[serde(rename = "metrics")]
    Metrics {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        query: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        metric: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        service: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        step_ms: Option<u64>,
    },
    #[serde(rename = "trace")]
    Trace {
        trace_id: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        cursor: Option<String>,
    },
    #[serde(rename = "records")]
    Records {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        service: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        filter: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        select: Option<Vec<String>>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        include_body: Option<bool>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        include_definition: Option<bool>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        cursor: Option<String>,
    },
    #[serde(rename = "errors.top")]
    ErrorsTop {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        service: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        release: Option<String>,
        #[serde(default = "default_top_k")]
        limit: u32,
        #[serde(default)]
        include_handled: bool,
    },
    #[serde(rename = "errors.show")]
    ErrorsShow {
        group: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        service: Option<String>,
    },
    #[serde(rename = "errors.compare")]
    ErrorsCompare {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        service: Option<String>,
        release: String,
        against: String,
        #[serde(default = "default_top_k")]
        limit: u32,
    },
    #[serde(rename = "slow.top")]
    SlowTop {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        service: Option<String>,
        #[serde(default = "default_slow_threshold_ms")]
        threshold_ms: u64,
        #[serde(default = "default_top_k")]
        limit: u32,
    },
    #[serde(rename = "slow.show")]
    SlowShow { trace_id: String },
    #[serde(rename = "perf.compare")]
    PerfCompare {
        service: String,
        release: String,
        against: String,
        #[serde(default = "default_min_samples")]
        min_samples: u64,
    },
    #[serde(rename = "job")]
    Job { id: String },
    #[serde(rename = "episodes")]
    Episodes {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        service: Option<String>,
        #[serde(default)]
        open_only: bool,
    },
}

const fn default_top_k() -> u32 {
    10
}
const fn default_slow_threshold_ms() -> u64 {
    1_000
}
const fn default_min_samples() -> u64 {
    30
}

pub const RECORD_COLUMNS: &[&str] = &[
    "origin",
    "time_unix_nano",
    "observed_unix_nano",
    "received_unix_nano",
    "event_name",
    "trace_id",
    "span_id",
    "severity",
    "body",
    "definition",
    "attributes",
    "redaction",
];
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, Ord, PartialOrd)]
#[serde(deny_unknown_fields)]
pub struct OriginId {
    pub node_id: String,
    pub stream_id: String,
    pub epoch: String,
    pub generation: String,
    pub ordinal: String,
}
impl OperationV1 {
    #[must_use]
    pub fn record_columns(&self) -> Vec<&str> {
        let Self::Records {
            select,
            include_body,
            include_definition,
            ..
        } = self
        else {
            return vec![];
        };
        let mut cols = select.as_ref().map_or_else(
            || RECORD_COLUMNS.to_vec(),
            |v| v.iter().map(String::as_str).collect(),
        );
        for (name, flag) in [
            ("body", *include_body),
            ("definition", *include_definition),
            ("redaction", Some(true)),
        ] {
            if flag == Some(false) {
                cols.retain(|k| *k != name);
            } else if flag == Some(true) && !cols.contains(&name) {
                cols.push(name);
            }
        }
        cols
    }
    #[must_use]
    pub fn cursor(&self) -> Option<&str> {
        match self {
            Self::Records { cursor, .. } | Self::Trace { cursor, .. } => cursor.as_deref(),
            _ => None,
        }
    }

    #[must_use]
    pub const fn op_name(&self) -> &'static str {
        match self {
            Self::Plan { .. } => "plan",
            Self::Status { .. } => "status",
            Self::Logs { .. } => "logs",
            Self::Aggregate { .. } => "aggregate",
            Self::Metrics { .. } => "metrics",
            Self::Trace { .. } => "trace",
            Self::Records { .. } => "records",
            Self::ErrorsTop { .. } => "errors.top",
            Self::ErrorsShow { .. } => "errors.show",
            Self::ErrorsCompare { .. } => "errors.compare",
            Self::SlowTop { .. } => "slow.top",
            Self::SlowShow { .. } => "slow.show",
            Self::PerfCompare { .. } => "perf.compare",
            Self::Job { .. } => "job",
            Self::Episodes { .. } => "episodes",
        }
    }
}

/// Canonical query IR shared across CLI, remote exec, HTTP, MCP, and `wasm32`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct QueryV1 {
    pub v: u8,
    pub operation: OperationV1,
    #[serde(default)]
    pub targets: TargetSelector,
    pub range: TimeRange,
    #[serde(default)]
    pub depth: QueryDepth,
    #[serde(default)]
    pub budget: QueryBudget,
    #[serde(default)]
    pub encoding: OutputEncoding,
}

impl QueryV1 {
    pub fn validate(&self) -> Result<(), ValidationError> {
        if self.v != PROTOCOL_VERSION {
            return Err(ValidationError::InvalidFormat("v"));
        }
        self.targets.validate()?;
        self.range.validate()?;
        let invalid = ValidationError::InvalidFormat("invalid_argument");
        match &self.operation {
            OperationV1::Plan {
                plan,
                signal,
                service,
                min_level,
                contains,
            } => {
                if !plan.is_object() || plan.to_string().len() > 49152 {
                    return Err(invalid);
                }
                if let Some(sig) = signal
                    && !matches!(sig.as_str(), "all" | "logs" | "traces")
                {
                    return Err(ValidationError::InvalidFormat("operation.signal"));
                }
                if let Some(svc) = service {
                    crate::check_non_empty("operation.service", svc, 256)?;
                }
                if let Some(lvl) = min_level
                    && Severity::parse(lvl).is_none()
                {
                    return Err(ValidationError::InvalidFormat("operation.min_level"));
                }
                if let Some(c) = contains {
                    crate::check_non_empty("operation.contains", c, 1024)?;
                }
            }
            OperationV1::Metrics { query, step_ms, .. } => {
                if let Some(expr) = query {
                    crate::check_non_empty("operation.query", expr, 16_384)?;
                }
                if step_ms == &Some(0) {
                    return Err(ValidationError::InvalidFormat("operation.step_ms"));
                }
            }
            OperationV1::Records {
                select,
                include_body,
                include_definition,
                ..
            } => {
                let bad = ValidationError::InvalidFormat("invalid_argument");
                if let Some(paths) = select {
                    let mut unique = BTreeSet::new();
                    if paths.len() > 32 {
                        return Err(bad);
                    }
                    for p in paths {
                        let def = p == "definition"
                            || p.starts_with("resource.")
                            || p.starts_with("scope.");
                        let dynamic = p.split_once('.').is_some_and(|(root, key)| {
                            matches!(root, "attributes" | "scope" | "resource")
                                && key.strip_suffix(".*").unwrap_or(key).split('.').all(|k| {
                                    !k.is_empty()
                                        && !k.contains(['*', '[', ']', '$', '(', ')'])
                                        && !k.chars().any(char::is_control)
                                })
                        });
                        if p.len() > 128
                            || !unique.insert(p.as_str())
                            || (!dynamic && !RECORD_COLUMNS.contains(&p.as_str()))
                            || p == "attributes"
                            || p == "body" && *include_body == Some(false)
                            || def && *include_definition == Some(false)
                        {
                            return Err(bad);
                        }
                    }
                }
                if self.encoding == OutputEncoding::Rows
                    && self.operation.record_columns().len() > 32
                {
                    return Err(bad);
                }
            }
            OperationV1::Trace { trace_id, .. } | OperationV1::SlowShow { trace_id } => {
                if trace_id.len() != 32
                    || !trace_id
                        .bytes()
                        .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
                {
                    return Err(ValidationError::InvalidFormat("operation.trace_id"));
                }
            }
            OperationV1::Job { id } => crate::check_non_empty("operation.id", id, 128)?,
            OperationV1::ErrorsShow { group, .. } => {
                crate::check_non_empty("operation.group", group, 128)?;
            }
            OperationV1::ErrorsCompare {
                release, against, ..
            }
            | OperationV1::PerfCompare {
                release, against, ..
            } => {
                crate::check_non_empty("operation.release", release, 128)?;
                crate::check_non_empty("operation.against", against, 128)?;
            }
            _ => {}
        }
        Ok(())
    }

    /// Deterministic query hash (`sha256:<64-hex>`) over RFC 8785 canonical JSON.
    pub fn canonical_hash(&self, sha256: Sha256Digest) -> Result<String, ValidationError> {
        let mut value =
            serde_json::to_value(self).map_err(|_| ValidationError::InvalidFormat("query_v1"))?;
        if let Some(op) = value["operation"].as_object_mut() {
            op.remove("cursor");
        }
        let canonical = canonical_jcs_json(&value);
        let digest = sha256(canonical.as_bytes());
        Ok(format!("sha256:{}", hex_lower(&digest)))
    }
}

/// Deterministic RFC 8785 JCS-style canonical JSON serialization (keys sorted
/// lexicographically by UTF-16/ASCII code units, zero whitespace).
#[must_use]
pub fn canonical_jcs_json(value: &Value) -> String {
    let mut out = String::new();
    write_canonical_json(value, &mut out);
    out
}

fn write_canonical_json(value: &Value, out: &mut String) {
    match value {
        Value::Null | Value::Bool(_) | Value::Number(_) | Value::String(_) => {
            if let Ok(s) = serde_json::to_string(value) {
                out.push_str(&s);
            }
        }
        Value::Array(items) => {
            out.push('[');
            for (idx, item) in items.iter().enumerate() {
                if idx > 0 {
                    out.push(',');
                }
                write_canonical_json(item, out);
            }
            out.push(']');
        }
        Value::Object(map) => {
            let mut keys: Vec<&String> = map.keys().collect();
            keys.sort();
            out.push('{');
            for (idx, k) in keys.into_iter().enumerate() {
                if idx > 0 {
                    out.push(',');
                }
                if let Ok(ks) = serde_json::to_string(k) {
                    out.push_str(&ks);
                }
                out.push(':');
                write_canonical_json(&map[k], out);
            }
            out.push('}');
        }
    }
}

fn hex_lower(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(bytes.len() * 2);
    for &b in bytes {
        out.push(HEX[(b >> 4) as usize] as char);
        out.push(HEX[(b & 0x0f) as usize] as char);
    }
    out
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ScopeBasis {
    Explicit,
    Catalog {
        rev: u64,
        as_of_ms: u64,
        stale: bool,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TargetAttempt {
    pub target: String,
    pub via: String,
    pub coverage: Coverage,
    pub resolution: Resolution,
    pub as_of_ms: u64,
    pub latency_ms: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Scope {
    pub basis: ScopeBasis,
    pub expected: u32,
    pub answered: u32,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub missing: Vec<String>,
    pub targets: Vec<TargetAttempt>,
}

#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct NextHandle {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cursor: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub pending: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub suggested: Vec<SuggestedQueryRef>,
}

/// Canonical response envelope ordered by semantic reading priority.
/// Explicitly preserves `false`, `0`, `telemetry_untrusted: true`, and
/// five orthogonal honesty dimensions (`coverage`, `resolution`, `as_of_ms`,
/// `population`, `truncated`).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ResultV1<T> {
    pub v: u8,
    pub op: String,
    pub query_hash: String,
    pub coverage: Coverage,
    pub resolution: Resolution,
    pub as_of_ms: u64,
    pub population: String,
    pub truncated: bool,
    pub telemetry_untrusted: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub authority: Option<DataAuthority>,
    pub scope: Scope,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub reasons: Vec<String>,
    pub data: T,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next: Option<NextHandle>,
}

// ---------------------------------------------------------------------------
// Application health status derivation (unknown != healthy; measurement health
// strictly separated from application health).
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum HealthState {
    Healthy,
    Degraded,
    Unhealthy,
    Unknown,
}

#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct RedSnapshot {
    pub requests: i64,
    pub failures: i64,
    pub rps: f64,
    pub error_ratio: f64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub p95_ms: Option<f64>,
    pub window_ms: u64,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ServiceStatusV1 {
    pub service: String,
    pub node: String,
    pub state: HealthState,
    pub measurement_health: HealthState,
    pub since_ms: u64,
    pub freshness_ms: u64,
    pub coverage: Coverage,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub release: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub red: Option<RedSnapshot>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub open_episodes: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub reasons: Vec<String>,
}

#[derive(Debug, Clone, Copy, Deserialize)]
pub struct StatusInputs {
    pub coverage: Coverage,
    pub freshness_ms: u64,
    pub max_stale_ms: u64,
    pub probe_failed: bool,
    pub critical_episode_open: bool,
    pub warning_episode_open: bool,
    pub error_ratio: Option<f64>,
    pub observed_requests: i64,
}

/// Deterministic status derivation enforcing `unknown != healthy` and separating
/// collector/measurement health from application health.
#[must_use]
pub fn derive_service_status(inputs: StatusInputs) -> (HealthState, HealthState, Vec<String>) {
    let mut reasons = Vec::new();
    let measurement_health = match inputs.coverage {
        Coverage::Unavailable => {
            reasons.push("telemetry_unavailable".into());
            HealthState::Unhealthy
        }
        Coverage::Partial => {
            reasons.push("coverage_partial".into());
            HealthState::Degraded
        }
        Coverage::Unverified => {
            reasons.push("coverage_unverified".into());
            HealthState::Degraded
        }
        Coverage::Complete if inputs.freshness_ms > inputs.max_stale_ms => {
            reasons.push("telemetry_stale".into());
            HealthState::Degraded
        }
        Coverage::Complete => HealthState::Healthy,
    };

    if inputs.critical_episode_open || inputs.probe_failed {
        if inputs.probe_failed {
            reasons.push("probe_failed".into());
        }
        if inputs.critical_episode_open {
            reasons.push("critical_episode_open".into());
        }
        return (HealthState::Unhealthy, measurement_health, reasons);
    }

    if inputs.warning_episode_open {
        reasons.push("warning_episode_open".into());
        return (HealthState::Degraded, measurement_health, reasons);
    }

    if let Some(ratio) = inputs.error_ratio
        && inputs.observed_requests >= 20
        && ratio >= 0.05
    {
        reasons.push("elevated_error_ratio".into());
        return (HealthState::Degraded, measurement_health, reasons);
    }

    if inputs.coverage != Coverage::Complete || inputs.freshness_ms > inputs.max_stale_ms {
        return (HealthState::Unknown, measurement_health, reasons);
    }

    if inputs.observed_requests == 0 && !inputs.probe_failed {
        reasons.push("no_recent_observations".into());
        return (HealthState::Unknown, measurement_health, reasons);
    }

    (HealthState::Healthy, measurement_health, reasons)
}

// ---------------------------------------------------------------------------
// Single-owner read admission (shared by stdio MCP, `vela exec`, SSH, and
// `unix://` leaves before local execution and before federated fan-out).
// ---------------------------------------------------------------------------

/// Read-admission ceiling for one store owner: allowed operations, maximum
/// query window (also bounding Plan `evaluation_ms`), forced redaction, and the
/// budget every admitted query is intersected with. There are no tenant
/// identities; the gate is the same for every read transport.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReadAdmissionPolicy {
    pub max_budget: QueryBudget,
    pub allowed_ops: Option<BTreeSet<String>>,
    pub max_window_ms: Option<u64>,
    pub force_redact: bool,
}

impl Default for ReadAdmissionPolicy {
    fn default() -> Self {
        Self {
            max_budget: QueryBudget {
                deadline_ms: u32::MAX,
                max_targets: u16::MAX,
                max_rows: u32::MAX,
                max_bytes: HARD_MAX_RESULT_BYTES,
                max_groups: u32::MAX,
            },
            allowed_ops: None,
            max_window_ms: None,
            force_redact: true,
        }
    }
}

impl ReadAdmissionPolicy {
    /// Admit `query` and return the effective budget, or the refusal reason.
    pub fn admit(&self, query: &QueryV1) -> Result<QueryBudget, String> {
        let op = query.operation.op_name();
        if let Some(allowed) = &self.allowed_ops
            && !allowed.contains(op)
        {
            return Err(format!("operation `{op}` denied by policy"));
        }
        if let Some(max_win) = self.max_window_ms {
            let win = query.range.to_ms.saturating_sub(query.range.from_ms);
            if win > max_win {
                return Err(format!("window {win}ms exceeds policy cap {max_win}ms"));
            }
            if let OperationV1::Plan { plan, .. } = &query.operation
                && let Some(eval) = plan["evaluation_ms"].as_u64()
                && eval > max_win
            {
                return Err(format!(
                    "plan evaluation_ms {eval} exceeds policy cap {max_win}ms"
                ));
            }
        }
        Ok(query.budget.intersect(self.max_budget))
    }

    /// The tighter of two ceilings, as applied by a coordinator before it fans
    /// a query out to leaves that enforce their own policy again.
    #[must_use]
    pub fn intersect(&self, other: &Self) -> Self {
        let allowed_ops = match (&self.allowed_ops, &other.allowed_ops) {
            (Some(a), Some(b)) => Some(a.intersection(b).cloned().collect()),
            (a, b) => a.clone().or_else(|| b.clone()),
        };
        let max_window_ms = match (self.max_window_ms, other.max_window_ms) {
            (Some(a), Some(b)) => Some(a.min(b)),
            (a, b) => a.or(b),
        };
        Self {
            max_budget: self.max_budget.intersect(other.max_budget),
            allowed_ops,
            max_window_ms,
            force_redact: self.force_redact || other.force_redact,
        }
    }
}

// ---------------------------------------------------------------------------
// Deterministic Federation Merge (shared between native Rust and wasm32)
// ---------------------------------------------------------------------------

/// Combine per-target coverage against `scope.expected` and catalog freshness.
#[must_use]
pub fn combine_federated_coverage(
    attempts: &[TargetAttempt],
    expected: u32,
    stale_catalog: bool,
) -> Coverage {
    if attempts.is_empty() || attempts.iter().all(|a| a.coverage == Coverage::Unavailable) {
        return Coverage::Unavailable;
    }
    let answered = attempts
        .iter()
        .filter(|a| a.coverage != Coverage::Unavailable)
        .count() as u32;
    if answered < expected
        || attempts
            .iter()
            .any(|a| matches!(a.coverage, Coverage::Unavailable | Coverage::Partial))
    {
        return Coverage::Partial;
    }
    if stale_catalog || attempts.iter().any(|a| a.coverage == Coverage::Unverified) {
        return Coverage::Unverified;
    }
    Coverage::Complete
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PartitionIdentity {
    pub node: String,
    pub signal: String,
    pub resolution: Resolution,
    pub range: TimeRange,
    /// Source stream, when the producer reported one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stream_id: Option<String>,
}
impl PartitionIdentity {
    /// Distinct explicit streams never overlap. A partition without a stream
    /// conservatively covers every stream of its node and signal.
    #[must_use]
    pub fn overlaps(&self, other: &Self) -> bool {
        self.node == other.node
            && self.signal == other.signal
            && !matches!((&self.stream_id, &other.stream_id), (Some(a), Some(b)) if a != b)
            && self.range.from_ms < other.range.to_ms
            && other.range.from_ms < self.range.to_ms
    }
}

/// Reject overlapping populations (e.g., an L1 summary and L0 raw rows for the
/// same node, signal, and overlapping time window) so federated queries never
/// silently double-count.
pub fn check_partition_disjointness(
    partitions: &[PartitionIdentity],
) -> Result<(), ValidationError> {
    for (i, a) in partitions.iter().enumerate() {
        for b in &partitions[i + 1..] {
            if a.overlaps(b) {
                return Err(ValidationError::InvalidFormat("overlapping_partition"));
            }
        }
    }
    Ok(())
}

#[derive(Debug, Clone, Deserialize)]
pub struct LogPartition {
    pub node_id: String,
    pub stream_id: String,
    pub rows: Vec<Row>,
    pub discard_max_ts: Option<u64>,
}

#[derive(Debug, Clone, Serialize)]
pub struct MergedLogs {
    pub rows: Vec<Row>,
    pub truncated: bool,
    pub discard_max_ts: Option<u64>,
}

/// Generalize ADR-0004 newest-retained-suffix merge across partitions with
/// deterministic total order `(ts_ms, node_id, stream_id, local_idx)`.
#[must_use]
pub fn merge_log_suffix(
    partitions: Vec<LogPartition>,
    limit: usize,
    max_bytes: usize,
) -> MergedLogs {
    let mut global_discard: Option<u64> = None;
    let mut tagged: Vec<(u64, String, String, usize, Row)> = Vec::new();
    for p in partitions {
        if let Some(d) = p.discard_max_ts {
            global_discard = Some(global_discard.map_or(d, |cur| cur.max(d)));
        }
        for (idx, row) in p.rows.into_iter().enumerate() {
            tagged.push((row.ts_ms, p.node_id.clone(), p.stream_id.clone(), idx, row));
        }
    }
    // Drop rows from other partitions at or below any partition's discard watermark
    // so the returned suffix is never a gapped prefix.
    if let Some(cutoff) = global_discard {
        tagged.retain(|(ts, _, _, _, _)| *ts > cutoff);
    }
    // Sort newest first to retain the bounded suffix, then reverse to ascending.
    tagged.sort_by(|a, b| {
        b.0.cmp(&a.0)
            .then_with(|| b.1.cmp(&a.1))
            .then_with(|| b.2.cmp(&a.2))
            .then_with(|| b.3.cmp(&a.3))
    });
    let mut kept = Vec::new();
    let mut used_bytes = 0usize;
    let mut truncated = global_discard.is_some();
    for (ts, _, _, _, row) in tagged {
        if limit > 0 && kept.len() >= limit {
            truncated = true;
            global_discard = Some(global_discard.map_or(ts, |cur| cur.max(ts)));
            break;
        }
        let row_bytes = serde_json::to_vec(&row).map_or(max_bytes + 1, |v| v.len());
        if max_bytes > 0 && used_bytes.saturating_add(row_bytes) > max_bytes {
            truncated = true;
            global_discard = Some(global_discard.map_or(ts, |cur| cur.max(ts)));
            break;
        }
        used_bytes += row_bytes;
        kept.push(row);
    }
    kept.reverse();
    MergedLogs {
        rows: kept,
        truncated,
        discard_max_ts: global_discard,
    }
}

/// Algebraic aggregate state (exact `i64` counters + compatible exponential
/// histogram so ratios and percentiles are never naively averaged across nodes).
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct AlgebraicPartial {
    pub count: i64,
    pub failures: i64,
    pub sum: f64,
    #[serde(default = "legacy_samples")]
    pub samples: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sum_exact: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub min: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub histogram: Option<ExpHistogram>,
}

fn legacy_samples() -> u64 {
    1
}
impl AlgebraicPartial {
    /// Merge `other` into `self`. Returns `false` if exponential histograms are
    /// incompatible (leaving `self` untouched).
    pub fn merge(&mut self, other: &Self) -> bool {
        if [self, other]
            .iter()
            .any(|p| p.histogram.as_ref().is_some_and(|h| !h.is_valid()))
        {
            return false;
        }
        let merged_hist = match (&self.histogram, &other.histogram) {
            (None, None) => None,
            (Some(a), None) => Some(a.clone()),
            (None, Some(b)) => Some(b.clone()),
            (Some(a), Some(b)) => {
                let mut copy = a.clone();
                if !copy.merge(b) {
                    return false;
                }
                Some(copy)
            }
        };
        let Some(new_count) = self.count.checked_add(other.count) else {
            return false;
        };
        let Some(new_failures) = self.failures.checked_add(other.failures) else {
            return false;
        };
        let Some(samples) = self.samples.checked_add(other.samples) else {
            return false;
        };
        let exact = |p: &Self| {
            if p.samples == 0 {
                Some(0_i128)
            } else {
                p.sum_exact.as_ref()?.parse::<i128>().ok()
            }
        };
        self.sum_exact = exact(self)
            .zip(exact(other))
            .and_then(|(a, b)| a.checked_add(b))
            .map(|x| x.to_string());
        self.samples = samples;
        self.count = new_count;
        self.failures = new_failures;
        self.sum += other.sum;
        self.min = match (self.min, other.min) {
            (Some(a), Some(b)) => Some(a.min(b)),
            (a, b) => a.or(b),
        };
        self.max = match (self.max, other.max) {
            (Some(a), Some(b)) => Some(a.max(b)),
            (a, b) => a.or(b),
        };
        self.histogram = merged_hist;
        true
    }

    /// Relative bucket-width error bound for an `OTel` exponential histogram at
    /// `scale`: `2^(2^-scale) - 1`.
    #[must_use]
    pub fn histogram_rel_error(&self) -> Option<f64> {
        let h = self.histogram.as_ref()?;
        if h.count == 0 {
            return None;
        }
        let step = (-f64::from(h.scale)).exp2();
        Some(step.exp2() - 1.0)
    }
}

#[derive(Debug, Clone, Deserialize)]
pub struct ErrorTopPartition {
    pub node_id: String,
    pub counts: BTreeMap<String, i64>,
    /// Upper bound on any omitted group count from this partition (`0` if exact).
    pub omitted_upper_bound: i64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TopKBoundItem {
    pub group: String,
    pub count_lo: i64,
    pub count_hi: i64,
    pub rank_certain: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MergedTopK {
    pub items: Vec<TopKBoundItem>,
    pub ranking_exact: bool,
    pub unseen_count_upper_bound: i64,
}

/// Merge per-node Top-K error group counts and compute exact `[lo, hi]` count
/// bounds plus `rank_certain` / `unseen_count_upper_bound` so federated Top-K
/// never claims false precision.
#[must_use]
pub fn merge_error_top_k(parts: &[ErrorTopPartition], k: usize) -> MergedTopK {
    let mut keys: BTreeSet<&str> = BTreeSet::new();
    for p in parts {
        for key in p.counts.keys() {
            keys.insert(key.as_str());
        }
    }
    let unseen_upper: i64 = parts
        .iter()
        .map(|p| p.omitted_upper_bound.max(0))
        .fold(0i64, i64::saturating_add);

    let mut candidates: Vec<(String, i64, i64)> = keys
        .into_iter()
        .map(|group| {
            let mut lo = 0i64;
            let mut hi = 0i64;
            for p in parts {
                if let Some(&c) = p.counts.get(group) {
                    lo = lo.saturating_add(c);
                    hi = hi.saturating_add(c);
                } else {
                    hi = hi.saturating_add(p.omitted_upper_bound.max(0));
                }
            }
            (group.to_owned(), lo, hi)
        })
        .collect();

    candidates.sort_by(|a, b| {
        b.1.cmp(&a.1)
            .then_with(|| b.2.cmp(&a.2))
            .then_with(|| a.0.cmp(&b.0))
    });

    let kth_plus_one_hi = candidates
        .get(k)
        .map_or(unseen_upper, |c| c.2.max(unseen_upper));

    let items: Vec<TopKBoundItem> = candidates
        .into_iter()
        .take(k)
        .map(|(group, lo, hi)| TopKBoundItem {
            group,
            count_lo: lo,
            count_hi: hi,
            rank_certain: lo >= kth_plus_one_hi && lo == hi,
        })
        .collect();

    let ranking_exact = unseen_upper == 0 && items.iter().all(|i| i.rank_certain);
    MergedTopK {
        items,
        ranking_exact,
        unseen_count_upper_bound: unseen_upper,
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TraceSpanSummary {
    pub trace_id: String,
    pub span_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent_span_id: Option<String>,
    pub node: String,
    pub service: String,
    pub name: String,
    pub start_ms: u64,
    pub duration_ms: u64,
    pub status: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub peer_service: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct MergedTrace {
    pub spans: Vec<TraceSpanSummary>,
    pub conflicts: Vec<String>,
    pub peer_hints: Vec<String>,
}

/// Merge trace spans across nodes keyed by `(trace_id, span_id)`, recording
/// payload conflicts rather than silently overwriting, and extracting bounded
/// peer service hints for BFS expansion.
#[must_use]
pub fn merge_trace_spans(spans: Vec<TraceSpanSummary>) -> MergedTrace {
    let mut by_key: BTreeMap<(String, String), TraceSpanSummary> = BTreeMap::new();
    let mut conflicts = Vec::new();
    let mut peers = BTreeSet::new();
    for span in spans {
        if let Some(peer) = &span.peer_service
            && !peer.is_empty()
        {
            peers.insert(peer.clone());
        }
        let key = (span.trace_id.clone(), span.span_id.clone());
        if let Some(existing) = by_key.get(&key) {
            if existing.name != span.name
                || existing.duration_ms != span.duration_ms
                || existing.status != span.status
            {
                conflicts.push(format!("span_conflict:{}:{}", key.0, key.1));
            }
        } else {
            by_key.insert(key, span);
        }
    }
    let mut merged: Vec<TraceSpanSummary> = by_key.into_values().collect();
    merged.sort_by(|a, b| {
        a.start_ms
            .cmp(&b.start_ms)
            .then_with(|| a.span_id.cmp(&b.span_id))
    });
    MergedTrace {
        spans: merged,
        conflicts,
        peer_hints: peers.into_iter().take(MAX_TRACE_BFS_TARGETS).collect(),
    }
}

/// Explicit opt-in columnar JSON encoding (`{"cols":[...],"rows":[...]}`).
/// Never auto-switched; invoked only when `QueryV1.encoding == OutputEncoding::Rows`.
#[must_use]
pub fn to_columnar_rows(cols: &[&str], objects: &[Value]) -> Value {
    if cols.len() > 32 || cols.iter().any(|s| s.len() > 128) {
        return Value::Null;
    }
    let col_vals: Vec<Value> = cols
        .iter()
        .map(|c| Value::String((*c).to_owned()))
        .collect();
    let rows: Vec<Value> = objects
        .iter()
        .map(|obj| {
            let row: Vec<Value> = cols
                .iter()
                .map(|c| obj.get(*c).cloned().unwrap_or(Value::Null))
                .collect();
            Value::Array(row)
        })
        .collect();
    let mut out = Map::with_capacity(2);
    out.insert("cols".into(), Value::Array(col_vals));
    out.insert("rows".into(), Value::Array(rows));
    Value::Object(out)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn test_sha256(bytes: &[u8]) -> [u8; 32] {
        // Simple deterministic test digest (production callers supply SHA-256).
        let mut out = [0u8; 32];
        let h = crate::fnv1a64_hex(std::str::from_utf8(bytes).unwrap_or_default());
        for (i, b) in h.as_bytes().iter().take(32).enumerate() {
            out[i] = *b;
        }
        out
    }

    #[test]
    fn query_v1_canonical_hash_and_half_open_bounds() {
        let q = QueryV1 {
            v: 1,
            operation: OperationV1::ErrorsTop {
                service: Some("api".into()),
                release: None,
                limit: 5,
                include_handled: false,
            },
            targets: TargetSelector::Group {
                name: "prod".into(),
            },
            range: TimeRange {
                from_ms: 1_000,
                to_ms: 2_000,
            },
            depth: QueryDepth::Summary,
            budget: QueryBudget::default(),
            encoding: OutputEncoding::Objects,
        };
        assert_eq!(q.validate(), Ok(()));
        assert_eq!(q.range.to_inclusive_ms(), Ok((1_000, 1_999)));
        let h1 = q.canonical_hash(test_sha256).unwrap();
        let h2 = q.canonical_hash(test_sha256).unwrap();
        assert_eq!(h1, h2);
        assert!(h1.starts_with("sha256:"));

        let empty = TimeRange {
            from_ms: 2_000,
            to_ms: 2_000,
        };
        assert!(empty.to_inclusive_ms().is_err());
    }

    #[test]
    fn federated_topk_reports_uncertainty_when_omitted_upper_bound_exists() {
        // Classic distributed Top-K trap: Z has 99+99=198, beating X(100) and Y(100).
        let p1 = ErrorTopPartition {
            node_id: "node-a".into(),
            counts: BTreeMap::from([("X".into(), 100)]),
            omitted_upper_bound: 99,
        };
        let p2 = ErrorTopPartition {
            node_id: "node-b".into(),
            counts: BTreeMap::from([("Y".into(), 100)]),
            omitted_upper_bound: 99,
        };
        let merged = merge_error_top_k(&[p1, p2], 1);
        assert!(!merged.ranking_exact);
        assert_eq!(merged.unseen_count_upper_bound, 198);
        assert!(!merged.items[0].rank_certain);
        assert_eq!(merged.items[0].count_lo, 100);
        assert_eq!(merged.items[0].count_hi, 199);

        // When no partition omits groups, ranking is exact.
        let e1 = ErrorTopPartition {
            node_id: "node-a".into(),
            counts: BTreeMap::from([("X".into(), 100), ("Z".into(), 99)]),
            omitted_upper_bound: 0,
        };
        let e2 = ErrorTopPartition {
            node_id: "node-b".into(),
            counts: BTreeMap::from([("Y".into(), 100), ("Z".into(), 99)]),
            omitted_upper_bound: 0,
        };
        let exact = merge_error_top_k(&[e1, e2], 2);
        assert!(exact.ranking_exact);
        assert_eq!(exact.items[0].group, "Z");
        assert_eq!(exact.items[0].count_lo, 198);
        assert!(exact.items[0].rank_certain);
    }

    #[test]
    fn federated_log_merge_preserves_adr0004_discard_boundary() {
        let mk_row = |ts: u64, msg: &str| Row {
            ts_ms: ts,
            id: None,
            level: Severity::Error,
            service: "api".into(),
            code: None,
            trace_id: None,
            msg: msg.into(),
            vela_service_id: None,
            fields: BTreeMap::new(),
        };
        let merged = merge_log_suffix(
            vec![
                LogPartition {
                    node_id: "node-a".into(),
                    stream_id: "api".into(),
                    rows: vec![mk_row(100, "old-a"), mk_row(300, "new-a")],
                    discard_max_ts: Some(200),
                },
                LogPartition {
                    node_id: "node-b".into(),
                    stream_id: "api".into(),
                    rows: vec![mk_row(150, "old-b"), mk_row(250, "new-b")],
                    discard_max_ts: None,
                },
            ],
            10,
            65_536,
        );
        // Row at ts=150 from node-b must be discarded because node-a discarded <= 200.
        let timestamps: Vec<u64> = merged.rows.iter().map(|r| r.ts_ms).collect();
        assert_eq!(timestamps, vec![250, 300]);
        assert!(merged.truncated);
    }

    #[test]
    fn service_status_distinguishes_unknown_from_healthy() {
        let (state, meas, _) = derive_service_status(StatusInputs {
            coverage: Coverage::Complete,
            freshness_ms: 1_000,
            max_stale_ms: 60_000,
            probe_failed: false,
            critical_episode_open: false,
            warning_episode_open: false,
            error_ratio: None,
            observed_requests: 0,
        });
        assert_eq!(state, HealthState::Unknown);
        assert_eq!(meas, HealthState::Healthy);

        let (state2, meas2, _) = derive_service_status(StatusInputs {
            coverage: Coverage::Unavailable,
            freshness_ms: 1_000,
            max_stale_ms: 60_000,
            probe_failed: false,
            critical_episode_open: false,
            warning_episode_open: false,
            error_ratio: None,
            observed_requests: 0,
        });
        assert_eq!(state2, HealthState::Unknown);
        assert_eq!(meas2, HealthState::Unhealthy);
    }

    #[test]
    fn partition_disjointness_rejects_hub_and_edge_overlap() {
        let hub = PartitionIdentity {
            node: "node-a".into(),
            signal: "metrics".into(),
            resolution: Resolution::L1,
            range: TimeRange {
                from_ms: 1_000,
                to_ms: 2_000,
            },
            stream_id: None,
        };
        let edge_overlap = PartitionIdentity {
            node: "node-a".into(),
            signal: "metrics".into(),
            resolution: Resolution::L0,
            range: TimeRange {
                from_ms: 1_500,
                to_ms: 2_500,
            },
            stream_id: None,
        };
        assert!(check_partition_disjointness(&[hub.clone(), edge_overlap]).is_err());

        let edge_adjacent = PartitionIdentity {
            node: "node-a".into(),
            signal: "metrics".into(),
            resolution: Resolution::L0,
            range: TimeRange {
                from_ms: 2_000,
                to_ms: 2_500,
            },
            stream_id: None,
        };
        assert_eq!(check_partition_disjointness(&[hub, edge_adjacent]), Ok(()));
    }

    #[test]
    fn columnar_rows_preserves_zero_and_false() {
        let rows = to_columnar_rows(
            &["service", "ok", "failures"],
            &[json!({"service": "api", "ok": false, "failures": 0})],
        );
        assert_eq!(
            rows.to_string(),
            r#"{"cols":["service","ok","failures"],"rows":[["api",false,0]]}"#
        );
    }

    #[test]
    fn algebraic_merge_combines_exp_histograms_and_exact_i64_counts() {
        let mut h1 = ExpHistogram::default();
        h1.record(10.0);
        h1.record(20.0);
        let mut h2 = ExpHistogram::default();
        h2.record(100.0);
        h2.record(200.0);

        let mut a = AlgebraicPartial {
            count: 2,
            failures: 1,
            sum: 30.0,
            samples: 2,
            sum_exact: Some("30".into()),
            min: Some(10.0),
            max: Some(20.0),
            histogram: Some(h1),
        };
        let b = AlgebraicPartial {
            count: 2,
            failures: 0,
            sum: 300.0,
            samples: 2,
            sum_exact: Some("300".into()),
            min: Some(100.0),
            max: Some(200.0),
            histogram: Some(h2),
        };
        assert!(a.merge(&b));
        assert_eq!(a.sum_exact.as_deref(), Some("330"));
        assert_eq!(a.count, 4);
        assert_eq!(a.failures, 1);
        assert_eq!(a.min, Some(10.0));
        assert_eq!(a.max, Some(200.0));
        assert!(a.histogram_rel_error().unwrap() > 0.0);
    }
}

#[test]
fn exact_sum_identity_missing_and_overflow() {
    let mut zero = AlgebraicPartial::default();
    let value = AlgebraicPartial {
        samples: 1,
        sum_exact: Some(i128::MAX.to_string()),
        ..Default::default()
    };
    assert!(zero.merge(&value));
    assert_eq!(zero.sum_exact, value.sum_exact);
    assert!(zero.merge(&AlgebraicPartial::default()));
    assert_eq!(zero.sum_exact, value.sum_exact);
    assert!(zero.merge(&value));
    assert_eq!(zero.sum_exact, None);
    let mut old: AlgebraicPartial =
        serde_json::from_value(serde_json::json!({"count":1,"failures":0,"sum":1.0})).unwrap();
    assert!(old.merge(&value));
    assert!(old.sum_exact.is_none());
}
#[test]
fn records_projection_validation() {
    for op in [
        serde_json::json!({"select":["body"],"include_body":false}),
        serde_json::json!({"select":["resource.foo.*"],"include_definition":false}),
        serde_json::json!({"select":["attributes.*.x"]}),
        serde_json::json!({"select":(0..32).map(|i|format!("attributes.k{i}")).collect::<Vec<_>>()}),
    ] {
        let mut v = op;
        v["op"] = "records".into();
        let q:QueryV1=serde_json::from_value(serde_json::json!({"v":1,"range":{"from_ms":1,"to_ms":2},"encoding":"rows","operation":v})).unwrap();
        assert!(q.validate().is_err());
    }
}

#[test]
fn read_admission_enforces_every_ceiling() {
    let query = |op: Value, to_ms: u64| {
        serde_json::from_value::<QueryV1>(serde_json::json!({"v":1,"operation":op,"range":{"from_ms":0,"to_ms":to_ms},"budget":{"max_rows":500,"max_bytes":100_000}})).unwrap()
    };
    let policy = ReadAdmissionPolicy {
        max_budget: QueryBudget {
            max_rows: 20,
            max_bytes: 8192,
            ..QueryBudget::default()
        },
        allowed_ops: Some(["records".to_owned(), "plan".to_owned()].into()),
        max_window_ms: Some(1_000),
        force_redact: true,
    };
    let ok = policy
        .admit(&query(serde_json::json!({"op":"records"}), 1_000))
        .unwrap();
    assert_eq!((ok.max_rows, ok.max_bytes), (20, 8192));
    assert!(
        policy
            .admit(&query(serde_json::json!({"op":"logs"}), 10))
            .unwrap_err()
            .contains("denied by policy")
    );
    assert!(
        policy
            .admit(&query(serde_json::json!({"op":"records"}), 1_001))
            .unwrap_err()
            .contains("exceeds policy cap")
    );
    assert!(
        policy
            .admit(&query(
                serde_json::json!({"op":"plan","plan":{"evaluation_ms":5_000}}),
                10
            ))
            .unwrap_err()
            .contains("evaluation_ms")
    );
    let narrower = ReadAdmissionPolicy {
        allowed_ops: Some(["plan".to_owned()].into()),
        max_window_ms: Some(10),
        ..ReadAdmissionPolicy::default()
    };
    let both = policy.intersect(&narrower);
    assert_eq!(both.allowed_ops, Some(["plan".to_owned()].into()));
    assert_eq!(both.max_window_ms, Some(10));
    assert_eq!(both.max_budget.max_rows, 20);
    assert!(both.force_redact);
}

#[test]
fn cursor_excluded_hash_plan_size_and_removed_fields() {
    let query = |op: Value| {
        serde_json::from_value::<QueryV1>(
            serde_json::json!({"v":1,"operation":op,"range":{"from_ms":1,"to_ms":5}}),
        )
    };
    let hash = |q: &QueryV1| {
        q.canonical_hash(|bytes| {
            use sha2::Digest;
            sha2::Sha256::digest(bytes).into()
        })
        .unwrap()
    };
    let a = query(serde_json::json!({"op":"records"})).unwrap();
    let b = query(serde_json::json!({"op":"records","cursor":"page"})).unwrap();
    assert_eq!(hash(&a), hash(&b));
    // Removing the optional snapshot and tenant fields keeps retained hashes.
    assert_eq!(
        hash(&a),
        "sha256:".to_owned()
            + &hex_lower(&{
                use sha2::Digest;
                let digest: [u8; 32] = sha2::Sha256::digest(
                    canonical_jcs_json(&serde_json::json!({"v":1,"operation":{"op":"records"},"targets":{"mode":"local"},"range":{"from_ms":1,"to_ms":5},"depth":"summary","budget":QueryBudget::default(),"encoding":"objects"})).as_bytes(),
                )
                .into();
                digest
            })
    );
    assert!(
        query(serde_json::json!({"op":"plan","plan":{"x":"a".repeat(49152)}}))
            .unwrap()
            .validate()
            .is_err()
    );
    for removed in [
        serde_json::json!({"op":"assertions","mode":"lookup"}),
        serde_json::json!({"op":"compare","baseline":{},"candidate":{}}),
    ] {
        assert!(query(removed).is_err());
    }
    for field in ["tenant_id", "capture_snapshot", "snapshot"] {
        let mut q =
            serde_json::json!({"v":1,"operation":{"op":"records"},"range":{"from_ms":1,"to_ms":5}});
        q[field] = serde_json::json!(true);
        assert!(serde_json::from_value::<QueryV1>(q).is_err());
    }
}

/// Preserve dynamic integers before they cross a JSON transport.
pub fn tag_integers(v: &mut Value) {
    match v {
        Value::Object(m) => m.values_mut().for_each(tag_integers),
        Value::Array(a) => a.iter_mut().for_each(tag_integers),
        Value::Number(n)
            if n.as_i64().is_some_and(|i| i.unsigned_abs() >= 1 << 53)
                || n.as_u64().is_some_and(|i| i >= 1 << 53) =>
        {
            *v = serde_json::json!({"@t":if n.is_i64(){"i64"}else{"u64"},"v":n.to_string()});
        }
        _ => (),
    }
}

#[test]
fn tag_integers_marks_only_unsafe_integers() {
    let mut v = serde_json::json!({"a":[1, 9_007_199_254_740_992_u64, -9_007_199_254_740_993_i64, u64::MAX],"b":1.5});
    tag_integers(&mut v);
    assert_eq!(
        v,
        serde_json::json!({"a":[1,{"@t":"i64","v":"9007199254740992"},{"@t":"i64","v":"-9007199254740993"},{"@t":"u64","v":u64::MAX.to_string()}],"b":1.5})
    );
}

#[test]
fn plan_prefilters_validate_and_preserve_canonical_hash_when_omitted() {
    let hash = |q: &QueryV1| {
        q.canonical_hash(|bytes| {
            use sha2::Digest;
            sha2::Sha256::digest(bytes).into()
        })
        .unwrap()
    };
    let plan_doc = serde_json::json!({"version":1,"reduce":{"n":{"op":"count"}}});
    let bare: QueryV1 = serde_json::from_value(serde_json::json!({
        "v": 1,
        "operation": {"op": "plan", "plan": plan_doc},
        "range": {"from_ms": 1, "to_ms": 10}
    }))
    .unwrap();
    bare.validate().unwrap();
    // Serialized form must omit absent prefilter keys so existing hashes stay identical.
    let serialized = serde_json::to_value(&bare).unwrap();
    let op_obj = serialized["operation"].as_object().unwrap();
    for key in ["signal", "service", "min_level", "contains"] {
        assert!(!op_obj.contains_key(key), "unexpected key {key}");
    }
    let expected_legacy = "sha256:".to_owned()
        + &hex_lower(&{
            use sha2::Digest;
            let digest: [u8; 32] = sha2::Sha256::digest(
                canonical_jcs_json(&serde_json::json!({
                    "v": 1,
                    "operation": {"op": "plan", "plan": plan_doc},
                    "targets": {"mode": "local"},
                    "range": {"from_ms": 1, "to_ms": 10},
                    "depth": "summary",
                    "budget": QueryBudget::default(),
                    "encoding": "objects"
                }))
                .as_bytes(),
            )
            .into();
            digest
        });
    assert_eq!(hash(&bare), expected_legacy);

    let filtered: QueryV1 = serde_json::from_value(serde_json::json!({
        "v": 1,
        "operation": {
            "op": "plan",
            "plan": plan_doc,
            "signal": "traces",
            "service": "checkout",
            "min_level": "error",
            "contains": "timeout"
        },
        "range": {"from_ms": 1, "to_ms": 10}
    }))
    .unwrap();
    filtered.validate().unwrap();
    assert_ne!(hash(&bare), hash(&filtered));

    for bad_op in [
        serde_json::json!({"op":"plan","plan":plan_doc,"signal":"metrics"}),
        serde_json::json!({"op":"plan","plan":plan_doc,"min_level":"loud"}),
        serde_json::json!({"op":"plan","plan":plan_doc,"service":""}),
        serde_json::json!({"op":"plan","plan":plan_doc,"contains":""}),
        serde_json::json!({"op":"metrics","query":""}),
        serde_json::json!({"op":"metrics","query":"up","step_ms":0}),
    ] {
        let q: QueryV1 = serde_json::from_value(serde_json::json!({
            "v": 1,
            "operation": bad_op,
            "range": {"from_ms": 1, "to_ms": 10}
        }))
        .unwrap();
        assert!(
            q.validate().is_err(),
            "expected validation failure for {q:?}"
        );
    }
}
