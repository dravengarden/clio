//! Outbound webhook alert contract matching `spec/openapi.yaml`.

use crate::{ValidationError, check_non_empty, parse_rfc3339_ms, redact_str, truncate_utf8};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

/// Hard upper bound for a serialized outbound webhook JSON payload.
pub const MAX_WEBHOOK_PAYLOAD_BYTES: usize = 4096;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WebhookKind {
    Alert,
    Test,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AlertState {
    Firing,
    Resolved,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AlertSeverity {
    Error,
    Fatal,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum EvidenceHintKind {
    LogFs,
    Journald,
    VictoriaLogs,
    Trace,
    Vela,
    Clio,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DeliveryTier {
    L2,
    L3,
}

/// Typed, injection-safe follow-up query reference built strictly from
/// identifiers/hashes (never free-form telemetry text).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SuggestedQueryRef {
    pub op: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub service: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error_group: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub trace_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub episode_key: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub from: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub to: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EvidenceHint {
    pub kind: EvidenceHintKind,
    pub locator: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EvidenceRef {
    pub machine: String,
    pub service: String,
    /// Explicit provenance indicating `service` is an opaque redacted selector (`redacted-<hex>`)
    /// rather than a literal service name (R7#22).
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub service_redacted: bool,
    pub from: String,
    pub to: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub trace_id: Option<String>,
    pub hints: Vec<EvidenceHint>,
}

/// Scalar JSON value allowed inside `WebhookEvent.attributes`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum ScalarAttr {
    Bool(bool),
    Int(i64),
    Float(f64),
    String(String),
}

/// Outbound signed webhook event matching `components.schemas.WebhookEvent` in `spec/openapi.yaml`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WebhookEvent {
    pub event_id: String,
    pub kind: WebhookKind,
    pub state: AlertState,
    pub severity: AlertSeverity,
    pub occurred_at: String,
    pub machine: String,
    pub service: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub event_name: Option<String>,
    pub episode_key: String,
    pub summary: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub generation: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tier: Option<DeliveryTier>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub routing_hints: BTreeMap<String, String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub suggested_queries: Vec<SuggestedQueryRef>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub attributes: BTreeMap<String, ScalarAttr>,
    pub evidence_ref: EvidenceRef,
}

/// Return true when a structured attribute key likely holds credentials or sensitive material.
const SENSITIVE_KEY_NEEDLES: &[&str] = &[
    "password",
    "passwd",
    "secret",
    "token",
    "api_key",
    "apikey",
    "authorization",
    "cookie",
    "private_key",
    "credential",
    "bearer",
    "session_id",
    "sessionid",
    "auth",
    "access_key",
    "refresh_key",
    "client_secret",
];

#[must_use]
pub fn is_sensitive_key(key: &str) -> bool {
    let normalized = key.to_ascii_lowercase().replace('-', "_");
    SENSITIVE_KEY_NEEDLES.iter().any(|n| normalized.contains(n))
}

/// Recursively scrub sensitive keys and secret patterns in any JSON value.
#[must_use]
pub fn redact_json_value(value: &serde_json::Value, key_hint: Option<&str>) -> serde_json::Value {
    redact_json_value_depth(value, key_hint, 0)
}

fn redact_json_value_depth(
    value: &serde_json::Value,
    key_hint: Option<&str>,
    json_str_depth: usize,
) -> serde_json::Value {
    if key_hint.is_some_and(is_sensitive_key) {
        return serde_json::Value::String("[REDACTED]".into());
    }
    match value {
        serde_json::Value::String(s) => {
            if json_str_depth < 2 {
                let trimmed = s.trim();
                let looks_json = (trimmed.starts_with('{') && trimmed.ends_with('}'))
                    || (trimmed.starts_with('[') && trimmed.ends_with(']'));
                if looks_json
                    && trimmed.len() <= 2 * 1024 * 1024
                    && let Ok(parsed) = serde_json::from_str::<serde_json::Value>(trimmed)
                {
                    let redacted = redact_json_value_depth(&parsed, None, json_str_depth + 1);
                    if let Ok(serialized) = serde_json::to_string(&redacted) {
                        return serde_json::Value::String(serialized);
                    }
                }
            }
            serde_json::Value::String(redact_str(s))
        }
        serde_json::Value::Array(items) => serde_json::Value::Array(
            items
                .iter()
                .map(|item| redact_json_value_depth(item, None, json_str_depth))
                .collect(),
        ),
        serde_json::Value::Object(map) => {
            if map.len() == 2
                && map.get("@t").and_then(serde_json::Value::as_str) == Some("kvlist")
                && let Some(serde_json::Value::Array(pairs)) = map.get("v")
            {
                let mut redacted_pairs = Vec::with_capacity(pairs.len());
                for pair in pairs {
                    if let serde_json::Value::Array(items) = pair
                        && items.len() == 2
                        && let Some(k) = items[0].as_str()
                    {
                        redacted_pairs.push(serde_json::Value::Array(vec![
                            serde_json::Value::String(k.to_owned()),
                            redact_json_value_depth(&items[1], Some(k), json_str_depth),
                        ]));
                    } else {
                        redacted_pairs.push(redact_json_value_depth(pair, None, json_str_depth));
                    }
                }
                let mut out = serde_json::Map::with_capacity(2);
                out.insert("@t".into(), serde_json::Value::String("kvlist".into()));
                out.insert("v".into(), serde_json::Value::Array(redacted_pairs));
                return serde_json::Value::Object(out);
            }
            let mut out = serde_json::Map::with_capacity(map.len());
            for (k, v) in map {
                out.insert(
                    k.clone(),
                    redact_json_value_depth(v, Some(k), json_str_depth),
                );
            }
            serde_json::Value::Object(out)
        }
        other => other.clone(),
    }
}

fn is_valid_trace_id(value: &str) -> bool {
    value.len() == 32
        && value
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

fn is_valid_locator_with_scheme(locator: &str, scheme: &str) -> bool {
    let Some(rest) = locator.strip_prefix(scheme) else {
        return false;
    };
    if rest.is_empty()
        || rest
            .bytes()
            .any(|b| b <= 0x20 || b == 0x7f || matches!(b, b'?' | b'#' | b'\\'))
    {
        return false;
    }
    let mut parts = rest.splitn(3, '/');
    let Some(target) = parts.next() else {
        return false;
    };
    let Some(signal) = parts.next() else {
        return false;
    };
    let Some(stream) = parts.next() else {
        return false;
    };
    let valid_seg = |s: &str| !s.is_empty() && s != "." && s != ".." && !s.contains("..");
    valid_seg(target)
        && matches!(signal, "logs" | "metrics" | "traces" | "errors" | "status")
        && valid_seg(stream)
}

fn validate_suggested_query(q: &SuggestedQueryRef) -> Result<(), ValidationError> {
    if !matches!(
        q.op.as_str(),
        "status"
            | "logs"
            | "aggregate"
            | "metrics"
            | "trace"
            | "errors.top"
            | "errors.show"
            | "errors.compare"
            | "slow.top"
            | "slow.show"
            | "perf.compare"
            | "episodes"
    ) {
        return Err(ValidationError::InvalidFormat("suggested_queries[].op"));
    }
    if let Some(target) = &q.target {
        check_non_empty("suggested_queries[].target", target, 128)?;
    }
    if let Some(service) = &q.service {
        check_non_empty("suggested_queries[].service", service, 128)?;
    }
    if let Some(group) = &q.error_group {
        check_non_empty("suggested_queries[].error_group", group, 64)?;
    }
    if let Some(trace_id) = &q.trace_id
        && !is_valid_trace_id(trace_id)
    {
        return Err(ValidationError::InvalidFormat(
            "suggested_queries[].trace_id",
        ));
    }
    if let Some(ep) = &q.episode_key {
        check_non_empty("suggested_queries[].episode_key", ep, 256)?;
    }
    if let Some(from) = &q.from
        && parse_rfc3339_ms(from).is_none()
    {
        return Err(ValidationError::InvalidTimestamp(
            "suggested_queries[].from",
        ));
    }
    if let Some(to) = &q.to
        && parse_rfc3339_ms(to).is_none()
    {
        return Err(ValidationError::InvalidTimestamp("suggested_queries[].to"));
    }
    Ok(())
}

/// POSIX single-quote escaping when an argument contains shell-special characters.
fn shell_quote(arg: &str) -> String {
    if !arg.is_empty()
        && arg.bytes().all(|b| {
            b.is_ascii_alphanumeric() || matches!(b, b'/' | b'.' | b'_' | b'-' | b':' | b'@')
        })
    {
        return arg.to_owned();
    }
    let mut out = String::with_capacity(arg.len() + 2);
    out.push('\'');
    for ch in arg.chars() {
        if ch == '\'' {
            out.push_str("'\\''");
        } else {
            out.push(ch);
        }
    }
    out.push('\'');
    out
}

impl EvidenceRef {
    pub fn validate(&self) -> Result<(), ValidationError> {
        check_non_empty("evidence_ref.machine", &self.machine, 128)?;
        check_non_empty("evidence_ref.service", &self.service, 128)?;
        let from_ms = parse_rfc3339_ms(&self.from)
            .ok_or(ValidationError::InvalidTimestamp("evidence_ref.from"))?;
        let to_ms = parse_rfc3339_ms(&self.to)
            .ok_or(ValidationError::InvalidTimestamp("evidence_ref.to"))?;
        if from_ms > to_ms {
            return Err(ValidationError::InvalidWindow(from_ms, to_ms));
        }
        if let Some(trace_id) = &self.trace_id
            && !is_valid_trace_id(trace_id)
        {
            return Err(ValidationError::InvalidFormat("evidence_ref.trace_id"));
        }
        if self.hints.is_empty() {
            return Err(ValidationError::EmptyField("evidence_ref.hints"));
        }
        if self.hints.len() > 8 {
            return Err(ValidationError::TooManyItems("evidence_ref.hints", 8));
        }
        for hint in &self.hints {
            check_non_empty("evidence_ref.hints[].locator", &hint.locator, 512)?;
            if (hint.kind == EvidenceHintKind::Vela
                && !is_valid_locator_with_scheme(&hint.locator, "vela://"))
                || (hint.kind == EvidenceHintKind::Clio
                    && !is_valid_locator_with_scheme(&hint.locator, "clio://"))
            {
                return Err(ValidationError::InvalidFormat(
                    "evidence_ref.hints[].locator",
                ));
            }
        }
        Ok(())
    }

    /// Structured argv for safe execution without a shell.
    #[must_use]
    pub fn to_query_argv(&self) -> Vec<String> {
        if let Some(hint) = self
            .hints
            .iter()
            .find(|h| h.kind == EvidenceHintKind::LogFs)
        {
            let mut argv = vec![
                "vela".into(),
                "query".into(),
                "--dir".into(),
                hint.locator.clone(),
            ];
            // Use explicit `service_redacted` provenance so literal services named `redacted-*`
            // always query `--service`, while redacted services in `_other` match the writer-owned
            // `vela_service_id` metadata field isolated from producer attributes (#25, R7#22).
            let dir_name = std::path::Path::new(&hint.locator)
                .file_name()
                .and_then(|s| s.to_str());
            let expected_enc_dir = self
                .service_redacted
                .then(|| format!("_enc-{}", self.service));
            let quoted_service = serde_json::to_string(&self.service)
                .unwrap_or_else(|_| format!("\"{}\"", self.service));
            if expected_enc_dir.is_some() && expected_enc_dir.as_deref() == dir_name {
                // Dedicated per-service opaque directory: `--dir` already isolates the service.
            } else if self.service_redacted && dir_name == Some("_other") {
                // Shared overflow directory (redacted): match writer-owned `vela_service_id`
                // (with legacy resource-derived fallback in Filter, R7#22, R8#21).
                argv.push("--filter".into());
                argv.push(format!("vela_service_id == {quoted_service}"));
            } else if dir_name == Some("_other") {
                // Shared overflow directory (literal): exact equality so `api` never matches
                // `api.service` (R8#22) and unnamed `unknown` never pulls in a literal `"-"` service (R10#28).
                argv.push("--filter".into());
                argv.push(format!("service == {quoted_service}"));
            } else {
                argv.push("--service".into());
                argv.push(self.service.clone());
            }
            argv.extend([
                "--from".into(),
                self.from.clone(),
                "--to".into(),
                self.to.clone(),
            ]);
            return argv;
        }
        if let Some(trace_id) = &self.trace_id {
            return vec![
                "vela".into(),
                "trace".into(),
                trace_id.clone(),
                "--from".into(),
                self.from.clone(),
                "--to".into(),
                self.to.clone(),
            ];
        }
        vec![
            "vela".into(),
            "query".into(),
            "--service".into(),
            self.service.clone(),
            "--from".into(),
            self.from.clone(),
            "--to".into(),
            self.to.clone(),
        ]
    }

    /// Format a safely shell-quoted `vela` diagnostic command for human display.
    #[must_use]
    pub fn to_query_command(&self) -> String {
        self.to_query_argv()
            .iter()
            .map(|a| shell_quote(a))
            .collect::<Vec<_>>()
            .join(" ")
    }
}

impl WebhookEvent {
    pub fn validate(&self) -> Result<(), ValidationError> {
        self.validate_with_cap(MAX_WEBHOOK_PAYLOAD_BYTES)
    }

    pub fn validate_with_cap(&self, max_bytes: usize) -> Result<(), ValidationError> {
        let cap = max_bytes.min(MAX_WEBHOOK_PAYLOAD_BYTES);
        check_non_empty("event_id", &self.event_id, 128)?;
        if self.event_id.len() < 8 {
            return Err(ValidationError::InvalidFormat("event_id"));
        }
        if parse_rfc3339_ms(&self.occurred_at).is_none() {
            return Err(ValidationError::InvalidTimestamp("occurred_at"));
        }
        check_non_empty("machine", &self.machine, 128)?;
        check_non_empty("service", &self.service, 128)?;
        if let Some(name) = &self.event_name {
            check_non_empty("event_name", name, 256)?;
        }
        check_non_empty("episode_key", &self.episode_key, 256)?;
        check_non_empty("summary", &self.summary, 512)?;
        if let Some(generation) = self.generation
            && generation == 0
        {
            return Err(ValidationError::InvalidFormat("generation"));
        }
        if self.routing_hints.len() > 8 {
            return Err(ValidationError::TooManyItems("routing_hints", 8));
        }
        for (k, v) in &self.routing_hints {
            check_non_empty("routing_hints[]", k, 64)?;
            check_non_empty("routing_hints[]", v, 128)?;
        }
        if self.suggested_queries.len() > 4 {
            return Err(ValidationError::TooManyItems("suggested_queries", 4));
        }
        for q in &self.suggested_queries {
            validate_suggested_query(q)?;
        }
        for (k, v) in &self.attributes {
            check_non_empty("attributes[]", k, 128)?;
            if let ScalarAttr::Float(f) = v
                && !f.is_finite()
            {
                return Err(ValidationError::InvalidFormat("attributes[]"));
            }
        }
        self.evidence_ref.validate()?;
        let serialized = serde_json::to_vec(self)
            .map_err(|_| ValidationError::InvalidFormat("webhook_event"))?;
        if serialized.len() > cap {
            return Err(ValidationError::PayloadTooLarge(serialized.len(), cap));
        }
        Ok(())
    }

    /// Return a redacted, validated copy strictly fitting within `max_bytes`
    /// (capped at `MAX_WEBHOOK_PAYLOAD_BYTES`), or `Err` if the required
    /// envelope itself cannot fit. Uses a single-pass attribute budget.
    pub fn sanitized(&self, max_bytes: usize) -> Result<Self, ValidationError> {
        let cap = max_bytes.min(MAX_WEBHOOK_PAYLOAD_BYTES);
        if cap == 0 {
            return Err(ValidationError::PayloadTooLarge(1, 0));
        }
        let mut copy = self.clone();
        copy.summary = truncate_utf8(&crate::redact_structured_str(&copy.summary), 512);
        copy.episode_key = truncate_utf8(&redact_str(&copy.episode_key), 256);
        if let Some(name) = &copy.event_name {
            copy.event_name = Some(truncate_utf8(&redact_str(name), 256));
        }
        let raw_hints = std::mem::take(&mut copy.routing_hints);
        for (k, v) in raw_hints.into_iter().take(8) {
            if !is_sensitive_key(&k) && !k.is_empty() && !v.is_empty() {
                copy.routing_hints
                    .insert(truncate_utf8(&k, 64), truncate_utf8(&redact_str(&v), 128));
            }
        }
        copy.suggested_queries.truncate(4);

        let raw_attrs = std::mem::take(&mut copy.attributes);
        let mut env_bytes = serde_json::to_vec(&copy)
            .map_err(|_| ValidationError::InvalidFormat("webhook_event"))?
            .len();

        while env_bytes > cap && !copy.suggested_queries.is_empty() {
            copy.suggested_queries.pop();
            env_bytes = serde_json::to_vec(&copy)
                .map_err(|_| ValidationError::InvalidFormat("webhook_event"))?
                .len();
        }
        while env_bytes > cap && !copy.routing_hints.is_empty() {
            copy.routing_hints.pop_last();
            env_bytes = serde_json::to_vec(&copy)
                .map_err(|_| ValidationError::InvalidFormat("webhook_event"))?
                .len();
        }

        if env_bytes > cap && copy.summary.len() > 16 {
            let excess = env_bytes - cap;
            let target = copy.summary.len().saturating_sub(excess + 4).max(16);
            copy.summary = truncate_utf8(&copy.summary, target);
            env_bytes = serde_json::to_vec(&copy)
                .map_err(|_| ValidationError::InvalidFormat("webhook_event"))?
                .len();
        }
        if env_bytes > cap {
            return Err(ValidationError::PayloadTooLarge(env_bytes, cap));
        }

        let mut remaining = cap.saturating_sub(env_bytes + 16);
        for (k, v) in raw_attrs {
            let clean_val = if is_sensitive_key(&k) {
                ScalarAttr::String("[REDACTED]".into())
            } else {
                match v {
                    ScalarAttr::String(s) => {
                        ScalarAttr::String(truncate_utf8(&crate::redact_structured_str(&s), 256))
                    }
                    other => other,
                }
            };
            let entry_len = k.len() + 6 + serde_json::to_vec(&clean_val).map_or(cap, |b| b.len());
            if entry_len <= remaining {
                remaining = remaining.saturating_sub(entry_len);
                copy.attributes.insert(k, clean_val);
            }
        }

        while serde_json::to_vec(&copy)
            .map_err(|_| ValidationError::InvalidFormat("webhook_event"))?
            .len()
            > cap
        {
            if copy.attributes.pop_last().is_none() {
                break;
            }
        }
        copy.validate_with_cap(cap)?;
        Ok(copy)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[derive(Deserialize)]
    struct VectorFile {
        event: WebhookEvent,
        expected_query_command: String,
    }

    #[test]
    fn evidence_ref_serialization_matches_standalone_contract() {
        let schema: serde_json::Value =
            serde_json::from_str(include_str!("../../../../contracts/evidence-ref.json")).unwrap();
        let vector: VectorFile = serde_json::from_str(include_str!("webhook_vector.json")).unwrap();
        let mut evidence = vector.event.evidence_ref;
        evidence.service_redacted = true;
        evidence.hints = [
            (EvidenceHintKind::LogFs, "example"),
            (EvidenceHintKind::Journald, "example"),
            (EvidenceHintKind::VictoriaLogs, "example"),
            (EvidenceHintKind::Trace, "example"),
            (EvidenceHintKind::Vela, "vela://node-1/logs/api"),
        ]
        .into_iter()
        .map(|(kind, locator)| EvidenceHint {
            kind,
            locator: locator.into(),
        })
        .collect();
        evidence.validate().unwrap();
        let value = serde_json::to_value(&evidence).unwrap();
        assert_eq!(
            value.as_object().unwrap().keys().collect::<Vec<_>>(),
            schema["properties"]
                .as_object()
                .unwrap()
                .keys()
                .collect::<Vec<_>>()
        );
        let hint_schema = &schema["properties"]["hints"]["items"];
        for (hint, kind) in value["hints"].as_array().unwrap().iter().zip(
            hint_schema["properties"]["kind"]["enum"]
                .as_array()
                .unwrap(),
        ) {
            assert_eq!(&hint["kind"], kind);
            assert_eq!(
                hint.as_object().unwrap().keys().collect::<Vec<_>>(),
                hint_schema["properties"]
                    .as_object()
                    .unwrap()
                    .keys()
                    .collect::<Vec<_>>()
            );
        }
        assert_eq!(
            serde_json::from_value::<EvidenceRef>(value).unwrap(),
            evidence
        );
        evidence.service_redacted = false;
        evidence.trace_id = None;
        let value = serde_json::to_value(&evidence).unwrap();
        let required = schema["required"].as_array().unwrap();
        assert_eq!(value.as_object().unwrap().len(), required.len());
        for field in required {
            assert!(value.get(field.as_str().unwrap()).is_some());
        }
    }

    #[test]
    fn validates_openapi_webhook_vector() {
        let vec: VectorFile =
            serde_json::from_str(include_str!("webhook_vector.json")).expect("parse vector");
        assert_eq!(vec.event.validate(), Ok(()));
        assert_eq!(
            vec.event.evidence_ref.to_query_command(),
            vec.expected_query_command
        );
    }

    #[test]
    fn redacts_sensitive_keys_inside_otlp_kvlist_values() {
        let kv = serde_json::json!({
            "@t": "kvlist",
            "v": [
                ["@t", "literal"],
                ["api_key", "super-secret-value"],
                ["safe", "hello"]
            ]
        });
        let redacted = redact_json_value(&kv, None);
        let serialized = redacted.to_string();
        assert!(!serialized.contains("super-secret-value"), "{serialized}");
        assert!(serialized.contains("[REDACTED]"), "{serialized}");
        assert!(serialized.contains("hello"), "{serialized}");
    }

    #[test]
    fn shell_quotes_untrusted_service_and_paths() {
        let ev = EvidenceRef {
            machine: "node-1".into(),
            service: "api;rm -rf /".into(),
            service_redacted: false,
            from: "2026-11-30T08:48:20Z".into(),
            to: "2026-11-30T08:54:20Z".into(),
            trace_id: None,
            hints: vec![EvidenceHint {
                kind: EvidenceHintKind::LogFs,
                locator: "/var/lib/my app/logs".into(),
            }],
        };
        let cmd = ev.to_query_command();
        assert!(cmd.contains("'/var/lib/my app/logs'"));
        assert!(cmd.contains("'api;rm -rf /'"));
        assert_eq!(ev.to_query_argv()[3], "/var/lib/my app/logs");
        assert_eq!(ev.to_query_argv()[5], "api;rm -rf /");
    }

    #[test]
    fn sanitized_enforces_redaction_and_strict_size_cap() {
        let mut vec: VectorFile =
            serde_json::from_str(include_str!("webhook_vector.json")).expect("parse vector");
        vec.event.summary = "failed Bearer eyJhbGciOiJIUzI1NiJ9.secret token".into();
        vec.event
            .attributes
            .insert("db.password".into(), ScalarAttr::String("hunter2".into()));
        for i in 0..80 {
            vec.event
                .attributes
                .insert(format!("k{i:02}"), ScalarAttr::String("x".repeat(120)));
        }
        let clean = vec.event.sanitized(MAX_WEBHOOK_PAYLOAD_BYTES).unwrap();
        assert!(!clean.summary.contains("eyJhbGciOiJIUzI1NiJ9"));
        assert_eq!(
            clean.attributes.get("db.password"),
            Some(&ScalarAttr::String("[REDACTED]".into()))
        );
        assert!(serde_json::to_vec(&clean).unwrap().len() <= MAX_WEBHOOK_PAYLOAD_BYTES);

        assert!(matches!(
            vec.event.sanitized(128),
            Err(ValidationError::PayloadTooLarge(_, 128))
        ));
    }

    #[test]
    fn evidence_ref_redacted_service_id_filter_is_valid_query_syntax() {
        let ev = EvidenceRef {
            machine: "box-1".into(),
            service: "redacted-a1b2c3d4e5f60718".into(),
            service_redacted: true,
            from: "2026-11-28T00:00:00Z".into(),
            to: "2026-11-28T00:05:00Z".into(),
            trace_id: None,
            hints: vec![EvidenceHint {
                kind: EvidenceHintKind::LogFs,
                locator: "/var/lib/vela/logs/_other".into(),
            }],
        };
        let argv = ev.to_query_argv();
        let idx = argv
            .iter()
            .position(|a| a == "--filter")
            .expect("--filter flag present");
        let filter_expr = &argv[idx + 1];
        assert_eq!(
            filter_expr,
            r#"vela_service_id == "redacted-a1b2c3d4e5f60718""#
        );
        crate::Filter::parse(filter_expr).expect("evidence filter must parse cleanly");
    }

    #[test]
    fn literal_redacted_service_in_other_uses_service_flag_and_isolates_writer_selector() {
        let literal_ev = EvidenceRef {
            machine: "box-1".into(),
            service: "redacted-a1b2c3d4e5f60718".into(),
            service_redacted: false,
            from: "2026-11-28T00:00:00Z".into(),
            to: "2026-11-28T00:05:00Z".into(),
            trace_id: None,
            hints: vec![EvidenceHint {
                kind: EvidenceHintKind::LogFs,
                locator: "/var/lib/vela/logs/_other".into(),
            }],
        };
        let argv = literal_ev.to_query_argv();
        assert!(!argv.iter().any(|a| a == "--service"), "{argv:?}");
        let fidx = argv.iter().position(|a| a == "--filter").expect("--filter");
        assert_eq!(argv[fidx + 1], r#"service == "redacted-a1b2c3d4e5f60718""#);
        crate::Filter::parse(&argv[fidx + 1]).expect("literal _other filter must parse");

        // Writer-owned `vela_service_id` filter must NOT match producer-supplied `fields["vela.service_id"]`.
        let filter =
            crate::Filter::parse(r#"vela_service_id == "redacted-a1b2c3d4e5f60718""#).unwrap();
        let mut spoofed_fields = BTreeMap::new();
        spoofed_fields.insert(
            "vela.service_id".into(),
            serde_json::Value::String("redacted-a1b2c3d4e5f60718".into()),
        );
        let spoofed_row = crate::Row {
            ts_ms: 1,
            id: None,
            level: crate::Severity::Error,
            service: "other".into(),
            code: None,
            trace_id: None,
            msg: "spoof".into(),
            vela_service_id: None,
            fields: spoofed_fields,
        };
        assert!(!filter.matches(&spoofed_row));
        let owned_row = crate::Row {
            vela_service_id: Some("redacted-a1b2c3d4e5f60718".into()),
            ..spoofed_row
        };
        assert!(filter.matches(&owned_row));
    }

    #[test]
    fn round8_evidence_ref_exact_other_filter_and_legacy_redacted_service_id() {
        // R8#22: literal service in `_other` emits exact `--filter service == "..."`, not `--service`.
        let ev = EvidenceRef {
            machine: "box-1".into(),
            service: "api".into(),
            service_redacted: false,
            from: "2026-11-28T00:00:00Z".into(),
            to: "2026-11-28T00:05:00Z".into(),
            trace_id: None,
            hints: vec![EvidenceHint {
                kind: EvidenceHintKind::LogFs,
                locator: "/var/lib/vela/logs/_other".into(),
            }],
        };
        let argv = ev.to_query_argv();
        assert!(!argv.iter().any(|a| a == "--service"), "{argv:?}");
        assert!(
            argv.windows(2)
                .any(|w| w[0] == "--filter" && w[1] == "service == \"api\""),
            "{argv:?}"
        );

        // R8#21: pre-upgrade `_other` row with stored sensitive `service` derives `vela_service_id`
        // strictly from `row.service` without reading producer `fields`.
        let raw_svc = "https://u:pw@svc.example/v1";
        let expected_id = format!("redacted-{}", crate::fnv1a64_hex(raw_svc));
        let filter =
            crate::Filter::parse(&format!("vela_service_id == \"{expected_id}\"")).unwrap();
        let legacy_row = crate::Row {
            ts_ms: 1,
            id: None,
            level: crate::Severity::Error,
            service: raw_svc.into(),
            code: None,
            trace_id: None,
            msg: "m".into(),
            vela_service_id: None,
            fields: BTreeMap::new(),
        };
        assert!(filter.matches(&legacy_row));
    }

    #[test]
    fn additive_delivery_app_fields_and_vela_locator_validate_within_cap() {
        let mut vec: VectorFile =
            serde_json::from_str(include_str!("webhook_vector.json")).expect("parse vector");
        vec.event.generation = Some(2);
        vec.event.tier = Some(DeliveryTier::L3);
        vec.event
            .routing_hints
            .insert("triage_hint".into(), "ai_first".into());
        vec.event.suggested_queries.push(SuggestedQueryRef {
            op: "errors.show".into(),
            target: Some("node-a".into()),
            service: Some("api".into()),
            error_group: Some("v1:0123456789abcdef".into()),
            trace_id: None,
            episode_key: Some(vec.event.episode_key.clone()),
            from: Some(vec.event.evidence_ref.from.clone()),
            to: Some(vec.event.evidence_ref.to.clone()),
        });
        vec.event.evidence_ref.hints.push(EvidenceHint {
            kind: EvidenceHintKind::Vela,
            locator: "vela://node-a/logs/api".into(),
        });
        let clean = vec.event.sanitized(MAX_WEBHOOK_PAYLOAD_BYTES).unwrap();
        assert_eq!(clean.validate(), Ok(()));
        assert_eq!(clean.generation, Some(2));
        assert_eq!(clean.tier, Some(DeliveryTier::L3));

        // Reject invalid vela:// locator and generation 0
        let mut bad_loc = clean.clone();
        bad_loc.evidence_ref.hints.push(EvidenceHint {
            kind: EvidenceHintKind::Vela,
            locator: "vela://node-a/logs/../etc/passwd".into(),
        });
        assert!(bad_loc.validate().is_err());

        let mut bad_gen = clean.clone();
        bad_gen.generation = Some(0);
        assert!(bad_gen.validate().is_err());

        // Accept legacy clio:// evidence locator for transition read compatibility
        let mut legacy = clean;
        legacy.evidence_ref.hints.push(EvidenceHint {
            kind: EvidenceHintKind::Clio,
            locator: "clio://node-a/logs/api".into(),
        });
        assert_eq!(legacy.validate(), Ok(()));
    }
}
