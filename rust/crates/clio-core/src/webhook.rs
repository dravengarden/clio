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
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub attributes: BTreeMap<String, ScalarAttr>,
    pub evidence_ref: EvidenceRef,
}

fn is_valid_trace_id(value: &str) -> bool {
    value.len() == 32
        && value
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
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
        }
        Ok(())
    }

    /// Format a copy-pasteable `clio query` command from the primary evidence hint.
    #[must_use]
    pub fn to_query_command(&self) -> String {
        if let Some(hint) = self
            .hints
            .iter()
            .find(|h| h.kind == EvidenceHintKind::LogFs)
        {
            return format!(
                "clio query --dir {} --service {} --from {} --to {}",
                hint.locator, self.service, self.from, self.to
            );
        }
        if let Some(trace_id) = &self.trace_id {
            return format!(
                "clio trace {} --from {} --to {}",
                trace_id, self.from, self.to
            );
        }
        format!(
            "clio query --service {} --from {} --to {}",
            self.service, self.from, self.to
        )
    }
}

impl WebhookEvent {
    pub fn validate(&self) -> Result<(), ValidationError> {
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
        if serialized.len() > MAX_WEBHOOK_PAYLOAD_BYTES {
            return Err(ValidationError::PayloadTooLarge(
                serialized.len(),
                MAX_WEBHOOK_PAYLOAD_BYTES,
            ));
        }
        Ok(())
    }

    /// Return a redacted copy bounded to `max_bytes` (capped at `MAX_WEBHOOK_PAYLOAD_BYTES`).
    #[must_use]
    pub fn sanitized(&self, max_bytes: usize) -> Self {
        let cap = max_bytes.clamp(512, MAX_WEBHOOK_PAYLOAD_BYTES);
        let mut copy = self.clone();
        copy.summary = truncate_utf8(&redact_str(&copy.summary), 512);
        for value in copy.attributes.values_mut() {
            if let ScalarAttr::String(s) = value {
                *s = truncate_utf8(&redact_str(s), 256);
            }
        }
        // Drop attributes one by one if the serialized payload still exceeds the cap.
        while serde_json::to_vec(&copy).map_or(true, |b| b.len() > cap) {
            if copy.attributes.pop_last().is_some() {
                continue;
            }
            if copy.summary.len() > 64 {
                copy.summary = truncate_utf8(&copy.summary, copy.summary.len() / 2);
                continue;
            }
            break;
        }
        copy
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
    fn validates_openapi_webhook_vector() {
        let vec: VectorFile =
            serde_json::from_str(include_str!("../../../../spec/vectors/webhook-signed.json"))
                .expect("parse webhook vector");
        assert_eq!(vec.event.validate(), Ok(()));
        assert_eq!(
            vec.event.evidence_ref.to_query_command(),
            vec.expected_query_command
        );
    }

    #[test]
    fn sanitized_enforces_redaction_and_size_cap() {
        let mut vec: VectorFile =
            serde_json::from_str(include_str!("../../../../spec/vectors/webhook-signed.json"))
                .expect("parse webhook vector");
        vec.event.summary = "failed Bearer eyJhbGciOiJIUzI1NiJ9.secret token".into();
        for i in 0..80 {
            vec.event
                .attributes
                .insert(format!("k{i:02}"), ScalarAttr::String("x".repeat(120)));
        }
        let clean = vec.event.sanitized(MAX_WEBHOOK_PAYLOAD_BYTES);
        assert!(!clean.summary.contains("eyJhbGciOiJIUzI1NiJ9"));
        assert_eq!(clean.validate(), Ok(()));
        assert!(serde_json::to_vec(&clean).unwrap().len() <= MAX_WEBHOOK_PAYLOAD_BYTES);
    }
}
