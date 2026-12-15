use serde::Serialize;
use std::collections::{BTreeMap, BTreeSet};
#[derive(Debug, Serialize)]
pub struct TraceTimelineEntry {
    pub kind: &'static str,
    pub ts_ms: u64,
    pub service: String,
    pub level: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub span_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub parent_span_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub duration_ms: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub code: Option<String>,
    pub msg: String,
    #[serde(skip_serializing_if = "std::collections::BTreeMap::is_empty")]
    pub fields: std::collections::BTreeMap<String, serde_json::Value>,
}

#[derive(Debug, Default, Serialize)]
pub struct Truncation {
    pub attrs_truncated: u64,
    pub stack_truncated: bool,
    pub dropped_count: u64,
}
impl Truncation {
    pub fn observe(&mut self, meta: &serde_json::Value) {
        let attrs = &meta["attrs_truncated"];
        self.attrs_truncated = self
            .attrs_truncated
            .saturating_add(attrs.as_u64().unwrap_or_else(|| u64::from(attrs == true)));
        if meta["redacted"] == true {
            self.dropped_count = self.dropped_count.saturating_add(1);
        }
        self.stack_truncated |= meta["stack_truncated"] == true;
        self.dropped_count = self
            .dropped_count
            .saturating_add(meta["dropped_count"].as_u64().unwrap_or_default());
    }
    #[must_use]
    pub fn any(&self) -> bool {
        self.attrs_truncated > 0 || self.stack_truncated || self.dropped_count > 0
    }
}

#[derive(Debug, Serialize)]
pub struct Integrity {
    pub trace_completeness: &'static str,
    pub missing_local_parents: BTreeSet<String>,
    pub remote_parent_boundaries: BTreeSet<String>,
    #[serde(flatten)]
    pub truncation: Truncation,
}
impl Integrity {
    pub fn assess(
        entries: &[TraceTimelineEntry],
        missing: &BTreeSet<String>,
        coverage: &str,
        dropped: bool,
    ) -> Self {
        let mut result = Self {
            trace_completeness: "unverified",
            missing_local_parents: BTreeSet::new(),
            remote_parent_boundaries: BTreeSet::new(),
            truncation: Truncation::default(),
        };
        let mut root = false;
        let mut verified = coverage == "complete";
        for entry in entries {
            if entry.kind != "span" {
                if let Some(meta) = entry.fields.get("clio.diagnostic") {
                    result.truncation.observe(meta);
                }
                continue;
            }
            let Some(meta) = entry.fields.get("otel.span") else {
                verified = false;
                continue;
            };
            result.truncation.observe(meta);
            verified &= meta["projection"] == "full";
            let parent = entry.parent_span_id.as_deref().and_then(validated_span_id);
            match (meta["parent_provenance"].as_str(), parent) {
                (Some("root"), None) => root = true,
                (Some("remote"), Some(id)) => {
                    root = true;
                    result.remote_parent_boundaries.insert(id);
                }
                (Some("local"), Some(id)) => {
                    if missing.contains(&id) {
                        result.missing_local_parents.insert(id);
                    }
                }
                (Some("unknown"), Some(id)) if !missing.contains(&id) => {}
                _ => verified = false,
            }
        }
        if dropped || result.truncation.any() || !result.missing_local_parents.is_empty() {
            result.trace_completeness = "partial";
        } else if verified && root {
            result.trace_completeness = "complete_local";
        }
        result
    }
}

fn validated_hex_id(raw: &str, expected_len: usize) -> Option<String> {
    let trimmed = raw.trim();
    if trimmed.len() != expected_len
        || !trimmed.bytes().all(|b| b.is_ascii_hexdigit())
        || trimmed.bytes().all(|b| b == b'0')
    {
        return None;
    }
    Some(trimmed.to_ascii_lowercase())
}

fn validated_span_id(raw: &str) -> Option<String> {
    validated_hex_id(raw, 16)
}

/// Entries belong to a single trace. Terminal observations win in any order.
#[must_use]
pub fn lifecycles(
    entries: &[TraceTimelineEntry],
    eval_ms: u64,
    complete: bool,
) -> BTreeMap<String, &'static str> {
    #[derive(Default)]
    struct Life {
        last: u64,
        ttl: Option<u64>,
        ended: bool,
        retained: bool,
    }
    let mut states = BTreeMap::<String, Life>::new();
    for e in entries {
        let Some(id) = &e.span_id else { continue };
        let event = e
            .fields
            .get("event_name")
            .and_then(serde_json::Value::as_str)
            .or(e.code.as_deref());
        if e.kind == "span" || event == Some("span.ended") {
            states.entry(id.clone()).or_default().ended = true;
        } else if matches!(event, Some("span.started" | "span.heartbeat")) {
            let life = states.entry(id.clone()).or_default();
            if e.ts_ms >= life.last {
                life.last = e.ts_ms;
                life.retained = e
                    .fields
                    .get("clio.terminal_retained")
                    .and_then(serde_json::Value::as_bool)
                    == Some(true);
            }
            if let Some(ttl) = e
                .fields
                .get("span.heartbeat_ttl_ms")
                .and_then(serde_json::Value::as_u64)
            {
                life.ttl = Some(ttl);
            }
        }
    }
    states
        .into_iter()
        .map(|(id, v)| {
            let state = if v.ended {
                "ended"
            } else if eval_ms.saturating_sub(v.last)
                <= v.ttl.unwrap_or(300_000).clamp(1000, 86_400_000)
            {
                "open"
            } else if complete && v.retained {
                "abandoned"
            } else {
                "unknown"
            };
            (id, state)
        })
        .collect()
}
#[test]
fn lifecycle_requires_proof_and_complete_coverage() {
    let mut e = TraceTimelineEntry {
        kind: "log",
        ts_ms: 5,
        span_id: Some("a".into()),
        code: Some("span.started".into()),
        service: String::new(),
        level: String::new(),
        msg: String::new(),
        parent_span_id: None,
        duration_ms: None,
        fields: BTreeMap::from([("span.heartbeat_ttl_ms".into(), 0.into())]),
    };
    let check = |e: &TraceTimelineEntry, t, c| lifecycles(std::slice::from_ref(e), t, c)["a"];
    assert_eq!(check(&e, 1005, true), "open");
    assert_eq!(check(&e, 1006, true), "unknown");
    e.fields
        .insert("clio.terminal_retained".into(), true.into());
    assert_eq!(check(&e, 1006, false), "unknown");
    assert_eq!(check(&e, 1006, true), "abandoned");
    e.code = Some("span.heartbeat".into());
    e.fields
        .insert("span.heartbeat_ttl_ms".into(), u64::MAX.into());
    assert_eq!(check(&e, 86_400_006, true), "abandoned");
    e.code = Some("span.ended".into());
    assert_eq!(check(&e, 10, false), "ended");
}
