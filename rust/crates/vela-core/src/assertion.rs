//! Bitemporal assertions. Only the owner constructs persisted envelopes.
use crate::{
    diagnostics::{Redaction, scrub, sensitive},
    protocol::OriginId,
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq, PartialOrd, Ord)]
#[serde(tag = "type", rename_all = "snake_case", deny_unknown_fields)]
pub enum TargetRef {
    Record { origin: OriginId },
    Trace { trace_id: String },
    Span { trace_id: String, span_id: String },
    Entity { kind: String, id: String },
}
fn bounded(s: &str, n: usize) -> bool {
    !s.is_empty() && s.len() <= n && !s.chars().any(char::is_control)
}
#[must_use]
pub fn decimal(s: &str) -> Option<u64> {
    s.parse::<u64>().ok().filter(|v| v.to_string() == s)
}
impl TargetRef {
    #[must_use]
    pub fn valid(&self) -> bool {
        let hex = |s: &str, n| {
            s.len() == n
                && s.bytes()
                    .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase())
                && s.bytes().any(|b| b != b'0')
        };
        match self {
            Self::Record { origin: o } => {
                [&o.node_id, &o.stream_id, &o.epoch]
                    .iter()
                    .all(|s| bounded(s, 512))
                    && decimal(&o.generation).is_some()
                    && decimal(&o.ordinal).is_some()
            }
            Self::Span { trace_id, span_id } => hex(trace_id, 32) && hex(span_id, 16),
            Self::Trace { trace_id } => hex(trace_id, 32),
            Self::Entity { kind, id } => bounded(kind, 64) && bounded(id, 256),
        }
    }
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(
    tag = "type",
    content = "value",
    rename_all = "snake_case",
    deny_unknown_fields
)]
pub enum AssertionValue {
    Bool(bool),
    Int(#[serde(with = "integer")] i64),
    Float(f64),
    String(String),
    Json(Value),
}
mod integer {
    use serde::{Deserialize, Deserializer, Serialize, Serializer, de::Error};
    use serde_json::{Value, json};
    #[allow(clippy::trivially_copy_pass_by_ref)] // Serde field adapter signature.
    pub fn serialize<S: Serializer>(i: &i64, s: S) -> Result<S::Ok, S::Error> {
        if i.unsigned_abs() >= 1 << 53 {
            json!({"@t":"i64","v":i.to_string()}).serialize(s)
        } else {
            s.serialize_i64(*i)
        }
    }
    pub fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<i64, D::Error> {
        let v = Value::deserialize(d)?;
        if let Some(i) = v.as_i64() {
            return Ok(i);
        }
        if v["@t"] == "i64"
            && v.as_object().is_some_and(|m| m.len() == 2)
            && let Some(s) = v["v"].as_str()
            && let Ok(i) = s.parse::<i64>()
            && i.to_string() == s
        {
            return Ok(i);
        }
        Err(D::Error::custom("invalid int"))
    }
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case", deny_unknown_fields)]
pub enum AssertionOp {
    Set {
        value: AssertionValue,
        rationale: Option<String>,
        #[serde(default)]
        inline_evidence: Vec<Value>,
        #[serde(default)]
        evidence_refs: Vec<Value>,
    },
    Retract {
        reason: Option<String>,
    },
}
#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Source {
    Api,
    Cli,
    OtlpMapping,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Input {
    pub assertion_id: String,
    pub target: TargetRef,
    pub key: String,
    pub lineage_id: String,
    pub revision: String,
    pub actor: Option<String>,
    pub op: AssertionOp,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub effective_time_ns: Option<String>,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct AssertionV1 {
    #[serde(flatten)]
    pub input: Input,
    pub tenant_id: String,
    pub source: Source,
    pub recorded_time_ns: String,
    pub redaction: Vec<String>,
    pub redaction_policy_version: u32,
}
fn scrub_string(s: &mut String) {
    let mut value = Value::String(std::mem::take(s));
    scrub(&mut value, &mut Redaction::default());
    if let Value::String(clean) = value {
        *s = clean;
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
            *v = json!({"@t":if n.is_i64(){"i64"}else{"u64"},"v":n.to_string()});
        }
        _ => (),
    }
}
impl Input {
    pub fn prepare(mut self, tenant: &str, source: Source) -> Result<AssertionV1, &'static str> {
        let bad = "invalid_argument";
        if !bounded(tenant, 128)
            || !bounded(&self.assertion_id, 128)
            || !self
                .assertion_id
                .bytes()
                .all(|c| c.is_ascii_alphanumeric() || b"-_.:".contains(&c))
            || !bounded(&self.key, 128)
            || !bounded(&self.lineage_id, 128)
            || !self.target.valid()
            || decimal(&self.revision).unwrap_or_default() == 0
            || self
                .effective_time_ns
                .as_deref()
                .is_some_and(|s| decimal(s).is_none())
            || self.actor.as_ref().is_some_and(|s| s.len() > 128)
        {
            return Err(bad);
        }
        if let AssertionOp::Set {
            value,
            inline_evidence,
            evidence_refs,
            ..
        } = &mut self.op
        {
            if let AssertionValue::Json(v) = value {
                tag_integers(v);
            }
            for v in inline_evidence.iter_mut().chain(evidence_refs) {
                tag_integers(v);
            }
        }
        let before = json!(self.op);
        match &mut self.op {
            AssertionOp::Set {
                value,
                rationale,
                inline_evidence,
                evidence_refs,
            } => {
                if inline_evidence.len() > 4
                    || json!(inline_evidence).to_string().len() > 16384
                    || evidence_refs.len() > 16
                {
                    return Err(bad);
                }
                for v in inline_evidence.iter_mut().chain(evidence_refs) {
                    scrub(v, &mut Redaction::default());
                }
                if let Some(s) = rationale {
                    if s.len() > 4096 {
                        return Err(bad);
                    }
                    scrub_string(s);
                }
                match value {
                    AssertionValue::String(s) => {
                        if s.len() > 1024 {
                            return Err(bad);
                        }
                        if sensitive(&self.key) {
                            *s = "[redacted]".into();
                        } else {
                            scrub_string(s);
                        }
                    }
                    AssertionValue::Json(v) => {
                        if v.to_string().len() > 8192 {
                            return Err(bad);
                        }
                        if sensitive(&self.key) {
                            *v = Value::Null;
                        } else {
                            scrub(v, &mut Redaction::default());
                        }
                        if v.to_string().len() > 8192 {
                            return Err(bad);
                        }
                    }
                    AssertionValue::Float(f) if !f.is_finite() => return Err(bad),
                    _ => (),
                }
            }
            AssertionOp::Retract { reason } => {
                if let Some(s) = reason {
                    if s.len() > 1024 {
                        return Err(bad);
                    }
                    scrub_string(s);
                }
            }
        }
        let redaction = if before == json!(self.op) {
            vec![]
        } else {
            vec!["[redacted_key]".into()]
        };
        Ok(AssertionV1 {
            input: self,
            tenant_id: tenant.into(),
            source,
            recorded_time_ns: String::new(),
            redaction,
            redaction_policy_version: 1,
        })
    }
}

#[test]
fn assertion_wire_is_exact_closed_and_scrubbed() {
    let tagged = json!({"type":"int","value":{"@t":"i64","v":i64::MIN.to_string()}});
    assert_eq!(
        json!(serde_json::from_value::<AssertionValue>(tagged.clone()).unwrap()),
        tagged
    );
    assert!(
        serde_json::from_value::<AssertionValue>(json!({"type":"other","value":false})).is_err()
    );
    let input = json!({"assertion_id":"a","revision":u64::MAX.to_string(),"key":"label","lineage_id":"one","target":{"type":"entity","kind":"item","id":"1"},"op":{"type":"set","value":{"type":"string","value":"Bearer hidden"},"inline_evidence":[{"password":"hidden"}],"rationale":"token=hidden"}});
    let prepare = |v| {
        serde_json::from_value::<Input>(v)
            .unwrap()
            .prepare("default", Source::Api)
    };
    let ready = prepare(input.clone()).unwrap();
    assert_eq!(ready.redaction, ["[redacted_key]"]);
    assert!(!json!(ready).to_string().contains("hidden"));
    for rev in ["0", "01", "18446744073709551616"] {
        let mut bad = input.clone();
        bad["revision"] = json!(rev);
        assert!(prepare(bad).is_err());
    }
    let mut bad = input;
    bad["op"]["evidence_refs"] = json!(vec![0; 17]);
    assert!(prepare(bad).is_err());
}
