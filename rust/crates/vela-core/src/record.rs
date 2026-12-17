//! `record`: a flattened `OTel` `LogRecord`, plus resource/scope definition lines.
//!
//! Records reference their resource and scope by a small id (`res`) declared by a
//! definition line earlier in the same file (`{"vela_def":"res","id":1,...}`), so
//! `service.name` and friends are not repeated on every line. Query code works on
//! the [`Row`] shape; [`LogRecord::to_row`] maps a `record` line into it.

use crate::{Row, Severity};
use serde::de::{Error as _, MapAccess, SeqAccess, Visitor};
use serde::{Deserialize, Deserializer, Serialize};
use serde_json::{Map, Value};
use std::collections::BTreeMap;

/// One stored log record (`OTel` log data model, natural JSON values).
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct LogRecord {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub redaction: Option<Box<crate::diagnostics::Redaction>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub time_unix_nano: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub observed_time_unix_nano: Option<u64>,
    /// When the owner received the record (local only).
    pub received_unix_nano: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub severity_number: Option<u8>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub severity_text: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub body: Option<Value>,
    #[serde(default, skip_serializing_if = "Map::is_empty")]
    pub attributes: Map<String, Value>,
    #[serde(default, skip_serializing_if = "is_zero")]
    pub dropped_attributes_count: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub trace_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub span_id: Option<String>,
    #[serde(default, skip_serializing_if = "is_zero")]
    pub flags: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub event_name: Option<String>,
    /// Resource/scope definition id within the file.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub res: Option<u32>,
    /// Writer-owned opaque service selector for overflow `_other` streams (never producer-supplied).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub vela_service_id: Option<String>,
}

#[allow(clippy::trivially_copy_pass_by_ref)]
fn is_zero(v: &u32) -> bool {
    *v == 0
}

/// Attribute holding a legacy row id after conversion to `record`.
pub const LEGACY_ID_KEY: &str = "legacy.id";
/// Attribute holding a legacy row code after conversion to `record`.
pub const LEGACY_CODE_KEY: &str = "legacy.code";

/// Resource and instrumentation scope shared by many records.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct Definition {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resource: Option<Map<String, Value>>,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub resource_schema_url: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub scope: Option<Map<String, Value>>,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub scope_schema_url: String,
}

impl Definition {
    /// A definition with only `service.name` (and optional extra resource attributes).
    #[must_use]
    pub fn service(name: &str) -> Self {
        let mut attrs = Map::new();
        attrs.insert("service.name".into(), Value::from(name));
        let mut resource = Map::new();
        resource.insert("attributes".into(), Value::Object(attrs));
        Self {
            resource: Some(resource),
            ..Self::default()
        }
    }

    #[must_use]
    pub fn service_name(&self) -> Option<&str> {
        self.resource
            .as_ref()?
            .get("attributes")?
            .get("service.name")?
            .as_str()
    }

    /// The definition line for `id`, with `vela_def` as the first key.
    #[must_use]
    pub fn to_line(&self, id: u32) -> String {
        let mut out = format!("{{\"vela_def\":\"res\",\"id\":{id}");
        let body = serde_json::to_string(self).unwrap_or_else(|_| "{}".into());
        if body.len() > 2 {
            out.push(',');
            out.push_str(&body[1..body.len() - 1]);
        }
        out.push('}');
        out
    }
}

/// What one stored line is.
#[derive(Debug)]
pub enum Line {
    UnknownKind,
    Epoch(String, u64),
    Definition(u32, Definition),
    /// A legacy (0.1) row.
    Legacy(Row),
    Record(LogRecord),
}

/// Classify a line: a definition (`vela_def` or legacy `clio_def` + `id`), a legacy row
/// (`ts_ms`/`level`/`service`/`msg`), or a `record` line (`received_unix_nano`).
#[must_use]
pub fn classify(line: &str) -> Option<Line> {
    if (line.contains("\"vela_def\"") || line.contains("\"clio_def\""))
        && let Ok(mut v) = serde_json::from_str::<Map<String, Value>>(line)
        && let Some(kind) = v.remove("vela_def").or_else(|| v.remove("clio_def"))
    {
        match kind.as_str()? {
            "epoch" => {
                let epoch = v.get("epoch")?.as_str()?;
                if epoch.len() != 32 || !epoch.bytes().all(|b| b.is_ascii_hexdigit()) {
                    return None;
                }
                return Some(Line::Epoch(epoch.into(), v.get("start_ordinal")?.as_u64()?));
            }
            "res" => (),
            _ => return Some(Line::UnknownKind),
        }
        let id = u32::try_from(v.remove("id")?.as_u64()?).ok()?;
        let def: Definition = serde_json::from_value(Value::Object(v)).ok()?;
        return Some(Line::Definition(id, def));
    }
    // A `record` line has a top-level `received_unix_nano`; a legacy row that
    // merely mentions the name (for example in `fields`) fails `record` parsing
    // and is read as a legacy row.
    if line.contains("\"received_unix_nano\"")
        && let Ok(rec) = serde_json::from_str::<LogRecord>(line)
    {
        return Some(Line::Record(rec));
    }
    serde_json::from_str(line).ok().map(Line::Legacy)
}

/// `OTel` severity number → Vela severity.
#[must_use]
pub fn severity_from_number(n: u8) -> Severity {
    match n {
        0..=4 => Severity::Trace,
        5..=8 => Severity::Debug,
        9..=12 => Severity::Info,
        13..=16 => Severity::Warning,
        17..=20 => Severity::Error,
        _ => Severity::Critical,
    }
}

/// Vela severity → canonical `OTel` severity number.
#[must_use]
pub fn severity_number(s: Severity) -> u8 {
    match s {
        Severity::Trace => 1,
        Severity::Debug => 5,
        Severity::Info => 9,
        Severity::Warning => 13,
        Severity::Error => 17,
        Severity::Critical => 21,
    }
}

impl LogRecord {
    /// Effective time: source time, else observed time, else receive time.
    #[must_use]
    pub fn effective_unix_nano(&self) -> u64 {
        self.time_unix_nano
            .filter(|&t| t > 0)
            .or(self.observed_time_unix_nano.filter(|&t| t > 0))
            .unwrap_or(self.received_unix_nano)
    }

    /// Project into the [`Row`] shape used by query and aggregation.
    #[must_use]
    pub fn to_row(&self, def: Option<&Definition>) -> Row {
        self.clone().into_row(def)
    }

    /// [`Self::to_row`] without copying the record.
    #[must_use]
    pub fn into_row(self, def: Option<&Definition>) -> Row {
        let ts_ms = self.effective_unix_nano() / 1_000_000;
        let level = self
            .severity_number
            .filter(|&n| n > 0)
            .map(severity_from_number)
            .or_else(|| {
                self.severity_text
                    .as_deref()
                    .and_then(|t| Severity::parse(&t.to_ascii_lowercase()))
            })
            .unwrap_or(Severity::Info);
        let msg = match self.body {
            None => String::new(),
            Some(Value::String(s)) => s,
            Some(other) => other.to_string(),
        };
        let mut fields: BTreeMap<String, Value> = self.attributes.into_iter().collect();
        // Fields that came from a legacy row go back to their row slots.
        let id = match fields.remove(LEGACY_ID_KEY) {
            Some(Value::String(s)) => Some(s),
            Some(other) => {
                fields.insert(LEGACY_ID_KEY.into(), other);
                None
            }
            None => None,
        };
        let code = match fields.remove(LEGACY_CODE_KEY) {
            Some(Value::String(s)) => Some(s),
            Some(other) => {
                fields.insert(LEGACY_CODE_KEY.into(), other);
                None
            }
            None => None,
        };
        if let Some(name) = &self.event_name {
            fields
                .entry("event_name".into())
                .or_insert_with(|| Value::from(name.as_str()));
        }
        // Resource attributes (besides `service.name`, which is the service)
        // and the scope are visible to filters as `resource.<key>` and
        // `scope.name`/`scope.version`.
        if let Some(def) = def {
            if let Some(Value::Object(attrs)) =
                def.resource.as_ref().and_then(|r| r.get("attributes"))
            {
                for (k, v) in attrs {
                    if k != "service.name" {
                        // The definition is authoritative for `resource.*`.
                        fields.insert(format!("resource.{k}"), v.clone());
                    }
                }
            }
            for key in ["name", "version"] {
                if let Some(v) = def.scope.as_ref().and_then(|s| s.get(key)) {
                    fields.insert(format!("scope.{key}"), v.clone());
                }
            }
        }
        if let Some(span) = self.span_id {
            // Canonical OTLP span_id is authoritative over any app attribute of the same name.
            fields.insert("span_id".into(), Value::from(span));
        }
        Row {
            ts_ms,
            id,
            level,
            service: def
                .and_then(Definition::service_name)
                .filter(|s| !s.trim().is_empty())
                .unwrap_or("unknown")
                .to_owned(),
            code: code.or(self.event_name),
            trace_id: self.trace_id,
            msg,
            vela_service_id: self.vela_service_id,
            fields,
        }
    }

    /// Build a `record` from a legacy row (used by `write_legacy_row`).
    #[must_use]
    pub fn from_row(rec: &Row, received_unix_nano: u64) -> Self {
        let mut attributes: Map<String, Value> = rec
            .fields
            .iter()
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect();
        if let Some(code) = &rec.code {
            attributes.insert(LEGACY_CODE_KEY.into(), Value::from(code.as_str()));
        }
        if let Some(id) = &rec.id {
            attributes.insert(LEGACY_ID_KEY.into(), Value::from(id.as_str()));
        }
        Self {
            time_unix_nano: Some(rec.ts_ms.saturating_mul(1_000_000)),
            received_unix_nano,
            severity_number: Some(severity_number(rec.level)),
            body: Some(Value::from(rec.msg.as_str())),
            attributes,
            trace_id: rec.trace_id.clone(),
            ..Self::default()
        }
    }
}

/// A legacy row serialized as `record` without copying it: the same JSON
/// as `LogRecord::from_row(rec, received_unix_nano)`.
pub struct LegacyRowView<'a> {
    pub record: &'a Row,
    pub received_unix_nano: u64,
}

struct LegacyAttributes<'a>(&'a Row);

impl Serialize for LegacyAttributes<'_> {
    fn serialize<S: serde::Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        use serde::ser::SerializeMap;
        let rec = self.0;
        let mut map = s.serialize_map(None)?;
        for (k, v) in &rec.fields {
            let shadowed = (k == LEGACY_CODE_KEY && rec.code.is_some())
                || (k == LEGACY_ID_KEY && rec.id.is_some());
            if !shadowed {
                map.serialize_entry(k, v)?;
            }
        }
        if let Some(code) = &rec.code {
            map.serialize_entry(LEGACY_CODE_KEY, code)?;
        }
        if let Some(id) = &rec.id {
            map.serialize_entry(LEGACY_ID_KEY, id)?;
        }
        map.end()
    }
}

impl Serialize for LegacyRowView<'_> {
    fn serialize<S: serde::Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        use serde::ser::SerializeMap;
        let rec = self.record;
        let mut map = s.serialize_map(None)?;
        map.serialize_entry("time_unix_nano", &rec.ts_ms.saturating_mul(1_000_000))?;
        map.serialize_entry("received_unix_nano", &self.received_unix_nano)?;
        map.serialize_entry("severity_number", &severity_number(rec.level))?;
        map.serialize_entry("body", &rec.msg)?;
        if !rec.fields.is_empty() || rec.code.is_some() || rec.id.is_some() {
            map.serialize_entry("attributes", &LegacyAttributes(rec))?;
        }
        if let Some(trace) = &rec.trace_id {
            map.serialize_entry("trace_id", trace)?;
        }
        map.end()
    }
}

/// Most live definitions a reader keeps per file.
pub const MAX_FILE_DEFS: usize = 4096;

/// Typed classification of one non-EOF NDJSON line (R7#8).
#[derive(Debug)]
pub enum DecodedLine {
    Empty,
    Definition,
    Row(Row),
    /// Record whose `res` referenced a missing definition: yields the diagnostic row
    /// while flagging the file damaged for coverage, compression, and eviction (R8#18).
    UnresolvedRow(Row),
    Corrupt,
}

/// Per-file decoder: remembers definitions and turns every record line into
/// the [`Row`] query shape.
#[derive(Debug, Default)]
pub struct LineDecoder {
    defs: BTreeMap<u32, Definition>,
    unresolved: usize,
}

impl LineDecoder {
    /// Decode one line with explicit distinction between empty, definition,
    /// record/legacy row, and corrupt input (R7#8).
    #[must_use]
    pub fn decode_classified(&mut self, line: &str) -> DecodedLine {
        if line.trim().is_empty() {
            return DecodedLine::Empty;
        }
        match classify(line) {
            Some(Line::Definition(id, def)) => {
                if self.defs.len() < MAX_FILE_DEFS || self.defs.contains_key(&id) {
                    self.defs.insert(id, def);
                }
                DecodedLine::Definition
            }
            Some(Line::Record(rec)) => {
                let def = rec.res.and_then(|id| self.defs.get(&id));
                if rec.res.is_some() && def.is_none() {
                    self.unresolved += 1;
                    return DecodedLine::UnresolvedRow(rec.into_row(None));
                }
                DecodedLine::Row(rec.into_row(def))
            }
            Some(Line::UnknownKind | Line::Epoch(..)) => DecodedLine::Empty,
            Some(Line::Legacy(row)) => DecodedLine::Row(row),
            None => DecodedLine::Corrupt,
        }
    }

    #[must_use]
    pub fn decode(&mut self, line: &str) -> Option<Row> {
        self.accept(classify(line)?)
    }

    /// Whether `line` is an intact `record` with a known definition, found out
    /// without building its [`Row`]. `false` leaves the answer to
    /// [`Self::decode_classified`].
    #[must_use]
    pub fn is_intact_record(&self, line: &str) -> bool {
        serde_json::from_str::<Skimmed>(line)
            .is_ok_and(|rec| rec.res.is_none_or(|id| self.defs.contains_key(&id)))
    }

    /// Records seen whose `res` named no known definition.
    #[must_use]
    pub fn def_count(&self) -> usize {
        self.defs.len()
    }

    #[must_use]
    pub fn unresolved(&self) -> usize {
        self.unresolved
    }

    /// Like [`Self::decode`] for an already classified line.
    pub fn accept(&mut self, line: Line) -> Option<Row> {
        match line {
            Line::Definition(id, def) => {
                // Bounded table: a file never needs more than a few thousand.
                if self.defs.len() < MAX_FILE_DEFS || self.defs.contains_key(&id) {
                    self.defs.insert(id, def);
                }
                None
            }
            Line::UnknownKind | Line::Epoch(..) => None,
            Line::Legacy(rec) => Some(rec),
            Line::Record(rec) => {
                let def = rec.res.and_then(|id| self.defs.get(&id));
                if rec.res.is_some() && def.is_none() {
                    self.unresolved += 1;
                }
                Some(rec.into_row(def))
            }
        }
    }
}

/// Accepts only what [`LogRecord`] accepts, and keeps almost nothing.
#[derive(Deserialize)]
#[allow(dead_code)] // Each field is there for its type.
struct Skimmed<'a> {
    vela_def: Option<Refused>,
    clio_def: Option<Refused>,
    redaction: Option<crate::diagnostics::Redaction>,
    time_unix_nano: Option<u64>,
    observed_time_unix_nano: Option<u64>,
    received_unix_nano: u64,
    severity_number: Option<u8>,
    severity_text: Option<&'a str>,
    body: Option<Skipped>,
    #[serde(default)]
    attributes: SkippedMap,
    #[serde(default)]
    dropped_attributes_count: u32,
    trace_id: Option<&'a str>,
    span_id: Option<&'a str>,
    #[serde(default)]
    flags: u32,
    event_name: Option<&'a str>,
    res: Option<u32>,
    vela_service_id: Option<&'a str>,
}

struct Refused;
impl<'de> Deserialize<'de> for Refused {
    fn deserialize<D: Deserializer<'de>>(_: D) -> Result<Self, D::Error> {
        Err(D::Error::custom("not a plain record"))
    }
}

/// Any JSON value, as strictly checked as a [`Value`]. `IgnoredAny` accepts
/// numbers out of range and lone surrogates.
struct Skipped;
impl<'de> Deserialize<'de> for Skipped {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        d.deserialize_any(SkipVisitor)
    }
}

#[derive(Default)]
struct SkippedMap;
impl<'de> Deserialize<'de> for SkippedMap {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        d.deserialize_map(SkipVisitor).map(|_| Self)
    }
}

struct SkipVisitor;
impl<'de> Visitor<'de> for SkipVisitor {
    type Value = Skipped;
    fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        f.write_str("any value")
    }
    fn visit_unit<E>(self) -> Result<Skipped, E> {
        Ok(Skipped)
    }
    fn visit_bool<E>(self, _: bool) -> Result<Skipped, E> {
        Ok(Skipped)
    }
    fn visit_i64<E>(self, _: i64) -> Result<Skipped, E> {
        Ok(Skipped)
    }
    fn visit_u64<E>(self, _: u64) -> Result<Skipped, E> {
        Ok(Skipped)
    }
    fn visit_f64<E>(self, _: f64) -> Result<Skipped, E> {
        Ok(Skipped)
    }
    fn visit_str<E>(self, _: &str) -> Result<Skipped, E> {
        Ok(Skipped)
    }
    fn visit_seq<A: SeqAccess<'de>>(self, mut items: A) -> Result<Skipped, A::Error> {
        while items.next_element::<Skipped>()?.is_some() {}
        Ok(Skipped)
    }
    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Skipped, A::Error> {
        while map.next_entry::<Skipped, Skipped>()?.is_some() {}
        Ok(Skipped)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn decodes_definitions_and_records_into_query_rows() {
        let def = Definition::service("api");
        let def_line = def.to_line(1);
        assert!(def_line.starts_with("{\"vela_def\":\"res\",\"id\":1,"));
        let rec = LogRecord {
            time_unix_nano: Some(2_000_000_000),
            received_unix_nano: 3_000_000_000,
            severity_number: Some(17),
            body: Some(Value::from("boom")),
            event_name: Some("db.timeout".into()),
            res: Some(1),
            ..LogRecord::default()
        };
        let mut dec = LineDecoder::default();
        assert!(dec.decode(&def_line).is_none());
        let out = dec
            .decode(&serde_json::to_string(&rec).expect("ser"))
            .expect("record");
        assert_eq!(out.ts_ms, 2000);
        assert_eq!(out.level, Severity::Error);
        assert_eq!(out.service, "api");
        assert_eq!(out.code.as_deref(), Some("db.timeout"));
        assert_eq!(out.msg, "boom");
    }

    #[test]
    fn intact_records_are_those_that_decode() {
        let mut dec = LineDecoder::default();
        let _ = dec.decode(&Definition::service("api").to_line(1));
        let full = r#"{"redaction":{"policy_version":1,"removed_keys":["a"],"removed_keys_overflow":0,"rewritten_values":2},"time_unix_nano":5,"observed_time_unix_nano":null,"received_unix_nano":6,"severity_number":17,"severity_text":"ERROR","body":{"a":[1,-2,1.5e3,null,true,"x"]},"attributes":{"k":{"n":[]}},"dropped_attributes_count":1,"trace_id":"00","span_id":"01","flags":1,"event_name":"e","res":1,"vela_service_id":"s","later":[1]}"#;
        assert!(dec.is_intact_record(full));
        assert!(dec.is_intact_record(r#"{"received_unix_nano":6}"#));
        // Whatever one changed byte does, nothing but a record passes.
        let mut line = full.as_bytes().to_vec();
        let mut passed = 0;
        for at in 0..line.len() {
            let kept = line[at];
            for byte in *b"\"{}[],:0e-x " {
                line[at] = byte;
                let text = std::str::from_utf8(&line).unwrap();
                if dec.is_intact_record(text) {
                    passed += 1;
                    let decoded = dec.decode_classified(text);
                    assert!(matches!(decoded, DecodedLine::Row(_)), "{text}");
                }
            }
            line[at] = kept;
        }
        assert!(passed > 1000, "{passed}");
        for other in [
            r#"{"received_unix_nano":6,"res":2}"#,
            r#"{"received_unix_nano":6,"body":1e999}"#,
            r#"{"received_unix_nano":6,"body":"\ud800"}"#,
            r#"{"received_unix_nano":6,"attributes":null}"#,
            r#"{"received_unix_nano":6,"received_unix_nano":6}"#,
            r#"{"received_unix_nano":6,"vela_def":"res","id":1}"#,
            r#"{"ts_ms":1,"level":"info","service":"a","msg":"m"}"#,
            r#"{"received_unix_nano":6"#,
            "",
        ] {
            assert!(!dec.is_intact_record(other), "{other}");
        }
    }

    #[test]
    fn legacy_row_round_trip_keeps_fields_and_code() {
        let mut fields = BTreeMap::new();
        fields.insert("k".into(), Value::from(1));
        let legacy = Row {
            ts_ms: 5,
            id: Some("x".into()),
            level: Severity::Warning,
            service: "svc".into(),
            code: Some("E".into()),
            trace_id: None,
            msg: "m".into(),
            vela_service_id: None,
            fields,
        };
        let record = LogRecord::from_row(&legacy, 9);
        let back = record.to_row(Some(&Definition::service("svc")));
        assert_eq!(back.ts_ms, 5);
        assert_eq!(back.level, Severity::Warning);
        assert_eq!(back.code.as_deref(), Some("E"));
        assert_eq!(back.fields["k"], 1);
    }
}

#[cfg(test)]
mod classify_tests {
    use super::*;

    #[test]
    fn legacy_rows_mentioning_record_names_stay_legacy_and_unknown_defs_are_ignored() {
        let legacy = r#"{"ts_ms":1,"level":"info","service":"a","msg":"m","fields":{"received_unix_nano":5}}"#;
        assert!(matches!(classify(legacy), Some(Line::Legacy(_))));
        assert!(matches!(
            classify(r#"{"vela_def":"scope","id":1}"#),
            Some(Line::UnknownKind)
        ));
        for line in [r#"{"vela_def":"epoch"}"#, r#"{"vela_def":"res"}"#] {
            assert!(classify(line).is_none());
        }
        let rec = Row {
            ts_ms: 1,
            id: Some("x".into()),
            level: Severity::Info,
            service: "a".into(),
            code: Some("C".into()),
            trace_id: None,
            msg: "m".into(),
            vela_service_id: None,
            fields: BTreeMap::from([("code".to_owned(), Value::from("field"))]),
        };
        let back = LogRecord::from_row(&rec, 1).to_row(None);
        assert_eq!(back.code.as_deref(), Some("C"));
        assert_eq!(back.id.as_deref(), Some("x"));
        assert_eq!(back.fields["code"], "field");
    }
}

#[cfg(test)]
mod view_tests {
    use super::*;

    #[test]
    fn legacy_view_serializes_like_from_row() {
        let mut fields = BTreeMap::new();
        fields.insert("legacy.code".to_owned(), Value::from("shadowed"));
        fields.insert("k".to_owned(), Value::from(1));
        for (code, id, trace) in [(Some("C"), Some("i"), Some("t")), (None, None, None)] {
            let rec = Row {
                ts_ms: 5,
                id: id.map(Into::into),
                level: Severity::Warning,
                service: "s".into(),
                code: code.map(Into::into),
                trace_id: trace.map(Into::into),
                msg: "m".into(),
                vela_service_id: None,
                fields: fields.clone(),
            };
            let a: Value = serde_json::to_value(LogRecord::from_row(&rec, 9)).unwrap();
            let b: Value = serde_json::to_value(LegacyRowView {
                record: &rec,
                received_unix_nano: 9,
            })
            .unwrap();
            assert_eq!(a, b);
        }
    }

    #[test]
    fn legacy_clio_def_lines_classify_equivalently() {
        let legacy_res =
            r#"{"clio_def":"res","id":3,"resource":{"attributes":{"service.name":"api"}}}"#;
        let Some(Line::Definition(id, def)) = classify(legacy_res) else {
            panic!("expected legacy clio_def res to parse");
        };
        assert_eq!(id, 3);
        assert_eq!(def.service_name(), Some("api"));

        let legacy_epoch =
            r#"{"clio_def":"epoch","epoch":"0123456789abcdef0123456789abcdef","start_ordinal":7}"#;
        let Some(Line::Epoch(epoch, ord)) = classify(legacy_epoch) else {
            panic!("expected legacy clio_def epoch to parse");
        };
        assert_eq!(epoch, "0123456789abcdef0123456789abcdef");
        assert_eq!(ord, 7);
    }
}
