//! `record`: a flattened `OTel` `LogRecord`, plus resource/scope definition lines.
//!
//! Records reference their resource and scope by a small id (`res`) declared by a
//! definition line earlier in the same file (`{"vela_def":"res","id":1,...}`), so
//! `service.name` and friends are not repeated on every line. Query code works on
//! the [`Row`] shape; [`LogRecord::to_row`] maps a `record` line into it.

use crate::{Row, Severity};
use serde::de::value::{MapAccessDeserializer, SeqAccessDeserializer};
use serde::de::{Error as _, MapAccess, SeqAccess, Visitor};
use serde::{Deserialize, Deserializer, Serialize};
use serde_json::{Map, Value};
use std::borrow::Cow;
use std::collections::BTreeMap;

pub mod compact;
mod plain;
mod plain_log;

use compact::Compact;
pub use plain_log::{LogEntry, LogLine, PlainLog, Scalar};

/// One stored log record (`OTel` log data model, natural JSON values).
///
/// Reading accepts full and compact lines; a compact line gets the members it
/// left out back (see [`LogRecord::compact_mask`]).
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(try_from = "StoredRecord")]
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

/// A full or compact stored line, before restoring a compact one.
#[derive(Deserialize)]
struct StoredRecord {
    #[serde(default)]
    redaction: Option<Box<crate::diagnostics::Redaction>>,
    #[serde(default)]
    time_unix_nano: Option<u64>,
    #[serde(default)]
    observed_time_unix_nano: Option<u64>,
    #[serde(default)]
    received_unix_nano: Option<u64>,
    #[serde(default)]
    vela_c: Option<Compact>,
    #[serde(default)]
    severity_number: Option<u8>,
    #[serde(default)]
    severity_text: Option<String>,
    #[serde(default)]
    body: Option<Value>,
    #[serde(default)]
    attributes: Map<String, Value>,
    #[serde(default)]
    dropped_attributes_count: u32,
    #[serde(default)]
    trace_id: Option<String>,
    #[serde(default)]
    span_id: Option<String>,
    #[serde(default)]
    flags: u32,
    #[serde(default)]
    event_name: Option<String>,
    #[serde(default)]
    res: Option<u32>,
    #[serde(default)]
    vela_service_id: Option<String>,
}

impl TryFrom<StoredRecord> for LogRecord {
    type Error = &'static str;
    fn try_from(s: StoredRecord) -> Result<Self, Self::Error> {
        let mut rec = Self {
            redaction: s.redaction,
            time_unix_nano: s.time_unix_nano,
            observed_time_unix_nano: s.observed_time_unix_nano,
            received_unix_nano: 0,
            severity_number: s.severity_number,
            severity_text: s.severity_text,
            body: s.body,
            attributes: s.attributes,
            dropped_attributes_count: s.dropped_attributes_count,
            trace_id: s.trace_id,
            span_id: s.span_id,
            flags: s.flags,
            event_name: s.event_name,
            res: s.res,
            vela_service_id: s.vela_service_id,
        };
        match (s.received_unix_nano, s.vela_c) {
            (Some(received), None) => rec.received_unix_nano = received,
            (None, Some(compact)) => rec.restore(compact)?,
            (None, None) => return Err("missing field `received_unix_nano`"),
            (Some(_), Some(_)) => return Err("both received_unix_nano and vela_c"),
        }
        Ok(rec)
    }
}

#[allow(clippy::trivially_copy_pass_by_ref)]
fn is_zero(v: &u32) -> bool {
    *v == 0
}

/// Attribute holding a legacy row id after conversion to `record`.
pub const LEGACY_ID_KEY: &str = "legacy.id";
/// Attribute holding a legacy row code after conversion to `record`.
pub const LEGACY_CODE_KEY: &str = "legacy.code";

const UNKNOWN_SERVICE: &str = "unknown";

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

    /// [`Row::service`] of the records with this definition.
    #[must_use]
    pub fn row_service(&self) -> &str {
        self.service_name()
            .filter(|s| !s.trim().is_empty())
            .unwrap_or(UNKNOWN_SERVICE)
    }

    /// What the records with this definition have in [`Row::fields`] because of
    /// it: resource attributes (besides `service.name`, which is the service)
    /// and the scope are visible to filters as `resource.<key>` and
    /// `scope.name`/`scope.version`.
    pub fn row_fields(&self) -> impl Iterator<Item = (String, &Value)> {
        let attributes = self.resource.as_ref().and_then(|r| r.get("attributes"));
        let resource = attributes
            .and_then(Value::as_object)
            .into_iter()
            .flatten()
            .filter(|(k, _)| *k != "service.name")
            .map(|(k, v)| (format!("resource.{k}"), v));
        let scope = ["name", "version"].into_iter().filter_map(|key| {
            let value = self.scope.as_ref()?.get(key)?;
            Some((format!("scope.{key}"), value))
        });
        resource.chain(scope)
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
    if (line.contains("\"received_unix_nano\"") || line.contains("\"vela_c\""))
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

/// The severity of a record. The number wins over the text.
fn severity(number: Option<u8>, text: Option<&str>) -> Severity {
    number
        .filter(|&n| n > 0)
        .map(severity_from_number)
        .or_else(|| text.and_then(|t| Severity::parse(&t.to_ascii_lowercase())))
        .unwrap_or(Severity::Info)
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

    /// Append the JSON of `self` to `out`, the same as `serde_json` writes.
    /// `false` once it takes more than `max` bytes, with a part of it written.
    #[must_use]
    pub fn write_json(&self, out: &mut Vec<u8>, max: usize) -> bool {
        self.write_line(out, max, 0).is_some()
    }

    /// Append the stored line of `self` to `out`: compact when that leaves a
    /// member out (`req-c7m2e4`), otherwise as [`Self::write_json`].
    #[must_use]
    pub fn write_compact_json(&self, out: &mut Vec<u8>, max: usize) -> bool {
        self.write_compact_json_with_received_span(out, max)
            .is_some()
    }

    /// Append the compact stored line of `self` to `out` and return the byte
    /// range of `received_unix_nano`'s decimal digits in `out`, or `None` when
    /// the line exceeds `max` bytes.
    #[must_use]
    pub fn write_compact_json_with_received_span(
        &self,
        out: &mut Vec<u8>,
        max: usize,
    ) -> Option<std::ops::Range<usize>> {
        self.write_line(out, max, self.compact_mask())
    }

    fn write_line(
        &self,
        out: &mut Vec<u8>,
        max: usize,
        mask: u32,
    ) -> Option<std::ops::Range<usize>> {
        use compact as c;
        let start = out.len();
        let omit = |bit: u32| mask & bit != 0;
        out.push(b'{');
        if let Some(redaction) = &self.redaction
            && !omit(c::REDACTION)
        {
            out.extend(b"\"redaction\":");
            json::other(out, redaction);
            out.push(b',');
        }
        json::number(out, "time_unix_nano", self.time_unix_nano);
        if !omit(c::OBSERVED) {
            json::number(out, "observed_time_unix_nano", self.observed_time_unix_nano);
        }
        let received_span = if mask == 0 {
            out.extend(b"\"received_unix_nano\":");
            let r_start = out.len();
            json::other(out, &self.received_unix_nano);
            let r_end = out.len();
            out.push(b',');
            r_start..r_end
        } else {
            out.extend(b"\"vela_c\":[");
            let r_start = out.len();
            json::other(out, &self.received_unix_nano);
            let r_end = out.len();
            out.push(b',');
            json::other(out, &mask);
            if let Some(redaction) = self.redaction.as_ref().filter(|_| omit(c::REDACTION)) {
                out.push(b',');
                json::other(out, &redaction.rewritten_values);
            }
            out.extend(b"],");
            r_start..r_end
        };
        json::number(out, "severity_number", self.severity_number);
        if !omit(c::SEVERITY_TEXT) {
            json::text(out, "severity_text", self.severity_text.as_deref());
        }
        if let Some(body) = &self.body {
            out.extend(b"\"body\":");
            json::value(out, body);
            out.push(b',');
        }
        if !self.attributes.is_empty() {
            out.extend(b"\"attributes\":{");
            for (name, value) in &self.attributes {
                match value {
                    Value::Object(span)
                        if mask & c::SPAN_BITS & !c::EVENT != 0 && name == c::SPAN =>
                    {
                        json::span(out, span, mask);
                    }
                    _ => json::member(out, name, value),
                }
                if out.len() - start > max {
                    return None;
                }
            }
            *out.last_mut().expect("has a comma") = b'}';
            out.push(b',');
        }
        let nonzero = |n: u32| (n != 0).then_some(n);
        json::number(
            out,
            "dropped_attributes_count",
            nonzero(self.dropped_attributes_count),
        );
        json::text(out, "trace_id", self.trace_id.as_deref());
        json::text(out, "span_id", self.span_id.as_deref());
        json::number(out, "flags", nonzero(self.flags));
        if !omit(c::EVENT) {
            json::text(out, "event_name", self.event_name.as_deref());
        }
        json::number(out, "res", self.res);
        json::text(out, "vela_service_id", self.vela_service_id.as_deref());
        *out.last_mut().expect("received_unix_nano is always there") = b'}';
        (out.len() - start <= max).then_some(received_span)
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
        let level = severity(self.severity_number, self.severity_text.as_deref());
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
        if let Some(def) = def {
            // The definition is authoritative for `resource.*`.
            fields.extend(def.row_fields().map(|(k, v)| (k, v.clone())));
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
                .map_or(UNKNOWN_SERVICE, Definition::row_service)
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

/// The parts of [`LogRecord::write_json`]. Members end with a comma.
mod json {
    use serde::Serialize;
    use serde_json::{Map, Value};

    pub(super) fn other(out: &mut Vec<u8>, value: &impl Serialize) {
        serde_json::to_writer(out, value).expect("is representable and memory does not fail");
    }
    fn name(out: &mut Vec<u8>, name: &str) {
        out.push(b'"');
        out.extend(name.as_bytes());
        out.extend(b"\":");
    }
    pub(super) fn number(out: &mut Vec<u8>, key: &str, number: Option<impl Serialize>) {
        if let Some(number) = number {
            name(out, key);
            other(out, &number);
            out.push(b',');
        }
    }
    pub(super) fn text(out: &mut Vec<u8>, key: &str, text: Option<&str>) {
        if let Some(text) = text {
            name(out, key);
            string(out, text);
            out.push(b',');
        }
    }
    /// The text of `bytes` in lower-case hexadecimal digits.
    pub(super) fn hex(out: &mut Vec<u8>, key: &str, bytes: &[u8]) {
        const DIGITS: &[u8; 16] = b"0123456789abcdef";
        name(out, key);
        out.push(b'"');
        for b in bytes {
            out.extend([DIGITS[usize::from(b >> 4)], DIGITS[usize::from(b & 15)]]);
        }
        out.extend(b"\",");
    }
    /// The `otel.span` member without the members that `mask` leaves out.
    pub(super) fn span(out: &mut Vec<u8>, span: &Map<String, Value>, mask: u32) {
        use super::compact as c;
        string(out, c::SPAN);
        out.extend(b":{");
        for (name, value) in span {
            let bit = match name.as_str() {
                "start_unix_nano" => c::START,
                "duration_ms" => c::DURATION,
                "attrs_truncated" => c::ATTRS_TRUNCATED,
                "stack_truncated" => c::STACK_TRUNCATED,
                "dropped_count" => c::DROPPED_COUNT,
                "projection" => c::PROJECTION,
                _ => 0,
            };
            if mask & bit == 0 {
                member(out, name, value);
            }
        }
        match out.last_mut() {
            Some(last @ b',') => *last = b'}',
            _ => out.push(b'}'),
        }
        out.push(b',');
    }
    pub(super) fn member(out: &mut Vec<u8>, key: &str, member: &Value) {
        string(out, key);
        out.push(b':');
        value(out, member);
        out.push(b',');
    }

    pub(super) fn value(out: &mut Vec<u8>, value: &Value) {
        match value {
            Value::String(text) => string(out, text),
            Value::Object(map) if !map.is_empty() => {
                out.push(b'{');
                for (name, value) in map {
                    member(out, name, value);
                }
                *out.last_mut().expect("has a comma") = b'}';
            }
            Value::Array(items) if !items.is_empty() => {
                out.push(b'[');
                for item in items {
                    self::value(out, item);
                    out.push(b',');
                }
                *out.last_mut().expect("has a comma") = b']';
            }
            _ => other(out, value),
        }
    }

    /// Text mostly has nothing to escape, which eight bytes at a time tell.
    pub(super) fn string(out: &mut Vec<u8>, text: &str) {
        const ONES: u64 = u64::MAX / 255;
        let plain = |word: &[u8]| {
            let word = u64::from_le_bytes(word.try_into().expect("has eight bytes"));
            let below = |word: u64, limit: u64| word.wrapping_sub(ONES * limit) & !word;
            let is = |byte: u8| below(word ^ (ONES * u64::from(byte)), 1);
            (below(word, 32) | is(b'"') | is(b'\\')) & (ONES * 128) == 0
        };
        let words = text.as_bytes().chunks_exact(8);
        let rest = words.remainder();
        let escaped = |b: &u8| *b < 32 || matches!(b, b'"' | b'\\');
        if words.clone().all(plain) && !rest.iter().any(escaped) {
            out.reserve(text.len() + 2);
            out.push(b'"');
            out.extend(text.as_bytes());
            out.push(b'"');
        } else {
            other(out, &text);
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
        let known = |res: Option<u32>| res.is_none_or(|id| self.defs.contains_key(&id));
        if self.is_plain_record(line) {
            return true;
        }
        if !line.contains("\"vela_c\"") {
            return serde_json::from_str::<Skimmed>(line)
                .is_ok_and(|rec| rec.received_unix_nano.is_some() && known(rec.res));
        }
        // Only restoring tells whether a compact line is consistent.
        serde_json::from_str::<Skimmed>(line).is_ok()
            && serde_json::from_str::<LogRecord>(line).is_ok_and(|rec| known(rec.res))
    }

    /// As [`Self::is_intact_record`], but only for lines in the form that writers
    /// use and without any escape.
    #[must_use]
    pub fn is_plain_record(&self, line: &str) -> bool {
        plain::record(line).is_some_and(|res| res.is_none_or(|id| self.defs.contains_key(&id)))
    }

    /// The definition that `id` has now.
    #[must_use]
    pub fn definition(&self, id: u32) -> Option<&Definition> {
        self.defs.get(&id)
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

/// A value of [`Row::fields`] that need not own its text.
#[derive(Debug, Clone, PartialEq)]
pub enum FieldView<'a> {
    Text(Cow<'a, str>),
    /// Never a [`Value::String`].
    Other(Cow<'a, Value>),
}
impl<'a> From<&'a Value> for FieldView<'a> {
    fn from(value: &'a Value) -> Self {
        match value {
            Value::String(text) => Self::Text(Cow::Borrowed(text)),
            other => Self::Other(Cow::Borrowed(other)),
        }
    }
}
impl FieldView<'_> {
    #[must_use]
    pub fn as_str(&self) -> Option<&str> {
        match self {
            Self::Text(text) => Some(text),
            Self::Other(_) => None,
        }
    }
    #[must_use]
    pub fn into_owned(self) -> FieldView<'static> {
        match self {
            Self::Text(text) => FieldView::Text(Cow::Owned(text.into_owned())),
            Self::Other(value) => FieldView::Other(Cow::Owned(value.into_owned())),
        }
    }
}

/// The [`Row`] of a plain stored `record`, mostly borrowed from its line and
/// without the part that comes from its definition.
#[derive(Debug)]
pub struct RowView<'a> {
    /// The definition, whose [`Definition::row_service`] and
    /// [`Definition::row_fields`] complete the row.
    pub res: u32,
    pub ts_ms: u64,
    pub level: Severity,
    /// Also [`Row::code`].
    pub event_name: Option<Cow<'a, str>>,
    pub trace_id: Option<Cow<'a, str>>,
    pub msg: Cow<'a, str>,
    /// Distinct names, in any order. None is one that a definition can have.
    pub fields: Vec<(Cow<'a, str>, FieldView<'a>)>,
}
impl<'a> RowView<'a> {
    /// `None` says nothing about the line, which [`classify`] has to judge.
    #[must_use]
    pub fn parse(line: &'a str) -> Option<Self> {
        if !line.contains("\"received_unix_nano\"") && !line.contains("\"vela_c\"") {
            return None;
        }
        let rec: PlainRecord = serde_json::from_str(line).ok()?;
        let mut fields = rec.attributes.0;
        let mut event_name = rec.event_name.map(|text| text.0);
        let mut observed = rec.observed_time_unix_nano;
        let received = match (rec.received_unix_nano, rec.vela_c) {
            (Some(received), None) => received,
            (None, Some(compact)) => {
                let span = fields.iter_mut().find_map(|(name, value)| match value {
                    FieldView::Other(value) if name == compact::SPAN => {
                        value.to_mut().as_object_mut()
                    }
                    _ => None,
                });
                let present = compact::present([
                    (compact::OBSERVED, observed.is_some()),
                    (compact::SEVERITY_TEXT, rec.severity_text.is_some()),
                    (compact::EVENT, event_name.is_some()),
                    (compact::REDACTION, rec.redaction.is_some()),
                ]);
                let restored = compact::restore(
                    compact,
                    rec.time_unix_nano,
                    rec.severity_number,
                    present,
                    span,
                )
                .ok()?;
                observed = observed.or(restored.observed);
                if let Some(name) = restored.event_name {
                    event_name = Some(Cow::Borrowed(name));
                }
                compact.received
            }
            _ => return None,
        };
        let times = LogRecord {
            time_unix_nano: rec.time_unix_nano,
            observed_time_unix_nano: observed,
            received_unix_nano: received,
            ..LogRecord::default()
        };
        for (name, text) in [
            ("event_name", event_name.clone()),
            ("span_id", rec.span_id.map(|text| text.0)),
        ] {
            fields.extend(text.map(|text| (Cow::Borrowed(name), FieldView::Text(text))));
        }
        Some(Self {
            res: rec.res?,
            ts_ms: times.effective_unix_nano() / 1_000_000,
            level: severity(
                rec.severity_number,
                rec.severity_text.as_ref().map(|t| &*t.0),
            ),
            event_name,
            trace_id: rec.trace_id.map(|text| text.0),
            msg: match rec.body {
                None => Cow::Borrowed(""),
                Some(FieldView::Text(text)) => text,
                Some(FieldView::Other(value)) => Cow::Owned(value.to_string()),
            },
            fields,
        })
    }
}

/// What [`LogRecord`] accepts, without members that have another meaning.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
#[allow(dead_code)] // Some fields are there for their type.
struct PlainRecord<'a> {
    redaction: Option<crate::diagnostics::Redaction>,
    time_unix_nano: Option<u64>,
    observed_time_unix_nano: Option<u64>,
    received_unix_nano: Option<u64>,
    vela_c: Option<Compact>,
    severity_number: Option<u8>,
    #[serde(borrow)]
    severity_text: Option<Text<'a>>,
    #[serde(borrow)]
    body: Option<FieldView<'a>>,
    #[serde(borrow, default)]
    attributes: PlainAttributes<'a>,
    #[serde(default)]
    dropped_attributes_count: u32,
    #[serde(borrow)]
    trace_id: Option<Text<'a>>,
    #[serde(borrow)]
    span_id: Option<Text<'a>>,
    #[serde(default)]
    flags: u32,
    #[serde(borrow)]
    event_name: Option<Text<'a>>,
    res: Option<u32>,
    #[serde(borrow)]
    vela_service_id: Option<Text<'a>>,
}

struct Text<'a>(Cow<'a, str>);
impl<'de: 'a, 'a> Deserialize<'de> for Text<'a> {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        struct TextVisitor;
        impl<'de> Visitor<'de> for TextVisitor {
            type Value = Text<'de>;
            fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
                f.write_str("a string")
            }
            fn visit_borrowed_str<E>(self, text: &'de str) -> Result<Text<'de>, E> {
                Ok(Text(Cow::Borrowed(text)))
            }
            fn visit_str<E>(self, text: &str) -> Result<Text<'de>, E> {
                Ok(Text(Cow::Owned(text.to_owned())))
            }
        }
        d.deserialize_str(TextVisitor)
    }
}

impl<'de: 'a, 'a> Deserialize<'de> for FieldView<'a> {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        struct ValueVisitor;
        fn other<'a>(value: impl Into<Value>) -> FieldView<'a> {
            FieldView::Other(Cow::Owned(value.into()))
        }
        impl<'de> Visitor<'de> for ValueVisitor {
            type Value = FieldView<'de>;
            fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
                f.write_str("any value")
            }
            fn visit_borrowed_str<E>(self, text: &'de str) -> Result<Self::Value, E> {
                Ok(FieldView::Text(Cow::Borrowed(text)))
            }
            fn visit_str<E>(self, text: &str) -> Result<Self::Value, E> {
                Ok(FieldView::Text(Cow::Owned(text.to_owned())))
            }
            fn visit_unit<E>(self) -> Result<Self::Value, E> {
                Ok(other(()))
            }
            fn visit_bool<E>(self, value: bool) -> Result<Self::Value, E> {
                Ok(other(value))
            }
            fn visit_i64<E>(self, value: i64) -> Result<Self::Value, E> {
                Ok(other(value))
            }
            fn visit_u64<E>(self, value: u64) -> Result<Self::Value, E> {
                Ok(other(value))
            }
            fn visit_f64<E>(self, value: f64) -> Result<Self::Value, E> {
                Ok(other(value))
            }
            fn visit_seq<A: SeqAccess<'de>>(self, items: A) -> Result<Self::Value, A::Error> {
                Value::deserialize(SeqAccessDeserializer::new(items)).map(other)
            }
            fn visit_map<A: MapAccess<'de>>(self, map: A) -> Result<Self::Value, A::Error> {
                Value::deserialize(MapAccessDeserializer::new(map)).map(other)
            }
        }
        d.deserialize_any(ValueVisitor)
    }
}

/// Attributes in the order in which a [`Map`] is written, and none that
/// [`LogRecord::into_row`] treats specially or that another member can replace.
#[derive(Default)]
struct PlainAttributes<'a>(Vec<(Cow<'a, str>, FieldView<'a>)>);
impl<'de: 'a, 'a> Deserialize<'de> for PlainAttributes<'a> {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        struct AttributesVisitor;
        impl<'de> Visitor<'de> for AttributesVisitor {
            type Value = PlainAttributes<'de>;
            fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
                f.write_str("attributes")
            }
            fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Self::Value, A::Error> {
                let mut out: Vec<(Cow<'de, str>, FieldView<'de>)> = Vec::with_capacity(16);
                while let Some((Text(name), value)) = map.next_entry::<Text, FieldView>()? {
                    let plain = !matches!(
                        &*name,
                        LEGACY_ID_KEY | LEGACY_CODE_KEY | "event_name" | "span_id"
                    ) && !name.starts_with("resource.")
                        && !name.starts_with("scope.");
                    if !plain || out.last().is_some_and(|(last, _)| *last >= name) {
                        return Err(A::Error::custom("not a plain record"));
                    }
                    out.push((name, value));
                }
                Ok(PlainAttributes(out))
            }
        }
        d.deserialize_map(AttributesVisitor)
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
    received_unix_nano: Option<u64>,
    vela_c: Option<Compact>,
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
    fn written_json_is_the_serialized_record() {
        let texts = [
            "",
            "a",
            "1234567",
            "12345678",
            "123456789012345678",
            "q\"",
            "back\\slash",
            "\u{7f}",
            "line\nbreak and more",
            "\u{1}",
            "é日本語 text",
            "12345678\t",
            "\u{1f}2345678",
            " !#[]",
        ];
        let mut values: Vec<Value> = texts.iter().map(|t| Value::from(*t)).collect();
        values.extend([
            Value::Null,
            true.into(),
            (-5).into(),
            u64::MAX.into(),
            0.1.into(),
            1e300.into(),
            serde_json::json!({}),
            serde_json::json!([]),
            serde_json::json!({"a\"b": [1, {"c": "d\n"}, []], "e": {}}),
        ]);
        let mut records = vec![LogRecord::default()];
        for (i, value) in values.iter().enumerate() {
            let text = Some(texts[i % texts.len()].to_owned());
            records.push(LogRecord {
                redaction: (i % 2 == 0).then(|| {
                    Box::new(crate::diagnostics::Redaction {
                        removed_keys: vec!["k\"".into()],
                        ..Default::default()
                    })
                }),
                time_unix_nano: Some(i as u64),
                observed_time_unix_nano: (i % 3 == 0).then_some(u64::MAX),
                received_unix_nano: 7,
                severity_number: Some(9),
                severity_text: text.clone(),
                body: Some(value.clone()),
                attributes: texts[..i.min(texts.len())]
                    .iter()
                    .map(|name| ((*name).to_owned(), value.clone()))
                    .collect(),
                dropped_attributes_count: i as u32,
                trace_id: text.clone(),
                span_id: text.clone(),
                flags: i as u32,
                event_name: text.clone(),
                res: Some(3),
                vela_service_id: text,
            });
        }
        for record in records {
            let expected = serde_json::to_vec(&record).unwrap();
            let mut out = b"before".to_vec();
            assert!(record.write_json(&mut out, expected.len()));
            assert_eq!(
                String::from_utf8_lossy(&out[6..]),
                String::from_utf8_lossy(&expected)
            );
            assert!(!record.write_json(&mut out, expected.len() - 1));
        }
    }

    /// A view has to complete to exactly the row that `classify` leads to.
    #[test]
    fn a_row_view_is_the_row_of_a_plain_record() {
        let mut def = Definition::service("api");
        def.resource.as_mut().unwrap()["attributes"]["host.name"] = "h1".into();
        def.scope = Some(Map::from_iter([("name".into(), "lib".into())]));
        let mut decoder = LineDecoder::default();
        assert!(decoder.decode(&def.to_line(1)).is_none());
        let row_of = |view: RowView| Row {
            ts_ms: view.ts_ms,
            id: None,
            level: view.level,
            service: def.row_service().into(),
            code: view.event_name.map(Into::into),
            trace_id: view.trace_id.map(Into::into),
            msg: view.msg.into(),
            vela_service_id: None,
            fields: view
                .fields
                .into_iter()
                .map(|(name, value)| {
                    let value = match value {
                        FieldView::Text(text) => Value::from(text),
                        FieldView::Other(value) => value.into_owned(),
                    };
                    (name.into_owned(), value)
                })
                .chain(def.row_fields().map(|(name, value)| (name, value.clone())))
                .collect(),
        };
        for (plain, members) in [
            (true, r#""body":"a \"b\" \u00e9","severity_number":17"#),
            (
                true,
                r#""body":{"z":1,"a":[null,1.5]},"severity_text":"WARN""#,
            ),
            (
                true,
                r#""body":null,"time_unix_nano":0,"observed_time_unix_nano":5000000"#,
            ),
            (
                true,
                r#""event_name":"paid","span_id":"ab","trace_id":"CD","attributes":{"a":1,"b":-2,"c":1.25,"d":true,"e":null,"f":[1,{"g":"h"}],"i":"j\n"}"#,
            ),
            (false, r#""attributes":{"b":1,"a":2}"#),
            (false, r#""attributes":{"a":1,"a":2}"#),
            (false, r#""attributes":{"legacy.code":"x"}"#),
            (false, r#""attributes":{"legacy.id":"x"}"#),
            (false, r#""attributes":{"resource.host.name":"x"}"#),
            (false, r#""attributes":{"scope.name":"x"}"#),
            (false, r#""attributes":{"span_id":"x"},"span_id":"y""#),
            (false, r#""attributes":{"event_name":"x"},"event_name":"y""#),
            (false, r#""unknown":1"#),
        ] {
            let line = format!(r#"{{"received_unix_nano":7000000,{members},"res":1}}"#);
            let row = decoder.decode(&line).expect("a record");
            let view = RowView::parse(&line);
            assert_eq!(view.is_some(), plain, "{line}");
            if let Some(view) = view {
                assert_eq!(row_of(view), row, "{line}");
            }
        }
        for line in [
            r#"{"received_unix_nano":1}"#,
            r#"{"received_unix_nano":1,"res":1,"attributes":null}"#,
            r#"{"received_unix_nano":1,"received_unix_nano":2,"res":1}"#,
            r#"{"vela_def":"res","id":1,"received_unix_nano":1,"res":1}"#,
            r#"{"ts_ms":1,"level":"info","service":"a","msg":"m"}"#,
        ] {
            assert!(RowView::parse(line).is_none(), "{line}");
        }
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
    fn plain_lines_are_records_for_the_parser() {
        let mut read = 0;
        let mut check = |line: &[u8], must: bool| {
            let Ok(line) = std::str::from_utf8(line) else {
                return;
            };
            let plain = plain::record(line);
            assert!(plain.is_some() || !must, "{line}");
            if let Some(res) = plain {
                let parsed = serde_json::from_str::<Skimmed>(line);
                assert_eq!(parsed.map(|r| r.res).ok(), Some(res), "{line}");
                read += 1;
            }
        };
        let full = LogRecord {
            redaction: Some(Box::new(crate::diagnostics::Redaction {
                policy_version: 1,
                removed_keys: vec!["a".into(), "b".into()],
                removed_keys_overflow: 1,
                rewritten_values: 2,
            })),
            time_unix_nano: Some(1_797_506_774_300_000_000),
            observed_time_unix_nano: Some(0),
            received_unix_nano: 1_797_506_774_300_000_000,
            severity_number: Some(17),
            severity_text: Some("ERROR".into()),
            body: Some(serde_json::json!({"a": [1, -2, 0.25, null, true, "x", [], {}]})),
            attributes: serde_json::from_str(r#"{"k":{"n":[false]},"é":"12345678"}"#).unwrap(),
            dropped_attributes_count: 1,
            trace_id: Some("3896a11b6bdf63f2cd998e481919ba64".into()),
            span_id: Some("01".into()),
            flags: 1,
            event_name: Some("e".into()),
            res: Some(1),
            vela_service_id: Some("s".into()),
        };
        let short = LogRecord {
            received_unix_nano: 5,
            body: Some("a text of more than eight bytes".into()),
            ..LogRecord::default()
        };
        for record in [full, short, LogRecord::default()] {
            let line = serde_json::to_vec(&record).unwrap();
            check(&line, true);
            for at in 0..=line.len() {
                for &byte in b"\"\\{}[],:0e.-x \x00\x1f\x7f\xc3" {
                    let mut other = line.clone();
                    other.insert(at, byte);
                    check(&other, false);
                    other.drain(at + 1..(at + 2 + usize::from(byte) % 4).min(other.len()));
                    check(&other, false);
                }
                check(&line[..at], false);
            }
        }
        assert!(read > 1000, "{read}");
    }

    fn compact_span() -> LogRecord {
        let span = serde_json::json!({
            "attrs_truncated": false,
            "dropped_count": 0,
            "duration_ms": 1.597_474,
            "end_unix_nano": "1797503226611597474",
            "kind": "server",
            "projection": "full",
            "stack_truncated": false,
            "start_unix_nano": "1797503226610000000",
        });
        LogRecord {
            redaction: Some(Box::new(crate::diagnostics::Redaction {
                policy_version: 1,
                removed_keys: Vec::new(),
                removed_keys_overflow: 0,
                rewritten_values: 3,
            })),
            time_unix_nano: Some(1_797_503_226_610_000_000),
            observed_time_unix_nano: Some(1_797_503_226_611_597_474),
            received_unix_nano: 1_797_557_402_844_000_000,
            severity_number: Some(9),
            severity_text: Some("INFO".into()),
            body: Some("GET /cart".into()),
            attributes: [
                ("http.route".to_owned(), "/cart".into()),
                ("otel.span".to_owned(), span),
            ]
            .into_iter()
            .collect(),
            trace_id: Some("2aeff2df56178aa2822d3eb689d83c18".into()),
            span_id: Some("58860aa2411fa112".into()),
            event_name: Some("otel.span".into()),
            res: Some(1),
            ..LogRecord::default()
        }
    }

    #[test]
    fn compact_lines_restore_the_record() {
        let record = compact_span();
        assert_eq!(record.compact_mask(), compact::ALL);
        let mut line = Vec::new();
        assert!(record.write_compact_json(&mut line, usize::MAX));
        let line = String::from_utf8(line).unwrap();
        assert_eq!(
            line,
            r#"{"time_unix_nano":1797503226610000000,"vela_c":[1797557402844000000,1023,3],"severity_number":9,"body":"GET /cart","attributes":{"http.route":"/cart","otel.span":{"end_unix_nano":"1797503226611597474","kind":"server"}},"trace_id":"2aeff2df56178aa2822d3eb689d83c18","span_id":"58860aa2411fa112","res":1}"#
        );
        assert_eq!(serde_json::from_str::<LogRecord>(&line).unwrap(), record);
        let mut decoder = LineDecoder::default();
        let _ = decoder.decode(&Definition::service("api").to_line(1));
        assert!(decoder.is_plain_record(&line));
        let row = decoder.decode(&line).unwrap();
        assert_eq!(row, record.to_row(decoder.definition(1)));
        assert!(RowView::parse(&line).is_some());
        // Without anything to leave out, the line is a full one.
        let plain = LogRecord {
            received_unix_nano: 5,
            ..LogRecord::default()
        };
        let mut line = Vec::new();
        assert!(plain.write_compact_json(&mut line, usize::MAX));
        assert_eq!(line, serde_json::to_vec(&plain).unwrap());
        for refused in [
            // Both or neither receive time.
            r#"{"received_unix_nano":1,"vela_c":[1,0]}"#,
            r#"{"time_unix_nano":5}"#,
            // Unknown bits, a missing or a stray rewrite count.
            r#"{"vela_c":[1,1024]}"#,
            r#"{"vela_c":[1,512]}"#,
            r#"{"vela_c":[1,0,2]}"#,
            r#"{"vela_c":[1]}"#,
            // A restored member that is there as well.
            r#"{"time_unix_nano":5,"observed_time_unix_nano":5,"vela_c":[1,2]}"#,
            r#"{"severity_number":9,"severity_text":"INFO","vela_c":[1,256]}"#,
            r#"{"vela_c":[1,8],"attributes":{"otel.span":{}},"event_name":"x"}"#,
            r#"{"time_unix_nano":5,"vela_c":[1,1],"attributes":{"otel.span":{"start_unix_nano":"5"}}}"#,
            // What a restored member comes from is missing.
            r#"{"vela_c":[1,2]}"#,
            r#"{"time_unix_nano":0,"vela_c":[1,2]}"#,
            r#"{"time_unix_nano":5,"vela_c":[1,2],"attributes":{"otel.span":{}}}"#,
            r#"{"vela_c":[1,1],"attributes":{"otel.span":{}}}"#,
            r#"{"vela_c":[1,4],"attributes":{"otel.span":{"end_unix_nano":"9"}}}"#,
            r#"{"vela_c":[1,8]}"#,
            r#"{"vela_c":[1,128],"attributes":{"otel.span":"x"}}"#,
            r#"{"severity_number":0,"vela_c":[1,256]}"#,
            r#"{"severity_number":25,"vela_c":[1,256]}"#,
        ] {
            assert!(
                serde_json::from_str::<LogRecord>(refused).is_err(),
                "{refused}"
            );
            assert!(plain::record(refused).is_none(), "{refused}");
            assert!(RowView::parse(refused).is_none(), "{refused}");
            assert!(!decoder.is_intact_record(refused), "{refused}");
            assert!(decoder.decode(refused).is_none(), "{refused}");
        }
    }

    /// The fast checks of compact lines agree with restoring them, whatever
    /// one byte does to a line.
    #[test]
    fn compact_lines_are_checked_like_the_parser() {
        let mut decoder = LineDecoder::default();
        let _ = decoder.decode(&Definition::service("api").to_line(1));
        let mut log = compact_span();
        log.attributes.remove("otel.span");
        log.event_name = None;
        log.observed_time_unix_nano = log.time_unix_nano;
        let (mut checked, mut compact) = (0, 0);
        for record in [compact_span(), log] {
            let mut line = Vec::new();
            assert!(record.write_compact_json(&mut line, usize::MAX));
            for at in 0..=line.len() {
                for &byte in b"\"{}[],:019e.-x " {
                    let mut other = line.clone();
                    if at < line.len() {
                        other[at] = byte;
                    } else {
                        other.push(byte);
                    }
                    let Ok(text) = std::str::from_utf8(&other) else {
                        continue;
                    };
                    let parsed = serde_json::from_str::<LogRecord>(text);
                    if let Some(res) = plain::record(text) {
                        let parsed = parsed.as_ref().unwrap_or_else(|e| panic!("{text}: {e}"));
                        assert_eq!(parsed.res, res, "{text}");
                        checked += 1;
                        compact += usize::from(text.contains("vela_c"));
                    }
                    if decoder.is_intact_record(text) {
                        assert!(parsed.is_ok(), "{text}");
                    }
                    if let Some(view) = RowView::parse(text) {
                        let row = parsed.unwrap_or_else(|e| panic!("{text}: {e}"));
                        let row = row.into_row(None);
                        assert_eq!(view.ts_ms, row.ts_ms, "{text}");
                        assert_eq!(view.level, row.level, "{text}");
                        assert_eq!(view.event_name.as_deref(), row.code.as_deref(), "{text}");
                        let span = view.fields.iter().find(|(name, _)| name == "otel.span");
                        let span = span.map(|(_, value)| match value {
                            FieldView::Other(value) => value.clone().into_owned(),
                            FieldView::Text(text) => Value::from(text.as_ref()),
                        });
                        assert_eq!(span.as_ref(), row.fields.get("otel.span"), "{text}");
                    }
                }
            }
        }
        assert!(checked > 500 && compact > 500, "{checked} {compact}");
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
