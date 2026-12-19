//! Decode OTLP/JSON logs (`ExportLogsServiceRequest`, as written by the
//! `OTel` Collector file exporter) into Vela `record` records with shared
//! resource/scope [`Definition`]s.
//!
//! Decoding is lenient where `ProtoJSON` allows several forms (integers as
//! strings or numbers, enum names or numbers) and strict where a value would
//! be stored wrongly: a malformed log record is rejected and counted, and its
//! valid siblings continue.

mod attributes;
pub mod bounded_json;
pub mod proto;
pub mod signals;

pub use attributes::Attributes;
pub use bounded_json::{MAX_JSON_DEPTH, parse_json_bounded, parse_json_bounded_strict_numbers};
pub use proto::{
    decode_log_entries_protobuf, decode_logs_protobuf, decode_logs_protobuf_with_budget,
    decode_metrics_protobuf, decode_metrics_protobuf_with_budget, decode_partial_success_protobuf,
    decode_traces_protobuf, decode_traces_protobuf_with_budget, encode_logs_protobuf,
    encode_metrics_protobuf, encode_partial_success_protobuf, encode_rpc_status_protobuf,
};
pub use signals::{
    AggregationTemporality, DecodedMetrics, DecodedSpans, MAX_DECODED_BYTES, MAX_ITEMS_PER_REQUEST,
    MetricStreamIdentity, OtlpMetricData, OtlpMetricPoint, OtlpSpan, SpanEvent, SpanKind, SpanLink,
    SpanProjection, SpanStatusCode, decode_metrics_json, decode_metrics_json_with_budget,
    decode_traces_json, decode_traces_json_with_budget, estimate_map_bytes,
    estimate_metric_point_bytes, estimate_value_bytes, service_name_from_def,
};

use serde_json::{Map, Value};
use std::sync::Arc;
use vela_core::{Definition, LogRecord};

/// Longest accepted input line (one request document).
pub const MAX_LINE_BYTES: usize = 16 * 1024 * 1024;
/// Deepest accepted `AnyValue` nesting.
pub const MAX_DEPTH: usize = 32;
/// Most bytes of resource copies materialized for one request (each scope
/// holds its own copy of the resource in its definition).
pub const MAX_DEFINITION_BYTES: usize = 64 * 1024 * 1024;

/// One decoded request document.
#[derive(Debug, Default)]
pub struct Decoded<R = LogRecord> {
    /// Records with the definition they belong to.
    pub records: Vec<(Arc<Definition>, R)>,
    /// Malformed log records that were skipped.
    pub rejected: u64,
    /// Unknown fields that were ignored.
    pub unknown_fields: u64,
}

#[derive(Debug, thiserror::Error)]
pub enum DecodeError {
    #[error("line exceeds {MAX_LINE_BYTES} bytes")]
    TooLarge,
    #[error("invalid JSON: {0}")]
    Json(String),
    #[error("not an ExportLogsServiceRequest object")]
    NotLogs,
    #[error("malformed ExportLogsServiceRequest: `resourceLogs` is not an array")]
    Malformed,
    #[error("contains {0}; only logs are supported")]
    Unsupported(&'static str),
}

/// Decode one `ExportLogsServiceRequest` JSON document.
pub fn decode_request(line: &str, received_unix_nano: u64) -> Result<Decoded, DecodeError> {
    decode_request_with_budget(line, received_unix_nano, MAX_DECODED_BYTES)
}

/// Decode one `ExportLogsServiceRequest` JSON document within a caller-supplied
/// decoded memory budget (bounding JSON tree materialization before conversion).
pub fn decode_request_with_budget(
    line: &str,
    received_unix_nano: u64,
    max_decoded_bytes: usize,
) -> Result<Decoded, DecodeError> {
    decode_logs_json_inner(line, received_unix_nano, max_decoded_bytes, false)
}

/// Decode an OTLP/HTTP JSON `ExportLogsServiceRequest` where omitted/null `resourceLogs`
/// (e.g. `{}`) represents a valid empty export request per `ProtoJSON` semantics (R14#49).
pub fn decode_logs_json_request_with_budget(
    line: &str,
    received_unix_nano: u64,
    max_decoded_bytes: usize,
) -> Result<Decoded, DecodeError> {
    decode_logs_json_inner(line, received_unix_nano, max_decoded_bytes, true)
}

fn decode_logs_json_inner(
    line: &str,
    received_unix_nano: u64,
    max_decoded_bytes: usize,
    allow_empty_request: bool,
) -> Result<Decoded, DecodeError> {
    if line.len() > MAX_LINE_BYTES {
        return Err(DecodeError::TooLarge);
    }
    let budget = max_decoded_bytes.min(MAX_DECODED_BYTES);
    let doc = parse_json_bounded(line, budget, MAX_JSON_DEPTH)?;
    let Value::Object(doc) = doc else {
        return Err(if allow_empty_request {
            DecodeError::Malformed
        } else {
            DecodeError::NotLogs
        });
    };
    for (key, what) in [
        ("resourceMetrics", "metrics"),
        ("resource_metrics", "metrics"),
        ("resourceSpans", "spans"),
        ("resource_spans", "spans"),
    ] {
        if doc.get(key).is_some_and(|v| !is_empty(v)) {
            return Err(DecodeError::Unsupported(what));
        }
    }
    if doc.contains_key("resourceLogs") && doc.contains_key("resource_logs") {
        return Err(DecodeError::Malformed);
    }
    let mut out = Decoded::default();
    let mut definition_bytes = 0_usize;
    let mut decoded_bytes = 0_usize;
    let resource_logs = match strict_field(&doc, "resourceLogs", "resource_logs")? {
        None | Some(Value::Null) if allow_empty_request => return Ok(out),
        None => return Err(DecodeError::NotLogs),
        Some(v) => v,
    };
    let Value::Array(resource_logs) = resource_logs else {
        return Err(DecodeError::Malformed);
    };
    for rl in resource_logs {
        let Value::Object(rl) = rl else {
            out.rejected += 1;
            continue;
        };
        let scope_logs = match strict_field(rl, "scopeLogs", "scope_logs")? {
            None | Some(Value::Null) => continue,
            Some(Value::Array(arr)) => arr,
            Some(_) => return Err(DecodeError::Malformed),
        };
        let resource = match rl.get("resource") {
            None | Some(Value::Null) => None,
            Some(r) => {
                if let Ok(map) = decode_resource(r) {
                    Some(map)
                } else {
                    out.rejected += count_records_strict(scope_logs)?;
                    continue;
                }
            }
        };
        let resource_schema_url = strict_string_field(rl, "schemaUrl", "schema_url")?;
        let resource_bytes =
            resource.as_ref().map_or(0, signals::estimate_map_bytes) + resource_schema_url.len();
        for sl in scope_logs {
            let Value::Object(sl) = sl else {
                out.rejected += 1;
                continue;
            };
            let records_arr = match strict_field(sl, "logRecords", "log_records")? {
                None | Some(Value::Null) => continue,
                Some(Value::Array(arr)) => arr,
                Some(_) => return Err(DecodeError::Malformed),
            };
            let scope = match sl.get("scope") {
                None | Some(Value::Null) => None,
                Some(s) => {
                    if let Ok(map) = decode_scope(s) {
                        Some(map)
                    } else {
                        out.rejected += records_arr.len() as u64;
                        continue;
                    }
                }
            };
            let scope_schema_url = strict_string_field(sl, "schemaUrl", "schema_url")?;
            let scope_cost =
                scope.as_ref().map_or(0, signals::estimate_map_bytes) + scope_schema_url.len();
            let def_cost = resource_bytes.saturating_add(scope_cost);
            if records_arr.is_empty() {
                continue;
            }
            if definition_bytes.saturating_add(def_cost) > MAX_DEFINITION_BYTES
                || decoded_bytes.saturating_add(def_cost) > budget
            {
                out.rejected += records_arr.len() as u64;
                continue;
            }
            definition_bytes = definition_bytes.saturating_add(def_cost);
            decoded_bytes = decoded_bytes.saturating_add(def_cost);
            let def = Arc::new(Definition {
                resource: resource.clone(),
                resource_schema_url: resource_schema_url.clone(),
                scope,
                scope_schema_url,
            });
            for lr in records_arr {
                if out.records.len() >= MAX_ITEMS_PER_REQUEST || decoded_bytes >= budget {
                    out.rejected += 1;
                    continue;
                }
                match decode_record(lr, received_unix_nano, &mut out.unknown_fields) {
                    Some(rec) => {
                        let rec_cost = signals::estimate_log_record_bytes(&rec);
                        if decoded_bytes.saturating_add(rec_cost) > budget {
                            out.rejected += 1;
                            continue;
                        }
                        decoded_bytes = decoded_bytes.saturating_add(rec_cost);
                        out.records.push((Arc::clone(&def), rec));
                    }
                    None => out.rejected += 1,
                }
            }
        }
    }
    Ok(out)
}

fn is_empty(v: &Value) -> bool {
    matches!(v, Value::Null) || v.as_array().is_some_and(Vec::is_empty)
}

fn strict_field<'a>(
    obj: &'a Map<String, Value>,
    camel: &str,
    snake: &str,
) -> Result<Option<&'a Value>, DecodeError> {
    if camel != snake && obj.contains_key(camel) && obj.contains_key(snake) {
        return Err(DecodeError::Malformed);
    }
    Ok(obj.get(camel).or_else(|| obj.get(snake)))
}

fn strict_string_field(
    obj: &Map<String, Value>,
    camel: &str,
    snake: &str,
) -> Result<String, DecodeError> {
    match strict_field(obj, camel, snake)? {
        None | Some(Value::Null) => Ok(String::new()),
        Some(Value::String(s)) => Ok(s.clone()),
        Some(_) => Err(DecodeError::Malformed),
    }
}

fn count_records_strict(scope_logs: &[Value]) -> Result<u64, DecodeError> {
    let mut total = 0_u64;
    for sl in scope_logs {
        let Value::Object(sl) = sl else {
            total += 1;
            continue;
        };
        match strict_field(sl, "logRecords", "log_records")? {
            None | Some(Value::Null) => {}
            Some(Value::Array(arr)) => total += arr.len() as u64,
            Some(_) => return Err(DecodeError::Malformed),
        }
    }
    Ok(total)
}

/// Strict `ProtoJSON` alias reader: rejects conflicting `camelCase` + `snake_case` siblings (R16#34).
fn strict_field_bad<'a>(
    obj: &'a Map<String, Value>,
    camel: &str,
    snake: &str,
) -> Result<Option<&'a Value>, Bad> {
    if camel != snake && obj.contains_key(camel) && obj.contains_key(snake) {
        return Err(Bad);
    }
    Ok(obj.get(camel).or_else(|| obj.get(snake)))
}

/// Bad input marker; the caller decides what is rejected.
pub(crate) struct Bad;

pub(crate) fn decode_resource(v: &Value) -> Result<Map<String, Value>, Bad> {
    let obj = v.as_object().ok_or(Bad)?;
    let mut out = Map::new();
    match obj.get("attributes") {
        None | Some(Value::Null) => {}
        Some(attrs) => {
            out.insert("attributes".into(), Value::Object(decode_kvs(attrs, 0)?));
        }
    }
    let dropped = match strict_field_bad(obj, "droppedAttributesCount", "dropped_attributes_count")?
    {
        None | Some(Value::Null) => 0,
        Some(v) => u64::from(u32::try_from(parse_u64(v)?).map_err(|_| Bad)?),
    };
    if dropped > 0 {
        out.insert("dropped_attributes_count".into(), Value::from(dropped));
    }
    Ok(out)
}

pub(crate) fn decode_scope(v: &Value) -> Result<Map<String, Value>, Bad> {
    let obj = v.as_object().ok_or(Bad)?;
    let mut out = decode_resource(v)?;
    for key in ["name", "version"] {
        match obj.get(key) {
            None | Some(Value::Null) => {}
            Some(Value::String(s)) => {
                if !s.is_empty() {
                    out.insert(key.into(), Value::from(s.as_str()));
                }
            }
            Some(_) => return Err(Bad),
        }
    }
    Ok(out)
}

const RECORD_FIELDS: &[&str] = &[
    "timeUnixNano",
    "time_unix_nano",
    "observedTimeUnixNano",
    "observed_time_unix_nano",
    "severityNumber",
    "severity_number",
    "severityText",
    "severity_text",
    "body",
    "attributes",
    "droppedAttributesCount",
    "dropped_attributes_count",
    "flags",
    "traceId",
    "trace_id",
    "spanId",
    "span_id",
    "eventName",
    "event_name",
];

fn decode_record(v: &Value, received: u64, unknown: &mut u64) -> Option<LogRecord> {
    let obj = v.as_object()?;
    *unknown += obj
        .keys()
        .filter(|k| !RECORD_FIELDS.contains(&k.as_str()))
        .count() as u64;
    let time = |camel, snake| -> Result<Option<u64>, Bad> {
        match strict_field_bad(obj, camel, snake)? {
            None | Some(Value::Null) => Ok(None),
            Some(v) => Ok(Some(parse_u64(v)?).filter(|&t| t > 0)),
        }
    };
    let opt_str = |camel, snake| -> Option<Option<String>> {
        match strict_field_bad(obj, camel, snake).ok()? {
            None | Some(Value::Null) => Some(None),
            Some(Value::String(s)) => Some((!s.is_empty()).then(|| s.clone())),
            Some(_) => None,
        }
    };
    let time_unix_nano = time("timeUnixNano", "time_unix_nano").ok()?;
    let observed_time_unix_nano = time("observedTimeUnixNano", "observed_time_unix_nano").ok()?;
    let severity_number = match strict_field_bad(obj, "severityNumber", "severity_number").ok()? {
        None | Some(Value::Null) => None,
        Some(v) => Some(parse_severity(v)?).filter(|&n| n > 0),
    };
    let severity_text = opt_str("severityText", "severity_text")?;
    let body = match obj.get("body") {
        None | Some(Value::Null) => None,
        Some(v) => decode_any(v, 0).ok()?,
    };
    let attributes = match obj.get("attributes") {
        None | Some(Value::Null) => Map::new(),
        Some(v) => decode_kvs(v, 0).ok()?,
    };
    let dropped_attributes_count =
        match strict_field_bad(obj, "droppedAttributesCount", "dropped_attributes_count").ok()? {
            None | Some(Value::Null) => 0,
            Some(v) => u32::try_from(parse_u64(v).ok()?).ok()?,
        };
    let flags = match obj.get("flags") {
        None | Some(Value::Null) => 0,
        Some(v) => u32::try_from(parse_u64(v).ok()?).ok()?,
    };
    let trace_id = hex_id(strict_field_bad(obj, "traceId", "trace_id").ok()?, 32)?;
    let span_id = hex_id(strict_field_bad(obj, "spanId", "span_id").ok()?, 16)?;
    let event_name = opt_str("eventName", "event_name")?;
    Some(LogRecord {
        redaction: None,
        time_unix_nano,
        observed_time_unix_nano,
        received_unix_nano: received,
        severity_number,
        severity_text,
        body,
        attributes,
        dropped_attributes_count,
        trace_id,
        span_id,
        flags,
        event_name,
        res: None,
        vela_service_id: None,
    })
}

/// `Some(None)`: absent (missing, empty, or all zero); `None`: invalid.
#[allow(clippy::option_option)]
fn hex_id(v: Option<&Value>, len: usize) -> Option<Option<String>> {
    let s = match v {
        None | Some(Value::Null) => return Some(None),
        Some(Value::String(s)) => s,
        Some(_) => return None,
    };
    if s.is_empty() {
        return Some(None);
    }
    if s.len() != len || !s.bytes().all(|b| b.is_ascii_hexdigit()) {
        return None;
    }
    if s.bytes().all(|b| b == b'0') {
        return Some(None);
    }
    Some(Some(s.to_ascii_lowercase()))
}

fn parse_severity(v: &Value) -> Option<u8> {
    if let Some(name) = v.as_str()
        && let Some(rest) = name.strip_prefix("SEVERITY_NUMBER_")
    {
        return severity_by_name(rest);
    }
    let n = parse_u64(v).ok()?;
    u8::try_from(n).ok().filter(|&n| n <= 24)
}

fn severity_by_name(name: &str) -> Option<u8> {
    let (base, rest) = [
        ("UNSPECIFIED", 0),
        ("TRACE", 1),
        ("DEBUG", 5),
        ("INFO", 9),
        ("WARN", 13),
        ("ERROR", 17),
        ("FATAL", 21),
    ]
    .into_iter()
    .find_map(|(prefix, base)| name.strip_prefix(prefix).map(|rest| (base, rest)))?;
    if base == 0 {
        return rest.is_empty().then_some(0);
    }
    match rest {
        "" => Some(base),
        "2" => Some(base + 1),
        "3" => Some(base + 2),
        "4" => Some(base + 3),
        _ => None,
    }
}

/// An unsigned integer in any `ProtoJSON` form: number, string, exponent, or
/// `1.0`, as long as it is an exact in-range integer.
pub(crate) fn parse_u64(v: &Value) -> Result<u64, Bad> {
    match v {
        Value::Number(n) => n
            .as_u64()
            .or_else(|| n.as_f64().and_then(exact_u64))
            .ok_or(Bad),
        Value::String(s) => s
            .parse::<u64>()
            .ok()
            .or_else(|| decimal_integer(s).and_then(|n| u64::try_from(n).ok()))
            .ok_or(Bad),
        _ => Err(Bad),
    }
}

pub(crate) fn parse_i64(v: &Value) -> Result<i64, Bad> {
    match v {
        Value::Number(n) => n
            .as_i64()
            .or_else(|| n.as_f64().and_then(exact_i64))
            .ok_or(Bad),
        Value::String(s) => s
            .parse::<i64>()
            .ok()
            .or_else(|| decimal_integer(s).and_then(|n| i64::try_from(n).ok()))
            .ok_or(Bad),
        _ => Err(Bad),
    }
}

/// An exact integer written in decimal or exponent form (`"1.0"`,
/// `"1796028773002000001.0"`, `"1.5e3"`), without going through `f64`.
fn decimal_integer(s: &str) -> Option<i128> {
    let (neg, s) = match s.strip_prefix('-') {
        Some(rest) => (true, rest),
        None => (false, s.strip_prefix('+').unwrap_or(s)),
    };
    let (mantissa, exp) = match s.find(['e', 'E']) {
        Some(i) => (&s[..i], s[i + 1..].parse::<i32>().ok()?),
        None => (s, 0),
    };
    let (int_part, frac_part) = mantissa.split_once('.').unwrap_or((mantissa, ""));
    if int_part.is_empty() && frac_part.is_empty()
        || !int_part
            .bytes()
            .chain(frac_part.bytes())
            .all(|b| b.is_ascii_digit())
    {
        return None;
    }
    // digits × 10^(exp − fraction length)
    let digits = format!("{int_part}{frac_part}");
    let shift = i64::from(exp) - i64::try_from(frac_part.len()).ok()?;
    let digits = digits.trim_start_matches('0');
    let (digits, shift) = if shift < 0 {
        let cut = usize::try_from(-shift).ok()?;
        if cut > digits.len() {
            // Every digit is fractional: an integer only if all are zero.
            return digits.is_empty().then_some(0);
        }
        let (keep, dropped) = digits.split_at(digits.len() - cut);
        if dropped.bytes().any(|b| b != b'0') {
            return None;
        }
        (keep, 0)
    } else {
        (digits, shift)
    };
    if digits.is_empty() {
        return Some(0);
    }
    if i64::try_from(digits.len()).ok()? + shift > 39 {
        return None;
    }
    let mut n: i128 = digits.parse().ok()?;
    for _ in 0..shift {
        n = n.checked_mul(10)?;
    }
    Some(if neg { -n } else { n })
}

// 2^64 and 2^63 as f64; values at or above them are out of range.
const TWO_POW_64: f64 = 18_446_744_073_709_551_616.0;
const TWO_POW_63: f64 = 9_223_372_036_854_775_808.0;

fn exact_u64(f: f64) -> Option<u64> {
    (f.fract() == 0.0 && (0.0..TWO_POW_64).contains(&f)).then_some(f as u64)
}

fn exact_i64(f: f64) -> Option<i64> {
    (f.fract() == 0.0 && (-TWO_POW_63..TWO_POW_63).contains(&f)).then_some(f as i64)
}

/// A `KeyValue` list as a JSON object (later duplicates win).
pub(crate) fn decode_kvs(v: &Value, depth: usize) -> Result<Map<String, Value>, Bad> {
    if depth > MAX_DEPTH {
        return Err(Bad);
    }
    let list = v.as_array().ok_or(Bad)?;
    let mut out = Map::new();
    for kv in list {
        let kv = kv.as_object().ok_or(Bad)?;
        let key = kv.get("key").and_then(Value::as_str).ok_or(Bad)?;
        let value = match kv.get("value") {
            None | Some(Value::Null) => Value::Null,
            Some(v) => decode_any(v, depth + 1)?.unwrap_or(Value::Null),
        };
        out.insert(key.to_owned(), value);
    }
    Ok(out)
}

/// An `AnyValue` as local JSON (`Ok(None)` for an empty value).
/// Ignores unrecognized extension fields, treats `null` arms as unset, and rejects conflicts
/// only among recognized populated oneof arms (R17#44).
fn decode_any(v: &Value, depth: usize) -> Result<Option<Value>, Bad> {
    if depth > MAX_DEPTH {
        return Err(Bad);
    }
    let obj = v.as_object().ok_or(Bad)?;
    let mut selected: Option<(&str, &Value)> = None;
    for (k, val) in obj {
        let is_known = matches!(
            k.as_str(),
            "stringValue"
                | "string_value"
                | "boolValue"
                | "bool_value"
                | "intValue"
                | "int_value"
                | "doubleValue"
                | "double_value"
                | "bytesValue"
                | "bytes_value"
                | "arrayValue"
                | "array_value"
                | "kvlistValue"
                | "kvlist_value"
        );
        if !is_known || val.is_null() {
            continue;
        }
        if selected.is_some() {
            return Err(Bad);
        }
        selected = Some((k.as_str(), val));
    }
    let Some((kind, inner)) = selected else {
        return Ok(None);
    };
    let out = match kind {
        "stringValue" | "string_value" => Value::from(inner.as_str().ok_or(Bad)?),
        "boolValue" | "bool_value" => Value::from(inner.as_bool().ok_or(Bad)?),
        "intValue" | "int_value" => Value::from(parse_i64(inner)?),
        "doubleValue" | "double_value" => double(inner)?,
        "bytesValue" | "bytes_value" => {
            // Validate & canonicalize standard/URL-safe padded/unpadded base64 on ingress (R14#47).
            let b64 = inner.as_str().ok_or(Bad)?;
            let raw = proto::base64_decode_flexible(b64).ok_or(Bad)?;
            serde_json::json!({"@t": "bytes", "v": proto::base64_encode(&raw)})
        }
        "arrayValue" | "array_value" => {
            let values =
                inner
                    .as_object()
                    .ok_or(Bad)?
                    .get("values")
                    .map_or(Ok(Vec::new()), |vals| {
                        vals.as_array()
                            .ok_or(Bad)?
                            .iter()
                            .map(|v| Ok(decode_any(v, depth + 1)?.unwrap_or(Value::Null)))
                            .collect::<Result<Vec<_>, Bad>>()
                    })?;
            Value::Array(values)
        }
        "kvlistValue" | "kvlist_value" => {
            let values = inner.as_object().ok_or(Bad)?.get("values");
            let map = match values {
                None => Map::new(),
                Some(vals) => decode_kvs(vals, depth + 1)?,
            };
            if map.contains_key("@t") {
                let pairs = map
                    .into_iter()
                    .map(|(k, v)| Value::Array(vec![Value::from(k), v]))
                    .collect();
                serde_json::json!({"@t": "kvlist", "v": Value::Array(pairs)})
            } else {
                Value::Object(map)
            }
        }
        _ => return Err(Bad),
    };
    Ok(Some(out))
}

fn double(v: &Value) -> Result<Value, Bad> {
    let f = match v {
        Value::Number(n) => n.as_f64().ok_or(Bad)?,
        Value::String(s) => match s.as_str() {
            "NaN" | "Infinity" | "-Infinity" => {
                return Ok(serde_json::json!({"@t": "f64", "v": s}));
            }
            other => other.parse::<f64>().map_err(|_| Bad)?,
        },
        _ => return Err(Bad),
    };
    // serde_json writes finite f64 with a `.` or exponent, keeping the type.
    serde_json::Number::from_f64(f)
        .map(Value::Number)
        .ok_or(Bad)
}

#[cfg(test)]
mod tests;
