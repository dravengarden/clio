//! Zero-macro OTLP v1 Protobuf wire decoder and encoder built directly on
//! `prost::encoding` so Clio supports standard `application/x-protobuf`
//! OTLP/HTTP without pulling `protoc`, `tonic`, or duplicate `syn` versions.

use crate::signals::{
    AggregationTemporality, DecodedMetrics, DecodedSpans, MAX_DECODED_BYTES, MAX_ITEMS_PER_REQUEST,
    OtlpMetricData, OtlpMetricPoint, OtlpSpan, SpanEvent, SpanKind, SpanLink, SpanStatusCode,
    estimate_map_bytes, estimate_span_bytes, estimate_value_bytes, metric_stream_fingerprint,
    service_name_from_def,
};
use crate::{DecodeError, Decoded, MAX_DEFINITION_BYTES, MAX_DEPTH, MAX_LINE_BYTES};
use clio_core::{Buckets, Definition, ExpHistogram, LogRecord, Number};
use prost::encoding::{self, DecodeContext, WireType};
use serde_json::{Map, Value};
use std::collections::BTreeMap;
use std::sync::Arc;

#[derive(Debug)]
struct ProtoErr(String);

impl From<prost::DecodeError> for ProtoErr {
    fn from(e: prost::DecodeError) -> Self {
        Self(e.to_string())
    }
}

impl From<ProtoErr> for DecodeError {
    fn from(err: ProtoErr) -> Self {
        Self::Json(format!("invalid protobuf: {}", err.0))
    }
}

impl From<prost::DecodeError> for DecodeError {
    fn from(err: prost::DecodeError) -> Self {
        Self::Json(format!("invalid protobuf: {err}"))
    }
}

fn decode_len_delimited<'a>(buf: &mut &'a [u8]) -> Result<&'a [u8], ProtoErr> {
    let len = encoding::decode_varint(buf)? as usize;
    if len > buf.len() {
        return Err(ProtoErr("buffer underflow".into()));
    }
    let (head, tail) = buf.split_at(len);
    *buf = tail;
    Ok(head)
}

fn lower_hex(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(bytes.len() * 2);
    for b in bytes {
        use std::fmt::Write;
        let _ = write!(&mut out, "{b:02x}");
    }
    out
}

fn base64_encode(bytes: &[u8]) -> String {
    const TABLE: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = String::with_capacity(bytes.len().div_ceil(3) * 4);
    for chunk in bytes.chunks(3) {
        let b0 = u32::from(chunk[0]);
        let b1 = if chunk.len() > 1 {
            u32::from(chunk[1])
        } else {
            0
        };
        let b2 = if chunk.len() > 2 {
            u32::from(chunk[2])
        } else {
            0
        };
        let n = (b0 << 16) | (b1 << 8) | b2;
        out.push(TABLE[((n >> 18) & 0x3f) as usize] as char);
        out.push(TABLE[((n >> 12) & 0x3f) as usize] as char);
        out.push(if chunk.len() > 1 {
            TABLE[((n >> 6) & 0x3f) as usize] as char
        } else {
            '='
        });
        out.push(if chunk.len() > 2 {
            TABLE[(n & 0x3f) as usize] as char
        } else {
            '='
        });
    }
    out
}

#[allow(clippy::many_single_char_names)]
fn base64_decode(s: &str) -> Option<Vec<u8>> {
    let bytes: Vec<u8> = s.bytes().filter(|b| !b.is_ascii_whitespace()).collect();
    if !bytes.len().is_multiple_of(4) {
        return None;
    }
    let val = |b: u8| -> Option<u32> {
        match b {
            b'A'..=b'Z' => Some(u32::from(b - b'A')),
            b'a'..=b'z' => Some(u32::from(b - b'a' + 26)),
            b'0'..=b'9' => Some(u32::from(b - b'0' + 52)),
            b'+' => Some(62),
            b'/' => Some(63),
            _ => None,
        }
    };
    let mut out = Vec::with_capacity(bytes.len() / 4 * 3);
    for chunk in bytes.chunks_exact(4) {
        let a = val(chunk[0])?;
        let b = val(chunk[1])?;
        let pad1 = chunk[2] == b'=';
        let pad2 = chunk[3] == b'=';
        let c = if pad1 { 0 } else { val(chunk[2])? };
        let d = if pad2 { 0 } else { val(chunk[3])? };
        let n = (a << 18) | (b << 12) | (c << 6) | d;
        out.push(((n >> 16) & 0xff) as u8);
        if !pad1 {
            out.push(((n >> 8) & 0xff) as u8);
        }
        if !pad2 {
            out.push((n & 0xff) as u8);
        }
    }
    Some(out)
}

fn decode_any_value(mut buf: &[u8], depth: usize) -> Result<Value, ProtoErr> {
    if depth > MAX_DEPTH {
        return Err(ProtoErr("AnyValue nesting too deep".into()));
    }
    let ctx = DecodeContext::default();
    let mut out = Value::Null;
    while !buf.is_empty() {
        let (tag, wire) = encoding::decode_key(&mut buf)?;
        match tag {
            1 => {
                let mut s = String::new();
                encoding::string::merge(wire, &mut s, &mut buf, ctx.clone())?;
                out = Value::String(s);
            }
            2 => {
                let mut b = false;
                encoding::bool::merge(wire, &mut b, &mut buf, ctx.clone())?;
                out = Value::Bool(b);
            }
            3 => {
                let mut n = 0_i64;
                encoding::int64::merge(wire, &mut n, &mut buf, ctx.clone())?;
                out = Value::from(n);
            }
            4 => {
                let mut f = 0.0_f64;
                encoding::double::merge(wire, &mut f, &mut buf, ctx.clone())?;
                out = if f.is_finite() {
                    Value::from(f)
                } else {
                    let label = if f.is_nan() {
                        "NaN"
                    } else if f.is_sign_positive() {
                        "Infinity"
                    } else {
                        "-Infinity"
                    };
                    serde_json::json!({"@t": "f64", "v": label})
                };
            }
            5 => {
                let sub = decode_len_delimited(&mut buf)?;
                out = Value::Array(decode_array_value(sub, depth + 1)?);
            }
            6 => {
                let sub = decode_len_delimited(&mut buf)?;
                let map = decode_kvlist_value(sub, depth + 1)?;
                out = if map.contains_key("@t") {
                    let pairs = map
                        .into_iter()
                        .map(|(k, v)| Value::Array(vec![Value::from(k), v]))
                        .collect();
                    serde_json::json!({"@t": "kvlist", "v": Value::Array(pairs)})
                } else {
                    Value::Object(map)
                };
            }
            7 => {
                let mut raw = Vec::new();
                encoding::bytes::merge(wire, &mut raw, &mut buf, ctx.clone())?;
                out = serde_json::json!({"@t": "bytes", "v": base64_encode(&raw)});
            }
            _ => encoding::skip_field(wire, tag, &mut buf, ctx.clone())?,
        }
    }
    Ok(out)
}

fn decode_array_value(mut buf: &[u8], depth: usize) -> Result<Vec<Value>, ProtoErr> {
    let ctx = DecodeContext::default();
    let mut values = Vec::new();
    while !buf.is_empty() {
        let (tag, wire) = encoding::decode_key(&mut buf)?;
        if tag == 1 && wire == WireType::LengthDelimited {
            let sub = decode_len_delimited(&mut buf)?;
            values.push(decode_any_value(sub, depth + 1)?);
        } else {
            encoding::skip_field(wire, tag, &mut buf, ctx.clone())?;
        }
    }
    Ok(values)
}

fn decode_kv(mut buf: &[u8], depth: usize) -> Result<(String, Value), ProtoErr> {
    let ctx = DecodeContext::default();
    let mut key = String::new();
    let mut val = Value::Null;
    while !buf.is_empty() {
        let (tag, wire) = encoding::decode_key(&mut buf)?;
        match tag {
            1 => encoding::string::merge(wire, &mut key, &mut buf, ctx.clone())?,
            2 if wire == WireType::LengthDelimited => {
                let sub = decode_len_delimited(&mut buf)?;
                val = decode_any_value(sub, depth + 1)?;
            }
            _ => encoding::skip_field(wire, tag, &mut buf, ctx.clone())?,
        }
    }
    Ok((key, val))
}

fn decode_kvlist_value(mut buf: &[u8], depth: usize) -> Result<Map<String, Value>, ProtoErr> {
    let ctx = DecodeContext::default();
    let mut out = Map::new();
    while !buf.is_empty() {
        let (tag, wire) = encoding::decode_key(&mut buf)?;
        if tag == 1 && wire == WireType::LengthDelimited {
            let sub = decode_len_delimited(&mut buf)?;
            let (k, v) = decode_kv(sub, depth + 1)?;
            if !k.is_empty() {
                out.insert(k, v);
            }
        } else {
            encoding::skip_field(wire, tag, &mut buf, ctx.clone())?;
        }
    }
    Ok(out)
}

fn decode_resource_pb(mut buf: &[u8]) -> Result<Map<String, Value>, ProtoErr> {
    let ctx = DecodeContext::default();
    let mut attrs = Map::new();
    let mut dropped = 0_u32;
    while !buf.is_empty() {
        let (tag, wire) = encoding::decode_key(&mut buf)?;
        match tag {
            1 if wire == WireType::LengthDelimited => {
                let sub = decode_len_delimited(&mut buf)?;
                let (k, v) = decode_kv(sub, 0)?;
                if !k.is_empty() {
                    attrs.insert(k, v);
                }
            }
            2 => encoding::uint32::merge(wire, &mut dropped, &mut buf, ctx.clone())?,
            _ => encoding::skip_field(wire, tag, &mut buf, ctx.clone())?,
        }
    }
    let mut out = Map::new();
    if !attrs.is_empty() {
        out.insert("attributes".into(), Value::Object(attrs));
    }
    if dropped > 0 {
        out.insert("dropped_attributes_count".into(), Value::from(dropped));
    }
    Ok(out)
}

fn decode_scope_pb(mut buf: &[u8]) -> Result<Map<String, Value>, ProtoErr> {
    let ctx = DecodeContext::default();
    let mut name = String::new();
    let mut version = String::new();
    let mut attrs = Map::new();
    let mut dropped = 0_u32;
    while !buf.is_empty() {
        let (tag, wire) = encoding::decode_key(&mut buf)?;
        match tag {
            1 => encoding::string::merge(wire, &mut name, &mut buf, ctx.clone())?,
            2 => encoding::string::merge(wire, &mut version, &mut buf, ctx.clone())?,
            3 if wire == WireType::LengthDelimited => {
                let sub = decode_len_delimited(&mut buf)?;
                let (k, v) = decode_kv(sub, 0)?;
                if !k.is_empty() {
                    attrs.insert(k, v);
                }
            }
            4 => encoding::uint32::merge(wire, &mut dropped, &mut buf, ctx.clone())?,
            _ => encoding::skip_field(wire, tag, &mut buf, ctx.clone())?,
        }
    }
    let mut out = Map::new();
    if !name.is_empty() {
        out.insert("name".into(), Value::String(name));
    }
    if !version.is_empty() {
        out.insert("version".into(), Value::String(version));
    }
    if !attrs.is_empty() {
        out.insert("attributes".into(), Value::Object(attrs));
    }
    if dropped > 0 {
        out.insert("dropped_attributes_count".into(), Value::from(dropped));
    }
    Ok(out)
}

/// Decode an OTLP/Protobuf `ExportLogsServiceRequest` with per-request memory and count caps.
pub fn decode_logs_protobuf(
    mut buf: &[u8],
    received_unix_nano: u64,
) -> Result<Decoded, DecodeError> {
    if buf.len() > MAX_LINE_BYTES {
        return Err(DecodeError::TooLarge);
    }
    let ctx = DecodeContext::default();
    let mut out = Decoded::default();
    let mut def_bytes = 0_usize;
    let mut decoded_bytes = 0_usize;
    while !buf.is_empty() {
        let (tag, wire) = encoding::decode_key(&mut buf)?;
        if tag == 1 && wire == WireType::LengthDelimited {
            let sub = decode_len_delimited(&mut buf)?;
            decode_resource_logs_pb(
                sub,
                received_unix_nano,
                &mut def_bytes,
                &mut decoded_bytes,
                &mut out,
            )?;
        } else {
            encoding::skip_field(wire, tag, &mut buf, ctx.clone())?;
        }
    }
    Ok(out)
}

fn decode_resource_logs_pb(
    mut buf: &[u8],
    received_unix_nano: u64,
    def_bytes: &mut usize,
    decoded_bytes: &mut usize,
    out: &mut Decoded,
) -> Result<(), ProtoErr> {
    let ctx = DecodeContext::default();
    let mut resource = None;
    let mut schema_url = String::new();
    let mut scope_slices: Vec<&[u8]> = Vec::new();
    while !buf.is_empty() {
        let (tag, wire) = encoding::decode_key(&mut buf)?;
        match tag {
            1 if wire == WireType::LengthDelimited => {
                let sub = decode_len_delimited(&mut buf)?;
                resource = Some(decode_resource_pb(sub)?);
            }
            2 if wire == WireType::LengthDelimited => {
                scope_slices.push(decode_len_delimited(&mut buf)?);
            }
            3 => encoding::string::merge(wire, &mut schema_url, &mut buf, ctx.clone())?,
            _ => encoding::skip_field(wire, tag, &mut buf, ctx.clone())?,
        }
    }
    let res_cost = resource.as_ref().map_or(0, estimate_map_bytes) + schema_url.len();
    for sl in scope_slices {
        decode_scope_logs_pb(
            sl,
            resource.as_ref(),
            res_cost,
            &schema_url,
            received_unix_nano,
            def_bytes,
            decoded_bytes,
            out,
        )?;
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn decode_scope_logs_pb(
    mut buf: &[u8],
    resource: Option<&Map<String, Value>>,
    res_cost: usize,
    resource_schema_url: &str,
    received_unix_nano: u64,
    def_bytes: &mut usize,
    decoded_bytes: &mut usize,
    out: &mut Decoded,
) -> Result<(), ProtoErr> {
    let ctx = DecodeContext::default();
    let mut scope = None;
    let mut scope_schema_url = String::new();
    let mut record_slices: Vec<&[u8]> = Vec::new();
    while !buf.is_empty() {
        let (tag, wire) = encoding::decode_key(&mut buf)?;
        match tag {
            1 if wire == WireType::LengthDelimited => {
                let sub = decode_len_delimited(&mut buf)?;
                scope = Some(decode_scope_pb(sub)?);
            }
            2 if wire == WireType::LengthDelimited => {
                let slice = decode_len_delimited(&mut buf)?;
                if out.records.len().saturating_add(record_slices.len()) < MAX_ITEMS_PER_REQUEST {
                    record_slices.push(slice);
                } else {
                    out.rejected += 1;
                }
            }
            3 => encoding::string::merge(wire, &mut scope_schema_url, &mut buf, ctx.clone())?,
            _ => encoding::skip_field(wire, tag, &mut buf, ctx.clone())?,
        }
    }
    if record_slices.is_empty() {
        return Ok(());
    }
    if def_bytes.saturating_add(res_cost) > MAX_DEFINITION_BYTES {
        out.rejected += record_slices.len() as u64;
        return Ok(());
    }
    *def_bytes += res_cost;
    let def = Arc::new(Definition {
        resource: resource.cloned(),
        resource_schema_url: resource_schema_url.to_owned(),
        scope,
        scope_schema_url,
    });
    for rec_bytes in record_slices {
        if out.records.len() >= MAX_ITEMS_PER_REQUEST || *decoded_bytes >= MAX_DECODED_BYTES {
            out.rejected += 1;
            continue;
        }
        match decode_log_record_pb(rec_bytes, received_unix_nano) {
            Ok(rec) => {
                let cost = 128
                    + rec.body.as_ref().map_or(0, estimate_value_bytes)
                    + estimate_map_bytes(&rec.attributes);
                if decoded_bytes.saturating_add(cost) > MAX_DECODED_BYTES {
                    out.rejected += 1;
                    continue;
                }
                *decoded_bytes += cost;
                out.records.push((Arc::clone(&def), rec));
            }
            Err(_) => out.rejected += 1,
        }
    }
    Ok(())
}

fn decode_log_record_pb(mut buf: &[u8], received_unix_nano: u64) -> Result<LogRecord, ProtoErr> {
    let ctx = DecodeContext::default();
    let mut time_unix_nano = 0_u64;
    let mut observed_time_unix_nano = 0_u64;
    let mut severity_number = 0_i32;
    let mut severity_text = String::new();
    let mut body = None;
    let mut attributes = Map::new();
    let mut dropped_attributes_count = 0_u32;
    let mut flags = 0_u32;
    let mut trace_id = Vec::new();
    let mut span_id = Vec::new();
    let mut event_name = String::new();

    while !buf.is_empty() {
        let (tag, wire) = encoding::decode_key(&mut buf)?;
        match tag {
            1 => encoding::fixed64::merge(wire, &mut time_unix_nano, &mut buf, ctx.clone())?,
            2 => encoding::int32::merge(wire, &mut severity_number, &mut buf, ctx.clone())?,
            3 => encoding::string::merge(wire, &mut severity_text, &mut buf, ctx.clone())?,
            5 if wire == WireType::LengthDelimited => {
                let sub = decode_len_delimited(&mut buf)?;
                body = Some(decode_any_value(sub, 0)?);
            }
            6 if wire == WireType::LengthDelimited => {
                let sub = decode_len_delimited(&mut buf)?;
                let (k, v) = decode_kv(sub, 0)?;
                if !k.is_empty() {
                    attributes.insert(k, v);
                }
            }
            7 => {
                encoding::uint32::merge(
                    wire,
                    &mut dropped_attributes_count,
                    &mut buf,
                    ctx.clone(),
                )?;
            }
            8 => encoding::fixed32::merge(wire, &mut flags, &mut buf, ctx.clone())?,
            9 => encoding::bytes::merge(wire, &mut trace_id, &mut buf, ctx.clone())?,
            10 => encoding::bytes::merge(wire, &mut span_id, &mut buf, ctx.clone())?,
            11 => {
                encoding::fixed64::merge(
                    wire,
                    &mut observed_time_unix_nano,
                    &mut buf,
                    ctx.clone(),
                )?;
            }
            12 => encoding::string::merge(wire, &mut event_name, &mut buf, ctx.clone())?,
            _ => encoding::skip_field(wire, tag, &mut buf, ctx.clone())?,
        }
    }

    let sev_num = (1..=24)
        .contains(&severity_number)
        .then_some(severity_number as u8);
    let trace_hex =
        (trace_id.len() == 16 && trace_id.iter().any(|&b| b != 0)).then(|| lower_hex(&trace_id));
    let span_hex =
        (span_id.len() == 8 && span_id.iter().any(|&b| b != 0)).then(|| lower_hex(&span_id));

    Ok(LogRecord {
        time_unix_nano: (time_unix_nano > 0).then_some(time_unix_nano),
        observed_time_unix_nano: (observed_time_unix_nano > 0).then_some(observed_time_unix_nano),
        received_unix_nano,
        res: None,
        severity_number: sev_num,
        severity_text: (!severity_text.is_empty()).then_some(severity_text),
        body,
        attributes,
        dropped_attributes_count,
        flags,
        trace_id: trace_hex,
        span_id: span_hex,
        event_name: (!event_name.is_empty()).then_some(event_name),
    })
}

/// Decode an OTLP/Protobuf `ExportTraceServiceRequest` with per-request budgets.
pub fn decode_traces_protobuf(
    mut buf: &[u8],
    received_unix_nano: u64,
) -> Result<DecodedSpans, DecodeError> {
    if buf.len() > MAX_LINE_BYTES {
        return Err(DecodeError::TooLarge);
    }
    let ctx = DecodeContext::default();
    let mut out = DecodedSpans::default();
    let mut def_bytes = 0_usize;
    let mut decoded_bytes = 0_usize;
    while !buf.is_empty() {
        let (tag, wire) = encoding::decode_key(&mut buf)?;
        if tag == 1 && wire == WireType::LengthDelimited {
            let sub = decode_len_delimited(&mut buf)?;
            decode_resource_spans_pb(
                sub,
                received_unix_nano,
                &mut def_bytes,
                &mut decoded_bytes,
                &mut out,
            )?;
        } else {
            encoding::skip_field(wire, tag, &mut buf, ctx.clone())?;
        }
    }
    Ok(out)
}

fn decode_resource_spans_pb(
    mut buf: &[u8],
    received_unix_nano: u64,
    def_bytes: &mut usize,
    decoded_bytes: &mut usize,
    out: &mut DecodedSpans,
) -> Result<(), ProtoErr> {
    let ctx = DecodeContext::default();
    let mut resource = None;
    let mut schema_url = String::new();
    let mut scope_slices: Vec<&[u8]> = Vec::new();
    while !buf.is_empty() {
        let (tag, wire) = encoding::decode_key(&mut buf)?;
        match tag {
            1 if wire == WireType::LengthDelimited => {
                resource = Some(decode_resource_pb(decode_len_delimited(&mut buf)?)?);
            }
            2 if wire == WireType::LengthDelimited => {
                scope_slices.push(decode_len_delimited(&mut buf)?);
            }
            3 => encoding::string::merge(wire, &mut schema_url, &mut buf, ctx.clone())?,
            _ => encoding::skip_field(wire, tag, &mut buf, ctx.clone())?,
        }
    }
    let res_cost = resource.as_ref().map_or(0, estimate_map_bytes) + schema_url.len();
    for ss in scope_slices {
        decode_scope_spans_pb(
            ss,
            resource.as_ref(),
            res_cost,
            &schema_url,
            received_unix_nano,
            def_bytes,
            decoded_bytes,
            out,
        )?;
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn decode_scope_spans_pb(
    mut buf: &[u8],
    resource: Option<&Map<String, Value>>,
    res_cost: usize,
    resource_schema_url: &str,
    received_unix_nano: u64,
    def_bytes: &mut usize,
    decoded_bytes: &mut usize,
    out: &mut DecodedSpans,
) -> Result<(), ProtoErr> {
    let ctx = DecodeContext::default();
    let mut scope = None;
    let mut scope_schema_url = String::new();
    let mut span_slices: Vec<&[u8]> = Vec::new();
    while !buf.is_empty() {
        let (tag, wire) = encoding::decode_key(&mut buf)?;
        match tag {
            1 if wire == WireType::LengthDelimited => {
                scope = Some(decode_scope_pb(decode_len_delimited(&mut buf)?)?);
            }
            2 if wire == WireType::LengthDelimited => {
                let slice = decode_len_delimited(&mut buf)?;
                if out.spans.len().saturating_add(span_slices.len()) < MAX_ITEMS_PER_REQUEST {
                    span_slices.push(slice);
                } else {
                    out.rejected += 1;
                }
            }
            3 => encoding::string::merge(wire, &mut scope_schema_url, &mut buf, ctx.clone())?,
            _ => encoding::skip_field(wire, tag, &mut buf, ctx.clone())?,
        }
    }
    if span_slices.is_empty() {
        return Ok(());
    }
    if def_bytes.saturating_add(res_cost) > MAX_DEFINITION_BYTES {
        out.rejected += span_slices.len() as u64;
        return Ok(());
    }
    *def_bytes += res_cost;
    let def = Arc::new(Definition {
        resource: resource.cloned(),
        resource_schema_url: resource_schema_url.to_owned(),
        scope,
        scope_schema_url,
    });
    for raw in span_slices {
        if out.spans.len() >= MAX_ITEMS_PER_REQUEST || *decoded_bytes >= MAX_DECODED_BYTES {
            out.rejected += 1;
            continue;
        }
        match decode_span_pb(raw, received_unix_nano) {
            Ok(span) => {
                let cost = estimate_span_bytes(&span);
                if decoded_bytes.saturating_add(cost) > MAX_DECODED_BYTES {
                    out.rejected += 1;
                    continue;
                }
                *decoded_bytes += cost;
                out.spans.push((Arc::clone(&def), span));
            }
            Err(_) => out.rejected += 1,
        }
    }
    Ok(())
}

fn decode_span_pb(mut buf: &[u8], received_unix_nano: u64) -> Result<OtlpSpan, ProtoErr> {
    let ctx = DecodeContext::default();
    let mut trace_id = Vec::new();
    let mut span_id = Vec::new();
    let mut trace_state = String::new();
    let mut parent_span_id = Vec::new();
    let mut name = String::new();
    let mut kind = 0_i32;
    let mut start_time_unix_nano = 0_u64;
    let mut end_time_unix_nano = 0_u64;
    let mut attributes = Map::new();
    let mut dropped_attributes_count = 0_u32;
    let mut events = Vec::new();
    let mut dropped_events_count = 0_u32;
    let mut links = Vec::new();
    let mut dropped_links_count = 0_u32;
    let mut status_code = SpanStatusCode::Unset;
    let mut status_message = None;
    let mut flags = 0_u32;

    while !buf.is_empty() {
        let (tag, wire) = encoding::decode_key(&mut buf)?;
        match tag {
            1 => encoding::bytes::merge(wire, &mut trace_id, &mut buf, ctx.clone())?,
            2 => encoding::bytes::merge(wire, &mut span_id, &mut buf, ctx.clone())?,
            3 => encoding::string::merge(wire, &mut trace_state, &mut buf, ctx.clone())?,
            4 => encoding::bytes::merge(wire, &mut parent_span_id, &mut buf, ctx.clone())?,
            5 => encoding::string::merge(wire, &mut name, &mut buf, ctx.clone())?,
            6 => encoding::int32::merge(wire, &mut kind, &mut buf, ctx.clone())?,
            7 => {
                encoding::fixed64::merge(wire, &mut start_time_unix_nano, &mut buf, ctx.clone())?;
            }
            8 => encoding::fixed64::merge(wire, &mut end_time_unix_nano, &mut buf, ctx.clone())?,
            9 if wire == WireType::LengthDelimited => {
                let (k, v) = decode_kv(decode_len_delimited(&mut buf)?, 0)?;
                if !k.is_empty() {
                    attributes.insert(k, v);
                }
            }
            10 => {
                encoding::uint32::merge(
                    wire,
                    &mut dropped_attributes_count,
                    &mut buf,
                    ctx.clone(),
                )?;
            }
            11 if wire == WireType::LengthDelimited => {
                events.push(decode_span_event_pb(decode_len_delimited(&mut buf)?)?);
            }
            12 => {
                encoding::uint32::merge(wire, &mut dropped_events_count, &mut buf, ctx.clone())?;
            }
            13 if wire == WireType::LengthDelimited => {
                links.push(decode_span_link_pb(decode_len_delimited(&mut buf)?)?);
            }
            14 => {
                encoding::uint32::merge(wire, &mut dropped_links_count, &mut buf, ctx.clone())?;
            }
            15 if wire == WireType::LengthDelimited => {
                let mut st = decode_len_delimited(&mut buf)?;
                let mut msg = String::new();
                let mut code = 0_i32;
                while !st.is_empty() {
                    let (stag, swire) = encoding::decode_key(&mut st)?;
                    match stag {
                        2 => encoding::string::merge(swire, &mut msg, &mut st, ctx.clone())?,
                        3 => encoding::int32::merge(swire, &mut code, &mut st, ctx.clone())?,
                        _ => encoding::skip_field(swire, stag, &mut st, ctx.clone())?,
                    }
                }
                status_code = SpanStatusCode::from_proto(code);
                if !msg.is_empty() {
                    status_message = Some(msg);
                }
            }
            16 => encoding::fixed32::merge(wire, &mut flags, &mut buf, ctx.clone())?,
            _ => encoding::skip_field(wire, tag, &mut buf, ctx.clone())?,
        }
    }

    Ok(OtlpSpan {
        trace_id: lower_hex(&trace_id),
        span_id: lower_hex(&span_id),
        parent_span_id: (!parent_span_id.is_empty() && parent_span_id.iter().any(|&b| b != 0))
            .then(|| lower_hex(&parent_span_id)),
        trace_state: (!trace_state.is_empty()).then_some(trace_state),
        name,
        kind: SpanKind::from_proto(kind),
        start_time_unix_nano,
        end_time_unix_nano,
        received_unix_nano,
        status_code,
        status_message,
        attributes,
        dropped_attributes_count,
        events,
        dropped_events_count,
        links,
        dropped_links_count,
        flags,
    })
}

fn decode_span_event_pb(mut buf: &[u8]) -> Result<SpanEvent, ProtoErr> {
    let ctx = DecodeContext::default();
    let mut time_unix_nano = 0_u64;
    let mut name = String::new();
    let mut attributes = Map::new();
    let mut dropped_attributes_count = 0_u32;
    while !buf.is_empty() {
        let (tag, wire) = encoding::decode_key(&mut buf)?;
        match tag {
            1 => encoding::fixed64::merge(wire, &mut time_unix_nano, &mut buf, ctx.clone())?,
            2 => encoding::string::merge(wire, &mut name, &mut buf, ctx.clone())?,
            3 if wire == WireType::LengthDelimited => {
                let (k, v) = decode_kv(decode_len_delimited(&mut buf)?, 0)?;
                if !k.is_empty() {
                    attributes.insert(k, v);
                }
            }
            4 => {
                encoding::uint32::merge(
                    wire,
                    &mut dropped_attributes_count,
                    &mut buf,
                    ctx.clone(),
                )?;
            }
            _ => encoding::skip_field(wire, tag, &mut buf, ctx.clone())?,
        }
    }
    Ok(SpanEvent {
        time_unix_nano,
        name,
        attributes,
        dropped_attributes_count,
    })
}

fn decode_span_link_pb(mut buf: &[u8]) -> Result<SpanLink, ProtoErr> {
    let ctx = DecodeContext::default();
    let mut trace_id = Vec::new();
    let mut span_id = Vec::new();
    let mut trace_state = String::new();
    let mut attributes = Map::new();
    let mut dropped_attributes_count = 0_u32;
    let mut flags = 0_u32;
    while !buf.is_empty() {
        let (tag, wire) = encoding::decode_key(&mut buf)?;
        match tag {
            1 => encoding::bytes::merge(wire, &mut trace_id, &mut buf, ctx.clone())?,
            2 => encoding::bytes::merge(wire, &mut span_id, &mut buf, ctx.clone())?,
            3 => encoding::string::merge(wire, &mut trace_state, &mut buf, ctx.clone())?,
            4 if wire == WireType::LengthDelimited => {
                let (k, v) = decode_kv(decode_len_delimited(&mut buf)?, 0)?;
                if !k.is_empty() {
                    attributes.insert(k, v);
                }
            }
            5 => {
                encoding::uint32::merge(
                    wire,
                    &mut dropped_attributes_count,
                    &mut buf,
                    ctx.clone(),
                )?;
            }
            6 => encoding::fixed32::merge(wire, &mut flags, &mut buf, ctx.clone())?,
            _ => encoding::skip_field(wire, tag, &mut buf, ctx.clone())?,
        }
    }
    Ok(SpanLink {
        trace_id: lower_hex(&trace_id),
        span_id: lower_hex(&span_id),
        trace_state: (!trace_state.is_empty()).then_some(trace_state),
        attributes,
        dropped_attributes_count,
        flags,
    })
}

/// Decode an OTLP/Protobuf `ExportMetricsServiceRequest` with per-request budgets.
pub fn decode_metrics_protobuf(
    mut buf: &[u8],
    received_unix_nano: u64,
) -> Result<DecodedMetrics, DecodeError> {
    if buf.len() > MAX_LINE_BYTES {
        return Err(DecodeError::TooLarge);
    }
    let ctx = DecodeContext::default();
    let mut out = DecodedMetrics::default();
    let mut decoded_bytes = 0_usize;
    while !buf.is_empty() {
        let (tag, wire) = encoding::decode_key(&mut buf)?;
        if tag == 1 && wire == WireType::LengthDelimited {
            let sub = decode_len_delimited(&mut buf)?;
            decode_resource_metrics_pb(sub, received_unix_nano, &mut decoded_bytes, &mut out)?;
        } else {
            encoding::skip_field(wire, tag, &mut buf, ctx.clone())?;
        }
    }
    Ok(out)
}

fn decode_resource_metrics_pb(
    mut buf: &[u8],
    received_unix_nano: u64,
    decoded_bytes: &mut usize,
    out: &mut DecodedMetrics,
) -> Result<(), ProtoErr> {
    let ctx = DecodeContext::default();
    let mut resource = None;
    let mut resource_schema_url = String::new();
    let mut scope_slices: Vec<&[u8]> = Vec::new();
    while !buf.is_empty() {
        let (tag, wire) = encoding::decode_key(&mut buf)?;
        match tag {
            1 if wire == WireType::LengthDelimited => {
                resource = Some(decode_resource_pb(decode_len_delimited(&mut buf)?)?);
            }
            2 if wire == WireType::LengthDelimited => {
                scope_slices.push(decode_len_delimited(&mut buf)?);
            }
            3 => encoding::string::merge(wire, &mut resource_schema_url, &mut buf, ctx.clone())?,
            _ => encoding::skip_field(wire, tag, &mut buf, ctx.clone())?,
        }
    }
    let def = Definition {
        resource: resource.clone(),
        resource_schema_url: resource_schema_url.clone(),
        scope: None,
        scope_schema_url: String::new(),
    };
    let service: Arc<str> = Arc::from(service_name_from_def(&def));
    for sm in scope_slices {
        decode_scope_metrics_pb(
            sm,
            &service,
            resource.as_ref(),
            &resource_schema_url,
            received_unix_nano,
            decoded_bytes,
            out,
        )?;
    }
    Ok(())
}

fn decode_scope_metrics_pb(
    mut buf: &[u8],
    service: &Arc<str>,
    resource: Option<&Map<String, Value>>,
    resource_schema_url: &str,
    received_unix_nano: u64,
    decoded_bytes: &mut usize,
    out: &mut DecodedMetrics,
) -> Result<(), ProtoErr> {
    let ctx = DecodeContext::default();
    let mut scope = None;
    let mut scope_schema_url = String::new();
    let mut metric_slices: Vec<&[u8]> = Vec::new();
    while !buf.is_empty() {
        let (tag, wire) = encoding::decode_key(&mut buf)?;
        match tag {
            1 if wire == WireType::LengthDelimited => {
                scope = Some(decode_scope_pb(decode_len_delimited(&mut buf)?)?);
            }
            2 if wire == WireType::LengthDelimited => {
                metric_slices.push(decode_len_delimited(&mut buf)?);
            }
            3 => encoding::string::merge(wire, &mut scope_schema_url, &mut buf, ctx.clone())?,
            _ => encoding::skip_field(wire, tag, &mut buf, ctx.clone())?,
        }
    }
    let stream_fp: Arc<str> = Arc::from(metric_stream_fingerprint(
        resource,
        resource_schema_url,
        scope.as_ref(),
        &scope_schema_url,
    ));
    for sub in metric_slices {
        decode_metric_pb(
            sub,
            service,
            &stream_fp,
            received_unix_nano,
            decoded_bytes,
            out,
        )?;
    }
    Ok(())
}

fn decode_metric_pb(
    mut buf: &[u8],
    service: &Arc<str>,
    stream_fp: &Arc<str>,
    received_unix_nano: u64,
    decoded_bytes: &mut usize,
    out: &mut DecodedMetrics,
) -> Result<(), ProtoErr> {
    let ctx = DecodeContext::default();
    let mut name = String::new();
    let mut unit = String::new();
    let mut gauge_buf = None;
    let mut sum_buf = None;
    let mut hist_buf = None;
    let mut exp_hist_buf = None;
    let mut summary_buf = None;
    while !buf.is_empty() {
        let (tag, wire) = encoding::decode_key(&mut buf)?;
        match tag {
            1 => encoding::string::merge(wire, &mut name, &mut buf, ctx.clone())?,
            3 => encoding::string::merge(wire, &mut unit, &mut buf, ctx.clone())?,
            5 if wire == WireType::LengthDelimited => {
                gauge_buf = Some(decode_len_delimited(&mut buf)?);
            }
            7 if wire == WireType::LengthDelimited => {
                sum_buf = Some(decode_len_delimited(&mut buf)?);
            }
            9 if wire == WireType::LengthDelimited => {
                hist_buf = Some(decode_len_delimited(&mut buf)?);
            }
            10 if wire == WireType::LengthDelimited => {
                exp_hist_buf = Some(decode_len_delimited(&mut buf)?);
            }
            11 if wire == WireType::LengthDelimited => {
                summary_buf = Some(decode_len_delimited(&mut buf)?);
            }
            _ => encoding::skip_field(wire, tag, &mut buf, ctx.clone())?,
        }
    }
    if name.is_empty() {
        out.rejected += 1;
        return Ok(());
    }
    let name: Arc<str> = Arc::from(name);
    let unit: Arc<str> = Arc::from(unit);
    if let Some(g) = gauge_buf {
        decode_number_container_pb(
            g,
            service,
            stream_fp,
            &name,
            &unit,
            false,
            received_unix_nano,
            decoded_bytes,
            out,
        )?;
    }
    if let Some(s) = sum_buf {
        decode_number_container_pb(
            s,
            service,
            stream_fp,
            &name,
            &unit,
            true,
            received_unix_nano,
            decoded_bytes,
            out,
        )?;
    }
    if let Some(h) = hist_buf {
        // Explicit-bucket histograms are not collapsed into scalar sums; reject explicitly.
        out.rejected += count_pb_data_points(h).max(1);
    }
    if let Some(sum_raw) = summary_buf {
        // Legacy Summary data points are unsupported; reject explicitly.
        out.rejected += count_pb_data_points(sum_raw).max(1);
    }
    if let Some(eh) = exp_hist_buf {
        decode_exp_hist_container_pb(
            eh,
            service,
            stream_fp,
            &name,
            &unit,
            received_unix_nano,
            decoded_bytes,
            out,
        )?;
    }
    Ok(())
}

fn count_pb_data_points(mut buf: &[u8]) -> u64 {
    let ctx = DecodeContext::default();
    let mut n = 0_u64;
    while !buf.is_empty() {
        let Ok((tag, wire)) = encoding::decode_key(&mut buf) else {
            break;
        };
        if tag == 1 && wire == WireType::LengthDelimited {
            if decode_len_delimited(&mut buf).is_err() {
                break;
            }
            n += 1;
        } else if encoding::skip_field(wire, tag, &mut buf, ctx.clone()).is_err() {
            break;
        }
    }
    n
}

#[allow(clippy::too_many_arguments)]
fn decode_number_container_pb(
    mut buf: &[u8],
    service: &Arc<str>,
    stream_fp: &Arc<str>,
    name: &Arc<str>,
    unit: &Arc<str>,
    is_sum: bool,
    received_unix_nano: u64,
    decoded_bytes: &mut usize,
    out: &mut DecodedMetrics,
) -> Result<(), ProtoErr> {
    let ctx = DecodeContext::default();
    let mut dp_slices: Vec<&[u8]> = Vec::new();
    let mut temporality = AggregationTemporality::Unspecified;
    let mut is_monotonic = false;
    while !buf.is_empty() {
        let (tag, wire) = encoding::decode_key(&mut buf)?;
        match tag {
            1 if wire == WireType::LengthDelimited => {
                let slice = decode_len_delimited(&mut buf)?;
                if out.points.len().saturating_add(dp_slices.len()) < MAX_ITEMS_PER_REQUEST {
                    dp_slices.push(slice);
                } else {
                    out.rejected += 1;
                }
            }
            2 if is_sum => {
                let mut t = 0_i32;
                encoding::int32::merge(wire, &mut t, &mut buf, ctx.clone())?;
                temporality = AggregationTemporality::from_proto(t);
            }
            3 if is_sum => {
                encoding::bool::merge(wire, &mut is_monotonic, &mut buf, ctx.clone())?;
            }
            _ => encoding::skip_field(wire, tag, &mut buf, ctx.clone())?,
        }
    }
    for mut dp in dp_slices {
        if out.points.len() >= MAX_ITEMS_PER_REQUEST || *decoded_bytes >= MAX_DECODED_BYTES {
            out.rejected += 1;
            continue;
        }
        let mut attrs = BTreeMap::new();
        let mut start_ns = 0_u64;
        let mut time_ns = received_unix_nano;
        let mut num: Option<Number> = None;
        let mut flags = 0_u32;
        let mut attr_bytes = 0_usize;
        while !dp.is_empty() {
            let (dtag, dwire) = encoding::decode_key(&mut dp)?;
            match dtag {
                2 => encoding::fixed64::merge(dwire, &mut start_ns, &mut dp, ctx.clone())?,
                3 => encoding::fixed64::merge(dwire, &mut time_ns, &mut dp, ctx.clone())?,
                4 => {
                    let mut f = 0.0_f64;
                    encoding::double::merge(dwire, &mut f, &mut dp, ctx.clone())?;
                    if f.is_finite() {
                        num = Some(Number::double(f));
                    }
                }
                6 => {
                    let mut i = 0_i64;
                    encoding::sfixed64::merge(dwire, &mut i, &mut dp, ctx.clone())?;
                    num = Some(Number::int(i));
                }
                7 if dwire == WireType::LengthDelimited => {
                    let (k, v) = decode_kv(decode_len_delimited(&mut dp)?, 0)?;
                    if !k.is_empty() {
                        attr_bytes += 24 + k.len() + estimate_value_bytes(&v);
                        attrs.insert(k, v);
                    }
                }
                8 => encoding::uint32::merge(dwire, &mut flags, &mut dp, ctx.clone())?,
                _ => encoding::skip_field(dwire, dtag, &mut dp, ctx.clone())?,
            }
        }
        if flags & 1 != 0 {
            out.rejected += 1;
            continue;
        }
        if let Some(val) = num {
            let cost = 96 + attr_bytes;
            if decoded_bytes.saturating_add(cost) > MAX_DECODED_BYTES {
                out.rejected += 1;
                continue;
            }
            *decoded_bytes += cost;
            let data = if is_sum {
                OtlpMetricData::Sum {
                    value: val,
                    temporality,
                    is_monotonic,
                }
            } else {
                OtlpMetricData::Gauge(val)
            };
            out.points.push(OtlpMetricPoint {
                service: Arc::clone(service),
                stream_fingerprint: Arc::clone(stream_fp),
                name: Arc::clone(name),
                unit: Arc::clone(unit),
                start_time_unix_nano: start_ns,
                time_unix_nano: time_ns,
                attributes: attrs,
                data,
            });
        } else {
            out.rejected += 1;
        }
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn decode_exp_hist_container_pb(
    mut buf: &[u8],
    service: &Arc<str>,
    stream_fp: &Arc<str>,
    name: &Arc<str>,
    unit: &Arc<str>,
    received_unix_nano: u64,
    decoded_bytes: &mut usize,
    out: &mut DecodedMetrics,
) -> Result<(), ProtoErr> {
    let ctx = DecodeContext::default();
    let mut dp_slices: Vec<&[u8]> = Vec::new();
    let mut temporality = AggregationTemporality::Unspecified;
    while !buf.is_empty() {
        let (tag, wire) = encoding::decode_key(&mut buf)?;
        match tag {
            1 if wire == WireType::LengthDelimited => {
                let slice = decode_len_delimited(&mut buf)?;
                if out.points.len().saturating_add(dp_slices.len()) < MAX_ITEMS_PER_REQUEST {
                    dp_slices.push(slice);
                } else {
                    out.rejected += 1;
                }
            }
            2 => {
                let mut t = 0_i32;
                encoding::int32::merge(wire, &mut t, &mut buf, ctx.clone())?;
                temporality = AggregationTemporality::from_proto(t);
            }
            _ => encoding::skip_field(wire, tag, &mut buf, ctx.clone())?,
        }
    }
    for mut dp in dp_slices {
        if out.points.len() >= MAX_ITEMS_PER_REQUEST || *decoded_bytes >= MAX_DECODED_BYTES {
            out.rejected += 1;
            continue;
        }
        let mut attrs = BTreeMap::new();
        let mut attr_bytes = 0_usize;
        let mut start_ns = 0_u64;
        let mut time_ns = received_unix_nano;
        let mut count = 0_u64;
        let mut sum = None;
        let mut scale = 0_i32;
        let mut zero_count = 0_u64;
        let mut positive = Buckets::default();
        let mut negative = Buckets::default();
        let mut min = None;
        let mut max = None;
        let mut zero_threshold = 0.0_f64;
        let mut flags = 0_u32;

        while !dp.is_empty() {
            let (dtag, dwire) = encoding::decode_key(&mut dp)?;
            match dtag {
                1 if dwire == WireType::LengthDelimited => {
                    let (k, v) = decode_kv(decode_len_delimited(&mut dp)?, 0)?;
                    if !k.is_empty() {
                        attr_bytes += 24 + k.len() + estimate_value_bytes(&v);
                        attrs.insert(k, v);
                    }
                }
                2 => encoding::fixed64::merge(dwire, &mut start_ns, &mut dp, ctx.clone())?,
                3 => encoding::fixed64::merge(dwire, &mut time_ns, &mut dp, ctx.clone())?,
                4 => encoding::fixed64::merge(dwire, &mut count, &mut dp, ctx.clone())?,
                5 => {
                    let mut f = 0.0_f64;
                    encoding::double::merge(dwire, &mut f, &mut dp, ctx.clone())?;
                    if f.is_finite() {
                        sum = Some(f);
                    }
                }
                6 => encoding::sint32::merge(dwire, &mut scale, &mut dp, ctx.clone())?,
                7 => encoding::fixed64::merge(dwire, &mut zero_count, &mut dp, ctx.clone())?,
                8 if dwire == WireType::LengthDelimited => {
                    positive = decode_buckets_pb(decode_len_delimited(&mut dp)?)?;
                }
                9 if dwire == WireType::LengthDelimited => {
                    negative = decode_buckets_pb(decode_len_delimited(&mut dp)?)?;
                }
                10 => encoding::uint32::merge(dwire, &mut flags, &mut dp, ctx.clone())?,
                12 => {
                    let mut f = 0.0_f64;
                    encoding::double::merge(dwire, &mut f, &mut dp, ctx.clone())?;
                    if f.is_finite() {
                        min = Some(f);
                    }
                }
                13 => {
                    let mut f = 0.0_f64;
                    encoding::double::merge(dwire, &mut f, &mut dp, ctx.clone())?;
                    if f.is_finite() {
                        max = Some(f);
                    }
                }
                14 => {
                    let mut f = 0.0_f64;
                    encoding::double::merge(dwire, &mut f, &mut dp, ctx.clone())?;
                    if f.is_finite() {
                        zero_threshold = f;
                    }
                }
                _ => encoding::skip_field(dwire, dtag, &mut dp, ctx.clone())?,
            }
        }
        if flags & 1 != 0 {
            out.rejected += 1;
            continue;
        }
        let hist = ExpHistogram {
            count,
            sum: sum.unwrap_or(f64::NAN),
            min: min.unwrap_or(f64::NAN),
            max: max.unwrap_or(f64::NAN),
            scale,
            zero_count,
            zero_threshold,
            positive,
            negative,
        };
        let cost = 128
            + attr_bytes
            + (hist.positive.bucket_counts.len() + hist.negative.bucket_counts.len()) * 8;
        if decoded_bytes.saturating_add(cost) > MAX_DECODED_BYTES {
            out.rejected += 1;
            continue;
        }
        *decoded_bytes += cost;
        out.points.push(OtlpMetricPoint {
            service: Arc::clone(service),
            stream_fingerprint: Arc::clone(stream_fp),
            name: Arc::clone(name),
            unit: Arc::clone(unit),
            start_time_unix_nano: start_ns,
            time_unix_nano: time_ns,
            attributes: attrs,
            data: OtlpMetricData::ExpHistogram {
                histogram: hist,
                temporality,
            },
        });
    }
    Ok(())
}

fn decode_buckets_pb(mut buf: &[u8]) -> Result<Buckets, ProtoErr> {
    let ctx = DecodeContext::default();
    let mut offset = 0_i32;
    let mut bucket_counts = Vec::new();
    while !buf.is_empty() {
        let (tag, wire) = encoding::decode_key(&mut buf)?;
        match tag {
            1 => encoding::sint32::merge(wire, &mut offset, &mut buf, ctx.clone())?,
            2 => encoding::uint64::merge_repeated(wire, &mut bucket_counts, &mut buf, ctx.clone())?,
            _ => encoding::skip_field(wire, tag, &mut buf, ctx.clone())?,
        }
    }
    Ok(Buckets {
        offset,
        bucket_counts,
    })
}

// ---------------------------------------------------------------------------
// Minimal Protobuf encoders (RemoteSink otlp_http, partialSuccess, tests).

fn write_len_delimited(tag: u32, payload: &[u8], out: &mut Vec<u8>) {
    encoding::encode_key(tag, WireType::LengthDelimited, out);
    encoding::encode_varint(payload.len() as u64, out);
    out.extend_from_slice(payload);
}

/// Encode an OTLP `Export*ServiceResponse` containing `partial_success`
/// (field 1 = `partial_success { 1: rejected_count (int64), 2: error_message }`).
#[must_use]
pub fn encode_partial_success_protobuf(rejected: u64, error_message: &str) -> Vec<u8> {
    let mut inner = Vec::new();
    let rej = i64::try_from(rejected).unwrap_or(i64::MAX);
    if rej > 0 {
        encoding::int64::encode(1, &rej, &mut inner);
    }
    if !error_message.is_empty() {
        encoding::string::encode(2, &error_message.to_owned(), &mut inner);
    }
    let mut resp = Vec::new();
    if !inner.is_empty() {
        write_len_delimited(1, &inner, &mut resp);
    }
    resp
}

fn encode_any_value(v: &Value, out: &mut Vec<u8>) {
    match v {
        Value::String(s) => encoding::string::encode(1, s, out),
        Value::Bool(b) => encoding::bool::encode(2, b, out),
        Value::Number(n) => {
            if let Some(i) = n.as_i64() {
                encoding::int64::encode(3, &i, out);
            } else if let Some(f) = n.as_f64() {
                encoding::double::encode(4, &f, out);
            }
        }
        Value::Array(items) => {
            let mut arr = Vec::new();
            for item in items {
                let mut sub = Vec::new();
                encode_any_value(item, &mut sub);
                write_len_delimited(1, &sub, &mut arr);
            }
            write_len_delimited(5, &arr, out);
        }
        Value::Object(map) => {
            // Unwrap canonical Clio `@t` typed representations back to native OTLP wire types.
            if let Some(Value::String(tag)) = map.get("@t")
                && map.len() == 2
                && let Some(val) = map.get("v")
            {
                match tag.as_str() {
                    "bytes" => {
                        if let Some(b64) = val.as_str()
                            && let Some(raw) = base64_decode(b64)
                        {
                            encoding::bytes::encode(7, &raw, out);
                            return;
                        }
                    }
                    "f64" => {
                        if let Some(label) = val.as_str() {
                            let f = match label {
                                "NaN" => f64::NAN,
                                "Infinity" => f64::INFINITY,
                                "-Infinity" => f64::NEG_INFINITY,
                                _ => 0.0,
                            };
                            encoding::double::encode(4, &f, out);
                            return;
                        }
                    }
                    "kvlist" => {
                        if let Some(pairs) = val.as_array() {
                            let mut kvl = Vec::new();
                            for pair in pairs {
                                if let Some(arr) = pair.as_array()
                                    && arr.len() == 2
                                    && let Some(k) = arr[0].as_str()
                                {
                                    encode_kv(k, &arr[1], 1, &mut kvl);
                                }
                            }
                            write_len_delimited(6, &kvl, out);
                            return;
                        }
                    }
                    _ => {}
                }
            }
            let mut kvl = Vec::new();
            for (k, val) in map {
                encode_kv(k, val, 1, &mut kvl);
            }
            write_len_delimited(6, &kvl, out);
        }
        Value::Null => {}
    }
}

fn encode_kv(k: &str, v: &Value, outer_tag: u32, out: &mut Vec<u8>) {
    let mut kv = Vec::new();
    encoding::string::encode(1, &k.to_owned(), &mut kv);
    let mut av = Vec::new();
    encode_any_value(v, &mut av);
    if !av.is_empty() {
        write_len_delimited(2, &av, &mut kv);
    }
    write_len_delimited(outer_tag, &kv, out);
}

fn decode_hex_bytes(hex: &str) -> Option<Vec<u8>> {
    let bytes = hex.as_bytes();
    if !bytes.len().is_multiple_of(2) {
        return None;
    }
    let mut out = Vec::with_capacity(bytes.len() / 2);
    for pair in bytes.chunks_exact(2) {
        let nibble = |b: u8| match b {
            b'0'..=b'9' => Some(b - b'0'),
            b'a'..=b'f' => Some(b - b'a' + 10),
            b'A'..=b'F' => Some(b - b'A' + 10),
            _ => None,
        };
        out.push((nibble(pair[0])? << 4) | nibble(pair[1])?);
    }
    Some(out)
}

/// Encode Clio records into a standard OTLP/Protobuf `ExportLogsServiceRequest`,
/// preserving flags, drop counts, schema URLs, scope attributes, and `@t` values.
#[must_use]
pub fn encode_logs_protobuf(items: &[(Arc<Definition>, LogRecord)]) -> Vec<u8> {
    let mut req = Vec::new();
    for (def, rec) in items {
        let mut lr = Vec::new();
        if let Some(t) = rec.time_unix_nano {
            encoding::fixed64::encode(1, &t, &mut lr);
        }
        if let Some(sev) = rec.severity_number {
            let n = i32::from(sev);
            encoding::int32::encode(2, &n, &mut lr);
        }
        if let Some(st) = &rec.severity_text {
            encoding::string::encode(3, st, &mut lr);
        }
        if let Some(body) = &rec.body {
            let mut av = Vec::new();
            encode_any_value(body, &mut av);
            write_len_delimited(5, &av, &mut lr);
        }
        for (k, v) in &rec.attributes {
            encode_kv(k, v, 6, &mut lr);
        }
        if rec.dropped_attributes_count > 0 {
            encoding::uint32::encode(7, &rec.dropped_attributes_count, &mut lr);
        }
        if rec.flags > 0 {
            encoding::fixed32::encode(8, &rec.flags, &mut lr);
        }
        if let Some(tid) = rec.trace_id.as_deref().and_then(decode_hex_bytes) {
            encoding::bytes::encode(9, &tid, &mut lr);
        }
        if let Some(sid) = rec.span_id.as_deref().and_then(decode_hex_bytes) {
            encoding::bytes::encode(10, &sid, &mut lr);
        }
        if let Some(obs) = rec.observed_time_unix_nano {
            encoding::fixed64::encode(11, &obs, &mut lr);
        }
        if let Some(ev) = &rec.event_name {
            encoding::string::encode(12, ev, &mut lr);
        }

        let mut sl = Vec::new();
        if let Some(scope) = &def.scope {
            let mut sb = Vec::new();
            if let Some(name) = scope.get("name").and_then(Value::as_str) {
                encoding::string::encode(1, &name.to_owned(), &mut sb);
            }
            if let Some(ver) = scope.get("version").and_then(Value::as_str) {
                encoding::string::encode(2, &ver.to_owned(), &mut sb);
            }
            if let Some(attrs) = scope.get("attributes").and_then(Value::as_object) {
                for (k, v) in attrs {
                    encode_kv(k, v, 3, &mut sb);
                }
            }
            if let Some(dropped) = scope
                .get("dropped_attributes_count")
                .and_then(Value::as_u64)
                .and_then(|d| u32::try_from(d).ok())
                && dropped > 0
            {
                encoding::uint32::encode(4, &dropped, &mut sb);
            }
            write_len_delimited(1, &sb, &mut sl);
        }
        write_len_delimited(2, &lr, &mut sl);
        if !def.scope_schema_url.is_empty() {
            encoding::string::encode(3, &def.scope_schema_url, &mut sl);
        }

        let mut rl = Vec::new();
        if let Some(res) = &def.resource {
            let mut rb = Vec::new();
            if let Some(attrs) = res.get("attributes").and_then(Value::as_object) {
                for (k, v) in attrs {
                    encode_kv(k, v, 1, &mut rb);
                }
            }
            if let Some(dropped) = res
                .get("dropped_attributes_count")
                .and_then(Value::as_u64)
                .and_then(|d| u32::try_from(d).ok())
                && dropped > 0
            {
                encoding::uint32::encode(2, &dropped, &mut rb);
            }
            write_len_delimited(1, &rb, &mut rl);
        }
        write_len_delimited(2, &sl, &mut rl);
        if !def.resource_schema_url.is_empty() {
            encoding::string::encode(3, &def.resource_schema_url, &mut rl);
        }
        write_len_delimited(1, &rl, &mut req);
    }
    req
}

fn encode_number_dp(pt: &OtlpMetricPoint, num: &Number) -> Vec<u8> {
    let mut dp = Vec::new();
    if pt.start_time_unix_nano > 0 {
        encoding::fixed64::encode(2, &pt.start_time_unix_nano, &mut dp);
    }
    encoding::fixed64::encode(3, &pt.time_unix_nano, &mut dp);
    if let Some(i) = num.as_int {
        encoding::sfixed64::encode(6, &i, &mut dp);
    } else if let Some(f) = num.as_double {
        encoding::double::encode(4, &f, &mut dp);
    }
    for (k, v) in &pt.attributes {
        encode_kv(k, v, 7, &mut dp);
    }
    dp
}

fn encode_buckets_pb(b: &Buckets) -> Vec<u8> {
    let mut out = Vec::new();
    if b.offset != 0 {
        encoding::sint32::encode(1, &b.offset, &mut out);
    }
    if !b.bucket_counts.is_empty() {
        encoding::uint64::encode_packed(2, &b.bucket_counts, &mut out);
    }
    out
}

/// Encode typed metric points into a standard OTLP/Protobuf `ExportMetricsServiceRequest`,
/// preserving integer precision, aggregation temporality, monotonicity, and `ExpHistogram`s.
#[must_use]
pub fn encode_metrics_protobuf(points: &[OtlpMetricPoint]) -> Vec<u8> {
    let mut req = Vec::new();
    for pt in points {
        let mut metric = Vec::new();
        encoding::string::encode(1, &pt.name.to_string(), &mut metric);
        if !pt.unit.is_empty() {
            encoding::string::encode(3, &pt.unit.to_string(), &mut metric);
        }
        match &pt.data {
            OtlpMetricData::Gauge(num) => {
                let mut container = Vec::new();
                write_len_delimited(1, &encode_number_dp(pt, num), &mut container);
                write_len_delimited(5, &container, &mut metric);
            }
            OtlpMetricData::Sum {
                value,
                temporality,
                is_monotonic,
            } => {
                let mut container = Vec::new();
                write_len_delimited(1, &encode_number_dp(pt, value), &mut container);
                let t = temporality.to_proto();
                if t != 0 {
                    encoding::int32::encode(2, &t, &mut container);
                }
                if *is_monotonic {
                    encoding::bool::encode(3, is_monotonic, &mut container);
                }
                write_len_delimited(7, &container, &mut metric);
            }
            OtlpMetricData::ExpHistogram {
                histogram,
                temporality,
            } => {
                let mut dp = Vec::new();
                for (k, v) in &pt.attributes {
                    encode_kv(k, v, 1, &mut dp);
                }
                if pt.start_time_unix_nano > 0 {
                    encoding::fixed64::encode(2, &pt.start_time_unix_nano, &mut dp);
                }
                encoding::fixed64::encode(3, &pt.time_unix_nano, &mut dp);
                encoding::fixed64::encode(4, &histogram.count, &mut dp);
                if histogram.sum.is_finite() {
                    encoding::double::encode(5, &histogram.sum, &mut dp);
                }
                if histogram.scale != 0 {
                    encoding::sint32::encode(6, &histogram.scale, &mut dp);
                }
                if histogram.zero_count > 0 {
                    encoding::fixed64::encode(7, &histogram.zero_count, &mut dp);
                }
                if !histogram.positive.bucket_counts.is_empty() {
                    write_len_delimited(8, &encode_buckets_pb(&histogram.positive), &mut dp);
                }
                if !histogram.negative.bucket_counts.is_empty() {
                    write_len_delimited(9, &encode_buckets_pb(&histogram.negative), &mut dp);
                }
                if histogram.min.is_finite() {
                    encoding::double::encode(12, &histogram.min, &mut dp);
                }
                if histogram.max.is_finite() {
                    encoding::double::encode(13, &histogram.max, &mut dp);
                }
                if histogram.zero_threshold != 0.0 {
                    encoding::double::encode(14, &histogram.zero_threshold, &mut dp);
                }
                let mut container = Vec::new();
                write_len_delimited(1, &dp, &mut container);
                let t = temporality.to_proto();
                if t != 0 {
                    encoding::int32::encode(2, &t, &mut container);
                }
                write_len_delimited(10, &container, &mut metric);
            }
        }

        let mut sm = Vec::new();
        write_len_delimited(2, &metric, &mut sm);

        let mut rb = Vec::new();
        encode_kv(
            "service.name",
            &Value::String(pt.service.to_string()),
            1,
            &mut rb,
        );
        let mut rm = Vec::new();
        write_len_delimited(1, &rb, &mut rm);
        write_len_delimited(2, &sm, &mut rm);
        write_len_delimited(1, &rm, &mut req);
    }
    req
}

/// Encode a `google.rpc.Status` Protobuf message (`code` + `message`) for non-2xx OTLP HTTP errors.
#[must_use]
pub fn encode_rpc_status_protobuf(code: i32, message: &str) -> Vec<u8> {
    let mut out = Vec::new();
    if code != 0 {
        encoding::int32::encode(1, &code, &mut out);
    }
    if !message.is_empty() {
        encoding::string::encode(2, &message.to_owned(), &mut out);
    }
    out
}

/// Decode an OTLP `Export{Logs,Metrics,Trace}ServiceResponse` Protobuf body, returning
/// `Some((rejected_count, error_message))` when `partial_success` (field 1) reports rejections.
#[must_use]
pub fn decode_partial_success_protobuf(mut buf: &[u8]) -> Option<(u64, String)> {
    let ctx = DecodeContext::default();
    while !buf.is_empty() {
        let (tag, wire) = encoding::decode_key(&mut buf).ok()?;
        if tag == 1 && wire == WireType::LengthDelimited {
            let mut ps = decode_len_delimited(&mut buf).ok()?;
            let mut rejected = 0_i64;
            let mut message = String::new();
            while !ps.is_empty() {
                let (ptag, pwire) = encoding::decode_key(&mut ps).ok()?;
                match ptag {
                    1 => encoding::int64::merge(pwire, &mut rejected, &mut ps, ctx.clone()).ok()?,
                    2 => encoding::string::merge(pwire, &mut message, &mut ps, ctx.clone()).ok()?,
                    _ => encoding::skip_field(pwire, ptag, &mut ps, ctx.clone()).ok()?,
                }
            }
            let rej = u64::try_from(rejected).unwrap_or(0);
            if rej > 0 || !message.is_empty() {
                return Some((rej, message));
            }
        } else {
            encoding::skip_field(wire, tag, &mut buf, ctx.clone()).ok()?;
        }
    }
    None
}
