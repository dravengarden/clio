//! Zero-macro OTLP v1 Protobuf wire decoder and encoder built directly on
//! `prost::encoding` so Clio supports standard `application/x-protobuf`
//! OTLP/HTTP without pulling `protoc`, `tonic`, or duplicate `syn` versions.

use crate::signals::{
    DecodedMetrics, DecodedSpans, OtlpMetricKind, OtlpMetricPoint, OtlpSpan, SpanKind,
    SpanStatusCode, service_name_from_def,
};
use crate::{DecodeError, Decoded, MAX_DEPTH, MAX_LINE_BYTES};
use clio_core::{Definition, LogRecord};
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
                    let mut m = Map::new();
                    m.insert(
                        "$float".into(),
                        Value::String(if f.is_nan() {
                            "NaN".into()
                        } else if f.is_sign_positive() {
                            "Infinity".into()
                        } else {
                            "-Infinity".into()
                        }),
                    );
                    Value::Object(m)
                };
            }
            5 => {
                let sub = decode_len_delimited(&mut buf)?;
                out = Value::Array(decode_array_value(sub, depth + 1)?);
            }
            6 => {
                let sub = decode_len_delimited(&mut buf)?;
                out = Value::Object(decode_kvlist_value(sub, depth + 1)?);
            }
            7 => {
                let mut raw = Vec::new();
                encoding::bytes::merge(wire, &mut raw, &mut buf, ctx.clone())?;
                let mut m = Map::new();
                m.insert("$bytes".into(), Value::String(base64_encode(&raw)));
                out = Value::Object(m);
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

/// Decode an OTLP/Protobuf `ExportLogsServiceRequest`.
pub fn decode_logs_protobuf(
    mut buf: &[u8],
    received_unix_nano: u64,
) -> Result<Decoded, DecodeError> {
    if buf.len() > MAX_LINE_BYTES {
        return Err(DecodeError::TooLarge);
    }
    let ctx = DecodeContext::default();
    let mut out = Decoded::default();
    while !buf.is_empty() {
        let (tag, wire) = encoding::decode_key(&mut buf)?;
        if tag == 1 && wire == WireType::LengthDelimited {
            let sub = decode_len_delimited(&mut buf)?;
            decode_resource_logs_pb(sub, received_unix_nano, &mut out)?;
        } else {
            encoding::skip_field(wire, tag, &mut buf, ctx.clone())?;
        }
    }
    Ok(out)
}

fn decode_resource_logs_pb(
    mut buf: &[u8],
    received_unix_nano: u64,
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
    for sl in scope_slices {
        decode_scope_logs_pb(sl, resource.as_ref(), &schema_url, received_unix_nano, out)?;
    }
    Ok(())
}

fn decode_scope_logs_pb(
    mut buf: &[u8],
    resource: Option<&Map<String, Value>>,
    resource_schema_url: &str,
    received_unix_nano: u64,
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
                record_slices.push(decode_len_delimited(&mut buf)?);
            }
            3 => encoding::string::merge(wire, &mut scope_schema_url, &mut buf, ctx.clone())?,
            _ => encoding::skip_field(wire, tag, &mut buf, ctx.clone())?,
        }
    }
    let def = Arc::new(Definition {
        resource: resource.cloned(),
        resource_schema_url: resource_schema_url.to_owned(),
        scope,
        scope_schema_url,
    });
    for rec_bytes in record_slices {
        match decode_log_record_pb(rec_bytes, received_unix_nano) {
            Ok(rec) => out.records.push((Arc::clone(&def), rec)),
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

/// Decode an OTLP/Protobuf `ExportTraceServiceRequest`.
pub fn decode_traces_protobuf(
    mut buf: &[u8],
    received_unix_nano: u64,
) -> Result<DecodedSpans, DecodeError> {
    if buf.len() > MAX_LINE_BYTES {
        return Err(DecodeError::TooLarge);
    }
    let ctx = DecodeContext::default();
    let mut out = DecodedSpans::default();
    while !buf.is_empty() {
        let (tag, wire) = encoding::decode_key(&mut buf)?;
        if tag == 1 && wire == WireType::LengthDelimited {
            let sub = decode_len_delimited(&mut buf)?;
            decode_resource_spans_pb(sub, received_unix_nano, &mut out)?;
        } else {
            encoding::skip_field(wire, tag, &mut buf, ctx.clone())?;
        }
    }
    Ok(out)
}

fn decode_resource_spans_pb(
    mut buf: &[u8],
    received_unix_nano: u64,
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
    for ss in scope_slices {
        decode_scope_spans_pb(ss, resource.as_ref(), &schema_url, received_unix_nano, out)?;
    }
    Ok(())
}

fn decode_scope_spans_pb(
    mut buf: &[u8],
    resource: Option<&Map<String, Value>>,
    resource_schema_url: &str,
    received_unix_nano: u64,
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
                span_slices.push(decode_len_delimited(&mut buf)?);
            }
            3 => encoding::string::merge(wire, &mut scope_schema_url, &mut buf, ctx.clone())?,
            _ => encoding::skip_field(wire, tag, &mut buf, ctx.clone())?,
        }
    }
    let def = Arc::new(Definition {
        resource: resource.cloned(),
        resource_schema_url: resource_schema_url.to_owned(),
        scope,
        scope_schema_url,
    });
    for raw in span_slices {
        match decode_span_pb(raw, received_unix_nano) {
            Ok(span) => out.spans.push((Arc::clone(&def), span)),
            Err(_) => out.rejected += 1,
        }
    }
    Ok(())
}

fn decode_span_pb(mut buf: &[u8], received_unix_nano: u64) -> Result<OtlpSpan, ProtoErr> {
    let ctx = DecodeContext::default();
    let mut trace_id = Vec::new();
    let mut span_id = Vec::new();
    let mut parent_span_id = Vec::new();
    let mut name = String::new();
    let mut kind = 0_i32;
    let mut start_time_unix_nano = 0_u64;
    let mut end_time_unix_nano = 0_u64;
    let mut attributes = Map::new();
    let mut dropped_attributes_count = 0_u32;
    let mut status_code = SpanStatusCode::Unset;
    let mut status_message = None;

    while !buf.is_empty() {
        let (tag, wire) = encoding::decode_key(&mut buf)?;
        match tag {
            1 => encoding::bytes::merge(wire, &mut trace_id, &mut buf, ctx.clone())?,
            2 => encoding::bytes::merge(wire, &mut span_id, &mut buf, ctx.clone())?,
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
            _ => encoding::skip_field(wire, tag, &mut buf, ctx.clone())?,
        }
    }

    Ok(OtlpSpan {
        trace_id: lower_hex(&trace_id),
        span_id: lower_hex(&span_id),
        parent_span_id: (!parent_span_id.is_empty() && parent_span_id.iter().any(|&b| b != 0))
            .then(|| lower_hex(&parent_span_id)),
        name,
        kind: SpanKind::from_proto(kind),
        start_time_unix_nano,
        end_time_unix_nano,
        received_unix_nano,
        status_code,
        status_message,
        attributes,
        dropped_attributes_count,
    })
}

/// Decode an OTLP/Protobuf `ExportMetricsServiceRequest`.
pub fn decode_metrics_protobuf(
    mut buf: &[u8],
    received_unix_nano: u64,
) -> Result<DecodedMetrics, DecodeError> {
    if buf.len() > MAX_LINE_BYTES {
        return Err(DecodeError::TooLarge);
    }
    let ctx = DecodeContext::default();
    let mut out = DecodedMetrics::default();
    while !buf.is_empty() {
        let (tag, wire) = encoding::decode_key(&mut buf)?;
        if tag == 1 && wire == WireType::LengthDelimited {
            let sub = decode_len_delimited(&mut buf)?;
            decode_resource_metrics_pb(sub, received_unix_nano, &mut out)?;
        } else {
            encoding::skip_field(wire, tag, &mut buf, ctx.clone())?;
        }
    }
    Ok(out)
}

fn decode_resource_metrics_pb(
    mut buf: &[u8],
    received_unix_nano: u64,
    out: &mut DecodedMetrics,
) -> Result<(), ProtoErr> {
    let ctx = DecodeContext::default();
    let mut resource = None;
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
            _ => encoding::skip_field(wire, tag, &mut buf, ctx.clone())?,
        }
    }
    let def = Definition {
        resource,
        resource_schema_url: String::new(),
        scope: None,
        scope_schema_url: String::new(),
    };
    let service = service_name_from_def(&def);
    for sm in scope_slices {
        decode_scope_metrics_pb(sm, &service, received_unix_nano, out)?;
    }
    Ok(())
}

fn decode_scope_metrics_pb(
    mut buf: &[u8],
    service: &str,
    received_unix_nano: u64,
    out: &mut DecodedMetrics,
) -> Result<(), ProtoErr> {
    let ctx = DecodeContext::default();
    while !buf.is_empty() {
        let (tag, wire) = encoding::decode_key(&mut buf)?;
        if tag == 2 && wire == WireType::LengthDelimited {
            let sub = decode_len_delimited(&mut buf)?;
            decode_metric_pb(sub, service, received_unix_nano, out)?;
        } else {
            encoding::skip_field(wire, tag, &mut buf, ctx.clone())?;
        }
    }
    Ok(())
}

fn decode_metric_pb(
    mut buf: &[u8],
    service: &str,
    received_unix_nano: u64,
    out: &mut DecodedMetrics,
) -> Result<(), ProtoErr> {
    let ctx = DecodeContext::default();
    let mut name = String::new();
    let mut unit = String::new();
    let mut gauge_buf = None;
    let mut sum_buf = None;
    let mut hist_buf = None;
    let mut exp_hist_buf = None;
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
            _ => encoding::skip_field(wire, tag, &mut buf, ctx.clone())?,
        }
    }
    if name.is_empty() {
        out.rejected += 1;
        return Ok(());
    }
    if let Some(g) = gauge_buf {
        decode_number_container_pb(
            g,
            service,
            &name,
            &unit,
            OtlpMetricKind::Gauge,
            received_unix_nano,
            out,
        )?;
    }
    if let Some(s) = sum_buf {
        decode_number_container_pb(
            s,
            service,
            &name,
            &unit,
            OtlpMetricKind::Sum,
            received_unix_nano,
            out,
        )?;
    }
    if let Some(h) = hist_buf {
        decode_hist_container_pb(h, service, &name, &unit, false, received_unix_nano, out)?;
    }
    if let Some(eh) = exp_hist_buf {
        decode_hist_container_pb(eh, service, &name, &unit, true, received_unix_nano, out)?;
    }
    Ok(())
}

fn decode_number_container_pb(
    mut buf: &[u8],
    service: &str,
    name: &str,
    unit: &str,
    kind: OtlpMetricKind,
    received_unix_nano: u64,
    out: &mut DecodedMetrics,
) -> Result<(), ProtoErr> {
    let ctx = DecodeContext::default();
    while !buf.is_empty() {
        let (tag, wire) = encoding::decode_key(&mut buf)?;
        if tag == 1 && wire == WireType::LengthDelimited {
            let mut dp = decode_len_delimited(&mut buf)?;
            let mut attrs = BTreeMap::new();
            let mut start_ns = 0_u64;
            let mut time_ns = received_unix_nano;
            let mut value: Option<f64> = None;
            while !dp.is_empty() {
                let (dtag, dwire) = encoding::decode_key(&mut dp)?;
                match dtag {
                    2 => encoding::fixed64::merge(dwire, &mut start_ns, &mut dp, ctx.clone())?,
                    3 => encoding::fixed64::merge(dwire, &mut time_ns, &mut dp, ctx.clone())?,
                    4 => {
                        let mut f = 0.0_f64;
                        encoding::double::merge(dwire, &mut f, &mut dp, ctx.clone())?;
                        if f.is_finite() {
                            value = Some(f);
                        }
                    }
                    6 => {
                        let mut i = 0_i64;
                        encoding::sfixed64::merge(dwire, &mut i, &mut dp, ctx.clone())?;
                        value = Some(i as f64);
                    }
                    7 if dwire == WireType::LengthDelimited => {
                        let (k, v) = decode_kv(decode_len_delimited(&mut dp)?, 0)?;
                        if !k.is_empty() {
                            attrs.insert(k, v);
                        }
                    }
                    _ => encoding::skip_field(dwire, dtag, &mut dp, ctx.clone())?,
                }
            }
            if let Some(val) = value {
                out.points.push(OtlpMetricPoint {
                    service: service.to_owned(),
                    name: name.to_owned(),
                    unit: unit.to_owned(),
                    kind,
                    start_time_unix_nano: start_ns,
                    time_unix_nano: time_ns,
                    attributes: attrs,
                    value: val,
                    count: None,
                    min: None,
                    max: None,
                });
            } else {
                out.rejected += 1;
            }
        } else {
            encoding::skip_field(wire, tag, &mut buf, ctx.clone())?;
        }
    }
    Ok(())
}

fn decode_hist_container_pb(
    mut buf: &[u8],
    service: &str,
    name: &str,
    unit: &str,
    is_exp: bool,
    received_unix_nano: u64,
    out: &mut DecodedMetrics,
) -> Result<(), ProtoErr> {
    let ctx = DecodeContext::default();
    while !buf.is_empty() {
        let (tag, wire) = encoding::decode_key(&mut buf)?;
        if tag == 1 && wire == WireType::LengthDelimited {
            let mut dp = decode_len_delimited(&mut buf)?;
            let mut attrs = BTreeMap::new();
            let mut start_ns = 0_u64;
            let mut time_ns = received_unix_nano;
            let mut count = 0_u64;
            let mut sum = 0.0_f64;
            let mut min = None;
            let mut max = None;
            let attr_tag = if is_exp { 1 } else { 9 };
            let min_tag = if is_exp { 12 } else { 11 };
            let max_tag = if is_exp { 13 } else { 12 };
            while !dp.is_empty() {
                let (dtag, dwire) = encoding::decode_key(&mut dp)?;
                match dtag {
                    t if t == attr_tag && dwire == WireType::LengthDelimited => {
                        let (k, v) = decode_kv(decode_len_delimited(&mut dp)?, 0)?;
                        if !k.is_empty() {
                            attrs.insert(k, v);
                        }
                    }
                    2 => encoding::fixed64::merge(dwire, &mut start_ns, &mut dp, ctx.clone())?,
                    3 => encoding::fixed64::merge(dwire, &mut time_ns, &mut dp, ctx.clone())?,
                    4 => encoding::fixed64::merge(dwire, &mut count, &mut dp, ctx.clone())?,
                    5 => encoding::double::merge(dwire, &mut sum, &mut dp, ctx.clone())?,
                    t if t == min_tag => {
                        let mut f = 0.0_f64;
                        encoding::double::merge(dwire, &mut f, &mut dp, ctx.clone())?;
                        if f.is_finite() {
                            min = Some(f);
                        }
                    }
                    t if t == max_tag => {
                        let mut f = 0.0_f64;
                        encoding::double::merge(dwire, &mut f, &mut dp, ctx.clone())?;
                        if f.is_finite() {
                            max = Some(f);
                        }
                    }
                    _ => encoding::skip_field(dwire, dtag, &mut dp, ctx.clone())?,
                }
            }
            out.points.push(OtlpMetricPoint {
                service: service.to_owned(),
                name: name.to_owned(),
                unit: unit.to_owned(),
                kind: OtlpMetricKind::Histogram,
                start_time_unix_nano: start_ns,
                time_unix_nano: time_ns,
                attributes: attrs,
                value: if sum.is_finite() { sum } else { 0.0 },
                count: Some(count),
                min,
                max,
            });
        } else {
            encoding::skip_field(wire, tag, &mut buf, ctx.clone())?;
        }
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// Minimal Protobuf encoders (used by RemoteSink otlp_http & round-trip tests).

fn write_len_delimited(tag: u32, payload: &[u8], out: &mut Vec<u8>) {
    encoding::encode_key(tag, WireType::LengthDelimited, out);
    encoding::encode_varint(payload.len() as u64, out);
    out.extend_from_slice(payload);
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

/// Encode Clio records into a standard OTLP/Protobuf `ExportLogsServiceRequest`.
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
            write_len_delimited(1, &sb, &mut sl);
        }
        write_len_delimited(2, &lr, &mut sl);

        let mut rl = Vec::new();
        if let Some(res) = &def.resource
            && let Some(attrs) = res.get("attributes").and_then(Value::as_object)
        {
            let mut rb = Vec::new();
            for (k, v) in attrs {
                encode_kv(k, v, 1, &mut rb);
            }
            write_len_delimited(1, &rb, &mut rl);
        }
        write_len_delimited(2, &sl, &mut rl);
        write_len_delimited(1, &rl, &mut req);
    }
    req
}

/// Encode metric points into a standard OTLP/Protobuf `ExportMetricsServiceRequest`.
#[must_use]
pub fn encode_metrics_protobuf(points: &[OtlpMetricPoint]) -> Vec<u8> {
    let mut req = Vec::new();
    for pt in points {
        let mut dp = Vec::new();
        if pt.start_time_unix_nano > 0 {
            encoding::fixed64::encode(2, &pt.start_time_unix_nano, &mut dp);
        }
        encoding::fixed64::encode(3, &pt.time_unix_nano, &mut dp);
        encoding::double::encode(4, &pt.value, &mut dp);
        for (k, v) in &pt.attributes {
            encode_kv(k, v, 7, &mut dp);
        }
        let mut container = Vec::new();
        write_len_delimited(1, &dp, &mut container);

        let mut metric = Vec::new();
        encoding::string::encode(1, &pt.name, &mut metric);
        if !pt.unit.is_empty() {
            encoding::string::encode(3, &pt.unit, &mut metric);
        }
        let kind_tag = match pt.kind {
            OtlpMetricKind::Gauge => 5,
            OtlpMetricKind::Sum | OtlpMetricKind::Histogram => 7,
        };
        write_len_delimited(kind_tag, &container, &mut metric);

        let mut sm = Vec::new();
        write_len_delimited(2, &metric, &mut sm);

        let mut rb = Vec::new();
        encode_kv(
            "service.name",
            &Value::String(pt.service.clone()),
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
