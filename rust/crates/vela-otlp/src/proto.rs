//! Zero-macro OTLP v1 Protobuf wire decoder and encoder built directly on
//! `prost::encoding` so Vela supports standard `application/x-protobuf`
//! OTLP/HTTP without pulling `protoc`, `tonic`, or duplicate `syn` versions.

use crate::attributes;
use crate::estimate_metric_point_bytes;
use crate::signals::{
    AggregationTemporality, DecodedMetrics, DecodedSpans, MAX_DECODED_BYTES, MAX_ITEMS_PER_REQUEST,
    MetricStreamIdentity, OtlpMetricData, OtlpMetricPoint, OtlpSpan, ResourceFingerprintSeed,
    SpanEvent, SpanKind, SpanLink, SpanStatusCode, estimate_map_bytes,
    finish_metric_stream_fingerprint, hash_resource_fingerprint_seed,
    service_name_from_resource_map,
};
use crate::{Attributes, DecodeError, Decoded, MAX_DEFINITION_BYTES, MAX_DEPTH, MAX_LINE_BYTES};
use prost::encoding::{self, DecodeContext, WireType};
use serde_json::{Map, Value};
use std::collections::BTreeMap;
use std::sync::Arc;
use vela_core::{Buckets, Definition, ExpHistogram, LogRecord, Number};
use vela_core::{ExplicitHistogram, MAX_EXPLICIT_HISTOGRAM_BOUNDS};
use vela_core::{LogEntry, PlainLog, Scalar};

#[derive(Debug)]
enum ProtoErr {
    Wire(String),
    BudgetExceeded,
}

impl From<prost::DecodeError> for ProtoErr {
    fn from(e: prost::DecodeError) -> Self {
        Self::Wire(e.to_string())
    }
}

impl From<ProtoErr> for DecodeError {
    fn from(err: ProtoErr) -> Self {
        match err {
            ProtoErr::Wire(msg) => Self::Json(format!("invalid protobuf: {msg}")),
            ProtoErr::BudgetExceeded => Self::TooLarge,
        }
    }
}

impl From<prost::DecodeError> for DecodeError {
    fn from(err: prost::DecodeError) -> Self {
        Self::Json(format!("invalid protobuf: {err}"))
    }
}

/// Incremental byte budget debited *before* allocating decoded strings, maps,
/// vectors, events, links, or histogram buckets.
struct DecodeBudget {
    remaining: usize,
}

impl DecodeBudget {
    fn new(limit: usize) -> Self {
        Self { remaining: limit }
    }

    fn charge(&mut self, bytes: usize) -> Result<(), ProtoErr> {
        if bytes > self.remaining {
            self.remaining = 0;
            return Err(ProtoErr::BudgetExceeded);
        }
        self.remaining -= bytes;
        Ok(())
    }

    fn spent(&self, initial: usize) -> usize {
        initial.saturating_sub(self.remaining)
    }
}

#[inline]
fn require_ld(wire: WireType, field: &str) -> Result<(), ProtoErr> {
    if wire != WireType::LengthDelimited {
        return Err(ProtoErr::Wire(format!(
            "unexpected wire type for {field}: expected length-delimited"
        )));
    }
    Ok(())
}

fn decode_len_delimited<'a>(buf: &mut &'a [u8]) -> Result<&'a [u8], ProtoErr> {
    let len = encoding::decode_varint(buf)? as usize;
    if len > buf.len() {
        return Err(ProtoErr::Wire("buffer underflow".into()));
    }
    let (head, tail) = buf.split_at(len);
    *buf = tail;
    Ok(head)
}

fn decode_string_bounded(
    wire: WireType,
    buf: &mut &[u8],
    budget: &mut DecodeBudget,
) -> Result<String, ProtoErr> {
    if wire != WireType::LengthDelimited {
        return Err(ProtoErr::Wire("expected length-delimited string".into()));
    }
    let raw = decode_len_delimited(buf)?;
    let s = std::str::from_utf8(raw).map_err(|_| ProtoErr::Wire("invalid utf-8 string".into()))?;
    budget.charge(24_usize.saturating_add(s.len()))?;
    Ok(s.to_owned())
}

fn decode_bytes_bounded<'a>(
    wire: WireType,
    buf: &mut &'a [u8],
    budget: &mut DecodeBudget,
) -> Result<&'a [u8], ProtoErr> {
    if wire != WireType::LengthDelimited {
        return Err(ProtoErr::Wire("expected length-delimited bytes".into()));
    }
    let raw = decode_len_delimited(buf)?;
    budget.charge(24_usize.saturating_add(raw.len()))?;
    Ok(raw)
}

fn lower_hex(bytes: &[u8]) -> String {
    let digit = |half: u8| char::from(b"0123456789abcdef"[usize::from(half)]);
    let mut out = String::with_capacity(bytes.len() * 2);
    for b in bytes {
        out.push(digit(b >> 4));
        out.push(digit(b & 15));
    }
    out
}

pub(crate) fn base64_encode(bytes: &[u8]) -> String {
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

/// Decode standard or URL-safe base64, padded or unpadded, per `ProtoJSON` bytes rules (R14#47).
#[allow(clippy::many_single_char_names)]
pub(crate) fn base64_decode_flexible(s: &str) -> Option<Vec<u8>> {
    let mut bytes: Vec<u8> = s.bytes().filter(|b| !b.is_ascii_whitespace()).collect();
    if bytes.is_empty() {
        return Some(Vec::new());
    }
    let has_std = bytes.iter().any(|&b| b == b'+' || b == b'/');
    let has_url = bytes.iter().any(|&b| b == b'-' || b == b'_');
    if has_std && has_url {
        return None;
    }
    let pad_pos = bytes.iter().position(|&b| b == b'=');
    if let Some(p) = pad_pos {
        // Padding is only valid at the very end, completing a 4-char quantum with 1 or 2 `=`.
        if !bytes.len().is_multiple_of(4)
            || bytes.len() - p > 2
            || !bytes[p..].iter().all(|&b| b == b'=')
        {
            return None;
        }
    } else {
        match bytes.len() % 4 {
            0 => {}
            1 => return None,
            2 => bytes.extend_from_slice(b"=="),
            3 => bytes.push(b'='),
            _ => unreachable!(),
        }
    }
    let val = |b: u8| -> Option<u32> {
        match b {
            b'A'..=b'Z' => Some(u32::from(b - b'A')),
            b'a'..=b'z' => Some(u32::from(b - b'a' + 26)),
            b'0'..=b'9' => Some(u32::from(b - b'0' + 52)),
            b'+' | b'-' => Some(62),
            b'/' | b'_' => Some(63),
            _ => None,
        }
    };
    let mut out = Vec::with_capacity(bytes.len() / 4 * 3);
    for chunk in bytes.chunks_exact(4) {
        let a = val(chunk[0])?;
        let b = val(chunk[1])?;
        let pad1 = chunk[2] == b'=';
        let pad2 = chunk[3] == b'=';
        if pad1 && !pad2 {
            return None;
        }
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

/// Typed proto3 `AnyValue` oneof merge state so repeated occurrences of the same message arm
/// (`array_value` or `kvlist_value`) merge elements instead of overwriting earlier values (R12#17, R13#16).
#[derive(Default)]
enum AnyValueState {
    #[default]
    Empty,
    Scalar(Value),
    Array(Vec<Value>),
    KvList(Map<String, Value>),
}

impl AnyValueState {
    fn into_value(self, budget: &mut DecodeBudget) -> Result<Value, ProtoErr> {
        match self {
            Self::Empty => Ok(Value::Null),
            Self::Scalar(v) => Ok(v),
            Self::Array(arr) => Ok(Value::Array(arr)),
            Self::KvList(map) => {
                if map.contains_key("@t") {
                    let per_pair = std::mem::size_of::<Value>().saturating_mul(3)
                        + std::mem::size_of::<Vec<Value>>();
                    budget.charge(64_usize.saturating_add(map.len().saturating_mul(per_pair)))?;
                    let mut pairs = Vec::with_capacity(map.len());
                    for (k, v) in map {
                        pairs.push(Value::Array(vec![Value::from(k), v]));
                    }
                    let mut wrapper = Map::with_capacity(2);
                    wrapper.insert("@t".into(), Value::String("kvlist".into()));
                    wrapper.insert("v".into(), Value::Array(pairs));
                    Ok(Value::Object(wrapper))
                } else {
                    Ok(Value::Object(map))
                }
            }
        }
    }
}

fn merge_any_value_state(
    mut buf: &[u8],
    depth: usize,
    budget: &mut DecodeBudget,
    target: &mut AnyValueState,
) -> Result<(), ProtoErr> {
    if depth > MAX_DEPTH {
        return Err(ProtoErr::Wire("AnyValue nesting too deep".into()));
    }
    budget.charge(16)?;
    let ctx = DecodeContext::default();
    while !buf.is_empty() {
        let (tag, wire) = encoding::decode_key(&mut buf)?;
        match tag {
            1 => {
                let s = decode_string_bounded(wire, &mut buf, budget)?;
                *target = AnyValueState::Scalar(Value::String(s));
            }
            2 => {
                let mut b = false;
                encoding::bool::merge(wire, &mut b, &mut buf, ctx.clone())?;
                budget.charge(16)?;
                *target = AnyValueState::Scalar(Value::Bool(b));
            }
            3 => {
                let mut n = 0_i64;
                encoding::int64::merge(wire, &mut n, &mut buf, ctx.clone())?;
                budget.charge(16)?;
                *target = AnyValueState::Scalar(Value::from(n));
            }
            4 => {
                let mut f = 0.0_f64;
                encoding::double::merge(wire, &mut f, &mut buf, ctx.clone())?;
                budget.charge(32)?;
                let v = if f.is_finite() {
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
                *target = AnyValueState::Scalar(v);
            }
            5 => {
                if wire != WireType::LengthDelimited {
                    return Err(ProtoErr::Wire(
                        "expected length-delimited array_value".into(),
                    ));
                }
                let sub = decode_len_delimited(&mut buf)?;
                let items = decode_array_value(sub, depth + 1, budget)?;
                if let AnyValueState::Array(existing) = target {
                    existing.extend(items);
                } else {
                    *target = AnyValueState::Array(items);
                }
            }
            6 => {
                if wire != WireType::LengthDelimited {
                    return Err(ProtoErr::Wire(
                        "expected length-delimited kvlist_value".into(),
                    ));
                }
                let sub = decode_len_delimited(&mut buf)?;
                let map = decode_kvlist_value(sub, depth + 1, budget)?;
                if let AnyValueState::KvList(existing) = target {
                    existing.extend(map);
                } else {
                    *target = AnyValueState::KvList(map);
                }
            }
            7 => {
                if wire != WireType::LengthDelimited {
                    return Err(ProtoErr::Wire("expected length-delimited bytes".into()));
                }
                let raw = decode_len_delimited(&mut buf)?;
                let b64_len = raw.len().div_ceil(3).saturating_mul(4);
                budget.charge(64_usize.saturating_add(b64_len))?;
                *target = AnyValueState::Scalar(
                    serde_json::json!({"@t": "bytes", "v": base64_encode(raw)}),
                );
            }
            _ => encoding::skip_field(wire, tag, &mut buf, ctx.clone())?,
        }
    }
    Ok(())
}

fn decode_any_value(
    buf: &[u8],
    depth: usize,
    budget: &mut DecodeBudget,
) -> Result<Value, ProtoErr> {
    let mut state = AnyValueState::Empty;
    merge_any_value_state(buf, depth, budget, &mut state)?;
    state.into_value(budget)
}

fn decode_array_value(
    mut buf: &[u8],
    depth: usize,
    budget: &mut DecodeBudget,
) -> Result<Vec<Value>, ProtoErr> {
    let ctx = DecodeContext::default();
    let slot_size = std::mem::size_of::<Value>();
    budget.charge(std::mem::size_of::<Vec<Value>>())?;
    let mut values = Vec::new();
    let mut cap = 0_usize;
    while !buf.is_empty() {
        let (tag, wire) = encoding::decode_key(&mut buf)?;
        if tag == 1 {
            require_ld(wire, "length-delimited field")?;
            let sub = decode_len_delimited(&mut buf)?;
            // Charge exact Vec capacity growth before allocating (#21).
            if values.len() == cap {
                let next_cap = if cap == 0 { 4 } else { cap.saturating_mul(2) };
                let delta = next_cap.saturating_sub(cap);
                budget.charge(delta.saturating_mul(slot_size))?;
                values.reserve_exact(delta);
                cap = next_cap;
            }
            values.push(decode_any_value(sub, depth + 1, budget)?);
        } else {
            encoding::skip_field(wire, tag, &mut buf, ctx.clone())?;
        }
    }
    Ok(values)
}

fn decode_kv(
    mut buf: &[u8],
    depth: usize,
    budget: &mut DecodeBudget,
) -> Result<(String, Value), ProtoErr> {
    let ctx = DecodeContext::default();
    let mut key = String::new();
    let mut val_state = AnyValueState::Empty;
    while !buf.is_empty() {
        let (tag, wire) = encoding::decode_key(&mut buf)?;
        match tag {
            1 => key = decode_string_bounded(wire, &mut buf, budget)?,
            2 => {
                require_ld(wire, "protobuf field")?;
                // Proto3 merges repeated submessage `KeyValue.value` fragments (R12#17, R13#16).
                let sub = decode_len_delimited(&mut buf)?;
                merge_any_value_state(sub, depth + 1, budget, &mut val_state)?;
            }
            _ => encoding::skip_field(wire, tag, &mut buf, ctx.clone())?,
        }
    }
    Ok((key, val_state.into_value(budget)?))
}

/// Attributes of a metric point. Repeated field `tag` of the message starts at `first`
/// and mostly continues without others in between, so take the whole run at once.
/// The bytes include the tag, as points of different kinds differ in details.
struct PointAttributes {
    pairs: BTreeMap<String, Value>,
    shared: Option<Attributes>,
    keep_empty: bool,
}
impl PointAttributes {
    fn new(keep_empty: bool) -> Self {
        Self {
            pairs: BTreeMap::new(),
            shared: None,
            keep_empty,
        }
    }
    /// `first` is the message from the key of the first field of the run on, and `buf`
    /// what follows that key.
    fn read<'a>(
        &mut self,
        tag: u32,
        first: &'a [u8],
        buf: &mut &'a [u8],
        budget: &mut DecodeBudget,
    ) -> Result<(), ProtoErr> {
        decode_len_delimited(buf)?;
        loop {
            let mut next = *buf;
            if next.is_empty()
                || encoding::decode_key(&mut next)? != (tag, WireType::LengthDelimited)
            {
                break;
            }
            decode_len_delimited(&mut next)?;
            *buf = next;
        }
        let run = &first[..first.len() - buf.len()];
        if self.shared.is_none() && self.pairs.is_empty() {
            let limit = budget.remaining;
            let (attributes, cost) = attributes::decoded(run, || {
                let mut own = DecodeBudget::new(limit);
                let mut pairs = BTreeMap::new();
                decode_point_attributes(run, self.keep_empty, &mut pairs, &mut own)?;
                Ok::<_, ProtoErr>((pairs, own.spent(limit)))
            })?;
            budget.charge(cost)?;
            self.shared = Some(attributes);
            return Ok(());
        }
        if let Some(shared) = self.shared.take() {
            self.pairs.clone_from(&shared);
        }
        decode_point_attributes(run, self.keep_empty, &mut self.pairs, budget)
    }
    fn finish(self) -> Attributes {
        match self.shared {
            Some(shared) => shared,
            None if self.pairs.is_empty() => Attributes::empty(),
            None => self.pairs.into(),
        }
    }
}
fn decode_point_attributes(
    mut run: &[u8],
    keep_empty: bool,
    pairs: &mut BTreeMap<String, Value>,
    budget: &mut DecodeBudget,
) -> Result<(), ProtoErr> {
    while !run.is_empty() {
        encoding::decode_key(&mut run)?;
        let (key, value) = decode_kv(decode_len_delimited(&mut run)?, 0, budget)?;
        if keep_empty || !key.is_empty() {
            pairs.insert(key, value);
        }
    }
    Ok(())
}

fn decode_kvlist_value(
    mut buf: &[u8],
    depth: usize,
    budget: &mut DecodeBudget,
) -> Result<Map<String, Value>, ProtoErr> {
    let ctx = DecodeContext::default();
    budget.charge(32)?;
    let mut out = Map::new();
    while !buf.is_empty() {
        let (tag, wire) = encoding::decode_key(&mut buf)?;
        if tag == 1 {
            require_ld(wire, "length-delimited field")?;
            let sub = decode_len_delimited(&mut buf)?;
            let (k, v) = decode_kv(sub, depth + 1, budget)?;
            if !k.is_empty() {
                out.insert(k, v);
            }
        } else {
            encoding::skip_field(wire, tag, &mut buf, ctx.clone())?;
        }
    }
    Ok(out)
}

/// Merge a Protobuf `Resource` fragment into `target` per proto3 singular-message merge rules (R10#24).
fn merge_resource_pb(
    mut buf: &[u8],
    target: &mut Option<Map<String, Value>>,
    budget: &mut DecodeBudget,
) -> Result<(), ProtoErr> {
    let ctx = DecodeContext::default();
    if target.is_none() {
        budget.charge(32)?;
        *target = Some(Map::new());
    }
    let out = target.as_mut().expect("initialized");
    let mut dropped = out
        .get("dropped_attributes_count")
        .and_then(Value::as_u64)
        .and_then(|v| u32::try_from(v).ok())
        .unwrap_or(0);
    while !buf.is_empty() {
        let (tag, wire) = encoding::decode_key(&mut buf)?;
        match tag {
            1 => {
                require_ld(wire, "protobuf field")?;
                let sub = decode_len_delimited(&mut buf)?;
                let (k, v) = decode_kv(sub, 0, budget)?;
                if !k.is_empty() {
                    let attrs = out
                        .entry("attributes".to_owned())
                        .or_insert_with(|| Value::Object(Map::new()));
                    if let Value::Object(map) = attrs {
                        map.insert(k, v);
                    }
                }
            }
            2 => encoding::uint32::merge(wire, &mut dropped, &mut buf, ctx.clone())?,
            _ => encoding::skip_field(wire, tag, &mut buf, ctx.clone())?,
        }
    }
    if dropped > 0 {
        out.insert("dropped_attributes_count".into(), Value::from(dropped));
    } else {
        out.remove("dropped_attributes_count");
    }
    Ok(())
}

/// Merge a Protobuf `InstrumentationScope` fragment into `target` per proto3 merge rules (R10#24, R11#21).
fn merge_scope_pb(
    mut buf: &[u8],
    target: &mut Option<Map<String, Value>>,
    budget: &mut DecodeBudget,
) -> Result<(), ProtoErr> {
    let ctx = DecodeContext::default();
    if target.is_none() {
        budget.charge(32)?;
        *target = Some(Map::new());
    }
    let out = target.as_mut().expect("initialized");
    let mut dropped = out
        .get("dropped_attributes_count")
        .and_then(Value::as_u64)
        .and_then(|v| u32::try_from(v).ok())
        .unwrap_or(0);
    while !buf.is_empty() {
        let (tag, wire) = encoding::decode_key(&mut buf)?;
        match tag {
            1 => {
                let name = decode_string_bounded(wire, &mut buf, budget)?;
                if name.is_empty() {
                    out.remove("name");
                } else {
                    out.insert("name".into(), Value::String(name));
                }
            }
            2 => {
                let version = decode_string_bounded(wire, &mut buf, budget)?;
                if version.is_empty() {
                    out.remove("version");
                } else {
                    out.insert("version".into(), Value::String(version));
                }
            }
            3 => {
                require_ld(wire, "protobuf field")?;
                let sub = decode_len_delimited(&mut buf)?;
                let (k, v) = decode_kv(sub, 0, budget)?;
                if !k.is_empty() {
                    let attrs = out
                        .entry("attributes".to_owned())
                        .or_insert_with(|| Value::Object(Map::new()));
                    if let Value::Object(map) = attrs {
                        map.insert(k, v);
                    }
                }
            }
            4 => encoding::uint32::merge(wire, &mut dropped, &mut buf, ctx.clone())?,
            _ => encoding::skip_field(wire, tag, &mut buf, ctx.clone())?,
        }
    }
    if dropped > 0 {
        out.insert("dropped_attributes_count".into(), Value::from(dropped));
    } else {
        out.remove("dropped_attributes_count");
    }
    Ok(())
}

/// Decode an OTLP/Protobuf `ExportLogsServiceRequest` with per-request memory and count caps.
pub fn decode_logs_protobuf(buf: &[u8], received_unix_nano: u64) -> Result<Decoded, DecodeError> {
    decode_logs_protobuf_with_budget(buf, received_unix_nano, MAX_DECODED_BYTES)
}

/// Decode an OTLP/Protobuf `ExportLogsServiceRequest` within a caller-supplied decoded budget.
pub fn decode_logs_protobuf_with_budget(
    buf: &[u8],
    received_unix_nano: u64,
    max_decoded_bytes: usize,
) -> Result<Decoded, DecodeError> {
    decode_logs(buf, received_unix_nano, max_decoded_bytes)
}

/// [`decode_logs_protobuf_with_budget`], but a record that does not need a
/// copy for it becomes its stored line at once, after redaction. It accepts and rejects the same records.
pub fn decode_log_entries_protobuf(
    buf: &[u8],
    received_unix_nano: u64,
    max_decoded_bytes: usize,
) -> Result<Decoded<LogEntry>, DecodeError> {
    decode_logs(buf, received_unix_nano, max_decoded_bytes)
}

/// What a `LogRecord` message is decoded to.
trait FromWire: Sized {
    fn decode(buf: &[u8], received: u64, budget: &mut DecodeBudget) -> Result<Self, ProtoErr>;
}
impl FromWire for LogRecord {
    fn decode(buf: &[u8], received: u64, budget: &mut DecodeBudget) -> Result<Self, ProtoErr> {
        decode_log_record_pb(buf, received, budget)
    }
}
impl FromWire for LogEntry {
    fn decode(buf: &[u8], received: u64, budget: &mut DecodeBudget) -> Result<Self, ProtoErr> {
        // The budget is the same, so that the limits do not depend on the way.
        let mut own = DecodeBudget::new(budget.remaining);
        if let Some(line) = read_plain_log(buf, received, &mut own).and_then(PlainLog::line) {
            *budget = own;
            return Ok(Self::Line(line));
        }
        decode_log_record_pb(buf, received, budget).map(Self::Record)
    }
}

fn decode_logs<R: FromWire>(
    mut buf: &[u8],
    received_unix_nano: u64,
    max_decoded_bytes: usize,
) -> Result<Decoded<R>, DecodeError> {
    if buf.len() > MAX_LINE_BYTES {
        return Err(DecodeError::TooLarge);
    }
    let budget_limit = max_decoded_bytes.min(MAX_DECODED_BYTES);
    let ctx = DecodeContext::default();
    let mut out = Decoded {
        records: Vec::new(),
        rejected: 0,
        unknown_fields: 0,
    };
    let mut def_bytes = 0_usize;
    let mut decoded_bytes = 0_usize;
    while !buf.is_empty() {
        let (tag, wire) = encoding::decode_key(&mut buf)?;
        if tag == 1 {
            require_ld(
                wire,
                "expected length-delimited ExportLogsServiceRequest.resource_logs",
            )?;
            let sub = decode_len_delimited(&mut buf)?;
            decode_resource_logs_pb(
                sub,
                received_unix_nano,
                budget_limit,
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

fn decode_resource_logs_pb<R: FromWire>(
    buf: &[u8],
    received_unix_nano: u64,
    budget_limit: usize,
    def_bytes: &mut usize,
    decoded_bytes: &mut usize,
    out: &mut Decoded<R>,
) -> Result<(), ProtoErr> {
    let ctx = DecodeContext::default();
    let mut resource = None;
    let mut schema_url = String::new();
    let mut has_scopes = false;
    let mut meta_budget = DecodeBudget::new(
        MAX_DEFINITION_BYTES
            .saturating_sub(*def_bytes)
            .min(budget_limit.saturating_sub(*decoded_bytes)),
    );

    // Pass 1: extract resource metadata; on definition-budget overflow, validate remaining wire
    // bytes and child records rather than aborting valid siblings with HTTP 413 (R16#36).
    let mut meta_over_budget = false;
    let mut scan = buf;
    while !scan.is_empty() {
        let (tag, wire) = encoding::decode_key(&mut scan)?;
        match tag {
            1 => {
                require_ld(wire, "ResourceLogs.resource")?;
                let sub = decode_len_delimited(&mut scan)?;
                if meta_over_budget {
                    validate_pb_resource_wire(sub)?;
                } else {
                    match merge_resource_pb(sub, &mut resource, &mut meta_budget) {
                        Ok(()) => {}
                        Err(ProtoErr::BudgetExceeded) => {
                            meta_over_budget = true;
                            validate_pb_resource_wire(sub)?;
                        }
                        Err(err) => return Err(err),
                    }
                }
            }
            2 => {
                require_ld(wire, "ResourceLogs.scope_logs")?;
                let _ = decode_len_delimited(&mut scan)?;
                has_scopes = true;
            }
            3 => {
                if meta_over_budget {
                    validate_pb_string_wire(wire, &mut scan)?;
                } else {
                    let before = scan;
                    match decode_string_bounded(wire, &mut scan, &mut meta_budget) {
                        Ok(url) => schema_url = url,
                        Err(ProtoErr::BudgetExceeded) => {
                            meta_over_budget = true;
                            scan = before;
                            validate_pb_string_wire(wire, &mut scan)?;
                        }
                        Err(err) => return Err(err),
                    }
                }
            }
            _ => encoding::skip_field(wire, tag, &mut scan, ctx.clone())?,
        }
    }
    if !has_scopes {
        return Ok(());
    }
    if meta_over_budget {
        let mut vscan = buf;
        while !vscan.is_empty() {
            let (tag, wire) = encoding::decode_key(&mut vscan)?;
            if tag == 2 {
                require_ld(wire, "ResourceLogs.scope_logs")?;
                out.rejected += validate_pb_scope_logs_wire(decode_len_delimited(&mut vscan)?)?;
            } else {
                encoding::skip_field(wire, tag, &mut vscan, ctx.clone())?;
            }
        }
        return Ok(());
    }
    let res_cost = resource.as_ref().map_or(0, estimate_map_bytes) + schema_url.len();

    // Pass 2: stream each ScopeLogs slice directly without collecting Vec<&[u8]>.
    let mut scan = buf;
    while !scan.is_empty() {
        let (tag, wire) = encoding::decode_key(&mut scan)?;
        if tag == 2 {
            require_ld(wire, "length-delimited field")?;
            let sl = decode_len_delimited(&mut scan)?;
            decode_scope_logs_pb(
                sl,
                resource.as_ref(),
                res_cost,
                &schema_url,
                received_unix_nano,
                budget_limit,
                def_bytes,
                decoded_bytes,
                out,
            )?;
        } else {
            encoding::skip_field(wire, tag, &mut scan, ctx.clone())?;
        }
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn decode_scope_logs_pb<R: FromWire>(
    buf: &[u8],
    resource: Option<&Map<String, Value>>,
    res_cost: usize,
    resource_schema_url: &str,
    received_unix_nano: u64,
    budget_limit: usize,
    def_bytes: &mut usize,
    decoded_bytes: &mut usize,
    out: &mut Decoded<R>,
) -> Result<(), ProtoErr> {
    let ctx = DecodeContext::default();
    let mut scope = None;
    let mut scope_schema_url = String::new();
    let mut record_count = 0_u64;
    let mut meta_budget = DecodeBudget::new(
        MAX_DEFINITION_BYTES
            .saturating_sub(*def_bytes)
            .min(budget_limit.saturating_sub(*decoded_bytes)),
    );

    // Pass 1: extract scope metadata and count records; fall back to wire validation on budget overflow (R16#36).
    let mut meta_over_budget = false;
    let mut scan = buf;
    while !scan.is_empty() {
        let (tag, wire) = encoding::decode_key(&mut scan)?;
        match tag {
            1 => {
                require_ld(wire, "ScopeLogs.scope")?;
                let sub = decode_len_delimited(&mut scan)?;
                if meta_over_budget {
                    validate_pb_scope_wire(sub)?;
                } else {
                    match merge_scope_pb(sub, &mut scope, &mut meta_budget) {
                        Ok(()) => {}
                        Err(ProtoErr::BudgetExceeded) => {
                            meta_over_budget = true;
                            validate_pb_scope_wire(sub)?;
                        }
                        Err(err) => return Err(err),
                    }
                }
            }
            2 => {
                require_ld(wire, "ScopeLogs.log_records")?;
                let _ = decode_len_delimited(&mut scan)?;
                record_count += 1;
            }
            3 => {
                if meta_over_budget {
                    validate_pb_string_wire(wire, &mut scan)?;
                } else {
                    let before = scan;
                    match decode_string_bounded(wire, &mut scan, &mut meta_budget) {
                        Ok(url) => scope_schema_url = url,
                        Err(ProtoErr::BudgetExceeded) => {
                            meta_over_budget = true;
                            scan = before;
                            validate_pb_string_wire(wire, &mut scan)?;
                        }
                        Err(err) => return Err(err),
                    }
                }
            }
            _ => encoding::skip_field(wire, tag, &mut scan, ctx.clone())?,
        }
    }
    if record_count == 0 {
        return Ok(());
    }
    let scope_cost = scope.as_ref().map_or(0, estimate_map_bytes) + scope_schema_url.len();
    let def_cost = res_cost.saturating_add(scope_cost);
    if meta_over_budget
        || def_bytes.saturating_add(def_cost) > MAX_DEFINITION_BYTES
        || decoded_bytes.saturating_add(def_cost) > budget_limit
    {
        // Even when definition budget is exhausted, validate nested wire bytes of every skipped
        // record so malformed protobuf still returns HTTP 400 (R15#36).
        let mut vscan = buf;
        while !vscan.is_empty() {
            let (tag, wire) = encoding::decode_key(&mut vscan)?;
            if tag == 2 {
                require_ld(wire, "ScopeLogs.log_records")?;
                validate_pb_log_record_wire(decode_len_delimited(&mut vscan)?)?;
            } else {
                encoding::skip_field(wire, tag, &mut vscan, ctx.clone())?;
            }
        }
        out.rejected += record_count;
        return Ok(());
    }
    *def_bytes = def_bytes.saturating_add(def_cost);
    *decoded_bytes = decoded_bytes.saturating_add(def_cost);
    let def = Arc::new(Definition {
        resource: resource.cloned(),
        resource_schema_url: resource_schema_url.to_owned(),
        scope,
        scope_schema_url,
    });

    // Pass 2: stream each LogRecord directly with an upfront DecodeBudget.
    let mut scan = buf;
    while !scan.is_empty() {
        let (tag, wire) = encoding::decode_key(&mut scan)?;
        if tag == 2 {
            require_ld(wire, "length-delimited field")?;
            let rec_bytes = decode_len_delimited(&mut scan)?;
            if out.records.len() >= MAX_ITEMS_PER_REQUEST || *decoded_bytes >= budget_limit {
                validate_pb_log_record_wire(rec_bytes)?;
                out.rejected += 1;
                continue;
            }
            let avail = budget_limit.saturating_sub(*decoded_bytes);
            let mut item_budget = DecodeBudget::new(avail);
            match R::decode(rec_bytes, received_unix_nano, &mut item_budget) {
                Ok(rec) => {
                    let cost = item_budget.spent(avail).max(128);
                    if decoded_bytes.saturating_add(cost) > budget_limit {
                        out.rejected += 1;
                        continue;
                    }
                    *decoded_bytes = decoded_bytes.saturating_add(cost);
                    out.records.push((Arc::clone(&def), rec));
                }
                Err(ProtoErr::BudgetExceeded) => {
                    validate_pb_log_record_wire(rec_bytes)?;
                    out.rejected += 1;
                }
                Err(err @ ProtoErr::Wire(_)) => return Err(err),
            }
        } else {
            encoding::skip_field(wire, tag, &mut scan, ctx.clone())?;
        }
    }
    Ok(())
}

/// A string field, charged as [`decode_string_bounded`] does.
fn borrow_string<'a>(
    wire: WireType,
    buf: &mut &'a [u8],
    budget: &mut DecodeBudget,
) -> Option<&'a str> {
    std::str::from_utf8(decode_bytes_bounded(wire, buf, budget).ok()?).ok()
}
/// An `AnyValue` with one scalar, charged as [`merge_any_value_state`] does.
fn borrow_scalar<'a>(
    wire: WireType,
    buf: &mut &'a [u8],
    budget: &mut DecodeBudget,
) -> Option<Scalar<'a>> {
    require_ld(wire, "AnyValue").ok()?;
    let mut value = decode_len_delimited(buf).ok()?;
    budget.charge(16).ok()?;
    let (tag, wire) = encoding::decode_key(&mut value).ok()?;
    let ctx = DecodeContext::default();
    let scalar = match tag {
        1 => Scalar::Text(borrow_string(wire, &mut value, budget)?.into()),
        2 => {
            let mut b = false;
            encoding::bool::merge(wire, &mut b, &mut value, ctx).ok()?;
            budget.charge(16).ok()?;
            Scalar::Bool(b)
        }
        3 => {
            let mut n = 0;
            encoding::int64::merge(wire, &mut n, &mut value, ctx).ok()?;
            budget.charge(16).ok()?;
            Scalar::Int(n)
        }
        4 => {
            let mut f = 0.0_f64;
            encoding::double::merge(wire, &mut f, &mut value, ctx).ok()?;
            budget.charge(32).ok()?;
            f.is_finite().then_some(Scalar::Double(f))?
        }
        _ => return None,
    };
    value.is_empty().then_some(scalar)
}

/// The parts of a `LogRecord` message. `None` if it has nested values, a field
/// that should not repeat or is not known, or any error, all of which
/// [`decode_log_record_pb`] handles.
fn read_plain_log<'a>(
    mut buf: &'a [u8],
    received_unix_nano: u64,
    budget: &mut DecodeBudget,
) -> Option<PlainLog<'a>> {
    budget.charge(128).ok()?;
    let buf = &mut buf;
    let mut log = PlainLog {
        received_unix_nano,
        ..PlainLog::default()
    };
    let mut severity = 0_i32;
    let mut seen = 0_u32;
    while !buf.is_empty() {
        let (tag, wire) = encoding::decode_key(buf).ok()?;
        if tag != 6 {
            let bit = 1_u32.checked_shl(tag)?;
            if seen & bit != 0 {
                return None;
            }
            seen |= bit;
        }
        let ctx = DecodeContext::default();
        match tag {
            1 => encoding::fixed64::merge(wire, &mut log.time_unix_nano, buf, ctx).ok()?,
            2 => encoding::int32::merge(wire, &mut severity, buf, ctx).ok()?,
            3 => log.severity_text = borrow_string(wire, buf, budget)?.into(),
            5 => match borrow_scalar(wire, buf, budget)? {
                Scalar::Text(text) => log.body = Some(text),
                _ => return None,
            },
            6 => {
                require_ld(wire, "KeyValue").ok()?;
                let mut pair = decode_len_delimited(buf).ok()?;
                let (tag, wire) = encoding::decode_key(&mut pair).ok()?;
                if tag != 1 {
                    return None;
                }
                let name = borrow_string(wire, &mut pair, budget)?;
                let (tag, wire) = encoding::decode_key(&mut pair).ok()?;
                if tag != 2 {
                    return None;
                }
                let value = borrow_scalar(wire, &mut pair, budget)?;
                if !pair.is_empty() {
                    return None;
                }
                if !name.is_empty() {
                    log.attributes.push((name, value));
                }
            }
            7 => {
                encoding::uint32::merge(wire, &mut log.dropped_attributes_count, buf, ctx).ok()?;
            }
            8 => encoding::fixed32::merge(wire, &mut log.flags, buf, ctx).ok()?,
            9 => log.trace_id = decode_bytes_bounded(wire, buf, budget).ok()?,
            10 => log.span_id = decode_bytes_bounded(wire, buf, budget).ok()?,
            11 => {
                encoding::fixed64::merge(wire, &mut log.observed_time_unix_nano, buf, ctx).ok()?;
            }
            12 => log.event_name = borrow_string(wire, buf, budget)?.into(),
            _ => return None,
        }
    }
    log.severity_number = (1..=24).contains(&severity).then_some(severity as u8);
    for (id, len) in [(&mut log.trace_id, 16), (&mut log.span_id, 8)] {
        if id.len() != len || id.iter().all(|&b| b == 0) {
            *id = &[];
        }
    }
    Some(log)
}

fn decode_log_record_pb(
    mut buf: &[u8],
    received_unix_nano: u64,
    budget: &mut DecodeBudget,
) -> Result<LogRecord, ProtoErr> {
    budget.charge(128)?;
    let ctx = DecodeContext::default();
    let mut time_unix_nano = 0_u64;
    let mut observed_time_unix_nano = 0_u64;
    let mut severity_number = 0_i32;
    let mut severity_text = String::new();
    let mut body_present = false;
    let mut body_state = AnyValueState::Empty;
    let mut attributes = Map::new();
    let mut dropped_attributes_count = 0_u32;
    let mut flags = 0_u32;
    let mut trace_id: &[u8] = &[];
    let mut span_id: &[u8] = &[];
    let mut event_name = String::new();

    while !buf.is_empty() {
        let (tag, wire) = encoding::decode_key(&mut buf)?;
        match tag {
            1 => encoding::fixed64::merge(wire, &mut time_unix_nano, &mut buf, ctx.clone())?,
            2 => encoding::int32::merge(wire, &mut severity_number, &mut buf, ctx.clone())?,
            3 => severity_text = decode_string_bounded(wire, &mut buf, budget)?,
            5 => {
                require_ld(wire, "protobuf field")?;
                let sub = decode_len_delimited(&mut buf)?;
                body_present = true;
                merge_any_value_state(sub, 0, budget, &mut body_state)?;
            }
            6 => {
                require_ld(wire, "protobuf field")?;
                let sub = decode_len_delimited(&mut buf)?;
                let (k, v) = decode_kv(sub, 0, budget)?;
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
            9 => trace_id = decode_bytes_bounded(wire, &mut buf, budget)?,
            10 => span_id = decode_bytes_bounded(wire, &mut buf, budget)?,
            11 => {
                encoding::fixed64::merge(
                    wire,
                    &mut observed_time_unix_nano,
                    &mut buf,
                    ctx.clone(),
                )?;
            }
            12 => event_name = decode_string_bounded(wire, &mut buf, budget)?,
            _ => encoding::skip_field(wire, tag, &mut buf, ctx.clone())?,
        }
    }

    let sev_num = (1..=24)
        .contains(&severity_number)
        .then_some(severity_number as u8);
    let trace_hex =
        (trace_id.len() == 16 && trace_id.iter().any(|&b| b != 0)).then(|| lower_hex(trace_id));
    let span_hex =
        (span_id.len() == 8 && span_id.iter().any(|&b| b != 0)).then(|| lower_hex(span_id));

    Ok(LogRecord {
        redaction: None,
        time_unix_nano: (time_unix_nano > 0).then_some(time_unix_nano),
        observed_time_unix_nano: (observed_time_unix_nano > 0).then_some(observed_time_unix_nano),
        received_unix_nano,
        res: None,
        vela_service_id: None,
        severity_number: sev_num,
        severity_text: (!severity_text.is_empty()).then_some(severity_text),
        body: if body_present {
            Some(body_state.into_value(budget)?)
        } else {
            None
        },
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
    buf: &[u8],
    received_unix_nano: u64,
) -> Result<DecodedSpans, DecodeError> {
    decode_traces_protobuf_with_budget(buf, received_unix_nano, MAX_DECODED_BYTES)
}

/// Decode an OTLP/Protobuf `ExportTraceServiceRequest` within a caller-supplied budget.
pub fn decode_traces_protobuf_with_budget(
    mut buf: &[u8],
    received_unix_nano: u64,
    max_decoded_bytes: usize,
) -> Result<DecodedSpans, DecodeError> {
    if buf.len() > MAX_LINE_BYTES {
        return Err(DecodeError::TooLarge);
    }
    let budget_limit = max_decoded_bytes.min(MAX_DECODED_BYTES);
    let ctx = DecodeContext::default();
    let mut out = DecodedSpans::default();
    let mut def_bytes = 0_usize;
    let mut decoded_bytes = 0_usize;
    while !buf.is_empty() {
        let (tag, wire) = encoding::decode_key(&mut buf)?;
        if tag == 1 {
            require_ld(
                wire,
                "expected length-delimited ExportTraceServiceRequest.resource_spans",
            )?;
            let sub = decode_len_delimited(&mut buf)?;
            decode_resource_spans_pb(
                sub,
                received_unix_nano,
                budget_limit,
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
    buf: &[u8],
    received_unix_nano: u64,
    budget_limit: usize,
    def_bytes: &mut usize,
    decoded_bytes: &mut usize,
    out: &mut DecodedSpans,
) -> Result<(), ProtoErr> {
    let ctx = DecodeContext::default();
    let mut resource = None;
    let mut schema_url = String::new();
    let mut has_scopes = false;
    let mut meta_budget = DecodeBudget::new(
        MAX_DEFINITION_BYTES
            .saturating_sub(*def_bytes)
            .min(budget_limit.saturating_sub(*decoded_bytes)),
    );

    let mut meta_over_budget = false;
    let mut scan = buf;
    while !scan.is_empty() {
        let (tag, wire) = encoding::decode_key(&mut scan)?;
        match tag {
            1 => {
                require_ld(wire, "ResourceSpans.resource")?;
                let sub = decode_len_delimited(&mut scan)?;
                if meta_over_budget {
                    validate_pb_resource_wire(sub)?;
                } else {
                    match merge_resource_pb(sub, &mut resource, &mut meta_budget) {
                        Ok(()) => {}
                        Err(ProtoErr::BudgetExceeded) => {
                            meta_over_budget = true;
                            validate_pb_resource_wire(sub)?;
                        }
                        Err(err) => return Err(err),
                    }
                }
            }
            2 => {
                require_ld(wire, "ResourceSpans.scope_spans")?;
                let _ = decode_len_delimited(&mut scan)?;
                has_scopes = true;
            }
            3 => {
                if meta_over_budget {
                    validate_pb_string_wire(wire, &mut scan)?;
                } else {
                    let before = scan;
                    match decode_string_bounded(wire, &mut scan, &mut meta_budget) {
                        Ok(url) => schema_url = url,
                        Err(ProtoErr::BudgetExceeded) => {
                            meta_over_budget = true;
                            scan = before;
                            validate_pb_string_wire(wire, &mut scan)?;
                        }
                        Err(err) => return Err(err),
                    }
                }
            }
            _ => encoding::skip_field(wire, tag, &mut scan, ctx.clone())?,
        }
    }
    if !has_scopes {
        return Ok(());
    }
    if meta_over_budget {
        let mut vscan = buf;
        while !vscan.is_empty() {
            let (tag, wire) = encoding::decode_key(&mut vscan)?;
            if tag == 2 {
                require_ld(wire, "ResourceSpans.scope_spans")?;
                out.rejected += validate_pb_scope_spans_wire(decode_len_delimited(&mut vscan)?)?;
            } else {
                encoding::skip_field(wire, tag, &mut vscan, ctx.clone())?;
            }
        }
        return Ok(());
    }
    let res_cost = resource.as_ref().map_or(0, estimate_map_bytes) + schema_url.len();

    let mut scan = buf;
    while !scan.is_empty() {
        let (tag, wire) = encoding::decode_key(&mut scan)?;
        if tag == 2 {
            require_ld(wire, "length-delimited field")?;
            let ss = decode_len_delimited(&mut scan)?;
            decode_scope_spans_pb(
                ss,
                resource.as_ref(),
                res_cost,
                &schema_url,
                received_unix_nano,
                budget_limit,
                def_bytes,
                decoded_bytes,
                out,
            )?;
        } else {
            encoding::skip_field(wire, tag, &mut scan, ctx.clone())?;
        }
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn decode_scope_spans_pb(
    buf: &[u8],
    resource: Option<&Map<String, Value>>,
    res_cost: usize,
    resource_schema_url: &str,
    received_unix_nano: u64,
    budget_limit: usize,
    def_bytes: &mut usize,
    decoded_bytes: &mut usize,
    out: &mut DecodedSpans,
) -> Result<(), ProtoErr> {
    let ctx = DecodeContext::default();
    let mut scope = None;
    let mut scope_schema_url = String::new();
    let mut span_count = 0_u64;
    let mut meta_budget = DecodeBudget::new(
        MAX_DEFINITION_BYTES
            .saturating_sub(*def_bytes)
            .min(budget_limit.saturating_sub(*decoded_bytes)),
    );

    let mut meta_over_budget = false;
    let mut cursor = buf;
    while !cursor.is_empty() {
        let (tag, wire) = encoding::decode_key(&mut cursor)?;
        match tag {
            1 => {
                require_ld(wire, "ScopeSpans.scope")?;
                let sub = decode_len_delimited(&mut cursor)?;
                if meta_over_budget {
                    validate_pb_scope_wire(sub)?;
                } else {
                    match merge_scope_pb(sub, &mut scope, &mut meta_budget) {
                        Ok(()) => {}
                        Err(ProtoErr::BudgetExceeded) => {
                            meta_over_budget = true;
                            validate_pb_scope_wire(sub)?;
                        }
                        Err(err) => return Err(err),
                    }
                }
            }
            2 => {
                require_ld(wire, "ScopeSpans.spans")?;
                let _ = decode_len_delimited(&mut cursor)?;
                span_count += 1;
            }
            3 => {
                if meta_over_budget {
                    validate_pb_string_wire(wire, &mut cursor)?;
                } else {
                    let before = cursor;
                    match decode_string_bounded(wire, &mut cursor, &mut meta_budget) {
                        Ok(url) => scope_schema_url = url,
                        Err(ProtoErr::BudgetExceeded) => {
                            meta_over_budget = true;
                            cursor = before;
                            validate_pb_string_wire(wire, &mut cursor)?;
                        }
                        Err(err) => return Err(err),
                    }
                }
            }
            _ => encoding::skip_field(wire, tag, &mut cursor, ctx.clone())?,
        }
    }
    if span_count == 0 {
        return Ok(());
    }
    let scope_cost = scope.as_ref().map_or(0, estimate_map_bytes) + scope_schema_url.len();
    let def_cost = res_cost.saturating_add(scope_cost);
    if meta_over_budget
        || def_bytes.saturating_add(def_cost) > MAX_DEFINITION_BYTES
        || decoded_bytes.saturating_add(def_cost) > budget_limit
    {
        // Validate every skipped span's wire structure on definition budget exhaustion (R15#36).
        let mut vscan = buf;
        while !vscan.is_empty() {
            let (tag, wire) = encoding::decode_key(&mut vscan)?;
            if tag == 2 {
                require_ld(wire, "ScopeSpans.spans")?;
                validate_pb_span_wire(decode_len_delimited(&mut vscan)?)?;
            } else {
                encoding::skip_field(wire, tag, &mut vscan, ctx.clone())?;
            }
        }
        out.rejected += span_count;
        return Ok(());
    }
    *def_bytes = def_bytes.saturating_add(def_cost);
    *decoded_bytes = decoded_bytes.saturating_add(def_cost);
    let def = Arc::new(Definition {
        resource: resource.cloned(),
        resource_schema_url: resource_schema_url.to_owned(),
        scope,
        scope_schema_url,
    });

    let mut cursor = buf;
    while !cursor.is_empty() {
        let (tag, wire) = encoding::decode_key(&mut cursor)?;
        if tag == 2 {
            require_ld(wire, "length-delimited field")?;
            let raw = decode_len_delimited(&mut cursor)?;
            if out.spans.len() >= MAX_ITEMS_PER_REQUEST || *decoded_bytes >= budget_limit {
                validate_pb_span_wire(raw)?;
                out.rejected += 1;
                continue;
            }
            let avail = budget_limit.saturating_sub(*decoded_bytes);
            let mut item_budget = DecodeBudget::new(avail);
            match decode_span_pb(raw, received_unix_nano, &mut item_budget) {
                Ok(Some(span)) => {
                    let cost = item_budget.spent(avail).max(128);
                    if decoded_bytes.saturating_add(cost) > budget_limit {
                        out.rejected += 1;
                        continue;
                    }
                    *decoded_bytes = decoded_bytes.saturating_add(cost);
                    out.spans.push((Arc::clone(&def), span));
                }
                Ok(None) => {
                    out.rejected += 1;
                }
                Err(ProtoErr::BudgetExceeded) => {
                    validate_pb_span_wire(raw)?;
                    out.rejected += 1;
                }
                Err(err @ ProtoErr::Wire(_)) => return Err(err),
            }
        } else {
            encoding::skip_field(wire, tag, &mut cursor, ctx.clone())?;
        }
    }
    Ok(())
}

fn decode_span_pb(
    mut buf: &[u8],
    received_unix_nano: u64,
    budget: &mut DecodeBudget,
) -> Result<Option<OtlpSpan>, ProtoErr> {
    budget.charge(128)?;
    let ctx = DecodeContext::default();
    let mut trace_id: &[u8] = &[];
    let mut span_id: &[u8] = &[];
    let mut trace_state = String::new();
    let mut parent_span_id: &[u8] = &[];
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
    let mut invalid_ids = false;
    let mut status_code = SpanStatusCode::Unset;
    let mut status_message = None;
    let mut flags = 0_u32;

    while !buf.is_empty() {
        let (tag, wire) = encoding::decode_key(&mut buf)?;
        match tag {
            1 => trace_id = decode_bytes_bounded(wire, &mut buf, budget)?,
            2 => span_id = decode_bytes_bounded(wire, &mut buf, budget)?,
            3 => trace_state = decode_string_bounded(wire, &mut buf, budget)?,
            4 => parent_span_id = decode_bytes_bounded(wire, &mut buf, budget)?,
            5 => name = decode_string_bounded(wire, &mut buf, budget)?,
            6 => encoding::int32::merge(wire, &mut kind, &mut buf, ctx.clone())?,
            7 => {
                encoding::fixed64::merge(wire, &mut start_time_unix_nano, &mut buf, ctx.clone())?;
            }
            8 => encoding::fixed64::merge(wire, &mut end_time_unix_nano, &mut buf, ctx.clone())?,
            9 => {
                require_ld(wire, "protobuf field")?;
                let (k, v) = decode_kv(decode_len_delimited(&mut buf)?, 0, budget)?;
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
            11 => {
                require_ld(wire, "protobuf field")?;
                events.push(decode_span_event_pb(
                    decode_len_delimited(&mut buf)?,
                    budget,
                )?);
            }
            12 => {
                encoding::uint32::merge(wire, &mut dropped_events_count, &mut buf, ctx.clone())?;
            }
            13 => {
                require_ld(wire, "protobuf field")?;
                match decode_span_link_pb(decode_len_delimited(&mut buf)?, budget)? {
                    Some(link) => links.push(link),
                    None => invalid_ids = true,
                }
            }
            14 => {
                encoding::uint32::merge(wire, &mut dropped_links_count, &mut buf, ctx.clone())?;
            }
            15 => {
                require_ld(wire, "protobuf field")?;
                // Protobuf message merge semantics: repeated `Span.status` fragments update only
                // the fields present in each fragment instead of resetting prior code/message (R14#45).
                let mut st = decode_len_delimited(&mut buf)?;
                while !st.is_empty() {
                    let (stag, swire) = encoding::decode_key(&mut st)?;
                    match stag {
                        2 => {
                            let msg = decode_string_bounded(swire, &mut st, budget)?;
                            status_message = (!msg.is_empty()).then_some(msg);
                        }
                        3 => {
                            let mut code = 0_i32;
                            encoding::int32::merge(swire, &mut code, &mut st, ctx.clone())?;
                            status_code = SpanStatusCode::from_proto(code);
                        }
                        _ => encoding::skip_field(swire, stag, &mut st, ctx.clone())?,
                    }
                }
            }
            16 => encoding::fixed32::merge(wire, &mut flags, &mut buf, ctx.clone())?,
            _ => encoding::skip_field(wire, tag, &mut buf, ctx.clone())?,
        }
    }

    let trace_ok = trace_id.len() == 16 && trace_id.iter().any(|&b| b != 0);
    let span_ok = span_id.len() == 8 && span_id.iter().any(|&b| b != 0);
    let parent_ok = parent_span_id.is_empty() || parent_span_id.len() == 8;
    if invalid_ids || !trace_ok || !span_ok || !parent_ok {
        return Ok(None);
    }
    Ok(Some(OtlpSpan {
        trace_id: lower_hex(trace_id),
        span_id: lower_hex(span_id),
        parent_span_id: (!parent_span_id.is_empty() && parent_span_id.iter().any(|&b| b != 0))
            .then(|| lower_hex(parent_span_id)),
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
    }))
}

fn decode_span_event_pb(mut buf: &[u8], budget: &mut DecodeBudget) -> Result<SpanEvent, ProtoErr> {
    budget.charge(64)?;
    let ctx = DecodeContext::default();
    let mut time_unix_nano = 0_u64;
    let mut name = String::new();
    let mut attributes = Map::new();
    let mut dropped_attributes_count = 0_u32;
    while !buf.is_empty() {
        let (tag, wire) = encoding::decode_key(&mut buf)?;
        match tag {
            1 => encoding::fixed64::merge(wire, &mut time_unix_nano, &mut buf, ctx.clone())?,
            2 => name = decode_string_bounded(wire, &mut buf, budget)?,
            3 => {
                require_ld(wire, "protobuf field")?;
                let (k, v) = decode_kv(decode_len_delimited(&mut buf)?, 0, budget)?;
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

fn decode_span_link_pb(
    mut buf: &[u8],
    budget: &mut DecodeBudget,
) -> Result<Option<SpanLink>, ProtoErr> {
    budget.charge(64)?;
    let ctx = DecodeContext::default();
    let mut trace_id: &[u8] = &[];
    let mut span_id: &[u8] = &[];
    let mut trace_state = String::new();
    let mut attributes = Map::new();
    let mut dropped_attributes_count = 0_u32;
    let mut flags = 0_u32;
    while !buf.is_empty() {
        let (tag, wire) = encoding::decode_key(&mut buf)?;
        match tag {
            1 => trace_id = decode_bytes_bounded(wire, &mut buf, budget)?,
            2 => span_id = decode_bytes_bounded(wire, &mut buf, budget)?,
            3 => trace_state = decode_string_bounded(wire, &mut buf, budget)?,
            4 => {
                require_ld(wire, "protobuf field")?;
                let (k, v) = decode_kv(decode_len_delimited(&mut buf)?, 0, budget)?;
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
    let trace_ok = trace_id.len() == 16 && trace_id.iter().any(|&b| b != 0);
    let span_ok = span_id.len() == 8 && span_id.iter().any(|&b| b != 0);
    if !trace_ok || !span_ok {
        return Ok(None);
    }
    Ok(Some(SpanLink {
        trace_id: lower_hex(trace_id),
        span_id: lower_hex(span_id),
        trace_state: (!trace_state.is_empty()).then_some(trace_state),
        attributes,
        dropped_attributes_count,
        flags,
    }))
}

/// Decode an OTLP/Protobuf `ExportMetricsServiceRequest` with per-request budgets.
pub fn decode_metrics_protobuf(
    buf: &[u8],
    received_unix_nano: u64,
) -> Result<DecodedMetrics, DecodeError> {
    decode_metrics_protobuf_with_budget(buf, received_unix_nano, MAX_DECODED_BYTES)
}

/// Decode an OTLP/Protobuf `ExportMetricsServiceRequest` within a caller-supplied budget.
pub fn decode_metrics_protobuf_with_budget(
    mut buf: &[u8],
    received_unix_nano: u64,
    max_decoded_bytes: usize,
) -> Result<DecodedMetrics, DecodeError> {
    if buf.len() > MAX_LINE_BYTES {
        return Err(DecodeError::TooLarge);
    }
    let budget_limit = max_decoded_bytes.min(MAX_DECODED_BYTES);
    let ctx = DecodeContext::default();
    let mut out = DecodedMetrics::default();
    let mut decoded_bytes = 0_usize;
    while !buf.is_empty() {
        let (tag, wire) = encoding::decode_key(&mut buf)?;
        if tag == 1 {
            require_ld(
                wire,
                "expected length-delimited ExportMetricsServiceRequest.resource_metrics",
            )?;
            let sub = decode_len_delimited(&mut buf)?;
            decode_resource_metrics_pb(
                sub,
                received_unix_nano,
                budget_limit,
                &mut decoded_bytes,
                &mut out,
            )?;
        } else {
            encoding::skip_field(wire, tag, &mut buf, ctx.clone())?;
        }
    }
    Ok(out)
}

fn validate_pb_scope_logs_wire(mut buf: &[u8]) -> Result<u64, ProtoErr> {
    let ctx = DecodeContext::default();
    let mut count = 0_u64;
    while !buf.is_empty() {
        let (tag, wire) = encoding::decode_key(&mut buf)?;
        match tag {
            1 => {
                require_ld(wire, "ScopeLogs.scope")?;
                validate_pb_scope_wire(decode_len_delimited(&mut buf)?)?;
            }
            2 => {
                require_ld(wire, "ScopeLogs.log_records")?;
                validate_pb_log_record_wire(decode_len_delimited(&mut buf)?)?;
                count += 1;
            }
            3 => validate_pb_string_wire(wire, &mut buf)?,
            _ => encoding::skip_field(wire, tag, &mut buf, ctx.clone())?,
        }
    }
    Ok(count)
}

fn validate_pb_scope_spans_wire(mut buf: &[u8]) -> Result<u64, ProtoErr> {
    let ctx = DecodeContext::default();
    let mut count = 0_u64;
    while !buf.is_empty() {
        let (tag, wire) = encoding::decode_key(&mut buf)?;
        match tag {
            1 => {
                require_ld(wire, "ScopeSpans.scope")?;
                validate_pb_scope_wire(decode_len_delimited(&mut buf)?)?;
            }
            2 => {
                require_ld(wire, "ScopeSpans.spans")?;
                validate_pb_span_wire(decode_len_delimited(&mut buf)?)?;
                count += 1;
            }
            3 => validate_pb_string_wire(wire, &mut buf)?,
            _ => encoding::skip_field(wire, tag, &mut buf, ctx.clone())?,
        }
    }
    Ok(count)
}

fn validate_pb_string_wire(wire: WireType, buf: &mut &[u8]) -> Result<(), ProtoErr> {
    if wire != WireType::LengthDelimited {
        return Err(ProtoErr::Wire("expected length-delimited string".into()));
    }
    let bytes = decode_len_delimited(buf)?;
    if std::str::from_utf8(bytes).is_err() {
        return Err(ProtoErr::Wire("invalid UTF-8 in protobuf string".into()));
    }
    Ok(())
}

/// Schema-aware, allocation-free validation of nested OTLP `AnyValue` (R10#22).
fn validate_pb_any_value_wire(mut buf: &[u8], depth: usize) -> Result<(), ProtoErr> {
    if depth > MAX_DEPTH {
        return Err(ProtoErr::Wire(
            "protobuf value nesting limit exceeded".into(),
        ));
    }
    let ctx = DecodeContext::default();
    while !buf.is_empty() {
        let (tag, wire) = encoding::decode_key(&mut buf)?;
        match tag {
            1 => validate_pb_string_wire(wire, &mut buf)?,
            2 => {
                let mut b = false;
                encoding::bool::merge(wire, &mut b, &mut buf, ctx.clone())?;
            }
            3 => {
                let mut i = 0_i64;
                encoding::int64::merge(wire, &mut i, &mut buf, ctx.clone())?;
            }
            4 => {
                let mut f = 0.0_f64;
                encoding::double::merge(wire, &mut f, &mut buf, ctx.clone())?;
            }
            5 => {
                require_ld(wire, "AnyValue.array_value")?;
                let mut arr = decode_len_delimited(&mut buf)?;
                while !arr.is_empty() {
                    let (atag, awire) = encoding::decode_key(&mut arr)?;
                    if atag == 1 {
                        require_ld(awire, "ArrayValue.values")?;
                        validate_pb_any_value_wire(decode_len_delimited(&mut arr)?, depth + 1)?;
                    } else {
                        encoding::skip_field(awire, atag, &mut arr, ctx.clone())?;
                    }
                }
            }
            6 => {
                require_ld(wire, "AnyValue.kvlist_value")?;
                let mut kvlist = decode_len_delimited(&mut buf)?;
                while !kvlist.is_empty() {
                    let (ktag, kwire) = encoding::decode_key(&mut kvlist)?;
                    if ktag == 1 {
                        require_ld(kwire, "KeyValueList.values")?;
                        validate_pb_kv_wire(decode_len_delimited(&mut kvlist)?, depth + 1)?;
                    } else {
                        encoding::skip_field(kwire, ktag, &mut kvlist, ctx.clone())?;
                    }
                }
            }
            7 => {
                require_ld(wire, "AnyValue.bytes_value")?;
                let _ = decode_len_delimited(&mut buf)?;
            }
            _ => encoding::skip_field(wire, tag, &mut buf, ctx.clone())?,
        }
    }
    Ok(())
}

/// Schema-aware, allocation-free validation of OTLP `KeyValue` (R10#22).
fn validate_pb_kv_wire(mut buf: &[u8], depth: usize) -> Result<(), ProtoErr> {
    if depth > MAX_DEPTH {
        return Err(ProtoErr::Wire("protobuf kv nesting limit exceeded".into()));
    }
    let ctx = DecodeContext::default();
    while !buf.is_empty() {
        let (tag, wire) = encoding::decode_key(&mut buf)?;
        match tag {
            1 => validate_pb_string_wire(wire, &mut buf)?,
            2 => {
                require_ld(wire, "KeyValue.value")?;
                validate_pb_any_value_wire(decode_len_delimited(&mut buf)?, depth + 1)?;
            }
            _ => encoding::skip_field(wire, tag, &mut buf, ctx.clone())?,
        }
    }
    Ok(())
}

/// Schema-aware, allocation-free validation of OTLP `Resource` (R10#22).
fn validate_pb_resource_wire(mut buf: &[u8]) -> Result<(), ProtoErr> {
    let ctx = DecodeContext::default();
    while !buf.is_empty() {
        let (tag, wire) = encoding::decode_key(&mut buf)?;
        match tag {
            1 => {
                require_ld(wire, "protobuf field")?;
                validate_pb_kv_wire(decode_len_delimited(&mut buf)?, 0)?;
            }
            2 => {
                let mut d = 0_u32;
                encoding::uint32::merge(wire, &mut d, &mut buf, ctx.clone())?;
            }
            _ => encoding::skip_field(wire, tag, &mut buf, ctx.clone())?,
        }
    }
    Ok(())
}

/// Schema-aware, allocation-free validation of OTLP `InstrumentationScope` (R10#22).
fn validate_pb_scope_wire(mut buf: &[u8]) -> Result<(), ProtoErr> {
    let ctx = DecodeContext::default();
    while !buf.is_empty() {
        let (tag, wire) = encoding::decode_key(&mut buf)?;
        match tag {
            1 | 2 => validate_pb_string_wire(wire, &mut buf)?,
            3 => {
                require_ld(wire, "protobuf field")?;
                validate_pb_kv_wire(decode_len_delimited(&mut buf)?, 0)?;
            }
            4 => {
                let mut d = 0_u32;
                encoding::uint32::merge(wire, &mut d, &mut buf, ctx.clone())?;
            }
            _ => encoding::skip_field(wire, tag, &mut buf, ctx.clone())?,
        }
    }
    Ok(())
}

/// Schema-aware, allocation-free validation of `ExponentialHistogramDataPoint.Buckets` (R10#22).
fn validate_pb_buckets_wire(mut buf: &[u8]) -> Result<(), ProtoErr> {
    let ctx = DecodeContext::default();
    while !buf.is_empty() {
        let (tag, wire) = encoding::decode_key(&mut buf)?;
        match tag {
            1 => {
                let mut off = 0_i32;
                encoding::sint32::merge(wire, &mut off, &mut buf, ctx.clone())?;
            }
            2 if wire == WireType::LengthDelimited => {
                let mut packed = decode_len_delimited(&mut buf)?;
                while !packed.is_empty() {
                    let _ = encoding::decode_varint(&mut packed)?;
                }
            }
            2 if wire == WireType::Varint => {
                let _ = encoding::decode_varint(&mut buf)?;
            }
            2 => {
                return Err(ProtoErr::Wire(
                    "expected packed or varint Buckets.bucket_counts".into(),
                ));
            }
            _ => encoding::skip_field(wire, tag, &mut buf, ctx.clone())?,
        }
    }
    Ok(())
}

/// Schema-aware, allocation-free validation of a metric datapoint matching `arm_tag` (5=Gauge,
/// 7=Sum, 9=Histogram, 10=ExpHistogram, 11=Summary) returning its `time_unix_nano` (R10#22).
fn validate_pb_metric_dp_and_time(
    arm_tag: u32,
    mut dp: &[u8],
    fallback_ns: u64,
) -> Result<u64, ProtoErr> {
    let ctx = DecodeContext::default();
    let mut ts = 0_u64;
    while !dp.is_empty() {
        let (tag, wire) = encoding::decode_key(&mut dp)?;
        match (arm_tag, tag) {
            (_, 3) => encoding::fixed64::merge(wire, &mut ts, &mut dp, ctx.clone())?,
            // Common start_time_unix_nano (tag 2) + fixed64 count/zero_count fields
            (_, 2) | (9 | 11, 4) | (10, 4 | 7) => {
                let mut v = 0_u64;
                encoding::fixed64::merge(wire, &mut v, &mut dp, ctx.clone())?;
            }
            // Double value/sum/min/max/zero_threshold fields across datapoint types
            (5 | 7, 4) | (9, 5 | 11 | 12) | (10, 5 | 12 | 13 | 14) | (11, 5) => {
                let mut f = 0.0_f64;
                encoding::double::merge(wire, &mut f, &mut dp, ctx.clone())?;
            }
            // NumberDataPoint as_int
            (5 | 7, 6) => {
                let mut i = 0_i64;
                encoding::sfixed64::merge(wire, &mut i, &mut dp, ctx.clone())?;
            }
            // Repeated KeyValue attributes across datapoint types
            (5 | 7 | 11, 7) | (9, 9) | (10, 1) => {
                require_ld(wire, "protobuf field")?;
                validate_pb_kv_wire(decode_len_delimited(&mut dp)?, 0)?;
            }
            // Exemplar submessages (NumberDataPoint=5, Histogram=8, ExpHistogram=11) (R11#20, R14#44)
            (5 | 7, 5) | (9, 8) | (10, 11) => {
                if wire != WireType::LengthDelimited {
                    return Err(ProtoErr::Wire("expected length-delimited exemplar".into()));
                }
                validate_pb_exemplar_wire(decode_len_delimited(&mut dp)?)?;
            }
            // uint32 flags across datapoint types
            (5 | 7 | 11, 8) | (9 | 10, 10) => {
                let mut fl = 0_u32;
                encoding::uint32::merge(wire, &mut fl, &mut dp, ctx.clone())?;
            }
            // HistogramDataPoint packed OR unpacked fixed64 bucket_counts / double explicit_bounds (R16#37)
            (9, 6) => match wire {
                WireType::LengthDelimited => {
                    let packed = decode_len_delimited(&mut dp)?;
                    if !packed.len().is_multiple_of(8) {
                        return Err(ProtoErr::Wire(
                            "truncated packed fixed64 bucket_counts".into(),
                        ));
                    }
                }
                WireType::SixtyFourBit => {
                    let mut v = 0_u64;
                    encoding::fixed64::merge(wire, &mut v, &mut dp, ctx.clone())?;
                }
                _ => {
                    return Err(ProtoErr::Wire(
                        "unexpected wire type for HistogramDataPoint.bucket_counts".into(),
                    ));
                }
            },
            (9, 7) => match wire {
                WireType::LengthDelimited => {
                    let packed = decode_len_delimited(&mut dp)?;
                    if !packed.len().is_multiple_of(8) {
                        return Err(ProtoErr::Wire(
                            "truncated packed double explicit_bounds".into(),
                        ));
                    }
                }
                WireType::SixtyFourBit => {
                    let mut v = 0.0_f64;
                    encoding::double::merge(wire, &mut v, &mut dp, ctx.clone())?;
                }
                _ => {
                    return Err(ProtoErr::Wire(
                        "unexpected wire type for HistogramDataPoint.explicit_bounds".into(),
                    ));
                }
            },
            // ExponentialHistogramDataPoint scale & buckets
            (10, 6) => {
                let mut sc = 0_i32;
                encoding::sint32::merge(wire, &mut sc, &mut dp, ctx.clone())?;
            }
            (10, 8 | 9) => {
                require_ld(wire, "protobuf field")?;
                validate_pb_buckets_wire(decode_len_delimited(&mut dp)?)?;
            }
            // SummaryDataPoint quantile_values
            (11, 6) => {
                require_ld(wire, "protobuf field")?;
                let mut qv = decode_len_delimited(&mut dp)?;
                while !qv.is_empty() {
                    let (qtag, qwire) = encoding::decode_key(&mut qv)?;
                    if matches!(qtag, 1 | 2) {
                        let mut f = 0.0_f64;
                        encoding::double::merge(qwire, &mut f, &mut qv, ctx.clone())?;
                    } else {
                        encoding::skip_field(qwire, qtag, &mut qv, ctx.clone())?;
                    }
                }
            }
            _ => encoding::skip_field(wire, tag, &mut dp, ctx.clone())?,
        }
    }
    Ok(if ts == 0 { fallback_ns } else { ts })
}

/// Schema-aware, allocation-free validation of an OTLP `Exemplar` message per
/// `opentelemetry/proto/metrics/v1/metrics.proto` (`7=filtered_attributes`, `2=time_unix_nano`,
/// `3=as_double`, `4=span_id`, `5=trace_id`, `6=as_int`) (R11#20, R12#14).
fn validate_pb_exemplar_wire(mut ex: &[u8]) -> Result<(), ProtoErr> {
    let ctx = DecodeContext::default();
    while !ex.is_empty() {
        let (tag, wire) = encoding::decode_key(&mut ex)?;
        match tag {
            7 => {
                if wire != WireType::LengthDelimited {
                    return Err(ProtoErr::Wire(
                        "expected length-delimited exemplar filtered_attributes".into(),
                    ));
                }
                validate_pb_kv_wire(decode_len_delimited(&mut ex)?, 0)?;
            }
            2 => {
                let mut ts = 0_u64;
                encoding::fixed64::merge(wire, &mut ts, &mut ex, ctx.clone())?;
            }
            3 => {
                let mut f = 0.0_f64;
                encoding::double::merge(wire, &mut f, &mut ex, ctx.clone())?;
            }
            4 | 5 => {
                if wire != WireType::LengthDelimited {
                    return Err(ProtoErr::Wire(
                        "expected length-delimited exemplar id".into(),
                    ));
                }
                let _ = decode_len_delimited(&mut ex)?;
            }
            6 => {
                let mut i = 0_i64;
                encoding::sfixed64::merge(wire, &mut i, &mut ex, ctx.clone())?;
            }
            _ => encoding::skip_field(wire, tag, &mut ex, ctx.clone())?,
        }
    }
    Ok(())
}

/// Zero-allocation structural wire validator for budget-rejected `LogRecord` messages (R14#48).
fn validate_pb_log_record_wire(mut buf: &[u8]) -> Result<(), ProtoErr> {
    let ctx = DecodeContext::default();
    while !buf.is_empty() {
        let (tag, wire) = encoding::decode_key(&mut buf)?;
        match tag {
            1 | 11 => {
                let mut ts = 0_u64;
                encoding::fixed64::merge(wire, &mut ts, &mut buf, ctx.clone())?;
            }
            2 => {
                let mut sev = 0_i32;
                encoding::int32::merge(wire, &mut sev, &mut buf, ctx.clone())?;
            }
            3 | 12 => validate_pb_string_wire(wire, &mut buf)?,
            5 => {
                if wire != WireType::LengthDelimited {
                    return Err(ProtoErr::Wire("expected length-delimited log body".into()));
                }
                validate_pb_any_value_wire(decode_len_delimited(&mut buf)?, 0)?;
            }
            6 => {
                if wire != WireType::LengthDelimited {
                    return Err(ProtoErr::Wire(
                        "expected length-delimited log attribute".into(),
                    ));
                }
                validate_pb_kv_wire(decode_len_delimited(&mut buf)?, 0)?;
            }
            7 => {
                let mut n = 0_u32;
                encoding::uint32::merge(wire, &mut n, &mut buf, ctx.clone())?;
            }
            8 => {
                let mut fl = 0_u32;
                encoding::fixed32::merge(wire, &mut fl, &mut buf, ctx.clone())?;
            }
            9 | 10 => {
                if wire != WireType::LengthDelimited {
                    return Err(ProtoErr::Wire("expected length-delimited log id".into()));
                }
                let _ = decode_len_delimited(&mut buf)?;
            }
            _ => encoding::skip_field(wire, tag, &mut buf, ctx.clone())?,
        }
    }
    Ok(())
}

/// Zero-allocation structural wire validator for budget-rejected `Span` messages (R14#48).
fn validate_pb_span_wire(mut buf: &[u8]) -> Result<(), ProtoErr> {
    let ctx = DecodeContext::default();
    while !buf.is_empty() {
        let (tag, wire) = encoding::decode_key(&mut buf)?;
        match tag {
            1 | 2 | 4 => {
                if wire != WireType::LengthDelimited {
                    return Err(ProtoErr::Wire("expected length-delimited span id".into()));
                }
                let _ = decode_len_delimited(&mut buf)?;
            }
            3 | 5 => validate_pb_string_wire(wire, &mut buf)?,
            6 => {
                let mut k = 0_i32;
                encoding::int32::merge(wire, &mut k, &mut buf, ctx.clone())?;
            }
            7 | 8 => {
                let mut ts = 0_u64;
                encoding::fixed64::merge(wire, &mut ts, &mut buf, ctx.clone())?;
            }
            9 => {
                if wire != WireType::LengthDelimited {
                    return Err(ProtoErr::Wire(
                        "expected length-delimited span attribute".into(),
                    ));
                }
                validate_pb_kv_wire(decode_len_delimited(&mut buf)?, 0)?;
            }
            10 | 12 | 14 => {
                let mut n = 0_u32;
                encoding::uint32::merge(wire, &mut n, &mut buf, ctx.clone())?;
            }
            11 => {
                if wire != WireType::LengthDelimited {
                    return Err(ProtoErr::Wire(
                        "expected length-delimited span event".into(),
                    ));
                }
                let mut ev = decode_len_delimited(&mut buf)?;
                while !ev.is_empty() {
                    let (etag, ewire) = encoding::decode_key(&mut ev)?;
                    match etag {
                        1 => {
                            let mut ts = 0_u64;
                            encoding::fixed64::merge(ewire, &mut ts, &mut ev, ctx.clone())?;
                        }
                        2 => validate_pb_string_wire(ewire, &mut ev)?,
                        3 => {
                            if ewire != WireType::LengthDelimited {
                                return Err(ProtoErr::Wire(
                                    "expected length-delimited event attr".into(),
                                ));
                            }
                            validate_pb_kv_wire(decode_len_delimited(&mut ev)?, 0)?;
                        }
                        4 => {
                            let mut n = 0_u32;
                            encoding::uint32::merge(ewire, &mut n, &mut ev, ctx.clone())?;
                        }
                        _ => encoding::skip_field(ewire, etag, &mut ev, ctx.clone())?,
                    }
                }
            }
            13 => {
                if wire != WireType::LengthDelimited {
                    return Err(ProtoErr::Wire("expected length-delimited span link".into()));
                }
                let mut lk = decode_len_delimited(&mut buf)?;
                while !lk.is_empty() {
                    let (ltag, lwire) = encoding::decode_key(&mut lk)?;
                    match ltag {
                        1 | 2 => {
                            if lwire != WireType::LengthDelimited {
                                return Err(ProtoErr::Wire(
                                    "expected length-delimited link id".into(),
                                ));
                            }
                            let _ = decode_len_delimited(&mut lk)?;
                        }
                        3 => validate_pb_string_wire(lwire, &mut lk)?,
                        4 => {
                            if lwire != WireType::LengthDelimited {
                                return Err(ProtoErr::Wire(
                                    "expected length-delimited link attr".into(),
                                ));
                            }
                            validate_pb_kv_wire(decode_len_delimited(&mut lk)?, 0)?;
                        }
                        5 => {
                            let mut n = 0_u32;
                            encoding::uint32::merge(lwire, &mut n, &mut lk, ctx.clone())?;
                        }
                        6 => {
                            let mut fl = 0_u32;
                            encoding::fixed32::merge(lwire, &mut fl, &mut lk, ctx.clone())?;
                        }
                        _ => encoding::skip_field(lwire, ltag, &mut lk, ctx.clone())?,
                    }
                }
            }
            15 => {
                if wire != WireType::LengthDelimited {
                    return Err(ProtoErr::Wire(
                        "expected length-delimited span status".into(),
                    ));
                }
                let mut st = decode_len_delimited(&mut buf)?;
                while !st.is_empty() {
                    let (stag, swire) = encoding::decode_key(&mut st)?;
                    match stag {
                        2 => validate_pb_string_wire(swire, &mut st)?,
                        3 => {
                            let mut c = 0_i32;
                            encoding::int32::merge(swire, &mut c, &mut st, ctx.clone())?;
                        }
                        _ => encoding::skip_field(swire, stag, &mut st, ctx.clone())?,
                    }
                }
            }
            16 => {
                let mut fl = 0_u32;
                encoding::fixed32::merge(wire, &mut fl, &mut buf, ctx.clone())?;
            }
            _ => encoding::skip_field(wire, tag, &mut buf, ctx.clone())?,
        }
    }
    Ok(())
}

/// Schema-aware, allocation-free validation of an entire metric data arm container (R10#22).
fn validate_pb_metric_container_wire(arm_tag: u32, mut buf: &[u8]) -> Result<(), ProtoErr> {
    let ctx = DecodeContext::default();
    while !buf.is_empty() {
        let (tag, wire) = encoding::decode_key(&mut buf)?;
        match (arm_tag, tag) {
            (_, 1) => {
                require_ld(wire, "protobuf field")?;
                let dp = decode_len_delimited(&mut buf)?;
                let _ = validate_pb_metric_dp_and_time(arm_tag, dp, 0)?;
            }
            (7 | 9 | 10, 2) => {
                let mut t = 0_i32;
                encoding::int32::merge(wire, &mut t, &mut buf, ctx.clone())?;
            }
            (7, 3) => {
                let mut m = false;
                encoding::bool::merge(wire, &mut m, &mut buf, ctx.clone())?;
            }
            _ => encoding::skip_field(wire, tag, &mut buf, ctx.clone())?,
        }
    }
    Ok(())
}

/// Zero-allocation wire-validating scan across ALL `Resource` fragments of a `ResourceMetrics`
/// message for `service.name` (up to 128 bytes) when full resource decoding exceeds budget (R10#22, R10#24).
enum ResourceServiceFallback {
    Found(String),
    Absent,
    Unrecoverable,
}

fn extract_pb_resource_service_name_from_rm(
    mut rm_buf: &[u8],
) -> Result<ResourceServiceFallback, ProtoErr> {
    let ctx = DecodeContext::default();
    let mut found: Option<&str> = None;
    let mut unrecoverable = false;
    while !rm_buf.is_empty() {
        let (rtag, rwire) = encoding::decode_key(&mut rm_buf)?;
        if rtag != 1 || rwire != WireType::LengthDelimited {
            encoding::skip_field(rwire, rtag, &mut rm_buf, ctx.clone())?;
            continue;
        }
        let mut res_buf = decode_len_delimited(&mut rm_buf)?;
        while !res_buf.is_empty() {
            let (tag, wire) = encoding::decode_key(&mut res_buf)?;
            if tag == 1 {
                require_ld(wire, "length-delimited field")?;
                let mut kv = decode_len_delimited(&mut res_buf)?;
                let mut is_service = false;
                let mut svc_val: Option<&str> = None;
                let mut val_oversized = false;
                while !kv.is_empty() {
                    let (ktag, kwire) = encoding::decode_key(&mut kv)?;
                    match ktag {
                        1 => {
                            require_ld(kwire, "KeyValue.key")?;
                            let kbytes = decode_len_delimited(&mut kv)?;
                            if std::str::from_utf8(kbytes).is_err() {
                                return Err(ProtoErr::Wire(
                                    "invalid UTF-8 in attribute key".into(),
                                ));
                            }
                            // Proto3 last-field wins for KeyValue.key (R11#19).
                            is_service = kbytes == b"service.name";
                        }
                        2 => {
                            require_ld(kwire, "KeyValue.value")?;
                            let av_slice = decode_len_delimited(&mut kv)?;
                            validate_pb_any_value_wire(av_slice, 0)?;
                            let mut av = av_slice;
                            while !av.is_empty() {
                                let (atag, awire) = encoding::decode_key(&mut av)?;
                                if atag == 1 {
                                    require_ld(awire, "ArrayValue.values")?;
                                    let sbytes = decode_len_delimited(&mut av)?;
                                    let s = std::str::from_utf8(sbytes).map_err(|_| {
                                        ProtoErr::Wire(
                                            "invalid UTF-8 in AnyValue.string_value".into(),
                                        )
                                    })?;
                                    if sbytes.len() <= 128 && !s.trim().is_empty() {
                                        svc_val = Some(s);
                                        val_oversized = false;
                                    } else {
                                        svc_val = None;
                                        val_oversized = sbytes.len() > 128;
                                    }
                                } else {
                                    // Any other AnyValue oneof arm supersedes an earlier string_value (R11#19).
                                    if matches!(atag, 2..=7) {
                                        svc_val = None;
                                        val_oversized = false;
                                    }
                                    encoding::skip_field(awire, atag, &mut av, ctx.clone())?;
                                }
                            }
                        }
                        _ => encoding::skip_field(kwire, ktag, &mut kv, ctx.clone())?,
                    }
                }
                if is_service {
                    found = svc_val;
                    unrecoverable = val_oversized;
                }
            } else if tag == 2 {
                let mut d = 0_u32;
                encoding::uint32::merge(wire, &mut d, &mut res_buf, ctx.clone())?;
            } else {
                encoding::skip_field(wire, tag, &mut res_buf, ctx.clone())?;
            }
        }
    }
    if unrecoverable {
        Ok(ResourceServiceFallback::Unrecoverable)
    } else if let Some(s) = found {
        Ok(ResourceServiceFallback::Found(s.to_owned()))
    } else {
        Ok(ResourceServiceFallback::Absent)
    }
}

fn reject_pb_resource_metrics_dps(
    mut buf: &[u8],
    service: &Arc<str>,
    received_unix_nano: u64,
    decoded_bytes: &mut usize,
    budget_limit: usize,
    out: &mut DecodedMetrics,
) -> Result<(), ProtoErr> {
    let ctx = DecodeContext::default();
    while !buf.is_empty() {
        let (tag, wire) = encoding::decode_key(&mut buf)?;
        match tag {
            1 => {
                require_ld(wire, "protobuf field")?;
                validate_pb_resource_wire(decode_len_delimited(&mut buf)?)?;
            }
            2 => {
                require_ld(wire, "protobuf field")?;
                let sm = decode_len_delimited(&mut buf)?;
                reject_pb_scope_metrics_dps(
                    sm,
                    service,
                    received_unix_nano,
                    decoded_bytes,
                    budget_limit,
                    out,
                )?;
            }
            3 => validate_pb_string_wire(wire, &mut buf)?,
            _ => encoding::skip_field(wire, tag, &mut buf, ctx.clone())?,
        }
    }
    Ok(())
}

fn decode_resource_metrics_pb(
    buf: &[u8],
    received_unix_nano: u64,
    budget_limit: usize,
    decoded_bytes: &mut usize,
    out: &mut DecodedMetrics,
) -> Result<(), ProtoErr> {
    let ctx = DecodeContext::default();
    let mut resource = None;
    let mut resource_schema_url = String::new();
    let mut has_scopes = false;
    let mut meta_over_budget = false;
    let mut meta_budget = DecodeBudget::new(budget_limit.saturating_sub(*decoded_bytes));

    let mut scan = buf;
    while !scan.is_empty() {
        let (tag, wire) = encoding::decode_key(&mut scan)?;
        match tag {
            1 => {
                require_ld(wire, "protobuf field")?;
                let rbuf = decode_len_delimited(&mut scan)?;
                if meta_over_budget {
                    validate_pb_resource_wire(rbuf)?;
                } else {
                    match merge_resource_pb(rbuf, &mut resource, &mut meta_budget) {
                        Ok(()) => {}
                        Err(ProtoErr::BudgetExceeded) => {
                            validate_pb_resource_wire(rbuf)?;
                            meta_over_budget = true;
                        }
                        Err(e) => return Err(e),
                    }
                }
            }
            2 => {
                require_ld(wire, "protobuf field")?;
                let _ = decode_len_delimited(&mut scan)?;
                has_scopes = true;
            }
            3 => {
                if meta_over_budget {
                    validate_pb_string_wire(wire, &mut scan)?;
                } else {
                    match decode_string_bounded(wire, &mut scan, &mut meta_budget) {
                        Ok(s) => resource_schema_url = s,
                        Err(ProtoErr::BudgetExceeded) => meta_over_budget = true,
                        Err(e) => return Err(e),
                    }
                }
            }
            _ => encoding::skip_field(wire, tag, &mut scan, ctx.clone())?,
        }
    }
    if !has_scopes {
        return Ok(());
    }
    if meta_over_budget {
        let fallback = extract_pb_resource_service_name_from_rm(buf)?;
        let (service, unrecoverable): (Arc<str>, bool) = match fallback {
            ResourceServiceFallback::Found(s) => (Arc::from(s), false),
            ResourceServiceFallback::Absent => (Arc::from("unknown"), false),
            ResourceServiceFallback::Unrecoverable => (Arc::from("unknown"), true),
        };
        let rej_before = out.rejected;
        reject_pb_resource_metrics_dps(
            buf,
            &service,
            received_unix_nano,
            decoded_bytes,
            budget_limit,
            out,
        )?;
        // Mark unattributed metadata-overflow loss ONLY when at least one datapoint was actually
        // rejected AND the service name was genuinely unrecoverable (R12#16).
        if unrecoverable && out.rejected > rej_before {
            out.rejected_meta_overflow = true;
        }
        return Ok(());
    }
    // Borrow service name directly and check retained budget BEFORE moving `resource` into the
    // shared Arc so no duplicate resource copies are allocated against the permit (R9#18).
    let service: Arc<str> = Arc::from(service_name_from_resource_map(resource.as_ref()));
    let res_cost = resource.as_ref().map_or(0, estimate_map_bytes) + resource_schema_url.len() + 32;
    if decoded_bytes.saturating_add(res_cost) > budget_limit {
        drop(resource);
        return reject_pb_resource_metrics_dps(
            buf,
            &service,
            received_unix_nano,
            decoded_bytes,
            budget_limit,
            out,
        );
    }
    let res_fp_seed = hash_resource_fingerprint_seed(resource.as_ref(), &resource_schema_url);
    let shared_res_schema: Arc<str> = Arc::from(resource_schema_url);
    let shared_res_attrs = MetricStreamIdentity::resource_attrs_into_arc(resource);
    *decoded_bytes = decoded_bytes.saturating_add(res_cost);

    let mut scan = buf;
    while !scan.is_empty() {
        let (tag, wire) = encoding::decode_key(&mut scan)?;
        if tag == 2 {
            require_ld(wire, "length-delimited field")?;
            let sm = decode_len_delimited(&mut scan)?;
            decode_scope_metrics_pb(
                sm,
                &service,
                res_fp_seed,
                &shared_res_attrs,
                &shared_res_schema,
                received_unix_nano,
                budget_limit,
                decoded_bytes,
                out,
            )?;
        } else {
            encoding::skip_field(wire, tag, &mut scan, ctx.clone())?;
        }
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn decode_scope_metrics_pb(
    buf: &[u8],
    service: &Arc<str>,
    res_fp_seed: ResourceFingerprintSeed,
    shared_res_attrs: &Arc<BTreeMap<String, Value>>,
    shared_res_schema: &Arc<str>,
    received_unix_nano: u64,
    budget_limit: usize,
    decoded_bytes: &mut usize,
    out: &mut DecodedMetrics,
) -> Result<(), ProtoErr> {
    let ctx = DecodeContext::default();
    let mut scope = None;
    let mut scope_schema_url = String::new();
    let mut has_metrics = false;
    let mut meta_over_budget = false;
    let mut meta_budget = DecodeBudget::new(budget_limit.saturating_sub(*decoded_bytes));

    let mut scan = buf;
    while !scan.is_empty() {
        let (tag, wire) = encoding::decode_key(&mut scan)?;
        match tag {
            1 => {
                require_ld(wire, "protobuf field")?;
                let sbuf = decode_len_delimited(&mut scan)?;
                if meta_over_budget {
                    validate_pb_scope_wire(sbuf)?;
                } else {
                    match merge_scope_pb(sbuf, &mut scope, &mut meta_budget) {
                        Ok(()) => {}
                        Err(ProtoErr::BudgetExceeded) => {
                            validate_pb_scope_wire(sbuf)?;
                            meta_over_budget = true;
                        }
                        Err(e) => return Err(e),
                    }
                }
            }
            2 => {
                require_ld(wire, "protobuf field")?;
                let _ = decode_len_delimited(&mut scan)?;
                has_metrics = true;
            }
            3 => {
                if meta_over_budget {
                    validate_pb_string_wire(wire, &mut scan)?;
                } else {
                    match decode_string_bounded(wire, &mut scan, &mut meta_budget) {
                        Ok(s) => scope_schema_url = s,
                        Err(ProtoErr::BudgetExceeded) => meta_over_budget = true,
                        Err(e) => return Err(e),
                    }
                }
            }
            _ => encoding::skip_field(wire, tag, &mut scan, ctx.clone())?,
        }
    }
    if !has_metrics {
        return Ok(());
    }
    if meta_over_budget {
        return reject_pb_scope_metrics_dps(
            buf,
            service,
            received_unix_nano,
            decoded_bytes,
            budget_limit,
            out,
        );
    }
    // Check scope budget BEFORE moving `scope` into `MetricStreamIdentity` (R9#18).
    let scope_cost = 48 + scope_schema_url.len() + scope.as_ref().map_or(0, estimate_map_bytes);
    if decoded_bytes.saturating_add(scope_cost) > budget_limit {
        drop(scope);
        return reject_pb_scope_metrics_dps(
            buf,
            service,
            received_unix_nano,
            decoded_bytes,
            budget_limit,
            out,
        );
    }
    let stream_fp: Arc<str> = Arc::from(finish_metric_stream_fingerprint(
        res_fp_seed,
        scope.as_ref(),
        &scope_schema_url,
    ));
    let stream_id = Arc::new(MetricStreamIdentity::from_shared_resource_owned(
        Arc::clone(shared_res_attrs),
        Arc::clone(shared_res_schema),
        scope,
        scope_schema_url,
    ));
    *decoded_bytes = decoded_bytes.saturating_add(scope_cost);

    let mut scan = buf;
    while !scan.is_empty() {
        let (tag, wire) = encoding::decode_key(&mut scan)?;
        if tag == 2 {
            require_ld(wire, "length-delimited field")?;
            let sub = decode_len_delimited(&mut scan)?;
            decode_metric_pb(
                sub,
                service,
                &stream_fp,
                &stream_id,
                received_unix_nano,
                budget_limit,
                decoded_bytes,
                out,
            )?;
        } else {
            encoding::skip_field(wire, tag, &mut scan, ctx.clone())?;
        }
    }
    Ok(())
}

/// Zero-allocation helper to iterate every occurrence of `arm_tag` inside `metric_buf[start_off..]`
/// (R10#11).
fn for_each_metric_arm_slice(
    metric_buf: &[u8],
    arm_tag: u32,
    start_off: usize,
    mut f: impl FnMut(&[u8]) -> Result<(), ProtoErr>,
) -> Result<(), ProtoErr> {
    let ctx = DecodeContext::default();
    let mut scan = &metric_buf[start_off..];
    while !scan.is_empty() {
        let (tag, wire) = encoding::decode_key(&mut scan)?;
        if tag == arm_tag {
            require_ld(wire, "Metric.data")?;
            let slice = decode_len_delimited(&mut scan)?;
            f(slice)?;
        } else {
            encoding::skip_field(wire, tag, &mut scan, ctx.clone())?;
        }
    }
    Ok(())
}

/// Find the surviving `Metric.data` oneof arm `(arm_tag, start_offset)` without allocating a
/// slice vector, validating all overwritten arms with schema-aware validation (R10#11, R10#22, R10#23).
fn find_surviving_metric_arm(orig_buf: &[u8]) -> Result<Option<(u32, usize)>, ProtoErr> {
    let ctx = DecodeContext::default();
    let mut scan = orig_buf;
    let mut active: Option<(u32, usize)> = None;
    while !scan.is_empty() {
        let field_off = orig_buf.len() - scan.len();
        let (tag, wire) = encoding::decode_key(&mut scan)?;
        if matches!(tag, 5 | 7 | 9 | 10 | 11) {
            require_ld(wire, "Metric.data")?;
            let _ = decode_len_delimited(&mut scan)?;
            match active {
                Some((cur_tag, _)) if cur_tag == tag => {}
                Some((prev_tag, prev_off)) => {
                    for_each_metric_arm_slice(&orig_buf[..field_off], prev_tag, prev_off, |s| {
                        validate_pb_metric_container_wire(prev_tag, s)
                    })?;
                    active = Some((tag, field_off));
                }
                None => {
                    active = Some((tag, field_off));
                }
            }
        } else if matches!(tag, 1..=3) {
            // Validate Metric name/description/unit UTF-8 on discarded paths too (R12#15).
            validate_pb_string_wire(wire, &mut scan)?;
        } else {
            encoding::skip_field(wire, tag, &mut scan, ctx.clone())?;
        }
    }
    Ok(active)
}

#[allow(clippy::too_many_arguments)]
fn decode_metric_pb(
    orig_buf: &[u8],
    service: &Arc<str>,
    stream_fp: &Arc<str>,
    stream_id: &Arc<MetricStreamIdentity>,
    received_unix_nano: u64,
    budget_limit: usize,
    decoded_bytes: &mut usize,
    out: &mut DecodedMetrics,
) -> Result<(), ProtoErr> {
    let ctx = DecodeContext::default();
    let mut name = String::new();
    let mut unit = String::new();
    let mut active_arm: Option<(u32, usize)> = None;
    let mut meta_budget = DecodeBudget::new(budget_limit.saturating_sub(*decoded_bytes));
    let mut meta_over_budget = false;
    let mut buf = orig_buf;
    while !buf.is_empty() {
        let field_off = orig_buf.len() - buf.len();
        let (tag, wire) = encoding::decode_key(&mut buf)?;
        match tag {
            1 => {
                if meta_over_budget {
                    validate_pb_string_wire(wire, &mut buf)?;
                } else {
                    match decode_string_bounded(wire, &mut buf, &mut meta_budget) {
                        Ok(s) => name = s,
                        Err(ProtoErr::BudgetExceeded) => meta_over_budget = true,
                        Err(e) => return Err(e),
                    }
                }
            }
            2 => {
                // Validate `Metric.description` UTF-8 on the normal decode path too (R13#17).
                validate_pb_string_wire(wire, &mut buf)?;
            }
            3 => {
                if meta_over_budget {
                    validate_pb_string_wire(wire, &mut buf)?;
                } else {
                    match decode_string_bounded(wire, &mut buf, &mut meta_budget) {
                        Ok(s) => unit = s,
                        Err(ProtoErr::BudgetExceeded) => meta_over_budget = true,
                        Err(e) => return Err(e),
                    }
                }
            }
            5 | 7 | 9 | 10 | 11 => {
                require_ld(wire, "protobuf field")?;
                let _ = decode_len_delimited(&mut buf)?;
                match active_arm {
                    Some((cur_tag, _)) if cur_tag == tag => {}
                    Some((prev_tag, prev_off)) => {
                        for_each_metric_arm_slice(
                            &orig_buf[..field_off],
                            prev_tag,
                            prev_off,
                            |s| validate_pb_metric_container_wire(prev_tag, s),
                        )?;
                        active_arm = Some((tag, field_off));
                    }
                    None => {
                        active_arm = Some((tag, field_off));
                    }
                }
            }
            _ => encoding::skip_field(wire, tag, &mut buf, ctx.clone())?,
        }
    }
    let meta_cost = 48_usize
        .saturating_add(name.len())
        .saturating_add(unit.len());
    if meta_over_budget || name.is_empty() || decoded_bytes.saturating_add(meta_cost) > budget_limit
    {
        if let Some((arm_tag, arm_start)) = active_arm {
            reject_pb_metric_arm(
                orig_buf,
                arm_tag,
                arm_start,
                service,
                received_unix_nano,
                decoded_bytes,
                budget_limit,
                out,
            )?;
        }
        return Ok(());
    }
    // Charge retained shared `name` and `unit` storage once against request budget (R8#17).
    *decoded_bytes = decoded_bytes.saturating_add(meta_cost);
    let name: Arc<str> = Arc::from(name);
    let unit: Arc<str> = Arc::from(unit);
    match active_arm {
        Some((5, arm_start)) => {
            decode_number_container_pb(
                orig_buf,
                5,
                arm_start,
                service,
                stream_fp,
                stream_id,
                &name,
                &unit,
                false,
                received_unix_nano,
                budget_limit,
                decoded_bytes,
                out,
            )?;
        }
        Some((7, arm_start)) => {
            decode_number_container_pb(
                orig_buf,
                7,
                arm_start,
                service,
                stream_fp,
                stream_id,
                &name,
                &unit,
                true,
                received_unix_nano,
                budget_limit,
                decoded_bytes,
                out,
            )?;
        }
        Some((9, arm_start)) => {
            decode_explicit_hist_container_pb(
                orig_buf,
                arm_start,
                service,
                stream_fp,
                stream_id,
                &name,
                &unit,
                received_unix_nano,
                budget_limit,
                decoded_bytes,
                out,
            )?;
        }
        Some((11, arm_start)) => {
            reject_pb_metric_arm(
                orig_buf,
                11,
                arm_start,
                service,
                received_unix_nano,
                decoded_bytes,
                budget_limit,
                out,
            )?;
        }
        Some((10, arm_start)) => {
            decode_exp_hist_container_pb(
                orig_buf,
                arm_start,
                service,
                stream_fp,
                stream_id,
                &name,
                &unit,
                received_unix_nano,
                budget_limit,
                decoded_bytes,
                out,
            )?;
        }
        _ => {}
    }
    Ok(())
}

fn reject_pb_scope_metrics_dps(
    mut scope_buf: &[u8],
    service: &Arc<str>,
    fallback_ns: u64,
    decoded_bytes: &mut usize,
    budget_limit: usize,
    out: &mut DecodedMetrics,
) -> Result<(), ProtoErr> {
    let ctx = DecodeContext::default();
    while !scope_buf.is_empty() {
        let (tag, wire) = encoding::decode_key(&mut scope_buf)?;
        match tag {
            1 => {
                require_ld(wire, "protobuf field")?;
                validate_pb_scope_wire(decode_len_delimited(&mut scope_buf)?)?;
            }
            2 => {
                require_ld(wire, "protobuf field")?;
                let mbuf = decode_len_delimited(&mut scope_buf)?;
                // Count rejected datapoints ONLY from actual datapoints in the surviving oneof arm
                // while validating overwritten arms (R10#22, R10#23, R11#22).
                if let Some((arm_tag, arm_start)) = find_surviving_metric_arm(mbuf)? {
                    reject_pb_metric_arm(
                        mbuf,
                        arm_tag,
                        arm_start,
                        service,
                        fallback_ns,
                        decoded_bytes,
                        budget_limit,
                        out,
                    )?;
                }
            }
            3 => validate_pb_string_wire(wire, &mut scope_buf)?,
            _ => encoding::skip_field(wire, tag, &mut scope_buf, ctx.clone())?,
        }
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn reject_pb_metric_arm(
    metric_buf: &[u8],
    arm_tag: u32,
    arm_start: usize,
    service: &Arc<str>,
    fallback_ns: u64,
    decoded_bytes: &mut usize,
    budget_limit: usize,
    out: &mut DecodedMetrics,
) -> Result<(), ProtoErr> {
    let ctx = DecodeContext::default();
    for_each_metric_arm_slice(metric_buf, arm_tag, arm_start, |raw| {
        let mut buf = raw;
        while !buf.is_empty() {
            let (tag, wire) = encoding::decode_key(&mut buf)?;
            if tag == 1 {
                require_ld(wire, "length-delimited field")?;
                let dp = decode_len_delimited(&mut buf)?;
                let ts = validate_pb_metric_dp_and_time(arm_tag, dp, fallback_ns)?;
                out.record_reject(service, ts, decoded_bytes, budget_limit);
            } else {
                match (arm_tag, tag) {
                    (7 | 9 | 10, 2) => {
                        let mut t = 0_i32;
                        encoding::int32::merge(wire, &mut t, &mut buf, ctx.clone())?;
                    }
                    (7, 3) => {
                        let mut m = false;
                        encoding::bool::merge(wire, &mut m, &mut buf, ctx.clone())?;
                    }
                    _ => encoding::skip_field(wire, tag, &mut buf, ctx.clone())?,
                }
            }
        }
        Ok(())
    })?;
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn decode_number_container_pb(
    metric_buf: &[u8],
    arm_tag: u32,
    arm_start: usize,
    service: &Arc<str>,
    stream_fp: &Arc<str>,
    stream_id: &Arc<MetricStreamIdentity>,
    name: &Arc<str>,
    unit: &Arc<str>,
    is_sum: bool,
    received_unix_nano: u64,
    budget_limit: usize,
    decoded_bytes: &mut usize,
    out: &mut DecodedMetrics,
) -> Result<(), ProtoErr> {
    let ctx = DecodeContext::default();
    let mut temporality = AggregationTemporality::Unspecified;
    let mut is_monotonic = false;
    let mut points = 0;

    for_each_metric_arm_slice(metric_buf, arm_tag, arm_start, |buf| {
        let mut scan = buf;
        while !scan.is_empty() {
            let (tag, wire) = encoding::decode_key(&mut scan)?;
            match tag {
                1 => {
                    require_ld(wire, "protobuf field")?;
                    let _ = decode_len_delimited(&mut scan)?;
                    points += 1;
                }
                2 if is_sum => {
                    let mut t = 0_i32;
                    encoding::int32::merge(wire, &mut t, &mut scan, ctx.clone())?;
                    temporality = AggregationTemporality::from_proto(t);
                }
                3 if is_sum => {
                    encoding::bool::merge(wire, &mut is_monotonic, &mut scan, ctx.clone())?;
                }
                _ => encoding::skip_field(wire, tag, &mut scan, ctx.clone())?,
            }
        }
        Ok(())
    })?;
    if points == 0 {
        return Ok(());
    }
    let room = MAX_ITEMS_PER_REQUEST.saturating_sub(out.points.len());
    out.points.reserve(points.min(room));

    for_each_metric_arm_slice(metric_buf, arm_tag, arm_start, |buf| {
        let mut scan = buf;
        while !scan.is_empty() {
            let (tag, wire) = encoding::decode_key(&mut scan)?;
            if tag == 1 {
                require_ld(wire, "length-delimited field")?;
                let dp = decode_len_delimited(&mut scan)?;
                if out.points.len() >= MAX_ITEMS_PER_REQUEST || *decoded_bytes >= budget_limit {
                    let ts = validate_pb_metric_dp_and_time(arm_tag, dp, received_unix_nano)?;
                    out.record_reject(service, ts, decoded_bytes, budget_limit);
                    continue;
                }
                let avail = budget_limit.saturating_sub(*decoded_bytes);
                let mut item_budget = DecodeBudget::new(avail);
                match decode_number_dp_pb(dp, received_unix_nano, &mut item_budget) {
                    Ok(Some((start_ns, time_ns, has_explicit_time, flags, attrs, val))) => {
                        if is_sum && temporality == AggregationTemporality::Unspecified {
                            out.record_reject(service, time_ns, decoded_bytes, budget_limit);
                            continue;
                        }
                        let cost = item_budget.spent(avail).max(96);
                        if decoded_bytes.saturating_add(cost) > budget_limit {
                            out.record_reject(service, time_ns, decoded_bytes, budget_limit);
                            continue;
                        }
                        *decoded_bytes = decoded_bytes.saturating_add(cost);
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
                            stream_identity: Arc::clone(stream_id),
                            name: Arc::clone(name),
                            unit: Arc::clone(unit),
                            start_time_unix_nano: start_ns,
                            time_unix_nano: time_ns,
                            has_explicit_time,
                            flags,
                            received_unix_nano,
                            attributes: attrs,
                            data,
                        });
                    }
                    Ok(None) | Err(ProtoErr::BudgetExceeded) => {
                        let ts = validate_pb_metric_dp_and_time(arm_tag, dp, received_unix_nano)?;
                        out.record_reject(service, ts, decoded_bytes, budget_limit);
                    }
                    Err(e @ ProtoErr::Wire(_)) => return Err(e),
                }
            } else {
                encoding::skip_field(wire, tag, &mut scan, ctx.clone())?;
            }
        }
        Ok(())
    })?;
    Ok(())
}

type NumberDp = (u64, u64, bool, u32, Attributes, Number);

fn decode_number_dp_pb(
    mut dp: &[u8],
    received_unix_nano: u64,
    budget: &mut DecodeBudget,
) -> Result<Option<NumberDp>, ProtoErr> {
    budget.charge(96)?;
    let ctx = DecodeContext::default();
    let mut attrs = PointAttributes::new(false);
    let mut start_ns = 0_u64;
    let mut raw_time_ns = 0_u64;
    let mut num: Option<Number> = None;
    let mut flags = 0_u32;
    while !dp.is_empty() {
        let field = dp;
        let (dtag, dwire) = encoding::decode_key(&mut dp)?;
        match dtag {
            2 => encoding::fixed64::merge(dwire, &mut start_ns, &mut dp, ctx.clone())?,
            3 => encoding::fixed64::merge(dwire, &mut raw_time_ns, &mut dp, ctx.clone())?,
            4 => {
                let mut f = 0.0_f64;
                encoding::double::merge(dwire, &mut f, &mut dp, ctx.clone())?;
                // Proto3 oneof last-arm wins: a final nonfinite `as_double` supersedes any
                // earlier `as_int` or finite double, including for a numeric NaN.
                num = Some(Number::double(f));
            }
            5 => {
                if dwire != WireType::LengthDelimited {
                    return Err(ProtoErr::Wire("expected length-delimited exemplar".into()));
                }
                validate_pb_exemplar_wire(decode_len_delimited(&mut dp)?)?;
            }
            6 => {
                let mut i = 0_i64;
                encoding::sfixed64::merge(dwire, &mut i, &mut dp, ctx.clone())?;
                num = Some(Number::int(i));
            }
            7 => {
                require_ld(dwire, "datapoint field")?;
                attrs.read(7, field, &mut dp, budget)?;
            }
            8 => encoding::uint32::merge(dwire, &mut flags, &mut dp, ctx.clone())?,
            _ => encoding::skip_field(dwire, dtag, &mut dp, ctx.clone())?,
        }
    }
    if flags & 1 != 0 {
        num = Some(Number {
            as_int: None,
            as_double: None,
        });
    }
    let has_explicit_time = raw_time_ns > 0;
    let time_ns = if has_explicit_time {
        raw_time_ns
    } else {
        received_unix_nano
    };
    Ok(num.map(|val| {
        (
            start_ns,
            time_ns,
            has_explicit_time,
            flags,
            attrs.finish(),
            val,
        )
    }))
}

#[allow(clippy::too_many_arguments)]
fn decode_explicit_hist_container_pb(
    orig_metric_buf: &[u8],
    arm_start: usize,
    service: &Arc<str>,
    stream_fp: &Arc<str>,
    stream_id: &Arc<MetricStreamIdentity>,
    name: &Arc<str>,
    unit: &Arc<str>,
    received_unix_nano: u64,
    budget_limit: usize,
    decoded_bytes: &mut usize,
    out: &mut DecodedMetrics,
) -> Result<(), ProtoErr> {
    let ctx = DecodeContext::default();
    let mut temporality = AggregationTemporality::Unspecified;
    for_each_metric_arm_slice(orig_metric_buf, 9, arm_start, |mut buf| {
        while !buf.is_empty() {
            let (tag, wire) = encoding::decode_key(&mut buf)?;
            match tag {
                1 => {
                    require_ld(wire, "Histogram.data_points")?;
                    let _ = decode_len_delimited(&mut buf)?;
                }
                2 => {
                    let mut v = 0_i32;
                    encoding::int32::merge(wire, &mut v, &mut buf, ctx.clone())?;
                    temporality = AggregationTemporality::from_proto(v);
                }
                _ => encoding::skip_field(wire, tag, &mut buf, ctx.clone())?,
            }
        }
        Ok(())
    })?;

    for_each_metric_arm_slice(orig_metric_buf, 9, arm_start, |mut buf| {
        while !buf.is_empty() {
            let (tag, wire) = encoding::decode_key(&mut buf)?;
            if tag == 1 {
                require_ld(wire, "Histogram.data_points")?;
                let dp_buf = decode_len_delimited(&mut buf)?;
                if out.points.len() >= MAX_ITEMS_PER_REQUEST || *decoded_bytes >= budget_limit {
                    let ts_ns = validate_pb_metric_dp_and_time(9, dp_buf, received_unix_nano)?;
                    out.record_reject(service, ts_ns, decoded_bytes, budget_limit);
                    continue;
                }
                let avail = budget_limit.saturating_sub(*decoded_bytes);
                let mut item_budget = DecodeBudget::new(avail);
                match decode_explicit_hist_dp_pb(dp_buf, received_unix_nano, &mut item_budget) {
                    Ok(Some((start_ns, ts_ns, has_explicit_time, flags, attrs, histogram))) => {
                        if temporality == AggregationTemporality::Unspecified {
                            out.record_reject(service, ts_ns, decoded_bytes, budget_limit);
                            continue;
                        }
                        let pt = OtlpMetricPoint {
                            service: Arc::clone(service),
                            stream_fingerprint: Arc::clone(stream_fp),
                            stream_identity: Arc::clone(stream_id),
                            name: Arc::clone(name),
                            unit: Arc::clone(unit),
                            attributes: attrs,
                            start_time_unix_nano: start_ns,
                            time_unix_nano: ts_ns,
                            has_explicit_time,
                            flags,
                            received_unix_nano,
                            data: OtlpMetricData::Histogram {
                                histogram,
                                temporality,
                            },
                        };
                        let cost = estimate_metric_point_bytes(&pt);
                        if decoded_bytes.saturating_add(cost) > budget_limit {
                            out.record_reject(service, ts_ns, decoded_bytes, budget_limit);
                            continue;
                        }
                        *decoded_bytes = decoded_bytes.saturating_add(cost);
                        out.points.push(pt);
                    }
                    Ok(None) | Err(ProtoErr::BudgetExceeded) => {
                        let ts_ns = validate_pb_metric_dp_and_time(9, dp_buf, received_unix_nano)?;
                        out.record_reject(service, ts_ns, decoded_bytes, budget_limit);
                    }
                    Err(e) => return Err(e),
                }
            } else {
                encoding::skip_field(wire, tag, &mut buf, ctx.clone())?;
            }
        }
        Ok(())
    })
}

#[allow(clippy::type_complexity)]
fn decode_explicit_hist_dp_pb(
    mut buf: &[u8],
    received_unix_nano: u64,
    budget: &mut DecodeBudget,
) -> Result<Option<(u64, u64, bool, u32, Attributes, ExplicitHistogram)>, ProtoErr> {
    let ctx = DecodeContext::default();
    let mut attrs = PointAttributes::new(true);
    let mut start_ns = 0_u64;
    let mut ts_ns = 0_u64;
    let mut count = 0_u64;
    let mut sum: Option<f64> = None;
    let mut min: Option<f64> = None;
    let mut max: Option<f64> = None;
    let mut bucket_counts: Vec<u64> = Vec::new();
    let mut bounds: Vec<f64> = Vec::new();
    let mut flags = 0_u32;
    let mut invalid = false;

    while !buf.is_empty() {
        let field = buf;
        let (tag, wire) = encoding::decode_key(&mut buf)?;
        match tag {
            9 => {
                require_ld(wire, "HistogramDataPoint.attributes")?;
                attrs.read(9, field, &mut buf, budget)?;
            }
            2 => encoding::fixed64::merge(wire, &mut start_ns, &mut buf, ctx.clone())?,
            3 => encoding::fixed64::merge(wire, &mut ts_ns, &mut buf, ctx.clone())?,
            4 => encoding::fixed64::merge(wire, &mut count, &mut buf, ctx.clone())?,
            5 => {
                let mut v = 0.0_f64;
                encoding::double::merge(wire, &mut v, &mut buf, ctx.clone())?;
                sum = Some(v);
            }
            6 => match wire {
                WireType::LengthDelimited => {
                    let mut packed = decode_len_delimited(&mut buf)?;
                    if !packed.len().is_multiple_of(8) {
                        return Err(ProtoErr::Wire(
                            "unaligned packed fixed64 in HistogramDataPoint.bucket_counts".into(),
                        ));
                    }
                    bucket_counts
                        .reserve((packed.len() / 8).min(MAX_EXPLICIT_HISTOGRAM_BOUNDS + 1));
                    while !packed.is_empty() {
                        let mut v = 0_u64;
                        encoding::fixed64::merge(
                            WireType::SixtyFourBit,
                            &mut v,
                            &mut packed,
                            ctx.clone(),
                        )?;
                        if bucket_counts.len() <= MAX_EXPLICIT_HISTOGRAM_BOUNDS {
                            budget.charge(8)?;
                            bucket_counts.push(v);
                        } else {
                            invalid = true;
                        }
                    }
                }
                WireType::SixtyFourBit => {
                    let mut v = 0_u64;
                    encoding::fixed64::merge(wire, &mut v, &mut buf, ctx.clone())?;
                    if bucket_counts.len() <= MAX_EXPLICIT_HISTOGRAM_BOUNDS {
                        budget.charge(8)?;
                        bucket_counts.push(v);
                    } else {
                        invalid = true;
                    }
                }
                _ => {
                    return Err(ProtoErr::Wire(
                        "unexpected wire type for HistogramDataPoint.bucket_counts".into(),
                    ));
                }
            },
            7 => match wire {
                WireType::LengthDelimited => {
                    let mut packed = decode_len_delimited(&mut buf)?;
                    if !packed.len().is_multiple_of(8) {
                        return Err(ProtoErr::Wire(
                            "unaligned packed double in HistogramDataPoint.explicit_bounds".into(),
                        ));
                    }
                    bounds.reserve((packed.len() / 8).min(MAX_EXPLICIT_HISTOGRAM_BOUNDS));
                    while !packed.is_empty() {
                        let mut v = 0.0_f64;
                        encoding::double::merge(
                            WireType::SixtyFourBit,
                            &mut v,
                            &mut packed,
                            ctx.clone(),
                        )?;
                        if bounds.len() < MAX_EXPLICIT_HISTOGRAM_BOUNDS {
                            budget.charge(8)?;
                            bounds.push(v);
                        } else {
                            invalid = true;
                        }
                    }
                }
                WireType::SixtyFourBit => {
                    let mut v = 0.0_f64;
                    encoding::double::merge(wire, &mut v, &mut buf, ctx.clone())?;
                    if bounds.len() < MAX_EXPLICIT_HISTOGRAM_BOUNDS {
                        budget.charge(8)?;
                        bounds.push(v);
                    } else {
                        invalid = true;
                    }
                }
                _ => {
                    return Err(ProtoErr::Wire(
                        "unexpected wire type for HistogramDataPoint.explicit_bounds".into(),
                    ));
                }
            },
            8 => {
                require_ld(wire, "HistogramDataPoint.exemplars")?;
                validate_pb_exemplar_wire(decode_len_delimited(&mut buf)?)?;
            }
            10 => {
                encoding::uint32::merge(wire, &mut flags, &mut buf, ctx.clone())?;
            }
            11 => {
                let mut v = 0.0_f64;
                encoding::double::merge(wire, &mut v, &mut buf, ctx.clone())?;
                min = Some(v);
            }
            12 => {
                let mut v = 0.0_f64;
                encoding::double::merge(wire, &mut v, &mut buf, ctx.clone())?;
                max = Some(v);
            }
            _ => encoding::skip_field(wire, tag, &mut buf, ctx.clone())?,
        }
    }
    if invalid
        || !sum.is_none_or(f64::is_finite)
        || !min.is_none_or(f64::is_finite)
        || !max.is_none_or(f64::is_finite)
    {
        return Ok(None);
    }
    if bucket_counts.is_empty() && !bounds.is_empty() {
        bucket_counts = vec![0_u64; bounds.len() + 1];
    }
    let histogram = ExplicitHistogram {
        count,
        sum,
        min,
        max,
        bounds,
        bucket_counts,
    };
    if !histogram.is_valid() {
        return Ok(None);
    }
    let has_explicit_time = ts_ns > 0;
    let eff_ts = if has_explicit_time {
        ts_ns
    } else {
        received_unix_nano
    };
    Ok(Some((
        start_ns,
        eff_ts,
        has_explicit_time,
        flags,
        attrs.finish(),
        histogram,
    )))
}

#[allow(clippy::too_many_arguments)]
fn decode_exp_hist_container_pb(
    metric_buf: &[u8],
    arm_start: usize,
    service: &Arc<str>,
    stream_fp: &Arc<str>,
    stream_id: &Arc<MetricStreamIdentity>,
    name: &Arc<str>,
    unit: &Arc<str>,
    received_unix_nano: u64,
    budget_limit: usize,
    decoded_bytes: &mut usize,
    out: &mut DecodedMetrics,
) -> Result<(), ProtoErr> {
    let ctx = DecodeContext::default();
    let mut temporality = AggregationTemporality::Unspecified;
    let mut has_dps = false;

    for_each_metric_arm_slice(metric_buf, 10, arm_start, |buf| {
        let mut scan = buf;
        while !scan.is_empty() {
            let (tag, wire) = encoding::decode_key(&mut scan)?;
            match tag {
                1 => {
                    require_ld(wire, "protobuf field")?;
                    let _ = decode_len_delimited(&mut scan)?;
                    has_dps = true;
                }
                2 => {
                    let mut t = 0_i32;
                    encoding::int32::merge(wire, &mut t, &mut scan, ctx.clone())?;
                    temporality = AggregationTemporality::from_proto(t);
                }
                _ => encoding::skip_field(wire, tag, &mut scan, ctx.clone())?,
            }
        }
        Ok(())
    })?;
    if !has_dps {
        return Ok(());
    }

    for_each_metric_arm_slice(metric_buf, 10, arm_start, |buf| {
        let mut scan = buf;
        while !scan.is_empty() {
            let (tag, wire) = encoding::decode_key(&mut scan)?;
            if tag == 1 {
                require_ld(wire, "length-delimited field")?;
                let dp = decode_len_delimited(&mut scan)?;
                if out.points.len() >= MAX_ITEMS_PER_REQUEST || *decoded_bytes >= budget_limit {
                    let ts = validate_pb_metric_dp_and_time(10, dp, received_unix_nano)?;
                    out.record_reject(service, ts, decoded_bytes, budget_limit);
                    continue;
                }
                let avail = budget_limit.saturating_sub(*decoded_bytes);
                let mut item_budget = DecodeBudget::new(avail);
                match decode_exp_hist_dp_pb(dp, received_unix_nano, &mut item_budget) {
                    Ok(Some((start_ns, time_ns, has_explicit_time, flags, attrs, hist))) => {
                        if temporality == AggregationTemporality::Unspecified {
                            out.record_reject(service, time_ns, decoded_bytes, budget_limit);
                            continue;
                        }
                        let cost = item_budget.spent(avail).max(128);
                        if decoded_bytes.saturating_add(cost) > budget_limit {
                            out.record_reject(service, time_ns, decoded_bytes, budget_limit);
                            continue;
                        }
                        *decoded_bytes = decoded_bytes.saturating_add(cost);
                        out.points.push(OtlpMetricPoint {
                            service: Arc::clone(service),
                            stream_fingerprint: Arc::clone(stream_fp),
                            stream_identity: Arc::clone(stream_id),
                            name: Arc::clone(name),
                            unit: Arc::clone(unit),
                            start_time_unix_nano: start_ns,
                            time_unix_nano: time_ns,
                            has_explicit_time,
                            flags,
                            received_unix_nano,
                            attributes: attrs,
                            data: OtlpMetricData::ExpHistogram {
                                histogram: hist,
                                temporality,
                            },
                        });
                    }
                    Ok(None) | Err(ProtoErr::BudgetExceeded) => {
                        let ts = validate_pb_metric_dp_and_time(10, dp, received_unix_nano)?;
                        out.record_reject(service, ts, decoded_bytes, budget_limit);
                    }
                    Err(e @ ProtoErr::Wire(_)) => return Err(e),
                }
            } else {
                encoding::skip_field(wire, tag, &mut scan, ctx.clone())?;
            }
        }
        Ok(())
    })?;
    Ok(())
}

type ExpHistDp = (u64, u64, bool, u32, Attributes, ExpHistogram);

fn decode_exp_hist_dp_pb(
    mut dp: &[u8],
    received_unix_nano: u64,
    budget: &mut DecodeBudget,
) -> Result<Option<ExpHistDp>, ProtoErr> {
    budget.charge(128)?;
    let ctx = DecodeContext::default();
    let mut attrs = PointAttributes::new(false);
    let mut start_ns = 0_u64;
    let mut raw_time_ns = 0_u64;
    let mut count = 0_u64;
    let mut sum = None;
    let mut scale = 0_i32;
    let mut zero_count = 0_u64;
    let mut positive = Buckets::default();
    let mut negative = Buckets::default();
    let mut min = None;
    let mut max = None;
    let mut zero_threshold = 0.0_f64;
    let mut zero_threshold_invalid = false;
    let mut flags = 0_u32;

    while !dp.is_empty() {
        let field = dp;
        let (dtag, dwire) = encoding::decode_key(&mut dp)?;
        match dtag {
            1 => {
                require_ld(dwire, "datapoint field")?;
                attrs.read(1, field, &mut dp, budget)?;
            }
            2 => encoding::fixed64::merge(dwire, &mut start_ns, &mut dp, ctx.clone())?,
            3 => encoding::fixed64::merge(dwire, &mut raw_time_ns, &mut dp, ctx.clone())?,
            4 => encoding::fixed64::merge(dwire, &mut count, &mut dp, ctx.clone())?,
            5 => {
                let mut f = 0.0_f64;
                encoding::double::merge(dwire, &mut f, &mut dp, ctx.clone())?;
                // Last-field wins: a nonfinite override clears any earlier finite sum (R14#46).
                sum = f.is_finite().then_some(f);
            }
            6 => encoding::sint32::merge(dwire, &mut scale, &mut dp, ctx.clone())?,
            7 => encoding::fixed64::merge(dwire, &mut zero_count, &mut dp, ctx.clone())?,
            8 => {
                require_ld(dwire, "datapoint field")?;
                merge_buckets_pb(decode_len_delimited(&mut dp)?, &mut positive, budget)?;
            }
            9 => {
                require_ld(dwire, "datapoint field")?;
                merge_buckets_pb(decode_len_delimited(&mut dp)?, &mut negative, budget)?;
            }
            10 => encoding::uint32::merge(dwire, &mut flags, &mut dp, ctx.clone())?,
            11 => {
                if dwire != WireType::LengthDelimited {
                    return Err(ProtoErr::Wire("expected length-delimited exemplar".into()));
                }
                validate_pb_exemplar_wire(decode_len_delimited(&mut dp)?)?;
            }
            12 => {
                let mut f = 0.0_f64;
                encoding::double::merge(dwire, &mut f, &mut dp, ctx.clone())?;
                min = f.is_finite().then_some(f);
            }
            13 => {
                let mut f = 0.0_f64;
                encoding::double::merge(dwire, &mut f, &mut dp, ctx.clone())?;
                max = f.is_finite().then_some(f);
            }
            14 => {
                let mut f = 0.0_f64;
                encoding::double::merge(dwire, &mut f, &mut dp, ctx.clone())?;
                if f.is_finite() && f >= 0.0 {
                    zero_threshold = f;
                    zero_threshold_invalid = false;
                } else {
                    zero_threshold_invalid = true;
                }
            }
            _ => encoding::skip_field(dwire, dtag, &mut dp, ctx.clone())?,
        }
    }
    if zero_threshold_invalid {
        return Ok(None);
    }
    let has_explicit_time = raw_time_ns > 0;
    let time_ns = if has_explicit_time {
        raw_time_ns
    } else {
        received_unix_nano
    };
    Ok(Some((
        start_ns,
        time_ns,
        has_explicit_time,
        flags,
        attrs.finish(),
        ExpHistogram {
            count,
            sum: sum.unwrap_or(f64::NAN),
            min: min.unwrap_or(f64::NAN),
            max: max.unwrap_or(f64::NAN),
            scale,
            zero_count,
            zero_threshold,
            positive,
            negative,
        },
    )))
}

fn merge_buckets_pb(
    mut buf: &[u8],
    target: &mut Buckets,
    budget: &mut DecodeBudget,
) -> Result<(), ProtoErr> {
    let ctx = DecodeContext::default();
    while !buf.is_empty() {
        let (tag, wire) = encoding::decode_key(&mut buf)?;
        match tag {
            1 => encoding::sint32::merge(wire, &mut target.offset, &mut buf, ctx.clone())?,
            2 if wire == WireType::LengthDelimited => {
                let mut packed = decode_len_delimited(&mut buf)?;
                while !packed.is_empty() {
                    let v = encoding::decode_varint(&mut packed)?;
                    budget.charge(8)?;
                    target.bucket_counts.push(v);
                }
            }
            2 if wire == WireType::Varint => {
                let v = encoding::decode_varint(&mut buf)?;
                budget.charge(8)?;
                target.bucket_counts.push(v);
            }
            2 => {
                return Err(ProtoErr::Wire(
                    "expected packed or varint Buckets.bucket_counts".into(),
                ));
            }
            _ => encoding::skip_field(wire, tag, &mut buf, ctx.clone())?,
        }
    }
    Ok(())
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
            // Unwrap canonical Vela `@t` typed representations back to native OTLP wire types.
            if let Some(Value::String(tag)) = map.get("@t")
                && map.len() == 2
                && let Some(val) = map.get("v")
            {
                match tag.as_str() {
                    "bytes" => {
                        if let Some(b64) = val.as_str()
                            && let Some(raw) = base64_decode_flexible(b64)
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

/// Encode Vela records into a standard OTLP/Protobuf `ExportLogsServiceRequest`,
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
    let mut dp = Vec::<u8>::new();
    if pt.flags != 0 {
        encoding::uint32::encode(8, &pt.flags, &mut dp);
    }
    if pt.start_time_unix_nano > 0 {
        encoding::fixed64::encode(2, &pt.start_time_unix_nano, &mut dp);
    }
    encoding::fixed64::encode(3, &pt.time_unix_nano, &mut dp);
    if let Some(i) = num.as_int {
        encoding::sfixed64::encode(6, &i, &mut dp);
    } else if let Some(f) = num.as_double {
        encoding::double::encode(4, &f, &mut dp);
    }
    for (k, v) in pt.attributes.iter() {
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
                let mut dp = Vec::<u8>::new();
                if pt.flags != 0 {
                    encoding::uint32::encode(10, &pt.flags, &mut dp);
                }
                for (k, v) in pt.attributes.iter() {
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
            OtlpMetricData::Histogram {
                histogram,
                temporality,
            } => {
                let mut dp = Vec::<u8>::new();
                if pt.flags != 0 {
                    encoding::uint32::encode(10, &pt.flags, &mut dp);
                }
                for (k, v) in pt.attributes.iter() {
                    encode_kv(k, v, 9, &mut dp);
                }
                if pt.start_time_unix_nano > 0 {
                    encoding::fixed64::encode(2, &pt.start_time_unix_nano, &mut dp);
                }
                encoding::fixed64::encode(3, &pt.time_unix_nano, &mut dp);
                encoding::fixed64::encode(4, &histogram.count, &mut dp);
                if let Some(s) = histogram.sum.filter(|v| v.is_finite()) {
                    encoding::double::encode(5, &s, &mut dp);
                }
                if !histogram.bucket_counts.is_empty() {
                    let mut packed = Vec::with_capacity(histogram.bucket_counts.len() * 8);
                    for &c in &histogram.bucket_counts {
                        packed.extend_from_slice(&c.to_le_bytes());
                    }
                    write_len_delimited(6, &packed, &mut dp);
                }
                if !histogram.bounds.is_empty() {
                    let mut packed = Vec::with_capacity(histogram.bounds.len() * 8);
                    for &b in &histogram.bounds {
                        packed.extend_from_slice(&b.to_le_bytes());
                    }
                    write_len_delimited(7, &packed, &mut dp);
                }
                if let Some(lo) = histogram.min.filter(|v| v.is_finite()) {
                    encoding::double::encode(11, &lo, &mut dp);
                }
                if let Some(hi) = histogram.max.filter(|v| v.is_finite()) {
                    encoding::double::encode(12, &hi, &mut dp);
                }
                let mut container = Vec::new();
                write_len_delimited(1, &dp, &mut container);
                let t = temporality.to_proto();
                if t != 0 {
                    encoding::int32::encode(2, &t, &mut container);
                }
                write_len_delimited(9, &container, &mut metric);
            }
        }

        let mut sm = Vec::new();
        let id = &pt.stream_identity;
        if !id.scope_name.is_empty()
            || !id.scope_version.is_empty()
            || !id.scope_attributes.is_empty()
        {
            let mut sb = Vec::new();
            if !id.scope_name.is_empty() {
                encoding::string::encode(1, &id.scope_name, &mut sb);
            }
            if !id.scope_version.is_empty() {
                encoding::string::encode(2, &id.scope_version, &mut sb);
            }
            for (k, v) in &id.scope_attributes {
                encode_kv(k, v, 3, &mut sb);
            }
            write_len_delimited(1, &sb, &mut sm);
        }
        write_len_delimited(2, &metric, &mut sm);
        if !id.scope_schema_url.is_empty() {
            encoding::string::encode(3, &id.scope_schema_url, &mut sm);
        }

        let mut rb = Vec::new();
        encode_kv(
            "service.name",
            &Value::String(pt.service.to_string()),
            1,
            &mut rb,
        );
        for (k, v) in id.resource_attributes.as_ref() {
            if k != "service.name" {
                encode_kv(k, v, 1, &mut rb);
            }
        }
        let mut rm = Vec::new();
        write_len_delimited(1, &rb, &mut rm);
        write_len_delimited(2, &sm, &mut rm);
        if !id.resource_schema_url.is_empty() {
            encoding::string::encode(3, &id.resource_schema_url.to_string(), &mut rm);
        }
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
/// `Ok(Some((rejected_count, error_message)))` when `partial_success` (field 1) reports
/// rejections or a warning message, `Ok(None)` for clean success, or `Err` if malformed.
pub fn decode_partial_success_protobuf(
    mut buf: &[u8],
) -> Result<Option<(u64, String)>, DecodeError> {
    let ctx = DecodeContext::default();
    let mut rejected = 0_i64;
    let mut message = String::new();
    let mut saw_partial = false;
    while !buf.is_empty() {
        let (tag, wire) = encoding::decode_key(&mut buf)?;
        if tag == 1 {
            if wire != WireType::LengthDelimited {
                return Err(DecodeError::Malformed);
            }
            let mut ps = decode_len_delimited(&mut buf)?;
            saw_partial = true;
            while !ps.is_empty() {
                let (ptag, pwire) = encoding::decode_key(&mut ps)?;
                match ptag {
                    1 => {
                        if pwire != WireType::Varint {
                            return Err(DecodeError::Malformed);
                        }
                        encoding::int64::merge(pwire, &mut rejected, &mut ps, ctx.clone())?;
                    }
                    2 => {
                        if pwire != WireType::LengthDelimited {
                            return Err(DecodeError::Malformed);
                        }
                        encoding::string::merge(pwire, &mut message, &mut ps, ctx.clone())?;
                    }
                    _ => encoding::skip_field(pwire, ptag, &mut ps, ctx.clone())?,
                }
            }
            if rejected < 0 {
                return Err(DecodeError::Malformed);
            }
        } else {
            encoding::skip_field(wire, tag, &mut buf, ctx.clone())?;
        }
    }
    if saw_partial {
        let rej = u64::try_from(rejected).map_err(|_| DecodeError::Malformed)?;
        if rej > 0 || !message.is_empty() {
            return Ok(Some((rej, message)));
        }
    }
    Ok(None)
}
