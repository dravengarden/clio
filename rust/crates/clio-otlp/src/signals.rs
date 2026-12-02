//! Decoded OTLP metrics and trace spans plus JSON decoding, per-request memory
//! budgets, and projection to Clio storage records.

use crate::bounded_json::{MAX_JSON_DEPTH, parse_json_bounded};
use crate::{
    DecodeError, MAX_DEFINITION_BYTES, MAX_LINE_BYTES, decode_kvs, decode_resource, decode_scope,
};
use clio_core::{Buckets, Definition, ExpHistogram, LogRecord, Number};
use serde_json::{Map, Value};
use std::collections::BTreeMap;
use std::sync::Arc;

/// Maximum log records, metric data points, or spans accepted from one request.
pub const MAX_ITEMS_PER_REQUEST: usize = 10_000;
/// Approximate decoded heap budget enforced per request across all signals.
pub const MAX_DECODED_BYTES: usize = 16 * 1024 * 1024;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SpanStatusCode {
    Unset,
    Ok,
    Error,
}

impl SpanStatusCode {
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Unset => "unset",
            Self::Ok => "ok",
            Self::Error => "error",
        }
    }

    #[must_use]
    pub fn from_proto(code: i32) -> Self {
        match code {
            1 => Self::Ok,
            2 => Self::Error,
            _ => Self::Unset,
        }
    }

    #[must_use]
    pub fn from_json(v: &Value) -> Self {
        if let Some(n) = v.as_i64() {
            return Self::from_proto(n as i32);
        }
        match v.as_str().unwrap_or_default() {
            "STATUS_CODE_OK" | "OK" | "ok" => Self::Ok,
            "STATUS_CODE_ERROR" | "ERROR" | "error" => Self::Error,
            _ => Self::Unset,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SpanKind {
    Unspecified,
    Internal,
    Server,
    Client,
    Producer,
    Consumer,
}

impl SpanKind {
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Unspecified => "unspecified",
            Self::Internal => "internal",
            Self::Server => "server",
            Self::Client => "client",
            Self::Producer => "producer",
            Self::Consumer => "consumer",
        }
    }

    #[must_use]
    pub fn from_proto(kind: i32) -> Self {
        match kind {
            1 => Self::Internal,
            2 => Self::Server,
            3 => Self::Client,
            4 => Self::Producer,
            5 => Self::Consumer,
            _ => Self::Unspecified,
        }
    }

    #[must_use]
    pub fn from_json(v: &Value) -> Self {
        if let Some(n) = v.as_i64() {
            return Self::from_proto(n as i32);
        }
        match v.as_str().unwrap_or_default() {
            "SPAN_KIND_INTERNAL" | "INTERNAL" => Self::Internal,
            "SPAN_KIND_SERVER" | "SERVER" => Self::Server,
            "SPAN_KIND_CLIENT" | "CLIENT" => Self::Client,
            "SPAN_KIND_PRODUCER" | "PRODUCER" => Self::Producer,
            "SPAN_KIND_CONSUMER" | "CONSUMER" => Self::Consumer,
            _ => Self::Unspecified,
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct SpanEvent {
    pub time_unix_nano: u64,
    pub name: String,
    pub attributes: Map<String, Value>,
    pub dropped_attributes_count: u32,
}

#[derive(Debug, Clone, PartialEq)]
pub struct SpanLink {
    pub trace_id: String,
    pub span_id: String,
    pub trace_state: Option<String>,
    pub attributes: Map<String, Value>,
    pub dropped_attributes_count: u32,
    pub flags: u32,
}

/// One decoded OTLP span (carrying full `events`/`links`/`trace_state` for `full` mode).
#[derive(Debug, Clone)]
pub struct OtlpSpan {
    pub trace_id: String,
    pub span_id: String,
    pub parent_span_id: Option<String>,
    pub trace_state: Option<String>,
    pub name: String,
    pub kind: SpanKind,
    pub start_time_unix_nano: u64,
    pub end_time_unix_nano: u64,
    pub received_unix_nano: u64,
    pub status_code: SpanStatusCode,
    pub status_message: Option<String>,
    pub attributes: Map<String, Value>,
    pub dropped_attributes_count: u32,
    pub events: Vec<SpanEvent>,
    pub dropped_events_count: u32,
    pub links: Vec<SpanLink>,
    pub dropped_links_count: u32,
    pub flags: u32,
}

impl OtlpSpan {
    /// Duration in milliseconds (0 if timestamps are unordered).
    #[must_use]
    pub fn duration_ms(&self) -> f64 {
        let nanos = self
            .end_time_unix_nano
            .saturating_sub(self.start_time_unix_nano);
        nanos as f64 / 1_000_000.0
    }

    /// Project this span into a Clio `LogRecord` (`event_name = "otel.span"`).
    /// When `summary_only` is true, events/links are omitted and attributes are
    /// bounded; when false (`full` mode), events, links, `trace_state`, and drop
    /// counts are preserved.
    #[must_use]
    pub fn to_log_record(&self, summary_only: bool) -> LogRecord {
        let mut attrs = if summary_only {
            let mut bounded = Map::new();
            for (k, v) in self.attributes.iter().take(16) {
                bounded.insert(k.clone(), v.clone());
            }
            bounded
        } else {
            self.attributes.clone()
        };
        let mut canonical = Map::new();
        canonical.insert("kind".into(), Value::from(self.kind.as_str()));
        canonical.insert("status".into(), Value::from(self.status_code.as_str()));
        canonical.insert("duration_ms".into(), Value::from(self.duration_ms()));
        canonical.insert(
            "start_unix_nano".into(),
            Value::from(self.start_time_unix_nano.to_string()),
        );
        canonical.insert(
            "end_unix_nano".into(),
            Value::from(self.end_time_unix_nano.to_string()),
        );
        if let Some(parent) = &self.parent_span_id
            && !parent.is_empty()
        {
            canonical.insert("parent_id".into(), Value::from(parent.as_str()));
        }
        if let Some(msg) = &self.status_message
            && !msg.is_empty()
        {
            canonical.insert("status_message".into(), Value::from(msg.as_str()));
        }
        if !summary_only {
            if let Some(ts) = &self.trace_state
                && !ts.is_empty()
            {
                canonical.insert("trace_state".into(), Value::from(ts.as_str()));
            }
            if !self.events.is_empty() {
                let evs: Vec<Value> = self
                    .events
                    .iter()
                    .map(|e| {
                        serde_json::json!({
                            "time_unix_nano": e.time_unix_nano.to_string(),
                            "name": e.name,
                            "attributes": e.attributes,
                            "dropped_attributes_count": e.dropped_attributes_count,
                        })
                    })
                    .collect();
                canonical.insert("events".into(), Value::Array(evs));
            }
            if self.dropped_events_count > 0 {
                canonical.insert(
                    "dropped_events_count".into(),
                    Value::from(self.dropped_events_count),
                );
            }
            if !self.links.is_empty() {
                let lks: Vec<Value> = self
                    .links
                    .iter()
                    .map(|l| {
                        serde_json::json!({
                            "trace_id": l.trace_id,
                            "span_id": l.span_id,
                            "trace_state": l.trace_state,
                            "attributes": l.attributes,
                            "dropped_attributes_count": l.dropped_attributes_count,
                            "flags": l.flags,
                        })
                    })
                    .collect();
                canonical.insert("links".into(), Value::Array(lks));
            }
            if self.dropped_links_count > 0 {
                canonical.insert(
                    "dropped_links_count".into(),
                    Value::from(self.dropped_links_count),
                );
            }
        }
        // Keep canonical span fields under reserved `otel.span` so application attributes
        // (such as an app-supplied `span.parent_id`) can never collide with or spoof them.
        attrs.insert("otel.span".into(), Value::Object(canonical));
        let sev = match self.status_code {
            SpanStatusCode::Error => 17,
            SpanStatusCode::Unset | SpanStatusCode::Ok => 9,
        };
        LogRecord {
            time_unix_nano: (self.start_time_unix_nano > 0).then_some(self.start_time_unix_nano),
            observed_time_unix_nano: (self.end_time_unix_nano > 0)
                .then_some(self.end_time_unix_nano),
            received_unix_nano: self.received_unix_nano,
            res: None,
            clio_service_id: None,
            severity_number: Some(sev),
            severity_text: Some(
                if self.status_code == SpanStatusCode::Error {
                    "ERROR"
                } else {
                    "INFO"
                }
                .into(),
            ),
            body: Some(Value::from(self.name.as_str())),
            attributes: attrs,
            dropped_attributes_count: self.dropped_attributes_count,
            flags: self.flags,
            trace_id: (!self.trace_id.is_empty()).then(|| self.trace_id.clone()),
            span_id: (!self.span_id.is_empty()).then(|| self.span_id.clone()),
            event_name: Some("otel.span".into()),
        }
    }
}

#[derive(Debug, Default)]
pub struct DecodedSpans {
    pub spans: Vec<(Arc<Definition>, OtlpSpan)>,
    pub rejected: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AggregationTemporality {
    Unspecified,
    Delta,
    Cumulative,
}

impl AggregationTemporality {
    #[must_use]
    pub fn from_proto(v: i32) -> Self {
        match v {
            1 => Self::Delta,
            2 => Self::Cumulative,
            _ => Self::Unspecified,
        }
    }

    #[must_use]
    pub fn to_proto(self) -> i32 {
        match self {
            Self::Unspecified => 0,
            Self::Delta => 1,
            Self::Cumulative => 2,
        }
    }

    #[must_use]
    pub fn from_json(v: &Value) -> Self {
        if let Some(n) = v.as_i64() {
            return Self::from_proto(n as i32);
        }
        match v.as_str().unwrap_or_default() {
            "AGGREGATION_TEMPORALITY_DELTA" | "DELTA" => Self::Delta,
            "AGGREGATION_TEMPORALITY_CUMULATIVE" | "CUMULATIVE" => Self::Cumulative,
            _ => Self::Unspecified,
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub enum OtlpMetricData {
    Gauge(Number),
    Sum {
        value: Number,
        temporality: AggregationTemporality,
        is_monotonic: bool,
    },
    ExpHistogram {
        histogram: ExpHistogram,
        temporality: AggregationTemporality,
    },
}

/// Shared resource and instrumentation scope identity carried with an OTLP metric stream.
/// Resource attributes and schema URL are shared via `Arc` across all scopes in a
/// `ResourceMetrics` container so many scopes never multiply resource memory (#2).
#[derive(Debug, Clone, PartialEq)]
pub struct MetricStreamIdentity {
    /// Non-`service.name` resource attributes (shared across scopes).
    pub resource_attributes: Arc<BTreeMap<String, Value>>,
    pub resource_schema_url: Arc<str>,
    pub scope_name: String,
    pub scope_version: String,
    pub scope_attributes: BTreeMap<String, Value>,
    pub scope_schema_url: String,
}

impl Default for MetricStreamIdentity {
    fn default() -> Self {
        Self {
            resource_attributes: Arc::new(BTreeMap::new()),
            resource_schema_url: Arc::from(""),
            scope_name: String::new(),
            scope_version: String::new(),
            scope_attributes: BTreeMap::new(),
            scope_schema_url: String::new(),
        }
    }
}

impl MetricStreamIdentity {
    #[must_use]
    pub fn resource_attrs_from_map(
        resource: Option<&Map<String, Value>>,
    ) -> Arc<BTreeMap<String, Value>> {
        let mut resource_attributes = BTreeMap::new();
        if let Some(res) = resource
            && let Some(Value::Object(attrs)) = res.get("attributes")
        {
            for (k, v) in attrs {
                if k != "service.name" {
                    resource_attributes.insert(k.clone(), v.clone());
                }
            }
        }
        Arc::new(resource_attributes)
    }

    /// Move resource attributes into the shared identity without cloning values (R9#18).
    #[must_use]
    pub fn resource_attrs_into_arc(
        resource: Option<Map<String, Value>>,
    ) -> Arc<BTreeMap<String, Value>> {
        let mut resource_attributes = BTreeMap::new();
        if let Some(mut res) = resource
            && let Some(Value::Object(attrs)) = res.remove("attributes")
        {
            for (k, v) in attrs {
                if k != "service.name" {
                    resource_attributes.insert(k, v);
                }
            }
        }
        Arc::new(resource_attributes)
    }

    /// Move scope fields into `MetricStreamIdentity` without cloning values (R9#18).
    #[must_use]
    pub fn from_shared_resource_owned(
        resource_attributes: Arc<BTreeMap<String, Value>>,
        resource_schema_url: Arc<str>,
        scope: Option<Map<String, Value>>,
        scope_schema_url: String,
    ) -> Self {
        let mut scope_name = String::new();
        let mut scope_version = String::new();
        let mut scope_attributes = BTreeMap::new();
        if let Some(mut sc) = scope {
            if let Some(Value::String(n)) = sc.remove("name") {
                scope_name = n;
            }
            if let Some(Value::String(v)) = sc.remove("version") {
                scope_version = v;
            }
            if let Some(Value::Object(attrs)) = sc.remove("attributes") {
                for (k, v) in attrs {
                    scope_attributes.insert(k, v);
                }
            }
        }
        Self {
            resource_attributes,
            resource_schema_url,
            scope_name,
            scope_version,
            scope_attributes,
            scope_schema_url,
        }
    }

    #[must_use]
    pub fn from_shared_resource(
        resource_attributes: Arc<BTreeMap<String, Value>>,
        resource_schema_url: Arc<str>,
        scope: Option<&Map<String, Value>>,
        scope_schema_url: &str,
    ) -> Self {
        let mut scope_name = String::new();
        let mut scope_version = String::new();
        let mut scope_attributes = BTreeMap::new();
        if let Some(sc) = scope {
            if let Some(n) = sc.get("name").and_then(Value::as_str) {
                n.clone_into(&mut scope_name);
            }
            if let Some(v) = sc.get("version").and_then(Value::as_str) {
                v.clone_into(&mut scope_version);
            }
            if let Some(Value::Object(attrs)) = sc.get("attributes") {
                for (k, v) in attrs {
                    scope_attributes.insert(k.clone(), v.clone());
                }
            }
        }
        Self {
            resource_attributes,
            resource_schema_url,
            scope_name,
            scope_version,
            scope_attributes,
            scope_schema_url: scope_schema_url.to_owned(),
        }
    }

    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.resource_attributes.is_empty()
            && self.resource_schema_url.is_empty()
            && self.scope_name.is_empty()
            && self.scope_version.is_empty()
            && self.scope_attributes.is_empty()
            && self.scope_schema_url.is_empty()
    }

    #[must_use]
    pub fn estimate_scope_bytes(&self) -> usize {
        48 + self.scope_name.len()
            + self.scope_version.len()
            + self.scope_schema_url.len()
            + self
                .scope_attributes
                .iter()
                .map(|(k, v)| 24 + k.len() + estimate_value_bytes(v))
                .sum::<usize>()
    }

    #[must_use]
    pub fn estimate_bytes(&self) -> usize {
        self.estimate_scope_bytes()
            + 16
            + self.resource_schema_url.len()
            + self
                .resource_attributes
                .iter()
                .map(|(k, v)| 24 + k.len() + estimate_value_bytes(v))
                .sum::<usize>()
    }
}

/// Typed OTLP metric point using shared `Arc<str>` metadata to prevent per-point amplification.
#[derive(Debug, Clone)]
pub struct OtlpMetricPoint {
    pub service: Arc<str>,
    /// Canonical hash of non-service resource & instrumentation scope metadata so distinct
    /// OTLP metric streams are never conflated into one local series.
    pub stream_fingerprint: Arc<str>,
    /// Shared resource/scope identity preserved for outbound OTLP forwarding.
    pub stream_identity: Arc<MetricStreamIdentity>,
    pub name: Arc<str>,
    pub unit: Arc<str>,
    pub start_time_unix_nano: u64,
    pub time_unix_nano: u64,
    pub attributes: BTreeMap<String, Value>,
    pub data: OtlpMetricData,
}

#[derive(Debug, Default)]
pub struct DecodedMetrics {
    pub points: Vec<OtlpMetricPoint>,
    pub rejected: u64,
    /// Deduplicated `(service, time_unix_nano)` per affected minute interval for attributable
    /// decode-time rejections so the storage layer marks those intervals `Partial` (#20, #22).
    pub rejected_meta: Vec<(Arc<str>, u64)>,
    /// True if attributable decode rejections exceeded the bounded `rejected_meta` table (#17).
    pub rejected_meta_overflow: bool,
    rejected_seen: std::collections::HashSet<(usize, u64)>,
}

/// Approximate heap cost of one deduplicated rejection entry across `rejected_seen`
/// and `rejected_meta` (charged against the per-request decoded-memory budget, R7#9).
const REJECTED_META_ENTRY_BYTES: usize = 64;

impl DecodedMetrics {
    pub(crate) fn record_reject(
        &mut self,
        service: &Arc<str>,
        ts_ns: u64,
        decoded_bytes: &mut usize,
        budget: usize,
    ) {
        self.rejected += 1;
        // Deduplicate by shared `Arc<str>` pointer address + minute bucket in O(1) without
        // re-hashing long service strings per rejected point (#8). Never grow `rejected_seen`
        // past `MAX_ITEMS_PER_REQUEST` or the request decoded-memory budget (R7#9).
        let svc_id = Arc::as_ptr(service).cast::<u8>() as usize;
        let bucket_k = ts_ns.saturating_sub(1) / 60_000_000_000;
        let key = (svc_id, bucket_k);
        if self.rejected_seen.contains(&key) {
            return;
        }
        if self.rejected_meta.len() >= MAX_ITEMS_PER_REQUEST
            || decoded_bytes.saturating_add(REJECTED_META_ENTRY_BYTES) > budget
        {
            self.rejected_meta_overflow = true;
            return;
        }
        *decoded_bytes = decoded_bytes.saturating_add(REJECTED_META_ENTRY_BYTES);
        self.rejected_seen.insert(key);
        self.rejected_meta.push((Arc::clone(service), ts_ns));
    }
}

/// Borrow `service.name` directly from a decoded resource map without allocating (R9#18).
#[must_use]
pub fn service_name_from_resource_map(resource: Option<&Map<String, Value>>) -> &str {
    resource
        .and_then(|r| r.get("attributes"))
        .and_then(Value::as_object)
        .and_then(|a| a.get("service.name"))
        .and_then(Value::as_str)
        .filter(|s| !s.trim().is_empty())
        .unwrap_or("unknown")
}

/// Extract `service.name` from a Clio `Definition`.
#[must_use]
pub fn service_name_from_def(def: &Definition) -> String {
    service_name_from_resource_map(def.resource.as_ref()).to_owned()
}

#[must_use]
pub fn estimate_value_bytes(v: &Value) -> usize {
    match v {
        Value::Null | Value::Bool(_) | Value::Number(_) => 16,
        Value::String(s) => 24 + s.len(),
        Value::Array(a) => 24 + a.iter().map(estimate_value_bytes).sum::<usize>(),
        Value::Object(m) => {
            32 + m
                .iter()
                .map(|(k, val)| 24 + k.len() + estimate_value_bytes(val))
                .sum::<usize>()
        }
    }
}

/// Pre-hashed canonical resource identity seed so multi-scope `ResourceMetrics`
/// never re-serialize or re-hash shared resource attributes per scope (#5).
#[derive(Clone, Copy)]
pub(crate) struct ResourceFingerprintSeed {
    hash: u64,
    has_any: bool,
}

fn fnv_feed(h: &mut u64, bytes: &[u8]) {
    for &b in bytes {
        *h ^= u64::from(b);
        *h = h.wrapping_mul(0x0100_0000_01b3);
    }
}

fn fnv_end_part(h: &mut u64) {
    *h ^= 0xff;
    *h = h.wrapping_mul(0x0100_0000_01b3);
}

struct FnvWriter<'a>(&'a mut u64);

impl std::io::Write for FnvWriter<'_> {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        fnv_feed(self.0, buf);
        Ok(buf.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// Stream canonical JSON bytes directly into FNV-1a without allocating temporary strings (R10#21).
fn fnv_feed_json_value(h: &mut u64, val: &Value) {
    let _ = serde_json::to_writer(FnvWriter(h), val);
}

pub(crate) fn hash_resource_fingerprint_seed(
    resource: Option<&Map<String, Value>>,
    resource_schema_url: &str,
) -> ResourceFingerprintSeed {
    let mut h: u64 = 0xcbf2_9ce4_8422_2325;
    let mut has_any = false;
    if !resource_schema_url.is_empty() {
        has_any = true;
        fnv_feed(&mut h, b"rs=");
        fnv_feed(&mut h, resource_schema_url.as_bytes());
        fnv_end_part(&mut h);
    }
    if let Some(res) = resource
        && let Some(Value::Object(attrs)) = res.get("attributes")
    {
        for (k, v) in attrs {
            if k.as_str() == "service.name" {
                continue;
            }
            has_any = true;
            fnv_feed(&mut h, b"r.");
            fnv_feed(&mut h, k.as_bytes());
            fnv_feed(&mut h, b"=");
            fnv_feed_json_value(&mut h, v);
            fnv_end_part(&mut h);
        }
    }
    ResourceFingerprintSeed { hash: h, has_any }
}

pub(crate) fn finish_metric_stream_fingerprint(
    seed: ResourceFingerprintSeed,
    scope: Option<&Map<String, Value>>,
    scope_schema_url: &str,
) -> String {
    let mut h = seed.hash;
    let mut has_any = seed.has_any;
    if !scope_schema_url.is_empty() {
        has_any = true;
        fnv_feed(&mut h, b"ss=");
        fnv_feed(&mut h, scope_schema_url.as_bytes());
        fnv_end_part(&mut h);
    }
    if let Some(sc) = scope {
        for field in ["name", "version"] {
            if let Some(v) = sc.get(field).and_then(Value::as_str)
                && !v.is_empty()
            {
                has_any = true;
                fnv_feed(&mut h, b"s.");
                fnv_feed(&mut h, field.as_bytes());
                fnv_feed(&mut h, b"=");
                fnv_feed(&mut h, v.as_bytes());
                fnv_end_part(&mut h);
            }
        }
        if let Some(Value::Object(attrs)) = sc.get("attributes") {
            for (k, v) in attrs {
                has_any = true;
                fnv_feed(&mut h, b"sa.");
                fnv_feed(&mut h, k.as_bytes());
                fnv_feed(&mut h, b"=");
                fnv_feed_json_value(&mut h, v);
                fnv_end_part(&mut h);
            }
        }
    }
    if !has_any {
        return String::new();
    }
    format!("{h:016x}")
}

pub(crate) fn estimate_log_record_bytes(rec: &LogRecord) -> usize {
    128 + rec.body.as_ref().map_or(0, estimate_value_bytes)
        + estimate_map_bytes(&rec.attributes)
        + rec.event_name.as_ref().map_or(0, String::len)
        + rec.severity_text.as_ref().map_or(0, String::len)
}

pub(crate) fn estimate_span_bytes(span: &OtlpSpan) -> usize {
    let ev_bytes: usize = span
        .events
        .iter()
        .map(|e| 64 + e.name.len() + estimate_map_bytes(&e.attributes))
        .sum();
    let link_bytes: usize = span
        .links
        .iter()
        .map(|l| {
            64 + l.trace_id.len()
                + l.span_id.len()
                + l.trace_state.as_ref().map_or(0, String::len)
                + estimate_map_bytes(&l.attributes)
        })
        .sum();
    128 + span.name.len()
        + span.trace_state.as_ref().map_or(0, String::len)
        + span.status_message.as_ref().map_or(0, String::len)
        + estimate_map_bytes(&span.attributes)
        + ev_bytes
        + link_bytes
}

#[must_use]
pub fn estimate_map_bytes(m: &Map<String, Value>) -> usize {
    32 + m
        .iter()
        .map(|(k, v)| 24 + k.len() + estimate_value_bytes(v))
        .sum::<usize>()
}

/// Estimate the complete retained heap footprint of a queued [`OtlpMetricPoint`],
/// including attributes, histogram buckets, and referenced metadata.
#[must_use]
pub fn estimate_metric_point_bytes(pt: &OtlpMetricPoint) -> usize {
    let attr_bytes: usize = pt
        .attributes
        .iter()
        .map(|(k, v)| 24 + k.len() + estimate_value_bytes(v))
        .sum();
    let data_bytes = match &pt.data {
        OtlpMetricData::Gauge(_) | OtlpMetricData::Sum { .. } => 32,
        OtlpMetricData::ExpHistogram { histogram, .. } => {
            96 + (histogram.positive.bucket_counts.len() + histogram.negative.bucket_counts.len())
                .saturating_mul(8)
        }
    };
    128 + pt.service.len()
        + pt.stream_fingerprint.len()
        + pt.name.len()
        + pt.unit.len()
        + pt.stream_identity.estimate_bytes()
        + attr_bytes
        + data_bytes
}

fn json_u64(v: &Value) -> Option<u64> {
    if let Some(u) = v.as_u64() {
        return Some(u);
    }
    if let Some(s) = v.as_str() {
        return s.parse::<u64>().ok();
    }
    None
}

fn json_i64(v: &Value) -> Option<i64> {
    if let Some(i) = v.as_i64() {
        return Some(i);
    }
    if let Some(s) = v.as_str() {
        return s.parse::<i64>().ok();
    }
    None
}

fn json_f64(v: &Value) -> Option<f64> {
    if let Some(f) = v.as_f64() {
        return f.is_finite().then_some(f);
    }
    if let Some(s) = v.as_str() {
        return s.parse::<f64>().ok().filter(|f| f.is_finite());
    }
    None
}

fn json_field<'a>(obj: &'a Map<String, Value>, camel: &str, snake: &str) -> Option<&'a Value> {
    obj.get(camel).or_else(|| obj.get(snake))
}

fn json_str(obj: &Map<String, Value>, camel: &str, snake: &str) -> String {
    json_field(obj, camel, snake)
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_owned()
}

/// Decode an OTLP/JSON `ExportTraceServiceRequest` document with per-request budgets.
pub fn decode_traces_json(
    line: &str,
    received_unix_nano: u64,
) -> Result<DecodedSpans, DecodeError> {
    decode_traces_json_with_budget(line, received_unix_nano, MAX_DECODED_BYTES)
}

/// Decode an OTLP/JSON `ExportTraceServiceRequest` document within a caller-supplied budget.
pub fn decode_traces_json_with_budget(
    line: &str,
    received_unix_nano: u64,
    max_decoded_bytes: usize,
) -> Result<DecodedSpans, DecodeError> {
    if line.len() > MAX_LINE_BYTES {
        return Err(DecodeError::TooLarge);
    }
    let budget = max_decoded_bytes.min(MAX_DECODED_BYTES);
    let doc = parse_json_bounded(line, budget, MAX_JSON_DEPTH)?;
    let Value::Object(doc) = doc else {
        return Err(DecodeError::Malformed);
    };
    let resource_spans = match json_field(&doc, "resourceSpans", "resource_spans") {
        None | Some(Value::Null) => return Ok(DecodedSpans::default()),
        Some(Value::Array(arr)) => arr,
        Some(_) => return Err(DecodeError::Malformed),
    };
    let mut out = DecodedSpans::default();
    let mut def_bytes = 0_usize;
    let mut decoded_bytes = 0_usize;
    for rs in resource_spans {
        let Value::Object(rs) = rs else {
            out.rejected += 1;
            continue;
        };
        let resource = rs.get("resource").and_then(|r| decode_resource(r).ok());
        let resource_schema_url = json_str(rs, "schemaUrl", "schema_url");
        let res_cost = resource.as_ref().map_or(0, estimate_map_bytes) + resource_schema_url.len();
        let scope_spans = match json_field(rs, "scopeSpans", "scope_spans") {
            None | Some(Value::Null) => continue,
            Some(Value::Array(arr)) => arr,
            Some(_) => return Err(DecodeError::Malformed),
        };
        for ss in scope_spans {
            let Value::Object(ss) = ss else {
                out.rejected += 1;
                continue;
            };
            let spans = match ss.get("spans") {
                None | Some(Value::Null) => continue,
                Some(Value::Array(arr)) => arr,
                Some(_) => return Err(DecodeError::Malformed),
            };
            if spans.is_empty() {
                continue;
            }
            let scope = ss.get("scope").and_then(|s| decode_scope(s).ok());
            let scope_schema_url = json_str(ss, "schemaUrl", "schema_url");
            let scope_cost = scope.as_ref().map_or(0, estimate_map_bytes) + scope_schema_url.len();
            let def_cost = res_cost.saturating_add(scope_cost).saturating_add(128);
            if def_bytes.saturating_add(def_cost) > MAX_DEFINITION_BYTES
                || decoded_bytes.saturating_add(def_cost) > budget
            {
                out.rejected += spans.len() as u64;
                continue;
            }
            def_bytes = def_bytes.saturating_add(def_cost);
            decoded_bytes = decoded_bytes.saturating_add(def_cost);
            let def = Arc::new(Definition {
                resource: resource.clone(),
                resource_schema_url: resource_schema_url.clone(),
                scope,
                scope_schema_url,
            });
            for raw in spans {
                if out.spans.len() >= MAX_ITEMS_PER_REQUEST || decoded_bytes >= budget {
                    out.rejected += 1;
                    continue;
                }
                let Value::Object(sp) = raw else {
                    out.rejected += 1;
                    continue;
                };
                let span = decode_json_span(sp, received_unix_nano);
                let cost = estimate_span_bytes(&span);
                if decoded_bytes.saturating_add(cost) > budget {
                    out.rejected += 1;
                    continue;
                }
                decoded_bytes = decoded_bytes.saturating_add(cost);
                out.spans.push((Arc::clone(&def), span));
            }
        }
    }
    Ok(out)
}

fn decode_json_span(sp: &Map<String, Value>, received_unix_nano: u64) -> OtlpSpan {
    let trace_id = json_str(sp, "traceId", "trace_id").to_ascii_lowercase();
    let span_id = json_str(sp, "spanId", "span_id").to_ascii_lowercase();
    let parent_span_id = {
        let s = json_str(sp, "parentSpanId", "parent_span_id").to_ascii_lowercase();
        (!s.is_empty()).then_some(s)
    };
    let trace_state = {
        let s = json_str(sp, "traceState", "trace_state");
        (!s.is_empty()).then_some(s)
    };
    let name = json_str(sp, "name", "name");
    let kind = sp
        .get("kind")
        .map_or(SpanKind::Unspecified, SpanKind::from_json);
    let start_time_unix_nano = json_field(sp, "startTimeUnixNano", "start_time_unix_nano")
        .and_then(json_u64)
        .unwrap_or(0);
    let end_time_unix_nano = json_field(sp, "endTimeUnixNano", "end_time_unix_nano")
        .and_then(json_u64)
        .unwrap_or(0);
    let (status_code, status_message) = if let Some(Value::Object(st)) = sp.get("status") {
        let code = st
            .get("code")
            .map_or(SpanStatusCode::Unset, SpanStatusCode::from_json);
        let msg = st
            .get("message")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .map(ToOwned::to_owned);
        (code, msg)
    } else {
        (SpanStatusCode::Unset, None)
    };
    let attributes = sp
        .get("attributes")
        .map(|a| decode_kvs(a, 0))
        .transpose()
        .ok()
        .flatten()
        .unwrap_or_default();
    let dropped_attributes_count =
        json_field(sp, "droppedAttributesCount", "dropped_attributes_count")
            .and_then(json_u64)
            .unwrap_or(0) as u32;
    let events = sp
        .get("events")
        .and_then(Value::as_array)
        .map(|arr| {
            arr.iter()
                .filter_map(Value::as_object)
                .map(|ev| SpanEvent {
                    time_unix_nano: json_field(ev, "timeUnixNano", "time_unix_nano")
                        .and_then(json_u64)
                        .unwrap_or(0),
                    name: json_str(ev, "name", "name"),
                    attributes: ev
                        .get("attributes")
                        .and_then(|a| decode_kvs(a, 0).ok())
                        .unwrap_or_default(),
                    dropped_attributes_count: json_field(
                        ev,
                        "droppedAttributesCount",
                        "dropped_attributes_count",
                    )
                    .and_then(json_u64)
                    .unwrap_or(0) as u32,
                })
                .collect()
        })
        .unwrap_or_default();
    let dropped_events_count = json_field(sp, "droppedEventsCount", "dropped_events_count")
        .and_then(json_u64)
        .unwrap_or(0) as u32;
    let links = sp
        .get("links")
        .and_then(Value::as_array)
        .map(|arr| {
            arr.iter()
                .filter_map(Value::as_object)
                .map(|lk| {
                    let ts = json_str(lk, "traceState", "trace_state");
                    SpanLink {
                        trace_id: json_str(lk, "traceId", "trace_id").to_ascii_lowercase(),
                        span_id: json_str(lk, "spanId", "span_id").to_ascii_lowercase(),
                        trace_state: (!ts.is_empty()).then_some(ts),
                        attributes: lk
                            .get("attributes")
                            .and_then(|a| decode_kvs(a, 0).ok())
                            .unwrap_or_default(),
                        dropped_attributes_count: json_field(
                            lk,
                            "droppedAttributesCount",
                            "dropped_attributes_count",
                        )
                        .and_then(json_u64)
                        .unwrap_or(0) as u32,
                        flags: lk.get("flags").and_then(json_u64).unwrap_or(0) as u32,
                    }
                })
                .collect()
        })
        .unwrap_or_default();
    let dropped_links_count = json_field(sp, "droppedLinksCount", "dropped_links_count")
        .and_then(json_u64)
        .unwrap_or(0) as u32;
    let flags = sp.get("flags").and_then(json_u64).unwrap_or(0) as u32;
    OtlpSpan {
        trace_id,
        span_id,
        parent_span_id,
        trace_state,
        name,
        kind,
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
    }
}

/// Decode an OTLP/JSON `ExportMetricsServiceRequest` document with per-request budgets.
pub fn decode_metrics_json(
    line: &str,
    received_unix_nano: u64,
) -> Result<DecodedMetrics, DecodeError> {
    decode_metrics_json_with_budget(line, received_unix_nano, MAX_DECODED_BYTES)
}

/// Decode an OTLP/JSON `ExportMetricsServiceRequest` document within a caller-supplied budget.
#[allow(clippy::too_many_lines)]
pub fn decode_metrics_json_with_budget(
    line: &str,
    received_unix_nano: u64,
    max_decoded_bytes: usize,
) -> Result<DecodedMetrics, DecodeError> {
    if line.len() > MAX_LINE_BYTES {
        return Err(DecodeError::TooLarge);
    }
    let budget = max_decoded_bytes.min(MAX_DECODED_BYTES);
    let doc = parse_json_bounded(line, budget, MAX_JSON_DEPTH)?;
    let Value::Object(doc) = doc else {
        return Err(DecodeError::Malformed);
    };
    let resource_metrics = match json_field(&doc, "resourceMetrics", "resource_metrics") {
        None | Some(Value::Null) => return Ok(DecodedMetrics::default()),
        Some(Value::Array(arr)) => arr,
        Some(_) => return Err(DecodeError::Malformed),
    };
    let mut out = DecodedMetrics::default();
    let mut decoded_bytes = 0_usize;
    for rm in resource_metrics {
        let Value::Object(rm) = rm else {
            out.rejected += 1;
            continue;
        };
        let resource = rm.get("resource").and_then(|r| decode_resource(r).ok());
        let resource_schema_url_str = json_str(rm, "schemaUrl", "schema_url");
        let def = Definition {
            resource: resource.clone(),
            resource_schema_url: resource_schema_url_str.clone(),
            scope: None,
            scope_schema_url: String::new(),
        };
        let service: Arc<str> = Arc::from(service_name_from_def(&def));
        let res_cost =
            resource.as_ref().map_or(0, estimate_map_bytes) + resource_schema_url_str.len() + 32;
        let scope_metrics = match json_field(rm, "scopeMetrics", "scope_metrics") {
            None | Some(Value::Null) => continue,
            Some(Value::Array(arr)) => arr,
            Some(_) => return Err(DecodeError::Malformed),
        };
        if decoded_bytes.saturating_add(res_cost) > budget {
            let mut saw_any = false;
            for sm in scope_metrics {
                saw_any = true;
                if let Value::Object(sm_obj) = sm {
                    reject_json_scope_dps(
                        &service,
                        sm_obj,
                        received_unix_nano,
                        &mut decoded_bytes,
                        budget,
                        &mut out,
                    );
                } else {
                    out.record_reject(&service, received_unix_nano, &mut decoded_bytes, budget);
                }
            }
            if !saw_any {
                out.record_reject(&service, received_unix_nano, &mut decoded_bytes, budget);
            }
            continue;
        }
        decoded_bytes = decoded_bytes.saturating_add(res_cost);

        let shared_res_attrs = MetricStreamIdentity::resource_attrs_from_map(resource.as_ref());
        let shared_res_schema: Arc<str> = Arc::from(resource_schema_url_str);
        let res_fp_seed = hash_resource_fingerprint_seed(resource.as_ref(), &shared_res_schema);
        for sm in scope_metrics {
            let Value::Object(sm) = sm else {
                out.record_reject(&service, received_unix_nano, &mut decoded_bytes, budget);
                continue;
            };
            let scope = sm.get("scope").and_then(|s| decode_scope(s).ok());
            let scope_schema_url = json_str(sm, "schemaUrl", "schema_url");
            let scope_cost =
                scope.as_ref().map_or(0, estimate_map_bytes) + scope_schema_url.len() + 64;
            if decoded_bytes.saturating_add(scope_cost) > budget {
                reject_json_scope_dps(
                    &service,
                    sm,
                    received_unix_nano,
                    &mut decoded_bytes,
                    budget,
                    &mut out,
                );
                continue;
            }
            decoded_bytes = decoded_bytes.saturating_add(scope_cost);

            let stream_fp: Arc<str> = Arc::from(finish_metric_stream_fingerprint(
                res_fp_seed,
                scope.as_ref(),
                &scope_schema_url,
            ));
            let stream_id = Arc::new(MetricStreamIdentity::from_shared_resource(
                Arc::clone(&shared_res_attrs),
                Arc::clone(&shared_res_schema),
                scope.as_ref(),
                &scope_schema_url,
            ));
            let metrics = match sm.get("metrics") {
                None | Some(Value::Null) => continue,
                Some(Value::Array(arr)) => arr,
                Some(_) => return Err(DecodeError::Malformed),
            };
            for raw in metrics {
                let Value::Object(m) = raw else {
                    out.record_reject(&service, received_unix_nano, &mut decoded_bytes, budget);
                    continue;
                };
                let name_str = json_str(m, "name", "name");
                if name_str.is_empty() {
                    reject_json_metric_dps(
                        &service,
                        m,
                        received_unix_nano,
                        &mut decoded_bytes,
                        budget,
                        &mut out,
                    );
                    continue;
                }
                let unit_str = json_str(m, "unit", "unit");
                let meta_cost = 48 + name_str.len() + unit_str.len();
                if decoded_bytes.saturating_add(meta_cost) > budget {
                    reject_json_metric_dps(
                        &service,
                        m,
                        received_unix_nano,
                        &mut decoded_bytes,
                        budget,
                        &mut out,
                    );
                    continue;
                }
                decoded_bytes = decoded_bytes.saturating_add(meta_cost);
                let name: Arc<str> = Arc::from(name_str);
                let unit: Arc<str> = Arc::from(unit_str);
                match m.get("gauge") {
                    Some(Value::Object(gauge)) => {
                        decode_json_number_points(
                            &service,
                            &stream_fp,
                            &stream_id,
                            &name,
                            &unit,
                            None,
                            false,
                            gauge,
                            received_unix_nano,
                            budget,
                            &mut decoded_bytes,
                            &mut out,
                        )?;
                        continue;
                    }
                    Some(Value::Null) | None => {}
                    Some(_) => return Err(DecodeError::Malformed),
                }
                match m.get("sum") {
                    Some(Value::Object(sum)) => {
                        let temp =
                            json_field(sum, "aggregationTemporality", "aggregation_temporality")
                                .map_or(
                                    AggregationTemporality::Unspecified,
                                    AggregationTemporality::from_json,
                                );
                        let mono = json_field(sum, "isMonotonic", "is_monotonic")
                            .and_then(Value::as_bool)
                            .unwrap_or(false);
                        decode_json_number_points(
                            &service,
                            &stream_fp,
                            &stream_id,
                            &name,
                            &unit,
                            Some(temp),
                            mono,
                            sum,
                            received_unix_nano,
                            budget,
                            &mut decoded_bytes,
                            &mut out,
                        )?;
                        continue;
                    }
                    Some(Value::Null) | None => {}
                    Some(_) => return Err(DecodeError::Malformed),
                }
                match json_field(m, "exponentialHistogram", "exponential_histogram") {
                    Some(Value::Object(eh)) => {
                        decode_json_exp_hist_points(
                            &service,
                            &stream_fp,
                            &stream_id,
                            &name,
                            &unit,
                            eh,
                            received_unix_nano,
                            budget,
                            &mut decoded_bytes,
                            &mut out,
                        )?;
                        continue;
                    }
                    Some(Value::Null) | None => {}
                    Some(_) => return Err(DecodeError::Malformed),
                }
                match m.get("histogram") {
                    Some(Value::Object(h)) => {
                        reject_json_unsupported_data_points(
                            &service,
                            h,
                            received_unix_nano,
                            &mut decoded_bytes,
                            budget,
                            &mut out,
                        )?;
                        continue;
                    }
                    Some(Value::Null) | None => {}
                    Some(_) => return Err(DecodeError::Malformed),
                }
                match m.get("summary") {
                    Some(Value::Object(summary)) => {
                        reject_json_unsupported_data_points(
                            &service,
                            summary,
                            received_unix_nano,
                            &mut decoded_bytes,
                            budget,
                            &mut out,
                        )?;
                    }
                    Some(Value::Null) | None => {}
                    Some(_) => return Err(DecodeError::Malformed),
                }
            }
        }
    }
    Ok(out)
}

fn json_dp_time_ns(dp: &Value, fallback_ns: u64) -> u64 {
    dp.as_object()
        .and_then(|o| json_field(o, "timeUnixNano", "time_unix_nano"))
        .and_then(json_u64)
        .filter(|&t| t > 0)
        .unwrap_or(fallback_ns)
}

fn reject_json_container_dps(
    service: &Arc<str>,
    container: &Map<String, Value>,
    fallback_ns: u64,
    decoded_bytes: &mut usize,
    budget: usize,
    out: &mut DecodedMetrics,
) -> bool {
    match json_field(container, "dataPoints", "data_points") {
        Some(Value::Array(arr)) if !arr.is_empty() => {
            for dp in arr {
                out.record_reject(
                    service,
                    json_dp_time_ns(dp, fallback_ns),
                    decoded_bytes,
                    budget,
                );
            }
            true
        }
        _ => false,
    }
}

fn reject_json_metric_dps(
    service: &Arc<str>,
    metric: &Map<String, Value>,
    fallback_ns: u64,
    decoded_bytes: &mut usize,
    budget: usize,
    out: &mut DecodedMetrics,
) {
    let mut saw_dp = false;
    for container in [
        metric.get("gauge"),
        metric.get("sum"),
        json_field(metric, "exponentialHistogram", "exponential_histogram"),
        metric.get("histogram"),
        metric.get("summary"),
    ]
    .into_iter()
    .flatten()
    {
        if let Value::Object(obj) = container
            && reject_json_container_dps(service, obj, fallback_ns, decoded_bytes, budget, out)
        {
            saw_dp = true;
        }
    }
    if !saw_dp {
        out.record_reject(service, fallback_ns, decoded_bytes, budget);
    }
}

fn reject_json_scope_dps(
    service: &Arc<str>,
    sm: &Map<String, Value>,
    fallback_ns: u64,
    decoded_bytes: &mut usize,
    budget: usize,
    out: &mut DecodedMetrics,
) {
    let mut saw_any = false;
    if let Some(Value::Array(metrics)) = sm.get("metrics") {
        for raw in metrics {
            saw_any = true;
            if let Value::Object(m) = raw {
                reject_json_metric_dps(service, m, fallback_ns, decoded_bytes, budget, out);
            } else {
                out.record_reject(service, fallback_ns, decoded_bytes, budget);
            }
        }
    }
    if !saw_any {
        out.record_reject(service, fallback_ns, decoded_bytes, budget);
    }
}

fn reject_json_unsupported_data_points(
    service: &Arc<str>,
    container: &Map<String, Value>,
    received_unix_nano: u64,
    decoded_bytes: &mut usize,
    budget: usize,
    out: &mut DecodedMetrics,
) -> Result<(), DecodeError> {
    match json_field(container, "dataPoints", "data_points") {
        None | Some(Value::Null) => {
            out.record_reject(service, received_unix_nano, decoded_bytes, budget);
            Ok(())
        }
        Some(Value::Array(arr)) => {
            if arr.is_empty() {
                out.record_reject(service, received_unix_nano, decoded_bytes, budget);
            } else {
                for dp in arr {
                    let ts = json_dp_time_ns(dp, received_unix_nano);
                    out.record_reject(service, ts, decoded_bytes, budget);
                }
            }
            Ok(())
        }
        Some(_) => Err(DecodeError::Malformed),
    }
}

#[allow(clippy::too_many_arguments)]
fn decode_json_number_points(
    service: &Arc<str>,
    stream_fingerprint: &Arc<str>,
    stream_identity: &Arc<MetricStreamIdentity>,
    name: &Arc<str>,
    unit: &Arc<str>,
    sum_temporality: Option<AggregationTemporality>,
    is_monotonic: bool,
    container: &Map<String, Value>,
    received_unix_nano: u64,
    budget: usize,
    decoded_bytes: &mut usize,
    out: &mut DecodedMetrics,
) -> Result<(), DecodeError> {
    let dps = match json_field(container, "dataPoints", "data_points") {
        None | Some(Value::Null) => return Ok(()),
        Some(Value::Array(dps)) => dps,
        Some(_) => return Err(DecodeError::Malformed),
    };
    for dp in dps {
        let ts_ns = dp
            .as_object()
            .and_then(|o| json_field(o, "timeUnixNano", "time_unix_nano"))
            .and_then(json_u64)
            .filter(|&t| t > 0)
            .unwrap_or(received_unix_nano);
        if out.points.len() >= MAX_ITEMS_PER_REQUEST || *decoded_bytes >= budget {
            out.record_reject(service, ts_ns, decoded_bytes, budget);
            continue;
        }
        let Value::Object(dp) = dp else {
            out.record_reject(service, ts_ns, decoded_bytes, budget);
            continue;
        };
        if dp.get("flags").and_then(json_u64).unwrap_or(0) & 1 != 0 {
            out.record_reject(service, ts_ns, decoded_bytes, budget);
            continue;
        }
        let num = if let Some(i) = json_field(dp, "asInt", "as_int").and_then(json_i64) {
            Number::int(i)
        } else if let Some(f) = json_field(dp, "asDouble", "as_double").and_then(json_f64) {
            Number::double(f)
        } else {
            out.record_reject(service, ts_ns, decoded_bytes, budget);
            continue;
        };
        let attrs_map = dp
            .get("attributes")
            .and_then(|a| decode_kvs(a, 0).ok())
            .unwrap_or_default();
        let cost = 96 + estimate_map_bytes(&attrs_map);
        if decoded_bytes.saturating_add(cost) > budget {
            out.record_reject(service, ts_ns, decoded_bytes, budget);
            continue;
        }
        *decoded_bytes = decoded_bytes.saturating_add(cost);
        let data = match sum_temporality {
            None => OtlpMetricData::Gauge(num),
            Some(temporality) => OtlpMetricData::Sum {
                value: num,
                temporality,
                is_monotonic,
            },
        };
        out.points.push(OtlpMetricPoint {
            service: Arc::clone(service),
            stream_fingerprint: Arc::clone(stream_fingerprint),
            stream_identity: Arc::clone(stream_identity),
            name: Arc::clone(name),
            unit: Arc::clone(unit),
            start_time_unix_nano: json_field(dp, "startTimeUnixNano", "start_time_unix_nano")
                .and_then(json_u64)
                .unwrap_or(0),
            time_unix_nano: ts_ns,
            attributes: attrs_map.into_iter().collect(),
            data,
        });
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn decode_json_exp_hist_points(
    service: &Arc<str>,
    stream_fingerprint: &Arc<str>,
    stream_identity: &Arc<MetricStreamIdentity>,
    name: &Arc<str>,
    unit: &Arc<str>,
    container: &Map<String, Value>,
    received_unix_nano: u64,
    budget: usize,
    decoded_bytes: &mut usize,
    out: &mut DecodedMetrics,
) -> Result<(), DecodeError> {
    let temporality = json_field(
        container,
        "aggregationTemporality",
        "aggregation_temporality",
    )
    .map_or(
        AggregationTemporality::Unspecified,
        AggregationTemporality::from_json,
    );
    let dps = match json_field(container, "dataPoints", "data_points") {
        None | Some(Value::Null) => return Ok(()),
        Some(Value::Array(dps)) => dps,
        Some(_) => return Err(DecodeError::Malformed),
    };
    for dp in dps {
        let ts_ns = dp
            .as_object()
            .and_then(|o| json_field(o, "timeUnixNano", "time_unix_nano"))
            .and_then(json_u64)
            .filter(|&t| t > 0)
            .unwrap_or(received_unix_nano);
        if out.points.len() >= MAX_ITEMS_PER_REQUEST || *decoded_bytes >= budget {
            out.record_reject(service, ts_ns, decoded_bytes, budget);
            continue;
        }
        let Value::Object(dp) = dp else {
            out.record_reject(service, ts_ns, decoded_bytes, budget);
            continue;
        };
        if dp.get("flags").and_then(json_u64).unwrap_or(0) & 1 != 0 {
            out.record_reject(service, ts_ns, decoded_bytes, budget);
            continue;
        }
        let count = dp.get("count").and_then(json_u64).unwrap_or(0);
        let sum = dp.get("sum").and_then(json_f64);
        let Ok(scale) = dp.get("scale").map_or(Ok(0_i32), |v| {
            json_i64(v).and_then(|n| i32::try_from(n).ok()).ok_or(())
        }) else {
            out.record_reject(service, ts_ns, decoded_bytes, budget);
            continue;
        };
        let zero_count = json_field(dp, "zeroCount", "zero_count")
            .and_then(json_u64)
            .unwrap_or(0);
        let zero_threshold = json_field(dp, "zeroThreshold", "zero_threshold")
            .and_then(json_f64)
            .unwrap_or(0.0);
        let Ok(positive) = decode_json_buckets(dp.get("positive")) else {
            out.record_reject(service, ts_ns, decoded_bytes, budget);
            continue;
        };
        let Ok(negative) = decode_json_buckets(dp.get("negative")) else {
            out.record_reject(service, ts_ns, decoded_bytes, budget);
            continue;
        };
        let min = dp.get("min").and_then(json_f64);
        let max = dp.get("max").and_then(json_f64);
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
        let attrs_map = dp
            .get("attributes")
            .and_then(|a| decode_kvs(a, 0).ok())
            .unwrap_or_default();
        let cost = 128
            + estimate_map_bytes(&attrs_map)
            + (hist.positive.bucket_counts.len() + hist.negative.bucket_counts.len()) * 8;
        if decoded_bytes.saturating_add(cost) > budget {
            out.record_reject(service, ts_ns, decoded_bytes, budget);
            continue;
        }
        *decoded_bytes = decoded_bytes.saturating_add(cost);
        out.points.push(OtlpMetricPoint {
            service: Arc::clone(service),
            stream_fingerprint: Arc::clone(stream_fingerprint),
            stream_identity: Arc::clone(stream_identity),
            name: Arc::clone(name),
            unit: Arc::clone(unit),
            start_time_unix_nano: json_field(dp, "startTimeUnixNano", "start_time_unix_nano")
                .and_then(json_u64)
                .unwrap_or(0),
            time_unix_nano: ts_ns,
            attributes: attrs_map.into_iter().collect(),
            data: OtlpMetricData::ExpHistogram {
                histogram: hist,
                temporality,
            },
        });
    }
    Ok(())
}

/// Fallibly parse JSON `ExpHistogram` buckets; rejects out-of-range offsets or
/// malformed bucket counts instead of dropping entries and shifting bucket indices (#23).
fn decode_json_buckets(v: Option<&Value>) -> Result<Buckets, ()> {
    let obj = match v {
        None | Some(Value::Null) => return Ok(Buckets::default()),
        Some(Value::Object(obj)) => obj,
        Some(_) => return Err(()),
    };
    let offset = match obj.get("offset") {
        None | Some(Value::Null) => 0_i32,
        Some(raw) => json_i64(raw)
            .and_then(|n| i32::try_from(n).ok())
            .ok_or(())?,
    };
    let bucket_counts = match json_field(obj, "bucketCounts", "bucket_counts") {
        None | Some(Value::Null) => Vec::new(),
        Some(Value::Array(arr)) => {
            let mut out = Vec::with_capacity(arr.len());
            for item in arr {
                out.push(json_u64(item).ok_or(())?);
            }
            out
        }
        Some(_) => return Err(()),
    };
    Ok(Buckets {
        offset,
        bucket_counts,
    })
}
