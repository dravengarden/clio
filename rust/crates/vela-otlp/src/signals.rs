//! Decoded OTLP metrics and trace spans plus JSON decoding, per-request memory
//! budgets, and projection to Vela storage records.

use crate::bounded_json::{MAX_JSON_DEPTH, parse_json_bounded};
use crate::{
    Attributes, DecodeError, MAX_DEFINITION_BYTES, MAX_LINE_BYTES, decode_kvs, decode_resource,
    decode_scope,
};
use serde_json::{Map, Value};
use std::collections::BTreeMap;
use std::sync::Arc;
pub use vela_core::diagnostics::Projection as SpanProjection;
use vela_core::{Buckets, Definition, ExpHistogram, LogRecord, Number};
use vela_core::{ExplicitHistogram, MAX_EXPLICIT_HISTOGRAM_BOUNDS};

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

    pub(crate) fn from_json_strict(v: &Value) -> Result<Self, ()> {
        if v.is_null() {
            return Ok(Self::Unset);
        }
        if let Some(n) = v.as_i64() {
            return i32::try_from(n).map(Self::from_proto).map_err(|_| ());
        }
        match v.as_str() {
            Some("STATUS_CODE_UNSET" | "UNSET" | "unset") => Ok(Self::Unset),
            Some("STATUS_CODE_OK" | "OK" | "ok") => Ok(Self::Ok),
            Some("STATUS_CODE_ERROR" | "ERROR" | "error") => Ok(Self::Error),
            _ => Err(()),
        }
    }

    #[must_use]
    pub fn from_json(v: &Value) -> Self {
        Self::from_json_strict(v).unwrap_or(Self::Unset)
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

    pub(crate) fn from_json_strict(v: &Value) -> Result<Self, ()> {
        if v.is_null() {
            return Ok(Self::Unspecified);
        }
        if let Some(n) = v.as_i64() {
            return i32::try_from(n).map(Self::from_proto).map_err(|_| ());
        }
        match v.as_str() {
            Some("SPAN_KIND_UNSPECIFIED" | "UNSPECIFIED") => Ok(Self::Unspecified),
            Some("SPAN_KIND_INTERNAL" | "INTERNAL") => Ok(Self::Internal),
            Some("SPAN_KIND_SERVER" | "SERVER") => Ok(Self::Server),
            Some("SPAN_KIND_CLIENT" | "CLIENT") => Ok(Self::Client),
            Some("SPAN_KIND_PRODUCER" | "PRODUCER") => Ok(Self::Producer),
            Some("SPAN_KIND_CONSUMER" | "CONSUMER") => Ok(Self::Consumer),
            _ => Err(()),
        }
    }

    #[must_use]
    pub fn from_json(v: &Value) -> Self {
        Self::from_json_strict(v).unwrap_or(Self::Unspecified)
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

    /// Project this span into a Vela `LogRecord` (`event_name = "otel.span"`).
    #[must_use]
    pub fn to_log_record(&self, projection: impl Into<SpanProjection>) -> LogRecord {
        self.project(projection.into(), None, 16384)
    }
    #[must_use]
    pub fn parent_provenance(&self) -> &'static str {
        if self.parent_span_id.as_deref().is_none_or(str::is_empty) {
            return "root";
        }
        match self.flags & 0x300 {
            0x300 => "remote",
            0x100 => "local",
            _ => "unknown",
        }
    }
    #[must_use]
    pub fn is_failure(&self) -> bool {
        vela_core::diagnostics::Signal::Span(self.status_code.as_str()).failure(&self.attributes)
    }
    #[must_use]
    pub fn project(
        &self,
        tier: SpanProjection,
        context: Option<(&Definition, vela_core::diagnostics::Sha256Digest)>,
        limit: usize,
    ) -> LogRecord {
        self.clone().into_projection(tier, context, limit)
    }
    /// [`Self::project`] without a copy of what the record keeps.
    #[must_use]
    pub fn into_projection(
        self,
        tier: SpanProjection,
        context: Option<(&Definition, vela_core::diagnostics::Sha256Digest)>,
        limit: usize,
    ) -> LogRecord {
        let mut canonical = Map::new();
        canonical.insert("parent_provenance".into(), self.parent_provenance().into());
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
        if let Some(parent) = self.parent_span_id
            && !parent.is_empty()
        {
            canonical.insert("parent_id".into(), Value::from(parent));
        }
        if let Some(msg) = self.status_message
            && !msg.is_empty()
        {
            canonical.insert("status_message".into(), Value::from(msg));
        }
        if tier != SpanProjection::Summary {
            if tier == SpanProjection::Full
                && let Some(ts) = self.trace_state
                && !ts.is_empty()
            {
                canonical.insert("trace_state".into(), Value::from(ts));
            }
            if !self.events.is_empty() {
                let evs: Vec<Value> = self
                    .events
                    .into_iter()
                    .map(|e| {
                        let mut event = Map::new();
                        event.insert("time_unix_nano".into(), e.time_unix_nano.to_string().into());
                        event.insert("name".into(), e.name.into());
                        event.insert("attributes".into(), e.attributes.into());
                        event.insert(
                            "dropped_attributes_count".into(),
                            e.dropped_attributes_count.into(),
                        );
                        Value::Object(event)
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
            if tier == SpanProjection::Full && !self.links.is_empty() {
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
        let mut attrs = self.attributes;
        // Keep canonical span fields under reserved `otel.span` so application attributes
        // (such as an app-supplied `span.parent_id`) can never collide with or spoof them.
        attrs.insert("otel.span".into(), Value::Object(canonical));
        let sev = match self.status_code {
            SpanStatusCode::Error => 17,
            SpanStatusCode::Unset | SpanStatusCode::Ok => 9,
        };
        let mut record = LogRecord {
            redaction: None,
            time_unix_nano: (self.start_time_unix_nano > 0).then_some(self.start_time_unix_nano),
            observed_time_unix_nano: (self.end_time_unix_nano > 0)
                .then_some(self.end_time_unix_nano),
            received_unix_nano: self.received_unix_nano,
            res: None,
            vela_service_id: None,
            severity_number: Some(sev),
            severity_text: Some(
                if self.status_code == SpanStatusCode::Error {
                    "ERROR"
                } else {
                    "INFO"
                }
                .into(),
            ),
            body: Some(Value::from(self.name)),
            attributes: attrs,
            dropped_attributes_count: self.dropped_attributes_count,
            flags: self.flags,
            trace_id: (!self.trace_id.is_empty()).then_some(self.trace_id),
            span_id: (!self.span_id.is_empty()).then_some(self.span_id),
            event_name: Some("otel.span".into()),
        };
        vela_core::diagnostics::project(
            &mut record,
            vela_core::diagnostics::Signal::Span(self.status_code.as_str()),
            tier,
            context,
            limit,
        );
        record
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
            return i32::try_from(n).map_or(Self::Unspecified, Self::from_proto);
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
    Histogram {
        histogram: ExplicitHistogram,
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
    /// Synthetic resource with only service.name and a name/version scope.
    /// Compute the same fingerprint as a decoded OTLP stream.
    #[must_use]
    pub fn scoped_service(name: &str, version: &str) -> (Self, Arc<str>) {
        let scope = Map::from_iter([
            ("name".into(), Value::from(name)),
            ("version".into(), Value::from(version)),
        ]);
        let fingerprint = finish_metric_stream_fingerprint(
            hash_resource_fingerprint_seed(None, ""),
            Some(&scope),
            "",
        );
        (
            Self {
                scope_name: name.into(),
                scope_version: version.into(),
                ..Self::default()
            },
            fingerprint.into(),
        )
    }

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
    /// True iff the incoming OTLP datapoint supplied an explicit positive `time_unix_nano`
    /// rather than falling back to server receive wall-clock time (R16#6).
    pub has_explicit_time: bool,
    pub received_unix_nano: u64,
    pub flags: u32,
    pub attributes: Attributes,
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
    pub rejected_counts: Vec<u64>,
    rejected_seen: std::collections::HashMap<(usize, u64), usize>,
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
        if let Some(&i) = self.rejected_seen.get(&key) {
            self.rejected_counts[i] += 1;
            return;
        }
        if self.rejected_meta.len() >= MAX_ITEMS_PER_REQUEST
            || decoded_bytes.saturating_add(REJECTED_META_ENTRY_BYTES) > budget
        {
            self.rejected_meta_overflow = true;
            return;
        }
        *decoded_bytes = decoded_bytes.saturating_add(REJECTED_META_ENTRY_BYTES);
        self.rejected_seen.insert(key, self.rejected_meta.len());
        self.rejected_counts.push(1);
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

/// Extract `service.name` from a Vela `Definition`.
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
        OtlpMetricData::Histogram { histogram, .. } => {
            96 + (histogram.bounds.len() + histogram.bucket_counts.len()).saturating_mul(8)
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
    crate::parse_u64(v).ok()
}

fn json_i64(v: &Value) -> Option<i64> {
    crate::parse_i64(v).ok()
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

/// Strict `ProtoJSON` alias lookup: reject objects that set both `camel` and `snake` aliases (R14#40).
fn json_field_strict<'a>(
    obj: &'a Map<String, Value>,
    camel: &str,
    snake: &str,
) -> Result<Option<&'a Value>, ()> {
    if camel != snake && obj.contains_key(camel) && obj.contains_key(snake) {
        return Err(());
    }
    Ok(obj.get(camel).or_else(|| obj.get(snake)))
}

/// Distinguish absent/`null` `ProtoJSON` integer fields from invalid supplied values (R14#42).
fn json_opt_u64(obj: &Map<String, Value>, camel: &str, snake: &str) -> Result<Option<u64>, ()> {
    match json_field_strict(obj, camel, snake)? {
        None | Some(Value::Null) => Ok(None),
        Some(v) => json_u64(v).map(Some).ok_or(()),
    }
}

/// Decode an optional `attributes` array, propagating malformed KV errors instead of silently
/// discarding attributes (R14#7).
fn json_opt_attrs(obj: &Map<String, Value>) -> Result<Map<String, Value>, ()> {
    match obj.get("attributes") {
        None | Some(Value::Null) => Ok(Map::new()),
        Some(v) => decode_kvs(v, 0).map_err(|_| ()),
    }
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
    let resource_spans = match json_field_strict(&doc, "resourceSpans", "resource_spans")
        .map_err(|()| DecodeError::Malformed)?
    {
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
        let scope_spans = match json_field_strict(rs, "scopeSpans", "scope_spans")
            .map_err(|()| DecodeError::Malformed)?
        {
            None | Some(Value::Null) => continue,
            Some(Value::Array(arr)) => arr,
            Some(_) => return Err(DecodeError::Malformed),
        };
        let resource = match rs.get("resource") {
            None | Some(Value::Null) => None,
            Some(r) => {
                if let Ok(map) = decode_resource(r) {
                    Some(map)
                } else {
                    for ss in scope_spans {
                        if let Value::Object(ss_obj) = ss {
                            if let Some(Value::Array(arr)) = ss_obj.get("spans") {
                                out.rejected += arr.len() as u64;
                            }
                        } else {
                            out.rejected += 1;
                        }
                    }
                    continue;
                }
            }
        };
        let resource_schema_url = json_opt_str_strict(rs, "schemaUrl", "schema_url")
            .map_err(|()| DecodeError::Malformed)?;
        let res_cost = resource.as_ref().map_or(0, estimate_map_bytes) + resource_schema_url.len();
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
            let scope = match ss.get("scope") {
                None | Some(Value::Null) => None,
                Some(s) => {
                    if let Ok(map) = decode_scope(s) {
                        Some(map)
                    } else {
                        out.rejected += spans.len() as u64;
                        continue;
                    }
                }
            };
            let scope_schema_url = json_opt_str_strict(ss, "schemaUrl", "schema_url")
                .map_err(|()| DecodeError::Malformed)?;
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
                let Ok(span) = decode_json_span(sp, received_unix_nano) else {
                    out.rejected += 1;
                    continue;
                };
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

fn json_opt_str_strict(obj: &Map<String, Value>, camel: &str, snake: &str) -> Result<String, ()> {
    match json_field_strict(obj, camel, snake)? {
        None | Some(Value::Null) => Ok(String::new()),
        Some(Value::String(s)) => Ok(s.clone()),
        Some(_) => Err(()),
    }
}

fn validate_hex_id(raw: &str, expected_len: usize, allow_zero: bool) -> Result<Option<String>, ()> {
    if raw.is_empty() {
        return if allow_zero { Ok(None) } else { Err(()) };
    }
    if raw.len() != expected_len || !raw.bytes().all(|b| b.is_ascii_hexdigit()) {
        return Err(());
    }
    let lower = raw.to_ascii_lowercase();
    if lower.bytes().all(|b| b == b'0') {
        return if allow_zero { Ok(None) } else { Err(()) };
    }
    Ok(Some(lower))
}

fn json_opt_u32(obj: &Map<String, Value>, camel: &str, snake: &str) -> Result<u32, ()> {
    match json_opt_u64(obj, camel, snake)? {
        None => Ok(0),
        Some(v) => u32::try_from(v).map_err(|_| ()),
    }
}

fn decode_json_span(sp: &Map<String, Value>, received_unix_nano: u64) -> Result<OtlpSpan, ()> {
    let trace_id =
        validate_hex_id(&json_opt_str_strict(sp, "traceId", "trace_id")?, 32, false)?.ok_or(())?;
    let span_id =
        validate_hex_id(&json_opt_str_strict(sp, "spanId", "span_id")?, 16, false)?.ok_or(())?;
    // Treat empty or all-zero `parentSpanId` as absent (root span) consistently with protobuf (R15#38).
    let parent_span_id = validate_hex_id(
        &json_opt_str_strict(sp, "parentSpanId", "parent_span_id")?,
        16,
        true,
    )?;
    let trace_state = {
        let s = json_opt_str_strict(sp, "traceState", "trace_state")?;
        (!s.is_empty()).then_some(s)
    };
    let name = json_opt_str_strict(sp, "name", "name")?;
    let kind = match sp.get("kind") {
        None | Some(Value::Null) => SpanKind::Unspecified,
        Some(v) => SpanKind::from_json_strict(v)?,
    };
    let start_time_unix_nano =
        json_opt_u64(sp, "startTimeUnixNano", "start_time_unix_nano")?.unwrap_or(0);
    let end_time_unix_nano =
        json_opt_u64(sp, "endTimeUnixNano", "end_time_unix_nano")?.unwrap_or(0);
    let (status_code, status_message) = match sp.get("status") {
        None | Some(Value::Null) => (SpanStatusCode::Unset, None),
        Some(Value::Object(st)) => {
            let code = match st.get("code") {
                None | Some(Value::Null) => SpanStatusCode::Unset,
                Some(v) => SpanStatusCode::from_json_strict(v)?,
            };
            let msg = match st.get("message") {
                None | Some(Value::Null) => None,
                Some(Value::String(s)) => (!s.is_empty()).then(|| s.clone()),
                Some(_) => return Err(()),
            };
            (code, msg)
        }
        Some(_) => return Err(()),
    };
    let attributes = json_opt_attrs(sp)?;
    let dropped_attributes_count =
        json_opt_u32(sp, "droppedAttributesCount", "dropped_attributes_count")?;
    let events = match sp.get("events") {
        None | Some(Value::Null) => Vec::new(),
        Some(Value::Array(arr)) => {
            let mut evs = Vec::with_capacity(arr.len());
            for raw_ev in arr {
                let ev = raw_ev.as_object().ok_or(())?;
                evs.push(SpanEvent {
                    time_unix_nano: json_opt_u64(ev, "timeUnixNano", "time_unix_nano")?
                        .unwrap_or(0),
                    name: json_opt_str_strict(ev, "name", "name")?,
                    attributes: json_opt_attrs(ev)?,
                    dropped_attributes_count: json_opt_u32(
                        ev,
                        "droppedAttributesCount",
                        "dropped_attributes_count",
                    )?,
                });
            }
            evs
        }
        Some(_) => return Err(()),
    };
    let dropped_events_count = json_opt_u32(sp, "droppedEventsCount", "dropped_events_count")?;
    let links = match sp.get("links") {
        None | Some(Value::Null) => Vec::new(),
        Some(Value::Array(arr)) => {
            let mut lks = Vec::with_capacity(arr.len());
            for raw_lk in arr {
                let lk = raw_lk.as_object().ok_or(())?;
                let ts = json_opt_str_strict(lk, "traceState", "trace_state")?;
                let link_trace_id =
                    validate_hex_id(&json_opt_str_strict(lk, "traceId", "trace_id")?, 32, false)?
                        .ok_or(())?;
                let link_span_id =
                    validate_hex_id(&json_opt_str_strict(lk, "spanId", "span_id")?, 16, false)?
                        .ok_or(())?;
                lks.push(SpanLink {
                    trace_id: link_trace_id,
                    span_id: link_span_id,
                    trace_state: (!ts.is_empty()).then_some(ts),
                    attributes: json_opt_attrs(lk)?,
                    dropped_attributes_count: json_opt_u32(
                        lk,
                        "droppedAttributesCount",
                        "dropped_attributes_count",
                    )?,
                    flags: json_opt_u32(lk, "flags", "flags")?,
                });
            }
            lks
        }
        Some(_) => return Err(()),
    };
    let dropped_links_count = json_opt_u32(sp, "droppedLinksCount", "dropped_links_count")?;
    let flags = json_opt_u32(sp, "flags", "flags")?;
    Ok(OtlpSpan {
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
    })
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
    let resource_metrics = match json_field_strict(&doc, "resourceMetrics", "resource_metrics")
        .map_err(|()| DecodeError::Malformed)?
    {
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
        let scope_metrics = match json_field_strict(rm, "scopeMetrics", "scope_metrics")
            .map_err(|()| DecodeError::Malformed)?
        {
            None | Some(Value::Null) => continue,
            Some(Value::Array(arr)) => arr,
            Some(_) => return Err(DecodeError::Malformed),
        };
        let resource = match rm.get("resource") {
            None | Some(Value::Null) => None,
            Some(r) => {
                if let Ok(map) = decode_resource(r) {
                    Some(map)
                } else {
                    let fallback_svc: Arc<str> = Arc::from("unknown_service");
                    for sm in scope_metrics {
                        if let Value::Object(sm_obj) = sm {
                            reject_json_scope_dps(
                                &fallback_svc,
                                sm_obj,
                                received_unix_nano,
                                &mut decoded_bytes,
                                budget,
                                &mut out,
                            );
                        } else {
                            out.record_reject(
                                &fallback_svc,
                                received_unix_nano,
                                &mut decoded_bytes,
                                budget,
                            );
                        }
                    }
                    continue;
                }
            }
        };
        let Ok(resource_schema_url_str) = json_opt_str_strict(rm, "schemaUrl", "schema_url") else {
            let svc: Arc<str> = Arc::from(service_name_from_def(&Definition {
                resource: resource.clone(),
                resource_schema_url: String::new(),
                scope: None,
                scope_schema_url: String::new(),
            }));
            for sm in scope_metrics {
                if let Value::Object(sm_obj) = sm {
                    reject_json_scope_dps(
                        &svc,
                        sm_obj,
                        received_unix_nano,
                        &mut decoded_bytes,
                        budget,
                        &mut out,
                    );
                } else {
                    out.record_reject(&svc, received_unix_nano, &mut decoded_bytes, budget);
                }
            }
            continue;
        };
        let def = Definition {
            resource: resource.clone(),
            resource_schema_url: resource_schema_url_str.clone(),
            scope: None,
            scope_schema_url: String::new(),
        };
        let service: Arc<str> = Arc::from(service_name_from_def(&def));
        let res_cost =
            resource.as_ref().map_or(0, estimate_map_bytes) + resource_schema_url_str.len() + 32;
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
            let scope = match sm.get("scope") {
                None | Some(Value::Null) => None,
                Some(s) => {
                    if let Ok(map) = decode_scope(s) {
                        Some(map)
                    } else {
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
                }
            };
            let Ok(scope_schema_url) = json_opt_str_strict(sm, "schemaUrl", "schema_url") else {
                reject_json_scope_dps(
                    &service,
                    sm,
                    received_unix_nano,
                    &mut decoded_bytes,
                    budget,
                    &mut out,
                );
                continue;
            };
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
                let Ok(name_str) = json_opt_str_strict(m, "name", "name") else {
                    reject_json_metric_dps(
                        &service,
                        m,
                        received_unix_nano,
                        &mut decoded_bytes,
                        budget,
                        &mut out,
                    );
                    continue;
                };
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
                let Ok(unit_str) = json_opt_str_strict(m, "unit", "unit") else {
                    reject_json_metric_dps(
                        &service,
                        m,
                        received_unix_nano,
                        &mut decoded_bytes,
                        budget,
                        &mut out,
                    );
                    continue;
                };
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
                let exp_hist_val =
                    json_field_strict(m, "exponentialHistogram", "exponential_histogram")
                        .map_err(|()| DecodeError::Malformed)?;
                let mut present_arms = 0_usize;
                for v in [
                    m.get("gauge"),
                    m.get("sum"),
                    exp_hist_val,
                    m.get("histogram"),
                    m.get("summary"),
                ] {
                    if let Some(val) = v
                        && !val.is_null()
                    {
                        present_arms += 1;
                    }
                }
                if present_arms > 1 {
                    return Err(DecodeError::Malformed);
                }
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
                        let temp = match json_field_strict(
                            sum,
                            "aggregationTemporality",
                            "aggregation_temporality",
                        ) {
                            Ok(None | Some(Value::Null)) => AggregationTemporality::Unspecified,
                            Ok(Some(v)) => AggregationTemporality::from_json(v),
                            Err(()) => return Err(DecodeError::Malformed),
                        };
                        let mono = match json_field_strict(sum, "isMonotonic", "is_monotonic") {
                            Ok(None | Some(Value::Null)) => false,
                            Ok(Some(Value::Bool(b))) => *b,
                            _ => return Err(DecodeError::Malformed),
                        };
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
                        let temporality = json_field_strict(
                            h,
                            "aggregationTemporality",
                            "aggregation_temporality",
                        )
                        .map_err(|()| DecodeError::Malformed)?
                        .map_or(
                            AggregationTemporality::Unspecified,
                            AggregationTemporality::from_json,
                        );
                        decode_json_explicit_histogram_points(
                            &service,
                            &stream_fp,
                            &stream_id,
                            &name,
                            &unit,
                            temporality,
                            h,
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
    // Count ONLY actual datapoints on discarded paths; an unnamed/armless empty metric object
    // must never fabricate a synthetic rejection (R13#19).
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
        if let Value::Object(obj) = container {
            let _ =
                reject_json_container_dps(service, obj, fallback_ns, decoded_bytes, budget, out);
        }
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
    if let Some(Value::Array(metrics)) = sm.get("metrics") {
        for raw in metrics {
            if let Value::Object(m) = raw {
                reject_json_metric_dps(service, m, fallback_ns, decoded_bytes, budget, out);
            }
        }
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
    match json_field_strict(container, "dataPoints", "data_points")
        .map_err(|()| DecodeError::Malformed)?
    {
        None | Some(Value::Null) => Ok(()),
        Some(Value::Array(arr)) => {
            for dp in arr {
                let ts = json_dp_time_ns(dp, received_unix_nano);
                out.record_reject(service, ts, decoded_bytes, budget);
            }
            Ok(())
        }
        Some(_) => Err(DecodeError::Malformed),
    }
}

#[allow(clippy::too_many_arguments)]
fn decode_json_explicit_histogram_points(
    service: &Arc<str>,
    stream_fingerprint: &Arc<str>,
    stream_identity: &Arc<MetricStreamIdentity>,
    name: &Arc<str>,
    unit: &Arc<str>,
    temporality: AggregationTemporality,
    container: &Map<String, Value>,
    received_unix_nano: u64,
    budget: usize,
    decoded_bytes: &mut usize,
    out: &mut DecodedMetrics,
) -> Result<(), DecodeError> {
    let dps = match json_field_strict(container, "dataPoints", "data_points")
        .map_err(|()| DecodeError::Malformed)?
    {
        None | Some(Value::Null) => return Ok(()),
        Some(Value::Array(arr)) => arr,
        Some(_) => return Err(DecodeError::Malformed),
    };
    for raw_dp in dps {
        let Some(dp) = raw_dp.as_object() else {
            out.record_reject(service, received_unix_nano, decoded_bytes, budget);
            continue;
        };
        let (ts_ns, has_explicit_time) = match json_opt_u64(dp, "timeUnixNano", "time_unix_nano") {
            Ok(Some(t)) if t > 0 => (t, true),
            Ok(_) => (received_unix_nano, false),
            Err(()) => {
                out.record_reject(service, received_unix_nano, decoded_bytes, budget);
                continue;
            }
        };
        let start_ns = match json_opt_u64(dp, "startTimeUnixNano", "start_time_unix_nano") {
            Ok(Some(t)) => t,
            Ok(None) => 0,
            Err(()) => {
                out.record_reject(service, ts_ns, decoded_bytes, budget);
                continue;
            }
        };
        let Ok(attributes) = json_opt_attrs(dp) else {
            out.record_reject(service, ts_ns, decoded_bytes, budget);
            continue;
        };
        let flags = match json_opt_u64(dp, "flags", "flags") {
            Ok(Some(f)) => {
                let Ok(v) = u32::try_from(f) else {
                    out.record_reject(service, ts_ns, decoded_bytes, budget);
                    continue;
                };
                v
            }
            Ok(None) => 0,
            Err(()) => {
                out.record_reject(service, ts_ns, decoded_bytes, budget);
                continue;
            }
        };
        if temporality == AggregationTemporality::Unspecified {
            out.record_reject(service, ts_ns, decoded_bytes, budget);
            continue;
        }
        let Ok(count_opt) = json_opt_u64(dp, "count", "count") else {
            out.record_reject(service, ts_ns, decoded_bytes, budget);
            continue;
        };
        let count = count_opt.unwrap_or(0);
        let parse_protojson_finite_f64 = |v: &Value| -> Option<f64> {
            match v {
                Value::Number(n) => n.as_f64().filter(|x| x.is_finite()),
                Value::String(s) => s.trim().parse::<f64>().ok().filter(|x| x.is_finite()),
                _ => None,
            }
        };
        let parse_opt_f64 = |k: &str| -> Result<Option<f64>, ()> {
            match dp.get(k) {
                None | Some(Value::Null) => Ok(None),
                Some(v) => parse_protojson_finite_f64(v).map(Some).ok_or(()),
            }
        };
        let (Ok(sum), Ok(min), Ok(max)) = (
            parse_opt_f64("sum"),
            parse_opt_f64("min"),
            parse_opt_f64("max"),
        ) else {
            out.record_reject(service, ts_ns, decoded_bytes, budget);
            continue;
        };
        let bounds = match json_field_strict(dp, "explicitBounds", "explicit_bounds") {
            Ok(None | Some(Value::Null)) => Vec::new(),
            Ok(Some(Value::Array(arr))) => {
                if arr.len() > MAX_EXPLICIT_HISTOGRAM_BOUNDS {
                    out.record_reject(service, ts_ns, decoded_bytes, budget);
                    continue;
                }
                let mut bs = Vec::with_capacity(arr.len());
                let mut bad = false;
                for v in arr {
                    if let Some(f) = parse_protojson_finite_f64(v) {
                        bs.push(f);
                    } else {
                        bad = true;
                        break;
                    }
                }
                if bad {
                    out.record_reject(service, ts_ns, decoded_bytes, budget);
                    continue;
                }
                bs
            }
            _ => {
                out.record_reject(service, ts_ns, decoded_bytes, budget);
                continue;
            }
        };
        let bucket_counts = match json_field_strict(dp, "bucketCounts", "bucket_counts") {
            Ok(None | Some(Value::Null)) => {
                if bounds.is_empty() {
                    Vec::new()
                } else {
                    vec![0_u64; bounds.len() + 1]
                }
            }
            Ok(Some(Value::Array(arr))) if arr.is_empty() => {
                if bounds.is_empty() {
                    Vec::new()
                } else {
                    vec![0_u64; bounds.len() + 1]
                }
            }
            Ok(Some(Value::Array(arr))) => {
                if arr.len() != bounds.len() + 1 {
                    out.record_reject(service, ts_ns, decoded_bytes, budget);
                    continue;
                }
                let mut cs = Vec::with_capacity(arr.len());
                let mut bad = false;
                for v in arr {
                    if let Ok(c) = crate::parse_u64(v) {
                        cs.push(c);
                    } else {
                        bad = true;
                        break;
                    }
                }
                if bad {
                    out.record_reject(service, ts_ns, decoded_bytes, budget);
                    continue;
                }
                cs
            }
            _ => {
                out.record_reject(service, ts_ns, decoded_bytes, budget);
                continue;
            }
        };
        let histogram = ExplicitHistogram {
            count,
            sum,
            min,
            max,
            bounds,
            bucket_counts,
        };
        if !histogram.is_valid() {
            out.record_reject(service, ts_ns, decoded_bytes, budget);
            continue;
        }
        let pt = OtlpMetricPoint {
            service: Arc::clone(service),
            stream_fingerprint: Arc::clone(stream_fingerprint),
            stream_identity: Arc::clone(stream_identity),
            name: Arc::clone(name),
            unit: Arc::clone(unit),
            attributes: attributes.into_iter().collect(),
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
        if out.points.len() >= MAX_ITEMS_PER_REQUEST || decoded_bytes.saturating_add(cost) > budget
        {
            out.record_reject(service, ts_ns, decoded_bytes, budget);
            continue;
        }
        *decoded_bytes = decoded_bytes.saturating_add(cost);
        out.points.push(pt);
    }
    Ok(())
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
    let dps = match json_field_strict(container, "dataPoints", "data_points")
        .map_err(|()| DecodeError::Malformed)?
    {
        None | Some(Value::Null) => return Ok(()),
        Some(Value::Array(dps)) => dps,
        Some(_) => return Err(DecodeError::Malformed),
    };
    for dp in dps {
        let Some(dp) = dp.as_object() else {
            out.record_reject(service, received_unix_nano, decoded_bytes, budget);
            continue;
        };
        let Ok(parsed_ts) = json_opt_u64(dp, "timeUnixNano", "time_unix_nano") else {
            out.record_reject(service, received_unix_nano, decoded_bytes, budget);
            continue;
        };
        let has_explicit_time = parsed_ts.is_some_and(|t| t > 0);
        let ts_ns = parsed_ts.filter(|&t| t > 0).unwrap_or(received_unix_nano);
        if out.points.len() >= MAX_ITEMS_PER_REQUEST || *decoded_bytes >= budget {
            out.record_reject(service, ts_ns, decoded_bytes, budget);
            continue;
        }
        let Ok(flags_opt) = json_opt_u64(dp, "flags", "flags") else {
            out.record_reject(service, ts_ns, decoded_bytes, budget);
            continue;
        };
        let Ok(flags) = u32::try_from(flags_opt.unwrap_or_default()) else {
            out.record_reject(service, ts_ns, decoded_bytes, budget);
            continue;
        };
        if sum_temporality == Some(AggregationTemporality::Unspecified) {
            out.record_reject(service, ts_ns, decoded_bytes, budget);
            continue;
        }
        let int_field = json_field_strict(dp, "asInt", "as_int")
            .map_err(|()| DecodeError::Malformed)?
            .filter(|v| !v.is_null());
        let dbl_field = json_field_strict(dp, "asDouble", "as_double")
            .map_err(|()| DecodeError::Malformed)?
            .filter(|v| !v.is_null());
        if int_field.is_some() && dbl_field.is_some() {
            return Err(DecodeError::Malformed);
        }
        let num = if flags & 1 != 0 {
            Number {
                as_int: None,
                as_double: None,
            }
        } else if let Some(v) = int_field {
            let Some(i) = json_i64(v) else {
                out.record_reject(service, ts_ns, decoded_bytes, budget);
                continue;
            };
            Number::int(i)
        } else if let Some(v) = dbl_field {
            let Some(f) = (match v.as_str() {
                Some("NaN") => Some(f64::NAN),
                Some("Infinity") => Some(f64::INFINITY),
                Some("-Infinity") => Some(f64::NEG_INFINITY),
                _ => json_f64(v),
            }) else {
                out.record_reject(service, ts_ns, decoded_bytes, budget);
                continue;
            };
            Number::double(f)
        } else {
            out.record_reject(service, ts_ns, decoded_bytes, budget);
            continue;
        };
        let Ok(start_ns_opt) = json_opt_u64(dp, "startTimeUnixNano", "start_time_unix_nano") else {
            out.record_reject(service, ts_ns, decoded_bytes, budget);
            continue;
        };
        let Ok(attrs_map) = json_opt_attrs(dp) else {
            out.record_reject(service, ts_ns, decoded_bytes, budget);
            continue;
        };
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
            start_time_unix_nano: start_ns_opt.unwrap_or(0),
            time_unix_nano: ts_ns,
            has_explicit_time,
            flags,
            received_unix_nano,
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
    let temporality = match json_field_strict(
        container,
        "aggregationTemporality",
        "aggregation_temporality",
    )
    .map_err(|()| DecodeError::Malformed)?
    {
        None | Some(Value::Null) => AggregationTemporality::Unspecified,
        Some(v) => AggregationTemporality::from_json(v),
    };
    let dps = match json_field_strict(container, "dataPoints", "data_points")
        .map_err(|()| DecodeError::Malformed)?
    {
        None | Some(Value::Null) => return Ok(()),
        Some(Value::Array(dps)) => dps,
        Some(_) => return Err(DecodeError::Malformed),
    };
    for dp in dps {
        let Some(dp) = dp.as_object() else {
            out.record_reject(service, received_unix_nano, decoded_bytes, budget);
            continue;
        };
        let Ok(parsed_ts) = json_opt_u64(dp, "timeUnixNano", "time_unix_nano") else {
            out.record_reject(service, received_unix_nano, decoded_bytes, budget);
            continue;
        };
        let has_explicit_time = parsed_ts.is_some_and(|t| t > 0);
        let ts_ns = parsed_ts.filter(|&t| t > 0).unwrap_or(received_unix_nano);
        if out.points.len() >= MAX_ITEMS_PER_REQUEST || *decoded_bytes >= budget {
            out.record_reject(service, ts_ns, decoded_bytes, budget);
            continue;
        }
        let Ok(flags_opt) = json_opt_u64(dp, "flags", "flags") else {
            out.record_reject(service, ts_ns, decoded_bytes, budget);
            continue;
        };
        let Ok(flags) = u32::try_from(flags_opt.unwrap_or_default()) else {
            out.record_reject(service, ts_ns, decoded_bytes, budget);
            continue;
        };
        if temporality == AggregationTemporality::Unspecified {
            out.record_reject(service, ts_ns, decoded_bytes, budget);
            continue;
        }
        let Ok(count_opt) = json_opt_u64(dp, "count", "count") else {
            out.record_reject(service, ts_ns, decoded_bytes, budget);
            continue;
        };
        let count = count_opt.unwrap_or(0);
        let Ok(sum) = (match dp.get("sum") {
            None | Some(Value::Null) => Ok(None),
            Some(v) => json_f64(v).map(Some).ok_or(()),
        }) else {
            out.record_reject(service, ts_ns, decoded_bytes, budget);
            continue;
        };
        let Ok(scale) = dp.get("scale").map_or(Ok(0_i32), |v| {
            if v.is_null() {
                Ok(0_i32)
            } else {
                json_i64(v).and_then(|n| i32::try_from(n).ok()).ok_or(())
            }
        }) else {
            out.record_reject(service, ts_ns, decoded_bytes, budget);
            continue;
        };
        let Ok(zero_count_opt) = json_opt_u64(dp, "zeroCount", "zero_count") else {
            out.record_reject(service, ts_ns, decoded_bytes, budget);
            continue;
        };
        let zero_count = zero_count_opt.unwrap_or(0);
        let zero_threshold = match json_field_strict(dp, "zeroThreshold", "zero_threshold") {
            Ok(None | Some(Value::Null)) => 0.0,
            Ok(Some(v)) => {
                let Some(f) = json_f64(v).filter(|&f| f >= 0.0) else {
                    out.record_reject(service, ts_ns, decoded_bytes, budget);
                    continue;
                };
                f
            }
            Err(()) => return Err(DecodeError::Malformed),
        };
        let Ok(positive) = decode_json_buckets(dp.get("positive")) else {
            out.record_reject(service, ts_ns, decoded_bytes, budget);
            continue;
        };
        let Ok(negative) = decode_json_buckets(dp.get("negative")) else {
            out.record_reject(service, ts_ns, decoded_bytes, budget);
            continue;
        };
        let Ok(min) = (match dp.get("min") {
            None | Some(Value::Null) => Ok(None),
            Some(v) => json_f64(v).map(Some).ok_or(()),
        }) else {
            out.record_reject(service, ts_ns, decoded_bytes, budget);
            continue;
        };
        let Ok(max) = (match dp.get("max") {
            None | Some(Value::Null) => Ok(None),
            Some(v) => json_f64(v).map(Some).ok_or(()),
        }) else {
            out.record_reject(service, ts_ns, decoded_bytes, budget);
            continue;
        };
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
        let Ok(start_ns_opt) = json_opt_u64(dp, "startTimeUnixNano", "start_time_unix_nano") else {
            out.record_reject(service, ts_ns, decoded_bytes, budget);
            continue;
        };
        let Ok(attrs_map) = json_opt_attrs(dp) else {
            out.record_reject(service, ts_ns, decoded_bytes, budget);
            continue;
        };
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
            start_time_unix_nano: start_ns_opt.unwrap_or(0),
            time_unix_nano: ts_ns,
            has_explicit_time,
            flags,
            received_unix_nano,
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
    let bucket_counts = match json_field_strict(obj, "bucketCounts", "bucket_counts")? {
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

impl OtlpMetricPoint {
    /// Preserve the native type and identity. A stale marker carries no numeric value.
    #[must_use]
    pub fn raw_sample(&self) -> Option<vela_core::raw::Sample> {
        let (kind, value) = self.raw_value()?;
        Some(vela_core::raw::Sample {
            series: Arc::new(self.raw_series(kind)),
            start_ns: self.start_time_unix_nano,
            event_ns: self.time_unix_nano,
            received_ns: self.received_unix_nano,
            explicit_time: self.has_explicit_time,
            flags: self.flags,
            value,
        })
    }

    /// What [`Self::raw_sample`] has as kind of its series and as value.
    #[must_use]
    pub fn raw_value(&self) -> Option<(vela_core::raw::Kind, vela_core::raw::SampleValue)> {
        use vela_core::raw::{FLAG_NO_RECORDED_VALUE, Kind, SampleValue, Temporality};
        let stale = self.flags & FLAG_NO_RECORDED_VALUE != 0;
        let temp = |t: &AggregationTemporality| match t {
            AggregationTemporality::Delta => Some(Temporality::Delta),
            AggregationTemporality::Cumulative => Some(Temporality::Cumulative),
            AggregationTemporality::Unspecified => None,
        };
        let number = |n: &Number| match (n.as_int, n.as_double) {
            _ if stale => Some(SampleValue::Stale),
            (Some(i), None) => Some(SampleValue::Int(i)),
            (None, Some(d)) => Some(SampleValue::Double(d.to_bits())),
            _ => None,
        };
        let (kind, value) = match &self.data {
            OtlpMetricData::Gauge(n) => (Kind::Gauge, number(n)?),
            OtlpMetricData::Sum {
                temporality,
                is_monotonic,
                value,
            } => (
                Kind::Sum {
                    temporality: temp(temporality)?,
                    monotonic: *is_monotonic,
                },
                number(value)?,
            ),
            OtlpMetricData::Histogram {
                temporality,
                histogram,
            } => (
                Kind::Explicit(temp(temporality)?),
                SampleValue::Explicit(Box::new(histogram.clone())),
            ),
            OtlpMetricData::ExpHistogram {
                temporality,
                histogram,
            } => (
                Kind::Exponential(temp(temporality)?),
                SampleValue::Exponential(Box::new(histogram.clone())),
            ),
        };
        Some((kind, if stale { SampleValue::Stale } else { value }))
    }

    /// The series of [`Self::raw_sample`].
    #[must_use]
    pub fn raw_series(&self, kind: vela_core::raw::Kind) -> vela_core::raw::Series {
        let id = &self.stream_identity;
        vela_core::raw::Series {
            service: self.service.clone(),
            resource: id.resource_attributes.clone(),
            resource_schema: id.resource_schema_url.clone(),
            scope: id.scope_name.clone(),
            scope_version: id.scope_version.clone(),
            scope_labels: id.scope_attributes.clone(),
            scope_schema: id.scope_schema_url.clone(),
            name: self.name.clone(),
            unit: self.unit.clone(),
            labels: (*self.attributes).clone(),
            kind,
        }
    }
}
