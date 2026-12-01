//! Decoded OTLP metrics and trace spans plus JSON decoding and conversion to
//! Clio storage records.

use crate::{DecodeError, MAX_DEPTH, MAX_LINE_BYTES, decode_kvs, decode_resource, decode_scope};
use clio_core::{Definition, LogRecord};
use serde_json::{Map, Value};
use std::collections::BTreeMap;
use std::sync::Arc;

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

/// One decoded OTLP span.
#[derive(Debug, Clone)]
pub struct OtlpSpan {
    pub trace_id: String,
    pub span_id: String,
    pub parent_span_id: Option<String>,
    pub name: String,
    pub kind: SpanKind,
    pub start_time_unix_nano: u64,
    pub end_time_unix_nano: u64,
    pub received_unix_nano: u64,
    pub status_code: SpanStatusCode,
    pub status_message: Option<String>,
    pub attributes: Map<String, Value>,
    pub dropped_attributes_count: u32,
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

    /// Project this span into a Clio `LogRecord` (`event_name = "otel.span"`)
    /// so traces reuse the `clio-fs` segmented zstd store and query/agg engine.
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
        attrs.insert("span.kind".into(), Value::from(self.kind.as_str()));
        attrs.insert("span.status".into(), Value::from(self.status_code.as_str()));
        attrs.insert("duration_ms".into(), Value::from(self.duration_ms()));
        attrs.insert(
            "span.start_unix_nano".into(),
            Value::from(self.start_time_unix_nano.to_string()),
        );
        attrs.insert(
            "span.end_unix_nano".into(),
            Value::from(self.end_time_unix_nano.to_string()),
        );
        if let Some(parent) = &self.parent_span_id
            && !parent.is_empty()
        {
            attrs.insert("span.parent_id".into(), Value::from(parent.as_str()));
        }
        if let Some(msg) = &self.status_message
            && !msg.is_empty()
        {
            attrs.insert("span.status_message".into(), Value::from(msg.as_str()));
        }
        let sev = match self.status_code {
            SpanStatusCode::Error => 17,                     // ERROR
            SpanStatusCode::Unset | SpanStatusCode::Ok => 9, // INFO
        };
        LogRecord {
            time_unix_nano: (self.start_time_unix_nano > 0).then_some(self.start_time_unix_nano),
            observed_time_unix_nano: (self.end_time_unix_nano > 0)
                .then_some(self.end_time_unix_nano),
            received_unix_nano: self.received_unix_nano,
            res: None,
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
            flags: 0,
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
pub enum OtlpMetricKind {
    Gauge,
    Sum,
    Histogram,
}

#[derive(Debug, Clone)]
pub struct OtlpMetricPoint {
    pub service: String,
    pub name: String,
    pub unit: String,
    pub kind: OtlpMetricKind,
    pub start_time_unix_nano: u64,
    pub time_unix_nano: u64,
    pub attributes: BTreeMap<String, Value>,
    pub value: f64,
    pub count: Option<u64>,
    pub min: Option<f64>,
    pub max: Option<f64>,
}

#[derive(Debug, Default)]
pub struct DecodedMetrics {
    pub points: Vec<OtlpMetricPoint>,
    pub rejected: u64,
}

/// Extract `service.name` from a Clio `Definition`.
#[must_use]
pub fn service_name_from_def(def: &Definition) -> String {
    def.resource
        .as_ref()
        .and_then(|r| r.get("attributes"))
        .and_then(Value::as_object)
        .and_then(|a| a.get("service.name"))
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or("unknown")
        .to_owned()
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

/// Decode an OTLP/JSON `ExportTraceServiceRequest` document.
pub fn decode_traces_json(
    line: &str,
    received_unix_nano: u64,
) -> Result<DecodedSpans, DecodeError> {
    if line.len() > MAX_LINE_BYTES {
        return Err(DecodeError::TooLarge);
    }
    let doc: Value = serde_json::from_str(line).map_err(|e| DecodeError::Json(e.to_string()))?;
    let Value::Object(doc) = doc else {
        return Err(DecodeError::Malformed);
    };
    let Some(Value::Array(resource_spans)) = json_field(&doc, "resourceSpans", "resource_spans")
    else {
        return Ok(DecodedSpans::default());
    };
    let mut out = DecodedSpans::default();
    for rs in resource_spans {
        let Value::Object(rs) = rs else {
            out.rejected += 1;
            continue;
        };
        let resource = rs.get("resource").and_then(|r| decode_resource(r).ok());
        let resource_schema_url = json_str(rs, "schemaUrl", "schema_url");
        let Some(Value::Array(scope_spans)) = json_field(rs, "scopeSpans", "scope_spans") else {
            continue;
        };
        for ss in scope_spans {
            let Value::Object(ss) = ss else {
                out.rejected += 1;
                continue;
            };
            let scope = ss.get("scope").and_then(|s| decode_scope(s).ok());
            let def = Arc::new(Definition {
                resource: resource.clone(),
                resource_schema_url: resource_schema_url.clone(),
                scope,
                scope_schema_url: json_str(ss, "schemaUrl", "schema_url"),
            });
            let Some(Value::Array(spans)) = ss.get("spans") else {
                continue;
            };
            for raw in spans {
                let Value::Object(sp) = raw else {
                    out.rejected += 1;
                    continue;
                };
                let trace_id = json_str(sp, "traceId", "trace_id").to_ascii_lowercase();
                let span_id = json_str(sp, "spanId", "span_id").to_ascii_lowercase();
                let parent_span_id = {
                    let s = json_str(sp, "parentSpanId", "parent_span_id").to_ascii_lowercase();
                    (!s.is_empty()).then_some(s)
                };
                let name = json_str(sp, "name", "name");
                let kind = sp
                    .get("kind")
                    .map_or(SpanKind::Unspecified, SpanKind::from_json);
                let start_time_unix_nano =
                    json_field(sp, "startTimeUnixNano", "start_time_unix_nano")
                        .and_then(json_u64)
                        .unwrap_or(0);
                let end_time_unix_nano = json_field(sp, "endTimeUnixNano", "end_time_unix_nano")
                    .and_then(json_u64)
                    .unwrap_or(0);
                let (status_code, status_message) =
                    if let Some(Value::Object(st)) = sp.get("status") {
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
                out.spans.push((
                    Arc::clone(&def),
                    OtlpSpan {
                        trace_id,
                        span_id,
                        parent_span_id,
                        name,
                        kind,
                        start_time_unix_nano,
                        end_time_unix_nano,
                        received_unix_nano,
                        status_code,
                        status_message,
                        attributes,
                        dropped_attributes_count,
                    },
                ));
            }
        }
    }
    Ok(out)
}

/// Decode an OTLP/JSON `ExportMetricsServiceRequest` document.
pub fn decode_metrics_json(
    line: &str,
    received_unix_nano: u64,
) -> Result<DecodedMetrics, DecodeError> {
    if line.len() > MAX_LINE_BYTES {
        return Err(DecodeError::TooLarge);
    }
    let doc: Value = serde_json::from_str(line).map_err(|e| DecodeError::Json(e.to_string()))?;
    let Value::Object(doc) = doc else {
        return Err(DecodeError::Malformed);
    };
    let Some(Value::Array(resource_metrics)) =
        json_field(&doc, "resourceMetrics", "resource_metrics")
    else {
        return Ok(DecodedMetrics::default());
    };
    let mut out = DecodedMetrics::default();
    for rm in resource_metrics {
        let Value::Object(rm) = rm else {
            out.rejected += 1;
            continue;
        };
        let resource = rm.get("resource").and_then(|r| decode_resource(r).ok());
        let def = Definition {
            resource,
            resource_schema_url: String::new(),
            scope: None,
            scope_schema_url: String::new(),
        };
        let service = service_name_from_def(&def);
        let Some(Value::Array(scope_metrics)) = json_field(rm, "scopeMetrics", "scope_metrics")
        else {
            continue;
        };
        for sm in scope_metrics {
            let Value::Object(sm) = sm else {
                out.rejected += 1;
                continue;
            };
            let Some(Value::Array(metrics)) = sm.get("metrics") else {
                continue;
            };
            for raw in metrics {
                let Value::Object(m) = raw else {
                    out.rejected += 1;
                    continue;
                };
                let name = json_str(m, "name", "name");
                if name.is_empty() {
                    out.rejected += 1;
                    continue;
                }
                let unit = json_str(m, "unit", "unit");
                if let Some(Value::Object(gauge)) = m.get("gauge") {
                    decode_json_number_points(
                        &service,
                        &name,
                        &unit,
                        OtlpMetricKind::Gauge,
                        gauge,
                        received_unix_nano,
                        &mut out,
                    );
                } else if let Some(Value::Object(sum)) = m.get("sum") {
                    decode_json_number_points(
                        &service,
                        &name,
                        &unit,
                        OtlpMetricKind::Sum,
                        sum,
                        received_unix_nano,
                        &mut out,
                    );
                } else if let Some(Value::Object(hist)) = m
                    .get("histogram")
                    .or_else(|| m.get("exponentialHistogram"))
                    .or_else(|| m.get("exponential_histogram"))
                {
                    decode_json_histogram_points(
                        &service,
                        &name,
                        &unit,
                        hist,
                        received_unix_nano,
                        &mut out,
                    );
                }
            }
        }
    }
    let _ = MAX_DEPTH;
    Ok(out)
}

fn decode_json_number_points(
    service: &str,
    name: &str,
    unit: &str,
    kind: OtlpMetricKind,
    container: &Map<String, Value>,
    received_unix_nano: u64,
    out: &mut DecodedMetrics,
) {
    let Some(Value::Array(dps)) = json_field(container, "dataPoints", "data_points") else {
        return;
    };
    for dp in dps {
        let Value::Object(dp) = dp else {
            out.rejected += 1;
            continue;
        };
        let value = json_field(dp, "asDouble", "as_double")
            .and_then(json_f64)
            .or_else(|| json_field(dp, "asInt", "as_int").and_then(json_f64));
        let Some(value) = value else {
            out.rejected += 1;
            continue;
        };
        let attrs = dp
            .get("attributes")
            .and_then(|a| decode_kvs(a, 0).ok())
            .unwrap_or_default()
            .into_iter()
            .collect();
        out.points.push(OtlpMetricPoint {
            service: service.to_owned(),
            name: name.to_owned(),
            unit: unit.to_owned(),
            kind,
            start_time_unix_nano: json_field(dp, "startTimeUnixNano", "start_time_unix_nano")
                .and_then(json_u64)
                .unwrap_or(0),
            time_unix_nano: json_field(dp, "timeUnixNano", "time_unix_nano")
                .and_then(json_u64)
                .unwrap_or(received_unix_nano),
            attributes: attrs,
            value,
            count: None,
            min: None,
            max: None,
        });
    }
}

fn decode_json_histogram_points(
    service: &str,
    name: &str,
    unit: &str,
    container: &Map<String, Value>,
    received_unix_nano: u64,
    out: &mut DecodedMetrics,
) {
    let Some(Value::Array(dps)) = json_field(container, "dataPoints", "data_points") else {
        return;
    };
    for dp in dps {
        let Value::Object(dp) = dp else {
            out.rejected += 1;
            continue;
        };
        let count = dp.get("count").and_then(json_u64).unwrap_or(0);
        let sum = dp.get("sum").and_then(json_f64).unwrap_or(0.0);
        let min = dp.get("min").and_then(json_f64);
        let max = dp.get("max").and_then(json_f64);
        let attrs = dp
            .get("attributes")
            .and_then(|a| decode_kvs(a, 0).ok())
            .unwrap_or_default()
            .into_iter()
            .collect();
        out.points.push(OtlpMetricPoint {
            service: service.to_owned(),
            name: name.to_owned(),
            unit: unit.to_owned(),
            kind: OtlpMetricKind::Histogram,
            start_time_unix_nano: json_field(dp, "startTimeUnixNano", "start_time_unix_nano")
                .and_then(json_u64)
                .unwrap_or(0),
            time_unix_nano: json_field(dp, "timeUnixNano", "time_unix_nano")
                .and_then(json_u64)
                .unwrap_or(received_unix_nano),
            attributes: attrs,
            value: sum,
            count: Some(count),
            min,
            max,
        });
    }
}
