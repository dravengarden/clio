use super::*;

const RECEIVED: u64 = 1_796_000_000_000_000_000;

fn decode(line: &str) -> Decoded {
    decode_request(line, RECEIVED).expect("decode")
}

#[test]
fn decodes_a_collector_file_exporter_line() {
    let line = r#"{"resourceLogs":[{"resource":{"attributes":[{"key":"service.name","value":{"stringValue":"api"}}]},"schemaUrl":"https://opentelemetry.io/schemas/1.26.0","scopeLogs":[{"scope":{"name":"http","version":"1.4.0"},"logRecords":[{"timeUnixNano":"1796028773002000000","severityNumber":17,"severityText":"ERROR","body":{"stringValue":"upstream timeout"},"attributes":[{"key":"http.status","value":{"intValue":"504"}},{"key":"ratio","value":{"doubleValue":1}},{"key":"nan","value":{"doubleValue":"NaN"}},{"key":"raw","value":{"bytesValue":"AAE="}},{"key":"list","value":{"arrayValue":{"values":[{"boolValue":true}]}}},{"key":"kv","value":{"kvlistValue":{"values":[{"key":"@t","value":{"stringValue":"x"}}]}}}],"traceId":"5B8EFFF798038103D269B633813FC60C","spanId":"eee19b7ec3c1b174","eventName":"http.error","futureField":1}]}]}]}"#;
    let out = decode(line);
    assert_eq!(out.rejected, 0);
    assert_eq!(out.unknown_fields, 1);
    let (def, rec) = &out.records[0];
    assert_eq!(def.service_name(), Some("api"));
    assert_eq!(
        def.resource_schema_url,
        "https://opentelemetry.io/schemas/1.26.0"
    );
    assert_eq!(def.scope.as_ref().unwrap()["name"], "http");
    assert_eq!(rec.time_unix_nano, Some(1_796_028_773_002_000_000));
    assert_eq!(rec.received_unix_nano, RECEIVED);
    assert_eq!(rec.severity_number, Some(17));
    assert_eq!(rec.body, Some(Value::from("upstream timeout")));
    assert_eq!(
        rec.trace_id.as_deref(),
        Some("5b8efff798038103d269b633813fc60c")
    );
    assert_eq!(rec.event_name.as_deref(), Some("http.error"));
    let json = serde_json::to_string(&rec.attributes).unwrap();
    assert!(json.contains(r#""http.status":504"#), "{json}");
    assert!(json.contains(r#""ratio":1.0"#), "{json}");
    assert!(json.contains(r#""nan":{"@t":"f64","v":"NaN"}"#), "{json}");
    assert!(
        json.contains(r#""raw":{"@t":"bytes","v":"AAE="}"#),
        "{json}"
    );
    assert!(json.contains(r#""list":[true]"#), "{json}");
    assert!(
        json.contains(r#""kv":{"@t":"kvlist","v":[["@t","x"]]}"#),
        "{json}"
    );
}

#[test]
fn accepts_protojson_number_and_enum_forms() {
    let line = r#"{"resource_logs":[{"scope_logs":[{"log_records":[{"time_unix_nano":1.796e18,"severity_number":"SEVERITY_NUMBER_WARN3","flags":"1","dropped_attributes_count":2.0}]}]}]}"#;
    let out = decode(line);
    assert_eq!(out.rejected, 0);
    let rec = &out.records[0].1;
    assert_eq!(rec.time_unix_nano, Some(1_796_000_000_000_000_000));
    assert_eq!(rec.severity_number, Some(15));
    assert_eq!(rec.flags, 1);
    assert_eq!(rec.dropped_attributes_count, 2);
}

#[test]
fn rejects_malformed_records_but_keeps_siblings() {
    let line = r#"{"resourceLogs":[{"scopeLogs":[{"logRecords":[{"traceId":"xyz"},{"timeUnixNano":"1.5"},{"severityNumber":99},{"timeUnixNano":"-1"},{"body":{"stringValue":"ok"},"traceId":"00000000000000000000000000000000"}]}]}]}"#;
    let out = decode(line);
    assert_eq!(out.rejected, 4);
    assert_eq!(out.records.len(), 1);
    assert_eq!(out.records[0].1.trace_id, None);
}

#[test]
fn rejects_metrics_spans_and_deep_values() {
    assert!(matches!(
        decode_request(r#"{"resourceMetrics":[{}]}"#, 0),
        Err(DecodeError::Unsupported("metrics"))
    ));
    assert!(matches!(
        decode_request(r#"{"resourceSpans":[{}]}"#, 0),
        Err(DecodeError::Unsupported("spans"))
    ));
    assert!(matches!(
        decode_request("[1]", 0),
        Err(DecodeError::NotLogs)
    ));
    let mut body = String::from(r#"{"stringValue":"x"}"#);
    // Deeper than MAX_DEPTH but within serde_json's own recursion limit.
    for _ in 0..35 {
        body = format!(r#"{{"arrayValue":{{"values":[{body}]}}}}"#);
    }
    let line =
        format!(r#"{{"resourceLogs":[{{"scopeLogs":[{{"logRecords":[{{"body":{body}}}]}}]}}]}}"#);
    let out = decode(&line);
    assert_eq!(out.rejected, 1);
}

#[test]
fn decimal_integers_are_exact() {
    assert_eq!(decimal_integer("1.0"), Some(1));
    assert_eq!(
        decimal_integer("1796028773002000001.0"),
        Some(1_796_028_773_002_000_001)
    );
    assert_eq!(decimal_integer("1.5e3"), Some(1500));
    assert_eq!(decimal_integer("15e-1"), None);
    assert_eq!(decimal_integer("1500e-2"), Some(15));
    assert_eq!(decimal_integer("-0.0"), Some(0));
    assert_eq!(decimal_integer("1.0000000000000000001"), None);
    assert_eq!(decimal_integer("abc"), None);
    assert_eq!(decimal_integer("."), None);
}

#[test]
fn round_trips_logs_and_metrics_protobuf_preserving_types() {
    let mut res_attrs = serde_json::Map::new();
    res_attrs.insert("service.name".into(), serde_json::json!("payments"));
    let mut res = serde_json::Map::new();
    res.insert("attributes".into(), serde_json::Value::Object(res_attrs));
    let mut scope_attrs = serde_json::Map::new();
    scope_attrs.insert("lib.tier".into(), serde_json::json!("core"));
    let mut scope = serde_json::Map::new();
    scope.insert("name".into(), serde_json::json!("payments.http"));
    scope.insert("version".into(), serde_json::json!("1.2.0"));
    scope.insert("attributes".into(), serde_json::Value::Object(scope_attrs));
    let def = std::sync::Arc::new(vela_core::Definition {
        resource: Some(res),
        resource_schema_url: "https://opentelemetry.io/schemas/1.26.0".into(),
        scope: Some(scope),
        scope_schema_url: "https://opentelemetry.io/schemas/1.26.0".into(),
    });
    let mut attrs = serde_json::Map::new();
    attrs.insert("http.route".into(), serde_json::json!("/charge"));
    attrs.insert("latency_ms".into(), serde_json::json!(42));
    attrs.insert(
        "raw_payload".into(),
        serde_json::json!({"@t": "bytes", "v": "aGVsbG8="}),
    );
    attrs.insert(
        "bad_float".into(),
        serde_json::json!({"@t": "f64", "v": "NaN"}),
    );
    let rec = vela_core::LogRecord {
        redaction: None,
        time_unix_nano: Some(1_796_000_000_000_000_000),
        observed_time_unix_nano: None,
        received_unix_nano: 1_796_000_000_000_000_000,
        res: None,
        vela_service_id: None,
        severity_number: Some(17),
        severity_text: Some("ERROR".into()),
        body: Some(serde_json::json!("upstream timeout")),
        attributes: attrs,
        dropped_attributes_count: 3,
        flags: 1,
        trace_id: Some("4bf92f3577b34da6a3ce929d0e0e4736".into()),
        span_id: Some("00f067aa0ba902b7".into()),
        event_name: Some("http.timeout".into()),
    };
    let wire = encode_logs_protobuf(&[(std::sync::Arc::clone(&def), rec)]);
    let decoded = decode_logs_protobuf(&wire, 1_796_000_001_000_000_000).unwrap();
    assert_eq!(decoded.records.len(), 1);
    let (d2, r2) = &decoded.records[0];
    assert_eq!(service_name_from_def(d2), "payments");
    assert_eq!(
        d2.resource_schema_url,
        "https://opentelemetry.io/schemas/1.26.0"
    );
    assert_eq!(
        d2.scope_schema_url,
        "https://opentelemetry.io/schemas/1.26.0"
    );
    assert_eq!(r2.flags, 1);
    assert_eq!(r2.dropped_attributes_count, 3);
    assert_eq!(
        r2.attributes["raw_payload"],
        serde_json::json!({"@t": "bytes", "v": "aGVsbG8="})
    );
    assert_eq!(
        r2.attributes["bad_float"],
        serde_json::json!({"@t": "f64", "v": "NaN"})
    );

    let exact_big: i64 = 9_007_199_254_740_993; // 2^53 + 1 (not exactly representable in f64)
    let pt = OtlpMetricPoint {
        service: std::sync::Arc::from("payments"),
        stream_fingerprint: std::sync::Arc::from(""),
        stream_identity: std::sync::Arc::default(),
        name: std::sync::Arc::from("orders.total"),
        unit: std::sync::Arc::from("1"),
        start_time_unix_nano: 1_795_999_940_000_000_000,
        has_explicit_time: true,
        flags: 0,
        received_unix_nano: 0,
        time_unix_nano: 1_796_000_000_000_000_000,
        attributes: [("route".into(), serde_json::json!("/charge"))]
            .into_iter()
            .collect(),
        data: OtlpMetricData::Sum {
            value: vela_core::Number::int(exact_big),
            temporality: AggregationTemporality::Delta,
            is_monotonic: true,
        },
    };
    let mwire = encode_metrics_protobuf(&[pt]);
    let mdec = decode_metrics_protobuf(&mwire, 1_796_000_001_000_000_000).unwrap();
    assert_eq!(mdec.points.len(), 1);
    assert_eq!(
        mdec.points[0].data,
        OtlpMetricData::Sum {
            value: vela_core::Number::int(exact_big),
            temporality: AggregationTemporality::Delta,
            is_monotonic: true,
        }
    );
}

#[test]
fn decodes_traces_json_preserving_events_links_in_full_mode() {
    let raw = r#"{
        "resourceSpans": [{
            "resource": {"attributes": [{"key": "service.name", "value": {"stringValue": "gateway"}}]},
            "scopeSpans": [{
                "spans": [{
                    "traceId": "4bf92f3577b34da6a3ce929d0e0e4736",
                    "spanId": "00f067aa0ba902b7",
                    "traceState": "vendor=1",
                    "name": "GET /v1/items",
                    "kind": "SPAN_KIND_SERVER",
                    "startTimeUnixNano": "1796000000000000000",
                    "endTimeUnixNano": "1796000001500000000",
                    "status": {"code": "STATUS_CODE_ERROR", "message": "timeout"},
                    "events": [{"timeUnixNano": "1796000000500000000", "name": "exception"}],
                    "links": [{"traceId": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa", "spanId": "bbbbbbbbbbbbbbbb"}]
                }]
            }]
        }]
    }"#;
    let dec = decode_traces_json(raw, 1_796_000_002_000_000_000).unwrap();
    assert_eq!(dec.spans.len(), 1);
    let (_, span) = &dec.spans[0];
    assert_eq!(span.events.len(), 1);
    assert_eq!(span.links.len(), 1);
    let summary = span.to_log_record(true);
    assert!(summary.attributes["otel.span"].get("events").is_none());
    let full = span.to_log_record(false);
    assert!(full.attributes["otel.span"].get("events").is_some());
    assert!(full.attributes["otel.span"].get("links").is_some());
    assert_eq!(
        full.attributes["otel.span"]["trace_state"],
        serde_json::json!("vendor=1")
    );
}

#[test]
fn bounded_json_rejects_amplification_before_tree_build() {
    // 10_000 small objects in an array exceed a 10 KiB decoded budget even though raw JSON is small.
    let mut json = String::from("[");
    for i in 0..1_000 {
        if i > 0 {
            json.push(',');
        }
        json.push_str(r#"{"k":"v"}"#);
    }
    json.push(']');
    let err = parse_json_bounded(&json, 1024, MAX_JSON_DEPTH).unwrap_err();
    assert!(matches!(err, DecodeError::TooLarge));
}

#[test]
fn json_summary_rejected_and_malformed_datapoints_fail() {
    let summary_json = r#"{
        "resourceMetrics": [{
            "scopeMetrics": [{
                "metrics": [{
                    "name": "legacy.summary",
                    "summary": { "dataPoints": [{}, {}] }
                }]
            }]
        }]
    }"#;
    let decoded = decode_metrics_json(summary_json, 100).unwrap();
    assert_eq!(decoded.points.len(), 0);
    assert_eq!(decoded.rejected, 2);

    let bad_dp = r#"{
        "resourceMetrics": [{
            "scopeMetrics": [{
                "metrics": [{
                    "name": "bad.gauge",
                    "gauge": { "dataPoints": "not-an-array" }
                }]
            }]
        }]
    }"#;
    assert!(matches!(
        decode_metrics_json(bad_dp, 100),
        Err(DecodeError::Malformed)
    ));
}

#[test]
fn outbound_metrics_protobuf_preserves_resource_and_scope_identity() {
    let mut res_attrs = std::collections::BTreeMap::new();
    res_attrs.insert("deployment.environment".into(), serde_json::json!("prod"));
    let mut scope_attrs = std::collections::BTreeMap::new();
    scope_attrs.insert("scope.key".into(), serde_json::json!("v1"));
    let identity = Arc::new(MetricStreamIdentity {
        resource_attributes: Arc::new(res_attrs),
        resource_schema_url: Arc::from("https://example.org/res"),
        scope_name: "my.meter".into(),
        scope_version: "1.2.3".into(),
        scope_attributes: scope_attrs,
        scope_schema_url: "https://example.org/scope".into(),
    });
    let pt = OtlpMetricPoint {
        service: Arc::from("checkout"),
        stream_fingerprint: Arc::from("fp"),
        stream_identity: identity.clone(),
        name: Arc::from("requests.total"),
        unit: Arc::from("1"),
        start_time_unix_nano: 10,
        has_explicit_time: true,
        flags: 0,
        received_unix_nano: 0,
        time_unix_nano: 20,
        attributes: Attributes::default(),
        data: OtlpMetricData::Gauge(vela_core::Number::int(7)),
    };
    let wire = encode_metrics_protobuf(&[pt]);
    let decoded = decode_metrics_protobuf(&wire, 99).unwrap();
    assert_eq!(decoded.points.len(), 1);
    assert_eq!(*decoded.points[0].stream_identity, *identity);
    assert!(!decoded.points[0].stream_fingerprint.is_empty());
}

#[test]
fn json_exp_histogram_rejects_malformed_bucket_without_shifting_indices() {
    let bad = r#"{
        "resourceMetrics": [{
            "resource": {"attributes": [{"key": "service.name", "value": {"stringValue": "svc"}}]},
            "scopeMetrics": [{
                "metrics": [{
                    "name": "lat",
                    "exponentialHistogram": {
                        "aggregationTemporality": 1,
                        "dataPoints": [{
                            "count": 2,
                            "scale": 0,
                            "positive": {"offset": 0, "bucketCounts": ["bad", 2]}
                        }]
                    }
                }]
            }]
        }]
    }"#;
    let decoded = decode_metrics_json(bad, 1_000_000_000).unwrap();
    assert_eq!(decoded.points.len(), 0);
    assert_eq!(decoded.rejected, 1);
    assert_eq!(decoded.rejected_meta.len(), 1);
}

#[test]
fn unnamed_json_metric_attributes_each_point_timestamp_and_bounds_rejected_meta() {
    let ts_a: u64 = 1_796_000_060_000_000_000;
    let ts_b: u64 = 1_796_000_180_000_000_000;
    let recv: u64 = 1_796_000_600_000_000_000;
    let payload = format!(
        r#"{{
        "resourceMetrics": [{{
            "resource": {{"attributes": [{{"key": "service.name", "value": {{"stringValue": "hist-svc"}}}}]}},
            "scopeMetrics": [{{
                "metrics": [{{
                    "name": "",
                    "gauge": {{
                        "dataPoints": [
                            {{"timeUnixNano": "{ts_a}", "asInt": "1"}},
                            {{"timeUnixNano": "{ts_b}", "asInt": "2"}}
                        ]
                    }}
                }}]
            }}]
        }}]
    }}"#
    );
    let decoded = decode_metrics_json(&payload, recv).expect("decode");
    assert_eq!(decoded.points.len(), 0);
    assert_eq!(decoded.rejected, 2);
    let ts_list: Vec<u64> = decoded.rejected_meta.iter().map(|(_, t)| *t).collect();
    assert!(ts_list.contains(&ts_a), "{ts_list:?}");
    assert!(ts_list.contains(&ts_b), "{ts_list:?}");
    assert!(!ts_list.contains(&recv), "{ts_list:?}");

    // Compact protobuf with 40 distinct-minute unnamed-metric points under a tight decoded
    // budget caps `rejected_meta` / `rejected_seen` and latches `rejected_meta_overflow` (R7#9).
    let pts: Vec<OtlpMetricPoint> = (0..40_u64)
        .map(|i| OtlpMetricPoint {
            service: Arc::from("svc"),
            stream_fingerprint: Arc::from(""),
            stream_identity: Arc::default(),
            name: Arc::from(""),
            unit: Arc::from(""),
            attributes: Attributes::default(),
            start_time_unix_nano: 0,
            has_explicit_time: true,
            flags: 0,
            received_unix_nano: 0,
            time_unix_nano: 1_796_000_060_000_000_000 + i * 60_000_000_000,
            data: OtlpMetricData::Gauge(vela_core::Number::int(1)),
        })
        .collect();
    let pb = encode_metrics_protobuf(&pts);
    let tight = decode_metrics_protobuf_with_budget(&pb, recv, pb.len().max(512) + 256)
        .expect("decode pb tight");
    assert_eq!(tight.rejected, 40);
    assert!(
        tight.rejected_meta.len() < 40,
        "expected budget cap on rejected_meta"
    );
    assert!(
        tight.rejected_meta_overflow,
        "expected rejected_meta_overflow latched"
    );
}

#[test]
fn round8_pb_metrics_budget_charges_first_resource_metadata_and_validates_skipped_wire() {
    let recv = 1_796_000_000_000_000_000_u64;
    let pts = vec![OtlpMetricPoint {
        service: Arc::from("svc-a"),
        stream_fingerprint: Arc::from(""),
        stream_identity: Arc::default(),
        name: Arc::from("x".repeat(400)),
        unit: Arc::from("u".repeat(200)),
        attributes: Attributes::default(),
        start_time_unix_nano: 0,
        has_explicit_time: true,
        flags: 0,
        received_unix_nano: 0,
        time_unix_nano: recv,
        data: OtlpMetricData::Gauge(vela_core::Number::int(7)),
    }];
    let pb = encode_metrics_protobuf(&pts);

    // Budget smaller than first resource/metric metadata must reject the datapoint (R8#7, R8#17).
    let tiny = decode_metrics_protobuf_with_budget(&pb, recv, 128).expect("decode tiny budget");
    assert_eq!(tiny.points.len(), 0);
    assert_eq!(tiny.rejected, 1);

    // Truncated/malformed wire inside an over-budget payload must still return Err(Malformed) (R8#16).
    let truncated = &pb[..pb.len() - 3];
    assert!(decode_metrics_protobuf_with_budget(truncated, recv, 64).is_err());
}

#[test]
fn round9_pb_metrics_merges_repeated_same_oneof_arm_and_validates_skipped_dp_wire() {
    fn encode_ld(field_num: u32, payload: &[u8]) -> Vec<u8> {
        let mut out = Vec::new();
        let tag = (field_num << 3) | 2;
        prost::encoding::encode_varint(u64::from(tag), &mut out);
        prost::encoding::encode_varint(payload.len() as u64, &mut out);
        out.extend_from_slice(payload);
        out
    }

    let recv = 1_796_000_000_000_000_000_u64;

    let make_dp = |ts: u64, val: i64| -> Vec<u8> {
        let mut dp = Vec::new();
        prost::encoding::encode_varint((3 << 3) | 1, &mut dp);
        dp.extend_from_slice(&ts.to_le_bytes());
        prost::encoding::encode_varint((6 << 3) | 1, &mut dp);
        dp.extend_from_slice(&val.to_le_bytes());
        dp
    };

    // Metric message with TWO separate `gauge` (field 5) occurrences (proto3 merge semantics, R9#17).
    let mut metric = Vec::new();
    metric.extend(encode_ld(1, b"cpu.util"));
    metric.extend(encode_ld(5, &encode_ld(1, &make_dp(recv, 11))));
    metric.extend(encode_ld(5, &encode_ld(1, &make_dp(recv + 1_000_000, 22))));

    let sm = encode_ld(2, &metric);
    let rm = encode_ld(2, &sm);
    let req = encode_ld(1, &rm);

    let decoded = decode_metrics_protobuf(&req, recv).expect("merge repeated gauge arms");
    assert_eq!(
        decoded.points.len(),
        2,
        "both repeated Gauge oneof slices must be merged, not overwritten"
    );

    // Malformed fixed64 inside a budget-skipped datapoint must return Err(Malformed) (R9#16).
    let mut bad_dp = Vec::new();
    prost::encoding::encode_varint((3 << 3) | 1, &mut bad_dp);
    bad_dp.extend_from_slice(&[1, 2, 3]);
    let mut bad_metric = Vec::new();
    bad_metric.extend(encode_ld(1, b"bad.metric"));
    bad_metric.extend(encode_ld(5, &encode_ld(1, &bad_dp)));
    let bad_req = encode_ld(1, &encode_ld(2, &encode_ld(2, &bad_metric)));
    assert!(
        decode_metrics_protobuf_with_budget(&bad_req, recv, 1).is_err(),
        "malformed skipped datapoint wire must fail decoding"
    );
}

#[test]
fn round10_pb_merges_repeated_resource_validates_nested_kv_and_ignores_overwritten_arm_rejects() {
    fn encode_ld(field_num: u32, payload: &[u8]) -> Vec<u8> {
        let mut out = Vec::new();
        let tag = (field_num << 3) | 2;
        prost::encoding::encode_varint(u64::from(tag), &mut out);
        prost::encoding::encode_varint(payload.len() as u64, &mut out);
        out.extend_from_slice(payload);
        out
    }

    let recv = 1_796_000_000_000_000_000_u64;
    let make_kv = |k: &str, v: &str| -> Vec<u8> {
        let mut kv = Vec::new();
        kv.extend(encode_ld(1, k.as_bytes()));
        kv.extend(encode_ld(2, &encode_ld(1, v.as_bytes())));
        kv
    };
    let make_dp = |ts: u64, val: i64| -> Vec<u8> {
        let mut dp = Vec::new();
        prost::encoding::encode_varint((3 << 3) | 1, &mut dp);
        dp.extend_from_slice(&ts.to_le_bytes());
        prost::encoding::encode_varint((6 << 3) | 1, &mut dp);
        dp.extend_from_slice(&val.to_le_bytes());
        dp
    };

    // R10#24: two Resource fragments; first carries `service.name`, second carries `env` — both must merge.
    let res1 = encode_ld(1, &make_kv("service.name", "merged-svc"));
    let res2 = encode_ld(1, &make_kv("deployment.environment", "prod"));
    let mut metric = Vec::new();
    metric.extend(encode_ld(1, b"req.count"));
    metric.extend(encode_ld(5, &encode_ld(1, &make_dp(recv, 42))));
    let sm = encode_ld(2, &metric);
    let mut rm = Vec::new();
    rm.extend(encode_ld(1, &res1));
    rm.extend(encode_ld(1, &res2));
    rm.extend(encode_ld(2, &sm));
    let req = encode_ld(1, &rm);
    let dec = decode_metrics_protobuf(&req, recv).expect("merge repeated resource");
    assert_eq!(dec.points.len(), 1);
    assert_eq!(dec.points[0].service.as_ref(), "merged-svc");
    assert_eq!(
        dec.points[0]
            .stream_identity
            .resource_attributes
            .get("deployment.environment"),
        Some(&serde_json::Value::String("prod".into()))
    );

    // R10#22: malformed nested KeyValue inside a budget-skipped datapoint must fail decoding.
    let mut bad_kv = Vec::new();
    bad_kv.extend(encode_ld(1, &[0xff, 0xfe])); // invalid UTF-8 key
    let mut bad_dp = make_dp(recv, 1);
    bad_dp.extend(encode_ld(7, &bad_kv));
    let mut bad_metric = Vec::new();
    bad_metric.extend(encode_ld(1, b"m"));
    bad_metric.extend(encode_ld(5, &encode_ld(1, &bad_dp)));
    let bad_req = encode_ld(1, &encode_ld(2, &encode_ld(2, &bad_metric)));
    assert!(
        decode_metrics_protobuf_with_budget(&bad_req, recv, 1).is_err(),
        "malformed nested KeyValue in skipped datapoint must fail"
    );

    // R10#23: overwritten Gauge arm before surviving Sum arm must not inflate budget rejection count.
    let mut over_metric = Vec::new();
    over_metric.extend(encode_ld(1, b"switched"));
    // Overwritten Gauge with 2 datapoints:
    let mut g_cont = Vec::new();
    g_cont.extend(encode_ld(1, &make_dp(recv - 60_000_000_000, 1)));
    g_cont.extend(encode_ld(1, &make_dp(recv - 60_000_000_000, 2)));
    over_metric.extend(encode_ld(5, &g_cont));
    // Surviving Sum with 1 datapoint:
    over_metric.extend(encode_ld(7, &encode_ld(1, &make_dp(recv, 3))));
    let over_req = encode_ld(1, &encode_ld(2, &encode_ld(2, &over_metric)));
    let over_dec = decode_metrics_protobuf_with_budget(&over_req, recv, 1).expect("budget reject");
    assert_eq!(
        over_dec.rejected, 1,
        "only surviving Sum datapoint should be counted as rejected"
    );

    // R11#20 & R12#14: valid OTLP Exemplar (tag 7 = filtered_attributes, tag 2 = time_unix_nano)
    // passes on budget-skipped path, while truncated filtered_attributes at tag 7 fails validation.
    let mut good_ex = Vec::new();
    let mut env_kv = Vec::new();
    env_kv.extend(encode_ld(1, b"env"));
    env_kv.extend(encode_ld(2, &encode_ld(1, b"prod")));
    good_ex.extend(encode_ld(7, &env_kv));
    good_ex.push((2 << 3) | 1);
    good_ex.extend_from_slice(&recv.to_le_bytes());
    let mut good_ex_dp = make_dp(recv, 1);
    good_ex_dp.extend(encode_ld(5, &good_ex));
    let mut good_ex_metric = Vec::new();
    good_ex_metric.extend(encode_ld(1, b"m_ex_ok"));
    good_ex_metric.extend(encode_ld(5, &encode_ld(1, &good_ex_dp)));
    let good_ex_req = encode_ld(1, &encode_ld(2, &encode_ld(2, &good_ex_metric)));
    let good_ex_dec = decode_metrics_protobuf_with_budget(&good_ex_req, recv, 1)
        .expect("valid OTLP exemplar with tag 7 attrs must not fail wire validation");
    assert_eq!(good_ex_dec.rejected, 1);

    let mut bad_ex_dp = make_dp(recv, 1);
    bad_ex_dp.extend(encode_ld(5, &[0x3a, 0x05, 0x61])); // tag 7 (0x3a) truncated filtered_attributes
    let mut bad_ex_metric = Vec::new();
    bad_ex_metric.extend(encode_ld(1, b"m_ex"));
    bad_ex_metric.extend(encode_ld(5, &encode_ld(1, &bad_ex_dp)));
    let bad_ex_req = encode_ld(1, &encode_ld(2, &encode_ld(2, &bad_ex_metric)));
    assert!(
        decode_metrics_protobuf_with_budget(&bad_ex_req, recv, 1).is_err(),
        "truncated exemplar filtered_attributes inside skipped datapoint must fail wire validation"
    );

    // R12#15: invalid UTF-8 in Metric.name on budget-discarded path must still fail decoding.
    let mut bad_name_metric = Vec::new();
    bad_name_metric.extend(encode_ld(1, &[0xff, 0xfe]));
    bad_name_metric.extend(encode_ld(5, &encode_ld(1, &make_dp(recv, 1))));
    let bad_name_req = encode_ld(1, &encode_ld(2, &encode_ld(2, &bad_name_metric)));
    assert!(
        decode_metrics_protobuf_with_budget(&bad_name_req, recv, 1).is_err(),
        "invalid UTF-8 in Metric.name on discarded path must fail"
    );

    // R12#17: KeyValue with service string followed by empty AnyValue fragment preserves string.
    let mut rep_kv = Vec::new();
    rep_kv.extend(encode_ld(1, b"service.name"));
    rep_kv.extend(encode_ld(2, &encode_ld(1, b"svc-kept")));
    rep_kv.extend(encode_ld(2, &[])); // empty AnyValue fragment
    let mut rep_rm = Vec::new();
    rep_rm.extend(encode_ld(1, &encode_ld(1, &rep_kv)));
    rep_rm.extend(encode_ld(2, &encode_ld(2, &good_ex_metric)));
    let rep_dec = decode_metrics_protobuf(&encode_ld(1, &rep_rm), recv).expect("merge empty av");
    assert_eq!(rep_dec.points.len(), 1);
    assert_eq!(rep_dec.points[0].service.as_ref(), "svc-kept");

    // R12#18: final nonfinite as_double after valid as_int must clear the earlier value.
    let mut nan_dp = make_dp(recv, 42);
    nan_dp.push((4 << 3) | 1); // tag 4 fixed64 as_double
    nan_dp.extend_from_slice(&f64::NAN.to_le_bytes());
    let mut nan_metric = Vec::new();
    nan_metric.extend(encode_ld(1, b"m_nan"));
    nan_metric.extend(encode_ld(5, &encode_ld(1, &nan_dp)));
    let nan_req = encode_ld(1, &encode_ld(2, &encode_ld(2, &nan_metric)));
    let nan_dec = decode_metrics_protobuf(&nan_req, recv).expect("decode nan override");
    assert_eq!(
        nan_dec.points.len(),
        1,
        "final NaN arm must supersede earlier as_int"
    );
    assert!(
        matches!(&nan_dec.points[0].data,OtlpMetricData::Gauge(n) if n.as_double.is_some_and(f64::is_nan))
    );

    // R11#22: overwritten Gauge arm + empty surviving Sum arm must NOT invent a rejected datapoint.
    let mut empty_surv_metric = Vec::new();
    empty_surv_metric.extend(encode_ld(1, b"emptied"));
    empty_surv_metric.extend(encode_ld(5, &encode_ld(1, &make_dp(recv, 1))));
    empty_surv_metric.extend(encode_ld(7, &[])); // empty surviving Sum arm
    let empty_surv_req = encode_ld(1, &encode_ld(2, &encode_ld(2, &empty_surv_metric)));
    let empty_surv_dec =
        decode_metrics_protobuf_with_budget(&empty_surv_req, recv, 1).expect("empty surviving");
    assert_eq!(
        empty_surv_dec.rejected, 0,
        "empty surviving metric arm must not fabricate a rejected datapoint"
    );

    // R13#17: invalid UTF-8 in Metric.description (field 2) must fail normal protobuf decode.
    let mut bad_desc_metric = Vec::new();
    bad_desc_metric.extend(encode_ld(1, b"m_bad_desc"));
    bad_desc_metric.extend(encode_ld(2, &[0xff, 0xfe]));
    bad_desc_metric.extend(encode_ld(5, &encode_ld(1, &make_dp(recv, 7))));
    let bad_desc_req = encode_ld(1, &encode_ld(2, &encode_ld(2, &bad_desc_metric)));
    assert!(
        decode_metrics_protobuf(&bad_desc_req, recv).is_err(),
        "invalid UTF-8 Metric.description must fail protobuf decode"
    );

    // R13#18: truncated Exemplar submessage (tag 5) must fail normal NumberDataPoint decode too.
    let mut bad_ex_dp = make_dp(recv, 9);
    // Exemplar field 4 (span_id, length-delimited) declaring 8 bytes with only 1 byte present.
    bad_ex_dp.extend(encode_ld(5, &[0x22, 0x08, 0xaa]));
    let mut bad_ex_metric = Vec::new();
    bad_ex_metric.extend(encode_ld(1, b"m_bad_ex"));
    bad_ex_metric.extend(encode_ld(5, &encode_ld(1, &bad_ex_dp)));
    let bad_ex_req = encode_ld(1, &encode_ld(2, &encode_ld(2, &bad_ex_metric)));
    assert!(
        decode_metrics_protobuf(&bad_ex_req, recv).is_err(),
        "malformed Exemplar submessage must fail normal protobuf decode"
    );

    // R13#19: empty/armless OTLP/JSON metric must not fabricate a synthetic rejected count.
    let empty_json = r#"{"resourceMetrics":[{"scopeMetrics":[{"metrics":[{"name":"empty_m"}]}]}]}"#;
    let empty_json_dec = decode_metrics_json(empty_json, recv).expect("empty json metric");
    assert_eq!(empty_json_dec.points.len(), 0);
    assert_eq!(
        empty_json_dec.rejected, 0,
        "armless JSON metric must not emit synthetic rejected count"
    );

    // R13#16: repeated array_value (tag 5) in one AnyValue merges elements instead of overwriting.
    let av_elem_a = encode_ld(1, b"alpha");
    let av_elem_b = encode_ld(1, b"beta");
    let mut merged_av = Vec::new();
    merged_av.extend(encode_ld(5, &encode_ld(1, &av_elem_a)));
    merged_av.extend(encode_ld(5, &encode_ld(1, &av_elem_b)));
    let mut arr_kv = Vec::new();
    arr_kv.extend(encode_ld(1, b"tags"));
    arr_kv.extend(encode_ld(2, &merged_av));
    let mut arr_dp = make_dp(recv, 11);
    arr_dp.extend(encode_ld(7, &arr_kv));
    let mut arr_metric = Vec::new();
    arr_metric.extend(encode_ld(1, b"m_arr"));
    arr_metric.extend(encode_ld(5, &encode_ld(1, &arr_dp)));
    let arr_req = encode_ld(1, &encode_ld(2, &encode_ld(2, &arr_metric)));
    let arr_dec = decode_metrics_protobuf(&arr_req, recv).expect("merged array_value");
    assert_eq!(arr_dec.points.len(), 1);
    assert_eq!(
        arr_dec.points[0].attributes.get("tags"),
        Some(&serde_json::json!(["alpha", "beta"])),
        "repeated array_value fragments in one AnyValue must merge"
    );
}

#[test]
fn round14_json_strictness_proto_wire_validation_and_base64() {
    fn encode_ld(field: u32, payload: &[u8]) -> Vec<u8> {
        let mut out = Vec::new();
        let mut tag = (u64::from(field) << 3) | 2;
        loop {
            let mut b = (tag & 0x7f) as u8;
            tag >>= 7;
            if tag != 0 {
                b |= 0x80;
            }
            out.push(b);
            if tag == 0 {
                break;
            }
        }
        let mut len = payload.len() as u64;
        loop {
            let mut b = (len & 0x7f) as u8;
            len >>= 7;
            if len != 0 {
                b |= 0x80;
            }
            out.push(b);
            if len == 0 {
                break;
            }
        }
        out.extend_from_slice(payload);
        out
    }
    let recv = 1_700_000_000_000_000_000_u64;

    // R14#7: malformed attribute in JSON gauge point rejects the point (never merges unlabeled).
    let bad_attr_json = r#"{
        "resourceMetrics": [{
            "scopeMetrics": [{
                "metrics": [{
                    "name": "m_bad_attr",
                    "gauge": {
                        "dataPoints": [
                            {"timeUnixNano": "1700000000000000000", "asInt": "1", "attributes": [{"key": 42, "value": {"stringValue": "x"}}]},
                            {"timeUnixNano": "1700000000000000000", "asInt": "2", "attributes": [{"key": "ok", "value": {"stringValue": "y"}}]}
                        ]
                    }
                }]
            }]
        }]
    }"#;
    let dec = decode_metrics_json(bad_attr_json, recv).expect("bad attr json");
    assert_eq!(dec.points.len(), 1, "valid sibling point must survive");
    assert_eq!(
        dec.rejected, 1,
        "malformed point attributes must be rejected"
    );
    assert_eq!(dec.rejected_meta.len(), 1);

    // R14#40: conflicting metric oneof arms & conflicting asInt/asDouble must return Malformed.
    let conflict_arm = r#"{"resourceMetrics":[{"scopeMetrics":[{"metrics":[{"name":"c","gauge":{"dataPoints":[]},"sum":{"dataPoints":[]}}]}]}]}"#;
    assert!(decode_metrics_json(conflict_arm, recv).is_err());
    let conflict_num = r#"{"resourceMetrics":[{"scopeMetrics":[{"metrics":[{"name":"c","gauge":{"dataPoints":[{"timeUnixNano":"1000","asInt":"1","asDouble":1.0}]}}]}]}]}"#;
    assert!(decode_metrics_json(conflict_num, recv).is_err());

    // R14#41: empty unsupported JSON histogram reports 0 rejected; non-array errors.
    let empty_hist = r#"{"resourceMetrics":[{"scopeMetrics":[{"metrics":[{"name":"h","histogram":{"dataPoints":[]}}]}]}]}"#;
    let h_dec = decode_metrics_json(empty_hist, recv).expect("empty unsupported hist");
    assert_eq!(h_dec.rejected, 0);
    let bad_hist = r#"{"resourceMetrics":[{"scopeMetrics":[{"metrics":[{"name":"h","histogram":{"dataPoints":"nope"}}]}]}]}"#;
    assert!(decode_metrics_json(bad_hist, recv).is_err());

    // R14#42: ProtoJSON scientific-notation u64 timestamp parses cleanly.
    let sci_ts = r#"{"resourceMetrics":[{"scopeMetrics":[{"metrics":[{"name":"s","gauge":{"dataPoints":[{"timeUnixNano":"1e18","asInt":"5"}]}}]}]}]}"#;
    let s_dec = decode_metrics_json(sci_ts, recv).expect("scientific u64");
    assert_eq!(s_dec.points.len(), 1);
    assert_eq!(s_dec.points[0].time_unix_nano, 1_000_000_000_000_000_000);

    // R14#43: wrong wire type on AnyValue tag 5 (varint instead of length-delimited) errors.
    let bad_any = vec![5 << 3, 1];
    let mut bad_kv = Vec::new();
    bad_kv.extend(encode_ld(1, b"k"));
    bad_kv.extend(encode_ld(2, &bad_any));
    let bad_lr = encode_ld(6, &bad_kv);
    let bad_log_req = encode_ld(1, &encode_ld(2, &encode_ld(2, &bad_lr)));
    assert!(decode_logs_protobuf(&bad_log_req, recv).is_err());

    // R14#44: wrong wire type on Exemplar tag 4 (varint instead of fixed64) errors.
    let bad_ex = vec![4 << 3, 1];
    let mut dp_ex = Vec::new();
    dp_ex.push((3 << 3) | 1);
    dp_ex.extend_from_slice(&recv.to_le_bytes());
    dp_ex.push((6 << 3) | 1);
    dp_ex.extend_from_slice(&1_i64.to_le_bytes());
    dp_ex.extend(encode_ld(5, &bad_ex));
    let mut m_ex = Vec::new();
    m_ex.extend(encode_ld(1, b"m_ex"));
    m_ex.extend(encode_ld(5, &encode_ld(1, &dp_ex)));
    let req_ex = encode_ld(1, &encode_ld(2, &encode_ld(2, &m_ex)));
    assert!(decode_metrics_protobuf(&req_ex, recv).is_err());

    // R14#45: repeated protobuf Span.status merges code and message fragments.
    let mut sp = Vec::new();
    sp.extend(encode_ld(1, &[1_u8; 16]));
    sp.extend(encode_ld(2, &[2_u8; 8]));
    sp.extend(encode_ld(5, b"op"));
    let st1 = vec![3 << 3, 2]; // STATUS_CODE_ERROR
    let st2 = encode_ld(2, b"boom"); // message only, code omitted
    sp.extend(encode_ld(15, &st1));
    sp.extend(encode_ld(15, &st2));
    let tr_req = encode_ld(1, &encode_ld(2, &encode_ld(2, &sp)));
    let tr_dec = decode_traces_protobuf(&tr_req, recv).expect("merged span status");
    assert_eq!(tr_dec.spans.len(), 1);
    assert_eq!(tr_dec.spans[0].1.status_code, SpanStatusCode::Error);
    assert_eq!(tr_dec.spans[0].1.status_message.as_deref(), Some("boom"));

    // R14#47: URL-safe unpadded bytesValue accepted and canonicalized.
    let b64_json =
        r#"{"resourceLogs":[{"scopeLogs":[{"logRecords":[{"body":{"bytesValue":"-_8"}}]}]}]}"#;
    let b64_dec = decode_logs_json_request_with_budget(b64_json, recv, 1024 * 1024)
        .expect("url-safe unpadded bytesValue");
    assert_eq!(b64_dec.records.len(), 1);
    assert_eq!(
        b64_dec.records[0].1.body,
        Some(serde_json::json!({"@t": "bytes", "v": "+/8="}))
    );

    // R14#49: empty JSON `{}` accepted by decode_logs_json_request_with_budget.
    let empty_dec = decode_logs_json_request_with_budget("{}", recv, 1024 * 1024)
        .expect("empty {} OTLP logs request");
    assert!(empty_dec.records.is_empty());
    assert_eq!(empty_dec.rejected, 0);
}

#[test]
fn round15_duplicate_keys_malformed_resource_ids_histogram_and_proto_wire() {
    let recv = 1_700_000_000_000_000_000_u64;

    // R15#20: exact duplicate JSON keys rejected.
    let dup = r#"{"resourceLogs":[],"resourceLogs":[]}"#;
    assert!(
        decode_logs_json_request_with_budget(dup, recv, 1024 * 1024).is_err(),
        "duplicate JSON keys must be rejected"
    );

    // R15#21: null resource is valid, malformed supplied resource rejects its child spans.
    let null_res = r#"{"resourceSpans":[{"resource":null,"scopeSpans":[{"scope":null,"spans":[{"traceId":"0102030405060708090a0b0c0d0e0f10","spanId":"0102030405060708","parentSpanId":"0000000000000000","name":"ok-span","startTimeUnixNano":"1000","endTimeUnixNano":"2000"}]}]}]}"#;
    let ok_sp = decode_traces_json_with_budget(null_res, recv, 1024 * 1024).unwrap();
    assert_eq!(ok_sp.spans.len(), 1);
    assert_eq!(ok_sp.rejected, 0);
    // R15#38: all-zero parentSpanId becomes None.
    assert_eq!(ok_sp.spans[0].1.parent_span_id, None);

    let bad_res = r#"{"resourceSpans":[{"resource":{"attributes":"not-array"},"scopeSpans":[{"spans":[{"traceId":"0102030405060708090a0b0c0d0e0f10","spanId":"0102030405060708","name":"drop-me","startTimeUnixNano":"1000","endTimeUnixNano":"2000"}]}]}]}"#;
    let bad_sp = decode_traces_json_with_budget(bad_res, recv, 1024 * 1024).unwrap();
    assert!(bad_sp.spans.is_empty());
    assert_eq!(bad_sp.rejected, 1);

    // R15#38: invalid hex traceId rejected.
    let bad_tid = r#"{"resourceSpans":[{"scopeSpans":[{"spans":[{"traceId":"zzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzz","spanId":"0102030405060708","name":"bad-tid","startTimeUnixNano":"1000","endTimeUnixNano":"2000"}]}]}]}"#;
    let tid_res = decode_traces_json_with_budget(bad_tid, recv, 1024 * 1024).unwrap();
    assert!(tid_res.spans.is_empty());
    assert_eq!(tid_res.rejected, 1);

    // R15#39: explicit-bucket Histogram JSON decode & Protobuf round-trip.
    let hist_json = r#"{"resourceMetrics":[{"resource":{"attributes":[{"key":"service.name","value":{"stringValue":"hist-svc"}}]},"scopeMetrics":[{"metrics":[{"name":"req_latency_ms","unit":"ms","histogram":{"aggregationTemporality":1,"dataPoints":[{"startTimeUnixNano":"1000","timeUnixNano":"2000","count":"3","sum":45.0,"bucketCounts":["1","1","1"],"explicitBounds":[10.0,50.0],"min":5.0,"max":30.0}]}}]}]}]}"#;
    let hdec = decode_metrics_json_with_budget(hist_json, recv, 1024 * 1024).unwrap();
    assert_eq!(hdec.rejected, 0);
    assert_eq!(hdec.points.len(), 1);
    match &hdec.points[0].data {
        OtlpMetricData::Histogram { histogram, .. } => {
            assert_eq!(histogram.count, 3);
            assert_eq!(histogram.bounds, vec![10.0, 50.0]);
            assert_eq!(histogram.bucket_counts, vec![1, 1, 1]);
            assert_eq!(histogram.sum, Some(45.0));
        }
        other => panic!("expected Histogram, got {other:?}"),
    }
    let pb = encode_metrics_protobuf(&hdec.points);
    let hpb = decode_metrics_protobuf_with_budget(&pb, recv, 1024 * 1024).unwrap();
    assert_eq!(hpb.rejected, 0);
    assert_eq!(hpb.points.len(), 1);
    assert_eq!(hpb.points[0].data, hdec.points[0].data);

    // R15#37: wrong wire type on known protobuf tag 1 (varint instead of length-delimited) rejected.
    let bad_wire = [0x08_u8, 0x01]; // tag 1, wire type 0 (Varint) on ExportLogsServiceRequest
    assert!(
        decode_logs_protobuf_with_budget(&bad_wire, recv, 1024 * 1024).is_err(),
        "wrong wire type on known protobuf tag must fail"
    );
}

#[test]
fn round16_json_strictness_explicit_time_and_no_recorded_value_histogram() {
    // R16#34: resource.attributes: null is accepted; non-string severityText rejected.
    let ok_null_attrs = r#"{
        "resourceLogs":[{
            "resource":{"attributes":null},
            "scopeLogs":[{
                "scope":{"name":"svc"},
                "logRecords":[{"timeUnixNano":"1700000000000000000","body":{"stringValue":"hi"}}]
            }]
        }]
    }"#;
    let dec = decode_request(ok_null_attrs, 1_700_000_000_000_000_000).expect("null attrs ok");
    assert_eq!(dec.records.len(), 1);

    let bad_sev_text = r#"{
        "resourceLogs":[{
            "scopeLogs":[{
                "logRecords":[{"timeUnixNano":"1700000000000000000","severityText":123,"body":{"stringValue":"hi"}}]
            }]
        }]
    }"#;
    let dec_bad = decode_request(bad_sev_text, 1_700_000_000_000_000_000).expect("bad sev record");
    assert_eq!(dec_bad.records.len(), 0);
    assert_eq!(dec_bad.rejected, 1);

    // R16#6 + R16#38: omitted timeUnixNano sets has_explicit_time=false; NO_RECORDED_VALUE
    // explicit histogram datapoint is retained.
    let mjson = r#"{
        "resourceMetrics":[{
            "resource":{"attributes":[{"key":"service.name","value":{"stringValue":"svc"}}]},
            "scopeMetrics":[{
                "metrics":[
                    {
                        "name":"g",
                        "gauge":{"dataPoints":[{"asInt":"7"}]}
                    },
                    {
                        "name":"h",
                        "histogram":{
                            "aggregationTemporality":1,
                            "dataPoints":[{"timeUnixNano":"1700000000000000000","flags":1,"count":"0"}]
                        }
                    }
                ]
            }]
        }]
    }"#;
    let mdec = decode_metrics_json(mjson, 1_700_000_000_000_000_000).expect("decode metrics");
    assert_eq!(mdec.points.len(), 2);
    assert_eq!(mdec.points[1].flags, 1);
    assert!(
        !mdec.points[0].has_explicit_time,
        "omitted timestamp must set has_explicit_time=false"
    );
    assert_eq!(
        mdec.rejected, 0,
        "NO_RECORDED_VALUE explicit histogram must be retained"
    );
}

#[test]
fn round17_exact_json_lexemes_strict_enums_and_anyvalue_extensions() {
    // R17#27: exact integer lexeme > 2^53 preserved; nonzero underflow rejected in strict mode.
    let v = crate::parse_json_bounded(r#"{"n": 9007199254740993.0}"#, 4096, 64)
        .expect("parse exact int");
    assert_eq!(v["n"].as_u64(), Some(9_007_199_254_740_993));
    assert!(crate::parse_json_bounded_strict_numbers(r#"{"x": 1e-325}"#, 4096, 64).is_err());

    // R17#44: unknown extension keys on AnyValue ignored; null recognized arm ignored.
    let logs = r#"{"resourceLogs":[{"scopeLogs":[{"logRecords":[{
        "timeUnixNano":"1700000000000000000",
        "severityNumber":9,
        "body":{"stringValue":"hi","intValue":null,"futureExtension":"ok"}
    }]}]}]}"#;
    let dec = decode_request(logs, 1_700_000_000_000_000_000).expect("decode anyvalue ext");
    assert_eq!(dec.records.len(), 1);
    assert_eq!(dec.records[0].1.body, Some(serde_json::json!("hi")));

    // R17#29: out-of-range span kind/status.code rejected without wrapping.
    let bad_span = r#"{"resourceSpans":[{"scopeSpans":[{"spans":[{
        "traceId":"0102030405060708090a0b0c0d0e0f10",
        "spanId":"0102030405060708",
        "name":"op",
        "kind":4294967297,
        "startTimeUnixNano":"1000",
        "endTimeUnixNano":"2000"
    }]}]}]}"#;
    let sdec = decode_traces_json(bad_span, 3000).expect("decode traces");
    assert_eq!(sdec.spans.len(), 0);
    assert_eq!(sdec.rejected, 1);

    // R17#30: explicit empty bucketCounts: [] normalized to count-and-sum histogram.
    let hjson = r#"{"resourceMetrics":[{"resource":{"attributes":[{"key":"service.name","value":{"stringValue":"svc"}}]},"scopeMetrics":[{"metrics":[{
        "name":"lat",
        "histogram":{
            "aggregationTemporality":1,
            "dataPoints":[{"timeUnixNano":"1700000000000000000","count":"4","sum":12.5,"bucketCounts":[]}]
        }
    }]}]}]}"#;
    let mdec = decode_metrics_json(hjson, 1_700_000_000_000_000_000).expect("decode hist");
    assert_eq!(mdec.points.len(), 1);
    assert_eq!(mdec.rejected, 0);
}

#[test]
fn native_metric_vector_json_protobuf_and_invalid_temporality() {
    use vela_core::raw::{Kind, SampleValue, Temporality};
    let vector: serde_json::Value =
        serde_json::from_str(include_str!("../../../../spec/vectors/raw-metrics.json")).unwrap();
    let received = vector["received_ns"].as_u64().unwrap();
    let decoded = decode_metrics_json(&vector["request"].to_string(), received).unwrap();
    assert_eq!(decoded.points.len(), 7);
    assert_eq!(decoded.rejected, 0);
    let wire = encode_metrics_protobuf(&decoded.points);
    let back = decode_metrics_protobuf(&wire, received).unwrap();
    assert_eq!(back.points.len(), 7);
    for (a, b) in decoded.points.iter().zip(&back.points) {
        let mut sample = a.raw_sample().unwrap();
        assert!(sample.valid());
        sample.explicit_time = true; // The forwarder supplies the effective timestamp.
        assert_eq!(
            serde_json::to_vec(&sample).unwrap(),
            serde_json::to_vec(&b.raw_sample().unwrap()).unwrap()
        );
    }
    assert!(
        matches!(back.points[1].raw_sample().unwrap().value,SampleValue::Double(bits) if f64::from_bits(bits).is_nan())
    );
    assert_eq!(
        back.points[2].raw_sample().unwrap().value,
        SampleValue::Stale
    );
    let sum = back.points[3].raw_sample().unwrap();
    assert_eq!(
        sum.series.kind,
        Kind::Sum {
            temporality: Temporality::Cumulative,
            monotonic: true
        }
    );
    assert_eq!(sum.value, SampleValue::Int(i64::MAX));
    assert_eq!(sum.start_ns, 100);
    assert_eq!(
        back.points[4].raw_sample().unwrap().value,
        SampleValue::Int(i64::MIN)
    );
    let rejected = decode_metrics_json(&vector["partial_request"].to_string(), received).unwrap();
    assert_eq!(rejected.rejected, 3);
    assert!(rejected.points.is_empty());
    let mut invalid = back.points;
    for p in &mut invalid {
        match &mut p.data {
            OtlpMetricData::Gauge(_) => (),
            OtlpMetricData::Sum { temporality, .. }
            | OtlpMetricData::Histogram { temporality, .. }
            | OtlpMetricData::ExpHistogram { temporality, .. } => {
                *temporality = AggregationTemporality::Unspecified;
            }
        }
    }
    let rejected = decode_metrics_protobuf(&encode_metrics_protobuf(&invalid), received).unwrap();
    assert_eq!(rejected.rejected, 4);
    assert_eq!(rejected.points.len(), 3);
}

#[test]
fn projection_flags_exception_json_protobuf_parity() {
    use serde_json::json;
    fn ld(tag: u32, data: &[u8]) -> Vec<u8> {
        let mut bytes = vec![];
        prost::encoding::bytes::encode(tag, &data.to_vec(), &mut bytes);
        bytes
    }
    let kv = [ld(1, b"exception.type"), ld(2, &ld(1, b"Timeout"))].concat();
    let event = [ld(2, b"exception"), ld(3, &kv)].concat();
    for (flags, expected) in [
        (0, "unknown"),
        (0x200, "unknown"),
        (0x100, "local"),
        (0x301, "remote"),
    ] {
        let mut span = [
            ld(1, &[1; 16]),
            ld(2, &[2; 8]),
            ld(4, &[3; 8]),
            ld(11, &event),
        ]
        .concat();
        prost::encoding::fixed32::encode(16, &flags, &mut span);
        let wire = ld(1, &ld(2, &ld(2, &span)));
        let pb = decode_traces_protobuf(&wire, RECEIVED).unwrap();
        let json = json!({"resourceSpans":[{"scopeSpans":[{"spans":[{"traceId":"01".repeat(16),"spanId":"02".repeat(8),"parentSpanId":"03".repeat(8),"flags":flags,"events":[{"name":"exception","attributes":[{"key":"exception.type","value":{"stringValue":"Timeout"}}]}]}]}]}]});
        let dec = decode_traces_json(&json.to_string(), RECEIVED).unwrap();
        for tier in [
            SpanProjection::Full,
            SpanProjection::Summary,
            SpanProjection::Diagnostic,
        ] {
            let record = pb.spans[0].1.to_log_record(tier);
            assert_eq!(record, dec.spans[0].1.to_log_record(tier));
            assert_eq!(
                record.attributes["otel.span"]["parent_provenance"],
                expected
            );
            if tier != SpanProjection::Summary {
                assert_eq!(record.attributes["exception.type"], "Timeout");
                assert_eq!(record.attributes["vela.error.is_failure"], false);
            }
        }
    }
    let decoded = decode(
        r#"{"resourceLogs":[{"scopeLogs":[{"logRecords":[{"severityNumber":17,"attributes":[{"key":"exception.type","value":{"stringValue":"Timeout"}}]}]}]}]}"#,
    );
    let encoded = encode_logs_protobuf(&decoded.records);
    let pb = decode_logs_protobuf(&encoded, RECEIVED).unwrap();
    let normalize = |mut r: LogRecord| {
        let sev = r.severity_number.unwrap();
        vela_core::diagnostics::project(
            &mut r,
            vela_core::diagnostics::Signal::Log(sev),
            SpanProjection::Diagnostic,
            None,
            16384,
        );
        r
    };
    let mut log = decoded.records[0].1.clone();
    let sev = log.severity_number.unwrap();
    vela_core::diagnostics::project(
        &mut log,
        vela_core::diagnostics::Signal::Log(sev),
        SpanProjection::Diagnostic,
        None,
        16384,
    );
    assert_eq!(log, normalize(pb.records[0].1.clone()));
    assert_eq!(log.attributes["vela.error.is_failure"], true);
}

#[test]
fn semantic_summary_and_diagnostic_serialized_budgets() {
    use serde_json::json;
    let raw = r#"{"resourceSpans":[{"scopeSpans":[{"spans":[{"traceId":"01010101010101010101010101010101","spanId":"0202020202020202","events":[{"name":"exception"}]}]}]}]}"#;
    let mut s = decode_traces_json(raw, RECEIVED)
        .unwrap()
        .spans
        .pop()
        .unwrap()
        .1;
    for i in 0..30 {
        s.attributes.insert(format!("a{i}"), "a".repeat(180).into());
    }
    for k in [
        "http.route",
        "error.type",
        "db.system",
        "server.address",
        "code.function",
    ] {
        s.attributes.insert(k.into(), "test".into());
    }
    let mut a = s.to_log_record(SpanProjection::Summary).attributes;
    let meta = a.remove("otel.span").unwrap();
    assert!(a.len() <= 16 && serde_json::to_vec(&a).unwrap().len() <= 2048);
    assert_eq!(meta["attrs_truncated"], true);
    assert_eq!(meta["parent_provenance"], "root");
    assert!(!meta.as_object().unwrap().contains_key("events"));
    assert_eq!(a["code.function"], "test");
    s.events[0]
        .attributes
        .insert("exception.stacktrace".into(), json!("a\n".repeat(9000)));
    s.events = vec![s.events[0].clone(); 3];
    s.attributes
        .insert("vela.breadcrumbs".into(), json!(vec!["x".repeat(95); 50]));
    s.status_message = Some("x".repeat(4000));
    let r = s.to_log_record(SpanProjection::Diagnostic);
    assert!(serde_json::to_vec(&r).unwrap().len() <= 16384);
    let a = r.attributes;
    let meta = &a["otel.span"];
    assert_eq!(meta["events"].as_array().unwrap().len(), 2);
    assert_eq!(meta["stack_truncated"], true);
    assert_eq!(meta["projection"], "diagnostic");
    assert!(
        serde_json::to_vec(&a["exception.stacktrace"])
            .unwrap()
            .len()
            <= 8192
    );
    assert!(serde_json::to_vec(&a["vela.breadcrumbs"]).unwrap().len() <= 3072);
}

#[test]
fn known_attributes_change_neither_points_nor_rejections() {
    use std::collections::BTreeMap;
    fn field(tag: u8, bytes: &[u8]) -> Vec<u8> {
        let mut out = vec![tag << 3 | 2];
        prost::encoding::encode_varint(bytes.len() as u64, &mut out);
        out.extend(bytes);
        out
    }
    let pair = |tag: u8, key: &str, value: &str| {
        let value = field(2, &field(1, value.as_bytes()));
        field(tag, &[field(1, key.as_bytes()), value].concat())
    };
    let time = [&[3 << 3 | 1][..], &7_000_000_000_u64.to_le_bytes()].concat();
    let number = [&[6 << 3 | 1][..], &5_u64.to_le_bytes()].concat();
    let request = |points: &[u8], data: u8| {
        let data = field(data, &[points, &[2 << 3, 2]].concat());
        let metric = field(2, &[field(1, b"m"), data].concat());
        field(1, &field(2, &metric))
    };
    // The attributes are in one run, in two runs with a repeated key, or without a key.
    let dp = |parts: &[&[u8]]| field(1, &parts.concat());
    let sum = request(
        &[
            dp(&[&pair(7, "a", "known-1"), &pair(7, "b", "2"), &time, &number]),
            dp(&[&pair(7, "a", "known-1"), &pair(7, "b", "2"), &number, &time]),
            dp(&[
                &pair(7, "a", "known-1"),
                &time,
                &pair(7, "a", "3"),
                &pair(7, "c", "4"),
                &number,
            ]),
            dp(&[&pair(7, "", "known-2"), &time, &number]),
        ]
        .concat(),
        7,
    );
    let count = [&[4 << 3 | 1][..], &0_u64.to_le_bytes()].concat();
    let histogram = request(&dp(&[&pair(9, "", "known-2"), &time, &count]), 9);

    let content = |decoded: &DecodedMetrics| {
        let points = decoded.points.iter();
        let attributes: Vec<BTreeMap<String, Value>> =
            points.map(|p| (*p.attributes).clone()).collect();
        (attributes, decoded.rejected, decoded.rejected_meta.clone())
    };
    let decode =
        |wire: &[u8], budget| decode_metrics_protobuf_with_budget(wire, 9, budget).unwrap();
    let pairs = |pairs: &[(&str, &str)]| -> BTreeMap<String, Value> {
        let pairs = pairs.iter();
        pairs.map(|(k, v)| ((*k).into(), (*v).into())).collect()
    };
    let first = content(&decode(&sum, MAX_DECODED_BYTES));
    let expected = vec![
        pairs(&[("a", "known-1"), ("b", "2")]),
        pairs(&[("a", "known-1"), ("b", "2")]),
        pairs(&[("a", "3"), ("c", "4")]),
        pairs(&[]),
    ];
    assert_eq!(first, (expected, 0, vec![]));
    let again = decode(&sum, MAX_DECODED_BYTES);
    assert_eq!(content(&again), first);
    let names: Vec<_> = again.points.iter().map(|p| p.attributes.name()).collect();
    assert!(names[0].is_some() && names[0] == names[1] && names[2].is_none());
    // A histogram keeps an empty key.
    let kept = content(&decode(&histogram, MAX_DECODED_BYTES)).0;
    assert_eq!(kept, [pairs(&[("", "known-2")])]);

    // Whatever the budget, it does not matter whether the attributes are known.
    for budget in (0..1500).step_by(7) {
        let text = format!("new-{budget:03}");
        let fresh: Vec<u8> = {
            let text = text.as_bytes();
            let mut wire = sum.clone();
            while let Some(at) = wire.windows(7).position(|w| w == b"known-1") {
                wire[at..at + 7].copy_from_slice(&text[..7]);
            }
            wire
        };
        let (known, fresh) = (decode(&sum, budget), decode(&fresh, budget));
        assert_eq!(known.points.len(), fresh.points.len(), "{budget}");
        assert_eq!(content(&known).1, content(&fresh).1, "{budget}");
        assert_eq!(content(&known).2, content(&fresh).2, "{budget}");
    }
}

/// The line of a record that was never copied must be the one that redaction and
/// projection of the record give, whatever the names and texts are.
#[test]
fn borrowed_log_lines_equal_the_projected_records() {
    use vela_core::LogEntry;
    use vela_core::diagnostics::{Projection, Signal, project};
    fn digest(bytes: &[u8]) -> [u8; 32] {
        let mut out = [0_u8; 32];
        for (i, b) in bytes.iter().enumerate() {
            out[i % 32] = out[i % 32].wrapping_mul(31).wrapping_add(*b);
        }
        out
    }
    const NAMES: [&str; 34] = [
        "a",
        "b",
        "http.route",
        "user.id",
        "request",
        "Response",
        "password",
        "api_key",
        "session.token",
        "token",
        "key",
        "name",
        "value",
        "error.type",
        "exception.type",
        "exception.message",
        "vela.exception.frames",
        "vela.error.group",
        "vela.error.is_failure",
        "otel.span",
        "error.fingerprint",
        "vela.episode_key",
        "vela.breadcrumbs",
        "breadcrumbs",
        "",
        "ключ",
        "with \"quote",
        "a.very.long.name.that.is.not.kept.in.the.table.of.known.names.at.all",
        "10.0.0.1",
        "cookie",
        "x-ip",
        "service.version",
        "eyJhbGciOiJIUzI1.eyJzdWIi.abc",
        "local_vars",
    ];
    const TEXTS: [&str; 26] = [
        "",
        "plain text",
        "GET /v1/items 200",
        "tab\tand \"quotes\" \\ \u{1}",
        "naïve ☃",
        "password=hunter2",
        "client 10.1.2.3 left",
        "10.1.2",
        "Bearer abcdefgh",
        "{\"token\":\"x\"}",
        " [1,2]",
        "{",
        "fe80::1",
        "std::io",
        "https://u:p@example.com/",
        "eyJhbGciOiJIUzI1.eyJzdWIi.abc",
        "AKIAABCDEFGHIJKLMNOP",
        "sk-0123456789abcdef0123",
        "ghp_0123456789abcdef0123456789abcdef0123",
        "span.started",
        "span.heartbeat",
        "otel.span",
        "vela.pull.gap",
        "INFO",
        "WARN",
        "ERROR",
    ];
    let mut state = 7_u64;
    let mut random = move |n: usize| {
        state = state
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1);
        (state >> 33) as usize % n
    };
    let (mut lines, mut records) = (0, 0);
    for round in 0..20_000 {
        // Mostly plain names and texts, so that some records have nothing else.
        let wild = round % 4 == 0;
        let name = |random: &mut dyn FnMut(usize) -> usize| {
            NAMES[random(if wild { NAMES.len() } else { 4 })].to_owned()
        };
        let text = |random: &mut dyn FnMut(usize) -> usize| {
            TEXTS[random(if wild { TEXTS.len() } else { 5 })].to_owned()
        };
        let time = 1_700_000_000_000_000_000 + random(1000) as u64;
        let mut record = LogRecord {
            time_unix_nano: (random(5) > 0).then_some(time),
            observed_time_unix_nano: (random(3) > 0).then_some(time + random(2) as u64),
            severity_number: (random(4) > 0).then(|| 1 + random(if wild { 24 } else { 16 }) as u8),
            severity_text: (random(2) > 0).then(|| ["INFO", "WARN", "odd"][random(3)].to_owned()),
            body: (random(6) > 0).then(|| text(&mut random).into()),
            dropped_attributes_count: random(2) as u32,
            flags: random(2) as u32,
            trace_id: (random(2) > 0).then(|| "0af7651916cd43dd8448eb211c80319c".into()),
            span_id: (random(2) > 0).then(|| "b7ad6b7169203331".into()),
            event_name: (random(4) == 0).then(|| text(&mut random)),
            ..LogRecord::default()
        };
        for _ in 0..random(6) {
            let value = match random(if wild { 9 } else { 7 }) {
                0 => true.into(),
                1 => (random(9).cast_signed() - 4).into(),
                2 => i64::MIN.into(),
                3 => 0.1.into(),
                4 => (-1e300).into(),
                7 => serde_json::json!({"password": "x", "n": [1, "10.0.0.1"]}),
                8 => serde_json::Value::Null,
                _ => text(&mut random).into(),
            };
            record.attributes.insert(name(&mut random), value);
        }
        let def = Arc::new(Definition::service("svc"));
        let wire = encode_logs_protobuf(&[(def, record)]);
        let budget = if random(8) == 0 { random(900) } else { 1 << 20 };
        let owned = decode_logs_protobuf_with_budget(&wire, RECEIVED, budget).unwrap();
        let fast = crate::decode_log_entries_protobuf(&wire, RECEIVED, budget).unwrap();
        assert_eq!(owned.rejected, fast.rejected);
        assert_eq!(owned.records.len(), fast.records.len());
        for ((def, mut record), (_, entry)) in owned.records.into_iter().zip(fast.records) {
            let line = match entry {
                LogEntry::Line(line) => line,
                LogEntry::Record(same) => {
                    assert_eq!(same, record);
                    records += 1;
                    continue;
                }
            };
            lines += 1;
            let signal = Signal::Log(record.severity_number.unwrap_or_default());
            let context = Some((&*def, digest as fn(&[u8]) -> [u8; 32]));
            project(&mut record, signal, Projection::Diagnostic, context, 16384);
            let mut expected = Vec::new();
            let span = record.write_compact_json_with_received_span(&mut expected, usize::MAX);
            assert_eq!(
                String::from_utf8_lossy(&line.line),
                String::from_utf8_lossy(&expected)
            );
            assert_eq!(Some(line.received_span.clone()), span);
            assert_eq!(line.record().unwrap(), record);
        }
    }
    assert!(lines > 12_000 && records > 2_000, "{lines} {records}");
}
