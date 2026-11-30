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
