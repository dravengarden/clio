---
type: domain
status: accepted
description: OpenTelemetry record representation and legacy query projection.
---

# Records and values

### req-b6p2x7: Natural JSON values

Store OTLP values as JSON strings, signed 64-bit integers, finite numbers,
booleans, arrays and key/value objects. Bytes use
`{"@t":"bytes","v":"<base64>"}`; non-finite floats use
`{"@t":"f64","v":"NaN"}` (also Infinity and -Infinity). OTLP key/value lists
containing the reserved tag key use the tagged `kvlist` representation
rather than being confused with scalar tags. Attribute maps use keys as
JSON object members. The Rust typed attribute helper supports a narrower
closed value set than arbitrary OTLP AnyValue objects.

- Verified-by: `test:rust/crates/clio-core/src/attr.rs::values_serialize_per_the_data_model`
- Verified-by: `test:rust/crates/clio-otlp/src/tests.rs::round_trips_logs_and_metrics_protobuf_preserving_types`

### req-3k7n5w: Record and definition lines

A stored log record carries required local receive time
(`received_unix_nano`) and optional source/observed times, severity
number/text, body, attributes, dropped attribute count, flags, trace/span
IDs and event name. A `res` reference resolves against a preceding
file-local `{"clio_def":"res","id":...}` definition containing resource and
instrumentation scope (including schema URLs when present). Definitions
are re-emitted on rotation; they are not query records.

- Verified-by: `test:rust/crates/clio-fs/src/tests.rs::files_hold_definition_lines_and_records`
- Verified-by: `test:rust/crates/clio-fs/src/tests.rs::definitions_are_reemitted_per_file_after_rotation_and_reuse`

### req-v8d2j4: Query projection

Project to a legacy-shaped Row for filters and aggregation:

- Effective time is the first nonzero source time, then observed time,
  otherwise receive time, converted from nanoseconds to milliseconds.
- Positive severity numbers map in bands of four (1–4 trace, 5–8 debug,
  9–12 info, 13–16 warning, 17–20 error, 21 and above critical).
  Otherwise use recognized severity text, falling back to info.
- Service comes from the definition's nonblank `service.name`, otherwise
  `unknown`. String bodies become messages directly; other bodies become
  JSON text; absent bodies become empty messages.
- Attributes become fields; resource attributes except service.name and
  scope name/version are exposed as authoritative `resource.*` and
  `scope.*` fields. Canonical span ID takes precedence over an application
  field of the same name. Trace ID remains a top-level Row field.
- Event name supplies the code unless a legacy code is present, and
  supplies an event_name field if not already present.

- Verified-by: `test:rust/crates/clio-core/src/record.rs::decodes_definitions_and_records_into_query_rows`

### req-9x5m2c: Legacy compatibility

Readers accept legacy rows alongside definition and record lines.
The [legacy schema](../../contracts/legacy-row.json) requires ts_ms, level,
service and msg; id, code, trace_id and fields are optional. Legacy ingest
maps fields into attributes, id and code into `legacy.id` and
`legacy.code`, and service into a resource definition. The projection
restores string legacy id/code into their Row slots. New writes use records,
not the old row-only storage format.

- Verified-by: `test:rust/crates/clio-core/src/record.rs::legacy_row_round_trip_keeps_fields_and_code`
- Verified-by: `test:rust/crates/clio-fs/src/tests.rs::legacy_rows_and_records_mix_in_one_file`

### req-6k4v8n: Legacy row length validation

Validate a nonblank service of at most 128 Unicode characters and optional
id, code and trace_id of at most 128 characters each; absent, null and empty
optional values are allowed. Keep the declared legacy schema bounds aligned
with explicit Row validation.

- Verified-by: `test:rust/crates/clio-core/src/lib.rs::legacy_row_length_bounds_match_schema`
