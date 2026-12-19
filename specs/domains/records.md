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

- Verified-by: `test:rust/crates/vela-core/src/attr.rs::values_serialize_per_the_data_model`
- Verified-by: `test:rust/crates/vela-otlp/src/tests.rs::round_trips_logs_and_metrics_protobuf_preserving_types`

### req-3k7n5w: Record and definition lines

A stored log record carries required local receive time
(`received_unix_nano`, kept monotonic by the store owner) and optional
source/observed times, severity number/text, body, attributes, dropped
attribute count, flags, trace/span IDs and event name. A `res` reference
resolves against a preceding file-local `{"vela_def":"res","id":...}`
definition containing resource and instrumentation scope (including schema URLs
when present); readers retain read-only classification of legacy
`{"clio_def":"res",...}` definitions until Phase E retires JSONL storage so
pre-existing segments never misclassify definitions as records. Definitions are
re-emitted on rotation; they are not query records.

- Verified-by: `test:rust/crates/vela-fs/src/tests.rs::files_hold_definition_lines_and_records`
- Verified-by: `test:rust/crates/vela-fs/src/tests.rs::definitions_are_reemitted_per_file_after_rotation_and_reuse`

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

- Verified-by: `test:rust/crates/vela-core/src/record.rs::decodes_definitions_and_records_into_query_rows`

### req-9x5m2c: Legacy compatibility

Readers accept legacy rows alongside definition and record lines.
The [legacy schema](../../contracts/legacy-row.json) requires ts_ms, level,
service and msg; id, code, trace_id and fields are optional. Legacy ingest
maps fields into attributes, id and code into `legacy.id` and
`legacy.code`, and service into a resource definition. The projection
restores string legacy id/code into their Row slots. New writes use records,
not the old row-only storage format.

- Verified-by: `test:rust/crates/vela-core/src/record.rs::legacy_row_round_trip_keeps_fields_and_code`
- Verified-by: `test:rust/crates/vela-fs/src/tests.rs::legacy_rows_and_records_mix_in_one_file`

### req-6k4v8n: Legacy row length validation

Validate a nonblank service of at most 128 Unicode characters and optional
id, code and trace_id of at most 128 characters each; absent, null and empty
optional values are allowed. Keep the declared legacy schema bounds aligned
with explicit Row validation.

- Verified-by: `test:rust/crates/vela-core/src/lib.rs::legacy_row_length_bounds_match_schema`

### req-a0f001: Credential-scoped scrubbing, non-leaking redaction provenance, and scoped tolerant reader

Scope pre-persistence scrubbing in `vela-core::diagnostics` so credential
detection targets actual secret/credential keys and patterns without deleting
or corrupting benign observability attributes or code text, and without
persisting removed secret key names:
- Distinguish credential token keys (such as `access_token`, `refresh_token`,
  `id_token`, `auth_token`, `bearer_token`, `session_token`, `csrf_token`,
  `api_token`, `oauth_token`, or bare `token`) from metric/accounting token
  attributes (such as `*.token_count.*`, `*.tokens`, `gen_ai.token.*`,
  `gen_ai.usage.*`, `llm.token_count.*`), preserving benign attributes intact
  verified by GenAI and OpenInference golden vectors.
- Avoid matching arbitrary code identifiers such as `const vars = ...` as
  local-variable dumps, and preserve raw JSON string bytes verbatim (including
  key order) whenever recursive scrubbing makes no modification.
- Record bounded structured redaction provenance
  (`redaction: { policy_version, removed_keys, removed_keys_overflow,
  rewritten_values }`) whenever scrubbing removes keys or rewrites values on a
  stored record, reflecting redaction honestly in completeness/diagnostic
  metadata so fidelity is explicitly defined as lossless relative to the stored
  record. Whenever a removed key name itself matches `SECRET` or is altered by
  `scrub_text`, record the fixed literal placeholder `"[redacted_key]"` rather
  than the raw key name. Cap `removed_keys` at 16 entries and 512 total UTF-8
  bytes per record, counting excess removals in `removed_keys_overflow`.
- Classify unknown future `vela_def` kinds as `Line::UnknownKind` in
  `vela-core::record::classify` while continuing to classify malformed `"res"`
  or `"epoch"` definitions as corrupt (`None`). Apply tolerant skipping of
  `Line::UnknownKind` strictly in LogFs (`vela-fs`) readers; preserve
  `parse_foreign` fallback in `vela-sources::file` for foreign NDJSON files.

- Verified-by: `test:rust/crates/vela-core/src/diagnostics/mod.rs::gen_ai_openinference_golden`
- Verified-by: `test:rust/crates/vela-core/src/diagnostics/scan.rs::quick_scan_never_hides_a_rule`
- Verified-by: `test:rust/crates/vela-core/src/record.rs::legacy_rows_mentioning_record_names_stay_legacy_and_unknown_defs_are_ignored`
- Verified-by: `test:rust/crates/vela-fs/src/tests.rs::committed_epoch_positions_survive_sealing_and_unknown_kinds`
- Verified-by: `test:rust/crates/vela-sources/src/file.rs::reads_legacy_record_and_mapped_lines_and_counts_bad_ones`

### req-a1r001: Canonical store `node_id`, on-disk epoch markers, immutable origin identity, and projected canonical `records` read path

Persist a canonical store-level `<data_dir>/node-id` in retained
`vela-fs/src/node_id.rs` (proactively initialized by `vela serve` and
`vela maintain`, and read lock-free via `vela_fs::node_id::resolve(data_dir)`
without tenant subdirectories across restarts, target aliases, and compaction),
persist durable stream-owner epoch markers, assign an immutable domain-neutral
origin identity on append, and expose a bounded canonical `records` read path:
- On stream open, reopen, rotation, or rollback in `vela_fs`, persist a
  file-local epoch marker `{"vela_def":"epoch","epoch":"<32-hex>",
  "start_ordinal":<u64>}` (retaining read-only `clio_def` epoch classification
  until Phase E retires JSONL) before appending records so every appended
  record has a stable on-disk `(epoch, generation, ordinal)` that never changes
  across restarts or generation reopens. Form `OriginId { node_id, stream_id,
  epoch, generation, ordinal }` at local/federated read boundaries using the
  canonical `<data_dir>/node-id`. Legacy records without a preceding `"epoch"`
  marker always omit `origin`. Treat producer `log.record.uid` strictly as a
  deduplication hint; identify spans by `(trace_id, span_id)` and surface
  duplicate span-ID collisions explicitly in conflicts rather than silently
  overwriting.
- Implement `OperationV1::Records` in `vela_core`, `vela_query`, `vela-cli`,
  and the 5-tool read-only `vela_mcp` (`vela_query` + `vela_describe` compact
  stub, keeping strictly 5 tools) to stream canonical stored records in
  deterministic total order `(effective_ts_ns, node_id, stream_id, generation,
  ordinal)` with resolved `Definition` (`resource`, `scope`, schema URLs),
  `OriginId`, typed structured `body`, typed `attributes`, bounded `redaction`
  provenance, always-decimal-string 64-bit fixed fields (`time_unix_nano`,
  `observed_unix_nano`, `received_unix_nano`, `origin.generation`,
  `origin.ordinal`), tagged big-integer values (`{"@t":"i64","v":"..."}` /
  `{"@t":"u64","v":"..."}`), optional bounded `--filter` predicates
  (`req-4c8n6p`, with exact `i128` integer comparisons on `origin.*`,
  `*_unix_nano`, and tagged integer paths, plus `redaction.redacted`),
  $O(1)$ per-target bounded `ResultV1.next.cursor` pagination (`<= 2 KiB`,
  negotiated via `records_cursor_v1`, encoding cursor-excluded `query_hash`,
  keyset position, monotonic `as_of_received_ns` record predicate, and
  per-target `(canonical node_id, pruned_through_ms)` watermarks — returning
  `cursor_expired` on pruned generations, `incompatible_peer` on peers lacking
  `records_cursor_v1`, or typed errors on target membership change / overflow
  so late inserts never drift across pages even at 5,000+ streams), strict
  `max_rows` / `max_bytes` ceilings, and `telemetry_untrusted: true`.
- Support unambiguous, token-saving projection on `OperationV1::Records`:
  - `select`: optional bounded allowlist of at most **32** projected paths
    (each at most **128 bytes**), supporting exact paths (`origin`,
    `time_unix_nano`, `observed_unix_nano`, `received_unix_nano`, `event_name`,
    `trace_id`, `span_id`, `severity`, `body`, `definition`, `redaction`,
    `attributes.<key>`, `resource.<key>`, `scope.<key>`) and single trailing
    prefix globs (`attributes.<prefix>.*`, `resource.<prefix>.*`,
    `scope.<prefix>.*`), rejecting arbitrary wildcards or dynamic expressions.
    Resolve dotted paths with **literal dotted key first** (e.g.
    `attributes["a.b"]`), falling back to nested map traversal only if absent.
  - `include_body` and `include_definition`: optional explicit booleans
    defaulting to `true` when `select` is omitted and `false` when `select` is
    provided unless selected; contradictory combinations (e.g., `"body"` in
    `select` with `include_body: false`, or `"definition"`/`"resource.*"`/
    `"scope.*"` in `select` with `include_definition: false`) MUST fail
    validation (`invalid_argument`).
  - Under `encoding: "objects"`, always retain non-empty `redaction` provenance
    even when narrowed by `select`.
  - Under `encoding: "rows"`, enforce matching column bounds (up to 32 columns,
    <= 128-byte column names, aligned across native `vela_core` and `vela_wasm`),
    map each trailing prefix glob to **one stable JSON-object column** named
    literally after the glob pattern, and **always include** the `redaction`
    column (`null` when unredacted) so columnar schemas stay identical across
    paginated pages.
- Preserve `req-v8d2j4` legacy `Row` projection unchanged for existing `logs`
  and `aggregate` paths until Phase E replaces the storage and scan layer.

- Verified-by: `test:rust/crates/vela-fs/src/tests.rs::committed_epoch_positions_survive_sealing_and_unknown_kinds`
- Verified-by: `test:rust/crates/vela-query/src/pages.rs::records_exact_projection_reopen_and_expiration`
- Verified-by: `test:rust/crates/vela-query/src/pages.rs::federated_pages_keep_global_order`
- Verified-by: `test:rust/crates/vela-core/src/protocol.rs::records_projection_validation`
- Verified-by: `test:rust/crates/vela-mcp/src/lib.rs::mcp_exposes_five_readonly_tools_and_enforces_discovery_size_caps`
- Verified-by: `test:rust/crates/vela-mcp/src/lib.rs::mcp_query_evidence_and_columnar_rows_scrub_and_bound_outputs`
- Verified-by: `check:check-edge`

### req-c7m2e4: Compact record encoding

A stored record line may be compact: it replaces `received_unix_nano` with
`"vela_c":[<received_unix_nano>,<mask>]`, whose bits name the fields the
writer omitted, plus the rewrite count of an omitted redaction. Omit only a field whose value equals its derivation from
the rest of the line: a span's `start_unix_nano` (from `time_unix_nano`),
`observed_time_unix_nano` (from the span end or, for logs,
`time_unix_nano`, only when `time_unix_nano` is present and not zero), `duration_ms`
(from both ends), `event_name` `otel.span`, the span defaults
`attrs_truncated`, `stack_truncated`, `dropped_count` and `projection`, a
canonical `severity_text`, and default redaction provenance. Keep the full
line unless the restored record equals the original in every field.
Restore compact lines before any filter, projection, export, receipt or
repair, including in byte-level classification, row views, timestamp
scanning and prefilters; a prefilter skips a compact line only when its
needle cannot occur in a restored field. Full and compact lines may share a
file. Older readers must find compact lines unreadable rather than parse
them.

- Verified-by: `test:rust/crates/vela-fs/src/tests.rs::compact_records_read_as_full_records`
- Verified-by: `test:rust/crates/vela-fs/src/tests.rs::compact_and_full_lines_share_a_file`
- Verified-by: `test:rust/crates/vela-fs/src/tests.rs::absent_fields_stay_absent_in_compact_lines`
- Verified-by: `test:rust/crates/vela-fs/src/tests.rs::block_and_reverse_reads_restore_compact_lines`
- Verified-by: `test:rust/crates/vela-fs/src/prefilter.rs::needles_in_restored_fields_are_not_skipped`
