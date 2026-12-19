---
type: domain
status: accepted
description: OTLP HTTP signal ingestion, budgets, and acknowledgment semantics.
---

# OTLP ingress

### req-c7w4p9: HTTP encodings

Accept POST requests at /v1/logs, /v1/metrics and /v1/traces using
`application/x-protobuf` (default) or `application/json`, with identity
or gzip content encoding. Unsupported media or encodings return 415.
Malformed payloads return 400; valid requests may reject individual
invalid items while preserving valid siblings.

- Verified-by: `test:rust/crates/vela-server/src/server.rs::otlp_http_ingests_protobuf_json_gzip_and_metrics_are_readable_offline`
- Verified-by: `test:rust/crates/vela-otlp/src/tests.rs::rejects_malformed_records_but_keeps_siblings`

### req-k9v2m6: Signals

Decode logs into records with resource/scope definitions, normalizing OTLP
`exception.*` log attributes into Vela's unified error diagnostic fields under
the same subordinate size caps and pre-persistence scrubbing rules as span
diagnostics. Metrics decode gauges and delta or cumulative sums, explicit and
exponential histograms to raw samples in both encodings. Preserve integer
precision and `NO_RECORDED_VALUE` as a stale marker. Reject missing or invalid
required temporality per point and identify supported kinds in diagnostics.
Unsupported summaries are rejected. Trace spans preserve correlation IDs and
`Span.flags` provenance, with retention controlled by trace mode: `off`,
`errors_slow`, `summary`, or `full`. `off` (default) discards by policy;
`errors_slow` retains qualifying spans and linked same-batch or pending-ancestor
LRU ancestors using `Diagnostic` projection for failing/exception spans and
`Summary` projection for non-failing context spans. When opt-in `red_metrics`
is enabled (requiring `signals.metrics.enabled = true` and
`signals.traces.mode != "off"`), aggregate valid spans into bounded
low-cardinality RED raw metrics asynchronously before policy drop without
altering `/v1/traces` HTTP acknowledgment semantics. `summary` retains all
spans in semantic-priority summary form and `full` retains events and links.

- Verified-by: `test:rust/crates/vela-otlp/src/tests.rs::round_trips_logs_and_metrics_protobuf_preserving_types`
- Verified-by: `test:rust/crates/vela-otlp/src/tests.rs::json_summary_rejected_and_malformed_datapoints_fail`
- Verified-by: `test:rust/crates/vela-otlp/src/tests.rs::decodes_traces_json_preserving_events_links_in_full_mode`
- Verified-by: `test:rust/crates/vela-otlp/src/tests.rs::native_metric_vector_json_protobuf_and_invalid_temporality`
- Verified-by: `test:rust/crates/vela-server/src/store_manager.rs::unsupported_metric_diagnostic_lists_supported_histograms`
- Verified-by: `test:rust/crates/vela-otlp/src/tests.rs::projection_flags_exception_json_protobuf_parity`
- Verified-by: `test:rust/crates/vela-server/src/server.rs::red_timer_overflow_ack_and_shutdown_flush`

### req-2f8h5s: Bounded ingestion

Enforce configured wire body cap (default 4 MiB, validated range 1 KiB to
64 MiB), including streaming bodies. Gzip expansion is capped at the
smaller of four times the configured cap and 16 MiB. Decoding has a
per-request memory budget capped at 16 MiB, item cap of 10,000 and
nesting limits. The budget must hold ordinary records with short attributes
in every encoding, so that such a batch is not partly rejected. Reserve aggregate in-flight memory before collection;
over-budget bodies/decoded payloads return 413, and a body read timeout
returns 408. Decode and ingest work runs off the asynchronous runtime.

- Verified-by: `test:rust/crates/vela-otlp/src/tests.rs::bounded_json_rejects_amplification_before_tree_build`
- Verified-by: `test:rust/crates/vela-server/src/server.rs::uncompressed_protobuf_logs_with_short_attributes_are_not_rejected`

### req-t5b8j3: Retryable overload and pre-commit failure

Return HTTP 503 with OTLP UNAVAILABLE status and Retry-After for retryable
overload (including unavailable in-flight memory or shutdown) and full
local storage failure with no accepted updates, or explicitly retryable
pre-commit storage failure. This is not HTTP 429. Error responses use
google.rpc.Status in the request encoding where the OTLP handler responds.

### req-7m3q6v: Acknowledge local outcomes

Successful requests return HTTP 200 (empty Protobuf response or JSON
object). Intentional trace-policy drops are counted separately from
rejections. Partial success returns HTTP 200 with signal-specific rejected
counts and error message, including decode and ingest rejections; JSON
int64 counts are decimal strings. A partial success is not a request to
retry the batch. If a storage durability failure occurs after an update
has become visible, the explicit nonretryable storage failure path returns
500 INTERNAL rather than retryable 503, avoiding replay of committed metric
deltas. This is not an exactly-once guarantee or per-request fsync guarantee.

For raw metrics wait for WAL append visibility honoring the configured
`sync_interval` (default `"1s"` grouped `fdatasync`; `"0s"` forces strict
per-batch durable publication before acknowledging accepted points) and
expose `synced_through` durability progress alongside `power_loss_gap`
detection on unclean restart. Allow bounded group commit. Classify uncertain
post-visibility publication as nonretryable (HTTP 500). Keep log sync proof
separate.

For a fully accepted single-stream log batch on the pull socket return
an additive `Vela-Log-Position` HTTP header carrying stream, epoch,
generation and exclusive end byte. Bind it to that append under writer
serialization. Preserve standard response bodies. Withhold receipts on
overflow routing, partial success, rejection or uncertain append.

Expose per-stream `synced_through` positions in GET `/stats` under
`storage`, bounded by stream admission and without journal contents.
Report counters and watermarks live. Serve disk totals from an earlier scan
of bounded age, so polling for proof never waits on or repeats a store scan.
A puller or fetcher may advance a checkpoint or retire an upstream
object only after full acceptance and a matching stream and epoch
watermark at or beyond every associated receipt. Missing, malformed,
stale or incomparable proof blocks retirement. Poll with bounded
backoff and deadline. Neither HTTP 200 alone nor remote delivery proves
sync. Retention can still expire previously durable data.

- Verified-by: `test:rust/crates/vela-server/src/server.rs::round14_empty_logs_json_string_partial_success_and_decode_drop_stats`
- Verified-by: `test:rust/crates/vela-server/src/server.rs::pull_unix_socket_emits_log_position_receipt_and_stats_synced_through`
- Verified-by: `test:rust/crates/vela-cli/tests/pull.rs::unread_body_503_honors_retry_after_despite_connection_reset`
- Verified-by: `test:rust/crates/vela-server/src/server.rs::log_sync_receipt_vector_matches_openapi_and_parser`
- Verified-by: `test:rust/crates/vela-server/src/store_manager.rs::stream_sync_position_validates_deserialization_and_covers`
- Verified-by: `test:rust/crates/vela-cli/src/pull/transport.rs::ambiguous_http_responses_never_confirm_acceptance`
- Verified-by: `test:rust/crates/vela-server/src/server.rs::metric_http_retryability_matches_publication_state`
- Verified-by: `test:rust/crates/vela-cli/tests/pull.rs::retry_then_wait_for_same_epoch_and_crash_before_checkpoint`

### req-p2d001: Scrape translation and evidence

Use stable target labels and identify each run by scrape timestamp.
Never create a label value per run. Reject reserved synthetic
collisions. Map counters to monotonic cumulative sums and gauges to
gauges. Group classic `_bucket{le}` by family, timestamp and remaining
labels. Require unique increasing bounds, nondecreasing cumulative
integer counts and terminal `+Inf` equal to `_count`. Difference adjacent
counts from zero, retain matching `_sum` when present and emit one
cumulative explicit histogram. Reject inconsistent families atomically.

Emit per-run `up` (1 on successful scrape, 0 on failure),
`scrape_duration_seconds`, `scrape_samples_scraped` (before assembly)
and `scrape_series_added` (new identities since last complete run).
Send stale markers for disappeared series on success and all prior
active series on failure. Bound and checkpoint membership privately.
Record expected ticks and terminal run outcome via standard metric
points. Establish complete membership only after all data and marker
batches succeed and the completion point commits. Missing completion,
lost state, partial acceptance, cap hits and skipped runs are gaps.
Keep observed target failure queryable even when payload coverage fails.
- Verified-by: `test:rust/crates/vela-cli/src/pull/exposition.rs::malformed_or_incomplete_families_fail_the_scrape`
- Verified-by: `test:rust/crates/vela-cli/src/pull/exposition.rs::interleaved_histograms_group_by_timestamp_and_labels`
- Verified-by: `test:rust/crates/vela-cli/tests/pull.rs::scrape_restart_disappearance_and_failure_offline`
- Verified-by: `test:rust/crates/vela-cli/tests/pull.rs::metric_retry_after_then_partial_does_not_commit_membership`
