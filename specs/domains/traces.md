---
type: living
status: current
description: Define collector span selection and offline trace timeline coverage.
---

# Trace retention and correlation

### req-b20010: Trace retention modes

Trace collection defaults to `off` globally and may be overridden per stream
via `[[streams]]` (`traces.mode` and `traces.slow_threshold_ms`) resolved on
canonical `service.name` before trace selection and RED processing. In
`errors_slow`, a span independently qualifies when `status == Error`, it
carries an `exception` event or non-empty `error.type`, it matches an optional
additive CEL `keep_if` predicate, or its duration meets or exceeds the
effective slow threshold (default 1,000 ms with optional per-`SpanKind` or
per-stream overrides). Healthy, fast local-root spans are never retained
unconditionally; a non-qualifying ancestor or local root is retained only when
linked to a qualifying span in the same batch (up to four parent hops) or via a
bounded cross-batch pending-ancestor LRU keyed by `(trace_id, service_hash,
parent_span_id)` (default 64,000 entries, 60 s TTL, hard resident ceiling ≤ 4
MiB covering all cache structures). Honor OTLP `Span.flags` remote-parent bits
(`0x100` / `0x200`) to distinguish known-remote boundaries, known-local
parents, and unknown provenance. Existing `retain_if` narrows admitted spans
after qualification. This bounded selection does not buffer arbitrary full span
trees or retain unrelated siblings. `summary` retains all spans in summary
form; `full` retains all valid spans in full form, subject to storage admission
and retention limits. Cross-service traces traversing mixed trace modes report
partial/unverified `trace_completeness` honestly when any participating stream
uses selective or disabled retention.

- Verified-by: `test:rust/crates/vela-server/src/server.rs::otlp_http_ingests_protobuf_json_gzip_and_metrics_are_readable_offline`
- Verified-by: `test:rust/crates/vela-server/src/ancestors.rs::pending_capacity_expiry_refresh_and_eviction`
- Verified-by: `test:rust/crates/vela-server/src/store_manager.rs::errors_slow_exact_ancestors_boundaries_and_predicates`
- Verified-by: `test:rust/crates/vela-server/src/store_manager.rs::trace_http_retry_commits_ancestors_and_red_once`

### req-b20011: Span projection

Convert OTLP spans to log records with event name `otel.span`, span and trace
IDs, and canonical span metadata under `otel.span`: kind, status, start/end
nanoseconds, duration in milliseconds, projection tier (`summary`,
`diagnostic`, or `full`), parent provenance (`local`, `remote`, `root`, or
`unknown`), and optional parent ID, status message, and truncation counters.
Duration saturates at zero for unordered timestamps. `Summary` projection
retains at most 16 input attributes and 2 KiB of serialized attribute JSON
selected in deterministic semantic-convention priority order (`error.type`,
`exception.*`, HTTP/RPC/DB/server/code attributes before remaining keys),
reports `attrs_truncated`, and omits events and links. `Diagnostic` projection
(applied to failing and exception-bearing spans in `errors_slow`) enforces a
single 16 KiB serialized diagnostic payload cap with subordinate caps
(attributes ≤ 2 KiB, up to two `exception` events ≤ 10 KiB with cause depth ≤ 3,
frames ≤ 32, stacktrace ≤ 8 KiB, optional breadcrumbs ≤ 32 entries / ≤ 3 KiB,
metadata ≤ 1 KiB), truncates deterministically (oldest breadcrumbs, then middle
frames/stack tail, then non-priority attributes), and emits explicit
`attrs_truncated`, `stack_truncated`, and `dropped_count` markers. `Full`
projection preserves available events, links, trace state, and drop counts
subject to codec and record size limits. Pre-persistence PII/secret scrubbing
applies to every persisted copy of covered fields across `Summary`,
`Diagnostic`, and `Full` projections.

- Verified-by: `test:rust/crates/vela-otlp/src/tests.rs::decodes_traces_json_preserving_events_links_in_full_mode`
- Verified-by: `test:rust/crates/vela-otlp/src/tests.rs::projection_flags_exception_json_protobuf_parity`
- Verified-by: `test:rust/crates/vela-otlp/src/tests.rs::semantic_summary_and_diagnostic_serialized_budgets`
- Verified-by: `test:rust/crates/vela-server/src/store_manager.rs::disk_scrubs_full_diagnostic_and_independent_logs`

### req-b20012: Offline correlation

Scan local trace and log stream directories, optional additional stream directories and
optional configured sources (fallback mode) for the trace ID before applying per-stream
row limits. Deduplicate local directory identities, correlate matching spans and logs,
and present the newest bounded timeline in chronological order, spans before logs at
equal timestamps. Read canonical span metadata and legacy parent fields where canonical
metadata is absent.

- Verified-by: `test:rust/crates/vela-cli/src/trace.rs::correlates_spans_and_logs_even_among_many_unrelated_rows`
- Verified-by: `test:rust/crates/vela-cli/src/trace.rs::trace_reads_canonical_otel_span_and_legacy_parent_id_rows`

### req-b20013: Honest trace coverage

A trace or error diagnostic report must include `coverage`, `reasons`, and
`sources_tried`, and must orthogonally report `trace_completeness`
(`complete_local`, `partial`, or `unverified`) along with observed truncation
markers (`attrs_truncated`, `stack_truncated`, `dropped_count`, missing
known-local parent IDs, and remote-boundary parent IDs). CLI exit codes are
governed strictly by scan `coverage` (`0` for `complete`, `3` for `partial` or
`unverified`, `1` for `unavailable`, `2` for usage errors), matching
`req-y9r2f6`. A complete local scan with truncated stacks or selectively
retained spans exits `0` while reporting `coverage: "complete"` and
`trace_completeness: "partial"` or `"unverified"`. `trace_completeness` is
`complete_local` only when at least one local root span is present, zero
unresolved known-local parents exist, zero truncation occurred, and the scan
covers non-selective local trace retention.

- Verified-by: `test:rust/crates/vela-cli/src/trace.rs::correlates_spans_and_logs_even_among_many_unrelated_rows`
- Verified-by: `test:rust/crates/vela-cli/tests/errors.rs::trace_coverage_and_completeness_decision_table`
- Verified-by: `test:rust/crates/vela-cli/tests/errors.rs::resolved_local_parent_and_retention_gap_while_writer_is_open`
- Verified-by: `test:rust/crates/vela-cli/tests/errors.rs::configured_unverified_source_preserves_coverage_and_exit`

### req-b20014: Cross-machine hints

Report missing local parent span IDs, distinct linked trace IDs and redacted remote peer
hints where observed. A bounded additional local parent probe may resolve parents
outside the retained timeline. These are discovery hints, not proof that an upstream
service exists or is reachable.

- Verified-by: `test:rust/crates/vela-cli/src/trace.rs::trace_extracts_cross_machine_missing_parents_peers_and_linked_traces`
- Verified-by: `test:rust/crates/vela-cli/src/trace.rs::round15_trace_report_scrubs_protocol_relative_urls_and_resource_secrets`

### req-e1d001: Unified OTLP exception normalization, failure classification, and deterministic error grouping

Normalize exception evidence from both OTLP span `exception` events and OTLP
log records carrying `exception.*` attributes into `exception.type`, scrubbed
`exception.message`, bounded `exception.stacktrace`, optional versioned
`vela.exception.frames`, release metadata (`service.version`,
`vcs.ref.head.revision`, `deployment.environment.name`, `build.id`,
`debug.id`), `vela.error.is_failure`, `vela.error.group`,
`vela.error.group_version`, and `vela.error.group_confidence`. Classify
`vela.error.is_failure` using the single authoritative precedence table:
for spans, `status == Error` → `true`, `status == Ok` → `false`,
`status == Unset` + non-empty `error.type` → `true`, `status == Unset` +
`exception` event only → `false`; for logs, `severity_number >= 17` → `true`,
`< 17` → `false`.

Compute `vela.error.group` (`v1:<16-lowercase-hex>`) using truncated `SHA-256`
over canonical NUL-delimited UTF-8 inputs verified by golden vectors in
`spec/vectors/error-grouping-v1.json`:
1. Explicit override (`confidence: "override"`): non-empty `error.fingerprint`,
   else non-empty `vela.episode_key` (trimmed, ≤ 256 B);
2. Structured in-app frames (`confidence: "high"`): `service.name`,
   `exception.type`, and up to top 3 normalized in-app frames
   (`lowercase(normalized_module_or_path) + ":" + normalized_function`, without
   line/column numbers, addresses, or content hashes);
3. Fallback (`confidence: "low"`): `service.name`, `exception.type`,
   normalized operation/route, and normalized message template (UUIDs →
   `<uuid>`, hex → `<hex>`, quoted strings → `<str>`, numbers → `<num>`,
   collapsed ASCII whitespace, ≤ 256 B).
Never hash release or environment into the group key. Apply pre-persistence
PII/secret scrubbing to every persisted copy of exception messages, stack
paths, status messages, log bodies, attributes, and breadcrumbs before
serialization.

- Verified-by: `test:rust/crates/vela-core/src/diagnostics/mod.rs::failure_precedence_and_recursive_scrubbing`
- Verified-by: `test:rust/crates/vela-core/src/diagnostics/mod.rs::exception_log_limits_and_truncation_order`
- Verified-by: `test:rust/crates/vela-core/src/diagnostics/mod.rs::scrub_preserves_symbols_and_redacts_addresses_and_jwts`
- Verified-by: `test:rust/crates/vela-core/src/diagnostics/mod.rs::service_slugs_keep_legacy_redaction_rules`
- Verified-by: `test:rust/crates/vela-server/src/store_manager.rs::grouping_v1_golden_vectors`
- Verified-by: `test:rust/crates/vela-server/src/store_manager.rs::error_logs_keep_body_and_plain_attributes_on_disk`

### req-e1d002: Pre-drop low-cardinality span RED metrics

When `signals.traces.red_metrics.enabled` is true, aggregate valid incoming
OTLP spans asynchronously before `errors_slow` policy drops into
`raw-metrics-v1` CLB2 metrics under canonical synthetic identity
`resource = { "service.name": <service> }` and
`scope = { "name": "vela.span_red", "version": "1" }`. Emit monotonic
`Cumulative` `Sum` (`i64`) `vela_span_calls_total` and `Cumulative` explicit
`Histogram` `vela_span_duration_seconds` with fixed bucket bounds
`[0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0]` seconds,
anchored to collector process start time and flushed on a monotonic bounded
interval (default `15 s`) and graceful shutdown. Restrict labels strictly to
`{service, span_name, kind, status}`; never admit `trace_id`,
`vela.error.group`, `user.id`, raw URLs, or `exception.message` as metric
labels. Count both metric identities (2 series per tuple), reserve overflow
capacity (`span_name = "__other__"` across bounded `(kind, status)` pairs)
before admitting ordinary tuples, enforce per-service (default `2,000`),
global series (`16,000`), global service (`64`, folding excess to
`service = "__other__"`), and accumulator RAM (≤ 4 MiB, including at most one
recent failing `[u8; 16]` `trace_id` exemplar per admitted failing tuple) caps
prior to allocation. Record overflow drops and flush failures in `/stats` and
the raw-metrics loss ledger without altering `/v1/traces` HTTP acknowledgment.

- Verified-by: `test:rust/crates/vela-server/src/red.rs::red_preserves_http_operations_and_folds_raw_urls`
- Verified-by: `test:rust/crates/vela-server/src/red.rs::red_storm_reserves_pairs_and_bounds_services_and_exemplars`
- Verified-by: `test:rust/crates/vela-server/src/red.rs::red_rate_and_histogram_quantile_across_reset`
- Verified-by: `test:rust/crates/vela-server/src/server.rs::red_timer_overflow_ack_and_shutdown_flush`
- Verified-by: `test:rust/crates/vela-server/src/store_manager.rs::red_pre_drop_raw_identity_monotonic_restart_and_fault`

### req-e1d003: Offline error diagnostics CLI and AI incident packets

Provide lock-free offline subcommands `vela errors top`,
`vela errors show <group>`, and
`vela errors compare --release <A> --against <B>` operating directly over
LogFs streams (and optional CLB2 RED series when available) without creating a
persistent issue-tracker state machine. Enforce bounded admission (`1,024`
distinct groups in deterministic scan order, `32` distinct releases per group),
continue counting admitted groups after the cap, and emit `omitted_groups`,
`omitted_records`, and `coverage: "partial"` (CLI exit `3`) with explicit
admission reasons whenever any group or release is omitted. `vela errors show`
emits a versioned, bounded JSON incident packet (`contracts/`) containing group
summary, release distribution, `first_observed` / `first_observed_release`
(scoped explicitly to retained history), a scrubbed representative exception
with bounded frames and breadcrumbs, correlated trace timeline and surrounding
same-trace logs, optional RED baseline delta, untrusted-telemetry framing
metadata, and orthogonal `coverage` and `trace_completeness` fields.

- Verified-by: `test:rust/crates/vela-cli/src/errors.rs::representative_bounds_versioned_frames_and_recent_breadcrumbs`
- Verified-by: `test:rust/crates/vela-cli/tests/errors.rs::top_and_show_validate_schema_and_scrub_correlated_evidence`
- Verified-by: `test:rust/crates/vela-cli/tests/errors.rs::storm_admission_keeps_counting_and_exits_partial`
- Verified-by: `test:rust/crates/vela-cli/tests/errors.rs::compare_retained_release_counts_and_top_limit`
- Verified-by: `test:rust/crates/vela-cli/tests/errors.rs::unavailable_and_usage_exits`
- Verified-by: `test:rust/crates/vela-cli/tests/errors.rs::show_reads_raw_red_rate_ratio_and_latency_deltas`
- Verified-by: `test:rust/crates/vela-cli/tests/errors.rs::show_first_error_after_observation_preserves_scan_and_ratio_jump`
- Verified-by: `test:rust/crates/vela-cli/tests/errors.rs::show_red_loss_and_silence_are_local_to_enrichment`
- Verified-by: `test:rust/crates/vela-cli/tests/errors.rs::mixed_sources_fallback_counts_once_and_correlates_only_the_winner`

### req-a1s001: Domain-neutral running-span lifecycle conventions

Enable observing long-running or crashed executions before OTel span export
without misclassifying healthy dropped spans or incomplete scans:
- Recognize domain-neutral lifecycle log/event records carrying event names
  `span.started` and `span.heartbeat` correlated with `(trace_id, span_id)`
  (and optional `parent_span_id`, `span.name`, `span.kind`, and
  `span.heartbeat_ttl_ms`), plus optional lightweight `span.ended` markers
  persisted by the collector before `errors_slow` policy drops a healthy span
  that had lifecycle correlation.
- Derive explicit four-state per-span lifecycle status in `vela trace` and
  `QueryV1` `trace` responses using deterministic evaluation watermark
  `eval_ms = min(now_ms, to_ms)` (or `as_of_ms` when `to_ms` is absent) and
  bounded abandonment TTL (per-span `span.heartbeat_ttl_ms` clamped to
  `[1_000 ms, 86_400_000 ms]`, else query/default `300_000 ms`):
  - `ended`: a terminal `otel.span` record or `span.ended` marker is present
    for `(trace_id, span_id)`.
  - `open`: `span.started` or `span.heartbeat` is present with no terminal
    record, and `eval_ms.saturating_sub(last_lifecycle_ms) <= ttl_ms`.
  - `abandoned`: `span.started` or `span.heartbeat` is present with no terminal
    record, `eval_ms.saturating_sub(last_lifecycle_ms) > ttl_ms`, **and**
    terminal retention is provable (trace retention mode is `full` or `summary`
    or `span.ended` markers are enabled) with `coverage == complete` and no
    truncation/unscanned trace pages.
  - `unknown`: `span.started` or `span.heartbeat` is present with no terminal
    record past `ttl_ms`, but trace retention mode is `off` or `errors_slow`
    without `span.ended` markers, or scan coverage is `partial`/`unverified`,
    or truncation/pagination left terminal spans unscanned.
- Keep lifecycle status strictly orthogonal to scan `coverage` and
  `trace_completeness`.

- Verified-by: `test:rust/crates/vela-server/src/store_manager.rs::errors_slow_terminal_marker_survives_policy_drop`
- Verified-by: `test:rust/crates/vela-query/src/trace.rs::lifecycle_requires_proof_and_complete_coverage`
- Verified-by: `test:rust/crates/vela-cli/tests/errors.rs::trace_coverage_and_completeness_decision_table`
