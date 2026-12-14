---
type: living
status: current
description: Define collector span selection and offline trace timeline coverage.
---

# Trace retention and correlation

### req-b20010: Trace retention modes

Trace collection defaults to `off`. In `errors_slow`, a span independently
qualifies when `status == Error`, it carries an `exception` event or non-empty
`error.type`, it matches an optional additive CEL `keep_if` predicate, or its
duration meets or exceeds the configured slow threshold (default 1,000 ms with
optional per-`SpanKind` overrides). Healthy, fast local-root spans are never
retained unconditionally; a non-qualifying ancestor or local root is retained
only when linked to a qualifying span in the same batch (up to four parent
hops) or via a bounded cross-batch pending-ancestor LRU keyed by
`(trace_id, service_hash, parent_span_id)` (default 64,000 entries, 60 s TTL,
hard resident ceiling ≤ 4 MiB covering all cache structures). Honor OTLP
`Span.flags` remote-parent bits (`0x100` / `0x200`) to distinguish known-remote
boundaries, known-local parents, and unknown provenance. Existing `retain_if`
narrows admitted spans after qualification. This bounded selection does not
buffer arbitrary full span trees or retain unrelated siblings. `summary`
retains all spans in summary form; `full` retains all valid spans in full form,
subject to storage admission and retention limits.

- Verified-by: `test:rust/crates/clio-server/src/server.rs::otlp_http_ingests_protobuf_json_gzip_and_metrics_are_readable_offline`
- Verified-by: manual:Add unit and integration tests covering fast healthy root drop preservation, `Unset` status with `exception` event or `error.type`, OTLP `Span.flags` remote vs local vs unknown parent provenance, same-batch 4-hop ancestor recovery, cross-batch `(trace_id, service_hash, parent_span_id)` pending-ancestor LRU without sibling retention, per-kind slow thresholds, and additive `keep_if`.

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

- Verified-by: `test:rust/crates/clio-otlp/src/tests.rs::decodes_traces_json_preserving_events_links_in_full_mode`
- Verified-by: manual:Add JSON/Protobuf parity tests verifying semantic-convention attribute priority, 16 KiB `Diagnostic` payload and subordinate truncation order, parent provenance flags, and complete on-disk scrubbing across normalized fields and raw `Full`/`Diagnostic` event copies.

### req-b20012: Offline correlation

Scan local trace and log stream directories, optional additional stream directories and
optional configured sources (fallback mode) for the trace ID before applying per-stream
row limits. Deduplicate local directory identities, correlate matching spans and logs,
and present the newest bounded timeline in chronological order, spans before logs at
equal timestamps. Read canonical span metadata and legacy parent fields where canonical
metadata is absent.

- Verified-by: `test:rust/crates/clio-cli/src/trace.rs::correlates_spans_and_logs_even_among_many_unrelated_rows`
- Verified-by: `test:rust/crates/clio-cli/src/trace.rs::trace_reads_canonical_otel_span_and_legacy_parent_id_rows`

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

- Verified-by: `test:rust/crates/clio-cli/src/trace.rs::correlates_spans_and_logs_even_among_many_unrelated_rows`
- Verified-by: manual:Add CLI tests validating the orthogonal `coverage` vs `trace_completeness` decision table across complete-with-truncation (`exit 0`), unresolved known-local parent, known-remote boundary, log-only/legacy (`unverified`), and admission-capped (`coverage: "partial"`, `exit 3`) cases.

### req-b20014: Cross-machine hints

Report missing local parent span IDs, distinct linked trace IDs and redacted remote peer
hints where observed. A bounded additional local parent probe may resolve parents
outside the retained timeline. These are discovery hints, not proof that an upstream
service exists or is reachable.

- Verified-by: `test:rust/crates/clio-cli/src/trace.rs::trace_extracts_cross_machine_missing_parents_peers_and_linked_traces`
- Verified-by: `test:rust/crates/clio-cli/src/trace.rs::round15_trace_report_scrubs_protocol_relative_urls_and_resource_secrets`

### req-e1d001: Unified OTLP exception normalization, failure classification, and deterministic error grouping

Normalize exception evidence from both OTLP span `exception` events and OTLP
log records carrying `exception.*` attributes into `exception.type`, scrubbed
`exception.message`, bounded `exception.stacktrace`, optional versioned
`clio.exception.frames`, release metadata (`service.version`,
`vcs.ref.head.revision`, `deployment.environment.name`, `build.id`,
`debug.id`), `clio.error.is_failure`, `clio.error.group`,
`clio.error.group_version`, and `clio.error.group_confidence`. Classify
`clio.error.is_failure` using the single authoritative precedence table:
for spans, `status == Error` → `true`, `status == Ok` → `false`,
`status == Unset` + non-empty `error.type` → `true`, `status == Unset` +
`exception` event only → `false`; for logs, `severity_number >= 17` → `true`,
`< 17` → `false`.

Compute `clio.error.group` (`v1:<16-lowercase-hex>`) using truncated `SHA-256`
over canonical NUL-delimited UTF-8 inputs verified by golden vectors in
`spec/vectors/error-grouping-v1.json`:
1. Explicit override (`confidence: "override"`): non-empty `error.fingerprint`,
   else non-empty `clio.episode_key` (trimmed, ≤ 256 B);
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

- Verified-by: manual:Add unit, golden-vector (`spec/vectors/error-grouping-v1.json`), and on-disk storage tests verifying `v1` grouping determinism, override precedence, handled-vs-failure precedence table, minified-script fallback, and complete on-disk PII/secret scrubbing across every persisted copy.

### req-e1d002: Pre-drop low-cardinality span RED metrics

When `signals.traces.red_metrics.enabled` is true, aggregate valid incoming
OTLP spans asynchronously before `errors_slow` policy drops into
`raw-metrics-v1` CLB2 metrics under canonical synthetic identity
`resource = { "service.name": <service> }` and
`scope = { "name": "clio.span_red", "version": "1" }`. Emit monotonic
`Cumulative` `Sum` (`i64`) `clio_span_calls_total` and `Cumulative` explicit
`Histogram` `clio_span_duration_seconds` with fixed bucket bounds
`[0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0]` seconds,
anchored to collector process start time and flushed on a monotonic bounded
interval (default `15 s`) and graceful shutdown. Restrict labels strictly to
`{service, span_name, kind, status}`; never admit `trace_id`,
`clio.error.group`, `user.id`, raw URLs, or `exception.message` as metric
labels. Count both metric identities (2 series per tuple), reserve overflow
capacity (`span_name = "__other__"` across bounded `(kind, status)` pairs)
before admitting ordinary tuples, enforce per-service (default `2,000`),
global series (`16,000`), global service (`64`, folding excess to
`service = "__other__"`), and accumulator RAM (≤ 4 MiB, including at most one
recent failing `[u8; 16]` `trace_id` exemplar per admitted failing tuple) caps
prior to allocation. Record overflow drops and flush failures in `/stats` and
the raw-metrics loss ledger without altering `/v1/traces` HTTP acknowledgment.

- Verified-by: manual:Add server and raw-metrics tests confirming dropped healthy spans increment `clio_span_calls_total` and `clio_span_duration_seconds`, synthetic resource/scope prevents instance-ID explosion, upfront overflow reservation holds configured caps strictly, restart reset and monotonic flush timestamps yield deterministic `rate()` and histogram quantile evaluation, and `/v1/traces` acknowledgment remains isolated from RED flush failures.

### req-e1d003: Offline error diagnostics CLI and AI incident packets

Provide lock-free offline subcommands `clio errors top`,
`clio errors show <group>`, and
`clio errors compare --release <A> --against <B>` operating directly over
LogFs streams (and optional CLB2 RED series when available) without creating a
persistent issue-tracker state machine. Enforce bounded admission (`1,024`
distinct groups in deterministic scan order, `32` distinct releases per group),
continue counting admitted groups after the cap, and emit `omitted_groups`,
`omitted_records`, and `coverage: "partial"` (CLI exit `3`) with explicit
admission reasons whenever any group or release is omitted. `clio errors show`
emits a versioned, bounded JSON incident packet (`contracts/`) containing group
summary, release distribution, `first_observed` / `first_observed_release`
(scoped explicitly to retained history), a scrubbed representative exception
with bounded frames and breadcrumbs, correlated trace timeline and surrounding
same-trace logs, optional RED baseline delta, untrusted-telemetry framing
metadata, and orthogonal `coverage` and `trace_completeness` fields.

- Verified-by: manual:Add CLI contract and integration tests covering `clio errors top`, `clio errors show`, `clio errors compare`, versioned JSON schema validation in `contracts/`, bounded group/release admission partial-coverage signaling under error storms, and orthogonal `coverage` / `trace_completeness` exit codes.
