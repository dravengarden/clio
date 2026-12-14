# Clio OTel-native error and trace diagnostics

## Context

Clio is a single-binary, local-first OpenTelemetry collector and offline query
engine designed to give both human operators and AI agents high-signal incident
clues at minimal CPU, RAM, and storage cost. Today, Clio accepts OTLP/HTTP
logs, raw metrics (`raw-metrics-v1` CLB2), and traces, with
`signals.traces.mode = "errors_slow"` intended as the low-cost trace retention
mode.

Direct inspection of Clio's current trace pipeline reveals six structural gaps
that drop the highest-value diagnostic evidence right when an incident occurs:

1. **Exception events dropped in `errors_slow`**: `errors_slow` forces
   `summary_only = true`, omitting `span.events`. Standard OpenTelemetry
   instrumentations record `exception.type`, `exception.message`, and
   `exception.stacktrace` inside span events (or as OTLP `LogRecord` entries
   with `exception.*` attributes), so error spans lose their exception stack
   and cause chain.
2. **Alphabetical attribute truncation**: Summary projection applies
   `attributes.iter().take(16)` over an alphabetically ordered map with no
   semantic priority, byte cap, or truncation marker, arbitrarily dropping
   high-signal attributes such as `error.type`, `http.route`,
   `http.response.status_code`, and `server.address`.
3. **Remote-parent provenance loss**: `errors_slow` identifies a trace root
   solely via `parent_span_id.is_none()`. When W3C `traceparent` propagation is
   enabled across a client, edge relay, or upstream service, every incoming
   `SERVER` or `CONSUMER` span carries a remote parent span ID and fails root
   detection; meanwhile, missing cross-batch local parents are conflated with
   legitimate remote parents instead of honoring OTLP `Span.flags`.
4. **Batch-local trace correlation drops ancestors**: OpenTelemetry batch
   processors export child spans as they end, before parent spans finish. A
   failing leaf span and its parent/local-root spans routinely arrive in
   separate HTTP requests, producing orphaned fragments.
5. **Missing error-vs-baseline signal**: Dropped healthy spans leave no
   baseline count or latency distribution, so operators and AI agents cannot
   tell whether an observed failure represents a 0.01% background blip or a 20%
   outage spike.
6. **No unified error normalization, deterministic grouping, or AI incident
   packet**: Exception evidence split across span events and logs cannot be
   grouped deterministically, correlated cleanly to a release/commit
   (`service.version` / `vcs.ref.head.revision`), or queried via a single
   bounded CLI command that cleanly separates scan `coverage` from
   `trace_completeness`.

This change closes those gaps purely within Clio's OpenTelemetry-native,
single-binary, zero-proprietary-SDK architecture while establishing strict
memory, cardinality, privacy, and determinism invariants.

## Options & Trade-offs

### Option A: Keep current `errors_slow` and instruct users to enable `traces.mode = "full"`
- **Pros**: Zero collector code changes.
- **Cons**: Violates Clio's low-cost default; stores 99%+ healthy spans,
  accelerates rotation/eviction of genuine incident evidence, and still lacks
  unified exception normalization, deterministic error grouping, and RED
  baselines.
- **Verdict**: Rejected.

### Option B: Add a full in-memory tail-sampling span buffer in `clio-serve`
- **Pros**: Retains complete sibling spans across batches for every qualifying
  trace.
- **Cons**: Buffering full span trees in memory creates unbounded or high-RAM
  pressure under traffic spikes, risking OOM or backpressure on constrained
  hosts and making the collector itself a failure amplifier.
- **Verdict**: Rejected as default behavior.

### Option C: Error-aware `SpanProjection` + pending-ancestor LRU + unified OTel exception model + opt-in pre-drop RED metrics (Recommended)
- **Pros**:
  - Preserves bounded exception diagnostics and semantic-priority attributes on
    failing spans without storing healthy spans.
  - Exploits OpenTelemetry's bottom-up span export order with a fixed-cap
    pending-ancestor LRU keyed by `(trace_id, service_hash, parent_span_id)`
    plus same-batch finite-depth ancestor recovery (up to 4 hops) and OTLP
    `Span.flags` provenance — recovering exact ancestor chains across batches
    without retaining unrelated siblings or buffering full spans.
  - Unifies OTel span `exception` events and OTLP `exception.*` log records
    into one queryable diagnostic shape with an explicit failure-classification
    precedence table and full on-disk PII scrubbing.
  - Computes deterministic, golden-vectored `clio.error.group` (`v1`) keys at
    ingest and serves `clio errors top | show | compare` directly over LogFs
    with bounded admission and no persistent issue-tracker database.
  - Optionally emits low-cardinality pre-drop Span RED metrics into existing
    `raw-metrics-v1` CLB2 storage using a canonical synthetic resource/scope
    and upfront reserved overflow capacity.
- **Cons**: Sibling spans that finished and exported strictly *before* a later
  failing child in an earlier HTTP batch are not retroactively recovered. This
  trade-off is explicit and surfaced honestly via `trace_completeness`.
- **Verdict**: Selected.

## Decision & Invariants

1. **Error capture is independent of trace sampling**: Even when
   `signals.traces.mode = "off"` or trace sampling is 0%, OTLP log records
   carrying `exception.*` or failure severity remain captured under log
   budgets.
2. **Three-tier `SpanProjection` (`Summary`, `Diagnostic`, `Full`) and unified
   serialized-byte budgets**:
   - `Summary` retains at most 16 input attributes and **2 KiB** of serialized
     attribute JSON selected in deterministic semantic-convention priority
     order (`error.type`, `exception.*`, `http.request.method`, `http.route`,
     `http.response.status_code`, `rpc.service`, `rpc.method`,
     `db.system.name`, `db.system`, `db.operation.name`, `server.address`,
     `url.template`, `code.*`, then remaining keys sorted deterministically),
     records `attrs_truncated` when truncated, and omits events and links.
   - `Diagnostic` (applied to qualifying failing or exception-bearing spans in
     `errors_slow`) uses one unified **16 KiB** serialized diagnostic payload
     ceiling (excluding the shared `res` definition) with subordinate caps:
     - semantic-priority attributes: ≤ 16 attributes, ≤ 2 KiB;
     - exception evidence: ≤ 2 `exception` events, cause chain depth ≤ 3,
       ≤ 32 structured frames (top 24 + bottom 8 on truncation),
       `exception.stacktrace` ≤ 8 KiB, combined exception block ≤ 10 KiB;
     - optional client breadcrumb array on error records: ≤ 32 entries, ≤ 3 KiB;
     - canonical span/diagnostic metadata: ≤ 1 KiB.
     Deterministic truncation order: (1) oldest breadcrumbs first, (2) middle
     stack frames / stacktrace tail, (3) lowest-priority attributes. Record
     explicit `attrs_truncated`, `stack_truncated`, and `dropped_count` markers.
     Apply the same subordinate bounds and deterministic truncation order to
     normalized `/v1/logs` exception records.
   - `Full` retains existing full-mode projection semantics subject to codec,
     record size, and pre-persistence scrubbing rules.
3. **Bounded `errors_slow` qualification, parent provenance, and ancestor
   recovery**:
   - **Qualification**: A span independently qualifies when `status == Error`,
     it carries an `exception` event, it carries a non-empty `error.type`
     attribute, it satisfies an optional additive CEL `keep_if` predicate, or
     its duration meets or exceeds the configured slow threshold (default
     `1,000 ms`, optional per-`SpanKind` overrides).
   - **No unconditional root retention**: A local-root span is NEVER retained
     unconditionally when healthy and fast. A local root is retained ONLY if it
     independently qualifies OR matches a qualifying trace (via same-batch
     ancestor walk or the pending-ancestor LRU). Fast, healthy standalone roots
     must remain dropped.
   - **Parent provenance via OTLP `Span.flags`**: Honor OTLP `SpanFlags` bits
     8–9 (`HAS_IS_REMOTE = 0x100`, `IS_REMOTE = 0x200`):
     - Known-remote parent (`(flags & 0x300) == 0x300`) or absent
       `parent_span_id`: span is a local root; do not treat its parent as a
       missing local ancestor.
     - Known-local parent (`(flags & 0x300) == 0x100`): eligible for same-batch
       and cross-batch ancestor lookup; if absent at query time, report as an
       unresolved known-local parent.
     - Unknown provenance (`(flags & 0x100) == 0`): treat `Server`/`Consumer`
       with missing parent as a local-root boundary for retention, while
       preserving unknown provenance for query-time `trace_completeness`.
   - **Same-batch ancestor recovery**: Walk up to 4 parent hops within a single
     request using a borrowed/fixed-width `(trace_id, span_id)` index.
   - **Cross-batch pending-ancestor LRU**: Store exact pending parent entries
     keyed by `(trace_id: [u8; 16], service_hash: u64, parent_span_id: [u8; 8])`
     with `remaining_hops: u8` and `expires_at` (default 64,000 entries, 60 s
     TTL, accounting for map + LRU metadata within a hard ≤ 4 MiB resident
     ceiling). When a qualifying span has a non-remote `parent_span_id` not
     already resolved in the same batch, insert its parent key with
     `remaining_hops = 4` (minus hops already walked). When a later span arrives
     whose `(trace_id, service_hash, span_id)` matches an unexpired entry,
     retain it in `Summary` (or `Diagnostic` if it independently qualifies),
     consume the entry, and if `remaining_hops > 1` and its own parent is
     non-remote, propagate its `parent_span_id` with `remaining_hops - 1`.
     Unrelated sibling spans in the same trace are not retained.
   - Existing `retain_if` continues to narrow admitted spans after
     qualification; `keep_if` is strictly additive within storage admission
     bounds.
4. **Unified OTLP exception normalization and single failure-classification
   precedence**:
   - Normalize exception evidence from both `/v1/traces` (`exception` span
     events) and `/v1/logs` (`LogRecord` with `exception.*` attributes) into:
     `exception.type`, `exception.message`, `exception.stacktrace`, optional
     versioned `clio.exception.frames`, `clio.exception.cause_depth`,
     `clio.error.is_failure`, `clio.error.group`, `clio.error.group_version`,
     `clio.error.group_confidence`, and release context (`service.version`,
     `vcs.ref.head.revision`, `deployment.environment.name`, `build.id`,
     `debug.id`).
   - Single authoritative precedence table for `clio.error.is_failure`:
     | Signal | Condition | `clio.error.is_failure` | Notes |
     | --- | --- | --- | --- |
     | Span | `status == Error` | `true` | Authoritative operation failure |
     | Span | `status == Ok` (even with `exception` event or `error.type`) | `false` | Handled/recovered exception evidence |
     | Span | `status == Unset` AND non-empty `error.type` | `true` | Unset status with explicit OTel error classification |
     | Span | `status == Unset` AND `exception` event (no `error.type`) | `false` | Retained in `Diagnostic` projection as handled exception evidence; never auto-escalated |
     | Log | `severity_number >= 17` (`ERROR`/`FATAL`) | `true` | Failure log record |
     | Log | `severity_number < 17` with `exception.*` | `false` | Handled exception evidence |
5. **Deterministic `clio.error.group` (`v1`) specification**:
   - Algorithm: `SHA-256` over canonical NUL-delimited (`0x00`) UTF-8 bytes,
     formatted as `v1:<first-16-lowercase-hex>`. Publish golden test vectors in
     `spec/vectors/error-grouping-v1.json`.
   - Override precedence (`confidence: "override"`):
     1. Non-empty `error.fingerprint` attribute (trimmed, UTF-8 ≤ 256 B);
     2. Non-empty `clio.episode_key` attribute (trimmed, UTF-8 ≤ 256 B).
     Canonical input: `"v1\0override\0" || service || "\0" || key`.
   - Frame-based grouping (`confidence: "high"`): when at least one in-app
     structured frame is present, select up to the top 3 in-app frames,
     normalize each frame as `lowercase(normalized_module_or_path) + ":" +
     normalized_function` (stripping line/column numbers, hex memory addresses,
     and build/content hashes from script filenames), and hash:
     `"v1\0frames\0" || service || "\0" || exception_type || "\0" || f1 || "\0" || f2 || "\0" || f3`
     (missing slots encoded as empty strings).
   - Fallback grouping (`confidence: "low"`): when no usable in-app frames exist
     (including unsymbolicated minified scripts without stable frame names),
     hash:
     `"v1\0fallback\0" || service || "\0" || exception_type || "\0" || normalized_operation_or_route || "\0" || normalized_message_template`
     where `normalized_message_template` deterministically replaces RFC-4122
     UUIDs with `<uuid>`, `0x[0-9a-fA-F]+` and ≥ 8-character hex tokens with
     `<hex>`, single/double-quoted literals with `<str>`, and signed
     integers/floats with `<num>`, then collapses ASCII whitespace to single
     spaces and trims to 256 bytes.
   - Never include `service.version`, `vcs.ref.head.revision`, or
     `deployment.environment.name` in the fingerprint hash; those fields stay
     independent dimensions for regression comparison.
6. **Complete pre-persistence PII/secret scrubbing**:
   - Scrub sensitive values *before* serializing any record to LogFs — applying
     to **every persisted copy**, including normalized diagnostic fields, raw
     `otel.span.events` (in both `Diagnostic` and `Full` modes), retained input
     attributes, `status_message`, log `body`, and breadcrumb entries.
   - Strip `cookie`, `set-cookie`, `authorization`, `proxy-authorization`,
     local variable dumps, request/response bodies, and raw IP addresses;
     redact JWTs (`eyJ...`), bearer tokens, cloud access keys, and query-string
     secret values. Verify scrubbing directly against persisted on-disk LogFs
     JSONL/zstd records.
   - Mark telemetry-originated strings in CLI JSON output as untrusted data for
     downstream AI consumers.
7. **Opt-in pre-drop low-cardinality Span RED metrics (bounded, deterministic,
   and decoupled from `/v1/traces` retryability)**:
   - Preflight contract: `signals.traces.red_metrics.enabled` defaults to
     `false`. Preflight MUST reject `red_metrics.enabled = true` when
     `signals.metrics.enabled = false` or `signals.traces.mode = "off"`.
   - Synthetic identity: Emit collector-derived RED samples under a canonical
     synthetic resource/scope (`resource = { "service.name": <service> }`,
     `scope = { "name": "clio.span_red", "version": "1" }`), stripping
     ephemeral resource attributes (such as `service.instance.id` or host/pod
     identifiers) so CLB2 series identity cannot explode across restarts or
     replicas.
   - Series schema & measurement semantics:
     - `clio_span_calls_total`: monotonic `Cumulative` `Sum` (`i64`);
     - `clio_span_duration_seconds`: `Cumulative` explicit `Histogram` with
       fixed bucket upper bounds `[0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5,
       1.0, 2.5, 5.0, 10.0]` seconds;
     - Closed label set: `{service, span_name, kind, status}`. Never admit
       `trace_id`, `clio.error.group`, `user.id`, raw URLs, or
       `exception.message` as CLB2 metric labels.
     - `start_time_unix_nano` anchors to collector process start (resetting
       cleanly on restart for standard cumulative `rate()` reset handling).
     - Flush accumulator into `raw-metrics-v1` on a fixed bounded interval
       (default `15 s`, strictly monotonic flush timestamps so samples never
       collide at equal timestamps) and on graceful shutdown.
   - Strict capacity reservation:
     - Enforce per-service series cap (default `2,000`, minimum configurable
       `32`), global RED active-series cap (default `16,000`), global RED
       service cap (default `64`, folding excess services into
       `service = "__other__"`), and hard accumulator + exemplar resident RAM
       ceiling (≤ 4 MiB).
     - Each admitted `(service, span_name, kind, status)` tuple accounts for
       **2 series** (counter + histogram). Reserve the overflow tuple budget
       (`span_name = "__other__"` across the bounded `(kind, status)` enum)
       **before** admitting ordinary `span_name` tuples so overflow folding
       never exceeds the configured cap. If global or reserved capacity is
       exhausted, drop excess updates and record durable loss/gap metadata
       without unbounded allocation.
     - Retain at most one bounded recent failing `trace_id` exemplar (`[u8; 16]`)
       per admitted failing tuple inside the accumulator's memory ceiling.
   - Acknowledgment isolation: `/v1/traces` HTTP acknowledgment depends solely
     on trace ingestion/storage; asynchronous RED flushes never trigger unsafe
     `/v1/traces` replay or mutate `/v1/metrics` OTLP ack semantics. Any RED
     flush failure is recorded in `/stats` and the raw-metrics loss ledger.
8. **AI-first `clio errors` CLI, bounded admission, and explicit
   coverage/completeness decision table**:
   - Subcommands `clio errors top`, `clio errors show <group>`, and
     `clio errors compare --release <A> --against <B>` run lock-free over LogFs
     (plus optional CLB2 RED series) with zero persistent issue-tracker state.
   - Follow bounded admission (`req-7n4k2v`): admit up to `1,024` distinct
     `clio.error.group` keys in deterministic scan order (and up to `32`
     distinct `service.version` releases per group), keep counting admitted
     groups after the cap, and emit `omitted_groups` and `omitted_records`.
     Whenever any group or release is omitted by admission caps, set
     `coverage: "partial"` (CLI exit `3`) with reason
     `"group_admission_limit"` or `"release_admission_limit"`.
   - Orthogonal decision table for `coverage` (controls CLI exit code) vs
     `trace_completeness` (describes trace/diagnostic evidence integrity):
     | Dimension | Value | Exact Meaning | Governs CLI Exit? |
     | --- | --- | --- | --- |
     | `coverage` | `complete` | All selected local/configured sources scanned without read/retention/admission gaps | Yes → exit `0` |
     | `coverage` | `partial` | Known scan/retention/unreadable/admission omission (`omitted_groups > 0`, etc.) | Yes → exit `3` |
     | `coverage` | `unverified` | Source cannot prove scan completeness | Yes → exit `3` |
     | `coverage` | `unavailable` | No source answered | Yes → exit `1` |
     | `trace_completeness` | `complete_local` | ≥ 1 local root span present, zero unresolved known-local parents, zero span/stack/attribute/breadcrumb truncation, and non-selective complete local trace scan | No (payload field) |
     | `trace_completeness` | `partial` | Any unresolved known-local parent, any truncation flag (`attrs_truncated`/`stack_truncated`/`dropped_count > 0`), or known retention/admission drop for the trace | No (payload field) |
     | `trace_completeness` | `unverified` | Log-only evidence, legacy records, selectively retained (`errors_slow`) trace without proof of absent siblings, or unresolved parent with unknown provenance (`flags & 0x100 == 0`) | No (payload field) |
   - Always label timestamps as `first_observed` / `first_observed_release`
     (explicitly bounded by retained history, never asserting global first
     occurrence).
9. **Explicit Non-Goals (out of scope for `chg-qgxkq9`)**:
   - Proprietary multi-language Clio client SDKs.
   - Web UI or stateful issue-tracker workflows (assign/resolve/ignore).
   - Session replay, DOM recording, or continuous profiling.
   - Unbounded in-memory tail-sampling buffers or centralized trace databases.
   - Public internet exposure of `clio-serve` (remains loopback/Unix-socket
     first; future opt-in client edge-relay ingress and on-demand offline
     symbolication belong to separate follow-up changes).

## Migration / Compatibility

- **Backward compatible defaults**: `signals.traces.mode` remains `"off"` by
  default, and `signals.traces.red_metrics.enabled` defaults to `false`.
  Existing `clio.toml` files without new keys continue to pass
  `clio config check` unchanged.
- **Storage compatibility**: Error and diagnostic span records remain standard
  LogFs v6 `LogRecord` entries (`event_name = "otel.span"` or
  `event_name = "exception"` / original log event name) with additive
  attributes. Existing `clio query`, `clio schema`, `clio plan`, and
  `clio trace` readers continue reading pre-change and post-change segments
  seamlessly.
- **Standard OpenTelemetry integration docs**: Update `docs/integration.md` and
  `examples/` with ecosystem-neutral recipes covering standard OpenTelemetry
  instrumentation, W3C `traceparent` and `Server-Timing` propagation, panic and
  exception hooks, zero-code capture, and bounded OTLP error submission.

## Delta

Target placement note: MODIFIED blocks integrate into their matching baseline
files (`specs/domains/traces.md`, `specs/domains/otlp.md`,
`specs/domains/configuration.md`); all ADDED blocks (`req-e1d001`,
`req-e1d002`, `req-e1d003`) integrate into `specs/domains/traces.md`.

### MODIFIED req-b20010 @ sha256:8dbd4544188c: Trace retention modes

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

### MODIFIED req-b20011 @ sha256:d6c3cc61b5fc: Span projection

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

### MODIFIED req-b20013 @ sha256:f778e592fb2a: Honest trace coverage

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

### MODIFIED req-k9v2m6 @ sha256:21ab4375496c: Signals

Decode logs into records with resource/scope definitions, normalizing OTLP
`exception.*` log attributes into Clio's unified error diagnostic fields under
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

- Verified-by: `test:rust/crates/clio-otlp/src/tests.rs::round_trips_logs_and_metrics_protobuf_preserving_types`
- Verified-by: `test:rust/crates/clio-otlp/src/tests.rs::json_summary_rejected_and_malformed_datapoints_fail`
- Verified-by: `test:rust/crates/clio-otlp/src/tests.rs::decodes_traces_json_preserving_events_links_in_full_mode`
- Verified-by: `test:rust/crates/clio-otlp/src/tests.rs::native_metric_vector_json_protobuf_and_invalid_temporality`
- Verified-by: `test:rust/crates/clio-server/src/store_manager.rs::unsupported_metric_diagnostic_lists_supported_histograms`
- Verified-by: manual:Add JSON/Protobuf parity tests for unified OTLP exception log and span-event decoding, `Span.flags` decoding, and decoupled asynchronous RED metric flushing.

### MODIFIED req-b20028 @ sha256:67f077e92c2c: Storage and signals defaults

Default data directory is `/var/lib/clio`, global maximum 2 GiB and maximum
streams 64. Logs and metrics are enabled by default. Logs retain 72 hours with
512 MiB per-stream cap, 8 MiB segments and one-hour rotation. Metrics retain
seven days with 256 MiB cap. Traces default to `off`, with 1,000 ms slow
threshold, 24-hour age, 128 MiB per-stream cap, 16 KiB `Diagnostic` payload
cap, pending-ancestor LRU defaults of 64,000 entries and 60 s TTL (hard
resident ceiling ≤ 4 MiB), optional per-kind slow thresholds, optional additive
`keep_if`, and opt-in `red_metrics` (default `false`, flush interval `15 s`,
per-service series cap default `2,000` with minimum `32`, global RED series cap
`16,000`, global RED service cap `64`, and accumulator RAM ceiling ≤ 4 MiB).
Preflight must reject `red_metrics.enabled = true` when
`signals.metrics.enabled = false` or `signals.traces.mode = "off"`, and reject
per-service RED caps below the reserved overflow floor.

Include raw WAL, blocks, indexes, loss metadata and compaction headroom in
metric and global byte limits. Validate finite positive caps for active
series, unique labels, resident bytes, overlap chunks and late window plus a
block width of 1–2 hours. Reject inconsistent budgets. Require explicit sizing
for 30 days. Surface early eviction as a gap.

- Verified-by: `test:rust/crates/clio-server/src/config.rs::raw_budgets_and_retention_preflight`
- Verified-by: `test:rust/crates/clio-fs/src/raw/tests.rs::byte_eviction_preserves_proof_and_records_gap`
- Verified-by: manual:Add config preflight tests validating pending-ancestor cache caps, per-kind slow thresholds, additive `keep_if` CEL validation, incompatible `red_metrics` signal combinations, and minimum RED series cap enforcement.

### ADDED req-e1d001: Unified OTLP exception normalization, failure classification, and deterministic error grouping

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

### ADDED req-e1d002: Pre-drop low-cardinality span RED metrics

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

### ADDED req-e1d003: Offline error diagnostics CLI and AI incident packets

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

## Verification

- `nix develop -c just check` passes with all unit, codec, server, raw-metrics,
  and CLI regression tests green.
- `nix develop -c just release-tooling-check` passes with zero private strings
  and complete OpenAPI/contract parity.
- `nix develop -c vasco spec check --strict` and
  `nix develop -c vasco spec check-diff origin/main..HEAD` pass with zero
  errors and zero warnings.
- Golden vectors (`spec/vectors/error-grouping-v1.json`) and fault/storm tests
  verify: fast healthy root drop preservation, `Unset` + `exception` /
  `error.type`, OTLP `Span.flags` provenance, >16 attributes semantic priority,
  cross-batch pending-ancestor LRU without sibling leaks, complete on-disk PII
  scrubbing, RED upfront overflow reservation and restart rate determinism, and
  error-storm bounded admission partial-coverage reporting.
