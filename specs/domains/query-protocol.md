---
type: living
status: current
description: Define bounded queries, federation, service health and release comparisons.
---

# Query protocol and remote execution

### req-q1p001: Canonical QueryV1 and ResultV1 contract

Define a versioned, domain-neutral `QueryV1` request and `ResultV1` response
model in `vela-core` (compiling to both native Rust and `wasm32`, without
depending on `vela-compute`) and execute it via `vela-query`. `QueryV1` uses a
typed discriminated operation union covering `status`, `logs`, `records`,
`aggregate`, `metrics`, `trace`, `errors.top`, `errors.show`,
`errors.compare`, `slow.top`, `slow.show`, `perf.compare`, `episodes`, `job`
(scheduled-job freshness), and `plan`, with explicit target selection, UTC
half-open time range `[from_ms, to_ms)` (explicitly adapting inclusive local
`QuerySpec` bounds so adjacent windows never double-count), explicit `budget`
(`deadline_ms`, `max_targets`, `max_rows`, `max_bytes`, `max_groups`), explicit
opt-in `encoding` (`objects` default, `rows` columnar opt-in — never
auto-switched), bounded $O(1)$ per-target cursor pagination reusing
`ResultV1.next.cursor` (`<= 2 KiB`) for `records` and `trace`, optional bounded
field projection (`select`, `include_body`, `include_definition`) on `records`,
optional additive scan prefilters (`signal`, `service`, `min_level`,
`contains`) on `plan` (omitted from serialization when absent so existing
`query_hash` values stay unchanged), and deterministic `query_hash` (SHA-256
over canonical RFC 8785 JCS of the normalized request with pagination `cursor`
excluded so all pages share one stable hash; removing optional
`tenant_id`/`capture_snapshot`/`snapshot` fields preserves `query_hash` on
retained queries).

`OperationV1::Plan` executes through parallel `vela_fs::compute::data_scan`
honoring explicit signal/service/level/substring filters and `[compute.limits]`
without artificially truncating aggregate reductions at row-listing `max_rows`.
When `OperationV1::Metrics` supplies a PromQL `query`, `vela-query` evaluates
it via `vela-promql` against the local raw metrics store (instant at inclusive
`to_ms` when `step_ms` is absent; inclusive range grid over `[from_ms, to_ms)`
when `step_ms` is present), propagating coverage, reasons, and population
truthfully; omitting `query` retains interval-summary listing.

`ResultV1` emits compact semantic-key-order JSON preserving `false` and `0`
(with `semantic_hash`, `snapshot`, `snapshot_status`, and `snapshot_reasons`
retired), and carries five orthogonal honesty dimensions: `coverage`
(`complete | unverified | partial | unavailable`), `resolution`
(`l0 | l1 | l2 | mixed`), `as_of_ms` (freshness watermark), `population`, and
`truncated`, plus `scope` (`expected`, `answered`, `missing`, and per-target
`attempts`), `telemetry_untrusted: true`, optional `authority`
(`estimated | metered | authoritative`), exact `i64`/`i128` integer
preservation with optional decimal-string `sum_exact` on aggregate groups
(negotiated via `sum_exact_v1` alongside numeric `sum`), always-decimal-string
encoding for fixed 64-bit fields on `records` (`*_unix_nano`,
`origin.generation`, `origin.ordinal`), and tagged integer encoding
(`{"@t":"i64","v":"..."}` / `{"@t":"u64","v":"..."}`) via
`vela_core::protocol::tag_integers` for dynamic values exceeding 53-bit
IEEE-754 safe integer precision. Enforce one retained single-owner
`ReadAdmissionPolicy` before local execution and federated fan-out (allowed
operations, maximum window, Plan evaluation window, forced redaction, and
budget intersection) without multi-tenant `tenant_id` identities.

- Verified-by: `test:rust/crates/vela-core/src/protocol.rs::query_v1_canonical_hash_and_half_open_bounds`
- Verified-by: `test:rust/crates/vela-core/src/protocol.rs::columnar_rows_preserves_zero_and_false`
- Verified-by: `test:rust/crates/vela-core/src/protocol.rs::algebraic_merge_combines_exp_histograms_and_exact_i64_counts`
- Verified-by: `test:rust/crates/vela-cli/tests/query_exec_mcp.rs::exec_hello_policy_and_offline_roundtrip`
- Verified-by: `test:rust/crates/vela-query/src/pages.rs::records_exact_projection_reopen_and_expiration`
- Verified-by: `test:rust/crates/vela-query/src/pages.rs::trace_parent_pagination_and_exact_leaf_sum`
- Verified-by: `test:rust/crates/vela-core/src/protocol.rs::records_projection_validation`
- Verified-by: `test:rust/crates/vela-core/src/protocol.rs::exact_sum_identity_missing_and_overflow`
- Verified-by: `check:check`

### req-q1p002: Zero-daemon remote exec, target resolver, and deterministic federation merge

Provide `vela exec` speaking a length-delimited or line-framed versioned
`QueryV1` → `ResultV1` protocol over stdin/stdout, with `--hello` capability
negotiation (protocol versions, supported operations, features including
`plan_v1`/`records_cursor_v1`/`trace_cursor_v1`/`sum_exact_v1`, limits,
canonical store `node_id`) and `--policy <file>` read-only enforcement
(enforced through the shared single-owner `ReadAdmissionPolicy`: maximum
window, maximum result bytes, allowed operations, forced redaction, and
disallowing untrusted arbitrary paths) suitable for SSH `authorized_keys`
`ForceCommand` sandboxing.

When `[server].query_socket` is configured, `vela serve` serves the same
versioned line-framed `HELLO_REQUEST` (`{"hello":1}`) + `QueryV1` → `ResultV1`
protocol over **persistent multi-request connections** (while remaining
compatible with single-request clients that close EOF after one response).
Before reading any frame, the server verifies peer credentials via
`SO_PEERCRED` on Linux (`getpeereid` on macOS): same-UID peers are always
authorized, peers belonging to `query_socket_group` (primary or supplementary
GID) are authorized when configured, and unauthorized or unverifiable peers
are rejected immediately. Query work runs on a dedicated bounded worker pool
(`query_max_concurrent`, isolated from OTLP ingest) enforcing
`ReadAdmissionPolicy`, per-line size caps (`MAX_EXEC_REQUEST_BYTES`), and
clean shutdown draining. Offline lock-free CLI diagnostics remain fully
supported when `vela serve` is stopped or `query_socket` is unconfigured.

Provide a declarative `targets.toml` resolver supporting `local`, `unix`, and
`ssh` transports and named target groups, usable via `--target` / `--at`.
`unix://` targets perform the same versioned hello negotiation as `ssh://`
(exchanging operations, features, canonical `node_id`, and effective ceilings
so `plan`, `records`, and `trace` continuations work cleanly) and support
persistent connection reuse across sequential queries; on Linux peer identity
checks use `SO_PEERCRED`, and on macOS (`darwin-arm64`) `getpeereid` (or an
explicit unsupported-platform diagnostic where peer credentials are
unavailable). SSH transport must always pass `BatchMode=yes`, invoke fixed
`vela exec` argv without ever interpolating user filters, paths, or CEL
expressions into a remote shell, and enforce bounded fan-out concurrency
(default 8) and per-target deadlines. When a target times out or fails, return
available results immediately with `coverage: "partial"`, explicit `missing` /
`pending` targets, and per-target attempt reasons.

Implement deterministic federation merge in `vela-core` (shared between native
and `wasm32`):
- **Logs**: generalize ADR-0004 `discard_max_ts` newest-retained-suffix merge
  ordered by `(timestamp, node_id, stream_id, local_record_id)`.
- **Metrics & Aggregates**: merge algebraic sums/counts/min/max and compatible
  OTel exponential histograms (coarsening to a common scale and reporting
  relative error); never average per-node percentiles or ratios.
- **Errors & Top-K**: merge by versioned `vela.error.group` identity and
  report `[lo, hi]` count bounds and `rank_certain` (or
  `unseen_count_upper_bound`) whenever any leaf omits lower-ranked groups.
- **Traces**: expand from seed target via bounded BFS using peer service hints
  (at most 3 hops and 16 targets), keeping `trace_completeness` orthogonal to
  scan `coverage`.
- **Partition Disjointness**: never sum overlapping populations (such as
  two targets resolving to the same canonical `node_id`, signal, and half-open
  window); preserve `PartitionIdentity` metadata on every leaf result and
  combine coverage conservatively against `scope.expected`.

- Verified-by: `test:rust/crates/vela-cli/tests/query_exec_mcp.rs::exec_hello_policy_and_offline_roundtrip`
- Verified-by: `test:rust/crates/vela-query/src/exec.rs::ssh_argv_enforces_batch_mode_and_fixed_command`
- Verified-by: `test:rust/crates/vela-query/src/exec.rs::exec_policy_rejects_unsafe_options_and_enforces_allowed_ops`
- Verified-by: `test:rust/crates/vela-cli/tests/query_exec_mcp.rs::federation_retains_local_answer_on_timeout`
- Verified-by: `test:rust/crates/vela-query/src/lib.rs::federated_merge_matches_single_partition_query_when_complete`
- Verified-by: `test:rust/crates/vela-core/src/protocol.rs::federated_log_merge_preserves_adr0004_discard_boundary`
- Verified-by: `test:rust/crates/vela-core/src/protocol.rs::federated_topk_reports_uncertainty_when_omitted_upper_bound_exists`
- Verified-by: `test:rust/crates/vela-core/src/protocol.rs::partition_disjointness_rejects_hub_and_edge_overlap`
- Verified-by: `test:rust/crates/vela-query/src/federation.rs::partitions_prove_disjointness_by_canonical_identity`
- Verified-by: `test:rust/crates/vela-query/src/federation.rs::mixed_resolutions_must_not_overlap_in_time`

### req-q1p003: App health status, black-box probes, background-job freshness, and perf/release comparison

Provide `vela status` deriving a deterministic `ServiceStatusV1` view
(`healthy | degraded | unhealthy | unknown`) from local or federated signals,
active episodes, probes, and freshness watermarks without requiring a separate
status database. Explicitly distinguish `unknown` from `healthy` and separate
measurement/collector health from application health so a silent or broken
collector never asserts that an application is healthy or down without
evidence.

Extend standalone privilege-separated `vela pull` with bounded black-box
`[[pull.probe]]` targets (`http`, `tcp`, `tls_cert`, `dns`, and
`systemd_unit`) emitting `vela_probe_success`, `vela_probe_duration_seconds`,
and `vela_probe_cert_expiry_seconds` over the existing restricted Unix socket
with strict target, concurrency, timeout, and response-size caps and zero
privileged store access. Support a generic background-job freshness profile
(`last_success_timestamp`, completion/failure counters, schedule lag) for
non-HTTP workloads.

Provide `vela slow top`, `vela slow show <trace_id>`, and `vela compare
--service <svc> --release <A> --against <B>` combining opt-in bounded release
dimensions on pre-drop span RED metrics with error-group release counts.
Explicitly report `comparable: false` with concrete reasons whenever sample
counts, traffic populations, or histogram schemas are insufficient for valid
regression claims.

Rankings, counts, episodes and status cover every stored record in the requested
range, not a newest suffix. When a cardinality bound leaves something out, the
result is `partial` with a reason.

- Verified-by: `test:rust/crates/vela-cli/tests/query_exec_mcp.rs::status_targets_slow_and_release_comparison`
- Verified-by: `test:rust/crates/vela-query/src/lib.rs::rankings_and_counts_see_the_whole_range`
- Verified-by: `test:rust/crates/vela-cli/tests/query_exec_mcp.rs::raw_job_probe_and_release_populations`
- Verified-by: `test:rust/crates/vela-cli/tests/pull.rs::probe_preflight_bounds_and_examples`
- Verified-by: `test:rust/crates/vela-cli/tests/pull.rs::probes_emit_bounded_socket_gauges_and_timeout`
- Verified-by: `test:rust/crates/vela-cli/tests/pull.rs::failed_probe_reaches_offline_status`
- Verified-by: `test:rust/crates/vela-cli/src/pull/probe.rs::certificate_expiry_reads_utc_and_generalized_time`
- Verified-by: `test:rust/crates/vela-server/src/config.rs::red_release_is_opt_in`
- Verified-by: `test:rust/crates/vela-server/src/red.rs::red_release_is_bounded_and_folds_overflow`
- Verified-by: `test:rust/crates/vela-core/src/protocol.rs::service_status_distinguishes_unknown_from_healthy`

### req-a0f003: Honest trace correlation with capability-gated pagination and exact `sum_exact` aggregation

Fix trace correlation, pagination, and exact integer aggregation across local,
and federated query engines:
- Read canonical `otel.span.parent_id` (falling back to legacy `parent_id`) in
  `vela-query` trace execution and share CLI `Integrity::assess` honesty logic
  so child spans preserve parent links and never falsely satisfy `has_root`.
- Propagate per-stream `truncated` status truthfully through `vela-query`
  trace responses (never hardcoding `truncated: false` or reporting
  `complete_local` when any stream or page is truncated).
- Support bounded cursor pagination on `OperationV1::Trace` reusing
  `ResultV1.next.cursor`, gated behind capability `trace_cursor_v1` (clients
  fail closed rather than sending `cursor` to peers without `trace_cursor_v1`).
  Bind every cursor to the cursor-excluded canonical `query_hash` (returning
  `invalid_cursor` on mismatch), define deterministic total span order
  `(start_ns, span_id, node_id, stream_id)` across multi-stream/multi-target
  scans inside a bounded opaque base64url cursor (`<= 2 KiB`), return
  `cursor_expired` if a referenced generation was pruned, and compute
  `trace_completeness` conservatively over the full scanned trace scope (never
  reporting `complete_local` on an incomplete page).
- Track exact `i128` integer metric sums alongside `f64` sums starting in
  `vela-fs::GroupAcc`, serialize `sum` and optional `sum_exact` (canonical
  decimal string when all observed values are exact integers without overflow)
  from leaf `vela-query` groups, and merge `sum_exact` via checked `i128`
  addition in `vela-core` and `vela-wasm` with explicit monoid identity: an
  empty `AlgebraicPartial` (`samples == 0`) is the exact-zero identity, whereas
  any non-empty contributor omitting `sum_exact` (older leaf, non-integer
  float, or overflow) causes the merged group to omit `sum_exact`.
- Federated `metric_field` aggregates consume `sum_exact` losslessly when
  every leaf advertises `sum_exact_v1`.

- Verified-by: `test:rust/crates/vela-query/src/pages.rs::trace_parent_pagination_and_exact_leaf_sum`
- Verified-by: `test:rust/crates/vela-query/src/pages.rs::federated_pages_keep_global_order`
- Verified-by: `test:rust/crates/vela-query/src/exec.rs::trace_continuation_requires_explicit_feature`
- Verified-by: `test:rust/crates/vela-core/src/protocol.rs::exact_sum_identity_missing_and_overflow`
- Verified-by: `check:check-edge`
