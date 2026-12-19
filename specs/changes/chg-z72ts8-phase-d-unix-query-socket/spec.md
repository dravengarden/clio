# Phase D: resident Unix query socket with peer credentials, persistent framing, and in-process Plan/PromQL execution

## Goal

Eliminate the 8–27 ms per-query OS process cold-start overhead on local queries
and establish the resident in-process query host for Phase E's columnar engine
without adding any new HTTP port or multi-tenant surface:

1. **Resident Unix query socket in `vela serve`** (`[server].query_socket`):
   accept read-only `QueryV1` → `ResultV1` queries over a dedicated local Unix
   socket speaking the existing line-framed `vela exec` hello + query protocol
   with **persistent multi-request connections**, `SO_PEERCRED` (Linux) /
   `getpeereid` (macOS) peer authorization, `ReadAdmissionPolicy` enforcement,
   and bounded query concurrency isolated from OTLP ingest.
2. **Full in-process `Plan` and PromQL `Metrics` execution over `QueryV1`**:
   wire `OperationV1::Plan` to parallel `vela_fs::compute::data_scan` (with
   optional `signal`, `service`, `min_level`, and `contains` scan prefilters)
   and wire `OperationV1::Metrics` with `query` / `step_ms` to `vela-promql`
   against the local raw metrics store so logs, traces, plans, and PromQL
   instant/range queries all execute in-process over `unix://` and stdio MCP.
3. **Resident Unix socket benchmarking in `bench/sota`**: exercise `vela serve`'s
   persistent `query_socket` directly in `bench/sota` (with an option to compare
   offline CLI latency) while preserving lock-free offline CLI diagnostics.

## Delta

### MODIFIED req-b20027 @ sha256:e412028e6e2a: Listener defaults

Absent both listener settings, use loopback TCP at 127.0.0.1:4318. A Unix socket without
explicit TCP address disables the default TCP listener; an empty TCP address explicitly
disables TCP. Require at least one listener, a literal TCP socket address, and explicit
opt-in for a non-loopback bind (which produces a warning). Default request cap is 4 MiB.

Keep the private Unix socket default. For pull, explicitly delegate
socket access to a dedicated ingress group distinct from reader access.
Restrict parent traversal and socket connect to intended identities,
deny untrusted parent writes and verify ownership and modes before
accepting connections. Fail closed without falling back to TCP.

Optional `[server].query_socket` binds a separate local Unix stream socket for
read-only `QueryV1` execution (distinct from OTLP ingest `unix_socket`, and
never replacing the requirement for an ingest listener). Default to private
`0600` (same-UID peers only); optional `[server].query_socket_group` delegates
`0660` read access to a named local group using the same safe-parent,
no-follow staging, and ACL-preserving validation as `unix_socket`, failing
closed without TCP fallback. Optional `[server].query_policy` loads a
read-only `ExecPolicy` TOML validated at preflight (defaulting to a local
single-owner policy bound to `storage.data_dir` and `machine`); optional
`[server].query_max_concurrent` (default 4, range 1..=64) bounds concurrent
in-process query executions independently of OTLP ingest. Preflight rejects
`query_socket` colliding with `unix_socket`, `query_socket_group` set without
`query_socket`, and invalid `query_policy` or concurrency bounds.

- Verified-by: manual:Check pull can connect while a reader-only identity and unrelated peers cannot.
- Verified-by: `test:rust/crates/vela-server/src/config.rs::unix_socket_only_disables_default_tcp_listener`
- Verified-by: `test:rust/crates/vela-server/src/config.rs::non_loopback_http_listen_requires_explicit_opt_in`
- Verified-by: `test:rust/crates/vela-server/src/server.rs::delegated_unix_socket_fails_closed_without_tcp_fallback`
- Verified-by: `test:rust/crates/vela-server/src/server.rs::delegated_unix_socket_validates_acl_inheritance_and_never_widens_mask`
- Verified-by: `test:rust/crates/vela-server/src/server.rs::delegated_unix_socket_rejects_named_parent_traversal_and_stages_privately`

### MODIFIED req-q1p001 @ sha256:573a63b6ec04: Canonical QueryV1 and ResultV1 contract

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

### MODIFIED req-q1p002 @ sha256:cf9135cf079f: Zero-daemon remote exec, target resolver, and deterministic federation merge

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

## Verification

- Verified-by: `check:check`
- Verified-by: `check:release-tooling-check`
- Verified-by: `manual:Run just bench-sota over resident query_socket; verify CLI cold-start tax is eliminated on simple queries and all timed query answers pass ground-truth checks.`
