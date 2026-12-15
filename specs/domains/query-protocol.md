---
type: living
status: current
description: Define bounded queries, federation, service health and release comparisons.
---

# Query protocol and remote execution

### req-q1p001: Canonical QueryV1 and ResultV1 contract

Define a versioned, domain-neutral `QueryV1` request and `ResultV1` response
model in `clio-core` (compiling to both native Rust and `wasm32`) and execute
it via `clio-query`. `QueryV1` uses a typed discriminated operation union
covering `status`, `logs`, `aggregate`, `metrics`, `trace`, `errors.top`,
`errors.show`, `errors.compare`, `slow.top`, `slow.show`, `perf.compare`, and
`episodes`, with explicit target selection, UTC half-open time range
`[from_ms, to_ms)` (explicitly adapting inclusive local `QuerySpec` bounds so
adjacent windows never double-count), explicit `budget` (`deadline_ms`,
`max_targets`, `max_rows`, `max_bytes`, `max_groups`), explicit opt-in
`encoding` (`objects` default, `rows` columnar opt-in — never auto-switched),
and deterministic `query_hash` (SHA-256 over canonical RFC 8785 JCS of the
normalized request).

`ResultV1` emits compact semantic-key-order JSON preserving `false` and `0`,
and carries five orthogonal honesty dimensions: `coverage`
(`complete | unverified | partial | unavailable`), `resolution`
(`l0 | l1 | l2 | mixed`), `as_of_ms` (freshness watermark), `population`, and
`truncated`, plus `scope` (`expected`, `answered`, `missing`, and per-target
`attempts`), `telemetry_untrusted: true`, optional `authority`
(`estimated | metered | authoritative`), and exact `i64` integer preservation
for counters and metering-compatible quantities without implicit float
coercion. Reserve a server-bound `tenant_id` / `QuotaPolicy` admission hook
boundary on the executor without implementing billing logic in Phase 1.

- Verified-by: `test:rust/crates/clio-core/src/protocol.rs::query_v1_canonical_hash_and_half_open_bounds`
- Verified-by: `test:rust/crates/clio-core/src/protocol.rs::columnar_rows_preserves_zero_and_false`
- Verified-by: `test:rust/crates/clio-core/src/protocol.rs::algebraic_merge_combines_exp_histograms_and_exact_i64_counts`
- Verified-by: `test:rust/crates/clio-cli/tests/query_exec_mcp.rs::exec_hello_policy_and_offline_roundtrip`

### req-q1p002: Zero-daemon remote exec, target resolver, and deterministic federation merge

Provide `clio exec` speaking a length-delimited or line-framed versioned
`QueryV1` → `ResultV1` protocol over stdin/stdout, with `--hello` capability
negotiation (protocol versions, supported operations, limits, node identity)
and `--policy <file>` read-only enforcement (maximum window, maximum result
bytes, allowed operations, forced redaction, and disallowing untrusted
arbitrary paths or `command` sources) suitable for SSH `authorized_keys`
`ForceCommand` sandboxing.

Provide a declarative `targets.toml` resolver supporting `local`, `unix`,
`ssh`, and `https`/`http` transports (with optional per-target
`bearer_token_file`) and named target groups, usable via `--target` / `--at`.
SSH transport must always pass `BatchMode=yes`, invoke fixed `clio exec` argv
without ever interpolating user filters, paths, or CEL expressions into a
remote shell, and enforce bounded fan-out concurrency (default 8) and
per-target deadlines. Remote HTTP targets carrying `bearer_token_file` require
verified `https://` (plaintext `http://` with bearer tokens is permitted only
for explicit loopback addresses), enforce strict deadlines and response byte
caps, and never forward credentials across redirects or origins. When a target
times out or fails, return available results immediately with
`coverage: "partial"`, explicit `missing` / `pending` targets, and per-target
attempt reasons.

Implement deterministic federation merge in `clio-core` (shared between native
and `wasm32`):
- **Logs**: generalize ADR-0004 `discard_max_ts` newest-retained-suffix merge
  ordered by `(timestamp, node_id, stream_id, local_record_id)`.
- **Metrics & Aggregates**: merge algebraic sums/counts/min/max and compatible
  OTel exponential histograms (coarsening to a common scale and reporting
  relative error); never average per-node percentiles or ratios.
- **Errors & Top-K**: merge by versioned `clio.error.group` identity and
  report `[lo, hi]` count bounds and `rank_certain` (or
  `unseen_count_upper_bound`) whenever any leaf omits lower-ranked groups.
- **Traces**: expand from seed target via bounded BFS using peer service hints
  (at most 3 hops and 16 targets), keeping `trace_completeness` orthogonal to
  scan `coverage`.
- **Partition Disjointness**: never sum overlapping populations (such as hub
  summaries and raw edge streams for the same node, signal, and half-open
  window); preserve `PartitionIdentity` metadata on imported batches and
  combine coverage conservatively against `scope.expected`.

- Verified-by: `test:rust/crates/clio-cli/tests/query_exec_mcp.rs::exec_hello_policy_and_offline_roundtrip`
- Verified-by: `test:rust/crates/clio-query/src/exec.rs::ssh_argv_enforces_batch_mode_and_fixed_command`
- Verified-by: `test:rust/crates/clio-query/src/exec.rs::exec_policy_rejects_unsafe_options_and_enforces_allowed_ops`
- Verified-by: `test:rust/crates/clio-cli/tests/query_exec_mcp.rs::federation_retains_local_answer_on_timeout`
- Verified-by: `test:rust/crates/clio-query/src/lib.rs::federated_merge_matches_single_partition_query_when_complete`
- Verified-by: `test:rust/crates/clio-core/src/protocol.rs::federated_log_merge_preserves_adr0004_discard_boundary`
- Verified-by: `test:rust/crates/clio-core/src/protocol.rs::federated_topk_reports_uncertainty_when_omitted_upper_bound_exists`
- Verified-by: `test:rust/crates/clio-core/src/protocol.rs::partition_disjointness_rejects_hub_and_edge_overlap`

### req-q1p003: App health status, black-box probes, background-job freshness, and perf/release comparison

Provide `clio status` deriving a deterministic `ServiceStatusV1` view
(`healthy | degraded | unhealthy | unknown`) from local or federated signals,
active episodes, probes, and freshness watermarks without requiring a separate
status database. Explicitly distinguish `unknown` from `healthy` and separate
measurement/collector health from application health so a silent or broken
collector never asserts that an application is healthy or down without
evidence.

Extend standalone privilege-separated `clio pull` with bounded black-box
`[[pull.probe]]` targets (`http`, `tcp`, `tls_cert`, `dns`, and
`systemd_unit`) emitting `clio_probe_success`, `clio_probe_duration_seconds`,
and `clio_probe_cert_expiry_seconds` over the existing restricted Unix socket
with strict target, concurrency, timeout, and response-size caps and zero
privileged store access. Support a generic background-job freshness profile
(`last_success_timestamp`, completion/failure counters, schedule lag) for
non-HTTP workloads.

Provide `clio slow top`, `clio slow show <trace_id>`, and `clio compare
--service <svc> --release <A> --against <B>` combining opt-in bounded release
dimensions on pre-drop span RED metrics with error-group release counts.
Explicitly report `comparable: false` with concrete reasons whenever sample
counts, traffic populations, or histogram schemas are insufficient for valid
regression claims.

- Verified-by: `test:rust/crates/clio-cli/tests/query_exec_mcp.rs::status_targets_slow_and_release_comparison`
- Verified-by: `test:rust/crates/clio-cli/tests/query_exec_mcp.rs::raw_job_probe_and_release_populations`
- Verified-by: `test:rust/crates/clio-cli/tests/pull.rs::probe_preflight_bounds_and_examples`
- Verified-by: `test:rust/crates/clio-cli/tests/pull.rs::probes_emit_bounded_socket_gauges_and_timeout`
- Verified-by: `test:rust/crates/clio-cli/tests/pull.rs::failed_probe_reaches_offline_status`
- Verified-by: `test:rust/crates/clio-cli/src/pull/probe.rs::certificate_expiry_reads_utc_and_generalized_time`
- Verified-by: `test:rust/crates/clio-server/src/config.rs::red_release_is_opt_in`
- Verified-by: `test:rust/crates/clio-server/src/red.rs::red_release_is_bounded_and_folds_overflow`
- Verified-by: `test:rust/crates/clio-core/src/protocol.rs::service_status_distinguishes_unknown_from_healthy`
