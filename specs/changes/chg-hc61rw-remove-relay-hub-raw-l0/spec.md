# Remove Relay, self-hosted Hub, raw L0 export, vela ship and legacy edge Worker

## Goal

Implement phase P1 of [chg-n0s034](../chg-n0s034-hub-cloudflare-native/spec.md):
delete every legacy off-host path so that raw data never leaves a host and the
only future Hub is the Cloudflare-native event Hub. This is a semver-breaking
0.4.0 change.

Removed:

- `vela serve` `[hub]` and `[relay]`, `/v1/import/batch`, `/v1/relay/*`,
  raw L0 import and query, and L0 expiry;
- `vela ship` and the `vela-spool` crate. They only shipped batches to the
  removed Hub and Relay. The future transition handoff is built in P2 inside
  `vela serve` and `vela uplink`;
- `BatchEnvelopeV1`, `L0RecordV1`, Relay lease and ack types, and their
  contracts, vectors and OpenAPI paths. The P3 Hub defines its own WebSocket
  frame contract;
- the legacy Cloudflare Worker: Forward Relay, D1 summary Hub, doorbell,
  usage and CostGuard, edge artifacts, HTTPS leaf fan-out with static tokens,
  D1 migrations and Cron Triggers.

Kept:

- local multi-target federation (req-q1p002), with disjointness checks moved
  out of the Hub import module;
- `[query_api]` and MCP (req-p2s002);
- `vela-wasm` (req-p3e001);
- server-side artifacts (req-b1c001..003).

ADR-0009 is superseded by ADR-0010, "Hub is Cloudflare-native; no raw off-host
export", added at close.

Configs written for 0.3 that still contain `[hub]`, `[relay]` or removed
fields fail `vela config check` and `vela serve`. The error names the removal
and its replacement.

## Delta

### REMOVED req-p2s003 @ sha256:6f5c9c2204f1: Atomic batch_id idempotent Hub import and self-hosted Forward Relay

### REMOVED req-c0r001 @ sha256:08aadf146572: Explicit opt-in L0 off-host shipping, Relay, and Native Hub import/query contract (ADR-0009, `raw_l0_import_v1`)

### REMOVED req-p3e002 @ sha256:6e4ca98339b3: Stateless Cloudflare Worker and R2 Forward Relay

### REMOVED req-p3e003 @ sha256:fde3cb898922: Serverless Summary Hub and read-only WASM Query/MCP API

### REMOVED req-p3e004 @ sha256:c9116c902d34: Opt-in Hibernating Doorbell DO and serverless cost guardrails

### REMOVED req-b1c004 @ sha256:144a10c5195f: Opt-in Cloudflare Edge R2 Artifact pass-through, cumulative quotas, and zero-break CostGuard

### REMOVED req-p2s001 @ sha256:a7c2aa5601de: Durable client spool and paced recovery drain

### REMOVED req-a0f002 @ sha256:aa866b776ab3: Per-(stream, tier) durable spool cursors, capability-gated disjointness, and quarantine/gap accounting

### MODIFIED req-p2s002 @ sha256:8fd7b7147947: Separated read-only Query API and Streamable HTTP MCP

Extend `vela serve` with an opt-in, disabled-by-default `[query_api]` surface
bound to an independent TCP or Unix listener isolated from OTLP ingress
(`:4318`) with separate connection, body-byte, concurrency, and deadline
semaphores so diagnostic bursts never contend with OTLP ingestion (`I5`).
Require explicit bearer-token authentication (`bearer_token_file` or named
`[[query_api.tokens]]` entries mapping each token to a server-bound `tenant_id`,
authorized target scope, and read-only policy bounds) for non-loopback binds
and fail closed on misconfiguration, missing secrets, or unauthorized requests.

Propagate one immutable server-bound authenticated execution context across all
query and MCP paths (including `vela_evidence`, `vela_job` ownership, and
federation target filtering), overriding any client-supplied `tenant_id`:
- `GET /v1/capabilities`: returns `ExecHelloV1` version, supported operations,
  node identity, and enforced budget ceilings.
- `POST /v1/query`: accepts canonical `QueryV1` JSON, enforces `QuotaPolicy`
  and read-only policy limits, and returns canonical `ResultV1` JSON.
- `POST /v1/mcp` (opt-in `enable_mcp`): exposes the strictly read-only 5-tool
  JSON-RPC 2.0 MCP surface (`vela_describe`, `vela_status`, `vela_query`,
  `vela_evidence`, `vela_job`) with identical Compact JSON, discovery byte
  caps, redaction, and `telemetry_untrusted: true` invariants, validating
  `Origin` (including loopback DNS-rebinding checks) and `MCP-Protocol-Version`,
  returning `202 Accepted` for JSON-RPC notifications and `405 Method Not
  Allowed` on `GET /v1/mcp`.

- Verified-by: `test:rust/crates/vela-cli/tests/query_service.rs::listener_preflight_fails_closed`
- Verified-by: `test:rust/crates/vela-cli/tests/query_service.rs::authenticated_http_requires_verified_origin`
- Verified-by: `test:rust/crates/vela-cli/tests/query_service.rs::isolated_query_api_and_mcp`

### MODIFIED req-b20031 @ sha256:0210a8d644d4: Integration contract

Applications use official OpenTelemetry SDKs or standard OTLP/HTTP, not
proprietary Vela SDKs or ingest child processes. Use `OTEL_SERVICE_NAME`,
`OTEL_EXPORTER_OTLP_ENDPOINT`, and `OTEL_EXPORTER_OTLP_PROTOCOL` for SDK
integration. Maintain `examples/vela.toml`, language recipes (`examples/rust`,
`examples/go`, `examples/python`, `examples/typescript`), `examples/targets.toml`,
`examples/pull-probes.toml`, `examples/burn-rate-rule.toml`,
reference workload profiles (`examples/profiles/infra-ops/`,
`examples/profiles/agent-dev/`, `examples/profiles/frontier-eval/`), and
`skills/vela/SKILL.md` against the shipped CLI, MCP surfaces
(`vela mcp --stdio` and optional `POST /v1/mcp`), and OpenAPI contract. The
skill directs callers to validate configuration, prefer bounded status/incident
workflows, use explicit diagnostic windows, and inspect coverage, resolution,
and freshness before drawing conclusions.

In standalone `pull.toml`, the pull namespace is implicit. Use up to 64
top-level `[[probe]]` entries with unique `id`, `kind`, `target`, optional
`service`, `interval_ms` (1,000 to 86,400,000) and shorter `timeout_ms` (100 to
30,000). Run at most eight at once. HTTP defaults to GET, expected status 200
and 65,536 response bytes. Allow HEAD, `expected_status` and a smaller
`max_body_bytes`. TCP and TLS use host:port, DNS uses a hostname and unit
checks use an optional absolute `systemctl` path. Send results only through
the configured socket.

Read `[[job]]` with `--jobs` on status or MCP, or `jobs` in an exec policy.
Match `id` and `service` to `job.id` and `service.name`. Use
`expected_interval_ms` for lag and `max_stale_ms` for stale success.
Measure `last_success_timestamp` in Unix seconds alongside
`completions_total` and `failures_total`. Missing success is unknown.
Enable `include_release` under `[signals.traces.red_metrics]` to add
`service.version` (up to 30 ASCII bytes, otherwise `unknown`).
Use `targets.toml` for named targets (`local`, `unix://`, `ssh://`, `https://`,
loopback `http://`) and groups.

- Verified-by: `check:check-spec`
- Verified-by: `test:rust/crates/vela-cli/tests/pull.rs::probe_preflight_bounds_and_examples`
- Verified-by: `test:rust/crates/vela-cli/tests/query_exec_mcp.rs::status_targets_slow_and_release_comparison`
- Verified-by: `test:rust/crates/vela-cli/tests/query_exec_mcp.rs::mcp_stdio_read_only_bounded_session`
- Verified-by: `test:rust/crates/vela-cli/tests/profiles.rs::reference_profiles_pass_strict_preflight_and_schema_validation`

### MODIFIED req-a1m001 @ sha256:d51f829ea9f0: Privilege-separated, zero-dependency `vela-meta` self-observability plane

Provide a dedicated zero-extra-dependency workspace crate `vela-meta`
(`rust/crates/vela-meta`) for bounded Vela self-observability covering five
golden KPI groups (ingest/drop, query/latency, delivery, storage/retention,
and health/budget) without coupling to business telemetry pipelines:
- `vela-meta` must not depend on `vela-fs` or `vela-server`, and must never
  write into business telemetry `data_dir` or OTLP ingest queues.
- Define strictly bounded, constant-memory typed atomic counters, fixed-bucket
  histograms (<= 512 series / <= 32 histograms / <= 256 KiB per-process
  resident state), closed-enum typed meta events containing an explicit
  `Unknown(u32)` variant for forward compatibility and zero free-form user
  strings, and a pluggable `MetaSink` trait.
- Enforce strict privilege separation (`req-p1a5c7`, `req-p2a001`): each
  long-running binary (`vela serve`, `vela pull`) writes optional
  meta snapshots/rings exclusively to its own configured private state
  directory with a hard directory-wide byte cap (default opt-in / bounded);
  `vela pull` never touches collector state or any shared meta directory.
- Short-lived CLI commands (`vela query`, `vela exec`, `vela mcp`, `vela trace`,
  `vela status`) perform zero meta disk I/O by default, optionally emit a
  bounded summary via `--meta-report`, and print a concise single-line stderr
  meta summary on non-zero exits when enabled or when errors occur without
  polluting stdout JSON contracts.

- Verified-by: `test:rust/crates/vela-meta/src/lib.rs::bounded_private_snapshots`
- Verified-by: `test:rust/crates/vela-cli/tests/query_exec_mcp.rs::records_and_meta_report_preserve_stdout_and_private_state`
- Verified-by: `check:release-tooling-check`

### MODIFIED req-c0s001 @ sha256:2330990501e1: Honest `SnapshotFrontierV1` (`snapshot_v1`) and `semantic_hash` separation

Define the domain-neutral `SnapshotFrontierV1` model in `vela-core` (native +
`wasm32`, JSON Schema 2020-12 in `contracts/snapshot-frontier-v1.json`) and
integrate capture and replay across `vela-fs`, `vela-query`, `vela-exec`,
`vela-mcp`, `vela-observability`, and `vela-wasm`:
- **Bounded Canonical Frontier Model (`SnapshotFrontierV1`)**:
  - Carry `v: 1` (`deny_unknown_fields`), deterministic `snapshot_id = "snap_" +
    hex(sha256(JCS(canonical frontier excluding snapshot_id, created_ms,
    pin_ids)))`, `created_ms`, `as_of_ms`, optional `semantic_hash`, optional
    `pin_ids` (`<= 64` safe IDs), and deterministically sorted `targets`
    (`<= 64`, unique `target_id`).
  - Enforce a hard serialized frontier cap `MAX_SNAPSHOT_FRONTIER_BYTES =
    32_768` (32 KiB, well inside the 65,536-byte `vela exec` / HTTP request
    ceiling). **Never truncate a frontier**: if capture would exceed `32 KiB`,
    `budget.max_bytes`, or structural caps (`<= 64` targets, `<= 256` streams
    per target, `<= 64` generation ranges per stream), fail closed with typed
    error `snapshot_too_large`.
  - Each `TargetFrontierV1` records `target_id` (`"local"` on a standalone leaf;
    resolved target ID at a federated coordinator), canonical store `node_id`
    (`<data_dir>/node-id`), sorted `streams` (`<= 256` per target), optional
    `assertions` (`manifest_generation`, `manifest_sha256`, decimal-string
    `last_recorded_ns`, decimal-string `pruned_through_ns`), and optional
    domain-scoped `artifacts` (`manifest_generation`, `manifest_sha256`,
    `domain_key_fingerprint`, optional `pinned_artifact_ids <= 64`, never
    leaking cross-domain metadata).
  - Each `StreamFrontierV1` records `stream_id` (`<kind>/<stream_slug>`),
    range-encoded `generation_ranges: Vec<(u64, u64)>` (`<= 64` sorted disjoint
    closed inclusive intervals covering all non-empty generations overlapping
    `query.range` at capture time; empty newly-created generations with zero
    committed records are omitted), `max_generation: u64` defined strictly over
    the **captured set** (equal to the inclusive end of the last interval in
    `generation_ranges`, or `0` when `generation_ranges` is empty — never an
    uncaptured later stream head), optional decimal-string `max_ordinal`
    (inclusive highest committed record ordinal within that captured
    `max_generation`, `None` when `generation_ranges` is empty), optional 32-hex
    `max_ordinal_epoch` (the exact epoch marker owning `(max_generation,
    max_ordinal)` inside the captured set, NOT merely the stream's latest active
    epoch), optional `pruned_through_ms` (watermark observed at capture time),
    and `legacy: bool`.
- **`semantic_hash`, `query_hash`, and Capture-to-Page-2 Pagination**:
  - Add optional `capture_snapshot: Option<bool>` and
    `snapshot: Option<SnapshotFrontierV1>` to `QueryV1`, and optional
    `semantic_hash`, `snapshot`, `snapshot_status` (`"reproducible" |
    "snapshot_expired"`), and `snapshot_reasons` to `ResultV1` (omitted when
    unused so existing responses and `query_hash` remain byte-identical).
  - Compute `semantic_hash` as `sha256:<64-hex>` over RFC 8785 JCS of the
    normalized query with `budget`, `encoding`, `depth`, `operation.cursor`,
    `snapshot`, and `capture_snapshot` removed, so replaying the same logical
    query under a different `QueryBudget` or `OutputEncoding` preserves
    `semantic_hash`.
  - Verify `snapshot.semantic_hash` (when present) **strictly once at the
    coordinator** (or standalone executor) against the caller's original
    normalized `QueryV1` before any target/tenant/projection rewrite; strip
    `semantic_hash` and rewrite `target_id = "local"` on each per-target leaf
    slice (preserving canonical `node_id` for leaf verification).
  - Exclude `capture_snapshot` and `operation.cursor` from `query_hash` while
    retaining `snapshot` so pagination cursors cannot cross distinct snapshots.
    When a query with `capture_snapshot: true` returns a `next.cursor`
    (`records`, `trace`, `assertions`), bind that cursor to the `query_hash` of
    the **equivalent replay query** (`capture_snapshot = None`,
    `snapshot = Some(captured_frontier)`) so Page 2 passing the returned
    `snapshot` and `cursor` succeeds seamlessly against the captured frontier.
- **Lock-Free Frontier Capture & Honest Replay Verification**:
  - Support `capture_snapshot` and `snapshot` replay on `records`, `trace`,
    `logs`, `aggregate`, `assertions` (all modes), `plan`, and `compare`. Reject
    `snapshot` explicitly (`invalid_argument` / `unsupported_snapshot_operation`)
    on unsupported live-only operations or external non-LogFs sources
    (`victoria_logs`, `journald`, `command`).
  - On replay, restrict `LogFs` reads strictly to generations belonging to
    `generation_ranges` (ignoring new streams absent from the frontier, ignoring
    any generation outside `generation_ranges` including later generations
    `> max_generation`, and within `max_generation` ignoring records with
    `ordinal > max_ordinal` or all records when `generation_ranges` is empty)
    and clamp assertion reads to `min(as_of_recorded_ns,
    frontier.last_recorded_ns)`.
  - Base stream replay honesty on verifying **every captured generation in
    `generation_ranges`** is physically present on disk (raw `active-<g>.jsonl`
    or compressed `seg-<g>.jsonl.zst` passing integrity verification — preserving
    reproducibility across lossless compression via stable `origin.ordinal`),
    verifying the record at `(max_generation, max_ordinal)` still exists with
    matching `max_ordinal_epoch` when `generation_ranges` is non-empty
    (preserving reproducibility across normal restarts that append new epoch
    markers to the same active generation), and verifying capture-time
    `pruned_through_ms` did not cross `query.range.from_ms` (checking live
    `pruned.json` only when `generation_ranges` is empty or unreadable).
    Evicting unpinned generations *after* a pinned historical range advances
    live `pruned.json` for ordinary non-snapshot queries without invalidating
    pinned snapshot replay (verified by an automated historical-range test
    evicting later generations).
  - Report `snapshot_status: "snapshot_expired"` with concrete
    `snapshot_reasons[]` and degraded `coverage` (`partial` or `unavailable`)
    whenever: any captured generation is missing or fails integrity checks;
    `(max_generation, max_ordinal, max_ordinal_epoch)` is missing or mismatched;
    `legacy == true`; capture-time retention (or live retention for an empty
    capture) crossed `query.range.from_ms`; `assertions-v1/` pruned past
    `frontier.pruned_through_ns`, rolled back `manifest_generation`, or became
    unavailable/corrupt; `artifacts` rolled back `manifest_generation`, changed
    `domain_key_fingerprint`, became unavailable/corrupt, or lost/tombstoned any
    ID in `pinned_artifact_ids` (unrelated forward uploads/ref binds do NOT
    expire the frontier); `node_id` mismatches; `snapshot.semantic_hash`
    mismatches at the coordinator; or any federated target in the snapshot is
    missing or expired.
- **Federation, MCP & WASM Boundaries**:
  - Advertise `snapshot_v1` in `ExecHelloV1` and `/v1/capabilities`; fail closed
    when forwarding `capture_snapshot` or `snapshot` to a target lacking
    `snapshot_v1`. Coordinator rewrites each leaf's `"local"` `TargetFrontierV1`
    to the coordinator's resolved `target_id`, merges sorted targets, recomputes
    `snapshot_id`, and stamps coordinator `semantic_hash`.
  - Keep `vela-mcp` strictly at 5 read-only tools (discoverable via
    `vela_describe` topic `snapshot` / `query`).
  - Validate `SnapshotFrontierV1` and `semantic_hash` in `vela-wasm` with the
    same rules as native code.

- Verified-by: `check:check`
- Verified-by: `test:rust/crates/vela-core/src/snapshot.rs::frontier_shape_and_size_fail_closed`
- Verified-by: `test:rust/crates/vela-core/src/snapshot.rs::semantic_and_query_hash_separate_execution_from_question`
- Verified-by: `test:rust/crates/vela-fs/src/frontier.rs::replay_reports_every_kind_of_drift`
- Verified-by: `test:rust/crates/vela-fs/src/frontier.rs::capture_after_list_watermark_catches_concurrent_eviction`
- Verified-by: `test:rust/crates/vela-query/src/snapshots.rs::capture_page_one_then_writes_then_replay_page_two`
- Verified-by: `test:rust/crates/vela-query/src/snapshots.rs::federated_capture_replays_and_scopes_expiry_per_target`
- Verified-by: `test:rust/crates/vela-query/src/snapshots.rs::pinned_historical_snapshot_outlives_later_evictions`
- Verified-by: `test:rust/crates/vela-mcp/src/lib.rs::mcp_exposes_five_readonly_tools_and_enforces_discovery_size_caps`
- Verified-by: `check:check-edge`

### MODIFIED req-c0j001 @ sha256:60bca5a0d48a: Honest bounded `semi_join` and `left_join` modes on `OperationV1::Assertions` (`assertion_joins_v1`)

Complete Vela's bounded relational assertion joins on `OperationV1::Assertions`
across `vela-core`, `vela-query`, `vela-exec`, `vela-mcp`, and
`vela-observability` without adding new MCP tools or query DSL syntax:
- **Typed `AssertionValueFilter` & Join Modes**:
  - Extend `AssertionQuery.mode` to accept `"semi_join"` and `"left_join"` in
    addition to `"lookup"`, `"latest"`, and `"anti_join"`.
  - Add optional `value_filter: Option<AssertionValueFilter>` (`deny_unknown_fields`:
    optional `eq: AssertionValue` and/or optional `state: "active" | "conflict"
    | "retracted"`) permitted only on `semi_join` and `left_join` (rejected with
    `invalid_argument` on other modes).
- **`mode: "semi_join"`**:
  - Scan bounded left-hand `records` or `traces` (`left: "records" | "traces"`,
    default `"records"`) and right-hand assertions respecting `as_of_recorded_ns`,
    `snapshot`, `key`, `lineage_id`, and shared `QueryBudget`.
  - When the right-hand assertion scan is incomplete (`coverage != complete`,
    truncated, pruned/loss gap, or unreachable target), leave `matched` **empty
    (`[]`)**, set `join_honesty: "unverified"`, and degrade `coverage` to
    `"partial"` with concrete `reasons` (never claiming a match when a
    higher-revision retraction or fork could be missing).
  - When the right-hand scan is complete, return `matched` left-hand items having
    at least one resolved assertion chain satisfying `value_filter` (default:
    `state == "active"`). Whenever a candidate chain has an unresolved fork
    (`state == "conflict"`) and `value_filter.state` is not explicitly
    `"conflict"`, never silently pick one variant as matched: emit that target
    in `ambiguous`, set `join_honesty: "unverified"`, and add reason
    `assertion_fork_conflict` without degrading unrelated non-conflicting
    matches or chains to `"unknown"`.
  - Report `unaddressable_count` for legacy left-hand records lacking canonical
    `OriginId` (degrading `join_honesty` to `"unverified"` and `coverage` to
    `"partial"` when non-zero).
- **`mode: "left_join"`**:
  - Return bounded `rows`, each pairing a left-hand `record` or `trace` target
    with `assertions` (latest resolved chains per `(key, lineage_id)` matching
    optional `key`, `lineage_id`, and `value_filter`) and `unmatched: bool`.
  - When the right-hand scan is incomplete, degrade attached chain states to
    `"unknown"`, set `join_honesty: "unverified"`, and set `coverage: "partial"`.
    When the right-hand scan is complete and a single chain is forked, report
    that chain's state as `"conflict"` without degrading unrelated chains on
    other targets.
- **Coordinator-Side Federated Resolution, Capability Negotiation & MCP**:
  - In multi-target federation, leaves **never** apply `value_filter` and
    **never** degrade leaf `coverage` solely due to a fork; leaves return
    unfiltered latest-revision candidate variants plus left targets and report
    `coverage` strictly for scan completeness. The coordinator merges variants
    across all targets first, resolves latest revisions globally, and then
    applies fork detection and `value_filter`.
  - Advertise `assertion_joins_v1` in `ExecHelloV1` and `/v1/capabilities`; fail
    closed when targeting a peer without `assertion_joins_v1`.
  - Document `semi_join`, `left_join`, and `value_filter` in the existing
    `vela_describe` `assertions` stub (`<= 1.5 KiB`), preserving strictly 5
    read-only MCP tools.

- Verified-by: `check:check`
- Verified-by: `test:rust/crates/vela-query/src/assertions.rs::semi_join_matches_values_and_isolates_forks`
- Verified-by: `test:rust/crates/vela-query/src/assertions.rs::left_join_attaches_chains_and_degrades_honestly`
- Verified-by: `test:rust/crates/vela-query/src/assertions.rs::coordinator_resolves_revisions_and_forks_across_targets`
- Verified-by: `check:check-edge`

### MODIFIED req-b0q001 @ sha256:5ee1f7c9b7e0: Honest `OperationV1::Assertions` queries (`lookup`, `latest`, `anti_join`)

Expose bitemporal assertion reads and bounded joins via `OperationV1::Assertions`
(capability `assertions_v1`, OpenAPI `/v1/query`, `vela exec`, CLI, and
existing 5-tool read-only `vela-mcp` via `vela_query` + `vela_describe` stub),
always reading the shared `<data_dir>/assertions-v1/` root:
- Enforce immutable server-bound tenant scoping on every assertion read:
  `AuthContext.tenant_id` from HTTP bearer tokens or `ExecPolicy.tenant_id`
  on `vela exec`; local CLI / `None` maps strictly to `"default"` (never
  unfiltered cross-tenant reads). If `<data_dir>/assertions-v1/` does not
  exist, return `coverage: "unavailable"` (`assertions_store_not_initialized`)
  rather than a `complete` empty set.
- Define explicit `QueryV1.range` and bitemporal semantics across all three
  bounded modes:
  1. `lookup`: return bitemporal assertion records matching optional `target`
     (or bounded `targets <= 256`), `key`, `lineage_id`, optional explicit
     `recorded_range` (`[from_ns, to_ns)`), optional explicit `effective_range`
     (`[from_ns, to_ns)`), `as_of_recorded_ns` (strictly `recorded_time_ns <=
     as_of_recorded_ns`; future `effective_time_ns` remains visible unless
     excluded by `effective_range`), and `include_retracted`. Apply
     `QueryV1.range` to `recorded_time_ns` only when both `recorded_range` and
     `effective_range` are omitted. Order deterministically by
     `(recorded_time_ns, assertion_id)` using `ResultV1.next.cursor` bound to
     cursor-excluded `query_hash` AND pinning page 1's resolved
     `as_of_recorded_ns` inside the cursor for repeatable multi-page reads
     (returning `cursor_expired` when a position is no longer resolvable).
  2. `latest`: resolve the complete chain up to `as_of_recorded_ns` (ignoring
     `QueryV1.range` so late assertions/retractions are never clipped) per
     `(target, key, lineage_id)`, honoring `Retract` (omitting retracted
     lineages unless `include_retracted: true`) and surfacing same-revision
     forks explicitly as `state: "conflict"` with all conflicting variants.
     Across multi-target queries, the coordinator collects matching variants
     from all expected assertion targets before resolving revisions and forks.
     Whenever any expected target is missing, unreadable, truncated, or carries
     manifest `pruned_through_ns` / queue-loss gaps affecting the query, emit
     `coverage: "partial"` and mark affected entries `state: "unknown"`—never
     returning a stale pre-retraction value as authoritative.
  3. `anti_join`: constrain ONLY the left-hand `records` or `traces` cohort by
     `QueryV1.range` (capped by `budget.max_rows`), while resolving right-hand
     assertions across the complete chain up to `as_of_recorded_ns` across all
     expected assertion targets on the coordinator before computing absence.
     Count legacy `records` lacking `OriginId` explicitly in
     `unaddressable_count` rather than reporting them as missing assertions.
     Whenever the right-hand assertion scan across any expected target is not
     `complete` (unavailable, partial, unverified, truncated, or impacted by
     pruned/loss gaps), report `coverage: "partial"` and `anti_join_honesty:
     "unverified"` with explicit reasons—never claiming absence from an
     incomplete right-hand scan.
- Support federated drill-down to authorized targets advertising
  `assertions_v1: true`.

- Verified-by: `test:rust/crates/vela-query/src/pages.rs::assertion_lookup_latest_join_and_federation`
- Verified-by: `test:rust/crates/vela-query/src/pages.rs::assertion_legacy_gap_and_comparison_honesty`
- Verified-by: `test:rust/crates/vela-cli/tests/query_exec_mcp.rs::assertion_cli_busy_and_exec_tenant`
- Verified-by: `test:rust/crates/vela-mcp/src/lib.rs::mcp_exposes_five_readonly_tools_and_enforces_discovery_size_caps`
- Verified-by: `check:check`

### MODIFIED req-a0f003 @ sha256:cc248f115f8e: Honest trace correlation with capability-gated pagination and exact `sum_exact` aggregation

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

### MODIFIED req-q1p002 @ sha256:a1d08bf5486b: Zero-daemon remote exec, target resolver, and deterministic federation merge

Provide `vela exec` speaking a length-delimited or line-framed versioned
`QueryV1` → `ResultV1` protocol over stdin/stdout, with `--hello` capability
negotiation (protocol versions, supported operations, limits, node identity)
and `--policy <file>` read-only enforcement (maximum window, maximum result
bytes, allowed operations, forced redaction, and disallowing untrusted
arbitrary paths or `command` sources) suitable for SSH `authorized_keys`
`ForceCommand` sandboxing.

Provide a declarative `targets.toml` resolver supporting `local`, `unix`,
`ssh`, and `https`/`http` transports (with optional per-target
`bearer_token_file`) and named target groups, usable via `--target` / `--at`.
SSH transport must always pass `BatchMode=yes`, invoke fixed `vela exec` argv
without ever interpolating user filters, paths, or CEL expressions into a
remote shell, and enforce bounded fan-out concurrency (default 8) and
per-target deadlines. Remote HTTP targets carrying `bearer_token_file` require
verified `https://` (plaintext `http://` with bearer tokens is permitted only
for explicit loopback addresses), enforce strict deadlines and response byte
caps, and never forward credentials across redirects or origins. When a target
times out or fails, return available results immediately with
`coverage: "partial"`, explicit `missing` / `pending` targets, and per-target
attempt reasons.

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
  two targets resolving to the same node, signal, and half-open window);
  preserve `PartitionIdentity` metadata on every leaf result and combine coverage conservatively against `scope.expected`.

- Verified-by: `test:rust/crates/vela-cli/tests/query_exec_mcp.rs::exec_hello_policy_and_offline_roundtrip`
- Verified-by: `test:rust/crates/vela-query/src/exec.rs::ssh_argv_enforces_batch_mode_and_fixed_command`
- Verified-by: `test:rust/crates/vela-query/src/exec.rs::exec_policy_rejects_unsafe_options_and_enforces_allowed_ops`
- Verified-by: `test:rust/crates/vela-cli/tests/query_exec_mcp.rs::federation_retains_local_answer_on_timeout`
- Verified-by: `test:rust/crates/vela-query/src/lib.rs::federated_merge_matches_single_partition_query_when_complete`
- Verified-by: `test:rust/crates/vela-core/src/protocol.rs::federated_log_merge_preserves_adr0004_discard_boundary`
- Verified-by: `test:rust/crates/vela-core/src/protocol.rs::federated_topk_reports_uncertainty_when_omitted_upper_bound_exists`
- Verified-by: `test:rust/crates/vela-core/src/protocol.rs::partition_disjointness_rejects_hub_and_edge_overlap`
- Verified-by: `test:rust/crates/vela-query/src/federation.rs::tests::partitions_prove_disjointness_by_canonical_identity`
- Verified-by: `test:rust/crates/vela-query/src/federation.rs::tests::mixed_resolutions_must_not_overlap_in_time`

## Verification

- Verified-by: check:check
- Verified-by: check:release-tooling-check
- Verified-by: test:rust/crates/vela-cli/tests/query_service.rs::removed_hub_and_relay_settings_fail_with_a_migration_message
