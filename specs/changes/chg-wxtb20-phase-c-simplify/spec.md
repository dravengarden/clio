# Phase C: simplify product surface, remove multi-tenancy and overbuilt auxiliary subsystems

## Context

Vela is a single-owner, ultra-low-cost, 100% OpenTelemetry-compatible local
telemetry blackbox (`vela serve`) and zero-SPOF diagnostic engine (`vela` CLI
and read-only 5-tool stdio MCP) targeting three domain-neutral workloads:

1. **Infrastructure and service observability** (`infra-ops`);
2. **Full-sequence AI agent execution tracing and analysis** (sessions, turns,
   LLM calls, tool calls, subagent links, running-span lifecycles, exact
   token/cost accounting);
3. **High-performance evaluation analytics** built on top of Vela's immutable
   telemetry.

During Stages B0, B1, and C, several auxiliary subsystems were implemented under
multi-tenant SaaS threat models: four separate bearer-token HTTP listeners
(`[query_api]`, `[assertions_api]`, `[artifacts_api]`, `[pins_api]`),
per-domain HMAC-keyed Artifact CAS with 8-level rollup trees and physical pack
redaction (`~2.1k LOC`), multi-lineage bitemporal `assertions-v1/` with
federated fork-resolution joins (`~2.4k LOC`), public `SnapshotFrontierV1`
replay (`~1.1k LOC`) and cross-stream `pins.json` (`~1.9k LOC`), a dedicated
`vela-meta` crate, legacy `clio` compatibility layers, unused remote sinks
(`remote.otlp`, `remote.command`), unused read sources (`victoria_logs`,
`command`), and multi-registry packaging (npm, PyPI, crates.io).

None of these overbuilt surfaces are active in production, yet together they
carry ~10k+ LOC of maintenance weight and obscure the core storage/query path
before Phase D (P2 Unix query socket + durable transition log) and Phase E
(SOTA columnar storage and query engine). Because v0.4.0 is an explicit
semver-breaking cutover with zero backward-compatibility obligation, we simplify
first, then build the SOTA columnar engine, and finally reintroduce **minimal,
single-owner** replacements where the agent-tracing and eval workloads genuinely
need them (a simple `sha256` Local Blob Store + zstd pack for $O(N^2)$ agent
context payloads, and a lightweight append-only Annotations store).

## Options & Trade-offs

| Option | Pros | Cons |
|---|---|---|
| A. Keep all Stage B0/B1/C subsystems intact during Phase E | No short-term churn | Carries ~10k LOC of multi-tenant listeners, locks, and tests across a complete storage rewrite |
| B. Delete all agent/eval primitives indiscriminately | Smallest surface | Breaks full-sequence agent tracing (`full` traces, canonical `records`, `OriginId`, `span.started/heartbeat`, `gen_ai.*` scrubbing, `i128` `sum_exact`) |
| **C. Prune overbuilt multi-tenant/unused surfaces while preserving Stage A core (chosen)** | Drops ~10k+ LOC immediately; keeps the entire lossless agent-tracing & compute foundation intact; unblocks Phase D/E; allows clean ~300–500 LOC single-owner Blob Store & Annotations rebuilds post-Phase E | Breaking v0.4.0 CLI/config/OpenAPI removals; `chg-n0s034` note on server-side artifacts is superseded until the minimal Local Blob Store lands |

## Decision & Invariants

1. **Preserve the lossless Agent-tracing & Eval foundation (Stage A core)**:
   - Keep `signals.traces.mode = "full"` (`req-b20010`), running-span lifecycles
     `span.started`/`span.heartbeat`/`span.ended` (`req-a1s001`), credential-scoped
     `gen_ai.*`/`*.token_count.*`-safe scrubbing (`req-a0f001`), on-disk epoch
     markers, `OriginId`, and canonical projected `OperationV1::Records`
     (`req-a1r001`), trace cursor pagination and exact `i128` `sum_exact`
     (`req-a0f003`), bounded read-only `OperationV1::Plan` (`req-b0q002`), and
     internal page-1 cursor pinning inside `vela-query` for repeatable pagination.
   - Keep `remote.webhook` temporarily until Phase D/P2 moves alert notification
     and fallback webhooks to `vela uplink`.
   - Keep `fs_security.rs` unchanged in this package; ACL simplification is a
     separate high-risk change package.
2. **Remove overbuilt multi-tenant and auxiliary subsystems**:
   - Remove `assertions-v1/`, `[assertions_api]`, `vela assert`, OTLP assertion
     mappings, `OperationV1::Assertions` (`lookup`/`latest`/`anti_join`/`semi_join`/`left_join`),
     and Cohort `OperationV1::Compare` (`req-b0a001`, `req-b0a002`, `req-b0q001`,
     `req-c0j001`; narrow `req-b0q002` to `OperationV1::Plan` only).
   - Remove multi-tenant keyed `Artifact CAS`, `artifacts-v1/`, `[artifacts_api]`,
     `vela artifact`, and `allow_artifact_evidence` (`req-b1c001..003`).
   - Remove public `SnapshotFrontierV1`, `vela snapshot`, `pins.json`,
     `pins.lock`, `[pins_api]`, and `vela pin` (`req-c0s001`, `req-c0p001`).
     Data preservation for eval/agent workloads will use per-stream long
     retention and lightweight run/session export bundles rather than
     cross-stream retention locks.
   - Remove `[query_api]`, bearer-token multi-tenancy (`tenant_id` /
     `QuotaPolicy` / `security_domain`), and HTTP `POST /v1/mcp` (`req-p2s002`).
     Local agents use `vela mcp --stdio` and the zero-SPOF CLI; Phase D adds a
     single `SO_PEERCRED`-authorized Unix query socket enforcing `ExecPolicy`
     ceilings.
   - Remove the `vela-meta` workspace crate, `--meta-report`, and
     `--meta-state-dir` (`req-a1m001`); keep `/healthz` and `/stats`.
   - Remove `victoria_logs` and `command` adapters from `vela-sources` (keep
     `log_fs`, `ndjson_file`, `journald`).
   - Remove `remote.otlp` and `remote.command` sinks (`req-b20019` removed;
     `req-b20015..017`, `req-b20020`, `req-b20029` narrowed to `remote.webhook`).
   - Remove legacy `clio` fallbacks (`clio_def`, `clio.*` attributes/keys,
     `CLIO_CONFIG`) and `vela ingest` / `examples/profiles/{agent-dev,frontier-eval}`
     (fold `infra-ops` defaults into `examples/vela.toml`). Legacy 0.1 JSONL
     layout reading inside `vela-fs` is deferred to Phase E's full storage
     replacement to avoid conflict with Phase A (`chg-crfy8d`).
   - Remove npm, PyPI, and crates.io publication pipelines and packaging
     manifests (`distribution.md`); retain the Nix flake and GitHub Release
     static musl Linux (`x86_64`, `aarch64`) + `darwin-arm64` binary archives
     with full hygiene and `cargo deny` gates.
3. **Post-Phase E rebuild path (recorded for architectural continuity)**:
   - After Phase E's columnar storage and Phase D's Unix socket land, reintroduce
     (in separate scoped packages): (a) a single-owner `sha256` Local Blob Store
     with zstd packs (~300–500 LOC) for large agent context/tool payloads, and
     (b) a single-owner append-only Annotations store (~300–500 LOC) for late
     eval scores and human review labels.

## Migration / Compatibility

- **Breaking v0.4.0 cutover**: No backward compatibility is preserved for
  removed TOML sections (`[query_api]`, `[assertions]`, `[assertions_api]`,
  `[artifacts]`, `[artifacts_api]`, `[pins_api]`, `[[remote.otlp]]`,
  `[[remote.command]]`, `signals.assertions.*`, `storage.max_pin_*`), removed
  CLI subcommands (`assert`, `artifact`, `snapshot`, `pin`, `ingest`), removed
  `QueryV1` operations (`assertions`, `compare`), removed `sources.json` kinds
  (`victoria_logs`, `command`), or `CLIO_CONFIG` / `clio_def` / `clio.*`
  fallbacks. Unknown TOML fields continue to fail `vela config check`.
- **Living spec cleanup at close**: `specs/domains/artifacts.md`,
  `specs/domains/snapshots.md`, `specs/domains/meta-observability.md`, and
  `specs/domains/spool-and-service.md` become empty of requirements upon close
  and are removed together with their area registrations in
  `specs/vasco-spec.ts` and `docs/INDEX.md`; `specs/domains/assertions.md`
  retains only `req-b0q002` (`OperationV1::Plan`).
- **Published registries**: Previously published npm, PyPI, and crates.io
  versions are deprecated externally rather than yanked; no new versions are
  published to those registries.
- **Supersession note on `chg-n0s034`**: `chg-n0s034` previously noted keeping
  `[query_api]`, `[artifacts_api]`, `[assertions_api]`, `[pins_api]`, and
  `req-b1c001..003`. This package supersedes that note; Hub drill-down
  (`req-h8b006`) operates over the Phase D Unix query socket and will expose
  the minimal Local Blob Store once rebuilt post-Phase E.

## Delta

### MODIFIED req-4z8q2n @ sha256:c47f3df4d122: Independent diagnostics

`vela-query` owns the shared diagnostic query engine, target resolver,
deterministic federation merger, application status derivation, and incident
packet assembly used identically by `vela-observability` and `vela-mcp`, while
`vela-wasm` exposes the canonical `vela-core` validation, hashing, status, and
merge primitives to serverless runtimes with identical semantics.
`vela-observability` reads local stores directly for query, trace, aggregation,
metrics, errors, status, slow-trace inspection, release comparison, tail, and
statistics without requiring a running collector, Hub, serverless worker, or
remote sink. Zero-daemon cross-machine diagnostics run over `vela exec` via SSH
or local Unix sockets without shell interpolation. Multi-source queries
continue to support independent local backends (`log_fs`, `ndjson_file`,
`journald`) via `vela-sources`; coverage, resolution, freshness, and
source/target attempts distinguish verified evidence from missing or
unverifiable input.

- Verified-by: `test:rust/crates/vela-server/src/server.rs::otlp_http_ingests_protobuf_json_gzip_and_metrics_are_readable_offline`
- Verified-by: `test:rust/crates/vela-sources/src/lib.rs::fallback_chain_recovers_when_primary_source_is_unavailable`
- Verified-by: `test:rust/crates/vela-cli/tests/query_exec_mcp.rs::exec_hello_policy_and_offline_roundtrip`
- Verified-by: `test:rust/crates/vela-cli/tests/query_exec_mcp.rs::mcp_stdio_read_only_bounded_session`
- Verified-by: `test:rust/crates/vela-query/src/lib.rs::local_query_status_errors_slow_and_perf_compare_work_offline`

### REMOVED req-b0a001 @ sha256:a13af5009c5b: Bitemporal multi-lineage Assertion model and durable `assertions-v1/` storage

### REMOVED req-b0a002 @ sha256:957e69329a92: Separated authenticated Assertion API (writes & pins), CLI commands, and bounded OTLP mapping

### REMOVED req-b0q001 @ sha256:c5f25f9f2edf: Honest `OperationV1::Assertions` queries (`lookup`, `latest`, `anti_join`)

### MODIFIED req-b0q002 @ sha256:392c30addf98: Bounded read-only `OperationV1::Plan`

Expose bounded read-only `OperationV1::Plan` (capability `plan_v1`) via
`QueryV1`, `vela-query`, `vela exec`, CLI, and the 5-tool read-only `vela-mcp`
(`vela_query` + `vela_describe` stubs, strictly 5 tools), reusing Vela's
compute engine with zero new query DSL syntax:
- Represent the inline plan in `vela-core` as a bounded JSON `Value`
  (`<= 48 KiB` serialized so complete requests fit inside the 65,536-byte
  transport ceiling across `vela exec` and stdio MCP), decoded into
  `vela_compute::PlanV1` and compiled/executed via `vela-cel` (`cel-v1`) and
  `vela-compute` inside `vela-query`.
- Preserve checked `i128` accumulation in `vela-compute` integer `Sum`
  reduction (`reduce.rs`) so `OperationV1::Plan` emits exact decimal-string
  `sum_exact` alongside `count`, `count_if`, `min`, `max`, `first`, `last`,
  `histogram`, and `Track` outputs without spurious `i64` overflow.
- Enforce strictly read-only execution: reject any plan declaring webhooks,
  remote sinks, durable decision writes, or external side effects before
  execution (`invalid_argument`). Reject `evaluation_ms` exceeding the
  authorized policy window; if any plan window extends outside
  `[query.range.from_ms, query.range.to_ms)`, mark affected window outputs
  `coverage: "partial"` with reason `window_exceeds_query_range`.
- Enforce effective limits as `caller QueryBudget ∩ ExecPolicy ∩ vela-compute`
  state/row/CPU ceilings. Across multi-target fan-out, return explicit
  per-target results (`merge_mode: "per_target"`).

- Verified-by: `test:rust/crates/vela-mcp/src/lib.rs::mcp_exposes_five_readonly_tools_and_enforces_discovery_size_caps`
- Verified-by: `test:rust/crates/vela-compute/src/reduce.rs::assertion_plan_sum_preserves_wide_integer`
- Verified-by: `check:check`

### REMOVED req-b1c001 @ sha256:7e9ece1a6ddb: Domain-isolated Artifact CAS (WAL + compacted index), deterministic rollup tree manifests, pack storage, and keyed physical redaction

### REMOVED req-b1c002 @ sha256:38ef0b2dc9fc: Race-free, fail-closed root-ledger and Assertion-aware Artifact GC

### REMOVED req-b1c003 @ sha256:1870e32da22a: Streaming separated `[artifacts_api]`, CLI `vela artifact`, and bounded `vela_evidence` inspection

### REMOVED req-c0s001 @ sha256:82abe4bb5872: Honest `SnapshotFrontierV1` (`snapshot_v1`) and `semantic_hash` separation

### REMOVED req-c0p001 @ sha256:b6b239f40380: Bounded owner-managed durable `LogFs` retention pins (`pins.json`), host-operator `[pins_api]`, and unified `vela snapshot` / `vela pin` CLI

### REMOVED req-c0j001 @ sha256:3e2966180fce: Honest bounded `semi_join` and `left_join` modes on `OperationV1::Assertions` (`assertion_joins_v1`)

### REMOVED req-a1m001 @ sha256:a9a999aa241f: Privilege-separated, zero-dependency `vela-meta` self-observability plane

### REMOVED req-p2s002 @ sha256:99e461decce5: Separated read-only Query API and Streamable HTTP MCP

### MODIFIED req-r8c3p5 @ sha256:a8e34e8c1e28: Source adapters

Support these three read-only local source kinds:

| Kind | Input | Coverage potential |
| --- | --- | --- |
| log_fs | Stream, service collection or server data directory | complete |
| ndjson_file | NDJSON path, optional field map | complete |
| journald | Journal, optional unit | unverified |

The chain does not require a running collector to perform diagnostics.

A version 1 `log_fs` entry represents one source attempt. Prefer a flat
stream with policy, active or segment files. Otherwise read direct service
directories under `logs/`, or stream children of a supplied collection,
in directory name order. Readers require only read access and take no
owner lock. An empty logs directory is complete. Report unreadable, damaged
or symlink-skipped children as partial and keep readable evidence.

- Verified-by: `test:rust/crates/vela-cli/tests/compute.rs::data_dir_query_and_sources`
- Verified-by: `test:rust/crates/vela-cli/tests/compute.rs::data_dir_refuses_symlinks`

### MODIFIED req-4k7v2p @ sha256:33bee70ca1b0: Shared source validation

Require version 1, names of 1–128 Unicode characters, supported local kinds
(`log_fs`, `ndjson_file`, `journald`), and integer priorities of 0–1000. File
sources require a non-null path. Runtime loading and CLI validation use the
same validated parser; constructing a chain directly also validates the
configuration before creating adapters.

- Verified-by: `test:rust/crates/vela-sources/src/lib.rs::source_config_schema_bounds_and_required_fields`
- Verified-by: `test:rust/crates/vela-cli/tests/validation.rs::source_validation_matches_runtime_and_cli`

### MODIFIED req-b20015 @ sha256:45950a665985: Local-first isolation

Remote delivery defaults to disabled. The collector notifies webhook observers
for accepted logs only, after local append. Sinks use independent worker
queues, sharing immutable record references and using nonblocking queue
admission. A full or closed queue or exceeded 8 MiB per-sink queued-byte budget
drops the outbound job, not its local evidence.

### MODIFIED req-b20016 @ sha256:81bbf14a1162: Explicit outbound selection

Webhook routes require an error/fatal severity floor (defaulting to fatal).
Dynamic outbound attributes are allowlisted, with an empty list dropping
dynamic attributes by default. Sanitize outbound values and diagnostics; raw
local records are not wholesale alert payloads.

- Verified-by: `test:rust/crates/vela-server/src/remote.rs::text_only_severity_triggers_alert_and_redacts_nested_secrets`

### MODIFIED req-b20017 @ sha256:cb4db2fba4d7: Transport and budgets

Signed webhooks use the capped event envelope, episode cooldown, and hourly
event budgets; webhook event budget is charged on successful delivery.

- Verified-by: `test:rust/crates/vela-server/src/remote.rs::webhook_sink_signs_verifies_and_respects_budget_only_on_delivery`

### REMOVED req-b20019 @ sha256:ee70f43c635c: OTLP acknowledgment and retry

### MODIFIED req-b20020 @ sha256:47d549f3acf0: Delivery observability

Expose per-sink sent, retried, dropped, rejected, backlog, last successful
delivery time and last error via stats. Redact diagnostics rather than expose
endpoint credentials or downstream response secrets. A successful local ingest
is not a guarantee of remote delivery.

- Verified-by: `test:rust/crates/vela-server/src/server.rs::stats_response_with_configured_sink_matches_openapi_schema`

### MODIFIED req-m1p001 @ sha256:64bed5e28a9a: Read-only 5-tool Vela MCP server

Provide `vela mcp --stdio` backed by the `vela-observability-mcp` (`vela_mcp`)
crate calling `vela_query` in-process (never spawning CLI subprocesses). Expose
exactly five strictly read-only MCP tools with zero mutating, administrative,
or shell-execution capabilities:
1. `vela_describe`: progressive discovery returning a `<= 1 KiB` root catalog
   (available operations, authorized targets, defaults) or a `<= 1.5 KiB`
   compact TypeScript type stub plus limits/facets for a requested topic or
   operation. Invalid arguments on other tools return a concise error with the
   matching compact stub for one-turn self-correction.
2. `vela_status`: bounded entry-point health overview (`<= 4 KiB` default)
   returning per-service state, RED snapshot, open episodes, and freshness.
3. `vela_query`: canonical read-only execution of `QueryV1` across local or
   authorized remote targets with explicit opt-in `encoding: "rows"`.
4. `vela_evidence`: authorized drill-down by `EvidenceRef`, `episode_key`,
   `error_group`, or `trace_id`, returning a deterministic bounded incident
   packet (`<= 8–16 KiB` default, hard ceiling `64 KiB`, `summary` vs
   `diagnostic` views; `full` requires explicit policy opt-in).
5. `vela_job`: status retrieval or caller-owned cancellation for asynchronous
   or partial-continuation diagnostic handles.

Enforce Compact JSON (no indentation, semantic key order, preserving `false`
and `0`, explicit `"[redacted]"` for redacted projected fields, no duplicate
`structuredContent` + JSON `text` payloads, no TOON/TRON), escape control
characters and bound untrusted string fields, mark every telemetry response
with `telemetry_untrusted: true`, construct follow-up handles exclusively from
typed identifiers, and enforce effective permissions as
`ExecPolicy ∩ budget`.

- Verified-by: `test:rust/crates/vela-cli/tests/query_exec_mcp.rs::mcp_stdio_read_only_bounded_session`
- Verified-by: `test:rust/crates/vela-mcp/src/lib.rs::mcp_exposes_five_readonly_tools_and_enforces_discovery_size_caps`
- Verified-by: `test:rust/crates/vela-mcp/src/lib.rs::mcp_query_evidence_and_columnar_rows_scrub_and_bound_outputs`
- Verified-by: `check:check-edge`

### MODIFIED req-q1p001 @ sha256:08d8671bb9eb: Canonical QueryV1 and ResultV1 contract

Define a versioned, domain-neutral `QueryV1` request and `ResultV1` response
model in `vela-core` (compiling to both native Rust and `wasm32`, without
depending on `vela-compute`) and execute it via `vela-query`. `QueryV1` uses a
typed discriminated operation union covering `status`, `logs`, `records`,
`aggregate`, `metrics`, `trace`, `errors.top`, `errors.show`,
`errors.compare`, `slow.top`, `slow.show`, `perf.compare`, `episodes`, and
`plan`, with explicit target selection, UTC half-open time range
`[from_ms, to_ms)` (explicitly adapting inclusive local `QuerySpec` bounds so
adjacent windows never double-count), explicit `budget` (`deadline_ms`,
`max_targets`, `max_rows`, `max_bytes`, `max_groups`), explicit opt-in
`encoding` (`objects` default, `rows` columnar opt-in — never auto-switched),
bounded cursor pagination reusing `ResultV1.next.cursor` for `records` and
`trace`, optional bounded field projection (`select`, `include_body`,
`include_definition`) on `records`, and deterministic `query_hash` (SHA-256
over canonical RFC 8785 JCS of the normalized request with pagination `cursor`
excluded so all pages share one stable hash).

`ResultV1` emits compact semantic-key-order JSON preserving `false` and `0`,
and carries five orthogonal honesty dimensions: `coverage`
(`complete | unverified | partial | unavailable`), `resolution`
(`l0 | l1 | l2 | mixed`), `as_of_ms` (freshness watermark), `population`, and
`truncated`, plus `scope` (`expected`, `answered`, `missing`, and per-target
`attempts`), `telemetry_untrusted: true`, optional `authority`
(`estimated | metered | authoritative`), exact `i64`/`i128` integer
preservation with optional decimal-string `sum_exact` on aggregate groups
(negotiated via `sum_exact_v1` alongside numeric `sum`), always-decimal-string
encoding for fixed 64-bit fields on `records` (`*_unix_nano`,
`origin.generation`, `origin.ordinal`), and tagged integer encoding
(`{"@t":"i64","v":"..."}` / `{"@t":"u64","v":"..."}`) for dynamic values
exceeding 53-bit IEEE-754 safe integer precision. Enforce single-owner
`ExecPolicy` read-only ceilings without multi-tenant identities.

- Verified-by: `test:rust/crates/vela-core/src/protocol.rs::query_v1_canonical_hash_and_half_open_bounds`
- Verified-by: `test:rust/crates/vela-core/src/protocol.rs::columnar_rows_preserves_zero_and_false`
- Verified-by: `test:rust/crates/vela-core/src/protocol.rs::algebraic_merge_combines_exp_histograms_and_exact_i64_counts`
- Verified-by: `test:rust/crates/vela-cli/tests/query_exec_mcp.rs::exec_hello_policy_and_offline_roundtrip`
- Verified-by: `test:rust/crates/vela-query/src/pages.rs::records_exact_projection_reopen_and_expiration`
- Verified-by: `test:rust/crates/vela-query/src/pages.rs::trace_parent_pagination_and_exact_leaf_sum`
- Verified-by: `test:rust/crates/vela-core/src/protocol.rs::records_projection_validation`
- Verified-by: `test:rust/crates/vela-core/src/protocol.rs::exact_sum_identity_missing_and_overflow`
- Verified-by: `check:check`

### MODIFIED req-q1p002 @ sha256:4528edff817b: Zero-daemon remote exec, target resolver, and deterministic federation merge

Provide `vela exec` speaking a length-delimited or line-framed versioned
`QueryV1` → `ResultV1` protocol over stdin/stdout, with `--hello` capability
negotiation (protocol versions, supported operations, limits, node identity)
and `--policy <file>` read-only enforcement (maximum window, maximum result
bytes, allowed operations, forced redaction, and disallowing untrusted
arbitrary paths) suitable for SSH `authorized_keys` `ForceCommand` sandboxing.

Provide a declarative `targets.toml` resolver supporting `local`, `unix`, and
`ssh` transports and named target groups, usable via `--target` / `--at`.
SSH transport must always pass `BatchMode=yes`, invoke fixed `vela exec` argv
without ever interpolating user filters, paths, or CEL expressions into a
remote shell, and enforce bounded fan-out concurrency (default 8) and
per-target deadlines. When a target times out or fails, return available
results immediately with `coverage: "partial"`, explicit `missing` / `pending`
targets, and per-target attempt reasons.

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
  preserve `PartitionIdentity` metadata on every leaf result and combine
  coverage conservatively against `scope.expected`.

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

### MODIFIED req-p3e001 @ sha256:295fb3118f0a: Zero-dependency vela-wasm bridge over vela-core

Provide the `vela-observability-wasm` (`vela_wasm`) crate (`cdylib` targeting
`wasm32-unknown-unknown` plus native `rlib` for unit tests) depending strictly
on existing workspace crates (`vela-observability-core`, `serde`, `serde_json`
— zero external JS/WASM bindgen crates, passing `cargo deny check`). Expose a
hardened linear-memory ABI (`vela_alloc`, `vela_free`, and versioned UTF-8 JSON
entry points) executing directly on `vela_core`:
- `QueryV1` normalization, validation, and canonical RFC 8785 JCS `query_hash`.
- Deterministic federation merges (`merge_log_suffix` with ADR-0004
  `discard_max_ts`, algebraic metric/aggregate + `ExpHistogram` merge validating
  `ExpHistogram::is_valid()` prior to any scale arithmetic, Top-K error-group
  merge with `[lo, hi]` bounds, and `PartitionIdentity` disjointness checks).
- Deterministic `ServiceStatusV1` derivation (`unknown != healthy`,
  measurement vs application health separation).

Enforce explicit allocation ownership, checked pointer/length bounds, input
byte caps, aggregate linear-memory limits, and output byte ceilings so
malformed or adversarial inputs fail closed with structured JSON errors without
trapping. Verify native-vs-WASM golden parity and adversarial ABI safety inside
`just check`.

- Verified-by: `check:check-edge`
- Verified-by: `test:rust/crates/vela-wasm/src/lib.rs::golden_parity`
- Verified-by: `test:rust/crates/vela-wasm/src/lib.rs::adversarial_abi`
- Verified-by: `test:rust/crates/vela-core/src/metrics.rs::reject_invalid_scales_before_merge`

### MODIFIED req-b20029 @ sha256:8b73e94410f7: Remote table defaults and validation

Remote sinks are opt-in via `[[remote.webhook]]` until Phase D moves
notification delivery to `vela uplink`. Names must be unique. Webhook defaults
to fatal, `vela.episode_key`, 4 KiB payload, 30 events/hour, five-minute
cooldown and queue capacity 128. Require valid endpoints, explicit severity
floor, and signing secret files.

- Verified-by: `test:rust/crates/vela-server/src/config.rs::rejects_invalid_log_policy_and_unsupported_remote_options`
- Verified-by: `test:rust/crates/vela-server/src/config.rs::rejects_unknown_fields_and_missing_remote_allowlist`

### MODIFIED req-b20030 @ sha256:8d22dd70bec3: Preflight and startup

`vela config check --file` validates TOML, listeners, writable storage and
socket parents, sizes, durations, remote settings and secret files (reading
`VELA_CONFIG` when `--file` is omitted). JSON reports carry ok and diagnostics;
warnings do not by themselves fail preflight, errors exit 1. Startup uses the
validated config and secret contents from the same load. Diagnostics must not
expose supplied secrets, invalid endpoint credentials or raw invalid config
values.

- Verified-by: `test:rust/crates/vela-server/src/config.rs::valid_config_with_secret_passes_preflight`
- Verified-by: `test:rust/crates/vela-server/src/config.rs::round16_config_errors_never_leak_values_or_listen_secrets`

### MODIFIED req-b20031 @ sha256:a0a0bf226d2d: Integration contract

Applications use official OpenTelemetry SDKs or standard OTLP/HTTP, not
proprietary Vela SDKs or ingest child processes. Use `OTEL_SERVICE_NAME`,
`OTEL_EXPORTER_OTLP_ENDPOINT`, and `OTEL_EXPORTER_OTLP_PROTOCOL` for SDK
integration. Maintain `examples/vela.toml`, language recipes (`examples/rust`,
`examples/go`, `examples/python`, `examples/typescript`), `examples/targets.toml`,
`examples/pull-probes.toml`, `examples/burn-rate-rule.toml`, and
`skills/vela/SKILL.md` against the shipped CLI, stdio MCP surface
(`vela mcp --stdio`), and OpenAPI contract. The skill directs callers to
validate configuration, prefer bounded status/incident workflows, use explicit
diagnostic windows, and inspect coverage, resolution, and freshness before
drawing conclusions.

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
Use `targets.toml` for named targets (`local`, `unix://`, `ssh://`) and groups.

- Verified-by: `check:check-spec`
- Verified-by: `test:rust/crates/vela-cli/tests/pull.rs::probe_preflight_bounds_and_examples`
- Verified-by: `test:rust/crates/vela-cli/tests/query_exec_mcp.rs::status_targets_slow_and_release_comparison`
- Verified-by: `test:rust/crates/vela-cli/tests/query_exec_mcp.rs::mcp_stdio_read_only_bounded_session`

### MODIFIED req-3k7n5w @ sha256:9a0f37bdfdb3: Record and definition lines

A stored log record carries required local receive time
(`received_unix_nano`) and optional source/observed times, severity
number/text, body, attributes, dropped attribute count, flags, trace/span
IDs and event name. A `res` reference resolves against a preceding
file-local `{"vela_def":"res","id":...}` definition containing resource and
instrumentation scope (including schema URLs when present). Definitions are
re-emitted on rotation; they are not query records.

- Verified-by: `test:rust/crates/vela-fs/src/tests.rs::files_hold_definition_lines_and_records`
- Verified-by: `test:rust/crates/vela-fs/src/tests.rs::definitions_are_reemitted_per_file_after_rotation_and_reuse`

### MODIFIED req-a1r001 @ sha256:7ff000a9987b: On-disk epoch markers, immutable origin identity, and projected canonical `records` read path

Persist durable stream-owner epoch markers, assign an immutable domain-neutral
origin identity on append, and expose a bounded canonical `records` read path:
- On stream open, reopen, rotation, or rollback in `vela_fs`, persist a
  file-local epoch marker `{"vela_def":"epoch","epoch":"<32-hex>",
  "start_ordinal":<u64>}` before appending records so every appended record has
  a stable on-disk `(epoch, generation, ordinal)` that never changes across
  restarts or generation reopens. Form `OriginId { node_id, stream_id, epoch,
  generation, ordinal }` at local/federated read boundaries. Legacy records
  without a preceding `"epoch"` marker always omit `origin`. Treat producer
  `log.record.uid` strictly as a deduplication hint; identify spans by
  `(trace_id, span_id)` and surface duplicate span-ID collisions explicitly in
  conflicts rather than silently overwriting.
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
  `ResultV1.next.cursor` pagination (bound to cursor-excluded `query_hash` and
  internal page-1 frontier pinning, returning `cursor_expired` on pruned
  generations), strict `max_rows` / `max_bytes` ceilings, and
  `telemetry_untrusted: true`.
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

### MODIFIED req-e1d001 @ sha256:9cea163d0810: Unified OTLP exception normalization, failure classification, and deterministic error grouping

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

### MODIFIED req-b20032 @ sha256:d6d39a5b7fdb: Release inventory

Distribution uses the Nix flake and GitHub Release binary archives only;
publication to npm, PyPI, and crates.io is retired. The release matrix
(`packaging/release-matrix.json`, schema `vela-release-matrix`) enumerates
three targets: `x86_64-unknown-linux-musl`, `aarch64-unknown-linux-musl`, and
`aarch64-apple-darwin`, producing three GitHub archives
(`vela-{version}-{triple}.tar.gz`) with SHA-256 sidecars. Full GitHub release
publication requires the matrix archive inventory and verified hashes. See the
matrix contract test (`tests/release/matrix.sh`).

- Verified-by: `check:release-tooling-check`

### MODIFIED req-b20033 @ sha256:a010248089ee: Lockstep versions

The authoritative version is the Rust workspace package version; every
workspace crate inherits it. Generate release archive metadata from that
version. See version validation (`scripts/release-version`).

- Verified-by: `check:release-tooling-check`

### MODIFIED req-b20034 @ sha256:55def6114cf7: Native executable distinction

Linux release archives contain stripped static musl ELF executables without a
dynamic interpreter or needed libraries. Apple silicon releases contain an
arm64 Mach-O executable targeting macOS 11.0, with system-library dependencies
only, no DWARF segment or `LC_RPATH`. See
[native hygiene checks](../../tests/package/check-artifact-hygiene.sh).

- Verified-by: `check:release-tooling-check`

### MODIFIED req-b20035 @ sha256:1bd770af5ca1: Reproducibility and acceptance

Build and verify matrix sidecars, archive layout and native binary hygiene. The
archive builder normalizes archive metadata; the
[archive test](../../tests/release/archive.sh) verifies byte stability when
input mtimes change. Do not generalize these proofs to native executables.

- Verified-by: `check:release-tooling-check`

### MODIFIED req-b20036 @ sha256:cbce33235163: Public artifact hygiene

Scan the repository and release archives for private strings. Native artifact
hygiene rejects build and personal paths and debug sections. See
[private-string scan](../../tests/package/scan-private-strings.py).

- Verified-by: `check:release-tooling-check`

### MODIFIED req-b20037 @ sha256:030266449362: CI and publication

CI runs `just check` and `just release-tooling-check`. Workflows pin actions by
full commit SHA, disable checkout credential persistence, and deploy `site/`
for documentation. `scripts/build-site` renders the Markdown documents into the
static site and fails on a link to a missing file or heading. The site loads no
third-party resources. Release workflows run on published tags to verify and
attach GitHub Release binary archives and sidecars. See the
[workflow contract](../../tests/release/workflows.sh).

- Verified-by: `check:release-tooling-check`

## Verification

- Verified-by: `check:check`
- Verified-by: `check:check-edge`
- Verified-by: `check:release-tooling-check`
- Verified-by: `check:check-spec`
