# Durable client spool, separated query/MCP HTTP API, atomic hub/relay import, and BurnRate profiles

## Context

Phase 1 (`chg-ba8bx5`) shipped the canonical `QueryV1`/`ResultV1` contract in
`clio-core` (native + `wasm32`), the shared `clio-query` federation engine,
zero-daemon `clio exec` (`local`, `unix`, `ssh`), application health/probes
(`clio status`, `clio slow`, `clio compare`, `[[probe]]`, `[[job]]`), opt-in
release RED dimensions, and the strictly read-only 5-tool `clio mcp --stdio`
server.

Phase 2 builds the self-hosted service, spooling, forwarding, and SLO-alerting
layer on top of those same primitives without compromising Clio's local-first,
zero-SPOF, zero-application-backpressure foundations:

1. **Best-effort durable client spool & paced drain (`clio-spool` + `clio ship`)**:
   Edge nodes need bounded, crash-safe local spooling when an upstream Hub or
   Forward Relay is unreachable, configurable capacity profiles (`tiny`,
   `standard`, `generous`, plus explicit per-field overrides so well-resourced
   machines are not capped to tiny defaults), configurable overflow eviction
   policies, and paced/isolated recovery draining that never blocks or slows
   local application OTLP ingestion.
2. **Separated read-only HTTP Query API & HTTP MCP in `clio serve`**:
   Remote AI agents, federated coordinators, and future dashboards need an
   opt-in HTTP/Unix read-only surface (`POST /v1/query`, `GET /v1/capabilities`,
   `POST /v1/mcp`) isolated from OTLP ingress (`:4318`) with independent
   listeners, credentials, budgets, and an immutable server-bound authenticated
   execution context (`tenant_id`, allowed targets, `QuotaPolicy`), plus
   authenticated `https://` (and local `http://`) transport support in
   `targets.toml`.
3. **Owner-side atomic `batch_id` idempotent import & self-hosted Hub / Forward Relay roles**:
   Intermittent or NAT-restricted edge nodes need a shared `BatchEnvelopeV1`
   contract supporting both direct Hub import (`POST /v1/import/batch` with
   single-point atomic `(tenant_id, node_id, batch_id)` commit & SHA-256
   verification) and temporary store-and-forward relaying (`POST /v1/relay/push`,
   `POST /v1/relay/lease`, `POST /v1/relay/ack` with lease-fenced deletion)
   whose exact wire semantics carry straight into Phase 3 serverless edge relays
   (`FWD-01`–`FWD-07`).
4. **Generic multi-window `BurnRate` alerting profiles**:
   Operators need standard multi-window SLO error-budget burn-rate alerting in
   `clio-compute` (fast/slow window pairs, `min_events >= 1` noise guards,
   checked integer/rational math, and honest `coverage` algebra) without
   product-specific rules.

## Options & Trade-offs

### Option A: Embed spooling, outbound shipping, and query/hub/relay HTTP on the OTLP ingest listener

- *Pros*: Fewer sockets and config files.
- *Cons*: Violates `I5` and `FWD-06` because `clio-server` acquires connection
  permits before routing or authentication; query bursts, relay traffic, or
  recovery drains can starve OTLP ingestion and widen credential blast radius.

### Option B: Require a third-party message broker (Kafka/NATS/Redis) for relay and spooling

- *Pros*: Mature queueing features.
- *Cons*: Destroys single-binary simplicity, raises machine and cloud costs,
  introduces a central SPOF, and diverges from the Phase 3 stateless HTTP +
  object-storage relay wire contract.

### Option C: Dedicated `clio-spool` + standalone `clio ship`, isolated opt-in `[query_api]` / `[hub]` / `[relay]` listeners, single-point atomic `BatchEnvelopeV1` storage, and `clio-compute` `BurnRate` (Recommended)

- *Pros*: Complete isolation of OTLP ingest, read-only query/MCP, hub/relay
  ingest, and outbound shipping; zero external infrastructure dependencies;
  configurable resource profiles (`tiny`/`standard`/`generous`); ADR-0001
  compatible single-file atomic batch+receipt commit; exact wire parity with
  Phase 3 stateless Worker + R2 Forward Relay (`FWD-01`–`FWD-07`);
  deterministic `BurnRate` replay with virtual clocks.
- *Cons*: Introduces one new workspace crate (`clio-spool`) and additional
  preflight and contract verification tests.

## Decision & Invariants

Adopt **Option C**, preserving invariants `I1`–`I7` and `FWD-01`–`FWD-07`
(Phase 3 adds serverless metering reconciliation `FWD-08`):

1. **Zero Application Backpressure (`I5`, `FWD-06`)**: Local OTLP ingestion
   never shares listeners, connection permits, or locks with `[query_api]`,
   `[hub]`, `[relay]`, or `clio ship`. `clio ship` runs with explicit byte caps,
   bandwidth pacing, bounded concurrency, and best-effort OS priority isolation
   (`tiny` / `standard` / `generous` profiles plus per-field overrides).
2. **Summary-First Shipping (`I1`)**: Default outbound shipping exports only
   allowlisted `L1` summaries, `L2` episode transitions, and `L3` critical
   alerts/error rollups; raw `L0` relay requires explicit opt-in and strict caps.
3. **Crash-Safe Batch State Machine (`FWD-03`, `FWD-04`, `FWD-05`, `FWD-07`)**:
   Sealed spool batches transition `.ready -> .inflight -> acked (deleted)` or
   `.rejected` (bounded quarantine on permanent/partial rejections regardless
   of HTTP status, never blind-replayed). Every state rename and delete syncs
   the parent directory; an exclusive lock serializes `run` and `drain`;
   ambiguous writes retain deterministic `(batch_id, payload_sha256)` into
   explicit reconciliation using a dedicated slot independent of ordinary drain
   concurrency. Overflow eviction targets `.ready` batches only (never
   unresolved `.inflight`), and unsupported future envelope versions (`v > 1`)
   are preserved unread without deletion or reinterpretation.
4. **Separated Read-Only Query & HTTP MCP Surface (`I6`)**: `[query_api]` in
   `clio.toml` is disabled by default, binds its own dedicated listener with
   independent connection/body/concurrency/deadline limits, requires bearer
   tokens for non-loopback binds, validates `Origin` (including loopback) and
   `MCP-Protocol-Version` on `POST /v1/mcp` (`GET` returns `405`; JSON-RPC
   notifications return `202`), and propagates one immutable server-bound
   authenticated execution context (`tenant_id`, authorized targets, policy
   bounds) uniformly across `POST /v1/query`, all five MCP tools, evidence
   lookups, job ownership, and federation.
5. **Tenant-Scoped At-Least-Once Relay + Single-Point Atomic Hub Import**:
   Hub and Relay listeners are strictly separated from OTLP ingest (`:4318`),
   enforce distinct producer vs drainer permissions and per-tenant quotas, and
   scope identity to `(authenticated_tenant_id, authorized_node_id, batch_id)`.
   Hub import commits payload and receipt as a single atomic immutable file
   (write temp → fsync → rename → dir fsync, compatible with ADR-0001) with
   serialized per-key admission (`200 deduplicated: true` on identical
   `payload_sha256`, `409 Conflict` on digest mismatch). Relay `push` shares
   the same idempotency semantics, and Relay `ack` deletes atomically only when
   the active unexpired `lease_id`, `batch_id`, and `payload_sha256` match.
6. **Honest `BurnRate` Algebra & Valid Webhook Contract**: Multi-window
   `BurnRate` requires `min_events >= 1`, `short_window < long_window`, and
   matching verified populations, uses checked integer/rational comparisons,
   freezes pending/clearing timers when any pair is `unknown` (`req-p2e003`),
   and emits valid `WebhookEvent` payloads (`tier: "l2" | "l3"`, priority in
   `routing_hints`, valid `QueryV1` ops in `suggested_queries`, plus
   `EvidenceRef`).
7. **Public Repository Hygiene**: All new crates, configs, OpenAPI routes,
   JSON Schemas, examples, and tests remain 100% public, MIT-licensed, and free
   of private hostnames or product names (`just release-tooling-check`).

## Migration / Compatibility

- All existing `clio.toml`, `pull.toml`, `targets.toml`, CLI subcommands,
  `clio exec`, `clio mcp --stdio`, OTLP `/v1/{logs,metrics,traces}`, and
  `WebhookEvent` contracts remain 100% backward-compatible.
- `[query_api]`, `[hub]`, and `[relay]` in `clio.toml` are opt-in and disabled
  by default; existing `clio.toml` files require zero changes.
- `targets.toml` continues to accept `local`, `unix://`, and `ssh://`, while
  additively accepting `https://` (and loopback-only `http://` when carrying
  bearer tokens) with optional `bearer_token_file` and zero cross-origin
  credential forwarding.
- `spec/openapi.yaml` and `contracts/batch-envelope-v1.json` additively
  document `/v1/query`, `/v1/capabilities`, `/v1/mcp`, `/v1/import/batch`, and
  `/v1/relay/{push,lease,ack}`.

## Delta

### MODIFIED req-4z8q2n @ sha256:0f909be3974e: Independent diagnostics

`clio-query` owns the shared diagnostic query engine, target resolver,
deterministic federation merger, application status derivation, and incident
packet assembly used identically by `clio-cli`, `clio-mcp`, and the separated
read-only HTTP query/MCP surface in `clio-server`. `clio-cli` reads local
stores directly for query, trace, aggregation, metrics, errors, status,
slow-trace inspection, release comparison, tail, and statistics without
requiring a running collector, hub, relay, or remote sink. Zero-daemon
cross-machine diagnostics run over `clio exec` via SSH or local Unix sockets
without shell interpolation, while `targets.toml` additionally supports
authenticated `https://` (and loopback `http://`) read-only query targets.
Durable best-effort outbound spooling and paced recovery drain live in
`clio-spool` and standalone `clio ship` without blocking local ingestion.
Multi-source queries continue to support independent backends via
`clio-sources`; coverage, resolution, freshness, and source/target attempts
distinguish verified evidence from missing or unverifiable input.

- Verified-by: `test:rust/crates/clio-server/src/server.rs::otlp_http_ingests_protobuf_json_gzip_and_metrics_are_readable_offline`
- Verified-by: `test:rust/crates/clio-sources/src/lib.rs::fallback_chain_recovers_when_primary_source_is_unavailable`
- Verified-by: `test:rust/crates/clio-cli/tests/query_exec_mcp.rs::exec_hello_policy_and_offline_roundtrip`
- Verified-by: `test:rust/crates/clio-cli/tests/query_exec_mcp.rs::mcp_stdio_read_only_bounded_session`
- Verified-by: `test:rust/crates/clio-query/src/lib.rs::local_query_status_errors_slow_and_perf_compare_work_offline`

### MODIFIED req-q1p002 @ sha256:c7b32529066c: Zero-daemon remote exec, target resolver, and deterministic federation merge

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

### MODIFIED req-b20031 @ sha256:8ddbe99ffbdd: Integration contract

Applications use official OpenTelemetry SDKs or standard OTLP/HTTP, not
proprietary Clio SDKs or ingest child processes. Use `OTEL_SERVICE_NAME`,
`OTEL_EXPORTER_OTLP_ENDPOINT`, and `OTEL_EXPORTER_OTLP_PROTOCOL` for SDK
integration. Maintain `examples/clio.toml`, language recipes (`examples/rust`,
`examples/go`, `examples/python`, `examples/typescript`), `examples/targets.toml`,
`examples/pull-probes.toml`, `examples/ship.toml`, `examples/burn-rate-rule.toml`,
and `skills/clio/SKILL.md` against the shipped CLI, MCP surfaces
(`clio mcp --stdio` and optional `POST /v1/mcp`), and OpenAPI contract. The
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
loopback `http://`) and groups, and `ship.toml` for standalone durable client
spooling and paced recovery drain (`clio ship check|status|run|drain`).

- Verified-by: `check:check-spec`
- Verified-by: `test:rust/crates/clio-cli/tests/pull.rs::probe_preflight_bounds_and_examples`
- Verified-by: `test:rust/crates/clio-cli/tests/query_exec_mcp.rs::status_targets_slow_and_release_comparison`
- Verified-by: `test:rust/crates/clio-cli/tests/query_exec_mcp.rs::mcp_stdio_read_only_bounded_session`

### ADDED req-p2s001: Durable client spool and paced recovery drain

Provide the `clio-spool` crate and standalone `clio ship` (`check`, `status`,
`run`, `drain`) executing outside the application and OTLP ingest critical path
so telemetry forwarding never blocks or degrades primary workloads (`I5`,
`FWD-06`). Read local committed telemetry read-only and advance a synced
shipper checkpoint only after sealing a deterministic `BatchEnvelopeV1` into
the spool. Support configurable resource profiles (`tiny`, `standard`,
`generous`) plus explicit per-field overrides so well-resourced hosts are not
constrained to low-resource defaults:
- `tiny`: `max_bytes = 32 MiB`, `max_rate_bytes_per_sec = 64 KiB/s`,
  `concurrency = 1`, `max_batch_bytes = 256 KiB`.
- `standard`: `max_bytes = 512 MiB`, `max_rate_bytes_per_sec = 1 MiB/s`,
  `concurrency = 2`, `max_batch_bytes = 1 MiB`.
- `generous`: `max_bytes = 4 GiB`, `max_rate_bytes_per_sec = 16 MiB/s`,
  `concurrency = 4`, `max_batch_bytes = 4 MiB`.

Persist immutable sealed spool files via write-fsync-rename with parent
directory fsync after renames and deletes, serialized by an exclusive spool
owner lock across `run` and `drain`: `.ready` → `.inflight` → deleted on
confirmed ACK, or `.rejected` (bounded quarantine cap) on permanent/partial
rejections regardless of HTTP status without blind replay (`FWD-05`). Preserve
`(batch_id, payload_sha256)` across crashes and ambiguous writes into explicit
reconciliation (`FWD-04`) using a dedicated reconciliation slot independent of
ordinary drain concurrency (`FWD-03`). Enforce configurable overflow eviction
over `.ready` files only (`drop_oldest` or `drop_lowest_priority` preserving
`l3_alert`/`l2_episode` ahead of `l1_summary`/`raw_relay`) with durable drop
accounting; never evict unresolved `.inflight` batches and never delete or
reinterpret unknown future envelope versions (`v > 1`, `FWD-07`). Pace drains
via token-bucket bandwidth limits, bounded concurrency, exponential backoff
with jitter, `Retry-After` honor, and best-effort OS scheduling/I/O priority
isolation. Default shipping exports only allowlisted `L1` summaries, `L2`
episodes, and `L3` critical alerts (`I1`).

- Verified-by: `manual:Automated tests to be anchored in clio-spool and clio-cli/tests/ship.rs during implementation.`

### ADDED req-p2s002: Separated read-only Query API and Streamable HTTP MCP

Extend `clio serve` with an opt-in, disabled-by-default `[query_api]` surface
bound to an independent TCP or Unix listener isolated from OTLP ingress
(`:4318`) with separate connection, body-byte, concurrency, and deadline
semaphores so diagnostic bursts never contend with OTLP ingestion (`I5`).
Require explicit bearer-token authentication (`bearer_token_file` or named
`[[query_api.tokens]]` entries mapping each token to a server-bound `tenant_id`,
authorized target scope, and read-only policy bounds) for non-loopback binds
and fail closed on misconfiguration, missing secrets, or unauthorized requests.

Propagate one immutable server-bound authenticated execution context across all
query and MCP paths (including `clio_evidence`, `clio_job` ownership, and
federation target filtering), overriding any client-supplied `tenant_id`:
- `GET /v1/capabilities`: returns `ExecHelloV1` version, supported operations,
  node identity, and enforced budget ceilings.
- `POST /v1/query`: accepts canonical `QueryV1` JSON, enforces `QuotaPolicy`
  and read-only policy limits, and returns canonical `ResultV1` JSON.
- `POST /v1/mcp` (opt-in `enable_mcp`): exposes the strictly read-only 5-tool
  JSON-RPC 2.0 MCP surface (`clio_describe`, `clio_status`, `clio_query`,
  `clio_evidence`, `clio_job`) with identical Compact JSON, discovery byte
  caps, redaction, and `telemetry_untrusted: true` invariants, validating
  `Origin` (including loopback DNS-rebinding checks) and `MCP-Protocol-Version`,
  returning `202 Accepted` for JSON-RPC notifications and `405 Method Not
  Allowed` on `GET /v1/mcp`.

- Verified-by: `manual:Automated tests to be anchored in clio-server, clio-mcp, and clio-cli integration tests during implementation.`

### ADDED req-p2s003: Atomic batch_id idempotent Hub import and self-hosted Forward Relay

Define the canonical, `wasm32`-compatible `BatchEnvelopeV1` wire type in
`clio-core` (with JSON Schema 2020-12 in `contracts/batch-envelope-v1.json`,
deterministic test vectors, and OpenAPI 3.1 parity in `spec/openapi.yaml`)
carrying `v`, `batch_id`, `node_id`, `tier` (`l1_summary | l2_episode |
l3_alert | raw_relay`), `signal`, `created_ms`, `from_ms`, `to_ms`,
`payload_encoding` (`json | zstd_json`), `payload_sha256` (exact SHA-256 of
the encoded payload bytes, streamable independently of metadata for `FWD-01`
native object pass-through), and explicit encoded/decoded byte limits.

Provide two opt-in, disabled-by-default authenticated HTTP roles in `clio serve`
bound strictly to dedicated listener(s) separated from OTLP ingress (`:4318`)
with independent connection/body/concurrency/I/O limits, distinct producer vs
drainer token roles, and per-tenant byte/count quotas:
1. **Self-hosted Hub import (`POST /v1/import/batch`)**: validates envelope
   bounds, verifies `payload_sha256`, binds `(authenticated_tenant_id,
   authorized_node_id, batch_id)` from server auth, and commits imported
   `L1`/`L2`/`L3` payload and receipt as one single atomic immutable file
   (write temp → fsync → rename → dir fsync, compatible with ADR-0001) under
   serialized per-key admission with startup `.tmp` cleanup. Re-delivery of an
   already committed `(tenant_id, node_id, batch_id)` with identical
   `payload_sha256` returns `200 OK` (`deduplicated: true`) without duplicating
   data; a mismatched digest returns `409 Conflict` without mutating state.
   Imported hub batches preserve `PartitionIdentity` (`node_id`, `signal`,
   half-open `[from_ms, to_ms)`, `resolution`) so federated queries reject or
   deduplicate overlapping populations rather than double-counting.
2. **Self-hosted Forward Relay (`POST /v1/relay/push`, `POST /v1/relay/lease`,
   `POST /v1/relay/ack`)**: provides bounded temporary store-and-forward
   buffering (`max_bytes`, `max_age`, `lease_ttl_ms`) scoped to authorized
   `(tenant_id, node_id)`. `push` is idempotent on `(tenant_id, node_id,
   batch_id, payload_sha256)` (`200 deduplicated: true` / `409 Conflict`);
   `lease` returns `(batch_id, lease_id, lease_expires_ms, payload_sha256)` and
   releases expired leases for redelivery; `ack` deletes atomically only when
   the active unexpired `lease_id`, `batch_id`, and `payload_sha256` match
   (rejecting stale leases with `409 Conflict`). Support pull-draining a relay
   into a Hub via `clio ship` (ACKing only after confirmed durable Hub import).

- Verified-by: `manual:Automated tests to be anchored in clio-core, clio-server, and clio-cli integration tests during implementation.`

### ADDED req-p2s004: Generic multi-window BurnRate alerting profiles

Extend `clio-compute` with a domain-neutral, versioned multi-window SLO
`BurnRate` alerting profile (`BurnRateSpec`, usable in `RuleV1` / `PlanV1` and
validated by `clio rule check`, `clio plan check`, and `clio replay`) without
hardcoding product names or business semantics (`req-c7m2p4`, `I7`).

A `BurnRateSpec` declares an `slo_target` in `(0.0, 1.0)`, `min_events >= 1`,
and one or more ordered short+long window pairs (`short_window < long_window`,
such as `5m`/`1h` fast burn for high priority and `30m`/`6h` slow burn for
lower priority) with positive burn-rate thresholds. Evaluate burn rates using
checked wide-integer / rational cross-multiplication over matching verified
numerator/denominator populations, propagating `Coverage`, `population`, and
`reasons` faithfully (`req-c7m8w5`):
- A pair fires only when **both** short and long windows exceed the configured
  burn-rate threshold, meet `min_events`, and carry verified sufficient
  coverage.
- Partial/unverified coverage, mismatched populations, arithmetic overflow, or
  counts below `min_events` yield explicit `unknown` / non-firing state with
  concrete reasons and freeze pending/clearing timers (`req-p2e003`) without
  falsely triggering or silently clearing an active firing episode.
- When multiple pairs fire simultaneously, deterministic priority precedence
  selects the highest severity pair under one stable episode identity.
- Transitions emit standard `Episode` records and schema-valid `WebhookEvent`
  payloads (`tier: "l2" | "l3"`, priority in bounded `routing_hints`, valid
  typed `QueryV1` ops in `suggested_queries`, and `EvidenceRef`), verified for
  exact parity under virtual-clock replay.

- Verified-by: `manual:Automated tests to be anchored in clio-compute and clio-cli/tests/compute.rs during implementation.`

## Verification

- `nix develop -c just check`
- `nix develop -c just release-tooling-check`
- `nix develop -c vasco spec check-anchors --all`
- `nix develop -c vasco spec check-diff origin/main..HEAD`
