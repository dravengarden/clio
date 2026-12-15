# Canonical query protocol, zero-daemon remote exec, app health/probes, and read-only Clio MCP

## Context

Clio v0.3.0 (`fda71a4`) ships a single Rust binary for local OTLP/HTTP telemetry
ingestion (`clio serve`), privilege-separated Linux journald and Prometheus
acquisition (`clio pull`), bounded compute (`clio-compute`, `clio-cel`,
`clio-promql`), error-aware trace diagnostics (`errors_slow`, pending-ancestor
LRU, deterministic `clio.error.group`, pre-drop span RED metrics), and lock-free
offline CLI diagnostics (`query`, `agg`, `trace`, `metrics`, `errors`).

To evolve Clio into a complete, ultra-low-cost, AI-first observability toolkit
spanning logs, metrics, errors, traces, application health/performance, and
critical alerting across a smooth deployment spectrum — without losing Clio's
zero-SPOF, zero-daemon, local-first foundations — four structural gaps must be
closed first (Phase 1):

1. **Diagnostic logic lives inside `clio-cli` rather than a shared library.**
   Error diagnostics, RED enrichment, and trace correlation live in CLI modules,
   preventing HTTP services, remote executors, and MCP servers from sharing one
   canonical query engine without brittle subprocess wrapping.
2. **No canonical wire query/result contract or zero-daemon cross-machine
   transport.** Operators and AI agents cannot execute bounded queries across
   multiple hosts without running a central collector or assembling ad-hoc shell
   commands.
3. **Missing application health/status, black-box probing, and latency/release
   regression views.** Users have raw signals and `errors compare`, but lack a
   deterministic derived health view (`unknown != healthy`), privilege-separated
   black-box probes (`http`, `tcp`, `tls_cert`, `dns`, `systemd_unit`),
   background-job freshness monitoring, and slow-trace / release performance
   comparison.
4. **No AI-first MCP surface and minor OpenAPI/contract drift.** AI agents must
   invoke raw CLI subcommands with verbose flags; `spec/openapi.yaml` omits the
   shipped `/v1/traces` ingest path; and `WebhookEvent` / `EvidenceRef` need
   backward-compatible additive fields for pluggable external delivery apps and
   multi-node evidence locators.

This Phase 1 architecture change establishes the canonical protocol, crate
boundaries, zero-daemon remote execution, app health/probes, and read-only Clio
MCP, while explicitly reserving clean, domain-neutral extension hooks for
subsequent phases:
- **Phase 2**: durable client spool & paced recovery drain (`clio ship` with
  configurable `tiny` / `standard` / `generous` profiles), separated read-only
  `clio serve` Query API & HTTP MCP, owner-side atomic `batch_id` idempotent
  import, self-hosted Hub/Relay roles, and generic `BurnRate` alerting profiles.
- **Phase 3**: ultra-low-cost serverless edge Relay (stateless Worker + object
  storage pass-through) and optional Summary Hub (packed `(node, 5m)` rows +
  `clio-core` WASM + opt-in doorbell WebSocket), governed by strict data-plane
  invariants (`FWD-01`–`FWD-08`).
- **Phase 4**: read-only Dashboard UI as a standard client of the same
  `QueryV1`/`ResultV1` contract, plus optional external metering/billing
  adapters.

## Options & Trade-offs

### Option A: Wrap existing `clio` CLI subcommands from an external MCP / Hub service

- *Pros*: Fast initial prototype without refactoring `clio-cli`.
- *Cons*: Fragile stdout parsing, divergent JSON schemas per subcommand, no
  shared federation merge algebra across native Rust and `wasm32`, high token
  overhead from mirroring dozens of CLI commands as MCP tools, and shell
  injection risk when forwarding flags over SSH.

### Option B: Adopt an embedded SQL engine (e.g. DataFusion) and centralize raw logs by default

- *Pros*: Familiar query syntax for humans and LLMs; single central query store.
- *Cons*: Unbounded query expressiveness undermines deterministic pushdown and
  honest coverage proofs; binary and `wasm32` bundle sizes explode (incompatible
  with serverless edge budgets); centralizing raw `L0` telemetry increases
  network and storage cost by 100x–1,000x and creates a correlated SPOF.

### Option C: Canonical typed `QueryV1`/`ResultV1` IR in `clio-core` + `clio-query` + `clio-mcp` + zero-daemon `clio exec` (Recommended)

- *Pros*: One canonical protocol and deterministic merge engine compiled to both
  native Rust and `wasm32`; zero-daemon cross-machine diagnostics over SSH
  (`clio exec` with `BatchMode=yes` and optional `ForceCommand` policy sandbox);
  compact 5-tool read-only MCP with progressive TypeScript stub discovery and
  bounded incident packets; clean evolution path to Phase 2–4 services, relays,
  delivery apps, external metering, and dashboards with zero semantic drift.
- *Cons*: Requires upfront crate extraction (`clio-query`, `clio-mcp`) and
  disciplined time-window / coverage / merge contract tests before building
  distributed services.

## Decision & Invariants

Adopt **Option C**. The following architectural invariants govern Phase 1 and
constrain all subsequent phases:

1. **I1 · Locality (Edge-First)**: Raw `L0` logs, spans, and raw samples stay on
   the producing machine by default. Queries move to the data; central hubs and
   relays store only allowlisted, bounded, redacted `L1` summaries, `L2`
   transitions, `L3` critical alerts, and `EvidenceRef` locators.
2. **I2 · Zero-SPOF Independence**: Mode 0 pure-CLI local and SSH diagnostics
   must continue to work when collectors, hubs, and relays are stopped or
   unreachable.
3. **I3 · One Semantic Contract**: CLI, HTTP/OpenAPI, Clio MCP, `wasm32`
   adapters, and future dashboards compile to and return the same canonical
   `QueryV1` / `ResultV1` types and shared `clio-core` merge and coverage
   algebra.
4. **I4 · Honest Multi-Dimensional Results**: Every result reports four-valued
   `coverage` (`complete | unverified | partial | unavailable`) orthogonally to
   `resolution` (`l0 | l1 | l2 | mixed`), `as_of_ms` (freshness), `population`,
   `truncated`, and `trace_completeness`. Unknown or missing data is never
   coerced into `healthy` or zero.
5. **I5 · Zero Application Backpressure**: Acquisition, diagnostics, probing,
   and future durable spooling/forwarding must never block application OTLP
   ingestion or share locks with application workloads.
6. **I6 · Read-Only AI Security Boundary**: Clio MCP is strictly read-only,
   tags all telemetry outputs with `telemetry_untrusted: true`, enforces byte
   and row budgets server-side, generates follow-up query handles solely from
   typed IDs/hashes, and evaluates effective authorization as the intersection
   `caller ∩ coordinator ∩ target policy ∩ budget` (the data-owning node policy
   is always the final arbiter).
7. **I7 · Domain-Neutral Extensibility**: Public Clio schemas never hardcode
   private fleet names, notification providers, or pricing models. External
   delivery apps plug in via the signed `WebhookEvent` / Delivery App contract;
   external metering/billing services plug in via server-bound `tenant_id`,
   exact `i64` integer counters, half-open UTC `[from, to)` windows, optional
   `authority` markers (`estimated | metered | authoritative`), and pluggable
   `QuotaPolicy` / `Entitlement` admission hooks.
8. **Reserved Phase 2/3 Forwarding & Serverless Guardrails (`FWD-01`–`FWD-08`)**:
   Bulk relay bytes bypass application-level serverless/actor buffering and use
   stateless native object pass-through (`FWD-01`); stateful WebSockets are
   non-authoritative doorbells only, never primary uplink transport (`FWD-02`,
   per-node opt-in default-off); reconciliation retains isolated concurrency
   slots (`FWD-03`); ambiguous writes retain identity into explicit
   reconciliation (`FWD-04`); partial batch rejections park in `.rejected`
   without blind replay (`FWD-05`); forwarding/spooling isolates OS resources
   with configurable `tiny`/`standard`/`generous` profiles (`FWD-06`); schema
   evolution uses expand/dual/backfill/contract rollback hygiene (`FWD-07`);
   and serverless cost gates reconcile against provider-metered usage
   (`FWD-08`).

## Migration / Compatibility

- **Existing CLI subcommands remain backward-compatible**: `clio query`,
  `clio agg`, `clio trace`, `clio metrics`, `clio errors`, `clio plan`,
  `clio rule`, `clio replay`, `clio schema`, `clio capabilities`, `clio pull`,
  and `clio serve` preserve existing flags, JSON outputs, and exit codes
  (`0` complete, `3` partial/unverified, `1` unavailable/error, `2` usage).
- **Time semantics bridge**: `QueryV1` uses half-open UTC `[from_ms, to_ms)`.
  Adapters bridging local `QuerySpec` (inclusive `to_ms`) translate
  millisecond bounds explicitly (`to_ms - 1`, rejecting empty/inverted ranges)
  so adjacent windows never double-count boundary events.
- **Additive wire contracts**:
  - `WebhookEvent` adds optional `generation`, `tier`, `routing_hints`, and
    `suggested_queries` fields; existing v1 webhook signing vectors remain
    valid unchanged.
  - `EvidenceRef` adds `"clio"` to `hints[].kind` with `clio://` locator
    syntax; existing v1 hint kinds (`log_fs`, `journald`, `victoria_logs`,
    `trace`) remain valid unchanged.
  - `spec/openapi.yaml` documents `/v1/traces` alongside `/v1/logs` and
    `/v1/metrics` and keeps contract parity with `contracts/`.
- **Public repository hygiene**: All crates, specs, contracts, schemas, and
  examples remain 100% public, MIT-licensed, and free of private hostnames or
  product-specific identifiers (`just release-tooling-check` / `scan-private`).

## Delta

### MODIFIED req-4z8q2n @ sha256:fac45b6614c1: Independent diagnostics

`clio-query` owns the shared diagnostic query engine, target resolver,
deterministic federation merger, application status derivation, and incident
packet assembly used identically by `clio-cli`, `clio-mcp`, and future HTTP
query surfaces. `clio-cli` reads local stores directly for query, trace,
aggregation, metrics, errors, status, slow-trace inspection, release
comparison, tail, and statistics without requiring a running collector, hub,
or remote sink. Zero-daemon cross-machine diagnostics run over `clio exec`
via SSH or local Unix sockets without shell interpolation. Multi-source
queries continue to support independent backends via `clio-sources`; coverage,
resolution, freshness, and source/target attempts distinguish verified
evidence from missing or unverifiable input.

- Verified-by: `test:rust/crates/clio-server/src/server.rs::otlp_http_ingests_protobuf_json_gzip_and_metrics_are_readable_offline`
- Verified-by: `test:rust/crates/clio-sources/src/lib.rs::fallback_chain_recovers_when_primary_source_is_unavailable`
- Verified-by: manual:Verify `clio-query` and `clio-mcp` execute identical fixtures with `clio serve` stopped and over `clio exec` stdio transport.

### MODIFIED req-b20021 @ sha256:110eb3919ee5: Wire event

The outbound Delivery App contract is [OpenAPI](../../../spec/openapi.yaml) and
its deterministic [signed vector](../../../spec/vectors/webhook-signed.json). An
event carries event ID, occurrence timestamp, kind (alert or test), state
(firing or resolved), error/fatal severity, machine, service, episode key,
summary, scalar attributes, and an evidence reference; event name is optional.
To support domain-neutral external delivery apps without coupling Clio to any
notification provider, an event may also carry optional additive `generation`
(positive integer recurrence counter separating new incidents from delivery
retries), `tier` (`l2` or `l3`), bounded `routing_hints` (such as generic
triage or meta-alert routing labels), and `suggested_queries` (bounded typed
query references derived solely from typed identifiers/hashes, never raw
telemetry text). Event IDs are 8–128 bytes, episode keys at most 256 bytes,
and summaries at most 512 bytes. Unknown fields are rejected. Validate the
event and its evidence reference before delivery while preserving full v1
vector compatibility when additive fields are absent.

- Verified-by: `test:rust/crates/clio-server/src/remote.rs::webhook_sink_signs_verifies_and_respects_budget_only_on_delivery`
- Verified-by: `test:rust/crates/clio-core/src/webhook.rs::validates_openapi_webhook_vector`
- Verified-by: manual:Verify additive `generation`, `tier`, `routing_hints`, and `suggested_queries` serialize within the 4,096-byte redacted cap and keep v1 vector parity.

### MODIFIED req-b20024 @ sha256:960682f7aa9e: Live evidence reference

Require machine and service (1–128 bytes each), RFC3339 from/to with from no
later than to, optional 32-character lowercase hexadecimal trace ID, and 1–8
hints. Each hint has a kind (`log_fs`, `journald`, `victoria_logs`, `trace`,
or `clio`) and nonempty locator up to 512 bytes; `clio` locators use the
canonical `clio://<target>/<signal>/<stream>` selector form for multi-node
evidence resolution without exposing arbitrary filesystem paths or shell
commands. Optional `service_redacted` explicitly marks an opaque service
selector rather than a literal service name.

- Verified-by: `test:rust/crates/clio-core/src/webhook.rs::validates_openapi_webhook_vector`
- Verified-by: manual:Verify `clio` evidence hint validation, bounded locator length, and v1 compatibility.

### MODIFIED req-4v7k8p @ sha256:943a12e7343c: Standalone evidence reference contract

The [standalone schema](../../../contracts/evidence-ref.json) mirrors the OpenAPI
`EvidenceRef` (including `EvidenceHint` kinds) and [OpenAPI](../../../spec/openapi.yaml)
documents all active ingest endpoints (`/v1/logs`, `/v1/metrics`, `/v1/traces`)
alongside `/healthz`, `/stats`, and `webhooks.clioAlert`. Versioned
`contracts/query-v1.json` specifies the canonical
`QueryV1` / `ResultV1` wire contract. The OpenAPI and schema contract gate
verifies schema parity and Rust serialization checks required and optional
fields against the standalone contracts.

- Verified-by: `test:rust/crates/clio-core/src/webhook.rs::evidence_ref_serialization_matches_standalone_contract`
- Verified-by: `check:check-spec`

### MODIFIED req-b20031 @ sha256:6da99699da0b: Integration contract

Applications use official OpenTelemetry SDKs or standard OTLP/HTTP, not
proprietary Clio SDKs or ingest child processes. Use `OTEL_SERVICE_NAME`,
`OTEL_EXPORTER_OTLP_ENDPOINT`, and `OTEL_EXPORTER_OTLP_PROTOCOL` for SDK
integration. Maintain the [example config](../../../examples/clio.toml), language
recipes ([Rust](../../../examples/rust/README.md),
[Go](../../../examples/go/README.md),
[Python](../../../examples/python/README.md),
[TypeScript](../../../examples/typescript/README.md)), `targets.toml` /
`[[pull.probe]]` examples, and [agent skill](../../../skills/clio/SKILL.md)
against the shipped CLI, MCP server (`clio mcp --stdio`), and OpenAPI
contract. The skill directs callers to validate configuration, prefer bounded
status/incident workflows, use explicit diagnostic windows, and inspect
coverage, resolution, and freshness before drawing conclusions.

- Verified-by: `check:check-spec`

### ADDED req-q1p001: Canonical QueryV1 and ResultV1 contract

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

- Verified-by: manual:Verify canonical `QueryV1`/`ResultV1` schema parity, `query_hash` determinism, half-open window boundary adaptation, `i64` fidelity, and `wasm32` compilation in `clio-core` and `clio-query`.

### ADDED req-q1p002: Zero-daemon remote exec, target resolver, and deterministic federation merge

Provide `clio exec` speaking a length-delimited or line-framed versioned
`QueryV1` → `ResultV1` protocol over stdin/stdout, with `--hello` capability
negotiation (protocol versions, supported operations, limits, node identity)
and `--policy <file>` read-only enforcement (maximum window, maximum result
bytes, allowed operations, forced redaction, and disallowing untrusted
arbitrary paths or `command` sources) suitable for SSH `authorized_keys`
`ForceCommand` sandboxing.

Provide a declarative `targets.toml` resolver supporting `local`, `unix`, and
`ssh` transports and named target groups, usable via `--target` / `--at`. SSH
transport must always pass `BatchMode=yes`, invoke fixed `clio exec` argv
without ever interpolating user filters, paths, or CEL expressions into a
remote shell, and enforce bounded fan-out concurrency (default 8) and
per-target deadlines. When a target times out or fails, return available
results immediately with `coverage: "partial"`, explicit `missing` / `pending`
targets, and per-target attempt reasons.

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
  summaries and raw edge streams for the same node and window); combine
  coverage conservatively against `scope.expected`.

- Verified-by: manual:Run property-based equivalence tests verifying `merge(partition(data)) == query(data)` when `coverage == complete`, SSH `BatchMode=yes` / `ForceCommand` policy rejection tests, and partial-timeout coverage tests.

### ADDED req-q1p003: App health status, black-box probes, background-job freshness, and perf/release comparison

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

- Verified-by: manual:Verify `ServiceStatusV1` `unknown != healthy` derivation, `[[pull.probe]]` preflight/execution caps, `clio slow top|show`, and `clio compare` insufficient-sample guards.

### ADDED req-m1p001: Read-only 5-tool Clio MCP server

Provide `clio mcp --stdio` backed by the `clio-mcp` crate calling `clio-query`
in-process (never spawning CLI subprocesses). Expose exactly five strictly
read-only MCP tools with zero mutating, administrative, or shell-execution
capabilities:
1. `clio_describe`: progressive discovery returning a `<= 1 KiB` root catalog
   (available operations, authorized targets, defaults) or a `<= 1.5 KiB`
   compact TypeScript type stub plus limits/facets for a requested topic or
   operation. Invalid arguments on other tools return a concise error with the
   matching compact stub for one-turn self-correction.
2. `clio_status`: bounded entry-point health overview (`<= 4 KiB` default)
   returning per-service state, RED snapshot, open episodes, and freshness.
3. `clio_query`: canonical read-only execution of `QueryV1` across local or
   authorized remote targets with explicit opt-in `encoding: "rows"`.
4. `clio_evidence`: authorized drill-down by `EvidenceRef`, `episode_key`,
   `error_group`, or `trace_id` returning a deterministic bounded incident
   packet (`<= 8–16 KiB` default, hard ceiling `64 KiB`, `summary` vs
   `diagnostic` views; `full` requires explicit policy opt-in).
5. `clio_job`: status retrieval or caller-owned cancellation for asynchronous
   or partial-continuation diagnostic handles.

Enforce Compact JSON (no indentation, semantic key order, preserving `false`
and `0`, explicit `"[redacted]"` for redacted projected fields, no duplicate
`structuredContent` + JSON `text` payloads, no TOON/TRON), escape control
characters and bound untrusted string fields, mark every telemetry response
with `telemetry_untrusted: true`, construct follow-up handles exclusively from
typed identifiers, and enforce effective permissions as
`caller ∩ coordinator ∩ target policy ∩ budget`.

- Verified-by: manual:Verify 5-tool MCP stdio protocol conformance, discovery size caps (`<= 1 KiB` root / `<= 1.5 KiB` topic), compact JSON and opt-in columnar rows parity, incident packet byte caps, and prompt-injection isolation.

## Verification

- Verified-by: `check:check-spec`
- Verified-by: `check:check`
- Verified-by: `check:release-tooling-check`
