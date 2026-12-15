# Serverless edge Forward Relay, WASM Summary Hub, opt-in Doorbell DO, and cost guardrails

## Context

Phase 1 (`chg-ba8bx5`) established the canonical `QueryV1`/`ResultV1` contract
and deterministic federation merge algebra in `clio-core` (native + `wasm32`),
zero-daemon `clio exec`, health/probes, and read-only 5-tool MCP. Phase 2
(`chg-71gp32`) added durable client spooling (`clio-spool` / `clio ship`),
separated read-only `[query_api]`, single-point atomic Hub import
(`POST /v1/import/batch`), lease-fenced self-hosted Forward Relay
(`/v1/relay/{push,lease,ack}`), and multi-window `BurnRate` profiles.

Phase 3 brings the exact same wire contracts (`BatchEnvelopeV1`, `QueryV1`,
`ResultV1`, 5-tool read-only MCP) to an ultra-low-cost, high-SLA serverless
edge runtime (Cloudflare Workers + R2 + D1 + opt-in Hibernating Durable Object)
governed by invariants `I1`–`I7` and `FWD-01`–`FWD-08`:

1. **Shared `clio-core` WASM bridge (`clio-wasm`)**: Compile Clio's canonical
   validation, RFC 8785 JCS `query_hash`, `BatchEnvelopeV1` verification,
   `ServiceStatusV1` derivation, `PartitionIdentity` disjointness, and
   federation merge algebra to `wasm32-unknown-unknown` with zero extra
   external crates or JS bundler toolchains, enforcing strict ABI memory/pointer
   bounds and pre-merge `ExpHistogram::is_valid` validation (`I3`).
2. **Stateless Worker + R2 Forward Relay (`FWD-01`, `FWD-03`, `FWD-04`,
   `FWD-05`, `FWD-07`)**: Reserve tenant quota and an immutable per-upload
   incarnation (`upload_id`) in D1 before streaming relay payloads natively to
   unique R2 object keys with storage-engine SHA-256 and exact length
   verification, backed by durable monotonic lease generations, fenced
   deletion of retired incarnations only, and conditional pending/retire
   reconciliation.
3. **Optional Serverless Summary Hub & HTTP MCP (`I1`, `I6`)**: Require a
   dedicated authenticated `import` producer scope binding `(tenant_id,
   authorized_node_ids)`, refuse `raw_relay` (`403`), enforce bounded
   tier-specific summary schemas and D1 row limits (`<= 256 KiB`), commit
   immutable per-batch contributions gated by a 3-field `(tenant_id, node_id,
   batch_id)` receipt primary key in one `D1Database.batch` transaction, and
   serve read-only `/v1/capabilities`, `/v1/query`, and opt-in `/v1/mcp` via
   `clio-wasm` with optional verified-HTTPS drill-down.
4. **Opt-In Hibernating Doorbell DO (`FWD-02`) & Cost Guardrails (`FWD-08`)**:
   Keep WebSocket signaling default-off, non-authoritative, and hibernating
   using `WebSocketRequestResponsePair` with strict inbound frame rejection;
   enforce lossless `BigInt`/SQL-`TEXT` `i64`/`u64` cost counters, atomic
   in-Worker budget reservations, upstream admission guidance, and monotonic
   operator-only provider usage reconciliation.

## Options & Trade-offs

### Option A: Route bulk telemetry uploads and query merges through a long-lived Durable Object WebSocket

- *Pros*: Single stateful coordinator for both ingest and signaling.
- *Cons*: Violates `FWD-01` and `FWD-02`; buffers bulk bytes in DO memory,
  keeps DOs continuously awake (high GB-s duration bills and head-of-line
  blocking), and couples connection liveness to durability and delivery state.

### Option B: Re-implement `QueryV1`, JCS hashing, and federation merge independently in TypeScript

- *Pros*: Avoids compiling a `.wasm` artifact.
- *Cons*: Violates `I3`; subtle differences in RFC 8785 JCS canonicalization,
  ADR-0004 `discard_max_ts` log merges, exponential histogram coarsening, or
  `PartitionIdentity` checks cause silent semantic drift between native and
  edge deployments.

### Option C: Zero-dependency `clio-wasm` over `clio-core` + Stateless Worker/R2/D1 Relay & Hub + Opt-In Hibernating Doorbell DO + `CostGuard` (Recommended)

- *Pros*: Exact bit-for-bit protocol and merge parity between native Rust and
  Cloudflare Workers (`I3`); zero JS payload buffering via R2 streaming
  pass-through (`FWD-01`); zero external npm/Cargo bloat (builds and tests
  offline inside Clio's pinned `nix develop` shell using `tsc` + Node 22
  `node --test` + native `WebAssembly.instantiate`); immutable upload
  incarnations preventing ACK/retry/sweeper R2 deletion races; strict
  tenant/role/lease isolation; zero idle DO wall-clock cost (`FWD-02`); atomic
  cost reservation and monotonic provider-metered reconciliation (`FWD-08`).
- *Cons*: Requires maintaining a hardened linear-memory ABI in `clio-wasm` and
  offline runtime fakes matching Cloudflare Workers R2/D1/DO semantics.

## Decision & Invariants

Adopt **Option C**, enforcing `I1`–`I7` and `FWD-01`–`FWD-08`:

1. **`FWD-01` · Stateless Native R2 Pass-Through & Exact Length Binding**:
   Bulk relay payloads stream natively from HTTP ingress into R2
   (`request.body` -> `r2.put` with storage-engine `sha256` verification) and
   never buffer whole bodies in Worker JS memory or cross a Durable Object.
   Raw streaming pushes (`application/octet-stream` or `application/zstd` +
   `X-Clio-Batch-Envelope` header) require an explicit positive
   `Content-Length == envelope.encoded_bytes <= max_batch_bytes`, encoding
   consistency (`application/zstd` <-> `zstd_json`, `application/octet-stream`
   <-> `json`), and post-put `R2Object.size == envelope.encoded_bytes` before
   D1 publication. Bounded Phase 2 JSON `Batch` uploads remain supported for
   Relay compatibility, and `clio-spool` adds opt-in `stream_push` mode.
2. **`FWD-02` · Non-Authoritative Opt-In Doorbell DO**: Default-off
   (`enable_doorbell = false`, per-node opt-in). Authorizes upgrades against
   `(tenant_id, authorized_node_ids)`, persists auth/rate metadata via
   `ws.serializeAttachment(...)`, configures hibernation ping/pong with
   `ctx.setWebSocketAutoResponse(new WebSocketRequestResponsePair("ping",
   "pong"))`, caps active sockets and upgrade rate, emits only tiny coalesced
   wake hints, and immediately closes unexpected/non-conforming inbound frames
   (`1008 Policy Violation`) so inbound spam cannot keep the DO awake.
3. **`FWD-03` & `FWD-04` · Incarnation-Scoped R2 Keys, Atomic Quota & Fenced
   Sweeping**: Before uploading to R2, a Relay push atomically checks existing
   `(tenant_id, node_id, batch_id)` (`200 deduplicated` on matching digest,
   `409 Conflict` on mismatch, charging matching retries once) and atomically
   reserves tenant quota + inserts a durable `relay_pending_uploads` row with a
   fresh unique immutable `upload_id` and R2 key
   `relay/<tenant>/<node>/<batch_id>/<upload_id>`. Publication promotes that
   exact `upload_id` into `relay_batches`; ACK executes an atomic conditional
   D1 `DELETE` matching `(tenant_id, node_id, batch_id, lease_id,
   payload_sha256)` with `lease_expires_ms > now` and queues ONLY that retired
   `r2_key` in `relay_retire_queue` (so a delayed ACK can NEVER delete a newly
   committed retry's incarnation). Lease IDs draw from a separate durable
   monotonic sequence (`relay_lease_seq`) never reset on row recreation. The
   bounded `scheduled()` sweeper with an isolated reconciliation budget only
   claims expired `relay_pending_uploads` (releasing failed reservations) and
   `relay_retire_queue` objects, never reusing claimed keys.
4. **`FWD-05` & `FWD-07` · Bounded Rejection & Forward-Compatible Schema**:
   Malformed, oversized, or length/digest-mismatched pushes fail closed
   (`400`/`413`/`422`) and retire any uncommitted upload without consuming
   committed quota; D1 migrations (`0001_initial.sql`) are expand-only with
   explicit `schema_version`, preserving unknown future envelope versions
   (`v > 1`) untouched.
5. **Authenticated WASM Summary Hub (`I1`, `I3`, `I6`)**:
   - `POST /v1/import/batch` requires a dedicated `import` producer token
     binding `(authenticated_tenant_id, authorized_node_ids)`, refuses
     `raw_relay` (`403`), enforces bounded tier-specific summary schemas and
     field allowlists, advertises `supported_import_encodings: ["json"]` in
     `GET /v1/capabilities` (rejecting `zstd_json` on Edge Hub with `415
     Unsupported Media Type` unless a bounded decoder is registered, while
     Edge Relay passes `zstd_json` opaquely through R2), and enforces per-row
     size `<= 256 KiB` (well below D1's 2,000,000-byte hard ceiling) and
     bounded statements/bindings per transaction.
   - `hub_receipts` has a strict 3-field primary key `(tenant_id, node_id,
     batch_id)` with immutable `payload_sha256`. Each import executes inside
     one `D1Database.batch`: `INSERT OR IGNORE INTO hub_receipts ...` plus
     immutable per-batch contribution insert (`hub_contributions` keyed by
     `(tenant_id, node_id, batch_id, bucket_5m)` gated transactionally on
     matching receipt ownership so retries never double-apply and concurrent
     writes never lose updates) plus readback digest verification (`200
     deduplicated: true` vs `409 Conflict`).
   - Preserve explicit event-time bounds and fragment `batch_id` so multi-chunk
     shipper batches from the same millisecond merge cleanly without false
     overlap errors, while still enforcing strict `PartitionIdentity`
     disjointness (`node_id`, `signal`, half-open `[from_ms, to_ms)`,
     `resolution`) between Hub summaries and live Edge `L0` drill-down.
   - `GET /v1/capabilities`, `POST /v1/query`, and opt-in `POST /v1/mcp` share
     one immutable server-bound `AuthContext`, validate `Origin` and
     `MCP-Protocol-Version` (`GET 405`, notification `202`), execute all
     validation/hashing/status/merge through `clio-wasm`, and allow federated
     drill-down only over verified `https://` with redirects disabled.
6. **`FWD-08` · Lossless `i64`/`u64` Cost Guard & Monotonic Reconciliation**:
   Store `i64`/`u64` counters and `lease_id` losslessly as SQL `TEXT` (and
   decimal strings on wire where values may exceed `2^53 - 1`) using checked
   `BigInt` arithmetic with overflow rejection. Reserve bounded in-Worker
   operation costs (`r2_class_a_ops`, `r2_class_b_ops`, `r2_stored_bytes`,
   `d1_rows_read`, `d1_rows_written`, `do_requests`, `do_active_ms`) atomically
   in D1 before dispatch and settle actual usage afterward; explicitly
   distinguish enforceable in-Worker limits from incoming Worker request counts
   (which Cloudflare meters before Worker code runs and require upstream
   WAF/rate-limit admission rules). Restrict the emergency `l3_alert` bypass
   lane exclusively to explicitly authorized producers submitting verified,
   schema-checked bounded JSON `l3_alert` payloads (never opaque streaming
   uploads), governed by independent byte, request, and expenditure caps.
   Require operator-only auth on `POST /v1/usage/reconcile` with `(provider,
   account_id, resource_id, window_start_ms, window_end_ms, snapshot_id)`
   identity, monotonic `revision` rejection of stale snapshots, idempotent
   duplicate handling, explicit completeness verification (`authority:
   "authoritative"` only for verified complete provider snapshots), and
   preservation of unreported in-window deltas.
7. **Hardened `clio-wasm` ABI & Release Lockstep**: Enforce allocation
   ownership, checked pointer/length bounds, aggregate linear-memory and output
   ceilings, and `ExpHistogram::is_valid()` before every `ExpHistogram::merge`,
   with adversarial ABI + golden parity tests. Register `clio-wasm` in lockstep
   release tooling (`packaging/release-matrix.json`, `scripts/release-version`,
   `tests/release/matrix.sh`, `specs/domains/distribution.md`).

## Migration / Compatibility

- All existing native Rust crates, CLI subcommands, `clio.toml`, `pull.toml`,
  `ship.toml`, `targets.toml`, OTLP endpoints, and self-hosted Hub/Relay
  endpoints remain 100% backward-compatible.
- Adding `rust/crates/clio-wasm` introduces zero external Cargo dependencies
  (`cargo deny check` remains clean across all four targets) and updates the
  lockstep Cargo workspace inventory from twelve to thirteen crates.
- `clio-spool` keeps default JSON `Batch` shipping for self-hosted `clio serve`
  and adds opt-in `stream_push` for zero-buffer edge relays; `edge/cloudflare`
  Relay accepts both, while Edge Hub explicitly advertises `["json"]` import
  encoding in `/v1/capabilities`.
- `spec/openapi.yaml` additively documents streaming `POST /v1/relay/push`
  (`application/octet-stream` / `application/zstd` + `X-Clio-Batch-Envelope`),
  `GET /v1/usage`, `POST /v1/usage/reconcile`, and opt-in `GET /v1/doorbell`.

## Delta

### MODIFIED req-4z8q2n @ sha256:8e130fb6d259: Independent diagnostics

`clio-query` owns the shared diagnostic query engine, target resolver,
deterministic federation merger, application status derivation, and incident
packet assembly used identically by `clio-cli`, `clio-mcp`, and the separated
read-only HTTP query/MCP surface in `clio-server`, while `clio-wasm` exposes
the canonical `clio-core` validation, hashing, status, and merge primitives
to serverless edge runtimes (`edge/cloudflare`) with identical semantics.
`clio-cli` reads local stores directly for query, trace, aggregation, metrics,
errors, status, slow-trace inspection, release comparison, tail, and statistics
without requiring a running collector, hub, relay, serverless worker, or remote
sink. Zero-daemon cross-machine diagnostics run over `clio exec` via SSH or
local Unix sockets without shell interpolation, while `targets.toml`
additionally supports authenticated `https://` (and loopback `http://`)
read-only query targets. Durable best-effort outbound spooling and paced
recovery drain live in `clio-spool` and standalone `clio ship` without
blocking local ingestion. Multi-source queries continue to support independent
backends via `clio-sources`; coverage, resolution, freshness, and source/target
attempts distinguish verified evidence from missing or unverifiable input.

- Verified-by: `test:rust/crates/clio-server/src/server.rs::otlp_http_ingests_protobuf_json_gzip_and_metrics_are_readable_offline`
- Verified-by: `test:rust/crates/clio-sources/src/lib.rs::fallback_chain_recovers_when_primary_source_is_unavailable`
- Verified-by: `test:rust/crates/clio-cli/tests/query_exec_mcp.rs::exec_hello_policy_and_offline_roundtrip`
- Verified-by: `test:rust/crates/clio-cli/tests/query_exec_mcp.rs::mcp_stdio_read_only_bounded_session`
- Verified-by: `test:rust/crates/clio-query/src/lib.rs::local_query_status_errors_slow_and_perf_compare_work_offline`

### MODIFIED req-b20032 @ sha256:8df640f2407c: Release inventory

The release matrix (`packaging/release-matrix.json`) enumerates three targets:
x86_64 and aarch64 Linux musl and aarch64 Apple Darwin. Publish three GitHub archives,
thirteen Cargo crates in dependency order, three npm native platform packages and one npm
launcher (last), and three platform-specific Python wheels. Each artifact has a SHA-256
sidecar. Full publication requires exactly the matrix inventory and verified hashes;
Linux-only builds are not publishable. See the matrix contract test
(`tests/release/matrix.sh`).

- Verified-by: `check:release-tooling-check`

### MODIFIED req-b20033 @ sha256:2bdd61a54d0b: Lockstep versions

The authoritative version is the Rust workspace package version; every workspace crate
inherits it and internal workspace dependencies use exact version pins. The twelve
internal libraries include `clio-compute`, `clio-cel`, `clio-promql`, `clio-query`,
`clio-mcp`, `clio-spool` and `clio-wasm`. Publish `clio-cli` last. Generate
artifact and wrapper metadata from that version. Cargo package manifests must contain
exact inter-crate versions without workspace path dependencies. See version validation
(`scripts/release-version`) and Cargo acceptance (`tests/cargo/run-acceptance.sh`).

- Verified-by: `check:release-tooling-check`

### ADDED req-p3e001: Zero-dependency clio-wasm bridge over clio-core

Provide the `clio-wasm` crate (`cdylib` targeting `wasm32-unknown-unknown` plus
native `rlib` for unit tests) depending strictly on existing workspace crates
(`clio-core`, `serde`, `serde_json` — zero external JS/WASM bindgen crates,
passing `cargo deny check`). Expose a hardened linear-memory ABI (`clio_alloc`,
`clio_free`, and versioned UTF-8 JSON entry points) executing directly on
`clio-core`:
- `QueryV1` normalization, validation, and canonical RFC 8785 JCS `query_hash`.
- `BatchEnvelopeV1` structural validation, size-bound checking, and
  `PartitionIdentity` projection.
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

- Verified-by: `manual:Automated Rust and Node 22 WebAssembly parity and adversarial ABI tests to be anchored in clio-wasm and edge/cloudflare during implementation.`

### ADDED req-p3e002: Stateless Cloudflare Worker and R2 Forward Relay

Provide the zero-npm-dependency TypeScript Cloudflare Worker under
`edge/cloudflare/` implementing `/v1/relay/push`, `/v1/relay/lease`, and
`/v1/relay/ack` with strict `FWD-01`, `FWD-03`, `FWD-04`, `FWD-05`, and
`FWD-07` compliance:
- **Zero-Buffer Native R2 Pass-Through (`FWD-01`)**: accept raw binary
  streaming uploads (`application/octet-stream` or `application/zstd` +
  `X-Clio-Batch-Envelope` header) requiring a known positive
  `Content-Length == envelope.encoded_bytes <= max_batch_bytes`, encoding
  consistency, streaming `request.body` natively to R2 with storage-engine
  `sha256` verification, and verifying returned `R2Object.size ==
  envelope.encoded_bytes` before D1 publication without buffering bulk bytes in
  Worker JS memory or crossing any Durable Object; also accept bounded Phase 2
  JSON `Batch` uploads for compatibility. Extend `clio-spool` with opt-in
  `stream_push` mode emitting the raw streaming format.
- **Atomic Quota Reservation & Unique Incarnations (`FWD-04`)**: enforce
  distinct producer vs drainer bearer tokens scoped to `(authenticated_tenant_id,
  authorized_node_ids)`. Before uploading to R2, atomically check existing
  `(tenant_id, node_id, batch_id)` (`200 deduplicated: true` on matching
  digest charged once, `409 Conflict` on mismatch) and atomically reserve
  tenant byte/batch quota with a durable `relay_pending_uploads` row carrying a
  fresh unique immutable `upload_id` and R2 key
  `relay/<tenant>/<node>/<batch_id>/<upload_id>`. Publication promotes that
  exact incarnation into `relay_batches`; conflicting or failed attempts retire
  only their own uncommitted key.
- **Lease-Fenced Deletion & Isolated Sweeper (`FWD-03`, `FWD-05`, `FWD-07`)**:
  draw monotonic lossless `u64` lease IDs from a dedicated durable sequence
  (`relay_lease_seq`, stored as SQL `TEXT`) never reset on row recreation.
  `ack` executes an atomic conditional D1 `DELETE` matching `(tenant_id,
  node_id, batch_id, lease_id, payload_sha256)` with `lease_expires_ms > now`
  (`409 Conflict` on stale/expired lease) and records ONLY that retired
  incarnation's `r2_key` in `relay_retire_queue` so a delayed ACK can never
  delete a newly committed retry. A bounded `scheduled()` sweeper with an
  isolated reconciliation budget conditionally claims expired
  `relay_pending_uploads` (releasing abandoned quota) and `relay_retire_queue`
  entries without reusing claimed keys, while preserving unknown future
  envelope versions (`v > 1`) untouched.

- Verified-by: `manual:Automated Worker/R2/D1 relay, streaming length/digest, atomic quota, incarnation fencing, and interruption tests to be anchored during implementation.`

### ADDED req-p3e003: Serverless Summary Hub and read-only WASM Query/MCP API

Provide an opt-in Summary Hub role inside `edge/cloudflare/` sharing the same
`clio-wasm` module (`I3`) and immutable server-bound `AuthContext` (`I6`):
- **Authenticated Atomic Summary Import (`POST /v1/import/batch`)**: require a
  dedicated `import` producer token binding `(authenticated_tenant_id,
  authorized_node_ids)`, refuse `raw_relay` (`403`, `I1`), enforce bounded
  tier-specific summary schemas and field allowlists, advertise
  `supported_import_encodings: ["json"]` in `GET /v1/capabilities` (rejecting
  `zstd_json` with `415 Unsupported Media Type` unless a verified bounded
  decoder is registered), and enforce per-contribution row size `<= 256 KiB`
  and bounded transaction statements/bindings well below D1's 2,000,000-byte
  row limit. Use a strict 3-field `hub_receipts` primary key `(tenant_id,
  node_id, batch_id)` with immutable `payload_sha256`, committing receipt +
  immutable `hub_contributions` rows (`(tenant_id, node_id, batch_id,
  bucket_5m)`) transactionally inside one `D1Database.batch` gated on receipt
  insertion (`200 deduplicated: true` without double-applying on matching
  digest, `409 Conflict` on mismatch). Preserve event-time bounds and fragment
  `batch_id` so multi-chunk shipper batches merge cleanly while enforcing
  `PartitionIdentity` disjointness against live Edge `L0` streams.
- **Read-Only Query & Streamable HTTP MCP**: expose `GET /v1/capabilities`,
  `POST /v1/query`, and opt-in `POST /v1/mcp` (exact 5 read-only tools:
  `clio_describe`, `clio_status`, `clio_query`, `clio_evidence`, `clio_job`)
  bound to an immutable server-side `AuthContext` overriding any client
  `tenant_id`. Validate `Origin` and `MCP-Protocol-Version` on `/v1/mcp`,
  return `202 Accepted` for notifications and `405 Method Not Allowed` for
  `GET /v1/mcp`, execute validation/hashing/status/merge through `clio-wasm`,
  and preserve Compact JSON, discovery size caps, redaction, and
  `telemetry_untrusted: true`.
- **Optional Federated Edge Drill-Down**: allow authorized targets configured
  with verified `https://` endpoints (rejecting plaintext `http://` and
  disabling redirects) to merge live edge `L0` results with non-overlapping Hub
  summaries via `clio-wasm`, reporting partial coverage on timeout or failure.

- Verified-by: `manual:Automated Hub producer auth, schema allowlist, atomic contribution idempotency, WASM query/MCP, and federation tests to be anchored during implementation.`

### ADDED req-p3e004: Opt-in Hibernating Doorbell DO and serverless cost guardrails

Provide two optional edge operational mechanisms enforcing `FWD-02` and
`FWD-08`:
- **Opt-In Hibernating Doorbell DO (`FWD-02`)**: disabled by default
  (`enable_doorbell = false`, per-node opt-in). Expose authenticated
  `GET /v1/doorbell` validating `(tenant_id, authorized_node_ids)` on upgrade,
  persisting auth/rate state across hibernation via `ws.serializeAttachment`,
  configuring ping/pong via `ctx.setWebSocketAutoResponse(new
  WebSocketRequestResponsePair("ping", "pong"))`, capping active sockets and
  upgrade rate, emitting only tiny coalesced non-authoritative wake hints
  (`{ type: "wake", tenant_id, node_id, reason, seq }`), and immediately
  closing unexpected inbound frames (`1008 Policy Violation`) so inbound spam
  cannot wake or bill the DO. Never transmit telemetry payloads over WebSockets
  or treat socket presence as durability/control state.
- **Lossless Cost Metering, Atomic Breaker & Monotonic Reconciliation
  (`FWD-08`)**: maintain lossless `i64` counters stored as SQL `TEXT` (and
  decimal strings on wire when needed) with checked `BigInt` arithmetic and
  overflow rejection per UTC half-open window (`worker_requests`,
  `r2_class_a_ops`, `r2_class_b_ops`, `r2_stored_bytes`, `d1_rows_read`,
  `d1_rows_written`, `do_requests`, `do_active_ms`). Reserve bounded in-Worker
  operation budgets atomically in D1 before dispatch and settle actual usage
  afterward, distinguishing enforceable in-Worker limits from incoming Worker
  request counts requiring upstream WAF/rate-limit rules. On hard limit, return
  `429 Too Many Requests` + `Retry-After` while reserving an independent,
  bounded emergency lane exclusively for explicitly authorized producers
  submitting schema-validated JSON `l3_alert` payloads (never opaque streaming
  uploads). Expose authenticated read-only `GET /v1/usage` and operator-only
  `POST /v1/usage/reconcile` keyed by `(provider, account_id, resource_id,
  window_start_ms, window_end_ms, snapshot_id)` with monotonic `revision`
  enforcement, idempotent snapshot dedupe, unreported-delta preservation, and
  `authority: "authoritative"` restricted to verified complete reports.

- Verified-by: `manual:Automated Doorbell hibernation/frame-rejection, lossless BigInt cost-guard reservation, authorized l3_alert emergency lane, and monotonic provider reconciliation tests to be anchored during implementation.`

## Verification

- `nix develop -c just check`
- `nix develop -c just release-tooling-check`
- `nix develop -c vasco spec check-anchors --all`
- `nix develop -c vasco spec check-diff origin/main..HEAD`
