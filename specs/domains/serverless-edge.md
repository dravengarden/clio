---
type: living
status: current
description: Define serverless forwarding, WASM summary queries, hibernating wake hints and cost limits.
---

# Serverless edge

Enable [artifact pass-through](artifacts.md) only after applying migration 0002 and provisioning a stable master key. The scheduled worker retires expired uploads and queued incarnations. Published objects remain until redaction.

Assertion, plan and cohort comparison requests can select one authorized live HTTPS target. The Worker checks the corresponding feature before forwarding and advertises no local implementation.

[Snapshot and join requests](snapshots.md) follow the same rule and need `snapshot_v1` or `assertion_joins_v1` on the leaf. The Worker verifies and narrows a frontier in WASM and stores nothing. Relay tokens read transport features without a D1 operation. The summary Hub refuses raw L0, and the R2 relay passes it through under [ADR 0009](../decisions/adr-0009-opt-in-l0-off-host-relay.md).

Raw `metric_field` aggregation requires live L0 targets. The Worker rejects summary targets and merges decimal sums through WASM for leaves advertising `sum_exact_v1`. Process health requires no Cloudflare storage operations.

### req-p3e001: Zero-dependency vela-wasm bridge over vela-core

Provide the `vela-observability-wasm` (`vela_wasm`) crate (`cdylib` targeting
`wasm32-unknown-unknown` plus native `rlib` for unit tests) depending strictly on existing
workspace crates (`vela-observability-core`, `serde`, `serde_json` — zero external JS/WASM
bindgen crates, passing `cargo deny check`). Expose a hardened linear-memory ABI
(`vela_alloc`, `vela_free`, and versioned UTF-8 JSON entry points) executing directly on
`vela_core`:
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

- Verified-by: `check:check-edge`
- Verified-by: `test:rust/crates/vela-wasm/src/lib.rs::golden_parity`
- Verified-by: `test:rust/crates/vela-wasm/src/lib.rs::adversarial_abi`
- Verified-by: `test:rust/crates/vela-core/src/metrics.rs::reject_invalid_scales_before_merge`

### req-p3e002: Stateless Cloudflare Worker and R2 Forward Relay

Provide the zero-npm-dependency TypeScript Cloudflare Worker under
`edge/cloudflare/` implementing `/v1/relay/push`, `/v1/relay/lease`, and
`/v1/relay/ack` with strict `FWD-01`, `FWD-03`, `FWD-04`, `FWD-05`, and
`FWD-07` compliance:
- **Zero-Buffer Native R2 Pass-Through (`FWD-01`)**: accept raw binary
  streaming uploads (`application/octet-stream` or `application/zstd` +
  `X-Vela-Batch-Envelope` header, with legacy `X-Clio-Batch-Envelope` fallback
  and conflict rejection) requiring a known positive
  `Content-Length == envelope.encoded_bytes <= max_batch_bytes`, encoding
  consistency, streaming `request.body` natively to R2 with storage-engine
  `sha256` verification, and verifying returned `R2Object.size ==
  envelope.encoded_bytes` before D1 publication without buffering bulk bytes in
  Worker JS memory or crossing any Durable Object; also accept bounded Phase 2
  JSON `Batch` uploads for compatibility. Extend `vela_spool` with opt-in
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

- Verified-by: `check:check-edge`
- Verified-by: `test:rust/crates/vela-spool/src/send.rs::stream_push_wire`

### req-p3e003: Serverless Summary Hub and read-only WASM Query/MCP API

Provide an opt-in Summary Hub role inside `edge/cloudflare/` sharing the same
`vela_wasm` module (`I3`) and immutable server-bound `AuthContext` (`I6`):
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
  `vela_describe`, `vela_status`, `vela_query`, `vela_evidence`, `vela_job`)
  bound to an immutable server-side `AuthContext` overriding any client
  `tenant_id`. Validate `Origin` and `MCP-Protocol-Version` on `/v1/mcp`,
  return `202 Accepted` for notifications and `405 Method Not Allowed` for
  `GET /v1/mcp`, execute validation/hashing/status/merge through `vela_wasm`,
  and preserve Compact JSON, discovery size caps, redaction, and
  `telemetry_untrusted: true`.
- **Optional Federated Edge Drill-Down**: allow authorized targets configured
  with verified `https://` endpoints (rejecting plaintext `http://` and
  disabling redirects) to merge live edge `L0` results with non-overlapping Hub
  summaries via `vela_wasm`, reporting partial coverage on timeout or failure.

- Verified-by: `check:check-edge`

### req-p3e004: Opt-in Hibernating Doorbell DO and serverless cost guardrails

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

- Verified-by: `check:check-edge`
