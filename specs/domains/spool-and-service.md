---
type: living
status: current
description: Define durable forwarding, authenticated services, atomic import and multi-window burn rates.
---

# Spool and service contracts

The [artifact listener](artifacts.md) authenticates opaque transfers independently. Register a durable root before forwarding a handle across hosts.

The optional [assertion listener](assertions.md) binds its own socket and admission limits. Its writer and administrator tokens select a tenant independently of the query listener.

### req-p2s001: Durable client spool and paced recovery drain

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

- Verified-by: `test:rust/crates/clio-spool/src/lib.rs::profiles_eviction_and_future_versions`
- Verified-by: `test:rust/crates/clio-spool/src/send.rs::pacing_and_permanent_rejections`
- Verified-by: `test:rust/crates/clio-cli/tests/ship.rs::ship_recovers_ambiguous_write_and_quarantines_partial`

### req-p2s002: Separated read-only Query API and Streamable HTTP MCP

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

- Verified-by: `test:rust/crates/clio-cli/tests/query_service_hub_relay.rs::listener_preflight_fails_closed`
- Verified-by: `test:rust/crates/clio-cli/tests/query_service_hub_relay.rs::authenticated_http_requires_verified_origin`
- Verified-by: `test:rust/crates/clio-cli/tests/query_service_hub_relay.rs::isolated_query_mcp_hub_and_fenced_relay`

### req-p2s003: Atomic batch_id idempotent Hub import and self-hosted Forward Relay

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

- Verified-by: `test:rust/crates/clio-core/src/batch.rs::batch_golden_vector`
- Verified-by: `test:rust/crates/clio-cli/tests/query_service_hub_relay.rs::isolated_query_mcp_hub_and_fenced_relay`

### req-p2s004: Generic multi-window BurnRate alerting profiles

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

- Verified-by: `test:rust/crates/clio-compute/src/burn.rs::burn_pairs_require_verified_matching_populations`
- Verified-by: `test:rust/crates/clio-compute/src/live.rs::burn_unknown_pauses_both_timers`
- Verified-by: `test:rust/crates/clio-server/src/remote.rs::burn_transition_preserves_webhook_contract`
- Verified-by: `test:rust/crates/clio-cli/tests/compute.rs::burn_rate_virtual_clock_matches_replay`
- Verified-by: `test:rust/crates/clio-cli/tests/compute.rs::burn_plan_requires_both_windows_and_exact_population`

### req-a0f002: Per-(stream, tier) durable spool cursors, capability-gated disjointness, and quarantine/gap accounting

Replace the global receive-millisecond watermark in `clio-spool` with durable
per-`(stream_id, tier)` cursors aligned with committed LogFs file boundaries:
- Seal each batch from a **single stream** and **single tier**, reading offline
  strictly up to each active generation's committed `.len` prefix and verified
  `.idx.json` on sealed compressed generations (matching `req-8n5r3x` without
  depending on in-memory `synced_through`).
- Track durable per-`(stream_id, tier)` cursors
  `(stream_id, tier, generation, epoch, end_byte, last_ordinal)` so a crash
  between enqueueing one tier (e.g. `l1_summary`) and another (e.g. `l3_alert`)
  never advances the un-enqueued tier's cursor. On epoch change within the same
  generation (reopen), continue monotonically by byte offset `>= end_byte`; on
  rollback or stream recreation (file shrinks `< end_byte` or generation
  resets), emit an explicit durable gap record and reset the cursor to the new
  committed boundary.
- Persist `source_range` (`stream_id`, `epoch`, `start_generation`,
  `start_byte`, `end_generation`, `end_byte`) strictly in spool-local metadata
  by default so existing receivers with `deny_unknown_fields` never reject
  batches; emit `source_range` on the wire **only** when the target advertises
  capability `source_range_v1` (a Relay may advertise `source_range_v1` only
  when its configured downstream Hub also supports it). Reconstruct per-`(stream,
  tier)` cursors from durable spool `.ready` / `.inflight` local metadata on
  crash recovery before scanning local streams.
- Bind canonical source identity (`stream_id` + cursor range) into `batch_id`
  derivation whenever source identity is present so identical content chunks in
  the same millisecond never collide as spurious duplicates.
- Migrate legacy global millisecond-watermark spool state files cleanly on
  first run by scanning committed generations once for `received_ms >=
  watermark_ms` and writing per-`(stream_id, tier)` cursors.
- Route any single source item exceeding `max_batch_bytes` to bounded
  quarantine with a durable loss/gap record instead of wedging the shipper, and
  record pruned/missing local source ranges as explicit gap markers.
- Unify Native Hub (`clio-query::import`) and Edge Hub (`edge/cloudflare` +
  `clio-wasm`) partition disjointness **within the same tier**, accepting
  same-millisecond multi-batch splits with disjoint `source_range` / fragment
  batch identities while still rejecting overlapping `L0` vs `L1` populations.
- Keep raw `L0` off-host shipping disabled by default (`I1`).

- Verified-by: `test:rust/crates/clio-spool/src/lib.rs::cursor_recovery_migration_gaps_and_quarantine`
- Verified-by: `test:rust/crates/clio-cli/tests/ship.rs::ship_recovers_ambiguous_write_and_quarantines_partial`
- Verified-by: `test:rust/crates/clio-query/src/import.rs::same_millisecond_fragments_require_disjoint_source_ranges`
- Verified-by: `test:rust/crates/clio-core/src/batch.rs::batch_golden_vector`
- Verified-by: `check:check-edge`
