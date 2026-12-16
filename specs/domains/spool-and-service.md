---
type: living
status: current
description: Define durable forwarding, authenticated services, atomic import and opt-in raw L0 relay.
---

# Spool and service contracts

Raw L0 leaves a host only under [ADR-0009](../decisions/adr-0009-opt-in-l0-off-host-relay.md). Summaries, episodes and alerts keep their own pools. [Multi-window burn rates](burn-rates.md) are specified separately.

The [artifact listener](artifacts.md) authenticates opaque transfers independently. Register a durable root before forwarding a handle across hosts.

The optional [assertion listener](assertions.md) binds its own socket and admission limits. Its writer and administrator tokens select a tenant independently of the query listener.

### req-p2s001: Durable client spool and paced recovery drain

Provide the `vela-spool` crate and standalone `vela ship` (`check`, `status`,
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

- Verified-by: `test:rust/crates/vela-spool/src/lib.rs::profiles_eviction_and_future_versions`
- Verified-by: `test:rust/crates/vela-spool/src/send.rs::pacing_and_permanent_rejections`
- Verified-by: `test:rust/crates/vela-cli/tests/ship.rs::ship_recovers_ambiguous_write_and_quarantines_partial`

### req-p2s002: Separated read-only Query API and Streamable HTTP MCP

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

- Verified-by: `test:rust/crates/vela-cli/tests/query_service_hub_relay.rs::listener_preflight_fails_closed`
- Verified-by: `test:rust/crates/vela-cli/tests/query_service_hub_relay.rs::authenticated_http_requires_verified_origin`
- Verified-by: `test:rust/crates/vela-cli/tests/query_service_hub_relay.rs::isolated_query_mcp_hub_and_fenced_relay`

### req-p2s003: Atomic batch_id idempotent Hub import and self-hosted Forward Relay

Define the canonical, `wasm32`-compatible `BatchEnvelopeV1` wire type in
`vela-core` (with JSON Schema 2020-12 in `contracts/batch-envelope-v1.json`,
deterministic test vectors, and OpenAPI 3.1 parity in `spec/openapi.yaml`)
carrying `v`, `batch_id`, `node_id`, `tier` (`l1_summary | l2_episode |
l3_alert | raw_relay`), `signal`, `created_ms`, `from_ms`, `to_ms`,
`payload_encoding` (`json | zstd_json`), `payload_sha256` (exact SHA-256 of
the encoded payload bytes, streamable independently of metadata for `FWD-01`
native object pass-through), and explicit encoded/decoded byte limits.

Provide two opt-in, disabled-by-default authenticated HTTP roles in `vela serve`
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
   into a Hub via `vela ship` (ACKing only after confirmed durable Hub import).

- Verified-by: `test:rust/crates/vela-core/src/batch.rs::batch_golden_vector`
- Verified-by: `test:rust/crates/vela-cli/tests/query_service_hub_relay.rs::isolated_query_mcp_hub_and_fenced_relay`

### req-a0f002: Per-(stream, tier) durable spool cursors, capability-gated disjointness, and quarantine/gap accounting

Replace the global receive-millisecond watermark in `vela-spool` with durable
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
- Unify Native Hub (`vela-query::import`) and Edge Hub (`edge/cloudflare` +
  `vela-wasm`) partition disjointness **within the same tier**, accepting
  same-millisecond multi-batch splits with disjoint `source_range` / fragment
  batch identities while still rejecting overlapping `L0` vs `L1` populations.
- Keep raw `L0` off-host shipping disabled by default (`I1`).

- Verified-by: `test:rust/crates/vela-spool/src/lib.rs::cursor_recovery_migration_gaps_and_quarantine`
- Verified-by: `test:rust/crates/vela-cli/tests/ship.rs::ship_recovers_ambiguous_write_and_quarantines_partial`
- Verified-by: `test:rust/crates/vela-query/src/import.rs::same_millisecond_fragments_require_disjoint_source_ranges`
- Verified-by: `test:rust/crates/vela-core/src/batch.rs::batch_golden_vector`
- Verified-by: `check:check-edge`

### req-c0r001: Explicit opt-in L0 off-host shipping, Relay, and Native Hub import/query contract (ADR-0009, `raw_l0_import_v1`)

Publish **ADR-0009** (`specs/decisions/adr-0009-opt-in-l0-off-host-relay.md`)
fulfilling ADR-0008's privacy, quota, and recovery prerequisite, and implement
bounded opt-in `BatchTier::RawRelay` (`Resolution::L0`) off-host shipping and
Native Hub import/query while preserving `I1` default-off local privacy:
- **Versioned Lossless L0 Payload (`l0_record_v1`) & Non-Stripped Provenance**:
  - Seal `BatchTier::RawRelay` items as canonical lossless JSON objects
    `{ "v": 1, "origin": OriginId, "record": LogRecord, "definition": Option<Definition> }`
    (applying `req-a0f001` credential-scoped scrubbing to legacy/unscrubbed
    source records before sealing), carrying **event-time** bounds `[from_ms,
    to_ms)` on `BatchEnvelopeV1`, canonical store `node_id` (`<data_dir>/node-id`),
    and mandatory `source_range` including non-empty 32-hex `epoch`.
  - Never strip `source_range` from `BatchTier::RawRelay` batches in
    `vela-spool/src/send.rs`. Have Native `[relay]` advertise `"source_range_v1"`
    in `/v1/capabilities`, and allow authenticated producer/drainer tokens to
    query `GET /v1/capabilities` on both Native and Edge Relays.
  - Native `[hub]` (`allow_raw_l0 = true`) MUST reject (`422`) any `RawRelay`
    batch missing `source_range`, missing `source_range.epoch`, or containing
    legacy pre-Stage-C items lacking `v: 1` and canonical `origin`.
- **Shipper Triple-Key Opt-In, Additive Tiers & Isolated L0 Sub-Pool (`vela-spool`)**:
  - Keep `allow_raw_relay = false` by default (`I1`).
  - When `allow_raw_relay = true`, `ShipConfig::check` MUST fail closed unless
    ALL three controls are explicitly set:
    1. `allow_raw_relay = true`
    2. `raw_relay_ack_privacy = true` (explicit operator privacy acknowledgment)
    3. `raw_relay_streams = [...]` — non-empty list of explicit
       `<kind>/<stream_slug>` entries (`kind ∈ {"logs", "traces"}`, validated
       `safe_id(stream_slug)`, rejecting wildcards like `"*"` and empty lists).
  - Scan both `<data_dir>/logs/*` and `<data_dir>/traces/*` matching
    `raw_relay_streams`. Ship `BatchTier::RawRelay` **additively** alongside
    ordinary L1/L2/L3 tiers (default `raw_relay_only = false`) so enabling L0
    never silently disables L2 episodes or L3 alerts; unlisted streams continue
    shipping ordinary L1/L2/L3 unchanged. When `allow_raw_relay = true`, stamp
    the **same canonical store `node_id`** (`<data_dir>/node-id`) on EVERY
    shipped tier (`L0`, `L1`, `L2`, `L3`) so cross-tier partition identity
    checks never miss overlaps due to node alias mismatch.
  - Enforce a dedicated L0 spool sub-pool (`raw_relay_max_bytes`, bounded within
    `max_bytes`, plus optional `raw_relay_max_rate_bytes_per_sec`): when L0
    spool usage reaches `raw_relay_max_bytes`, evict **only `.ready` `RawRelay`**
    batches; during overall spool pressure, always evict `.ready` `RawRelay`
    ahead of `l1_summary`, `l2_episode`, and `l3_alert` even under `drop_oldest`.
  - Allow opt-in `RawRelay` shipping to either `relay_url` or `hub_url`; before
    shipping `RawRelay` directly to `hub_url`, verify `/v1/capabilities`
    advertises `raw_l0_import_v1` (quarantining/refusing cleanly instead of
    blindly retrying `403`).
- **Native Hub (`[hub]`) & Relay (`[relay]`) Dual-Key Opt-In & Isolated L0 Byte + Batch Pools**:
  - Add opt-in `[hub]` fields: `allow_raw_l0: bool` (default `false`),
    `raw_l0_max_bytes: u64`, `raw_l0_tenant_max_bytes: u64`,
    `raw_l0_tenant_max_batches: u64`, `raw_l0_max_batches: u64`, and
    `raw_l0_max_age: String` (default `"24h"`), plus per-token
    `allow_raw_l0: bool` (default `false`) on `[[hub.tokens]]` (and optional
    `allow_raw_l0: Option<bool>` plus optional isolated `raw_l0_*` caps on
    `[relay]`, rejecting `RawRelay` with `403` when token `allow_raw_l0 ==
    false`).
  - Fail `[hub]` preflight if `allow_raw_l0 = true` lacks positive
    `raw_l0_max_bytes`, `raw_l0_tenant_max_bytes`, `raw_l0_tenant_max_batches`,
    and `raw_l0_max_batches`.
  - Reject `BatchTier::RawRelay` on `[hub]` with `403 Forbidden` unless BOTH
    `[hub].allow_raw_l0 == true` AND the authenticated token has
    `allow_raw_l0 == true` AND `node_id` is in `authorized_node_ids`.
  - Exclude `BatchTier::RawRelay` completely from ordinary L1/L2/L3 byte AND
    batch-count pools (`tenant_max_bytes`, `max_bytes`, `tenant_max_batches`)
    on Native `[hub]` (and on `[relay]` when isolated L0 caps are configured),
    accounting L0 strictly in its own byte and batch-count pool so L0 bursts can
    never trigger `429` for `l2_episode` or `l3_alert` imports.
  - Advertise `raw_l0_import_v1` in `[hub]` `/v1/capabilities` ONLY when
    `allow_raw_l0 == true`.
- **Durable Hub L0 Expiry Ledger, Querying & Exact Disjointness (`vela-query::import`)**:
  - Before Native `[hub]` unlinks any expired `RawRelay` batch (`now -
    received_ms >= raw_l0_max_age`), durably persist (write-fsync-rename + dir
    fsync) `<hub_dir>/l0-expiry.json` recording per-`(tenant_id, node_id,
    stream_id)` monotonic `expired_event_max_ms` and a bounded receipt tombstone
    set (`<= 16,384` entries with `tombstone_evicted_through_ms`) so expired
    gaps survive restarts and retried expired batches are recognized as
    deduplicated/expired rather than accepted as fresh duplicates.
  - Extend `vela-query::import::read` to execute `records`, `trace`, and
    `aggregate` over imported `l0_record_v1` `RawRelay` batches on Native Hub
    with `Resolution::L0`: select batches by **event-time overlap**
    (`batch.from_ms < q.range.to_ms && q.range.from_ms < batch.to_ms`) and
    filter records strictly within half-open `[q.range.from_ms, q.range.to_ms)`,
    preserving canonical `OriginId`, exact `sum_exact`, and `l0_hub_retention_gap`
    whenever `l0-expiry.json` overlaps the query range or is corrupt/unreadable.
  - **Stream-Keyed Single-Resolution Selection in Hub `aggregate` (Zero L0+L1 Double-Counting & Zero Unlisted-Stream Undercounting)**:
    - Extend `PartitionIdentity` with optional `stream_id: Option<String>`
      (`skip_serializing_if = "Option::is_none"`, populated from
      `source_range.stream_id` when present) so cross-resolution disjointness in
      `vela-core` / `vela-query::import` compares `(node, signal, stream_id,
      range)`: partitions with distinct explicit `stream_id`s are disjoint,
      while a partition omitting `stream_id` conservatively overlaps every
      stream on that `(node, signal)`.
    - Never sum `L0` and `L1` batches for the same `(node_id, signal, stream_id,
      time_range)` in either direct Hub or federated `aggregate` queries.
    - When `OperationV1::Aggregate` specifies `filter` or `metric_field`, use
      **L0 only** (never falling back to L1); degrade `coverage` to `"partial"`
      with concrete reasons if L0 has `l0_hub_retention_gap` OR if the Hub holds
      L1 batches for other streams on matching `(node_id, signal)` lacking L0
      coverage (`l1_only_streams_excluded`).
    - When `OperationV1::Aggregate` is unfiltered without `metric_field`: if any
      matching L1 batch for `(node_id, signal)` lacks `stream_id`, fall back to
      **L1 only** for that `(node_id, signal)`; otherwise select strictly one
      resolution per **`(node_id, signal, stream_id)`** — using **L0** for
      streams whose L0 batches cover the query window without
      `l0_hub_retention_gap`, and **L1** for remaining streams (including
      unlisted L1-only streams). Report `coverage: "partial"` whenever any
      selected stream tier is incomplete, and verify with both direct Hub and
      federated tests where one listed L0+L1 stream and one unlisted L1-only
      stream coexist on the same node.
  - Enforce exact L0 disjointness in `vela-query::import::federation`:
    check **L0 vs L0** partitions across multiple Hubs by `(canonical_node_id,
    stream_id, epoch, source_range)` (failing closed with `overlapping_partition`
    on overlapping source ranges or missing identity), and compare Hub L0
    canonical `node_id` against each live edge leaf's canonical `node_id` (not
    target aliases), failing closed whenever a Hub L0 partition and a live edge
    leaf overlap on the same canonical `node_id` or lack verifiable identity.
- **Cloudflare Edge Boundary (`edge/cloudflare`)**:
  - Edge Summary Hub (`/v1/import/batch`) MUST continue to refuse
    `BatchTier::RawRelay` (`403`, `I1` and D1 cost protection) and advertise
    `raw_l0_import_v1: false`.
  - Edge R2 Forward Relay (`/v1/relay/push`) remains zero-buffer pass-through
    (`FWD-01`), honoring optional per-token `allow_raw_l0 === false` refusal
    (`403`), with ADR-0009 documenting dedicated-tenant isolation for Edge L0
    relay traffic.

- Verified-by: `check:check`
- Verified-by: `check:check-edge`
- Verified-by: `test:rust/crates/vela-spool/src/lib.rs::raw_shipping_needs_all_three_keys`
- Verified-by: `test:rust/crates/vela-spool/src/lib.rs::raw_batches_have_their_own_pool_and_leave_first`
- Verified-by: `test:rust/crates/vela-query/src/l0.rs::aggregate_selects_one_resolution_per_stream`
- Verified-by: `test:rust/crates/vela-query/src/l0.rs::federation_proves_l0_disjointness_by_canonical_identity`
- Verified-by: `test:rust/crates/vela-cli/tests/raw_l0.rs::raw_records_travel_to_the_hub_and_expire_explained`
