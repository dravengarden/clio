# Honest SnapshotFrontier, durable LogFs retention pins, bounded semi/left assertion joins, and explicit opt-in L0 off-host Hub/Relay

## Context

Stages A, B0, and B1 established lossless canonical record identity (`OriginId`),
bitemporal multi-lineage assertions (`assertions-v1/`), bounded read-only
`Plan` / `Compare` analytics, and domain-isolated Artifact CAS (`artifacts-v1/`)
with Assertion-aware GC. However, four concrete gaps remain for reproducible
evaluation datasets and cross-node raw replay:

1. **No reproducible read frontier (`SnapshotFrontier`)**: Repeated queries over
   evolving `LogFs` streams and `assertions-v1/` stores have no immutable upper
   cutoff, no separation between logical query semantics (`semantic_hash`) and
   execution `QueryBudget`, and no way to distinguish a truly reproducible
   replay from one invalidated by retention pruning, rollback, or missing
   generations.
2. **No durable `LogFs` retention pins**: Assertions (`pins-<gen>.json`) and
   Artifacts (ref ledger) already support durable retention pinning, but `LogFs`
   log/trace streams have no owner-managed pin mechanism. Without bounded
   stream pins, any evaluation snapshot over traces or records expires as soon
   as routine age or disk-cap retention prunes a segment.
3. **Incomplete bounded relational assertion joins**: Stage B0 implemented
   `lookup`, `latest`, and `anti_join` on `OperationV1::Assertions`, leaving
   `semi_join` (filter left telemetry by matching active assertions / typed
   values) and `left_join` (enrich left telemetry rows with latest per-lineage
   resolved assertion states) unimplemented.
4. **No explicit opt-in L0 off-host Hub/Relay contract (ADR-0008 Tier 2 gap)**:
   `clio-spool` has only a coarse `allow_raw_relay` boolean without per-stream
   allowlists or explicit privacy acknowledgment, Native `[hub]` unconditionally
   rejects `BatchTier::RawRelay` (`403`), and `clio-query::import` cannot query
   imported `L0` batches. ADR-0008 explicitly requires a dedicated privacy,
   quota, and recovery ADR before enabling off-host raw `L0` export.

Stage C closes all four gaps while strictly preserving Clio's core invariants:
zero extra overhead when opt-in features are disabled, lock-free offline reads,
single-owner storage locks, honest degradation, strictly five read-only MCP
tools, zero new external crate dependencies (`cargo deny` clean), and zero
extra Cloudflare D1/R2/DO cost when disabled.

## Options & Trade-offs

### 1. Frontier coordinates surviving `LogFs` compression
- **Option A (Rejected — raw byte offset only)**: Recording only
  `active-<n>.jsonl` byte offsets breaks reproducibility as soon as background
  compression turns `active-<n>.jsonl` into `seg-<n>.jsonl.zst`.
- **Option B (Chosen — generation set + `max_ordinal`)**: Because `origin.ordinal`
  excludes definitions and is invariant through compression (`specs/domains/storage.md`),
  capturing `present_generations`, `(max_generation, max_ordinal)`, active
  `epoch`, and `pruned_through_ms` lets replay verify every captured generation
  identically across raw and compressed layouts while deterministically
  excluding later appends (`generation > max_generation` or
  `generation == max_generation && ordinal > max_ordinal`).

### 2. Durable `LogFs` pin storage and disk-exhaustion protection
- **Option A (Rejected — unbounded pins or separate global database)**:
  Unbounded pins could fill `storage.global_max_bytes` and starve live OTLP
  ingestion; a central DB violates plain-file single-owner storage (ADR-0001).
- **Option B (Chosen — per-stream `pins.json` with finite TTL & hard byte cap)**:
  Store `StreamPinsV1` in `<stream_dir>/pins.json` under the stream's existing
  `owner.lock` (matching `pruned.json` permissions and fail-closed corruption
  handling). Require finite `expires_ms`, cap active pins per stream (`<= 256`),
  and cap total pinned bytes at `min(storage.max_pinned_bytes, global_max_bytes / 2)`
  so live ingestion always retains at least 50% of disk budget while unexpired
  pins cannot be silently evicted. Expose live owner mutations strictly via an
  opt-in authenticated `[pins_api]` listener reusing `services::Config`.

### 3. Remaining bounded joins placement
- **Option A (Rejected — new MCP tools or separate join DSL)**: Violates the
  strict 5-tool MCP boundary and introduces duplicate grammar.
- **Option B (Chosen — `semi_join` & `left_join` modes on `OperationV1::Assertions`)**:
  Reuse existing `OperationV1::Assertions`, coordinator-side chain resolution,
  and `clio_describe` progressive discovery (`assertion_joins_v1` capability).

### 4. Opt-in L0 off-host forwarding boundary (ADR-0009)
- **Option A (Rejected — allow raw L0 on Edge D1 Hub or global boolean flag)**:
  Raw L0 telemetry in Cloudflare D1 would violate D1 row-size and cost
  guardrails (`FWD-01`, `FWD-08`); a single shipper boolean risks accidental
  wholesale raw export.
- **Option B (Chosen — triple-key opt-in + isolated Native Hub L0 pool + Edge D1 refusal)**:
  Keep L0 off-host disabled by default (`I1`). Require explicit shipper
  `allow_raw_relay = true` + `raw_relay_ack_privacy = true` + non-empty
  `raw_relay_streams` allowlist (no wildcards), explicit Native `[hub]`
  `allow_raw_l0 = true` + per-token `allow_raw_l0 = true` + isolated
  `raw_l0_max_bytes` / `raw_l0_tenant_max_bytes` pool (preventing L0 bursts
  from starving L2/L3 alerts), and keep Edge D1 Summary Hub strictly refusing
  `raw_relay` (`403`).

## Decision & Invariants

Stage C upholds every existing Clio invariant (`I1`–`I6`, `FWD-01`–`FWD-08`) and
adds four domain-neutral contracts:

1. **Honest Binary Reproducibility (`req-c0s001`)**: `SnapshotFrontierV1`
   commits strictly to `"reproducible" | "snapshot_expired"`. Any pruned or
   corrupt captured generation, inconsistent epoch/ordinal rollback, legacy
   unaddressable stream, assertion pruning past the frontier, artifact domain
   mismatch, missing target, or unsupported live source returns
   `"snapshot_expired"` with concrete `snapshot_reasons[]` and degraded
   `coverage`. `semantic_hash` is decoupled from execution `QueryBudget` and
   `OutputEncoding`.
2. **Bounded Pin Safety (`req-c0p001`)**: `LogFs` stream pins require finite
   TTLs, fail closed on corrupt `pins.json`, allow lossless `active -> seg`
   compression, exclude pinned generations from eviction and
   `reclaimable_stream_bytes`, and cap pinned bytes to `<= 50%` of
   `global_max_bytes`.
3. **Conflict-Honest Joins (`req-c0j001`)**: `semi_join` and `left_join` never
   silently resolve assertion forks (`state == "conflict"`), never hide
   unaddressable legacy records, and degrade `join_honesty` to `"unverified"`
   whenever left or right scans are incomplete.
4. **Defense-in-Depth L0 Off-Host Isolation (`req-c0r001`, ADR-0009)**: Raw L0
   export stays off by default, requires explicit triple-key opt-in on shipper
   and dual-key + isolated byte pool on Native Hub, scrubs legacy unscrubbed
   records before sealing, refuses L0 import on Cloudflare Edge D1 Hub, and
   enforces `source_range` and federated `PartitionIdentity` disjointness
   between Hub L0 and live edge L0 leaves.

## Migration / Compatibility

- **Backward compatible wire defaults**: New `QueryV1` fields
  (`capture_snapshot`, `snapshot`), `ResultV1` fields (`semantic_hash`,
  `snapshot`, `snapshot_status`, `snapshot_reasons`), and `AssertionQuery`
  fields (`value_filter`) are optional (`skip_serializing_if = "Option::is_none"`
  / `Vec::is_empty`), preserving byte-identical output and `query_hash` for all
  existing requests.
- **Capability negotiation**: Peers advertise `snapshot_v1`,
  `assertion_joins_v1` in `ExecHelloV1` / query `/v1/capabilities`, and
  `raw_l0_import_v1` in Native `[hub]` `/v1/capabilities` (only when
  `allow_raw_l0 = true`). Callers fail closed rather than sending unsupported
  Stage C requests to older peers.
- **Existing `clio-spool` & `[relay]` configs**: Existing L1/L2/L3 configs
  (`allow_raw_relay = false`) require zero changes. Existing `[relay]` tokens
  omitting `allow_raw_l0` remain compatible with Phase 2/3 relay pass-through,
  while setting `allow_raw_l0 = false` explicitly blocks `raw_relay` on that
  token. Any `ShipConfig` setting `allow_raw_relay = true` must explicitly
  declare `raw_relay_ack_privacy = true` and a non-empty `raw_relay_streams`
  allowlist.
- **Documentation & ADR closure**: On `vasco spec close`, materialize
  `specs/domains/snapshots.md` (`req-c0s001`, `req-c0p001`, `req-c0j001`),
  `specs/decisions/adr-0009-opt-in-l0-off-host-relay.md`, and `req-c0r001` in
  `specs/domains/spool-and-service.md`, with cross-references in
  `specs/architecture/system.md`, `specs/domains/mcp.md`, and
  `specs/domains/serverless-edge.md`. Register `specs/domains/snapshots.md` and
  `specs/decisions/adr-0009-opt-in-l0-off-host-relay.md` in `specs/vasco-spec.ts`
  and `specs/README.md`.

## Delta

### ADDED req-c0s001: Honest `SnapshotFrontierV1` (`snapshot_v1`) and `semantic_hash` separation

Define the domain-neutral `SnapshotFrontierV1` model in `clio-core` (native +
`wasm32`, JSON Schema 2020-12 in `contracts/snapshot-frontier-v1.json`) and
integrate capture and replay across `clio-fs`, `clio-query`, `clio-exec`,
`clio-mcp`, `clio-cli`, `clio-wasm`, and `edge/cloudflare`:
- **Canonical Frontier Model (`SnapshotFrontierV1`)**:
  - Carry `v: 1` (`deny_unknown_fields`), deterministic `snapshot_id = "snap_" +
    hex(sha256(JCS(canonical frontier excluding snapshot_id, created_ms,
    pin_ids)))`, `created_ms`, `as_of_ms`, optional `semantic_hash`, optional
    `pin_ids` (`<= 64` safe IDs), and deterministically sorted `targets`
    (`<= 64`, unique `target_id`).
  - Each `TargetFrontierV1` records `target_id`, canonical store `node_id`
    (`<data_dir>/node-id`), sorted `streams` (`<= 256` per target), optional
    `assertions` (`manifest_generation`, `manifest_sha256`, decimal-string
    `last_recorded_ns`, decimal-string `pruned_through_ns`), and optional
    domain-scoped `artifacts` (`manifest_generation`, `manifest_sha256`,
    `domain_key_fingerprint`, never leaking cross-domain metadata).
  - Each `StreamFrontierV1` records `stream_id`, optional 32-hex active `epoch`,
    `min_generation`, `max_generation`, optional decimal-string `max_ordinal`
    (inclusive highest committed record ordinal in `max_generation`), sorted
    unique `present_generations` (`<= 1,024`, overlapping the captured range),
    optional `pruned_through_ms`, and `legacy: bool`.
- **`semantic_hash` vs `query_hash` Separation**:
  - Add optional `capture_snapshot: Option<bool>` and
    `snapshot: Option<SnapshotFrontierV1>` to `QueryV1`, and optional
    `semantic_hash`, `snapshot`, `snapshot_status` (`"reproducible" |
    "snapshot_expired"`), and `snapshot_reasons` to `ResultV1` (omitted when
    unused so existing responses and `query_hash` remain byte-identical).
  - Compute `semantic_hash` as `sha256:<64-hex>` over RFC 8785 JCS of the
    normalized query with `budget`, `encoding`, `depth`, `operation.cursor`,
    `snapshot`, and `capture_snapshot` removed, so replaying the same logical
    query under a different `QueryBudget` or `OutputEncoding` preserves
    `semantic_hash`. Exclude `capture_snapshot` and `operation.cursor` from
    `query_hash`, while retaining `snapshot` in `query_hash` so pagination
    cursors cannot mix different snapshots.
- **Lock-Free Frontier Capture & Honest Replay Verification**:
  - Support `capture_snapshot` and `snapshot` replay on `records`, `trace`,
    `logs`, `aggregate`, `assertions` (all modes), `plan`, and `compare`. Reject
    `snapshot` explicitly (`invalid_argument` / `unsupported_snapshot_operation`)
    on unsupported live-only operations or external non-LogFs sources
    (`victoria_logs`, `journald`, `command`) rather than fabricating
    reproducibility.
  - On capture, record all matching local `LogFs` streams (and `assertions-v1/`
    when initialized) lock-free up to committed `.len` / verified `.idx.json`
    boundaries.
  - On replay, enforce upper-bound cutoffs across `LogFs` reads (ignore new
    streams absent from the frontier and ignore records with `generation >
    max_generation` or `(generation == max_generation && ordinal >
    max_ordinal)`) and clamp assertion reads to `min(as_of_recorded_ns,
    frontier.last_recorded_ns)`.
  - Preserve reproducibility across lossless `active-<g>.jsonl ->
    seg-<g>.jsonl.zst` compression using stable `origin.ordinal`.
  - Report `snapshot_status: "snapshot_expired"` with concrete
    `snapshot_reasons[]` and degraded `coverage` (`partial` or `unavailable`)
    whenever: any generation in `present_generations` is missing or fails
    integrity checks; `max_generation` lacks `max_ordinal` or its active `epoch`
    mismatches; `legacy == true`; retention crossed the captured range;
    `assertions-v1/` pruned past `frontier.pruned_through_ns`, rolled back
    `manifest_generation`, or became unavailable/corrupt; `artifacts` drifted or
    became unavailable; `snapshot.semantic_hash` (when bound) mismatches the
    query's `semantic_hash`; or any federated target in the snapshot is missing
    or expired.
- **Federation, MCP & Edge Boundaries**:
  - Advertise `snapshot_v1` in `ExecHelloV1` and `/v1/capabilities`; fail closed
    when forwarding `capture_snapshot` or `snapshot` to a target lacking
    `snapshot_v1`. Coordinator merges per-target frontiers on capture and slices
    matching `TargetFrontierV1` per target on replay.
  - Keep `clio-mcp` strictly at 5 read-only tools (discoverable via
    `clio_describe` topic `snapshot` / `query`).
  - Keep `edge/cloudflare` at zero extra D1/R2/DO cost (`snapshot_v1: false` for
    local summaries) while validating `SnapshotFrontierV1` and `semantic_hash`
    in `clio-wasm` and supporting federated HTTPS forwarding to authorized live
    leaves advertising `snapshot_v1: true`.

- Verified-by: `check:check`

### ADDED req-c0p001: Bounded owner-managed durable `LogFs` retention pins (`pins.json`), live `[pins_api]`, and unified `clio snapshot` / `clio pin` CLI

Provide owner-managed durable retention pins for `LogFs` streams with strict
anti-exhaustion guardrails, an opt-in live authenticated HTTP API, and unified
CLI commands:
- **Per-Stream Durable Pin Store (`<stream_dir>/pins.json`, `clio-fs`)**:
  - Persist `StreamPinsV1` (`v: 1`, `pins: Vec<StreamPin>`) atomically
    (write-fsync-rename + dir fsync) under the stream's existing `owner.lock`
    and `EvidenceAccess` policy, adding `pins.json` to `fs_security.rs` allowed
    metadata filenames.
  - Require each `StreamPin` to carry unique safe `pin_id`,
    `min_generation <= max_generation`, `created_ms`, strictly finite
    `expires_ms > created_ms`, optional `reason` (`<= 256` bytes), and optional
    `snapshot_id`.
  - Enforce strict safety ceilings: `<= 256` active pins per stream,
    `pins.json <= 256 KiB`, configurable `storage.max_pin_ttl` (default `"30d"`,
    hard ceiling `"365d"`), and configurable `storage.max_pinned_bytes` (default
    `25%` of `storage.global_max_bytes`, hard-capped at `<= 50%` of
    `storage.global_max_bytes`; `0` disables LogFs pinning). Reject mutations
    exceeding TTL, count, or pinned-byte budgets (`pin_budget_exceeded` /
    `pin_limit_exceeded`).
- **Fail-Closed Retention & Compression Integration**:
  - If `pins.json` exists and is corrupt or unreadable, fail closed and refuse
    destructive eviction on that stream (matching corrupt `pruned.json`).
  - While a pin is unexpired (`expires_ms > now_ms`), protect every generation
    `g` in `[min_generation, max_generation]` from eviction across
    `enforce_retention`, `evict_oldest_segment_*`, `evict_oldest_raw_*`, and
    `retain_unopened_age_only`, while continuing to allow lossless compression
    from `active-<g>.jsonl` to `seg-<g>.jsonl.zst`.
  - Exclude pinned generations from `reclaimable_stream_bytes` so global disk
    reconciliation never loops on pinned segments and never silently breaks an
    active unexpired pin; active streams retain at least 50% of
    `global_max_bytes` for live writes.
  - Stop protecting expired pins (`expires_ms <= now_ms`) immediately and lazily
    prune expired entries during maintenance or pin updates.
- **Separated Opt-In Live HTTP API (`[pins_api]`, disabled by default)**:
  - Reuse the isolated `services::Config` listener/semaphore/secret/non-loopback
    fail-closed infrastructure on a dedicated listener separate from OTLP
    `:4318`, `[query_api]`, and `[assertions_api]`.
  - Require explicit bearer-token authentication for non-loopback binds with
    least-privilege roles (`"pin_admin"` for `POST /v1/pins/streams`,
    `DELETE /v1/pins/streams/{pin_id}`, `GET /v1/pins/streams`; `"pin_reader"`
    for `GET /v1/pins/streams` only), executing live stream pin mutations
    through `StreamManager` under live stream ownership with durable
    fsync-before-ack.
- **Unified Local CLI (`clio snapshot` & `clio pin`)**:
  - Provide `clio snapshot capture` (lock-free frontier capture; optional `--pin`
    with `--ttl` and `--reason` pinning involved LogFs streams, assertions,
    and/or artifact refs via owner locks or configured live APIs) and
    `clio snapshot verify` (lock-free offline reproducibility check returning
    exit code `0` reproducible, `3` `snapshot_expired`, `1` error).
  - Provide `clio pin create`, `clio pin list`, and `clio pin release` operating
    under stream `owner.lock` (reporting busy cleanly if `clio serve` holds the
    lock) or against live `[pins_api]` via `--api-url` + `--token-file`
    (enforcing verified HTTPS for non-loopback origins).

- Verified-by: `check:check`

### ADDED req-c0j001: Honest bounded `semi_join` and `left_join` modes on `OperationV1::Assertions` (`assertion_joins_v1`)

Complete Clio's bounded relational assertion joins on `OperationV1::Assertions`
across `clio-core`, `clio-query`, `clio-exec`, `clio-mcp`, `clio-cli`, and
`edge/cloudflare` without adding new MCP tools or query DSL syntax:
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
  - Return `matched` left-hand items having at least one matching resolved
    assertion chain satisfying `value_filter` (default: `state == "active"`).
  - Whenever a candidate chain has an unresolved fork (`state == "conflict"`)
    and `value_filter.state` is not explicitly `"conflict"`, never silently pick
    one variant as matched: report the item in `ambiguous`, set
    `join_honesty: "unverified"`, and degrade `coverage` to `"partial"` with
    reason `assertion_fork_conflict`.
  - Whenever either left or right scan is incomplete (`coverage != complete`,
    `truncated`, pruned/loss gap, or unaddressable legacy records), report
    `join_honesty: "unverified"`, `coverage: "partial"`, explicit
    `unaddressable_count`, and concrete `reasons`.
- **`mode: "left_join"`**:
  - Return bounded `rows`, each pairing a left-hand `record` or `trace` target
    with `assertions` (all latest resolved chains per `(key, lineage_id)`
    matching optional `key`, `lineage_id`, and `value_filter`) and
    `unmatched: bool`.
  - When the right-hand scan is incomplete, degrade every attached chain state
    to `"unknown"`, set `join_honesty: "unverified"`, and set
    `coverage: "partial"`.
- **Federation, Capability Negotiation & MCP**:
  - Perform coordinator-side multi-target join resolution over merged left
    targets and right assertion variants (identical soundness to `anti_join`).
  - Advertise `assertion_joins_v1` in `ExecHelloV1` and `/v1/capabilities`; fail
    closed when targeting a peer without `assertion_joins_v1`.
  - Document `semi_join`, `left_join`, and `value_filter` in the existing
    `clio_describe` `assertions` stub (`<= 1.5 KiB`), preserving strictly 5
    read-only MCP tools and zero extra Cloudflare D1/R2/DO cost (`edge/cloudflare`
    forwards only to authorized live HTTPS leaves advertising
    `assertion_joins_v1: true`).

- Verified-by: `check:check`

### ADDED req-c0r001: Explicit opt-in L0 off-host shipping, Relay, and Native Hub import/query contract (ADR-0009, `raw_l0_import_v1`)

Publish **ADR-0009** (`specs/decisions/adr-0009-opt-in-l0-off-host-relay.md`)
fulfilling ADR-0008's privacy, quota, and recovery prerequisite, and implement
bounded opt-in `BatchTier::RawRelay` (`Resolution::L0`) off-host shipping and
Native Hub import/query while preserving `I1` default-off local privacy:
- **Shipper Triple-Key Opt-In (`clio-spool`)**:
  - Keep `allow_raw_relay = false` by default (`I1`).
  - When `allow_raw_relay = true`, `ShipConfig::check` MUST fail closed unless
    ALL three controls are explicitly set:
    1. `allow_raw_relay = true`
    2. `raw_relay_ack_privacy = true` (explicit operator privacy acknowledgment)
    3. `raw_relay_streams = [...]` — non-empty list of explicit `safe_id` stream
       names (rejecting wildcards such as `"*"` or empty lists), shipping ONLY
       listed streams as `BatchTier::RawRelay`.
  - Support optional independent `raw_relay_max_bytes` and
    `raw_relay_max_rate_bytes_per_sec` caps bounded within overall spool limits.
  - Allow opt-in `RawRelay` shipping to either `relay_url` or `hub_url`; before
    shipping `RawRelay` directly to `hub_url`, verify `/v1/capabilities`
    advertises `raw_l0_import_v1` (quarantining/refusing cleanly instead of
    blindly retrying `403`).
  - Apply `req-a0f001` credential-scoped scrubbing to legacy/unscrubbed source
    records before sealing `RawRelay` batches, and preserve canonical
    `OriginId` (`origin`) and `source_range` on wire.
- **Native Hub (`[hub]`) & Relay (`[relay]`) Dual-Key Opt-In & Isolated L0 Quota**:
  - Add opt-in `[hub]` fields: `allow_raw_l0: bool` (default `false`),
    `raw_l0_max_bytes: u64`, `raw_l0_tenant_max_bytes: u64`, and
    `raw_l0_max_age: String` (default `"24h"`), plus per-token
    `allow_raw_l0: bool` (default `false`) on `[[hub.tokens]]` (and optional
    `allow_raw_l0: Option<bool>` on `[[relay.tokens]]`, rejecting `RawRelay`
    with `403` when explicitly `false`).
  - Fail `[hub]` preflight if `allow_raw_l0 = true` lacks positive
    `raw_l0_max_bytes` and `raw_l0_tenant_max_bytes`.
  - Reject `BatchTier::RawRelay` on `[hub]` with `403 Forbidden` unless BOTH
    `[hub].allow_raw_l0 == true` AND the authenticated token has
    `allow_raw_l0 == true` AND `node_id` is in `authorized_node_ids`.
  - Account `RawRelay` storage strictly in its own isolated L0 byte pool
    (`raw_l0_tenant_max_bytes` / `raw_l0_max_bytes`) separate from L1/L2/L3
    `tenant_max_bytes` / `max_bytes` so L0 traffic spikes can NEVER reject,
    evict, or starve `l2_episode` or `l3_alert` imports.
  - Advertise `raw_l0_import_v1` in `[hub]` `/v1/capabilities` ONLY when
    `allow_raw_l0 == true`.
- **Native Hub L0 Querying & Disjointness (`clio-query::import`)**:
  - Extend `clio-query::import::read` to execute `records`, `trace`, and
    `aggregate` over imported `BatchTier::RawRelay` batches on Native Hub with
    `Resolution::L0`, preserving canonical `OriginId`, exact `sum_exact`,
    `source_range` overlap rejection, `raw_l0_max_age` expiry (reporting
    `l0_hub_retention_gap` when L0 batches were expired), and
    `PartitionIdentity` disjointness against live edge `L0` leaves in federated
    queries (never double-counting a node present in both Hub L0 and live edge
    L0).
- **Cloudflare Edge Boundary (`edge/cloudflare`)**:
  - Edge Summary Hub (`/v1/import/batch`) MUST continue to refuse
    `BatchTier::RawRelay` (`403`, `I1` and D1 cost protection) and advertise
    `raw_l0_import_v1: false`.
  - Edge R2 Forward Relay (`/v1/relay/push`) remains zero-buffer pass-through
    (`FWD-01`), honoring optional per-token `allow_raw_l0 === false` refusal
    (`403`).

- Verified-by: `check:check`
- Verified-by: `check:check-edge`

## Verification

- `nix develop -c just check` (all Rust unit/integration tests, clippy, fmt,
  `wasm32-unknown-unknown`, Edge TypeScript & Node tests, OpenAPI contract,
  strict Vasco spec check).
- `nix develop -c just release-tooling-check` (`cargo deny` zero duplicate
  versions, `scan-private` clean, release contracts).
- `nix develop -c vasco spec check-anchors --all` (all living spec anchors
  resolve to automated tests/checks before close).
- `nix develop -c just bench 5` (hot-path log p99 <= 2 us, writer CPU and write
  amplification regression check).
