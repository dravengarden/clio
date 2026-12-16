# Honest SnapshotFrontier, durable LogFs retention pins, bounded semi/left assertion joins, and explicit opt-in L0 off-host Hub/Relay

## Context

Stages A, B0, and B1 established lossless canonical record identity (`OriginId`),
bitemporal multi-lineage assertions (`assertions-v1/`), bounded read-only
`Plan` / `Compare` analytics, and domain-isolated Artifact CAS (`artifacts-v1/`)
with Assertion-aware GC. Four concrete gaps remain for reproducible evaluation
datasets and cross-node raw replay:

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
   `clio-spool` has only a coarse `allow_raw_relay` boolean with lossy `Row`
   payloads and no stream allowlist or privacy acknowledgment; Native `[hub]`
   unconditionally rejects `BatchTier::RawRelay` (`403`); and
   `clio-query::import` cannot query imported `L0` batches or prove L0-vs-L0
   disjointness. ADR-0008 requires a dedicated privacy, quota, and recovery ADR
   before enabling off-host raw `L0` export.

Stage C closes all four gaps while strictly preserving Clio's core invariants:
zero extra overhead when opt-in features are disabled, lock-free offline reads,
single-owner storage locks, honest degradation, strictly five read-only MCP
tools, zero new external crate dependencies (`cargo deny` clean), and zero
extra Cloudflare D1/R2/DO cost when disabled.

## Options & Trade-offs

### 1. Frontier coordinates surviving `LogFs` compression, restart, and post-pin eviction
- **Option A (Rejected — raw byte offset + latest active epoch + live `pruned.json`)**:
  Raw byte offsets break on `active -> seg` compression; latest active epoch
  breaks on normal restart (reopening appends a new epoch marker in the same
  generation); comparing live `pruned.json` breaks when an unpinned generation
  *after* a pinned range is evicted.
- **Option B (Chosen — range-encoded captured generations + `(max_generation, max_ordinal, max_ordinal_epoch)`)**:
  Record closed inclusive `generation_ranges` (`<= 64` intervals) overlapping
  `query.range`, the exact `max_ordinal_epoch` owning `(max_generation,
  max_ordinal)`, and capture-time `pruned_through_ms`. On replay, verify every
  generation in `generation_ranges` is physically present and integrity-checked
  (surviving `active -> seg` compression via stable `origin.ordinal`), verify
  the record at `(max_generation, max_ordinal)` matches `max_ordinal_epoch`
  (surviving normal restarts), and only compare live `pruned.json` when no
  generations were captured or when checking pre-capture loss. Ordinary
  non-snapshot queries still conservatively honor live `pruned.json`.

### 2. Durable `LogFs` pin storage, cross-stream concurrency, and operator boundary
- **Option A (Rejected — per-stream unserialized budget check or tenant-scoped `[pins_api]`)**:
  Concurrent CLI/server pin admissions can race past a global cap; charging an
  active generation at current size allows post-pin growth to breach the cap;
  `LogFs` streams under `<data_dir>/<kind>/<slug>` are host-global, so tenant
  tokens on `[pins_api]` would have no real isolation.
- **Option B (Chosen — store-wide `pins.lock` + max-size active charging + host-operator `[pins_api]`)**:
  Serialize all `LogFs` pin mutations across streams with `<data_dir>/pins.lock`
  (strict lock order: `pins.lock` -> stream `owner.lock`). Charge pinned
  unsealed `active-<g>.jsonl` files at `max(current_bytes, policy.segment_bytes)`
  (or seal before pinning). Compute headroom after non-reclaimable usage
  (`artifacts-v1`, `assertions-v1`, raw metrics) so at least 50% of
  reclaimable `LogFs` capacity stays free for live writes. Make `[pins_api]`
  explicitly host-operator-scoped with optional `allowed_streams` allowlists
  and stream-qualified deletion `DELETE /v1/pins/streams/{kind}/{stream}/{pin_id}`.

### 3. Remaining bounded joins & federated fork isolation
- **Option A (Rejected — leaf-side `value_filter` or fork-induced `Coverage::Partial` on leaves)**:
  Leaf-side filtering hides higher-revision retractions/conflicts on other
  leaves, and leaf-side fork degradation causes the coordinator to mark every
  unrelated chain `"unknown"`.
- **Option B (Chosen — unfiltered leaf variants + coordinator-side resolution & per-target fork scoping)**:
  Leaves return unfiltered latest-revision variants and report `coverage`
  strictly for scan completeness. The coordinator merges across targets,
  resolves latest revisions, detects forks per target/chain (`ambiguous` +
  `assertion_fork_conflict`), and applies `value_filter`.

### 4. Opt-in L0 off-host forwarding boundary (ADR-0009)
- **Option A (Rejected — shared batch-count/spool pools, lossy `Row` payloads, or Edge D1 L0 import)**:
  Shared batch counts or `drop_oldest` spool eviction allow L0 spikes to starve
  L2/L3 alerts; lossy `Row` payloads lack `OriginId`; receipt-time envelopes
  cannot prove L0-vs-L0 disjointness; D1 cannot hold raw L0 within `FWD-08`.
- **Option B (Chosen — triple-key opt-in + lossless `l0_record_v1` + isolated L0 byte/batch/spool pools + durable Hub expiry ledger + Edge D1 refusal)**:
  Keep L0 off-host disabled by default (`I1`). Require triple-key opt-in on the
  shipper (`allow_raw_relay`, `raw_relay_ack_privacy`, explicit `<kind>/<stream>`
  `raw_relay_streams` covering `logs/` and `traces/`), additive L0 shipping so
  L1–L3 alerts continue uninterrupted, dedicated L0 sub-pool in `clio-spool`
  evicting L0 before L1–L3, dedicated L0 byte AND batch-count pools on Native
  `[hub]` and `[relay]`, versioned lossless `l0_record_v1` payloads with
  mandatory `source_range` + `epoch` + event-time bounds + canonical `node_id`,
  durable Hub `l0-expiry.json` watermark + bounded receipt tombstones, and
  continued `403` refusal on Cloudflare Edge D1 Summary Hub.

## Decision & Invariants

Stage C upholds every existing Clio invariant (`I1`–`I6`, `FWD-01`–`FWD-08`) and
adds four domain-neutral contracts:

1. **Honest Binary Reproducibility (`req-c0s001`)**: `SnapshotFrontierV1`
   commits strictly to `"reproducible" | "snapshot_expired"`, fits under a
   hard `32 KiB` serialized ceiling (`snapshot_too_large` instead of
   truncating), survives lossless `active -> seg` compression and normal
   restarts, decouples `semantic_hash` from `QueryBudget`/`OutputEncoding`
   (verified once at the coordinator), binds capture-page cursors to the
   equivalent replay query, and defines artifact drift strictly as rollback,
   key-fingerprint change, or loss/tombstoning of a referenced artifact.
2. **Bounded Pin Safety (`req-c0p001`)**: `LogFs` stream pins serialize via
   store-wide `pins.lock`, require finite TTLs, charge unsealed active
   generations at `max(current_bytes, segment_bytes)`, reserve `>= 50%` of
   reclaimable `LogFs` capacity after non-reclaimable stores, fail closed on
   corrupt `pins.json`, expose host-operator `[pins_api]` with stream-qualified
   routes, and execute `capture --pin` pin-first with rollback on failure.
3. **Conflict-Honest Joins (`req-c0j001`)**: `semi_join` and `left_join`
   resolve variants at the coordinator after federation merge, never silently
   pick a forked variant, leave `semi_join` `matched` empty when right-hand
   scans are incomplete, and isolate per-target conflicts without degrading
   unrelated complete chains to `"unknown"`.
4. **Defense-in-Depth L0 Off-Host Isolation (`req-c0r001`, ADR-0009)**: Raw L0
   export stays off by default, uses versioned lossless `l0_record_v1` payloads
   with event-time bounds and non-stripped `source_range`/`epoch`/canonical
   `node_id`, isolates L0 byte, batch-count, and shipper eviction pools from
   L1–L3 alerts, persists durable expiry watermarks and receipt tombstones on
   Native Hub before unlinking expired L0 batches, enforces L0-vs-L0 and
   Hub-L0-vs-live-edge disjointness by canonical `node_id`, and keeps
   Cloudflare Edge D1 Summary Hub refusing `raw_relay` (`403`).

## Migration / Compatibility

- **Backward compatible wire defaults**: New `QueryV1` fields
  (`capture_snapshot`, `snapshot`), `ResultV1` fields (`semantic_hash`,
  `snapshot`, `snapshot_status`, `snapshot_reasons`), and `AssertionQuery`
  fields (`value_filter`) are optional (`skip_serializing_if = "Option::is_none"`
  / `Vec::is_empty`), preserving byte-identical output and `query_hash` for all
  existing requests.
- **Capability negotiation**: Peers advertise `snapshot_v1` and
  `assertion_joins_v1` in `ExecHelloV1` / query `/v1/capabilities`; Native
  `[relay]` advertises `source_range_v1` in `/v1/capabilities` (accessible to
  authenticated producer/drainer tokens on both Native and Edge Relays); Native
  `[hub]` advertises `raw_l0_import_v1` only when `allow_raw_l0 = true`.
  Callers fail closed rather than sending unsupported Stage C requests to older
  peers.
- **Existing `clio-spool` & `[relay]` configs**: Existing L1/L2/L3 configs
  (`allow_raw_relay = false`) require zero changes. Existing `[relay]` tokens
  omitting `allow_raw_l0` remain compatible with Phase 2/3 relay pass-through,
  while setting `allow_raw_l0 = false` explicitly blocks `raw_relay` on that
  token. Any `ShipConfig` setting `allow_raw_relay = true` must explicitly
  declare `raw_relay_ack_privacy = true` and a non-empty `raw_relay_streams`
  list of `<kind>/<stream>` entries. Because enabling `allow_raw_relay = true`
  stamps the canonical store `node_id` (`<data_dir>/node-id`) on all shipped
  tiers (`L0`–`L3`), operators MUST include that canonical `node_id` in each
  Relay and Hub token's `authorized_node_ids` before enabling
  `allow_raw_relay = true` (otherwise L1–L3 alerts return `403` and enter the
  shipper's rejected quarantine). Legacy queued `RawRelay` items lacking
  `l0_record_v1` (`v: 1` + `origin`) are rejected (`422`) by Native `[hub]`
  without corrupting Hub L0 queries.
- **Lowered pin caps**: If `storage.max_pinned_bytes` is lowered below existing
  unexpired pins on restart, existing unexpired pins remain protected while new
  pin admissions are rejected (`pin_budget_exceeded`) until existing pins
  expire or are released.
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
- **Bounded Canonical Frontier Model (`SnapshotFrontierV1`)**:
  - Carry `v: 1` (`deny_unknown_fields`), deterministic `snapshot_id = "snap_" +
    hex(sha256(JCS(canonical frontier excluding snapshot_id, created_ms,
    pin_ids)))`, `created_ms`, `as_of_ms`, optional `semantic_hash`, optional
    `pin_ids` (`<= 64` safe IDs), and deterministically sorted `targets`
    (`<= 64`, unique `target_id`).
  - Enforce a hard serialized frontier cap `MAX_SNAPSHOT_FRONTIER_BYTES =
    32_768` (32 KiB, well inside the 65,536-byte `clio exec` / HTTP request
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
- **Federation, MCP & Edge Boundaries**:
  - Advertise `snapshot_v1` in `ExecHelloV1` and `/v1/capabilities`; fail closed
    when forwarding `capture_snapshot` or `snapshot` to a target lacking
    `snapshot_v1`. Coordinator rewrites each leaf's `"local"` `TargetFrontierV1`
    to the coordinator's resolved `target_id`, merges sorted targets, recomputes
    `snapshot_id`, and stamps coordinator `semantic_hash`.
  - Keep `clio-mcp` strictly at 5 read-only tools (discoverable via
    `clio_describe` topic `snapshot` / `query`).
  - Keep `edge/cloudflare` at zero extra D1/R2/DO cost (`snapshot_v1: false` for
    local summaries) while validating `SnapshotFrontierV1` and `semantic_hash`
    in `clio-wasm` and forwarding `snapshot`/`capture_snapshot` strictly to
    authorized live HTTPS leaves advertising `snapshot_v1: true`.

- Verified-by: `check:check`

### ADDED req-c0p001: Bounded owner-managed durable `LogFs` retention pins (`pins.json`), host-operator `[pins_api]`, and unified `clio snapshot` / `clio pin` CLI

Provide owner-managed durable retention pins for `LogFs` streams with strict
cross-stream admission serialization, anti-exhaustion guardrails, an opt-in
host-operator HTTP API, and unified CLI commands:
- **Per-Stream Durable Pin Store (`<stream_dir>/pins.json`) & Store-Wide Admission Lock (`<data_dir>/pins.lock`)**:
  - Persist `StreamPinsV1` (`v: 1`, `pins: Vec<StreamPin>`) atomically
    (write-fsync-rename + dir fsync) under `<stream_dir>/owner.lock` and the
    stream's `EvidenceAccess` policy, adding `pins.json` to `fs_security.rs`
    allowed metadata filenames.
  - Serialize all `LogFs` pin admissions and releases store-wide using
    `<data_dir>/pins.lock` acquired strictly **before** any stream `owner.lock`
    (fixed lock ordering preventing cross-stream budget races and deadlocks
    across concurrent `clio pin` CLI calls and `clio serve`).
  - Require each `StreamPin` to carry unique safe `pin_id` (per stream),
    `min_generation <= max_generation`, `created_ms`, strictly finite
    `expires_ms > created_ms`, optional `reason` (`<= 256` bytes), and optional
    `snapshot_id`. Under `pins.lock` -> stream `owner.lock`, reject any pin
    whose `max_generation` exceeds the stream's highest existing generation or
    for which any generation in `[min_generation, max_generation]` does not
    currently exist on disk (`invalid_argument` / `pin_generation_not_found`) so
    pins can never reserve uncharged future generations.
  - Enforce strict safety ceilings: `<= 256` active pins per stream,
    `pins.json <= 256 KiB`, configurable `storage.max_pin_ttl` (default `"30d"`,
    hard ceiling `"365d"`), and configurable `storage.max_pinned_bytes` (default
    `25%` of `storage.global_max_bytes`; `0` disables LogFs pinning).
  - Compute the effective pin byte ceiling after accounting for non-reclaimable
    storage counted toward `storage.global_max_bytes` (`artifacts-v1/`,
    `assertions-v1/`, raw metrics, and fixed metadata):
    `effective_pin_cap = min(storage.max_pinned_bytes,
    global_max_bytes.saturating_sub(non_reclaimable_bytes) / 2)`, ensuring at
    least 50% of reclaimable `LogFs` capacity remains available for live writes.
  - Charge the **full resolved existing generation set** `[min_generation,
    max_generation]` against `effective_pin_cap`, charging sealed segments at
    on-disk bytes and any pinned unsealed `active-<g>.jsonl` generation at
    `max(current_active_bytes, stream_policy.segment_bytes)` (or sealing it
    before pinning) so subsequent writes up to rotation cannot silently breach
    `effective_pin_cap`. Reject mutations exceeding TTL, count, or byte caps
    (`pin_budget_exceeded` / `pin_limit_exceeded`). If `storage.max_pinned_bytes`
    is lowered below existing unexpired pins on restart, keep existing unexpired
    pins protected while rejecting new pin admissions until existing pins expire
    or are released.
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
    active unexpired pin.
  - Stop protecting expired pins (`expires_ms <= now_ms`) immediately and lazily
    prune expired entries during maintenance or pin updates.
- **Separated Opt-In Host-Operator HTTP API (`[pins_api]`, disabled by default)**:
  - Reuse the isolated `services::Config` listener/semaphore/secret/non-loopback
    fail-closed infrastructure on a dedicated listener separate from OTLP
    `:4318`, `[query_api]`, and `[assertions_api]`.
  - Because `LogFs` streams (`<data_dir>/<kind>/<slug>`) are host-global rather
    than tenant-partitioned, `[pins_api]` tokens are explicitly host-operator
    scoped: require `role = "pin_admin"` (create/delete/list) or `"pin_reader"`
    (list only), reject tenant-scoped tokens unless explicitly marked host scope
    (`tenant_id = "host"` or omitted with explicit `role`), and support optional
    `allowed_streams: Vec<String>` (`<kind>/<stream_slug>` allowlist restricting
    which streams a token may view or mutate).
  - Expose stream-qualified endpoints:
    - `GET /v1/pins/streams` (optional `?kind=logs|traces&stream=<slug>`,
      filtered to `allowed_streams`)
    - `POST /v1/pins/streams` (body carries explicit `kind`, `stream`,
      `min_generation`, `max_generation`, `ttl_ms`, optional `pin_id`, `reason`,
      `snapshot_id`)
    - `DELETE /v1/pins/streams/{kind}/{stream}/{pin_id}`
    executing live stream pin mutations through `StreamManager` under
    `pins.lock` -> stream `owner.lock` with durable fsync-before-ack.
- **Unified Local CLI (`clio snapshot` & `clio pin`)**:
  - Provide `clio snapshot capture` (lock-free frontier capture) and
    `clio snapshot capture --pin --ttl <dur> [--reason <str>]`, which executes
    strictly **pin-first, capture-second, verify-under-pins**: creates LogFs
    stream pins covering **every captured generation in `generation_ranges`**
    (plus optional assertion chain pins / artifact ref bindings), captures the
    `SnapshotFrontierV1` under the active pins, verifies coverage, and rolls
    back (releases) newly created partial pins on any failure.
  - Provide `clio snapshot verify` (lock-free offline reproducibility check
    returning exit code `0` reproducible, `3` `snapshot_expired`, `1` error).
  - Provide `clio pin create`, `clio pin list`, and `clio pin release` (requiring
    explicit `--kind` + `--stream`) operating under `pins.lock` -> stream
    `owner.lock` (reporting busy cleanly if `clio serve` holds the stream lock)
    or against live `[pins_api]` via `--api-url` + `--token-file` (enforcing
    verified HTTPS for non-loopback origins).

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
- **Versioned Lossless L0 Payload (`l0_record_v1`) & Non-Stripped Provenance**:
  - Seal `BatchTier::RawRelay` items as canonical lossless JSON objects
    `{ "v": 1, "origin": OriginId, "record": LogRecord, "definition": Option<Definition> }`
    (applying `req-a0f001` credential-scoped scrubbing to legacy/unscrubbed
    source records before sealing), carrying **event-time** bounds `[from_ms,
    to_ms)` on `BatchEnvelopeV1`, canonical store `node_id` (`<data_dir>/node-id`),
    and mandatory `source_range` including non-empty 32-hex `epoch`.
  - Never strip `source_range` from `BatchTier::RawRelay` batches in
    `clio-spool/src/send.rs`. Have Native `[relay]` advertise `"source_range_v1"`
    in `/v1/capabilities`, and allow authenticated producer/drainer tokens to
    query `GET /v1/capabilities` on both Native and Edge Relays.
  - Native `[hub]` (`allow_raw_l0 = true`) MUST reject (`422`) any `RawRelay`
    batch missing `source_range`, missing `source_range.epoch`, or containing
    legacy pre-Stage-C items lacking `v: 1` and canonical `origin`.
- **Shipper Triple-Key Opt-In, Additive Tiers & Isolated L0 Sub-Pool (`clio-spool`)**:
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
- **Durable Hub L0 Expiry Ledger, Querying & Exact Disjointness (`clio-query::import`)**:
  - Before Native `[hub]` unlinks any expired `RawRelay` batch (`now -
    received_ms >= raw_l0_max_age`), durably persist (write-fsync-rename + dir
    fsync) `<hub_dir>/l0-expiry.json` recording per-`(tenant_id, node_id,
    stream_id)` monotonic `expired_event_max_ms` and a bounded receipt tombstone
    set (`<= 16,384` entries with `tombstone_evicted_through_ms`) so expired
    gaps survive restarts and retried expired batches are recognized as
    deduplicated/expired rather than accepted as fresh duplicates.
  - Extend `clio-query::import::read` to execute `records`, `trace`, and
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
      `clio-core` / `clio-query::import` compares `(node, signal, stream_id,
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
  - Enforce exact L0 disjointness in `clio-query::import::federation`:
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
