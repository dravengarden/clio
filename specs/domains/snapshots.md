---
type: living
status: current
description: Specify reproducible read frontiers, bounded stream pins and conflict-honest assertion joins.
---

# Snapshots, stream pins and assertion joins

A frontier names what a query read. It holds no data and protects none. Add a stream pin when the data must outlive ordinary retention. `query_hash` covers the frontier's content and excludes its derived `snapshot_id` and `semantic_hash`, so a leaf cursor survives a coordinator.

### req-c0s001: Honest `SnapshotFrontierV1` (`snapshot_v1`) and `semantic_hash` separation

Define the domain-neutral `SnapshotFrontierV1` model in `vela-core` (native +
`wasm32`, JSON Schema 2020-12 in `contracts/snapshot-frontier-v1.json`) and
integrate capture and replay across `vela-fs`, `vela-query`, `vela-exec`,
`vela-mcp`, `vela-observability`, `vela-wasm`, and `edge/cloudflare`:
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
- **Federation, MCP & Edge Boundaries**:
  - Advertise `snapshot_v1` in `ExecHelloV1` and `/v1/capabilities`; fail closed
    when forwarding `capture_snapshot` or `snapshot` to a target lacking
    `snapshot_v1`. Coordinator rewrites each leaf's `"local"` `TargetFrontierV1`
    to the coordinator's resolved `target_id`, merges sorted targets, recomputes
    `snapshot_id`, and stamps coordinator `semantic_hash`.
  - Keep `vela-mcp` strictly at 5 read-only tools (discoverable via
    `vela_describe` topic `snapshot` / `query`).
  - Keep `edge/cloudflare` at zero extra D1/R2/DO cost (`snapshot_v1: false` for
    local summaries) while validating `SnapshotFrontierV1` and `semantic_hash`
    in `vela-wasm` and forwarding `snapshot`/`capture_snapshot` strictly to
    authorized live HTTPS leaves advertising `snapshot_v1: true`.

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

### req-c0p001: Bounded owner-managed durable `LogFs` retention pins (`pins.json`), host-operator `[pins_api]`, and unified `vela snapshot` / `vela pin` CLI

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
    across concurrent `vela pin` CLI calls and `vela serve`).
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
- **Unified Local CLI (`vela snapshot` & `vela pin`)**:
  - Provide `vela snapshot capture` (lock-free frontier capture) and
    `vela snapshot capture --pin --ttl <dur> [--reason <str>]`, which executes
    strictly **pin-first, capture-second, verify-under-pins**: creates LogFs
    stream pins covering **every captured generation in `generation_ranges`**
    (plus optional assertion chain pins / artifact ref bindings), captures the
    `SnapshotFrontierV1` under the active pins, verifies coverage, and rolls
    back (releases) newly created partial pins on any failure.
  - Provide `vela snapshot verify` (lock-free offline reproducibility check
    returning exit code `0` reproducible, `3` `snapshot_expired`, `1` error).
  - Provide `vela pin create`, `vela pin list`, and `vela pin release` (requiring
    explicit `--kind` + `--stream`) operating under `pins.lock` -> stream
    `owner.lock` (reporting busy cleanly if `vela serve` holds the stream lock)
    or against live `[pins_api]` via `--api-url` + `--token-file` (enforcing
    verified HTTPS for non-loopback origins).

- Verified-by: `check:check`
- Verified-by: `test:rust/crates/vela-fs/src/pins.rs::pinned_generations_survive_every_eviction_path`
- Verified-by: `test:rust/crates/vela-fs/src/pins.rs::expired_pins_stop_protecting_and_corrupt_pins_fail_closed`
- Verified-by: `test:rust/crates/vela-fs/src/pins.rs::pin_budget_is_store_wide_and_excludes_other_stores`
- Verified-by: `test:rust/crates/vela-fs/src/pins.rs::pinned_bytes_do_not_starve_newly_sealed_generations_under_stream_cap`
- Verified-by: `test:rust/crates/vela-server/src/pins.rs::live_api_pins_open_and_idle_streams_durably`
- Verified-by: `test:rust/crates/vela-cli/tests/snapshot_pin.rs::failed_pinned_capture_releases_what_it_created`
- Verified-by: `test:rust/crates/vela-cli/tests/snapshot_pin.rs::pin_commands_work_offline_and_through_the_live_api`

### req-c0j001: Honest bounded `semi_join` and `left_join` modes on `OperationV1::Assertions` (`assertion_joins_v1`)

Complete Vela's bounded relational assertion joins on `OperationV1::Assertions`
across `vela-core`, `vela-query`, `vela-exec`, `vela-mcp`, `vela-observability`, and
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
    `vela_describe` `assertions` stub (`<= 1.5 KiB`), preserving strictly 5
    read-only MCP tools and zero extra Cloudflare D1/R2/DO cost (`edge/cloudflare`
    forwards only to authorized live HTTPS leaves advertising
    `assertion_joins_v1: true`).

- Verified-by: `check:check`
- Verified-by: `test:rust/crates/vela-query/src/assertions.rs::semi_join_matches_values_and_isolates_forks`
- Verified-by: `test:rust/crates/vela-query/src/assertions.rs::left_join_attaches_chains_and_degrades_honestly`
- Verified-by: `test:rust/crates/vela-query/src/assertions.rs::coordinator_resolves_revisions_and_forks_across_targets`
- Verified-by: `check:check-edge`
