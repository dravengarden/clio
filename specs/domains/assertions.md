---
type: living
status: current
description: Specify late assertions, chain retention, bounded joins and cohort comparisons.
---

# Assertions and bounded analysis

[Artifact GC](artifacts.md) treats every retained Set as a root, including retracted and forked rows. Use the same tenant and security domain for local references.

The owner publishes a single snapshot under the data directory. Telemetry and
assertions have independent retention policies. The [wire schema](../../contracts/assertion-v1.json)
describes the envelope, including fields the owner supplies at admission.

### req-b0a001: Bitemporal multi-lineage Assertion model and durable `assertions-v1/` storage

Define the domain-neutral `AssertionV1` model in `vela-core` (native +
`wasm32`, JSON Schema 2020-12 in `contracts/assertion-v1.json`) and an opt-in
single-owner durable store under one shared `<data_dir>/assertions-v1/` root
in `vela-fs` (partitioned internally by `tenant_id`, with an independent
`assertions.max_bytes` budget separate from `LogFs` `storage.global_max_bytes`):
- **Canonical Model (`AssertionV1`) & Stable Store `node_id`**:
  - `assertion_id`: caller-supplied idempotency key (safe ASCII, `1..=128`
    bytes, unique per `(tenant_id, assertion_id)` within active retention).
  - `target`: closed typed `TargetRef` union — `record` (exact Stage A
    `OriginId` using a canonical persisted store-level `<data_dir>/node-id`
    rather than volatile target aliases), `span` (`trace_id`, `span_id`),
    `trace` (`trace_id`), or generic `entity` (`kind <= 64`, `id <= 256`).
  - `key` (`1..=128` bytes), `lineage_id` (`1..=128` bytes), `revision` (`u64`
    `>= 1`, always decimal string on JSON wire), optional `actor` (`<= 128`
    bytes), `source` (`"api" | "cli" | "otlp_mapping"`), and server-bound
    immutable `tenant_id` (default `"default"` for local CLI / `None`).
  - `op`: `set { value, rationale? (<= 4 KiB), inline_evidence? (<= 4 items,
    <= 16 KiB total), evidence_refs? (<= 16 opaque metadata refs, reserved for
    future Stage B1 GC roots) }` or `retract { reason? (<= 1 KiB) }`. `value`
    is a closed typed union (`bool`, `int` with exact `i64` / tagged >53-bit
    JSON wire, finite `float`, `string <= 1 KiB`, `json <= 8 KiB`).
  - Bitemporal timestamps (always decimal strings on JSON wire): optional
    `effective_time_ns` (kept absent if caller omitted it when hashing,
    defaulting to `recorded_time_ns` on read/display) and authoritative
    owner-assigned monotonic `recorded_time_ns = max(now_ns,
    manifest.last_recorded_ns + 1)` persisted in every manifest.
  - Apply `req-a0f001` credential-scoped scrubbing to `rationale`,
    `inline_evidence`, and `string`/`json` values before persistence, storing
    non-leaking bounded `redaction` provenance (`"[redacted_key]"` on secret
    key names).
- **Durable WAL + Manifest + Compacted Postings + Separate Pins (`vela-fs::assertions`)**:
  - Single-owner `owner.lock`; lock-free readers authenticate one immutable
    `manifest-<generation>` via `CURRENT` (generation + SHA-256 digest), never
    discovering committed data by scanning EOF or directory listings.
  - Synchronous writes commit durably (`wal/pins write -> fsync -> manifest
    write+fsync -> CURRENT atomic rename -> dir fsync`) **before**
    acknowledging the caller; interrupted writes leave prior `CURRENT` intact.
  - Enforce retry-safe `(tenant_id, assertion_id)` idempotency within active
    retention via a post-scrub canonical SHA-256 over server-bound `tenant_id`
    and caller-supplied fields only (keeping omitted `effective_time_ns`
    omitted, excluding `recorded_time_ns`, recording `redaction_policy_version`,
    and never storing an unkeyed plaintext digest): return `deduplicated` on
    matching digest under the same policy version, `assertion_id_conflict` on
    mismatch, and `assertion_id_policy_mismatch` if `policy_version` changed
    with a differing post-scrub digest.
  - Preserve multiple distinct `assertion_id`s for the same `(tenant_id,
    target, key, lineage_id, revision)` as an explicit fork (never silent
    wall-clock LWW) until superseded by a strictly higher `revision`.
  - Compact sealed WAL frames into zstd-compressed data blocks plus sorted
    postings indexes keyed by `(tenant_id, target_canonical, key, lineage_id)`,
    `(tenant_id, key, recorded_time_ns)`, and `(tenant_id, assertion_id)`
    atomically published via the next manifest generation so lookups avoid
    linear per-segment scanning.
  - Perform retention and pinning atomically per `(tenant_id, target, key,
    lineage_id)` chain by **`recorded_time_ns`** (default `max_age = 365d`,
    configurable `0` for age-unlimited up to byte cap; `assertions.max_bytes`
    configurable with `tiny` 32 MiB / `standard` 512 MiB / `generous` 4 GiB
    defaults): never prune a higher-revision `Set` or `Retract` while any lower
    revision of the same chain remains stored, persist a `pruned_through_ns`
    watermark plus durable `loss` ledger entries in every manifest so affected
    queries report `coverage: "partial"` with `retention_gap` / loss reasons,
    and store pins in a separate SHA-256-authenticated `pins-<generation>.json`
    file referenced by the manifest (capped at `<= 4,096` pins and `<= 1 MiB`).
  - Persist `required_gc_features` (empty in Stage B0) in every manifest and
    fail closed on unknown required features so future Stage B1 GC sweeps can
    never silently drop assertion-referenced roots.

- Verified-by: `test:rust/crates/vela-core/src/assertion.rs::assertion_wire_is_exact_closed_and_scrubbed`
- Verified-by: `test:rust/crates/vela-fs/src/assertions.rs::assertion_snapshot_chain_retention_and_integrity`
- Verified-by: `test:rust/crates/vela-fs/src/assertions.rs::assertion_commit_point_policy_and_pin_integrity`
- Verified-by: `check:check`

### req-b0a002: Separated authenticated Assertion API (writes & pins), CLI commands, and bounded OTLP mapping

Provide durable synchronous assertion ingestion, live owner-executed pinning,
and an opt-in operator-defined OTLP bridge without coupling to OTLP `:4318` or
introducing domain nouns:
- **Separated Authenticated HTTP Listener (`[assertions_api]`, disabled by
  default)**:
  - Bind strictly to an isolated TCP or Unix listener separate from OTLP
    ingress (`:4318`) with independent connection, concurrency, body-byte
    (`<= 1 MiB`), and deadline semaphores, operating directly on the shared
    `<data_dir>/assertions-v1/` store owned by `vela serve`.
  - Require explicit bearer-token authentication for non-loopback binds (fail
    closed on missing secrets/misconfiguration), binding server-side
    `tenant_id` and `role` (`"assertion_writer"` or `"assertion_admin"`) from
    token configuration and overriding any client-supplied tenant.
  - Expose `POST /v1/assertions` accepting a single assertion or bounded batch
    (`<= 256` items), stamping `source: "api"`, executing durable
    fsync-before-ack, and returning per-item `{ assertion_id, recorded_time_ns,
    status: "created" | "deduplicated" | "conflict" | "policy_mismatch",
    fork_detected }` without hiding partial rejections.
  - Expose authenticated live owner-executed pin endpoints
    `POST /v1/assertions/pins` and `DELETE /v1/assertions/pins/{pin_id}`
    (enforcing the `4,096` pin / `1 MiB` caps and durable fsync-before-ack) so
    operators can pin and unpin chains without stopping `vela serve`.
- **Offline Local CLI (`vela assert`)**:
  - Provide `vela assert put`, `vela assert retract`, `vela assert compact`,
    and `vela assert pin|unpin` operating cleanly under
    `<data_dir>/assertions-v1/owner.lock` (stamping `source: "cli"` and
    reporting busy cleanly if `vela serve` holds the lock).
- **Opt-In Operator-Configured OTLP-to-Assertion Mapping**:
  - Disabled by default (`signals.assertions.otlp_mappings = []`).
  - Each declared mapping rule MUST bind an explicit fixed `tenant_id` and an
    explicit non-empty `allowed_lineages` allowlist (rejecting unlisted
    lineages so `:4318` producers can never impersonate privileged lineages),
    match exact `event_name` (and optional `service.name`), extract `target`,
    `key`, `lineage_id`, `revision`, `op`, `value`, `rationale`, and
    `assertion_id` (requiring an explicit `assertion_id` attribute or
    deterministic derivation from stable source identity so OTLP retries never
    create forks), and stamp immutable `source: "otlp_mapping"`.
  - Dispatch mapped assertions through an isolated bounded async queue (never
    blocking OTLP `:4318`); persist any queue drop durably into the
    `assertions-v1/` manifest loss ledger so queries degrade `coverage` to
    `"partial"` (`otlp_mapping_queue_loss`). Callers requiring durable
    fsync-before-ack use `POST /v1/assertions`.

- Verified-by: `test:rust/crates/vela-server/src/services.rs::assertion_listener_auth_pins_and_mapping`
- Verified-by: `test:rust/crates/vela-cli/tests/query_exec_mcp.rs::assertion_cli_busy_and_exec_tenant`
- Verified-by: `check:check`

### req-b0q001: Honest `OperationV1::Assertions` queries (`lookup`, `latest`, `anti_join`)

Expose bitemporal assertion reads and bounded joins via `OperationV1::Assertions`
(capability `assertions_v1`, OpenAPI `/v1/query`, `vela exec`, CLI, and
existing 5-tool read-only `vela-mcp` via `vela_query` + `vela_describe` stub),
always reading the shared `<data_dir>/assertions-v1/` root and bypassing Hub
import paths:
- Enforce immutable server-bound tenant scoping on every assertion read:
  `AuthContext.tenant_id` from HTTP bearer tokens or `ExecPolicy.tenant_id`
  on `vela exec`; local CLI / `None` maps strictly to `"default"` (never
  unfiltered cross-tenant reads). If `<data_dir>/assertions-v1/` does not
  exist, return `coverage: "unavailable"` (`assertions_store_not_initialized`)
  rather than a `complete` empty set.
- Define explicit `QueryV1.range` and bitemporal semantics across all three
  bounded modes:
  1. `lookup`: return bitemporal assertion records matching optional `target`
     (or bounded `targets <= 256`), `key`, `lineage_id`, optional explicit
     `recorded_range` (`[from_ns, to_ns)`), optional explicit `effective_range`
     (`[from_ns, to_ns)`), `as_of_recorded_ns` (strictly `recorded_time_ns <=
     as_of_recorded_ns`; future `effective_time_ns` remains visible unless
     excluded by `effective_range`), and `include_retracted`. Apply
     `QueryV1.range` to `recorded_time_ns` only when both `recorded_range` and
     `effective_range` are omitted. Order deterministically by
     `(recorded_time_ns, assertion_id)` using `ResultV1.next.cursor` bound to
     cursor-excluded `query_hash` AND pinning page 1's resolved
     `as_of_recorded_ns` inside the cursor for repeatable multi-page reads
     (returning `cursor_expired` when a position is no longer resolvable).
  2. `latest`: resolve the complete chain up to `as_of_recorded_ns` (ignoring
     `QueryV1.range` so late assertions/retractions are never clipped) per
     `(target, key, lineage_id)`, honoring `Retract` (omitting retracted
     lineages unless `include_retracted: true`) and surfacing same-revision
     forks explicitly as `state: "conflict"` with all conflicting variants.
     Across multi-target queries, the coordinator collects matching variants
     from all expected assertion targets before resolving revisions and forks.
     Whenever any expected target is missing, unreadable, truncated, or carries
     manifest `pruned_through_ns` / queue-loss gaps affecting the query, emit
     `coverage: "partial"` and mark affected entries `state: "unknown"`—never
     returning a stale pre-retraction value as authoritative.
  3. `anti_join`: constrain ONLY the left-hand `records` or `traces` cohort by
     `QueryV1.range` (capped by `budget.max_rows`), while resolving right-hand
     assertions across the complete chain up to `as_of_recorded_ns` across all
     expected assertion targets on the coordinator before computing absence.
     Count legacy `records` lacking `OriginId` explicitly in
     `unaddressable_count` rather than reporting them as missing assertions.
     Whenever the right-hand assertion scan across any expected target is not
     `complete` (unavailable, partial, unverified, truncated, or impacted by
     pruned/loss gaps), report `coverage: "partial"` and `anti_join_honesty:
     "unverified"` with explicit reasons—never claiming absence from an
     incomplete right-hand scan.
- Keep `edge/cloudflare` at zero extra D1/R2/DO cost when assertions are
  disabled (`assertions_v1: false`), while supporting federated HTTPS
  drill-down to authorized targets advertising `assertions_v1: true`.

- Verified-by: `test:rust/crates/vela-query/src/pages.rs::assertion_lookup_latest_join_and_federation`
- Verified-by: `test:rust/crates/vela-query/src/pages.rs::assertion_legacy_gap_and_comparison_honesty`
- Verified-by: `test:rust/crates/vela-cli/tests/query_exec_mcp.rs::assertion_cli_busy_and_exec_tenant`
- Verified-by: `test:rust/crates/vela-mcp/src/lib.rs::mcp_exposes_five_readonly_tools_and_enforces_discovery_size_caps`
- Verified-by: `check:check`

### req-b0q002: Bounded read-only `OperationV1::Plan` and generalized Cohort `OperationV1::Compare`

Extend `QueryV1`, `vela-query`, `vela exec`, HTTP `/v1/query`, CLI, and the
existing 5-tool read-only `vela-mcp` (`vela_query` + `vela_describe` stubs,
strictly 5 tools) with two domain-neutral analytical operations reusing Vela's
existing compute engine with zero new query DSL syntax (bypassing Hub import
paths):
- **Bounded Read-Only `OperationV1::Plan` (capability `plan_v1`)**:
  - Represent the inline plan in `vela-core` as a bounded JSON `Value`
    (`<= 48 KiB` serialized so complete requests always fit inside the
    65,536-byte transport ceiling across `vela exec`, HTTP, and stdio MCP),
    decoded into `vela_compute::PlanV1` and compiled/executed via `vela-cel`
    (`cel-v1`) and `vela-compute` inside `vela-query`.
  - Extend `vela-compute` integer `Sum` reduction (`reduce.rs`) to checked
    `i128` accumulation so `OperationV1::Plan` emits exact decimal-string
    `sum_exact` alongside `count`, `count_if`, `min`, `max`, `first`, `last`,
    `histogram`, and `Track` outputs without spurious `i64` overflow.
  - Enforce strictly read-only execution: reject any plan declaring webhooks,
    remote sinks, durable decision writes, or external side effects before
    execution (`invalid_argument`). Reject `evaluation_ms` exceeding the
    authorized policy window; if any plan window extends outside
    `[query.range.from_ms, query.range.to_ms)`, mark affected window outputs
    `coverage: "partial"` with reason `window_exceeds_query_range`.
  - Enforce effective limits as `caller QueryBudget ∩ ExecPolicy/AuthContext ∩
    vela-compute MAX_STATE/row/CPU ceilings`. Across multi-target fan-out in
    Stage B0, always return explicit per-target results (`merge_mode:
    "per_target"`) rather than invalid cross-node merging.
- **Generalized Cohort `OperationV1::Compare` (capability `compare_v1`)**:
  - Compare any two explicitly declared cohorts (`baseline` vs `candidate`),
    each specifying `{ time_range, targets?, service?, filter?,
    assertion_filter? }` across up to 8 named `metric_fields` (exact `count`,
    `failures`, `error_rate`, `sum_exact`, `min`, `max`, compatible histogram
    quantiles) and/or up to 8 named `assertion_keys` (per-lineage active count,
    exact `bool` pass count / total / ratio computed from summed counts never
    averaged per node, exact numeric `sum_exact` / quantiles, conflict count,
    retracted count).
  - Enforce strict nested-scope admission on **both** cohorts independently:
    both cohort `time_range`s MUST fall within top-level `QueryV1.range` and
    satisfy `ExecPolicy.max_window_ms`; both cohort `targets` (when specified)
    MUST be subsets of authorized top-level `QueryV1.targets`; and
    `budget.max_targets` caps the combined union of targets across both cohorts
    within one shared `QueryBudget`.
  - Emit explicit `comparable: bool` and concrete `incomparable_reasons[]`,
    setting `comparable: false` whenever either cohort has `coverage !=
    complete`, `truncated == true`, `samples < min_samples` (configurable
    `>= 1`, default `1`), unresolved assertion forks on compared keys, or
    incompatible populations/histograms.

- Verified-by: `test:rust/crates/vela-core/src/protocol.rs::assertion_cursor_hash_plan_size_and_cohort_scope`
- Verified-by: `test:rust/crates/vela-query/src/pages.rs::assertion_legacy_gap_and_comparison_honesty`
- Verified-by: `test:rust/crates/vela-mcp/src/lib.rs::mcp_exposes_five_readonly_tools_and_enforces_discovery_size_caps`
- Verified-by: `test:rust/crates/vela-compute/src/reduce.rs::assertion_plan_sum_preserves_wide_integer`
- Verified-by: `test:rust/crates/vela-query/src/pages.rs::assertion_plan_and_compare_end_to_end`
- Verified-by: `check:check`
