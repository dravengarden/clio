# Bitemporal multi-lineage assertions, honest assertion joins, bounded PlanV1 over QueryV1, and generalized cohort comparison

## Context

Stage A (`chg-m6ea3g`) resolved baseline fidelity defects, introduced durable
on-disk epoch markers and immutable `OriginId` record identities, added the
canonical `OperationV1::Records` read path with bounded projection (`select`,
`include_body`, `include_definition`), established four-state running-span
lifecycle derivation, and shipped privilege-separated `clio-meta`.

Many observability and verification workflows require three domain-neutral
capabilities that streaming logs and single-metric aggregates cannot express
safely on their own:

1. **Late-arriving, multi-lineage judgments attached to immutable telemetry**:
   Automated verifiers, rule evaluators, and human reviewers often attach
   scores, classifications, labels, or retractions to traces, spans, or records
   hours or weeks after the original execution occurred. Reusing `LogFs`
   effective-time retention (`72 h`) would immediately evict late assertions
   whose `effective_time` lies in the past, and non-fsynced log appends cannot
   provide durable acknowledgement for human-authored judgments.
2. **Multi-metric, stateful remote computation without inventing another DSL**:
   `QueryV1`'s `aggregate` operation currently computes one optional
   `metric_field` per scan, while `clio-compute` + `clio-cel` (`cel-v1`)
   already ship a bounded, zero-alloc, domain-neutral computation engine
   (`PlanV1`: `Project`, `Select`, `Key`, `Reduce`, `Window`, `Track`,
   `Decide`) that is only reachable locally through `clio plan run`.
3. **Generalized cohort-to-cohort comparison**:
   `errors.compare` and `perf.compare` are bound specifically to two release
   tags (`--release A --against B`). Comparing arbitrary filtered cohorts (two
   time windows, configurations, filter predicates, or assertion-filtered
   populations) across multiple exact metrics and assertion distributions
   requires a generic, honest comparison operation.

Stage B0 delivers these three strictly domain-neutral, zero-overhead-when-off
capabilities before Stage B1 introduces content-addressed large `Artifact`
storage—so that `Assertion` storage establishes durable root references before
any artifact garbage collection sweep ever runs:

- **Dedicated Durable `assertions-v1/` Storage (`clio-fs::assertions`)**:
  Reuses `raw-metrics-v1`'s `CURRENT` → SHA-256-authenticated immutable
  manifest → WAL frames → compacted zstd data blocks + sorted postings index
  architecture, with fsync-before-ack durability, `recorded_time_ns` retention
  plus durable manifest pins, exact `(tenant_id, assertion_id)` idempotency,
  and explicit same-revision fork/conflict preservation (never silent LWW).
- **Opt-In Separated `[assertions_api]` & Operator-Configured OTLP Bridge**:
  Provides an isolated, authenticated `POST /v1/assertions` write listener
  (disabled by default, independent of OTLP `:4318`), local `clio assert` CLI
  commands, and an opt-in operator-configured OTLP attribute mapping that keeps
  Clio Core 100% free of domain-specific nouns.
- **Honest `OperationV1::Assertions`, `OperationV1::Plan`, and
  `OperationV1::Compare`**: Extends `QueryV1` / `clio-query` / `clio exec` /
  HTTP `/v1/query` and the existing **5-tool read-only MCP** (`clio_query` +
  `clio_describe` stubs) under explicit capability gates (`assertions_v1`,
  `plan_v1`, `compare_v1`), with zero extra Cloudflare D1/R2/DO operations when
  disabled.

## Options & Trade-offs

### Option A: Store assertions as ordinary OTLP log records in `LogFs`

- *Pros*: Zero new storage code.
- *Cons*: Violates durability and retention requirements: `LogFs` retains by
  effective event time (evicting late assertions about older traces), acks
  without per-batch fsync (risking loss of confirmed human labels), lacks
  compacted postings indexes (causing linear per-segment scan latency), and
  cannot enforce `(tenant_id, assertion_id)` conflict semantics cleanly.

### Option B: Introduce a new ad-hoc SQL or scripting query language for multi-metric and cohort queries

- *Pros*: Flexible syntax.
- *Cons*: Duplicates Clio's existing `cel-v1` + `PlanV1` compute kernel,
  expands attack surface and resource-bound risk, and fragments LLM discovery.

### Option C: Dedicated WAL/manifest/compacted-postings `assertions-v1/` store + `PlanV1` over `QueryV1` + generalized `Compare` (Recommended)

- *Pros*: Selects the storage strategy best suited to each data type (keeping
  `LogFs` pure streaming NDJSON+zstd while giving assertions fsync-before-ack
  WAL durability, `recorded_time_ns` retention, durable pins, and $O(\log N)$
  compacted postings lookups); prepares deterministic GC root metadata before
  Stage B1 `Artifact` CAS; reuses `clio-compute` + `clio-cel` with zero new DSL
  syntax; preserves Clio's 14-crate workspace (no new Cargo crate); preserves
  strictly 5 read-only MCP tools; and incurs zero cost/RAM/I/O when disabled.
- *Cons*: Requires maintaining an additional single-owner store format in
  `clio-fs` (`assertions-v1/`) and enforcing strict read-only validation on
  inline `PlanV1` payloads submitted over `QueryV1`.

## Decision & Invariants

Stage B0 upholds all prior Clio invariants (`I1`–`I7`, `FWD-01`–`FWD-08`, and
Stage A invariants) and establishes the following Stage B0 contracts:

1. **Per-Data-Type Storage Strategy**: Streaming telemetry stays in `LogFs`
   (NDJSON+zstd + Bloom). Bitemporal assertions live in an isolated, opt-in
   `assertions-v1/` store following `raw-metrics-v1`'s `CURRENT` → immutable
   manifest → WAL + compacted blocks/postings model. When assertions are not
   enabled or present, zero files, locks, RAM, or Cloudflare operations are
   allocated.
2. **Strict Domain Neutrality**: Clio Core (`clio-core`, `clio-fs`,
   `clio-query`, `clio-server`, `clio-mcp`) introduces zero domain-specific
   business terminology (no AI, prompt, rubric, or grader schemas). Any OTLP
   attribute-to-assertion bridge is purely operator-configured.
3. **Durability, Idempotency & Conflict Honesty**:
   - Synchronous assertion writes (`POST /v1/assertions` and `clio assert`)
     acknowledge only after durable `fsync` of WAL frame + manifest + `CURRENT`
     rename + parent directory `fsync`.
   - `(tenant_id, assertion_id)` is strictly idempotent (`200 deduplicated:
     true` on identical canonical payload digest; `409 assertion_id_conflict`
     on digest mismatch).
   - Two distinct `assertion_id`s targeting the same `(tenant_id, target, key,
     lineage_id, revision)` are preserved as an explicit fork (`state:
     "conflict"`)—never resolved silently by wall-clock LWW.
4. **Right-Hand Completeness Honesty**: `latest` and `anti_join` assertion
   queries NEVER assert absence or return a pre-retraction value as complete
   when the assertion scan is `partial`, `unverified`, `unavailable`, or
   truncated; they degrade honestly to `coverage: "partial"` / `state:
   "unknown"` / `anti_join_honesty: "unverified"` with concrete reasons.
5. **Read-Only `PlanV1` Execution & Strictly 5-Tool MCP**: `OperationV1::Plan`
   executes strictly read-only plans (rejecting any sink, webhook, write, or
   materialization actions) under `caller ∩ coordinator ∩ target policy ∩
   QueryBudget ∩ clio-compute ceilings`. `clio-mcp` continues to expose
   **exactly five** read-only tools (`clio_describe`, `clio_status`,
   `clio_query`, `clio_evidence`, `clio_job`).
6. **Stage B1 GC Root Readiness**: `assertions-v1/` manifests reserve a
   versioned `required_gc_features` list and optional per-assertion
   `evidence_refs` slot (empty/opaque metadata only in Stage B0; zero blob
   storage) so Stage B1 Artifact CAS garbage collection can safely discover
   assertion roots and fail closed on unknown GC features from day one.
7. **Uniform Typed Exact Integer Wire Safety**: All 64-bit assertion fields
   (`revision`, `effective_time_ns`, `recorded_time_ns`, `as_of_recorded_ns`)
   are **always** serialized as canonical decimal strings on JSON wire
   contracts; dynamic integers exceeding 53-bit IEEE-754 precision use
   `{"@t":"i64","v":"..."}` / `{"@t":"u64","v":"..."}`.

## Migration / Compatibility

- **Additive Opt-In Storage & Listeners**: Existing deployments without
  `assertions-v1/` or `[assertions_api]` experience zero behavioral change,
  zero disk writes, and zero new open sockets.
- **Capability-Gated Wire Operations**: `assertions`, `plan`, and `compare`
  operations are advertised via `ExecHelloV1` / `/v1/capabilities` under
  `assertions_v1`, `plan_v1`, and `compare_v1`. Clients fail closed rather than
  sending unsupported operations to legacy peers or edge Workers that omit the
  capability.
- **Serverless Edge Compatibility**: `edge/cloudflare` advertises
  `assertions_v1: false` when local assertion storage is absent (incurring zero
  extra D1/R2/DO reads or writes), while permitting federated forwarding of
  `assertions`, `plan`, and `compare` to authorized verified `https://` targets
  that advertise the corresponding capabilities.
- **Backward-Compatible Existing Operations**: `errors.compare`,
  `perf.compare`, `logs`, `records`, `aggregate`, and all existing CLI/MCP
  contracts remain unchanged.

## Delta

### MODIFIED req-q1p001 @ sha256:c286bff1aa91: Canonical QueryV1 and ResultV1 contract

Define a versioned, domain-neutral `QueryV1` request and `ResultV1` response
model in `clio-core` (compiling to both native Rust and `wasm32`) and execute
it via `clio-query`. `QueryV1` uses a typed discriminated operation union
covering `status`, `logs`, `records`, `aggregate`, `metrics`, `trace`,
`errors.top`, `errors.show`, `errors.compare`, `slow.top`, `slow.show`,
`perf.compare`, `episodes`, `assertions`, `plan`, and `compare`, with explicit
target selection, UTC half-open time range `[from_ms, to_ms)` (explicitly
adapting inclusive local `QuerySpec` bounds so adjacent windows never
double-count), explicit `budget` (`deadline_ms`, `max_targets`, `max_rows`,
`max_bytes`, `max_groups`), explicit opt-in `encoding` (`objects` default,
`rows` columnar opt-in — never auto-switched), bounded cursor pagination
reusing `ResultV1.next.cursor` for `records`, `trace`, and `assertions`,
optional bounded field projection (`select`, `include_body`,
`include_definition`) on `records`, and deterministic `query_hash` (SHA-256
over canonical RFC 8785 JCS of the normalized request with pagination `cursor`
excluded so all pages share one stable hash).

`ResultV1` emits compact semantic-key-order JSON preserving `false` and `0`,
and carries five orthogonal honesty dimensions: `coverage`
(`complete | unverified | partial | unavailable`), `resolution`
(`l0 | l1 | l2 | mixed`), `as_of_ms` (freshness watermark), `population`, and
`truncated`, plus `scope` (`expected`, `answered`, `missing`, and per-target
`attempts`), `telemetry_untrusted: true`, optional `authority`
(`estimated | metered | authoritative`), exact `i64`/`i128` integer
preservation with optional decimal-string `sum_exact` on aggregate groups
(negotiated via `sum_exact_v1` alongside backward-compatible numeric `sum`),
always-decimal-string encoding for fixed 64-bit fields on `records` and
`assertions` (`*_unix_nano`, `*_time_ns`, `origin.generation`, `origin.ordinal`,
`revision`), and tagged integer encoding (`{"@t":"i64","v":"..."}` /
`{"@t":"u64","v":"..."}`) for dynamic values exceeding 53-bit IEEE-754 safe
integer precision. Reserve a server-bound `tenant_id` / `QuotaPolicy` admission
hook boundary on the executor without implementing billing logic.

- Verified-by: `test:rust/crates/clio-core/src/protocol.rs::query_v1_canonical_hash_and_half_open_bounds`
- Verified-by: `test:rust/crates/clio-core/src/protocol.rs::columnar_rows_preserves_zero_and_false`
- Verified-by: `test:rust/crates/clio-core/src/protocol.rs::algebraic_merge_combines_exp_histograms_and_exact_i64_counts`
- Verified-by: `test:rust/crates/clio-cli/tests/query_exec_mcp.rs::exec_hello_policy_and_offline_roundtrip`
- Verified-by: `test:rust/crates/clio-query/src/pages.rs::records_exact_projection_reopen_and_expiration`
- Verified-by: `test:rust/crates/clio-query/src/pages.rs::trace_parent_pagination_and_exact_leaf_sum`
- Verified-by: `test:rust/crates/clio-core/src/protocol.rs::records_projection_validation`
- Verified-by: `test:rust/crates/clio-core/src/protocol.rs::exact_sum_identity_missing_and_overflow`
- Verified-by: `manual:Automated QueryV1 assertions, plan, and compare schema validation, capability gating, and cursor-excluded query_hash tests to be anchored in clio-core and clio-query during implementation.`

### ADDED req-b0a001: Bitemporal multi-lineage Assertion model and durable `assertions-v1/` storage

Define the domain-neutral `AssertionV1` model in `clio-core` (native +
`wasm32`, JSON Schema 2020-12 in `contracts/assertion-v1.json`) and an opt-in
single-owner durable store under `<data_dir>/assertions-v1/` in `clio-fs`:
- **Canonical Model (`AssertionV1`)**:
  - `assertion_id`: caller-supplied idempotency key (safe ASCII, `1..=128`
    bytes, unique per `(tenant_id, assertion_id)`).
  - `target`: closed typed `TargetRef` union — `record` (exact Stage A
    `OriginId`), `span` (`trace_id`, `span_id`), `trace` (`trace_id`), or
    generic `entity` (`kind <= 64`, `id <= 256`).
  - `key` (`1..=128` bytes), `lineage_id` (`1..=128` bytes), `revision` (`u64`
    `>= 1`, always decimal string on JSON wire), optional `actor` (`<= 128`
    bytes), and server-bound immutable `tenant_id`.
  - `op`: `set { value, rationale? (<= 4 KiB), inline_evidence? (<= 4 items,
    <= 16 KiB total), evidence_refs? (<= 16 opaque metadata refs, reserved for
    future Stage B1 GC roots) }` or `retract { reason? (<= 1 KiB) }`. `value`
    is a closed typed union (`bool`, `int` with exact `i64` / tagged >53-bit
    JSON wire, finite `float`, `string <= 1 KiB`, `json <= 8 KiB`).
  - Bitemporal timestamps (always decimal strings on JSON wire): optional
    `effective_time_ns` (defaulting to `recorded_time_ns`) and authoritative
    owner-assigned `recorded_time_ns`.
  - Apply `req-a0f001` credential-scoped scrubbing to `rationale`,
    `inline_evidence`, and `string`/`json` values before persistence, storing
    non-leaking bounded `redaction` provenance (`"[redacted_key]"` on secret
    key names).
- **Durable WAL + Manifest + Compacted Postings Store (`clio-fs::assertions`)**:
  - Single-owner `owner.lock`; lock-free readers authenticate one immutable
    `manifest-<generation>` via `CURRENT` (generation + SHA-256 digest), never
    discovering committed data by scanning EOF or directory listings.
  - Synchronous writes commit durably (`wal write -> fsync(wal) -> manifest
    write+fsync -> CURRENT atomic rename -> dir fsync`) **before**
    acknowledging the caller; interrupted writes leave prior `CURRENT` intact.
  - Enforce exact `(tenant_id, assertion_id)` idempotency by canonical payload
    SHA-256 (`deduplicated` on match, `assertion_id_conflict` on mismatch).
  - Preserve multiple distinct `assertion_id`s for the same `(tenant_id,
    target, key, lineage_id, revision)` as an explicit fork (never silent
    wall-clock LWW) until superseded by a strictly higher `revision`.
  - Compact sealed WAL frames into zstd-compressed data blocks plus sorted
    postings indexes keyed by `(tenant_id, target_canonical, key, lineage_id)`,
    `(tenant_id, key, recorded_time_ns)`, and `(tenant_id, assertion_id)`
    atomically published via the next manifest generation so lookups avoid
    linear per-segment scanning.
  - Retain assertions by **`recorded_time_ns`** (default `max_age = 365d`,
    configurable `0` for age-unlimited up to byte cap; `max_bytes` configurable
    with `tiny` 32 MiB / `standard` 512 MiB / `generous` 4 GiB defaults) plus
    durable manifest `pins` protecting pinned targets/assertions from eviction.
    Never apply `LogFs` `72 h` effective-time retention to `assertions-v1/`.
  - Persist `required_gc_features` (empty in Stage B0) in every manifest and
    fail closed on unknown required features so future Stage B1 GC sweeps can
    never silently drop assertion-referenced roots.

- Verified-by: `manual:Automated assertions-v1 WAL fsync-before-ack, crash recovery, idempotency/conflict, same-revision fork preservation, compacted postings index, recorded_time retention + durable pins, and scrubbing tests to be anchored in clio-core and clio-fs during implementation.`

### ADDED req-b0a002: Separated authenticated Assertion API, CLI commands, and opt-in OTLP mapping

Provide durable synchronous assertion ingestion and an opt-in operator-defined
OTLP bridge without coupling to OTLP `:4318` or introducing domain nouns:
- **Separated Authenticated HTTP Listener (`[assertions_api]`, disabled by
  default)**:
  - Bind strictly to an isolated TCP or Unix listener separate from OTLP
    ingress (`:4318`) with independent connection, concurrency, body-byte
    (`<= 1 MiB`), and deadline semaphores.
  - Require explicit bearer-token authentication for non-loopback binds (fail
    closed on missing secrets/misconfiguration), binding server-side
    `tenant_id` and `role: "assertion_writer"` from token configuration and
    overriding any client-supplied tenant.
  - Expose `POST /v1/assertions` accepting a single assertion or bounded batch
    (`<= 256` items), executing durable fsync-before-ack and returning per-item
    `{ assertion_id, recorded_time_ns, status: "created" | "deduplicated" |
    "conflict", fork_detected }` without hiding partial rejections.
- **Local CLI (`clio assert`)**:
  - Provide `clio assert put`, `clio assert retract`, `clio assert compact`,
    and `clio assert pin|unpin` operating cleanly under `assertions-v1/owner.lock`
    (reporting busy cleanly if another writer holds the lock).
- **Opt-In Operator-Configured OTLP-to-Assertion Mapping**:
  - Disabled by default (`signals.assertions.otlp_mappings = []`).
  - Operators may declare bounded static attribute mappings matching exact
    `event_name` (and optional `service.name`) and extracting `target`, `key`,
    `lineage_id`, `revision`, `op`, `value`, `rationale`, and `assertion_id`
    from configured OTLP log attributes into an isolated bounded async queue
    (never blocking OTLP `:4318` ingestion; callers needing durable
    fsync-before-ack use `POST /v1/assertions`).

- Verified-by: `manual:Automated [assertions_api] listener isolation, auth/tenant binding, batch idempotency/conflict, CLI clio assert lock handling, and opt-in operator OTLP mapping tests to be anchored in clio-server and clio-cli during implementation.`

### ADDED req-b0q001: Honest `OperationV1::Assertions` queries (`lookup`, `latest`, `anti_join`)

Expose bitemporal assertion reads and bounded joins via `OperationV1::Assertions`
(capability `assertions_v1`, OpenAPI `/v1/query`, `clio exec`, CLI, and
existing 5-tool read-only `clio-mcp` via `clio_query` + `clio_describe` stub):
- Enforce immutable server-bound `AuthContext.tenant_id` scoping on every
  assertion read (never leaking cross-tenant assertions).
- Support three bounded modes:
  1. `lookup`: return bitemporal assertion records matching optional `target`
     (or bounded `targets <= 256`), `key`, `lineage_id`, `as_of_recorded_ns`
     (strictly `recorded_time_ns <= as_of_recorded_ns`), and
     `include_retracted`, ordered deterministically by
     `(recorded_time_ns, assertion_id)` with `ResultV1.next.cursor` pagination
     bound to cursor-excluded `query_hash` (returning `cursor_expired` when a
     cursor position is no longer resolvable).
  2. `latest`: resolve the effective state per `(target, key, lineage_id)` at
     `as_of_recorded_ns` (default query evaluation time), honoring `Retract`
     (omitting retracted lineages unless `include_retracted: true`) and
     surfacing same-revision forks explicitly as `state: "conflict"` with all
     conflicting variants. Whenever the underlying assertion scan is not
     `complete` (partial, unreadable, or truncated before exhausting matching
     revisions), emit `coverage: "partial"` and mark affected entries `state:
     "unknown"`—never returning a stale pre-retraction value as authoritative.
  3. `anti_join`: accept a bounded left-hand `records` or `traces` cohort
     selector (capped by `budget.max_rows`) and right-hand assertion selector
     `(key, optional lineage_id, optional as_of_recorded_ns)` and return
     left-hand targets having no active (non-retracted) matching assertion.
     Whenever the right-hand assertion scan is not `complete` (partial,
     unverified, unavailable, or truncated), report `coverage: "partial"` and
     `anti_join_honesty: "unverified"` with explicit reasons—never claiming
     absence from an incomplete right-hand scan.
- Keep `edge/cloudflare` at zero extra D1/R2/DO cost when assertions are
  disabled (`assertions_v1: false`), while supporting federated HTTPS
  drill-down to authorized targets advertising `assertions_v1: true`.

- Verified-by: `manual:Automated assertions lookup/latest/anti_join, bitemporal as_of_recorded_ns, fork conflict surfacing, partial/truncated right-hand honesty, and 5-tool MCP tests to be anchored in clio-query, clio-mcp, and clio-cli during implementation.`

### ADDED req-b0q002: Bounded read-only `OperationV1::Plan` and generalized Cohort `OperationV1::Compare`

Extend `QueryV1`, `clio-query`, `clio exec`, HTTP `/v1/query`, CLI, and the
existing 5-tool read-only `clio-mcp` (`clio_query` + `clio_describe` stubs,
strictly 5 tools) with two domain-neutral analytical operations reusing Clio's
existing compute engine with zero new query DSL syntax:
- **Bounded Read-Only `OperationV1::Plan` (capability `plan_v1`)**:
  - Accept an inline `PlanV1` payload (`<= 64 KiB` serialized JSON) compiled
    and executed via `clio-cel` (`cel-v1`) and `clio-compute` over the
    requested half-open `[from_ms, to_ms)` window and authorized targets.
  - Enforce strictly read-only execution: reject any plan declaring webhooks,
    remote sinks, durable decision writes, or external side effects before
    execution (`invalid_argument`).
  - Enforce effective limits as `caller QueryBudget ∩ ExecPolicy/AuthContext ∩
    clio-compute MAX_STATE/row/CPU ceilings`, preserving exact `sum_exact`
    decimal strings for integer `Sum` reducers alongside `count`, `count_if`,
    `min`, `max`, `first`, `last`, `histogram`, and `Track` outputs.
  - Across multi-target fan-out, merge strictly algebraic group reductions via
    shared `clio-core` merge rules; for non-algebraic `Track` or post-filter
    plans, return explicit per-target results (`merge_mode: "per_target"`)
    rather than invalid cross-node merging.
- **Generalized Cohort `OperationV1::Compare` (capability `compare_v1`)**:
  - Compare any two explicitly declared cohorts (`baseline` vs `candidate`),
    each specifying `{ time_range, targets?, service?, filter?,
    assertion_filter? }` across up to 8 named `metric_fields` (exact `count`,
    `failures`, `error_rate`, `sum_exact`, `min`, `max`, compatible histogram
    quantiles) and/or up to 8 named `assertion_keys` (per-lineage active count,
    exact `bool` pass count / total / ratio computed from summed counts never
    averaged per node, exact numeric `sum_exact` / quantiles, conflict count,
    retracted count).
  - Emit explicit `comparable: bool` and concrete `incomparable_reasons[]`,
    setting `comparable: false` whenever either cohort has `coverage !=
    complete`, `truncated == true`, `samples < min_samples` (configurable
    `>= 1`, default `1`), unresolved assertion forks on compared keys, or
    incompatible populations/histograms.

- Verified-by: `manual:Automated read-only PlanV1-over-QueryV1 compilation/side-effect rejection/multi-reducer execution, generalized Cohort Compare exact metric & assertion deltas, incomparable_reasons honesty, and 5-tool MCP tests to be anchored in clio-core, clio-query, clio-mcp, and clio-cli during implementation.`

## Verification

- Verified-by: `check:check`
- Verified-by: `check:release-tooling-check`
- Verified-by: `manual:Run vasco spec check-anchors --all and verify zero private strings, zero extra MCP tools, zero extra CF ops when assertions are off, and zero domain-specific nouns in Clio Core`
