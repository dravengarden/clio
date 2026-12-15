# Telemetry fidelity fixes, immutable record identity, canonical records read path, running-span conventions, and privilege-separated clio-meta

## Context

Phases 1–3 (`chg-ba8bx5`, `chg-71gp32`, `chg-x57x3a`) shipped Clio's canonical
`QueryV1`/`ResultV1` protocol, zero-daemon `clio exec`, durable `clio-spool`
forwarding, separated authenticated HTTP query/MCP/Hub/Relay roles, and the
zero-dependency `clio-wasm` + Cloudflare edge Worker.

Before introducing future opt-in data planes (such as bitemporal assertions or
domain-isolated content-addressed artifacts), a full codebase audit uncovered
five concrete fidelity defects in the shipped baseline plus four foundational
primitives required for high-fidelity long-running execution tracing, exact
metering, and self-observability:

1. **Pre-persistence scrubbing over-redacts benign telemetry and hides edits**:
   `clio-core::diagnostics::SENSITIVE` matches bare `token` and `vars`,
   silently removing benign keys such as `llm.token_count.*` or
   `gen_ai.token.type`, truncating ordinary code strings containing `vars =`,
   and re-serializing JSON strings in a new key order without recording
   redaction metadata or updating completeness accounting.
2. **Spool receive-millisecond watermarks can drop, duplicate, or wedge**:
   `clio-spool` tracks one global receive-millisecond watermark across streams,
   can miss same-millisecond late appends or clock step-backs, can emit
   duplicate tail batches on crash between enqueue and state save, stalls
   permanently when a single raw item exceeds `max_batch_bytes`, and splits
   same-millisecond items across batches that Native Hub subsequently rejects
   with `overlapping_partition`.
3. **QueryV1 trace correlation reads the wrong parent field and drops
   truncation**: `clio-query` reads `meta["parent_span_id"]` while `clio-otlp`
   writes `meta["parent_id"]` (making every child span appear as a root), and
   discards per-stream `rep.truncated` while hardcoding `truncated: false` and
   reporting `complete_local` on truncated traces.
4. **Aggregate sums drop precision and are omitted on the leaf wire**:
   `clio-fs::GroupAcc` accumulates metric sums as `f64`, `clio-query` reconstructs
   `avg * samples` and omits `sum` from serialized group JSON (leaving edge
   `Number(g.sum ?? 0)` at `0`), and `JSON.parse` rounds integers above 2^53
   (affecting exact counters and nanosecond timestamps across JS/WASM).
5. **Strict reader classification treats unknown future `clio_def` kinds as
   corrupt**: `clio-core::record::classify` returns `None` for any `clio_def`
   kind other than `"res"`, causing `clio-fs` to flag forward-compatible files
   as damaged.

Stage A resolves all five defects (`A0`) and establishes four strictly
domain-neutral, zero-overhead-when-unused foundations (`A1`):
- **Immutable Origin Record Identity**: owner-assigned
  `(node_id, stream_id, epoch, generation, ordinal)` on append, preserved
  verbatim across shipping and read paths.
- **Lossless Canonical `records` Read Path**: a bounded, cursor-paginated
  `QueryV1` operation (accessible via CLI, `clio exec`, HTTP `/v1/query`, and
  the existing 5-tool read-only MCP `clio_query`) returning canonical stored
  records with resolved `Definition`, `OriginId`, structured `body`,
  `redaction` provenance, optional token-saving field projection (`select`,
  `include_body`, `include_definition`), and decimal-string nanosecond
  timestamps without lossy legacy `Row` flattening.
- **Domain-Neutral Running-Span Conventions**: `span.started` and
  `span.heartbeat` event correlation yielding derived `open | ended | abandoned`
  span lifecycle state so long-running or crashed executions are visible before
  span completion and distinguished from missing data.
- **Privilege-Separated, Zero-Dependency `clio-meta`**: a dedicated workspace
  crate exposing strictly typed bounded counters, histograms, closed-enum meta
  events (with `Unknown(code)` forward compatibility), and a `MetaSink` trait
  so each binary writes only to its own private state directory with strict
  directory-wide byte caps and zero interference with OTLP ingest, `clio-fs`,
  `clio-spool`, or Cloudflare edge D1/R2/DO budgets.

## Options & Trade-offs

### Option A: Add assertions, artifact CAS, and Stage A fixes in one monolithic change

- *Pros*: Ships all future evaluation primitives in a single release.
- *Cons*: Builds new storage planes directly on top of five known fidelity
  defects (over-redacting scrubber, broken trace parent correlation, global
  millisecond spool cursor, missing exact aggregate sum, non-tolerant reader);
  inflates review and rollback blast radius.

### Option B: Fix only the five bugs without establishing origin identity, canonical records, running-span state, or self-observability

- *Pros*: Smallest initial diff.
- *Cons*: Leaves records unaddressable for future assertions and receipts,
  forces consumers to parse lossy legacy `Row` projections, keeps long-running
  executions invisible until completion, and leaves Clio without structured
  self-observability to measure cost and performance regressions.

### Option C: Stage A0 fidelity fixes + Stage A1 domain-neutral identity, canonical records, running-span conventions, and privilege-separated `clio-meta` (Recommended)

- *Pros*: Fixes all five audited baseline defects first; publishes a
  forward-compatible tolerant reader before any new line format is emitted;
  keeps Clio's core strictly domain-neutral, ultra-low-cost (opt-in zero
  overhead when unused), and high-performance (plain-file segmented storage
  for streaming telemetry, pluggable per-data-type storage strategies ready
  for later stages); keeps MCP strictly at five read-only tools; and preserves
  strict UID privilege separation across `clio serve`, `clio pull`, and
  `clio ship`.
- *Cons*: Defers `Assertion` WAL storage (Stage B0), domain-isolated `Artifact`
  CAS (Stage B1), `SnapshotFrontier` / opt-in L0 off-host relay (Stage C), and
  domain-specific profile templates (Stage D) to subsequent changes.

## Decision & Invariants

Stage A upholds all existing Clio invariants (`I1`–`I7`, `FWD-01`–`FWD-08`) and
adds the following Stage A contracts:

1. **Storage Strategy Flexibility**: Logical contracts (`OriginId`, canonical
   `Record`, `QueryV1`/`ResultV1`, `MetaSink`) remain decoupled from physical
   storage engines so streaming telemetry keeps segmented `NDJSON + zstd`
   LogFs while future planes (`Assertion`, `Artifact`) select storage engines
   suited to their access, durability, and retention patterns.
2. **Default Privacy Boundary Unchanged (`I1`)**: Default shipping continues to
   export only allowlisted `L1` summaries, `L2` episodes, and `L3` critical
   alerts. Raw `L0` records do **not** leave the host by default; any future
   off-host `L0` import requires a separate ADR with explicit per-stream
   opt-in, authenticated domain-bound receivers, and independent quotas.
3. **Honest Fidelity Definition**: "Lossless" means lossless relative to the
   persisted stored record. Pre-persistence scrubbing remains active for real
   credentials, emits explicit `redaction { policy_version, removed_keys,
   rewritten_values }` metadata whenever any field or value is modified, and
   surfaces redaction honestly in completeness/diagnostic metadata.
4. **Strict 5-Tool Read-Only MCP**: `clio-mcp` continues to expose **exactly
   five** strictly read-only tools (`clio_describe`, `clio_status`,
   `clio_query`, `clio_evidence`, `clio_job`). Canonical `records` reads,
   trace pagination, running-span states, and `sum_exact` flow through
   `clio_query`, `clio_evidence`, and `clio_describe` stubs without adding new
   MCP tools.
5. **Privilege Separation & Bounded Self-Observability**: `clio-meta` has zero
   runtime dependency on `clio-fs`, `clio-server`, or `clio-spool`. Each
   process writes meta state only inside its own private state directory under
   a hard directory-wide byte cap; `clio pull` never writes into the collector
   store or any shared state directory; short-lived CLI invocations perform
   zero meta disk I/O by default; and Cloudflare edge emits zero additional
   D1/R2/DO operations.
6. **JavaScript/WASM Exact Integer Wire Safety**: Any integer exceeding 53-bit
   IEEE-754 precision (`i64`/`u64`/`i128` exact sums, nanosecond timestamps,
   or 64-bit ordinals on JS/WASM-facing JSON wire contracts) is serialized as a
   canonical decimal string alongside backward-compatible legacy numeric fields
   where needed.

## Migration / Compatibility

- **Forward-Compatible Reader First**: Readers recognize unknown `clio_def`
  kinds as `Line::UnknownKind` (skipped cleanly with optional diagnostic note,
  never classified as corrupt/unreadable) before any new definition kind is
  written.
- **Backward-Compatible Storage & Wire**:
  - Existing LogFs v1/v2 files without stored `origin` metadata remain fully
    readable; `origin` is derived or omitted cleanly when absent, and legacy
    `Row` queries remain unchanged.
  - `BatchEnvelopeV1` extends with optional `source_range` cursor metadata;
    receivers without `source_range` fall back to fragment `batch_id` and
    half-open time bounds without breaking existing v1 shippers or relays.
  - `AlgebraicPartial` / aggregate responses retain numeric `sum` for existing
    clients while adding optional `sum_exact` decimal-string representation
    advertised via `ExecHelloV1` / `/v1/capabilities`.
  - Existing `clio-spool` state files carrying only a legacy millisecond
    watermark migrate cleanly to per-stream cursors on first run without
    dropping already-queued `.ready` or `.inflight` files.

## Delta

### MODIFIED req-b20032 @ sha256:ba06d13c3dff: Release inventory

The release matrix (`packaging/release-matrix.json`) enumerates three targets:
x86_64 and aarch64 Linux musl and aarch64 Apple Darwin. Publish three GitHub archives,
fourteen Cargo crates in dependency order, three npm native platform packages and one npm
launcher (last), and three platform-specific Python wheels. Each artifact has a SHA-256
sidecar. Full publication requires exactly the matrix inventory and verified hashes;
Linux-only builds are not publishable. See the matrix contract test
(`tests/release/matrix.sh`).

- Verified-by: `check:release-tooling-check`

### MODIFIED req-b20033 @ sha256:3182a450af26: Lockstep versions

The authoritative version is the Rust workspace package version; every workspace crate
inherits it and internal workspace dependencies use exact version pins. The thirteen
internal libraries include `clio-meta`, `clio-compute`, `clio-cel`, `clio-promql`,
`clio-query`, `clio-mcp`, `clio-spool` and `clio-wasm`. Publish `clio-cli` last. Generate
artifact and wrapper metadata from that version. Cargo package manifests must contain
exact inter-crate versions without workspace path dependencies. See version validation
(`scripts/release-version`) and Cargo acceptance (`tests/cargo/run-acceptance.sh`).

- Verified-by: `check:release-tooling-check`

### MODIFIED req-q1p001 @ sha256:73051c627b75: Canonical QueryV1 and ResultV1 contract

Define a versioned, domain-neutral `QueryV1` request and `ResultV1` response
model in `clio-core` (compiling to both native Rust and `wasm32`) and execute
it via `clio-query`. `QueryV1` uses a typed discriminated operation union
covering `status`, `logs`, `records`, `aggregate`, `metrics`, `trace`,
`errors.top`, `errors.show`, `errors.compare`, `slow.top`, `slow.show`,
`perf.compare`, and `episodes`, with explicit target selection, UTC half-open
time range `[from_ms, to_ms)` (explicitly adapting inclusive local `QuerySpec`
bounds so adjacent windows never double-count), explicit `budget`
(`deadline_ms`, `max_targets`, `max_rows`, `max_bytes`, `max_groups`), explicit
opt-in `encoding` (`objects` default, `rows` columnar opt-in — never
auto-switched), bounded cursor pagination for `records` and `trace`, optional
bounded field projection (`select`, `include_body`, `include_definition`) on
`records`, and deterministic `query_hash` (SHA-256 over canonical RFC 8785 JCS
of the normalized request).

`ResultV1` emits compact semantic-key-order JSON preserving `false` and `0`,
and carries five orthogonal honesty dimensions: `coverage`
(`complete | unverified | partial | unavailable`), `resolution`
(`l0 | l1 | l2 | mixed`), `as_of_ms` (freshness watermark), `population`, and
`truncated`, plus `scope` (`expected`, `answered`, `missing`, and per-target
`attempts`), `telemetry_untrusted: true`, optional `authority`
(`estimated | metered | authoritative`), exact `i64`/`i128` integer
preservation with optional decimal-string `sum_exact` on aggregate groups
(negotiated via capabilities alongside backward-compatible numeric `sum`), and
decimal-string wire encoding for integers exceeding 53-bit IEEE-754 precision
(including nanosecond timestamps in `records`). Reserve a server-bound
`tenant_id` / `QuotaPolicy` admission hook boundary on the executor without
implementing billing logic.

- Verified-by: `test:rust/crates/clio-core/src/protocol.rs::query_v1_canonical_hash_and_half_open_bounds`
- Verified-by: `test:rust/crates/clio-core/src/protocol.rs::columnar_rows_preserves_zero_and_false`
- Verified-by: `test:rust/crates/clio-core/src/protocol.rs::algebraic_merge_combines_exp_histograms_and_exact_i64_counts`
- Verified-by: `test:rust/crates/clio-cli/tests/query_exec_mcp.rs::exec_hello_policy_and_offline_roundtrip`
- Verified-by: `manual:Automated QueryV1 records operation, trace pagination cursor, and sum_exact decimal-string wire tests to be anchored in clio-core and clio-query during implementation.`

### ADDED req-a0f001: Credential-scoped scrubbing, redaction provenance, and tolerant record reader

Scope pre-persistence scrubbing in `clio-core::diagnostics` so credential
detection targets actual secret/credential keys and patterns without deleting
or corrupting benign observability attributes or code text:
- Distinguish credential token keys (such as `access_token`, `refresh_token`,
  `id_token`, `auth_token`, `bearer_token`, `session_token`, `csrf_token`,
  `api_token`, `oauth_token`, or bare `token`) from metric/accounting token
  attributes (such as `*.token_count.*`, `*.tokens`, `gen_ai.token.*`,
  `gen_ai.usage.*`, `llm.token_count.*`), preserving benign attributes intact
  verified by GenAI and OpenInference golden vectors.
- Avoid matching arbitrary code identifiers such as `const vars = ...` as
  local-variable dumps, and preserve raw JSON string bytes verbatim (including
  key order) whenever recursive scrubbing makes no modification.
- Record explicit structured redaction provenance
  (`redaction: { policy_version, removed_keys, rewritten_values }`) whenever
  scrubbing removes keys or rewrites values on a stored record, and reflect
  redaction honestly in completeness/diagnostic metadata so fidelity is
  explicitly defined as lossless relative to the stored record.
- Distinguish unknown future `clio_def` kinds (`Line::UnknownKind`) from
  corrupt or unreadable lines in `clio-core::record::classify` and `clio-fs`
  scanners so forward-compatible readers skip unknown definitions cleanly
  without marking valid streams damaged.

- Verified-by: `manual:Automated GenAI/OpenInference scrubber golden vectors, redaction provenance, and tolerant Line::UnknownKind tests to be anchored in clio-core and clio-fs during implementation.`

### ADDED req-a0f002: Per-stream durable spool cursors, cursor-range disjointness, and quarantine/gap accounting

Replace the global receive-millisecond watermark in `clio-spool` with durable
per-stream cursors keyed by `(stream_id, epoch, generation, end_byte)` aligned
with `clio-fs` `synced_through` progression:
- Advance each stream cursor strictly from committed local storage offsets so
  cross-stream interleaving, same-millisecond late appends, and wall-clock
  step-backs never drop or skip records.
- Embed optional `source_range` cursor metadata (`stream_id`, `epoch`,
  `start_generation`, `start_byte`, `end_generation`, `end_byte`) inside
  `BatchEnvelopeV1` and reconstruct cursors from durable spool `.ready` /
  `.inflight` files on crash recovery before scanning local streams so crashes
  between spool enqueue and checkpoint save never emit duplicate tail batches.
- Route any single source item exceeding `max_batch_bytes` to bounded
  quarantine with a durable loss/gap record instead of wedging the shipper,
  and record pruned/missing local source ranges as explicit gap markers.
- Unify Native Hub (`clio-query::import`) and Edge Hub (`edge/cloudflare` +
  `clio-wasm`) partition disjointness so same-millisecond multi-batch splits
  from one shipper carry disjoint `source_range` / fragment batch identities
  and merge cleanly rather than failing with `overlapping_partition`, while
  still rejecting genuinely overlapping `L0` vs `L1` populations.
- Keep raw `L0` off-host shipping disabled by default (`I1`); never silently
  ship raw `L0` traces or logs without an explicit future ADR and opt-in
  receiver contract.

- Verified-by: `manual:Automated per-stream spool cursor, crash reconstruction, oversized quarantine, pruned gap, and Native/Edge cursor-range disjointness tests to be anchored in clio-spool, clio-query, and edge/cloudflare during implementation.`
- Verified-by: `check:check-edge`

### ADDED req-a0f003: Honest trace correlation with cursor pagination and lossless `sum_exact` aggregation

Fix trace correlation and exact integer aggregation across local, federated,
and edge query engines:
- Read canonical `otel.span.parent_id` (with fallback to legacy `parent_id`)
  in `clio-query` trace execution and share CLI `Integrity::assess` honesty
  logic so child spans preserve parent links and never falsely satisfy
  `has_root`.
- Propagate per-stream `truncated` status truthfully through `clio-query`
  trace responses (never hardcoding `truncated: false` or reporting
  `complete_local` when any stream was truncated) and support bounded cursor
  pagination (`cursor` / `next_cursor`) on `OperationV1::Trace` so large traces
  can be traversed deterministically within strict byte and row budgets.
- Track exact `i128` integer metric sums alongside `f64` sums starting in
  `clio-fs::GroupAcc`, serialize `sum` and optional `sum_exact` (canonical
  decimal string when all observed values are exact integers without overflow)
  from leaf `clio-query` groups, merge `sum_exact` via checked `i128` addition
  in `clio-core` and `clio-wasm`, and consume `sum_exact` losslessly in
  `edge/cloudflare` with capability negotiation (`sum_exact_v1`) and safe
  fallback when older leaves omit `sum_exact`.

- Verified-by: `manual:Automated trace parent_id correlation, truncation honesty, cursor pagination, and exact i128 sum_exact native+WASM+edge tests to be anchored in clio-fs, clio-query, clio-wasm, and edge/cloudflare during implementation.`
- Verified-by: `check:check-edge`

### ADDED req-a1r001: Immutable origin record identity and lossless canonical `records` read path

Assign an immutable, domain-neutral origin identity to every record appended by
a stream owner and expose a canonical, bounded `records` read path:
- On stream append in `clio-fs`, assign a monotonic per-generation `ordinal`
  forming `OriginId { node_id, stream_id, epoch, generation, ordinal }`
  (with `node_id` injected at read/ship boundary from host/stream identity and
  `(epoch, generation, ordinal)` persisted durably with the stream). Preserve
  `OriginId` verbatim across shipping and import; treat producer-supplied
  `log.record.uid` strictly as a deduplication hint rather than storage
  identity; identify spans by `(trace_id, span_id)` and surface duplicate
  span-ID collisions explicitly in conflicts rather than silently overwriting.
- Implement `OperationV1::Records` in `clio-core`, `clio-query`, `clio-cli`,
  and the existing 5-tool read-only `clio-mcp` (`clio_query` + `clio_describe`
  compact stub, keeping strictly 5 tools) to stream canonical stored records
  with resolved `Definition` (`resource`, `scope`, schema URLs), `OriginId`,
  typed structured `body`, typed `attributes`, `redaction` provenance,
  decimal-string `time_unix_nano` / `observed_unix_nano` / `received_unix_nano`,
  optional bounded `--filter` predicates (`req-4c8n6p`, supporting canonical
  record paths including `origin.*` and `redaction.redacted`), explicit
  `cursor` / `next_cursor` pagination, strict `max_rows` / `max_bytes`
  ceilings, and `telemetry_untrusted: true`.
- Support optional token-saving projection on `OperationV1::Records`:
  - `select`: optional bounded allowlist of projected field paths (at most 64
    paths, each at most 128 bytes; supporting exact top-level/nested paths such
    as `origin`, `time_unix_nano`, `event_name`, `trace_id`, `span_id`, `body`,
    `definition`, `attributes.<key>`, `resource.<key>`, `scope.<key>`, and
    single trailing prefix globs `attributes.<prefix>.*`, `resource.<prefix>.*`,
    `scope.<prefix>.*`; rejecting arbitrary wildcards or dynamic expressions).
  - `include_body` and `include_definition`: optional explicit booleans
    defaulting to `true` when `select` is omitted and defaulting to `false`
    when `select` is provided unless explicitly set to `true` or selected via
    `select` (`body`, `definition`, `resource.*`, or `scope.*`).
  - Always retain non-empty `redaction` provenance on returned records even
    when narrowed by `select` so projection can never conceal scrubbing.
  - Under `encoding: "rows"`, emit deterministic columns ordered canonically
    from the effective projection (matching exact selected paths and keeping
    `redaction` whenever any returned row was redacted).
- Preserve `req-v8d2j4` legacy `Row` projection unchanged for existing `logs`
  and `aggregate` paths.

- Verified-by: `manual:Automated monotonic OriginId persistence, canonical records QueryV1/CLI/MCP read path, bounded select/include_body/include_definition projection (objects + rows), and 5-tool MCP invariant tests to be anchored in clio-fs, clio-query, clio-mcp, and clio-cli during implementation.`

### ADDED req-a1s001: Domain-neutral running-span lifecycle conventions

Enable observing long-running or crashed executions before OTel span export
without introducing domain-specific schemas into Clio Core:
- Recognize domain-neutral lifecycle log/event records carrying event names
  `span.started` and `span.heartbeat` correlated with `(trace_id, span_id)`
  (and optional `parent_span_id`, `span.name`, `span.kind`, and
  `span.heartbeat_ttl_ms`).
- Derive explicit per-span lifecycle state in `clio trace` and `QueryV1`
  `trace` responses:
  - `ended`: a terminal `otel.span` record is present for `(trace_id, span_id)`.
  - `open`: `span.started` or `span.heartbeat` is present with no terminal
    `otel.span`, and the newest lifecycle timestamp is within the effective
    abandonment threshold (per-span `span.heartbeat_ttl_ms` if bounded, else
    query/default threshold).
  - `abandoned`: `span.started` or `span.heartbeat` is present with no terminal
    `otel.span` and the abandonment threshold has elapsed relative to the query
    evaluation watermark.
- Keep lifecycle state strictly orthogonal to scan `coverage` and
  `trace_completeness` so an `open` or `abandoned` execution is reported
  explicitly rather than misclassified as missing telemetry or a completed root
  span.

- Verified-by: `manual:Automated running-span open/ended/abandoned derivation and orthogonality tests to be anchored in clio-query and clio-cli during implementation.`

### ADDED req-a1m001: Privilege-separated, zero-dependency `clio-meta` self-observability plane

Provide a dedicated zero-extra-dependency workspace crate `clio-meta`
(`rust/crates/clio-meta`) for bounded Clio self-observability covering five
golden KPI groups (ingest/drop, query/latency, spool/relay, storage/retention,
and health/budget) without coupling to business telemetry pipelines:
- `clio-meta` must not depend on `clio-fs`, `clio-server`, or `clio-spool`,
  and must never write into business telemetry `data_dir`, `spool_dir`, or
  OTLP ingest queues.
- Define strictly bounded, constant-memory typed atomic counters, fixed-bucket
  histograms (<= 512 series / <= 32 histograms / <= 256 KiB per-process
  resident state), closed-enum typed meta events containing an explicit
  `Unknown(u32)` variant for forward compatibility and zero free-form user
  strings, and a pluggable `MetaSink` trait.
- Enforce strict privilege separation (`req-p1a5c7`, `req-p2a001`): each
  long-running binary (`clio serve`, `clio pull`, `clio ship`) writes optional
  meta snapshots/rings exclusively to its own configured private state
  directory with a hard directory-wide byte cap (default opt-in / bounded);
  `clio pull` never touches collector state or any shared meta directory.
- Short-lived CLI commands (`clio query`, `clio exec`, `clio mcp`, `clio trace`,
  `clio status`) perform zero meta disk I/O by default, optionally emit a
  bounded summary via `--meta-report`, and print a concise single-line stderr
  meta summary on non-zero exits when enabled or when errors occur without
  polluting stdout JSON contracts.
- Cloudflare edge (`edge/cloudflare`) emits zero extra D1, R2, or Durable
  Object operations for self-observability.

- Verified-by: `manual:Automated bounded clio-meta registry, closed-enum Unknown(code), directory-cap, privilege-separated serve/pull/ship state, and zero-I/O CLI tests to be anchored in clio-meta and clio-cli during implementation.`
- Verified-by: `check:release-tooling-check`

## Verification

- Verified-by: `check:check`
- Verified-by: `check:release-tooling-check`
- Verified-by: `manual:Run vasco spec check-anchors --all and verify zero private strings, zero extra MCP tools, and intact privilege separation across serve/pull/ship`
