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
   mixes multiple streams into sequential tier enqueues (where a crash between
   tiers can drop un-enqueued alerts), derives `batch_id` without source
   identity (colliding identical same-millisecond chunks), stalls permanently
   when a single item exceeds `max_batch_bytes`, and splits same-millisecond
   items across batches that Native Hub rejects with `overlapping_partition`.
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
- **On-Disk Epoch Markers & Immutable Origin Record Identity**: durable
  `{"clio_def":"epoch",...}` markers persisted by stream owners so every
  appended record carries an immutable `(node_id, stream_id, epoch, generation,
  ordinal)` across restarts, reopens, and federated reads.
- **Lossless Canonical `records` Read Path**: a bounded, cursor-paginated
  `QueryV1` operation (accessible via CLI, `clio exec`, HTTP `/v1/query`, and
  the existing 5-tool read-only MCP `clio_query`) returning canonical stored
  records with resolved `Definition`, `OriginId`, structured `body`, bounded
  `redaction` provenance, optional token-saving field projection (`select`,
  `include_body`, `include_definition`), and always-string 64-bit fixed fields
  + tagged dynamic big integers without lossy legacy `Row` flattening.
- **Domain-Neutral Running-Span Conventions**: `span.started` and
  `span.heartbeat` event correlation yielding honest `open | ended | abandoned
  | unknown` span lifecycle state (never mislabeling healthy dropped spans or
  incomplete scans as `abandoned`).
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
  defects; inflates review and rollback blast radius.

### Option B: Fix only the five bugs without establishing durable origin identity, canonical records, running-span state, or self-observability

- *Pros*: Smallest initial diff.
- *Cons*: Leaves records unaddressable for future assertions and receipts,
  forces consumers to parse lossy legacy `Row` projections, keeps long-running
  executions invisible until completion, and leaves Clio without structured
  self-observability to measure cost and performance regressions.

### Option C: Stage A0 fidelity fixes + Stage A1 domain-neutral identity, canonical records, running-span conventions, and privilege-separated `clio-meta` (Recommended)

- *Pros*: Fixes all five audited baseline defects first; publishes a
  forward-compatible LogFs tolerant reader (`Line::UnknownKind`) before writing
  durable `"epoch"` markers; keeps wire extensions strictly capability-gated so
  existing hubs/relays/peers never reject batches or loop on cursors; keeps
  Clio's core strictly domain-neutral, ultra-low-cost (opt-in zero overhead
  when unused), and high-performance (plain-file segmented storage for
  streaming telemetry, pluggable per-data-type storage strategies ready for
  later stages); keeps MCP strictly at five read-only tools; and preserves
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
   alerts without attaching `OriginId` to summary items (preserving Edge Hub
   strict allowlist schemas). Raw `L0` records do **not** leave the host by
   default; any future off-host `L0` import requires a separate ADR with
   explicit per-stream opt-in, authenticated domain-bound receivers, and
   independent quotas.
3. **Honest Fidelity & Non-Leaking Redaction Provenance**: "Lossless" means
   lossless relative to the persisted stored record. Pre-persistence scrubbing
   remains active for real credentials, emits bounded `redaction` metadata
   whenever any field or value is modified, never writes scrubbed secret key
   names back to disk (substituting `"[redacted_key]"`), and surfaces redaction
   honestly in completeness/diagnostic metadata.
4. **Strict 5-Tool Read-Only MCP**: `clio-mcp` continues to expose **exactly
   five** strictly read-only tools (`clio_describe`, `clio_status`,
   `clio_query`, `clio_evidence`, `clio_job`). Canonical `records` reads,
   bounded projections, trace pagination, running-span states, and `sum_exact`
   flow through `clio_query`, `clio_evidence`, and `clio_describe` stubs
   without adding new MCP tools.
5. **Privilege Separation & Bounded Self-Observability**: `clio-meta` has zero
   runtime dependency on `clio-fs`, `clio-server`, or `clio-spool`. Each
   process writes meta state only inside its own private state directory under
   a hard directory-wide byte cap; `clio pull` never writes into the collector
   store or any shared state directory; short-lived CLI invocations perform
   zero meta disk I/O by default; and Cloudflare edge emits zero additional
   D1/R2/DO operations.
6. **Uniform Typed Exact Integer Wire Safety**: Fixed 64-bit fields on
   `OperationV1::Records` (`time_unix_nano`, `observed_unix_nano`,
   `received_unix_nano`, `origin.generation`, `origin.ordinal`) are **always**
   serialized as canonical decimal strings (never switching types by value
   magnitude). Dynamic values in `attributes`/`body` exceeding 53-bit IEEE-754
   safe integer range use Clio's tagged object form (`{"@t":"i64","v":"..."}` /
   `{"@t":"u64","v":"..."}`) to preserve exact type distinction from plain
   strings. Filter comparisons on these paths use exact `i128` integer
   arithmetic rather than `f64`.

## Migration / Compatibility

- **Scoped Forward-Compatible LogFs Reader**: LogFs (`clio-fs`) readers skip
  unknown future `clio_def` kinds (`Line::UnknownKind`) cleanly without marking
  valid streams damaged, while malformed `"res"` or `"epoch"` definitions
  remain corrupt/unreadable. Foreign NDJSON sources (`clio-sources::file`) keep
  falling back to `parse_foreign` so foreign lines containing `"clio_def"` are
  never silently dropped, and `clio ingest` continues rejecting unknown
  definitions.
- **Bidirectional Wire Compatibility (New Sender ↔ Old Receiver)**:
  - `BatchEnvelopeV1` and `RelayLeaseItem` keep `deny_unknown_fields` /
    `additionalProperties: false` for existing peers. Per-stream `source_range`
    is persisted strictly in spool-local metadata by default and is sent on the
    wire **only** when the configured receiver advertises `source_range_v1` in
    `GET /v1/capabilities` (a Relay may advertise `source_range_v1` only when
    its downstream Hub also supports it).
  - Trace cursor pagination is gated on `trace_cursor_v1` in `ExecHelloV1` /
    `/v1/capabilities`; clients fail closed instead of sending `cursor` to
    legacy peers that would silently ignore it and loop page 1.
  - `AlgebraicPartial` / aggregate responses retain numeric `sum` for existing
    clients while adding optional `sum_exact` decimal-string representation
    advertised via `sum_exact_v1`.
- **Legacy Storage & Spool State Migration**:
  - Legacy records without a preceding `"epoch"` marker **always omit**
    `origin` (no unstable fallback derivation).
  - Legacy `clio-spool` state files carrying only a global millisecond
    watermark migrate deterministically on first run: scan committed local
    generations once, enqueue only items with `received_ms >= watermark_ms`,
    and persist the resulting per-`(stream_id, tier)` byte cursors without
    dropping existing `.ready` or `.inflight` files.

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
auto-switched), bounded cursor pagination reusing `ResultV1.next.cursor` for
`records` and `trace`, optional bounded field projection (`select`,
`include_body`, `include_definition`) on `records`, and deterministic
`query_hash` (SHA-256 over canonical RFC 8785 JCS of the normalized request
with pagination `cursor` excluded so all pages share one stable hash).

`ResultV1` emits compact semantic-key-order JSON preserving `false` and `0`,
and carries five orthogonal honesty dimensions: `coverage`
(`complete | unverified | partial | unavailable`), `resolution`
(`l0 | l1 | l2 | mixed`), `as_of_ms` (freshness watermark), `population`, and
`truncated`, plus `scope` (`expected`, `answered`, `missing`, and per-target
`attempts`), `telemetry_untrusted: true`, optional `authority`
(`estimated | metered | authoritative`), exact `i64`/`i128` integer
preservation with optional decimal-string `sum_exact` on aggregate groups
(negotiated via `sum_exact_v1` alongside backward-compatible numeric `sum`),
always-decimal-string encoding for fixed 64-bit fields on `records`
(`*_unix_nano`, `origin.generation`, `origin.ordinal`), and tagged integer
encoding (`{"@t":"i64","v":"..."}` / `{"@t":"u64","v":"..."}`) for dynamic
values exceeding 53-bit IEEE-754 safe integer precision. Reserve a server-bound
`tenant_id` / `QuotaPolicy` admission hook boundary on the executor without
implementing billing logic.

- Verified-by: `test:rust/crates/clio-core/src/protocol.rs::query_v1_canonical_hash_and_half_open_bounds`
- Verified-by: `test:rust/crates/clio-core/src/protocol.rs::columnar_rows_preserves_zero_and_false`
- Verified-by: `test:rust/crates/clio-core/src/protocol.rs::algebraic_merge_combines_exp_histograms_and_exact_i64_counts`
- Verified-by: `test:rust/crates/clio-cli/tests/query_exec_mcp.rs::exec_hello_policy_and_offline_roundtrip`
- Verified-by: `manual:Automated QueryV1 records operation, cursor-excluded query_hash, next.cursor pagination, and sum_exact decimal-string wire tests to be anchored in clio-core and clio-query during implementation.`

### ADDED req-a0f001: Credential-scoped scrubbing, non-leaking redaction provenance, and scoped tolerant reader

Scope pre-persistence scrubbing in `clio-core::diagnostics` so credential
detection targets actual secret/credential keys and patterns without deleting
or corrupting benign observability attributes or code text, and without
persisting removed secret key names:
- Distinguish credential token keys (such as `access_token`, `refresh_token`,
  `id_token`, `auth_token`, `bearer_token`, `session_token`, `csrf_token`,
  `api_token`, `oauth_token`, or bare `token`) from metric/accounting token
  attributes (such as `*.token_count.*`, `*.tokens`, `gen_ai.token.*`,
  `gen_ai.usage.*`, `llm.token_count.*`), preserving benign attributes intact
  verified by GenAI and OpenInference golden vectors.
- Avoid matching arbitrary code identifiers such as `const vars = ...` as
  local-variable dumps, and preserve raw JSON string bytes verbatim (including
  key order) whenever recursive scrubbing makes no modification.
- Record bounded structured redaction provenance
  (`redaction: { policy_version, removed_keys, removed_keys_overflow,
  rewritten_values }`) whenever scrubbing removes keys or rewrites values on a
  stored record, reflecting redaction honestly in completeness/diagnostic
  metadata so fidelity is explicitly defined as lossless relative to the stored
  record. Whenever a removed key name itself matches `SECRET` or is altered by
  `scrub_text`, record the fixed literal placeholder `"[redacted_key]"` rather
  than the raw key name. Cap `removed_keys` at 16 entries and 512 total UTF-8
  bytes per record, counting excess removals in `removed_keys_overflow`.
- Classify unknown future `clio_def` kinds as `Line::UnknownKind` in
  `clio-core::record::classify` while continuing to classify malformed `"res"`
  or `"epoch"` definitions as corrupt (`None`). Apply tolerant skipping of
  `Line::UnknownKind` strictly in LogFs (`clio-fs`) readers; preserve
  `parse_foreign` fallback in `clio-sources::file` for foreign NDJSON files and
  keep rejecting unknown definitions in `clio ingest`.

- Verified-by: `manual:Automated GenAI/OpenInference scrubber golden vectors, non-leaking bounded redaction provenance, LogFs Line::UnknownKind tolerance, and foreign NDJSON preservation tests to be anchored in clio-core, clio-fs, and clio-sources during implementation.`

### ADDED req-a0f002: Per-(stream, tier) durable spool cursors, capability-gated disjointness, and quarantine/gap accounting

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

- Verified-by: `manual:Automated single-stream per-(stream,tier) cursor, crash-between-tiers recovery, legacy watermark migration, capability-gated source_range_v1 wire compat, source-bound batch_id, oversized quarantine, pruned gap, and same-tier disjointness tests to be anchored in clio-spool, clio-query, clio-wasm, and edge/cloudflare during implementation.`
- Verified-by: `check:check-edge`

### ADDED req-a0f003: Honest trace correlation with capability-gated pagination and exact `sum_exact` aggregation

Fix trace correlation, pagination, and exact integer aggregation across local,
federated, and edge query engines:
- Read canonical `otel.span.parent_id` (falling back to legacy `parent_id`) in
  `clio-query` trace execution and share CLI `Integrity::assess` honesty logic
  so child spans preserve parent links and never falsely satisfy `has_root`.
- Propagate per-stream `truncated` status truthfully through `clio-query`
  trace responses (never hardcoding `truncated: false` or reporting
  `complete_local` when any stream or page is truncated).
- Support bounded cursor pagination on `OperationV1::Trace` reusing
  `ResultV1.next.cursor`, gated behind capability `trace_cursor_v1` (clients
  fail closed rather than sending `cursor` to peers without `trace_cursor_v1`).
  Bind every cursor to the cursor-excluded canonical `query_hash` (returning
  `invalid_cursor` on mismatch), define deterministic total span order
  `(start_ns, span_id, node_id, stream_id)` across multi-stream/multi-target
  scans inside a bounded opaque base64url cursor (`<= 2 KiB`), return
  `cursor_expired` if a referenced generation was pruned, and compute
  `trace_completeness` conservatively over the full scanned trace scope (never
  reporting `complete_local` on an incomplete page).
- Track exact `i128` integer metric sums alongside `f64` sums starting in
  `clio-fs::GroupAcc`, serialize `sum` and optional `sum_exact` (canonical
  decimal string when all observed values are exact integers without overflow)
  from leaf `clio-query` groups, and merge `sum_exact` via checked `i128`
  addition in `clio-core` and `clio-wasm` with explicit monoid identity: an
  empty `AlgebraicPartial` (`samples == 0`) is the exact-zero identity, whereas
  any non-empty contributor omitting `sum_exact` (older leaf, non-integer
  float, or overflow) causes the merged group to omit `sum_exact`.
- Update `edge/cloudflare` so `metric_field` aggregate queries are permitted
  when targeting federated live `L0` leaves (consuming `sum_exact` losslessly
  when `sum_exact_v1` is advertised) while explicitly rejecting or marking
  `L1` Hub summary-only targets as unsupported for raw `metric_field` sums.

- Verified-by: `manual:Automated trace parent_id correlation, truncation honesty, capability-gated trace_cursor_v1 pagination, cursor_expired, and exact i128 sum_exact monoid-identity native+WASM+edge tests to be anchored in clio-fs, clio-query, clio-wasm, and edge/cloudflare during implementation.`
- Verified-by: `check:check-edge`

### ADDED req-a1r001: On-disk epoch markers, immutable origin identity, and projected canonical `records` read path

Persist durable stream-owner epoch markers, assign an immutable domain-neutral
origin identity on append, and expose a bounded canonical `records` read path:
- On stream open, reopen, rotation, or rollback in `clio-fs`, persist a
  file-local epoch marker `{"clio_def":"epoch","epoch":"<32-hex>",
  "start_ordinal":<u64>}` before appending records so every appended record has
  a stable on-disk `(epoch, generation, ordinal)` that never changes across
  restarts or generation reopens. Form `OriginId { node_id, stream_id, epoch,
  generation, ordinal }` at local/federated read boundaries (Stage A scopes
  `OriginId` strictly to local storage and local/federated read paths — do not
  inject `origin` into `L1`/`L2`/`L3` summary items sent to Hub/Edge). Legacy
  records without a preceding `"epoch"` marker **always omit** `origin`. Treat
  producer `log.record.uid` strictly as a deduplication hint; identify spans by
  `(trace_id, span_id)` and surface duplicate span-ID collisions explicitly in
  conflicts rather than silently overwriting.
- Implement `OperationV1::Records` in `clio-core`, `clio-query`, `clio-cli`,
  and the existing 5-tool read-only `clio-mcp` (`clio_query` + `clio_describe`
  compact stub, keeping strictly 5 tools) to stream canonical stored records
  in deterministic total order `(effective_ts_ns, node_id, stream_id,
  generation, ordinal)` with resolved `Definition` (`resource`, `scope`, schema
  URLs), `OriginId`, typed structured `body`, typed `attributes`, bounded
  `redaction` provenance, always-decimal-string 64-bit fixed fields
  (`time_unix_nano`, `observed_unix_nano`, `received_unix_nano`,
  `origin.generation`, `origin.ordinal`), tagged big-integer values
  (`{"@t":"i64","v":"..."}` / `{"@t":"u64","v":"..."}`), optional bounded
  `--filter` predicates (`req-4c8n6p`, with exact `i128` integer comparisons on
  `origin.*`, `*_unix_nano`, and tagged integer paths, plus
  `redaction.redacted`), `ResultV1.next.cursor` pagination (bound to
  cursor-excluded `query_hash`, returning `cursor_expired` on pruned
  generations), strict `max_rows` / `max_bytes` ceilings, and
  `telemetry_untrusted: true`.
- Support unambiguous, token-saving projection on `OperationV1::Records`:
  - `select`: optional bounded allowlist of at most **32** projected paths
    (each at most **128 bytes**), supporting exact paths (`origin`,
    `time_unix_nano`, `observed_unix_nano`, `received_unix_nano`, `event_name`,
    `trace_id`, `span_id`, `severity`, `body`, `definition`, `redaction`,
    `attributes.<key>`, `resource.<key>`, `scope.<key>`) and single trailing
    prefix globs (`attributes.<prefix>.*`, `resource.<prefix>.*`,
    `scope.<prefix>.*`), rejecting arbitrary wildcards or dynamic expressions.
    Resolve dotted paths with **literal dotted key first** (e.g.
    `attributes["a.b"]`), falling back to nested map traversal only if absent.
  - `include_body` and `include_definition`: optional explicit booleans
    defaulting to `true` when `select` is omitted and `false` when `select` is
    provided unless selected; contradictory combinations (e.g., `"body"` in
    `select` with `include_body: false`, or `"definition"`/`"resource.*"`/
    `"scope.*"` in `select` with `include_definition: false`) MUST fail
    validation (`invalid_argument`).
  - Under `encoding: "objects"`, always retain non-empty `redaction` provenance
    even when narrowed by `select`.
  - Under `encoding: "rows"`, enforce matching column bounds (up to 32 columns,
    <= 128-byte column names, aligned across native `clio-core` and `clio-wasm`),
    map each trailing prefix glob to **one stable JSON-object column** named
    literally after the glob pattern, and **always include** the `redaction`
    column (`null` when unredacted) so columnar schemas stay identical across
    paginated pages.
- Preserve `req-v8d2j4` legacy `Row` projection unchanged for existing `logs`
  and `aggregate` paths.

- Verified-by: `manual:Automated on-disk epoch marker, immutable OriginId across restart/reopen, canonical records QueryV1/CLI/MCP read path, exact i128 filter comparison, select/rows validation & schema stability, and 5-tool MCP invariant tests to be anchored in clio-fs, clio-core, clio-query, clio-wasm, clio-mcp, and clio-cli during implementation.`
- Verified-by: `check:check-edge`

### ADDED req-a1s001: Domain-neutral running-span lifecycle conventions

Enable observing long-running or crashed executions before OTel span export
without misclassifying healthy dropped spans or incomplete scans:
- Recognize domain-neutral lifecycle log/event records carrying event names
  `span.started` and `span.heartbeat` correlated with `(trace_id, span_id)`
  (and optional `parent_span_id`, `span.name`, `span.kind`, and
  `span.heartbeat_ttl_ms`), plus optional lightweight `span.ended` markers
  persisted by the collector before `errors_slow` policy drops a healthy span
  that had lifecycle correlation.
- Derive explicit four-state per-span lifecycle status in `clio trace` and
  `QueryV1` `trace` responses using deterministic evaluation watermark
  `eval_ms = min(now_ms, to_ms)` (or `as_of_ms` when `to_ms` is absent) and
  bounded abandonment TTL (per-span `span.heartbeat_ttl_ms` clamped to
  `[1_000 ms, 86_400_000 ms]`, else query/default `300_000 ms`):
  - `ended`: a terminal `otel.span` record or `span.ended` marker is present
    for `(trace_id, span_id)`.
  - `open`: `span.started` or `span.heartbeat` is present with no terminal
    record, and `eval_ms.saturating_sub(last_lifecycle_ms) <= ttl_ms`.
  - `abandoned`: `span.started` or `span.heartbeat` is present with no terminal
    record, `eval_ms.saturating_sub(last_lifecycle_ms) > ttl_ms`, **and**
    terminal retention is provable (trace retention mode is `full` or `summary`
    or `span.ended` markers are enabled) with `coverage == complete` and no
    truncation/unscanned trace pages.
  - `unknown`: `span.started` or `span.heartbeat` is present with no terminal
    record past `ttl_ms`, but trace retention mode is `off` or `errors_slow`
    without `span.ended` markers, or scan coverage is `partial`/`unverified`,
    or truncation/pagination left terminal spans unscanned.
- Keep lifecycle status strictly orthogonal to scan `coverage` and
  `trace_completeness`.

- Verified-by: `manual:Automated running-span open/ended/abandoned/unknown derivation, errors_slow/off non-abandonment honesty, bounded TTL clamping, and orthogonality tests to be anchored in clio-server, clio-query, and clio-cli during implementation.`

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
- Verified-by: `manual:Run vasco spec check-anchors --all and verify zero private strings, zero extra MCP tools, bidirectional wire compat, and intact privilege separation across serve/pull/ship`
