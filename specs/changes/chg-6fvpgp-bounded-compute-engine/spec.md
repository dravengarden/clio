# Bounded Non-Turing Compute Layer (PlanV1 + CEL Profile)

## Context

Clio v0.3.0 provides a single-binary local OTLP/HTTP collector (`clio serve`),
a lock-free segmented NDJSON+zstd store (`clio-fs`), multi-source diagnostics
(`clio-sources`), and a bounded boolean `--filter` expression language
(`clio-core/src/filter.rs`). However, four structural gaps limit alerting,
monitoring/SLOs, performance budgets, and deterministic evaluation workflows:

1. **Coarse alert triggering**: `clio-server` outbound webhooks and commands
   only evaluate a single-record log severity floor (`min_severity`). They
   cannot filter by attributes, evaluate metric thresholds, compute windowed
   error ratios, track sustained breach/recovery hysteresis, or detect missing
   heartbeats.
2. **Rigid aggregation and trace retention**: `clio agg` summarizes one numeric
   field at a time without derived scalar ratios or multi-window comparisons;
   `TracesSignalConfig` is restricted to four fixed modes plus one global
   `slow_threshold_ms`.
3. **Duplicated downstream glue**: Consumers repeatedly rebuild ad-hoc scripts
   and custom rule engines for SLO error budgets, performance budget
   classification, and deterministic span/trace assertions.
4. **LLM-first ergonomics gap**: AI agents authoring telemetry queries and
   rules lack machine-readable schema introspection, capability discovery,
   structured compile-time repair hints, and offline rule replay.

Four non-negotiable pillars govern this design:

- **Strictly business-agnostic**: Clio owns generic telemetry computation
  primitives only; callers own all domain KPIs, SLO targets, evaluation
  rubrics, and remediation policies.
- **Extreme performance and low resource overhead**: Single static Rust binary
  operating comfortably on constrained hosts (512 MiB–1.6 GiB RAM) while
  scaling across multi-core servers, with zero heavy embedded SQL or ETL
  runtimes.
- **LLM as the first-class citizen**: Zero custom expression dialect, minimal
  token surface, static validation with actionable repair diagnostics, schema
  introspection, and deterministic offline dry-run/replay.
- **Future-proof coverage**: Unifies alerting, monitoring/SLOs, performance
  budgets, and Layer-1 deterministic evaluations (including multi-window
  comparisons and bounded per-key trajectories) under one semantic engine.

## Options & Trade-offs

| Option | Pros | Cons / Decision |
|---|---|---|
| **Embedded full SQL engine** (DuckDB / DataFusion) | Strong LLM SQL prior; rich ad-hoc analytics. | **Rejected.** Adds 30–80+ MiB binary/RSS bloat, weakens constrained-host footprint, lacks native streaming episode/absence semantics, and exposes unbounded joins/cardinality traps. |
| **Custom SQL or KQL subset** | Familiar surface keywords. | **Rejected.** Triggers severe LLM dialect hallucinations (unimplemented `JOIN`, `CTE`, window functions, dialect-specific JSON/quantile syntax), yielding worse first-shot accuracy than a compact standard surface. |
| **Vector Remap Language (VRL)** | Rust-native, non-Turing, strong compile-time typing. | **Rejected.** Heavy ETL standard library and dependency graph built for unstructured log reshaping; redundant with Clio's 100% OTLP structured ingress and conflicts with minimal binary and `cargo deny` budgets. |
| **Structured JSON/TOML plans (`PlanV1`/`RuleV1`) + bounded standard CEL (`cel-v1`)** | Zero custom expression syntax; high LLM first-shot accuracy; strict non-Turing termination; 1:1 isomorphism across CLI/MCP plans, durable `clio.toml` rules, and OpenAPI 3.1/JSON Schema; compiles to a lean Rust execution kernel. | **Selected.** Defer optional text Pipe DSL and disposable columnar caches until measured production workloads prove a gap that structured plans and materialized intervals cannot solve. |

## Decision & Invariants

### Three-layer representation and crate boundary

Separate public authoring contracts from physical execution:

| Layer | Representation | Stability |
|---|---|---|
| Authoring / Interchange | `PlanV1`, `RuleV1` (JSON & TOML decoding into one Rust model, validated by JSON Schema 2020-12 referenced from OpenAPI 3.1) | Public, versioned |
| Semantic IR | Checked logical plan (types, field bindings, dependency graph, limits, pushdowns) | Internal |
| Physical IR | Dense `SlotId` layout, specialized fast paths, compact register VM, shared dispatch graph | Internal |

Add two crates under `rust/crates/`:

- `clio-compute`: pure deterministic execution kernel depending primarily on
  `clio-core` (types, projection, programs, reducers, windows, bounded track
  automata, coverage algebra, episode state machine), testable under a virtual
  clock.
- `clio-cel`: bounded CEL parser/checker/lowering frontend targeting
  `clio-compute`. Prefer a minimal parser compatible with `deny.toml`
  (`multiple-versions = "deny"`); do not bind execution to a dynamic-map
  third-party interpreter.

### Seven orthogonal business-agnostic primitives

All target workloads compose from seven domain-neutral primitives. No
domain-specific rule types (`SloRule`, `AgentEvaluation`, `FrontendBudget`,
etc.) may enter the public schema:

| Primitive | Responsibility |
|---|---|
| **Project** | Resolve declarative typed field bindings and evaluate scalar expressions. |
| **Select** | Filter records and define populations. |
| **Key** | Partition by bounded grouping dimensions or correlation keys. |
| **Reduce** | Compute mergeable statistics (`count`, `count_if`, `sum`, `min`, `max`, `first`, `last`, `histogram`). |
| **Window** | Define aligned time windows, offsets, and named multi-window comparisons. |
| **Track** | Evaluate bounded per-key finite automata (`consecutive`, `without`, `sequence`) with fixed registers, TTL, and `max_keys`. |
| **Decide** | Emit classifications, boolean assertions, and episode lifecycle transitions (`inactive -> pending -> firing -> clear_pending -> resolved`). |

### Bounded CEL profile (`cel-v1`) and typed field bindings

- Publish an explicit, versioned profile (`cel-v1`) supporting booleans,
  signed ints, doubles, strings, bytes, timestamps, durations, arithmetic,
  conditionals, constant-key map access/membership, and an allowlisted set of
  pure string/type functions.
- Compile-time reject unbounded comprehensions, dynamic attribute names,
  dynamic regexes, recursion, user-defined functions, mutation, I/O, and
  ambient wall-clock calls (`now()`).
- Preserve exact standard CEL semantics for every accepted expression (verified
  against the official CEL conformance suite), including logical error masking
  (`false && err == false`, `true || err == true`) and integer division
  semantics (compiler emits lint `CEL_INTEGER_RATIO` suggesting `double(...)`
  in ratio contexts).
- Support declarative `fields` bindings (`attr`, `type`, `missing: exclude |
  unknown | default`, `invalid: unknown | exclude | default`, defaulting
  required bindings to `unknown`) so expressions stay concise (`status >= 500`)
  and missing or type-drifted evidence is never silently coerced into `0` or
  `false`.

### Performance and storage architecture

- **Authoritative L0 stays plain NDJSON + zstd.** Do not introduce a columnar
  cold format in Phases 1–3. Optimize repeated long-horizon queries (e.g.,
  7d/28d SLOs and performance reports) by expanding Clio's mergeable,
  recomputable derived metric intervals first.
- **Tiered execution and shared dispatch**: Tier 0 (segment metadata/index
  pruning) → Tier 1 (specialized typed comparisons/conjunctions) → Tier 2
  (compact register VM over dense typed slots). Warm scalar evaluation
  performs zero heap allocations. In `clio serve`, compile all active rules
  into a shared dispatch graph so overlapping fields, predicates, and
  equivalent reductions execute once per record.
- **Selective projection and integrity verification**: Extract only referenced
  fields directly from raw lines into reusable `RowSlots` (caching file-local
  definition projections) instead of materializing full legacy `Row` /
  `serde_json::Value` trees. Benchmark and fuse v5 `compute_payload_tag`
  integrity verification with segment reads rather than weakening corruption
  detection. Gate any raw-byte prefilter on proven encoding soundness (handling
  JSON escapes) and lock correctness with differential tests
  (`optimized_scan == reference_scan`, including coverage).

### LLM-first introspection, coverage algebra, and replay parity

- Ship machine-readable tooling: `clio schema --json`, `clio capabilities
  --json`, `clio plan check|explain|run`, `clio rule check`, and `clio replay`.
- `clio schema` reports observed field paths, type distributions, missing
  counts, bounded cardinality estimates, and suggested `fields` bindings. To
  prevent PII exposure and prompt injection, raw values of arbitrary attributes
  are omitted by default; bounded top-N values are returned only for strictly
  structural low-cardinality metadata fields (`service`, `event_name`, `level`)
  when obtainable without extra full-scan overhead (arbitrary attribute sample
  values require explicit opt-in).
- Every computed value carries independent `population`
  (`matched`/`valid`/`excluded`/`unknown`), `coverage`, `reasons`,
  `sources_tried`, and `quality` (`final`/`overflowed`/`approximate`).
- Enforce hard global and per-rule memory budgets (illustrative constrained
  default: 32 MiB total live compute state) at compile-time admission and
  runtime. Aggregate dimensions may fold overflow into an explicit overflow
  bucket; `Track` correlation state must **never** merge distinct keys into an
  overflow bucket (reject/evict with explicit evidence-loss accounting).
- Separate `event_time`, `receive_time`, and `evaluation_time`. Support two
  explicit replay modes: `recompute` (default, from currently retained
  evidence) and opt-in `decision_replay` (requiring durable bounded journal
  evidence). Checkpoints and explicit restart `warming` ensure restarts and
  evidence gaps never fabricate alert recovery.
- Pre-storage conditional span retention executes before storage admission and
  is explicitly separated from post-admission replayable rules.

### Phased delivery

1. **Phase 1 — Offline compute kernel**: `clio-compute`, `clio-cel`, `PlanV1`,
   `schema` / `capabilities` / `plan check|explain|run`, reference + tiered
   selective-projection execution, differential tests, benchmark suite.
2. **Phase 2 — Live rules and materialized monitoring**: `clio serve` shared
   dispatch, bounded windows, multi-window comparisons, metric interval inputs
   and derived interval outputs, episode machine, expected-key absence
   (`missing_for`), checkpoints/warm-up, `recompute` replay, pre-storage
   conditional span retention, existing webhook/command sinks.
3. **Phase 3 — Bounded trajectories, performance ceilings, and advanced execution**:
   `Track` automata, configurable default performance ceilings with coarse-boundary
   pacing (`constrained`/`standard`/`performance` profiles plus per-field overrides
   for `max_threads`, `max_cpu_ratio`, `max_read_bytes_per_sec`, `max_memory_bytes`,
   `max_wall_ms`), cross-population comparisons, cross-source execution, opt-in
   exact `decision_replay` journal, sidecar field catalogs and numeric zone maps.

## Migration / Compatibility

- Full backward compatibility with Clio v0.3.0 CLI commands (`query --filter`,
  `agg`, `trace`, `metrics`, `tail`, `stats`), OTLP/HTTP endpoints, v5 storage
  segments, and OpenAPI 3.1 webhook contracts.
- Existing `clio.toml` configurations without compute rules run unchanged with
  zero added ingestion overhead; remote actions remain disabled by default.
- Existing `--filter` syntax stays supported on `clio query`/`agg` without
  breaking changes; `cel-v1` governs the new compute plan and rule layer.
- New Living Spec target `specs/domains/compute.md` and new areas (`compute`,
  `cel`) will be registered in `specs/vasco-spec.ts` when Phase 1 lands.

## Delta

### ADDED req-c7m2p4: Domain-neutral compute boundary and crate separation

Clio owns generic telemetry computation primitives only and must not introduce
product-specific rule types or business KPIs into its public schema. Execution
lives in `clio-compute` (pure deterministic kernel depending primarily on
`clio-core` with virtual-clock testability) and expression compilation lives in
`clio-cel` (bounded frontend lowering to `clio-compute`), keeping parsing
dependencies isolated from runtime execution and preserving lock-free offline
diagnostics and isolated collector queues.

- Verified-by: `manual:Phase 1 architecture gate — verify crate dependency graph and public JSON Schema contain zero domain-specific rule types`

### ADDED req-c7m3q8: Versioned structured plan and bounded CEL profile

Authoring uses versioned JSON and TOML plans (`PlanV1`, `RuleV1`) decoding into
one Rust model and validated by JSON Schema 2020-12 referenced from OpenAPI
3.1. Scalar expressions conform strictly to a published bounded CEL profile
(`cel-v1`) verified against the official CEL conformance suite:

- Allowed: booleans, signed integers, doubles, strings, bytes, timestamps,
  durations, standard arithmetic, conditionals, constant-key map access, and
  allowlisted pure functions.
- Rejected at compile time: unbounded comprehensions, dynamic attribute keys,
  dynamic regexes, recursion, user-defined functions, mutation, I/O, and
  ambient wall-clock calls.
- Logical error masking (`false && err == false`, `true || err == true`) and
  integer-division semantics match standard CEL; ratio-context integer division
  emits actionable lint `CEL_INTEGER_RATIO`.

- Verified-by: `manual:Phase 1 CEL conformance suite and compiler negative diagnostic tests`

### ADDED req-c7m4r2: Declarative typed field bindings and missing-value policies

Plans and rules support declarative `fields` bindings mapping telemetry paths
to typed CEL variables with explicit `missing` (`exclude`, `unknown`,
`default`) and `invalid` (`unknown`, `exclude`, `default`) policies, defaulting
required bindings to `unknown`. Missing or type-mismatched telemetry must never
be silently coerced to `0`, `false`, or success, and type drift counts must be
surfaced in result metadata.

- Verified-by: `manual:Phase 1 typed binding resolution, missing-policy, and type-drift tests`

### ADDED req-c7m5s6: Minimal orthogonal computation primitives

All alerting, monitoring, performance, and Layer-1 deterministic evaluation
workloads compose from seven generic primitives: `Project`, `Select`, `Key`,
`Reduce` (`count`, `count_if`, `sum`, `min`, `max`, `first`, `last`,
`histogram` with deterministic tie-breaking), `Window` (aligned windows,
offsets, multi-window comparisons), `Track` (bounded per-key finite automata
for `consecutive`, `without`, and `sequence`), and `Decide` (classifications,
assertions, and episode transitions).

- Verified-by: `manual:Phase 1–3 deterministic vector tests covering all seven primitive families`

### ADDED req-c7m6t9: Tiered zero-alloc execution, shared dispatch, and equivalence

Physical execution separates Tier 0 index/metadata pruning, Tier 1 specialized
typed predicates, and Tier 2 compact slot-based register VM execution over
reusable projected `RowSlots` without constructing legacy `Row` or full
`serde_json::Value` trees for unreferenced fields:

- Warm scalar predicate evaluation performs zero heap allocations.
- Live `clio serve` compiles active rules into a shared dispatch graph that
  extracts overlapping fields, evaluates shared predicates, and updates
  equivalent reductions once per record.
- Raw-byte prefilters are emitted only when provably necessary under JSON
  encoding rules; optimized execution must match reference execution on both
  results and coverage (`optimized_scan == reference_scan`).
- Integrity verification optimizations must preserve v5 payload corruption
  detection guarantees.

- Verified-by: `manual:Phase 1–2 differential equivalence tests, allocation counters, and constrained-host benchmarks`

### ADDED req-c7m7v3: Machine-readable LLM introspection and diagnostics

Provide `clio schema --json`, `clio capabilities --json`, `clio plan
check|explain|run`, `clio rule check`, and `clio replay`. Compile and
validation diagnostics emit stable error codes, source spans, and concrete
repair suggestions. `clio schema` reports observed field paths, type
distributions, missing counts, bounded cardinality estimates, and suggested
`fields` bindings; raw values of arbitrary attributes are omitted by default,
while bounded top-N values for strictly structural low-cardinality metadata
fields (`service`, `event_name`, `level`) are emitted when obtainable without
extra full-scan overhead.

- Verified-by: `manual:Phase 1 CLI contract tests for schema redaction, capabilities, diagnostics, and explain output`

### ADDED req-c7m8w5: Coverage algebra and evidence-preserving envelopes

Every computed output carries independent `population` (`matched`, `valid`,
`excluded`, `unknown`), `coverage`, `reasons`, `sources_tried`, and `quality`
(`final`, `overflowed`, `approximate`) metadata. Incomplete acquisition,
invalid/missing required bindings, cardinality overflow, or dropped live
compute batches must degrade reported coverage or finality explicitly rather
than presenting partial evidence as complete.

- Verified-by: `manual:Phase 1–2 coverage propagation and degraded-evidence regression tests`

### ADDED req-c7m9x7: Bounded memory admission and type-specific overflow policies

Live and offline compute enforce compile-time admission checks and runtime hard
caps on global memory, per-rule state, groups, buckets, key lengths, and
per-record evaluation work so cardinality spikes never exhaust host memory or
block local OTLP ingress:

- Aggregate dimension overflow folds into an explicit overflow bucket with
  deterministic admission order across parallel scans.
- `Track` correlation state must never merge distinct correlation keys into an
  overflow bucket; excess keys are rejected or evicted with explicit
  evidence-loss accounting.
- Active firing episodes preserve admitted identities under pressure.

- Verified-by: `manual:Phase 1–3 cardinality-attack, deterministic parallel merge, and Track overflow isolation tests`

### ADDED req-c7n2y4: Deterministic clocks, episode lifecycle, and replay parity

Separate `event_time`, `receive_time`, and `evaluation_time` via explicit
`EvalContext` injection, with aligned buckets, explicit lateness, and
independent scheduled clock advancement so absence rules (`missing_for` over
explicit expected keys) fire during total input silence. Episode state
transitions (`inactive -> pending -> firing -> clear_pending -> resolved`)
keep `for`, `clear_when`, `clear_for`, `cooldown`, and `episode_key`
independent. Offline replay distinguishes `recompute` (default) from opt-in
`decision_replay`; restart warm-up and evidence gaps must freeze established
firing state and never fabricate recovery.

- Verified-by: `manual:Phase 2 virtual-clock parity, late-data, silence/absence, and restart warm-up tests`

### ADDED req-c7n3z8: Pre-storage conditional span retention separation

Scalar span-retention predicates execute pre-storage over available span/batch
data and are modeled separately from post-admission replayable rules, making
discarded-attribute replay limitations explicit and avoiding unbounded
distributed tail-sampling buffers inside Clio.

- Verified-by: `manual:Phase 2 pre-storage span predicate tests and replay limitation diagnostics`

### ADDED req-c7n4k6: Configurable default performance ceilings and zero-hot-path pacing

Compute execution supports configurable performance ceilings in `clio.toml`
(`[compute.limits]`) and offline CLI commands (`constrained`, `standard`, and
`performance` presets plus per-field overrides for `max_threads`,
`max_cpu_ratio`, `max_read_bytes_per_sec`, `max_memory_bytes`, and
`max_wall_ms`):

- Conservative defaults (`max_threads = 1`, `max_cpu_ratio = 0.25`,
  `max_read_bytes_per_sec = "32 MiB"`, `max_memory_bytes = "32 MiB"`) protect
  the primary host service on constrained machines; raising the ceiling or
  selecting a higher profile saturates up to 100% of the permitted budget.
- CPU duty-cycle and disk-read pacing run strictly at coarse batch or chunk
  boundaries (for example 64 KiB read chunks or batch windows), never inside
  the per-record scalar evaluation loop; unthrottled settings (`max_cpu_ratio =
  1.0`, unlimited read rate) take a zero-overhead fast path.
- Exhausting `max_wall_ms` stops cleanly and degrades output explicitly
  (`coverage = "partial"`, reason `"compute_budget_exceeded"`).
- `clio capabilities`, `plan explain`, and execution results report active
  ceilings and observed `throttled_ms`.

- Verified-by: `manual:Phase 3 constrained-vs-performance ceiling benchmarks, coarse-boundary pacing accuracy, and wall-budget partial-coverage tests`

## Verification

- Architecture specification gate: `just check-spec` and `just scan-private`.
- Planned Phase 1–3 acceptance benchmarks (measured on both constrained
  512 MiB–1.6 GiB hosts and multi-core servers):
  - Simple predicate over resolved scalar slots: tens of nanoseconds or better,
    zero heap allocations on warmed paths.
  - Disabled compute rules: negligible OTLP ingestion latency/CPU regression.
  - Narrow-projection offline scan: approaches decompression + integrity
    verification throughput.
  - 100 overlapping live rules: cost scales with distinct predicates and
    reductions rather than rule count.
  - Long-horizon repeated SLO queries: reuse closed materialized intervals
    where valid.
  - Cardinality spike and incomplete-checkpoint restart: bounded RSS, explicit
    degradation, zero fabricated firing or recovery.
  - Constrained default ceiling vs `performance` profile: constrained run holds
    configured CPU/read-bandwidth caps without hot-path regression; unthrottled
    run saturates permitted threads and scan throughput.
