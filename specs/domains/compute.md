---
type: living
status: current
description: Define domain-neutral compute plans, bounded CEL profile, tiered execution, coverage algebra, resource ceilings, and replay parity.
---

# Bounded compute engine

### req-c7m3q8: Versioned structured plan and bounded CEL profile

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

### req-c7m4r2: Declarative typed field bindings and missing-value policies

Plans and rules support declarative `fields` bindings mapping telemetry paths
to typed CEL variables with explicit `missing` (`exclude`, `unknown`,
`default`) and `invalid` (`unknown`, `exclude`, `default`) policies, defaulting
required bindings to `unknown`. Missing or type-mismatched telemetry must never
be silently coerced to `0`, `false`, or success, and type drift counts must be
surfaced in result metadata.

- Verified-by: `manual:Phase 1 typed binding resolution, missing-policy, and type-drift tests`

### req-c7m5s6: Minimal orthogonal computation primitives

All alerting, monitoring, performance, and Layer-1 deterministic evaluation
workloads compose from seven generic primitives: `Project`, `Select`, `Key`,
`Reduce` (`count`, `count_if`, `sum`, `min`, `max`, `first`, `last`,
`histogram` with deterministic tie-breaking), `Window` (aligned windows,
offsets, multi-window comparisons), `Track` (bounded per-key finite automata
for `consecutive`, `without`, and `sequence`), and `Decide` (classifications,
assertions, and episode transitions).

- Verified-by: `manual:Phase 1–3 deterministic vector tests covering all seven primitive families`

### req-c7m6t9: Tiered zero-alloc execution, shared dispatch, and equivalence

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

### req-c7m7v3: Machine-readable LLM introspection and diagnostics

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

### req-c7m8w5: Coverage algebra and evidence-preserving envelopes

Every computed output carries independent `population` (`matched`, `valid`,
`excluded`, `unknown`), `coverage`, `reasons`, `sources_tried`, and `quality`
(`final`, `overflowed`, `approximate`) metadata. Incomplete acquisition,
invalid/missing required bindings, cardinality overflow, or dropped live
compute batches must degrade reported coverage or finality explicitly rather
than presenting partial evidence as complete.

- Verified-by: `manual:Phase 1–2 coverage propagation and degraded-evidence regression tests`

### req-c7m9x7: Bounded memory admission and type-specific overflow policies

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

### req-c7n2y4: Deterministic clocks, episode lifecycle, and replay parity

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

### req-c7n3z8: Pre-storage conditional span retention separation

Scalar span-retention predicates execute pre-storage over available span/batch
data and are modeled separately from post-admission replayable rules, making
discarded-attribute replay limitations explicit and avoiding unbounded
distributed tail-sampling buffers inside Clio.

- Verified-by: `manual:Phase 2 pre-storage span predicate tests and replay limitation diagnostics`

### req-c7n4k6: Configurable default performance ceilings and zero-hot-path pacing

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
