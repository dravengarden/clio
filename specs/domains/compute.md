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

- Verified-by: `test:rust/crates/clio-cel/tests/conformance.rs::upstream`
- Verified-by: `test:rust/crates/clio-cel/tests/conformance.rs::profile`
- Verified-by: `test:rust/crates/clio-cel/tests/conformance.rs::rejects`

### req-c7m4r2: Declarative typed field bindings and missing-value policies

Plans and rules support declarative `fields` bindings mapping telemetry paths
to typed CEL variables with explicit `missing` (`exclude`, `unknown`,
`default`) and `invalid` (`unknown`, `exclude`, `default`) policies, defaulting
required bindings to `unknown`. Missing or type-mismatched telemetry must never
be silently coerced to `0`, `false`, or success, and type drift counts must be
surfaced in result metadata.

- Verified-by: `test:rust/crates/clio-cli/tests/compute.rs::typed_policies_and_reducers`
- Verified-by: `test:rust/crates/clio-cli/tests/compute.rs::joint_unknowns_and_raw_membership`

### req-c7m5s6: Minimal orthogonal computation primitives

All alerting, monitoring, performance, and Layer-1 deterministic evaluation
workloads compose from seven generic primitives: `Project`, `Select`, `Key`,
`Reduce` (`count`, `count_if`, `sum`, `min`, `max`, `first`, `last`,
`histogram` with deterministic tie-breaking), `Window` (aligned windows,
offsets, multi-window comparisons), `Track` (bounded per-key finite automata
for `consecutive`, `without`, and `sequence`), and `Decide` (classifications,
assertions, and episode transitions).

- Verified-by: `test:rust/crates/clio-cli/tests/compute.rs::typed_policies_and_reducers`
- Verified-by: `test:rust/crates/clio-cli/tests/compute.rs::track_patterns_virtual_clock_and_isolation`
- Verified-by: `test:rust/crates/clio-cli/tests/compute.rs::aligned_windows_and_combined_cohort_dependencies`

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

- Verified-by: `test:rust/crates/clio-cel/tests/alloc.rs::both_tiers_are_allocation_free`
- Verified-by: `test:rust/crates/clio-cli/tests/live_alloc.rs::warmed_live_dispatch_does_not_allocate`
- Verified-by: `test:rust/crates/clio-cli/tests/compute.rs::projection_escapes_and_file_local_definitions`
- Verified-by: `test:rust/crates/clio-cli/tests/compute.rs::v5_full_payload_tag_and_pruning`
- Verified-by: `test:rust/crates/clio-cli/tests/compute.rs::catalog_ranges_cohorts_and_parallel_differential`

### req-c7m7v3: Machine-readable LLM introspection and diagnostics

Provide `clio schema --json`, `clio capabilities --json`, `clio plan
check|explain|run`, `clio rule check`, and `clio replay`. Compile and
validation diagnostics emit stable error codes, source spans, and concrete
repair suggestions. `clio schema` reports observed field paths, type
distributions, missing counts, bounded cardinality estimates, and suggested
`fields` bindings; raw values of arbitrary attributes are omitted by default,
while bounded top-N values for strictly structural low-cardinality metadata
fields (`service`, `event_name`, `level`) are emitted when obtainable without
extra full-scan overhead. Schema discovery and plan execution accept inclusive
`--from` and `--to` bounds, `--service`, `--contains` and minimum `--level`.
Directory scans retain structural event names. With `--sources`, both commands
pass explicit filters to the paced source chain in fanout or fallback mode
and expose the compatibility row code as `event_name`. A plan binding this
field reports missing codes when encountered in the sample.

With `--data-dir`, schema discovery and plan execution stream all discovered
log streams through a shared catalog or reduction state under one set of
compute limits. The source-chain row cap does not apply. Preserve structural
event names, report child gaps as partial and keep empty collections complete.

- Verified-by: `test:rust/crates/clio-cli/tests/compute.rs::data_dir_streaming_compute`
- Verified-by: `test:rust/crates/clio-cli/tests/compute.rs::data_dir_query_and_sources`
- Verified-by: `test:rust/crates/clio-cli/tests/compute.rs::source_filters_events_and_schema`
- Verified-by: `test:rust/crates/clio-cli/tests/compute.rs::discover_and_run`
- Verified-by: `test:rust/crates/clio-cli/tests/compute.rs::structural_event_and_resource_precedence`
- Verified-by: `test:rust/crates/clio-cli/tests/compute.rs::pilot_ergonomics_kebab_range_replay_dir_and_schema`

### req-c7m8w5: Coverage algebra and evidence-preserving envelopes

Every computed output carries independent `population` (`matched`, `valid`,
`excluded`, `unknown`), `coverage`, `reasons`, `sources_tried`, and `quality`
(`final`, `overflowed`, `approximate`) metadata. Incomplete acquisition,
invalid/missing required bindings, cardinality overflow, or dropped live
compute batches must degrade reported coverage or finality explicitly rather
than presenting partial evidence as complete.

- Verified-by: `test:rust/crates/clio-cli/tests/compute.rs::victoria_schema_pushes_filters_and_preserves_unverified_coverage`
- Verified-by: `test:rust/crates/clio-cli/tests/compute.rs::predicate_gaps_only_degrade_affected_windows`
- Verified-by: `test:rust/crates/clio-cli/tests/compute.rs::metric_temporality_and_queue_loss`
- Verified-by: `test:rust/crates/clio-cli/tests/compute.rs::pilot_replay_dir_isolated_and_unrecognized_extra_logs_partial`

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

- Verified-by: `test:rust/crates/clio-cli/tests/compute.rs::deterministic_bounded_groups`
- Verified-by: `test:rust/crates/clio-cli/tests/compute.rs::shared_multiwindow_and_overflow_preserve_firing`
- Verified-by: `test:rust/crates/clio-cli/tests/compute.rs::track_patterns_virtual_clock_and_isolation`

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

Recompute accepts readable signal directories owned by another user and
rejects symlinks, non-directories, and inaccessible paths. Log and span
replay counts in-time exclusions without buffering them. It sorts projected
matches and timestamped gap and unknown markers in receive order. Clock
advancement must preserve every tick across excluded inputs, including
during long periods without a match.

- Verified-by: `test:rust/crates/clio-cli/tests/compute.rs::hysteresis_restart_loss_and_cooldown`
- Verified-by: `test:rust/crates/clio-cli/tests/compute.rs::silence_skew_lateness_and_limits`
- Verified-by: `test:rust/crates/clio-cli/tests/compute.rs::rule_check_and_recompute_match_virtual_clock`
- Verified-by: `test:rust/crates/clio-cli/tests/compute.rs::durable_decisions_are_read_without_signal_history`
- Verified-by: `test:rust/crates/clio-cli/tests/compute.rs::pilot_ergonomics_kebab_range_replay_dir_and_schema`
- Verified-by: `test:rust/crates/clio-cli/tests/compute.rs::pilot_replay_dir_isolated_and_unrecognized_extra_logs_partial`
- Verified-by: `test:rust/crates/clio-cli/tests/compute.rs::replay_read_only_directory_and_invalid_paths`
- Verified-by: `test:rust/crates/clio-cli/tests/compute.rs::replay_select_preserves_clock_gaps_and_intervals`

### req-c7n3z8: Pre-storage conditional span retention separation

Scalar span-retention predicates execute pre-storage over available span/batch
data and are modeled separately from post-admission replayable rules, making
discarded-attribute replay limitations explicit and avoiding unbounded
distributed tail-sampling buffers inside Clio.

- Verified-by: `test:rust/crates/clio-cli/tests/compute.rs::pre_storage_span_filter_and_replay_limit`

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

- Verified-by: `test:rust/crates/clio-cli/tests/compute.rs::source_byte_budget_and_truncation`
- Verified-by: `test:rust/crates/clio-cli/tests/compute.rs::profiles_wall_sources_and_decision_history`
- Verified-by: `test:rust/crates/clio-sources/src/lib.rs::fanout_reclaims_budget_and_truncates_victoria_response_cleanly`
