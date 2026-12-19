---
type: living
status: current
description: Define domain-neutral compute plans, bounded CEL profile, tiered execution, coverage algebra, resource ceilings, and replay parity.
---

# Bounded compute engine

### req-c7m3q8: Versioned structured plan and bounded CEL profile

Authoring uses versioned JSON and TOML plans (`PlanV1`, `RuleV1`) decoding into one Rust model and validated by JSON Schema 2020-12 referenced from OpenAPI 3.1. Scalar expressions conform strictly to a published bounded CEL profile (`cel-v1`) verified against the official CEL conformance suite:

- Allowed: booleans, signed integers, doubles, strings, bytes, timestamps, durations, standard arithmetic, conditionals, constant-key map access, and allowlisted pure functions.
- Rejected at compile time: unbounded comprehensions, dynamic attribute keys, dynamic regexes, recursion, user-defined functions, mutation, I/O, and ambient wall-clock calls.
- Logical error masking (`false && err == false`, `true || err == true`) and integer-division semantics match standard CEL; ratio-context integer division emits actionable lint `CEL_INTEGER_RATIO`.

- Verified-by: `test:rust/crates/vela-cel/tests/conformance.rs::upstream`
- Verified-by: `test:rust/crates/vela-cel/tests/conformance.rs::profile`
- Verified-by: `test:rust/crates/vela-cel/tests/conformance.rs::rejects`

### req-c7m4r2: Declarative typed field bindings and missing-value policies

Plans and rules support declarative `fields` bindings mapping telemetry paths to typed CEL variables with explicit `missing` (`exclude`, `unknown`, `default`) and `invalid` (`unknown`, `exclude`, `default`) policies, defaulting required bindings to `unknown`. Missing or type-mismatched telemetry must never be silently coerced to `0`, `false`, or success, and type drift counts must be surfaced in result metadata.

- Verified-by: `test:rust/crates/vela-cli/tests/compute.rs::typed_policies_and_reducers`
- Verified-by: `test:rust/crates/vela-cli/tests/compute.rs::joint_unknowns_and_raw_membership`

### req-c7m5s6: Minimal orthogonal computation primitives

Row-based workloads compose from seven generic primitives: `Project`, `Select`, `Key`, `Reduce` (`count`, `count_if`, `sum`, `min`, `max`, `first`, `last`, `histogram` with deterministic tie-breaking), `Window` (aligned windows, offsets, multi-window comparisons), `Track` (bounded per-key finite automata for `consecutive`, `without`, and `sequence`), and `Decide` (classifications, assertions, and episode transitions).

- Verified-by: `test:rust/crates/vela-cli/tests/compute.rs::typed_policies_and_reducers`
- Verified-by: `test:rust/crates/vela-cli/tests/compute.rs::track_patterns_virtual_clock_and_isolation`
- Verified-by: `test:rust/crates/vela-cli/tests/compute.rs::aligned_windows_and_combined_cohort_dependencies`

### req-c7m6t9: Tiered zero-alloc execution, shared dispatch, and equivalence

Physical execution separates Tier 0 index/metadata/Binary-Fuse pruning,
Tier 1 specialized typed predicates and vectorized `VLC1` columnar scans,
and Tier 2 compact slot-based register VM execution over reusable projected
`RowSlots` without constructing legacy `Row` or full `serde_json::Value`
trees for unreferenced fields:

- Warm scalar predicate evaluation performs zero heap allocations.
- On `VLC1` segments, read only columns referenced by the plan, evaluate
  predicates into selection vectors, and use per-block dense dict-code
  `GROUP BY` counters ONLY when `Engine::mergeable()`, predicates depend
  solely on pushed columns, all selected rows in the block share an
  identical window membership bitmap AND `Engine::ignores_time()` holds,
  grouping keys preserve exact missing/invalid semantics, and reducers are
  associative; otherwise feed ordered projected `RowSlots` preserving
  global group admission and overflow accounting.
- For pure `MetricPlanV1` `sum|count|avg|min|max` over `rate|increase|*_over_time`
  of a single `select` node (excluding subqueries, binary joins, histograms,
  and classic `le`-labeled counter buckets), fuse evaluation in bounded
  step batches in series-major order: verify post-rollup nameless label
  uniqueness (`METRIC_DUPLICATE`), preserve canonical reduction order,
  pre-admit accumulator memory, collect per-step evidence (including empty
  windows) and `[compute.limits]` charges, and emit only completed prefix
  steps (with `compute_budget_exceeded` on exhaustion) while preserving
  exact `req-p2e002` semantics.
- Live `vela serve` compiles active rules into a shared dispatch graph that
  extracts overlapping fields, evaluates shared predicates, and updates
  equivalent reductions once per record.
- Optimized execution must match reference execution on results, ordering,
  truncation, and coverage (`optimized_scan == reference_scan`), reporting
  every damaged read chunk/frame while trusting v7/v8 indexes without
  reading data chunks/frames.

- Verified-by: `test:rust/crates/vela-cel/tests/alloc.rs::both_tiers_are_allocation_free`
- Verified-by: `test:rust/crates/vela-cli/tests/live_alloc.rs::warmed_live_dispatch_does_not_allocate`
- Verified-by: `test:rust/crates/vela-cli/tests/compute.rs::projection_escapes_and_file_local_definitions`
- Verified-by: `test:rust/crates/vela-cli/tests/compute.rs::v5_full_payload_tag_and_pruning`
- Verified-by: `test:rust/crates/vela-cli/tests/compute.rs::catalog_ranges_cohorts_and_parallel_differential`
- Verified-by: `test:rust/crates/vela-fs/src/prefilter.rs::skipped_lines_never_match`
- Verified-by: `test:rust/crates/vela-fs/src/tests.rs::trust_reads_only_the_seal_trailer`

### req-c7m7v3: Machine-readable LLM introspection and diagnostics

Provide `vela schema --json`, `vela capabilities --json`, `vela plan
check|explain|run`, `vela rule check`, and `vela replay`. Compile and
validation diagnostics emit stable error codes, source spans, and concrete
repair suggestions. `vela schema` reports observed field paths, type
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

- Verified-by: `test:rust/crates/vela-cli/tests/compute.rs::data_dir_streaming_compute`
- Verified-by: `test:rust/crates/vela-cli/tests/compute.rs::data_dir_query_and_sources`
- Verified-by: `test:rust/crates/vela-cli/tests/compute.rs::source_filters_events_and_schema`
- Verified-by: `test:rust/crates/vela-cli/tests/compute.rs::discover_and_run`
- Verified-by: `test:rust/crates/vela-cli/tests/compute.rs::structural_event_and_resource_precedence`
- Verified-by: `test:rust/crates/vela-cli/tests/compute.rs::pilot_ergonomics_kebab_range_replay_dir_and_schema`

### req-c7m8w5: Coverage algebra and evidence-preserving envelopes

Every computed output carries independent `population` (`matched`, `valid`,
`excluded`, `unknown`), `coverage`, `reasons`, `sources_tried`, and `quality`
(`final`, `overflowed`, `approximate`) metadata. Incomplete acquisition,
invalid/missing required bindings, cardinality overflow, or dropped live
compute batches must degrade reported coverage or finality explicitly rather
than presenting partial evidence as complete.

- Verified-by: `test:rust/crates/vela-cli/tests/compute.rs::predicate_gaps_only_degrade_affected_windows`
- Verified-by: `test:rust/crates/vela-cli/tests/compute.rs::metric_temporality_and_queue_loss`
- Verified-by: `test:rust/crates/vela-cli/tests/compute.rs::pilot_replay_dir_isolated_and_unrecognized_extra_logs_partial`

### req-c7m9x7: Bounded memory admission and type-specific overflow policies

Live and offline compute enforce compile-time admission checks and runtime hard
caps on global memory, per-rule state, groups, buckets, key lengths, and
per-record evaluation work so cardinality spikes never exhaust host memory or
block local OTLP ingress:

- Row aggregate dimension overflow folds into an explicit overflow bucket with
  deterministic admission order across parallel scans. `plan run --data-dir`
  and `schema --data-dir` scan both `<data_dir>/logs/` and `<data_dir>/traces/`
  streams (honoring explicit signal filters when supplied) so trace plans cover
  all retained spans.
- `Track` correlation state must never merge distinct correlation keys into an
  overflow bucket; excess keys are rejected or evicted with explicit
  evidence-loss accounting.
- For metric plans narrow candidate WAL frames by time range and exact label
  selectors (`select_wal`) before charging `max_scanned_samples` and
  `max_decoded_bytes` (in both range/instant queries and `visit_diagnostic`),
  exclude out-of-range WAL frames from sample counts, and estimate candidate
  series × inclusive steps per node under `[compute.limits]` before sample
  reads. Include subquery expansion, join output, lookbehind, sample counts and
  working bytes calibrated to actual per-sample memory overhead so single-series
  and aggregated range queries over multi-thousand-series stores admit cleanly
  within default budgets while genuinely unbounded queries still fail closed.
  Reject unknown, overflowing or over-limit bounds with code, span, estimate,
  limit and repair (narrow selector, shorten window or increase step). Bound
  syntax bytes, depth, nodes, regex work, series, samples and steps. Enforce
  actual costs and existing pacing at runtime. Stop with partial coverage and
  `compute_budget_exceeded` on exhaustion. Never fold metric identities.
- Active firing episodes preserve admitted identities under pressure.

- Verified-by: `test:rust/crates/vela-cli/tests/compute.rs::deterministic_bounded_groups`
- Verified-by: `test:rust/crates/vela-cli/tests/compute.rs::shared_multiwindow_and_overflow_preserve_firing`
- Verified-by: `test:rust/crates/vela-cli/tests/compute.rs::track_patterns_virtual_clock_and_isolation`
- Verified-by: `test:rust/crates/vela-promql/tests/operators.rs::cost_dimensions_and_runtime_exhaustion`
- Verified-by: `test:rust/crates/vela-fs/src/raw/tests.rs::metric_admission_precedes_decode_while_owner_is_live`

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

Metric `RuleV1` feeds each labelled result to the same `Decide` machine.
Recompute from a pinned snapshot in receive-time then write-sequence
order, evaluating event-time windows with only evidence visible by each
tick. Process arrivals tied with a tick before that tick. Replay silence,
late arrivals and restart gaps under the same live lateness policy.
Decision replay reads durable recorded transitions without re-evaluation
or fallback. Report missing history explicitly in either mode.

Recompute accepts readable signal directories owned by another user and
rejects symlinks, non-directories, and inaccessible paths. Log and span
replay counts in-time exclusions without buffering them. It sorts projected
matches and timestamped gap and unknown markers in receive order. Clock
advancement must preserve every tick across excluded inputs, including
during long periods without a match.

- Verified-by: `test:rust/crates/vela-cli/tests/compute.rs::hysteresis_restart_loss_and_cooldown`
- Verified-by: `test:rust/crates/vela-cli/tests/compute.rs::silence_skew_lateness_and_limits`
- Verified-by: `test:rust/crates/vela-cli/tests/compute.rs::rule_check_and_recompute_match_virtual_clock`
- Verified-by: `test:rust/crates/vela-cli/tests/compute.rs::durable_decisions_are_read_without_signal_history`
- Verified-by: `test:rust/crates/vela-cli/tests/compute.rs::pilot_ergonomics_kebab_range_replay_dir_and_schema`
- Verified-by: `test:rust/crates/vela-cli/tests/compute.rs::pilot_replay_dir_isolated_and_unrecognized_extra_logs_partial`
- Verified-by: `test:rust/crates/vela-cli/tests/compute.rs::replay_read_only_directory_and_invalid_paths`
- Verified-by: `test:rust/crates/vela-cli/tests/compute.rs::replay_select_preserves_clock_gaps_and_intervals`
- Verified-by: `test:rust/crates/vela-cli/tests/compute.rs::metric_receive_order_and_episode_oracle`
- Verified-by: `test:rust/crates/vela-cli/tests/compute.rs::metric_journal_live_restart_and_recompute`
- Verified-by: `test:rust/crates/vela-cli/tests/compute.rs::metric_restart_warms_before_resolution`
- Verified-by: `test:rust/crates/vela-cli/tests/compute.rs::metric_expected_keys_require_verified_membership`

### req-c7n3z8: Pre-storage conditional span retention separation

Scalar span-retention predicates execute pre-storage over available span/batch
data and are modeled separately from post-admission replayable rules, making
discarded-attribute replay limitations explicit and avoiding unbounded
distributed tail-sampling buffers inside Vela.

- Verified-by: `test:rust/crates/vela-cli/tests/compute.rs::pre_storage_span_filter_and_replay_limit`

### req-c7n4k6: Configurable default performance ceilings and zero-hot-path pacing

Compute execution supports configurable performance ceilings in `vela.toml`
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
- `vela capabilities`, `plan explain`, and execution results report active
  ceilings and observed `throttled_ms`.

- Verified-by: `test:rust/crates/vela-cli/tests/compute.rs::source_byte_budget_and_truncation`
- Verified-by: `test:rust/crates/vela-cli/tests/compute.rs::profiles_wall_sources_and_decision_history`

### req-p2e001: Typed metric plans and strict frontend

Accept versioned JSON/TOML `MetricPlanV1` and lower the same published
subset through a hand-written `vela-promql` parser with zero proc-macros.
Validate an acyclic typed DAG over `Scalar`, `InstantVector<T>`,
`RangeVector<T>`, `Histogram` and canonical `LabelSet`. Reject unknown
syntax, cycles, unsafe regexes and invalid types before evaluation with
stable code, span and suggested repair. Expose check, explain and run.

Support instant and inclusive range evaluation at `from + n * step <= to`,
positive steps, bounded lookback, latest non-stale instant selection
(last sequence wins ties), left-open right-closed range selectors and
nested `[d:s]` subqueries on epoch-aligned positive steps. The required operators follow.

- Exact, negative and anchored regex label matchers, `label_replace`,
  `label_join`, scalar/vector arithmetic, comparisons filtering by default
  or returning 0/1 with `bool`, and `and`, `or`, `unless` by membership.
- Match labels excluding metric name by default. Support `on`, `ignoring`,
  `group_left` and `group_right`. Require uniqueness on the one side,
  reject ambiguous arithmetic/comparison joins and duplicate output keys.
  Permit many-to-many membership only for set operations.
- `by` and `without` grouping, `sum`, `count`, `avg`, `min`, `max`, `topk`,
  `bottomk`, `quantile`, population `stddev` and `stdvar`. Break rank ties
  by canonical labels. Support `sum_over_time`, `count_over_time`,
  `avg_over_time`, `min_over_time`, `max_over_time`, `last_over_time`,
  `present_over_time`, `quantile_over_time`, `stddev_over_time` and
  `stdvar_over_time` with equal observation weights.
- Verified-by: `test:rust/crates/vela-promql/tests/operators.rs::loading_does_not_depend_on_shared_series`
- Verified-by: `test:rust/crates/vela-promql/tests/operators.rs::strict_syntax_types_and_arity`
- Verified-by: `test:rust/crates/vela-promql/tests/operators.rs::grouping_membership_matching_and_labels`
- Verified-by: `test:rust/crates/vela-promql/tests/operators.rs::gauge_rollups_and_grids`

### req-p2e002: Observed counter and distribution semantics

For cumulative counters in `(start,end]` include the latest predecessor
at or before start within bounded lookbehind. Sum observed increments,
adding the new value on a decrease or confirmed counter restart. Compute integer differences and totals
in checked wide arithmetic before conversion. `increase` returns that
sum and `rate` divides by actual elapsed seconds, without extrapolation
(VictoriaMetrics-aligned). Require two distinct usable times. Collapse
equal-time ties by last sequence for evaluation. Never bridge stale
boundaries. Report lost predecessors and arithmetic overflow explicitly.
Count value transitions with `changes` and counter restarts with `resets`.
Use least-squares gauge regression over actual timestamps for
`predict_linear`, requiring two distinct times.

Support `histogram_quantile` over classic cumulative bucket vectors,
assembled explicit and exponential histograms, including per-bucket
counter rates before aggregation. Detect a reset across the distribution
before differencing. Use linear interpolation for finite explicit and
zero buckets and logarithmic interpolation for signed exponential
buckets away from zero. Cap a classic final infinite bucket at its
finite lower bound. Empty or incompatible distributions yield no estimate
with a reason. Never silently discard incompatible contributions.
- Verified-by: `test:rust/crates/vela-promql/tests/operators.rs::brute_force_observations_and_grids_v1`
- Verified-by: `test:rust/crates/vela-promql/tests/operators.rs::brute_force_distributions_and_host_signals_v1`
- Verified-by: `test:rust/crates/vela-promql/tests/operators.rs::distributions_and_schema_changes`
- Verified-by: `test:rust/crates/vela-promql/tests/operators.rs::classic_reset_is_shared_before_aggregation`

### req-p2e003: Evidence-aware absence

Propagate `Coverage`, population, quality, reasons and `sources_tried`
through each step, join, reduction and decision, including empty results.
Union relevant dependency gaps including lookbehind and both operands
of set differences. Report partial for known loss, unverified for
unproven completeness and unavailable when no source answers. Preserve
unaffected windows. `absent` and `absent_over_time` yield 1 only for
verified empty selections covering all expected targets and relevant
ticks. A complete scrape can prove disappearance. A stale marker alone,
push silence or failed scrape cannot. Unknown evidence cannot advance
pending or clearing timers or resolve a firing episode.
- Verified-by: `test:rust/crates/vela-promql/tests/operators.rs::absence_needs_complete_ticks`
- Verified-by: `test:rust/crates/vela-promql/tests/operators.rs::stale_push_and_dependency_gaps_do_not_prove_absence`
- Verified-by: `test:rust/crates/vela-promql/tests/operators.rs::captured_pressure_and_gap_oracle_v1`
- Verified-by: `test:rust/crates/vela-cli/tests/compute.rs::metric_expected_keys_require_verified_membership`
