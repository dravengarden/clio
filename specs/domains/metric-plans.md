---
type: living
status: current
description: Define typed metric plans, observed counter and distribution semantics, and evidence-aware absence.
---

# Metric plans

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
boundaries, also not between the ticks of a subquery. Report lost predecessors and arithmetic overflow explicitly.
Count value transitions with `changes` and counter restarts with `resets`.
Use least-squares gauge regression over actual timestamps for
`predict_linear`, requiring two distinct times. A NaN is the minimum or
maximum only of nothing but NaN, comes last in `topk` and `bottomk`, and
stays NaN in `clamp`.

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
- Verified-by: `test:rust/crates/vela-promql/tests/operators.rs::counters_of_a_subquery_do_not_bridge_what_ended`
- Verified-by: `test:rust/crates/vela-promql/tests/operators.rs::histograms_without_buckets_keep_their_counts`
- Verified-by: `test:rust/crates/vela-promql/tests/operators.rs::the_highest_quantile_is_in_the_last_bucket`
- Verified-by: `test:rust/crates/vela-promql/tests/operators.rs::the_highest_quantile_survives_the_rounding_of_counts`
- Verified-by: `test:rust/crates/vela-promql/tests/operators.rs::a_nan_is_neither_the_least_nor_the_greatest`
- Verified-by: `test:rust/crates/vela-compute/src/metric/eval/fused.rs::the_answer_is_that_of_the_general_evaluation`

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
- Verified-by: `test:rust/crates/vela-promql/tests/operators.rs::a_scrape_only_proves_the_absence_of_what_it_could_bring`
- Verified-by: `test:rust/crates/vela-promql/tests/operators.rs::stale_push_and_dependency_gaps_do_not_prove_absence`
- Verified-by: `test:rust/crates/vela-promql/tests/operators.rs::captured_pressure_and_gap_oracle_v1`
- Verified-by: `test:rust/crates/vela-cli/tests/compute.rs::metric_expected_keys_require_verified_membership`
