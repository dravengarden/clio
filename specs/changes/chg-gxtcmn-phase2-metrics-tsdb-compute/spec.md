# Phase 2 raw metrics, Prometheus acquisition and metric computation

## Context

Draft only. Minute aggregates discard sample spacing, stale boundaries
and resets needed to diagnose exhaustion, transitions and saturation.
Use the designs in [ADR-0005](../../decisions/adr-0005-pull-acquisition-and-privilege-separation.md),
[ADR-0006](../../decisions/adr-0006-raw-timeseries-sample-store.md) and
[ADR-0007](../../decisions/adr-0007-metric-compute-ir-and-semantics.md).
This proposal leaves their recorded status unchanged.

## Options & Trade-offs

Raw blocks cost disk and group sync adds acknowledgment latency.
They preserve exact observations for offline computation. Dual writes
would complicate recovery and risk counting a delta twice. Pulling in
serve would combine network and storage privileges. A strict subset
keeps the parser small but requires explicit errors for unsupported
PromQL and documented differences in counter semantics.

## Decision & Invariants

Keep one binary, independent pull and serve units, one owner per store,
lock-free diagnostics and isolated opt-in remote queues. Preserve standard
OTLP and local acceptance independent of export. Keep modified requirements
in place. Place additions as follows.

| Living Spec | Added requirements |
| --- | --- |
| specs/architecture/system.md | req-p2a001 |
| specs/domains/metrics.md | req-p2b001, req-p2b002, req-p2b003 |
| specs/domains/otlp.md | req-p2d001 |
| specs/domains/compute.md | req-p2e001, req-p2e002, req-p2e003 |

## Migration / Compatibility

Upgrade readers and serve before enabling scrapes. Switch new OTLP
writes to a versioned raw root at a recorded cutover. Keep historical
60-second OTLP files readable until expiry and preserve log-derived
interval widths, replacement and overflow behavior. Expose both sources
separately across cutover. Mark requests for unavailable raw history
partial. Never infer samples from aggregates. On downgrade stop pull,
drain and sync serve, preserve raw files for a compatible reader, remove
new options and record the discontinuity before resuming interval writes.

## Implementation Plan

Execute only after approval. Each wave adds its fixtures before the
next consumes its interface. Existing test anchors cover regression
behavior only. Extend or replace them with automated checks for each
new obligation before closing the change.

1. **W1** Implement raw storage, recovery, admission, codecs, cumulative
   and histogram ingest. Gate on legacy reads, round trips and crash tests.
   Update [OpenAPI](../../../spec/openapi.yaml) and deterministic vectors.
2. **W2** Add the scrape adapter, strict pull preflight and durable target
   evidence. Gate on socket-only integration, failure and restart tests.
3. **W3** Register `rust/crates/clio-promql/**` under compute in
   `specs/vasco-spec.ts`. Ship typed plans, parser, limits, queries and
   diagnostics together with schemas, capabilities and operator fixtures.
4. **W4** Connect metric rules and replay. Run all differential, fault
   and sizing gates below. Reconcile examples, integration guidance,
   agent skill, system overview, crate list and obsolete rejection notes.
   Require full repository and release checks before rollout.

## Delta

### MODIFIED req-r3m8vk @ sha256:5ef714d7a6ce: Local storage ownership

The server's stream manager controls per-service stores under the log and
trace roots, metric intervals and a separate raw sample store. `clio-fs` owns segmented
file I/O, rotation, compression, retention and read-side scans. A stream has
one writer at a time; explicit maintenance or ingestion must acquire
ownership too. Readers do not acquire the writer lock.
Apply reader-group and safe publication rules to raw evidence too.

- Verified-by: `test:rust/crates/clio-fs/src/tests.rs::second_owner_is_refused_and_maintain_reports_busy`
- Verified-by: `test:rust/crates/clio-fs/src/tests.rs::records_are_readable_before_and_after_compression_exactly_once`

### MODIFIED req-c7m2p4 @ sha256:d79fc3d2bd93: Domain-neutral compute boundary and crate separation

Clio owns generic telemetry computation primitives only and must not introduce
product-specific rule types or business KPIs into its public schema. Execution
lives in `clio-compute` (pure deterministic kernel depending primarily on
`clio-core` with virtual-clock testability) and expression compilation lives in
`clio-cel` for row expressions and `clio-promql` for metrics, keeping parsing
dependencies isolated from runtime execution and preserving lock-free offline
diagnostics and isolated collector queues.

- Verified-by: `check:check-spec`
- Verified-by: `test:rust/crates/clio-cli/tests/compute.rs::published_examples_and_materialized_stale`

### MODIFIED req-b20004 @ sha256:529fd590b11c: Collector metric ingest

Store admitted OTLP gauges, delta and cumulative sums and both histogram
kinds as individual raw samples. Retain start, event and receive times,
monotonicity, temporality, flags and exact signed `i64` or double type.
Reject expired samples before allocation, future skew over five minutes
and fan-out beyond 128 service/time partitions per request. Preserve
explicit staleness separately from zero and numeric NaN. Keep existing
explicit and exponential validation limits. Cut chunks on explicit
schema, exponential scale or zero-threshold change. Preserve signed
bucket regions, zero count, optional fields and exact counts.

- Verified-by: manual:Round-trip adjacent integers above 2^53, signed extremes, stale points and schema changes through seal and restart. Exercise all three admission boundaries.

### MODIFIED req-b20005 @ sha256:07a68305a523: Collector loss and replay

Persist bounded OTLP rejection counts by cause, affected source and
time range for offline coverage, including decode and late losses.
Coalesce ranges conservatively under pressure. If loss recording fails,
fail closed and flag uncertain coverage on recovery. The loss
ledger applies only to OTLP jobs, not independent log-derived emitters. A
visible delta makes whole-request retries unsafe (ADR-0003). Interval
gauges use latest timestamp with deterministic numeric tie-breaking. Storage sequence identity cannot deduplicate producer retries.

- Verified-by: `test:rust/crates/clio-server/src/store_manager.rs::decode_rejects_mark_metric_interval_partial_and_legacy_v1_normalizes`
- Verified-by: `test:rust/crates/clio-fs/src/tests.rs::round8_reopen_len_sidecar_halted_unreadable_compaction_and_metrics_loss_isolation`
- Verified-by: `test:rust/crates/clio-server/src/store_manager.rs::round16_gauge_equal_ts_commutativity_corrupt_otlp_job_and_dormant_zst_reconcile`

### MODIFIED req-b20008 @ sha256:801d6f5c7df3: Offline metric coverage

For interval queries read only intervals fully contained in the requested
window without taking an owner lock. Report missing, stale, partial or invalid intervals separately from complete
intervals, including applicable loss-ledger or interval metadata failures. Available
points from incomplete intervals are still useful, but do not imply complete coverage.

- Verified-by: `test:rust/crates/clio-fs/src/tests.rs::missing_or_weaker_inputs_never_replace_stored_intervals`
- Verified-by: `test:rust/crates/clio-server/src/store_manager.rs::decode_rejects_mark_metric_interval_partial_and_legacy_v1_normalizes`

### MODIFIED req-b20009 @ sha256:3078b24fe683: Aggregation identity and precision

For interval aggregation partition by emitter (unless explicitly
combining emitters), metric name, value kind, point attributes, stream metadata and histogram compatibility key (zero threshold
or explicit bounds hash). Add delta sums, choose latest gauges with deterministic
equal-time ties, and merge compatible histograms. Report lossy numeric accumulation or
unmerged histogram contributions as incomplete rather than silently claiming exact
aggregation.

- Verified-by: `test:rust/crates/clio-fs/src/tests.rs::offline_metric_aggregation_marks_precision_loss_as_partial`
- Verified-by: `test:rust/crates/clio-server/src/store_manager.rs::round16_gauge_equal_ts_commutativity_corrupt_otlp_job_and_dormant_zst_reconcile`

### MODIFIED req-k9v2m6 @ sha256:3cfdc846c623: Signals

Decode logs into records with resource/scope definitions. Metrics decode
gauges and delta or cumulative sums, explicit and exponential histograms
to raw samples in both encodings. Preserve integer precision and
`NO_RECORDED_VALUE` as a stale marker. Reject missing or invalid required
temporality per point and identify supported kinds in diagnostics.
Unsupported summaries are rejected. Trace spans preserve
correlation IDs, with retention controlled by trace mode: off, errors_slow,
summary or full. Off (default) discards by policy; errors_slow keeps
error/slow spans and roots of qualifying traces within the request.
Summary storage omits full span detail and full mode retains events and links.

- Verified-by: `test:rust/crates/clio-otlp/src/tests.rs::round_trips_logs_and_metrics_protobuf_preserving_types`
- Verified-by: `test:rust/crates/clio-otlp/src/tests.rs::json_summary_rejected_and_malformed_datapoints_fail`
- Verified-by: `test:rust/crates/clio-otlp/src/tests.rs::decodes_traces_json_preserving_events_links_in_full_mode`

### MODIFIED req-7m3q6v @ sha256:8f703944ee33: Acknowledge local outcomes

Successful requests return HTTP 200 (empty Protobuf response or JSON
object). Intentional trace-policy drops are counted separately from
rejections. Partial success returns HTTP 200 with signal-specific rejected
counts and error message, including decode and ingest rejections; JSON
int64 counts are decimal strings. A partial success is not a request to
retry the batch. If a storage durability failure occurs after an update
has become visible, the explicit nonretryable storage failure path returns
500 INTERNAL rather than retryable 503, avoiding replay of committed metric
deltas. This is not an exactly-once guarantee or per-request fsync guarantee.

For raw metrics wait for durable committed prefix publication before
acknowledging accepted points. Allow bounded group sync. Classify
uncertain publication as nonretryable. Keep log sync proof separate.

For a fully accepted single-stream log batch on the pull socket return
an additive `Clio-Log-Position` HTTP header carrying stream, epoch,
generation and exclusive end byte. Bind it to that append under writer
serialization. Preserve standard response bodies. Withhold receipts on
overflow routing, partial success, rejection or uncertain append.

Expose per-stream `synced_through` positions in GET `/stats` under
`storage`, bounded by stream admission and without journal contents.
A puller or fetcher may advance a checkpoint or retire an upstream
object only after full acceptance and a matching stream and epoch
watermark at or beyond every associated receipt. Missing, malformed,
stale or incomparable proof blocks retirement. Poll with bounded
backoff and deadline. Neither HTTP 200 alone nor remote delivery proves
sync. Retention can still expire previously durable data.

- Verified-by: manual:Interleave two producers, delay sync, restart the writer and verify that partial replies and unrelated positions never release upstream data.
- Verified-by: `test:rust/crates/clio-server/src/server.rs::round14_empty_logs_json_string_partial_success_and_decode_drop_stats`
- Verified-by: `test:rust/crates/clio-server/src/server.rs::pull_unix_socket_emits_log_position_receipt_and_stats_synced_through`
- Verified-by: `test:rust/crates/clio-server/src/server.rs::log_sync_receipt_vector_matches_openapi_and_parser`
- Verified-by: `test:rust/crates/clio-server/src/store_manager.rs::stream_sync_position_validates_deserialization_and_covers`
- Verified-by: `test:rust/crates/clio-cli/src/pull/transport.rs::ambiguous_http_responses_never_confirm_acceptance`

### MODIFIED req-b20028 @ sha256:2b69a7b2bc25: Storage and signals defaults

Default data directory is /var/lib/clio, global maximum 2 GiB and maximum streams 64.
Logs and metrics are enabled by default. Logs retain 72 hours with 512 MiB per-stream
cap, 8 MiB segments and one-hour rotation. Metrics retain seven days with 256 MiB cap.
Traces default to off, with 1,000 ms slow threshold, 24-hour age and 128 MiB per-stream
cap.

Include raw WAL, blocks, indexes, loss metadata and compaction headroom
in metric and global byte limits. Validate finite positive caps for
active series, unique labels, resident bytes, overlap chunks and late
window plus a block width of 1–2 hours. Reject inconsistent budgets.
Require explicit sizing for 30 days. Surface early eviction as a gap.

- Verified-by: manual:Check defaults, invalid widths and ceilings, then force byte eviction before age expiry.

### MODIFIED req-c7m5s6 @ sha256:90a58966a7c3: Minimal orthogonal computation primitives

Row-based workloads compose from seven generic primitives: `Project`, `Select`, `Key`,
`Reduce` (`count`, `count_if`, `sum`, `min`, `max`, `first`, `last`,
`histogram` with deterministic tie-breaking), `Window` (aligned windows,
offsets, multi-window comparisons), `Track` (bounded per-key finite automata
for `consecutive`, `without`, and `sequence`), and `Decide` (classifications,
assertions, and episode transitions).

- Verified-by: `test:rust/crates/clio-cli/tests/compute.rs::typed_policies_and_reducers`
- Verified-by: `test:rust/crates/clio-cli/tests/compute.rs::track_patterns_virtual_clock_and_isolation`
- Verified-by: `test:rust/crates/clio-cli/tests/compute.rs::aligned_windows_and_combined_cohort_dependencies`

### MODIFIED req-c7m9x7 @ sha256:616bf15b83f0: Bounded memory admission and type-specific overflow policies

Live and offline compute enforce compile-time admission checks and runtime hard
caps on global memory, per-rule state, groups, buckets, key lengths, and
per-record evaluation work so cardinality spikes never exhaust host memory or
block local OTLP ingress:

- Row aggregate dimension overflow folds into an explicit overflow bucket with
  deterministic admission order across parallel scans.
- `Track` correlation state must never merge distinct correlation keys into an
  overflow bucket; excess keys are rejected or evicted with explicit
  evidence-loss accounting.
- For metric plans estimate candidate series × inclusive steps per node
  under `[compute.limits]` before sample reads. Include subquery expansion,
  join output, lookbehind, sample counts and working bytes. Reject unknown,
  overflowing or over-limit bounds with code, span, estimate, limit and
  repair (narrow selector, shorten window or increase step). Bound syntax
  bytes, depth, nodes, regex work, series, samples and steps. Enforce
  actual costs and existing pacing at runtime. Stop with partial coverage
  and `compute_budget_exceeded` on exhaustion. Never fold metric identities.
- Active firing episodes preserve admitted identities under pressure.

- Verified-by: `test:rust/crates/clio-cli/tests/compute.rs::deterministic_bounded_groups`
- Verified-by: `test:rust/crates/clio-cli/tests/compute.rs::shared_multiwindow_and_overflow_preserve_firing`
- Verified-by: `test:rust/crates/clio-cli/tests/compute.rs::track_patterns_virtual_clock_and_isolation`

### MODIFIED req-c7n2y4 @ sha256:5dd8e0f63473: Deterministic clocks, episode lifecycle, and replay parity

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

- Verified-by: `test:rust/crates/clio-cli/tests/compute.rs::hysteresis_restart_loss_and_cooldown`
- Verified-by: `test:rust/crates/clio-cli/tests/compute.rs::silence_skew_lateness_and_limits`
- Verified-by: `test:rust/crates/clio-cli/tests/compute.rs::rule_check_and_recompute_match_virtual_clock`
- Verified-by: `test:rust/crates/clio-cli/tests/compute.rs::durable_decisions_are_read_without_signal_history`
- Verified-by: `test:rust/crates/clio-cli/tests/compute.rs::pilot_ergonomics_kebab_range_replay_dir_and_schema`
- Verified-by: `test:rust/crates/clio-cli/tests/compute.rs::pilot_replay_dir_isolated_and_unrecognized_extra_logs_partial`
- Verified-by: `test:rust/crates/clio-cli/tests/compute.rs::replay_read_only_directory_and_invalid_paths`
- Verified-by: `test:rust/crates/clio-cli/tests/compute.rs::replay_select_preserves_clock_gaps_and_intervals`

### ADDED req-p2a001: Bounded Prometheus acquisition

Run opt-in `prometheus` in standalone `clio pull` under a separate UID
with target access, private state and restricted Unix socket access only.
Deny store writes, owner lock and sink credentials. Keep journal grants
adapter-specific. Validate strict independent configuration, unique
target IDs, positive timeout below interval and finite limits on targets,
concurrency, wire and expanded bytes, samples, labels, label lengths,
series, pending bytes and retries. Apply one deadline through HTTP body
read. Stagger by stable target-ID jitter. Allow one outstanding run per
target. Count skipped ticks durably without catch-up bursts.

GET configured `/metrics` endpoints as Prometheus text or OpenMetrics.
POST standard OTLP/HTTP `/v1/metrics` to serve over the delegated socket
only. Split within ingress limits, including the 10,000-item ceiling.
Never retry partial or ambiguous batches wholesale. Persist bounded
pending gap evidence across outages and restarts for later delivery.
Defer pull `command`. Its only future role is bounded OpenMetrics stdout
transport through this parser. Read-only query sources remain independent.

- Verified-by: manual:Run isolated identities with slow, oversized, malformed and concurrent targets, then interrupt socket delivery across a split scrape and restart.

### ADDED req-p2b001: Durable sample publication and retention

Identify series by canonical resource, scope, metric name, unit, point
labels, kind, monotonicity and temporality. Reserve memory and cardinality
before interning labels or extending heads, indexes or overlap buffers.
Reject excess raw series with durable loss accounting. Never merge into
`__overflow__`. Bound out-of-order writes by lateness, bytes and overlap
chunk count per partition. Reject excess with a reason. Sort by event
time then write sequence. Keep timestamp ties distinct in storage.

Append checksummed WAL records with strictly increasing store-wide write
sequences. Persist the high-water mark through restart and pruning.
Sync WAL data before publishing a checksummed committed prefix. Seal
immutable 1–2 hour partitions with adaptive chunks and sorted varint
postings. Compact overlaps preserving sequence identity. Sync new blocks,
indexes, versioned manifest with exact block and WAL ranges, and required
directory entries before atomic `CURRENT` replacement. Sync its parent
before acknowledgment or reclamation. Publish pruning bounds in the
replacement before deleting files. Ignore unpublished files and
uncommitted tails on recovery. Never infer commitment from file size.

- Verified-by: manual:Compare retained sequences with an append ledger across late overlaps, cap rejection, seal, compaction, expiry and restart.

### ADDED req-p2b002: Lock-free raw snapshot

Pin one manifest and open its blocks and bounded WAL prefixes without
a writer or lock. Retry discovery as a unit within a finite budget on
reclamation races. Validate lengths, checksums and index integrity
before trusting exclusions. Return each retained committed sequence
once across WAL and block overlap. Conflicting copies, missing ranges,
short reads, corruption and pruning yield explicit gaps. If no snapshot
answers, report unavailable. Use bounded `pread` first. Correctness
must never require `mmap`. Only `performance` may optimize sealed blocks
with mappings where truncation-induced `SIGBUS` is precluded.

- Verified-by: manual:Race readers with publication and unlink, truncate each input and repeat offline with mappings disabled. Require equal healthy answers and explicit faults without signals.

### ADDED req-p2b003: Offline metric diagnostics

Offer bounded time and selector filters and stable JSON for
`clio metrics schema` (names, kinds, units, temporality, label keys),
`clio metrics cardinality` (active counts, churn, top contributors and
estimate error), `clio metrics targets` (opaque ID, schedule, last success,
health, duration, sample and missed counts) and `clio metrics gaps`
(source, bounds, cause and loss count). Omit arbitrary raw label values,
URLs and secrets by default, including errors. Report limits, truncation,
coverage, reasons and source attempts with standard diagnostic exits.

- Verified-by: manual:Snapshot all four JSON outputs with serve stopped, planted sensitive labels, a failed target, truncated results and a pruned range.

### ADDED req-p2d001: Scrape translation and evidence

Use stable target labels and identify each run by scrape timestamp.
Never create a label value per run. Reject reserved synthetic
collisions. Map counters to monotonic cumulative sums and gauges to
gauges. Group classic `_bucket{le}` by family, timestamp and remaining
labels. Require unique increasing bounds, nondecreasing cumulative
integer counts and terminal `+Inf` equal to `_count`. Difference adjacent
counts from zero, retain matching `_sum` when present and emit one
cumulative explicit histogram. Reject inconsistent families atomically.

Emit per-run `up` (1 on successful scrape, 0 on failure),
`scrape_duration_seconds`, `scrape_samples_scraped` (before assembly)
and `scrape_series_added` (new identities since last complete run).
Send stale markers for disappeared series on success and all prior
active series on failure. Bound and checkpoint membership privately.
Record expected ticks and terminal run outcome via standard metric
points. Establish complete membership only after all data and marker
batches succeed and the completion point commits. Missing completion,
lost state, partial acceptance, cap hits and skipped runs are gaps.
Keep observed target failure queryable even when payload coverage fails.

- Verified-by: manual:Compare both exposition formats through offline reads for valid, missing and decreasing buckets, disappearance, outage, partial delivery and recovery.

### ADDED req-p2e001: Typed metric plans and strict frontend

Accept versioned JSON/TOML `MetricPlanV1` and lower the same published
subset through a hand-written `clio-promql` parser with zero proc-macros.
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

- Verified-by: manual:Compare structured and parsed plans on every operator, nested grids and ties. Reject malformed, ill-typed, ambiguous and over-budget cases.

### ADDED req-p2e002: Observed counter and distribution semantics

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

- Verified-by: manual:For 10 at second 9 and 16 at 12 over (10,15], require increase 6 and rate 2/s. Check resets, stale boundaries, zero buckets and schema changes.

### ADDED req-p2e003: Evidence-aware absence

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

- Verified-by: manual:Contrast complete empty runs with stale-only, failed, late, pruned and skipped runs. Check absence, set difference and firing state at each tick.

## Verification

All gates below are mandatory for implementation acceptance.

- Feed identical sanitized captured samples, arrival order, schedules
  and gaps to Clio and a pinned independent reference engine. Supplement
  with generated boundary cases. Use an independent reference evaluator
  for coverage, episodes and semantic differences from the engine.
  Version fixtures, oracle settings and expected divergences. Require
  exact labels, timestamps, integers, coverage, reasons and transitions,
  and floating error at most `1e-9 * max(1, abs(reference))`. Fail any
  unexplained mismatch. Compare live, offline recompute and recorded
  decisions for the same history through restart and cooldown.
- Exercise CPU, memory, PSI, swap, disk ratios and exhaustion forecasts,
  systemd states and transitions, database saturation and service error
  ratios. Include sparse and irregular samples, resets, boundary ties,
  late data, gaps, both histogram layouts, vector joins, subqueries,
  alert silence and limit exhaustion. Cover every P0 operator.
- Kill or inject short I/O, corruption and sync failures before and
  after WAL append, prefix publication, block seal, compaction, manifest
  sync, `CURRENT` rename, directory sync and reclamation. Require no
  lost acknowledged sequences on clean recovery within retention,
  no duplicates or uncommitted tails, and explicit gaps for damage.
- Benchmark a single host at 10K–15K active series (reference 13.7K,
  65K label-value pairs), 15s and 30s host, unit, database and network
  scrapes plus OTLP cgroup samples. Preload 30 days with provisioned
  disk limits. Run realistic generated and sanitized captured mixes
  through two seals, churn, compaction and concurrent queries. Publish
  seeds, hardware, limits, throughput, missed ticks, query p95, peak
  and steady RSS for serve and pull separately. Target 20–40 MiB
  steady serve RSS (lower is acceptable). Require p95 steady RSS at
  most 40 MiB for the sizing claim, zero unexplained drops or missed
  ticks and sustained ingestion at source cadence. Measure bytes/sample
  as retained disk bytes including indexes, metadata and WAL divided by
  unique retained samples. Verify 30-day fit including peak temporary
  space against configured caps. Revalidate on representative hosts
  before fixing defaults. One million series needs separate capacity
  measurements and carries no extrapolated guarantee.
