---
type: living
status: current
description: Define raw sample publication, lock-free diagnostics and recomputable metric intervals.
---

# Metric samples, intervals and aggregation

### req-b20001: Log-derived job identity

A log-derived emitter binds its job definition and canonicalized input directories to a
persisted job hash. It must reject a conflicting job or the reserved `otlp-` namespace.
Interval width is at least 10 seconds. The writer takes the output owner and emitter
locks.

- Verified-by: `test:rust/crates/clio-fs/src/tests.rs::emitted_metric_intervals_are_idempotent_and_readable`
- Verified-by: `test:rust/crates/clio-fs/src/tests.rs::cli_rejects_reserved_otlp_emitter_namespace`

### req-b20002: Recomputation replaces, not adds

For width I, interval k covers (kI, (k+1)I]. The emitter recomputes closed intervals
from logs and atomically replaces each interval file, including its coverage metadata.
By default, recompute the recent window of twice the lateness allowance plus one
interval width, as well as retained non-complete intervals; delete expired interval
files. A weaker scan must retain prior points and mark them stale rather than replace
them with reduced counts. Missing inputs and retention gaps are not evidence of zero
activity.

- Verified-by: `test:rust/crates/clio-fs/src/tests.rs::emitted_metric_intervals_are_idempotent_and_readable`
- Verified-by: `test:rust/crates/clio-fs/src/tests.rs::weaker_recomputation_keeps_stored_points_as_stale`
- Verified-by: `test:rust/crates/clio-fs/src/tests.rs::missing_or_weaker_inputs_never_replace_stored_intervals`

### req-b20003: Log-derived series

Emit record and error counts and optionally an exponential histogram of a selected
numeric field. Group dimensions become point attributes; series beyond the configured
cap are folded into an overflow series marked `otel.metric.overflow`. Defaults are
service and level grouping, 2,000 points per metric, 120 seconds lateness, and 30 days
retention.

- Verified-by: `test:rust/crates/clio-fs/src/tests.rs::series_beyond_the_cap_go_to_the_overflow_series`

### req-b20004: Collector metric ingest

Store admitted OTLP gauges, delta and cumulative sums and both histogram
kinds as individual raw samples. Retain start, event and receive times,
monotonicity, temporality, flags and exact signed `i64` or double type.
Reject expired samples before allocation, future skew over five minutes
and fan-out beyond 128 service/time partitions per request. Preserve
explicit staleness separately from zero and numeric NaN. Keep existing
explicit and exponential validation limits. Cut chunks on explicit
schema, exponential scale or zero-threshold change. Preserve signed
bucket regions, zero count, optional fields and exact counts.
- Verified-by: `test:rust/crates/clio-fs/src/raw/tests.rs::native_values_ties_schema_and_staleness_survive_restart`
- Verified-by: `test:rust/crates/clio-fs/src/raw/tests.rs::fanout_labels_resident_and_overlap_bytes_are_independent`
- Verified-by: `test:rust/crates/clio-server/src/store_manager.rs::expired_metric_points_are_rejected_without_creating_emitter_dir`
- Verified-by: `test:rust/crates/clio-server/src/store_manager.rs::metric_future_skew_and_bucket_fanout_are_bounded`

### req-b20005: Collector loss and replay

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
- Verified-by: `test:rust/crates/clio-fs/src/raw/tests.rs::full_disk_and_bounded_loss_ledger_are_visible_offline`
- Verified-by: `test:rust/crates/clio-fs/src/raw/tests.rs::recovery_uncertainty_is_published_bounded_and_expires`
- Verified-by: `test:rust/crates/clio-server/src/store_manager.rs::malformed_metric_loss_has_finite_receive_window`

### req-b20006: Exponential histogram

Use separate positive and negative exponential buckets and a zero bucket with a zero
threshold. Recording ignores non-finite samples; bucket ranges are downscaled to fit the
recording budget of 160 buckets per sign. Merge nonempty compatible histograms at a
common scale no lower than -10, rejecting differing zero thresholds or unrepresentable
merges without changing the destination. Disk validation checks scale (-10 through 20),
count consistency and bounded bucket ranges (at most 320 stored buckets per sign).

- Verified-by: `test:rust/crates/clio-core/src/metrics.rs::handles_zero_negative_and_wide_ranges`
- Verified-by: `test:rust/crates/clio-core/src/metrics.rs::merging_equals_recording_everything_in_one`
- Verified-by: `test:rust/crates/clio-core/src/metrics.rs::overflowed_sums_round_trip_and_invalid_histograms_are_detected`

### req-b20007: Explicit bucket histogram

Explicit bounds must be finite, strictly ascending and at most 256 in number. The
distribution has one more count than bounds and counts sum exactly to the total; the
count-only representation with neither bounds nor bucket counts is also valid. Optional
sum and extrema must be finite and ordered where applicable. Merge only compatible
bucket schemas (including distribution presence) and refuse overflow. Do not report
exponential relative-error bounds for explicit histograms.

- Verified-by: `test:rust/crates/clio-server/src/store_manager.rs::round15_histogram_ingest_crash_debris_and_gauge_replay_safety`
- Verified-by: `test:rust/crates/clio-server/src/store_manager.rs::unsupported_metric_diagnostic_lists_supported_histograms`

### req-b20008: Offline metric coverage

For interval queries read only intervals fully contained in the requested
window without taking an owner lock. Report missing, stale, partial or invalid intervals separately from complete
intervals, including applicable loss-ledger or interval metadata failures. Available
points from incomplete intervals are still useful, but do not imply complete coverage.

- Verified-by: `test:rust/crates/clio-fs/src/tests.rs::missing_or_weaker_inputs_never_replace_stored_intervals`
- Verified-by: `test:rust/crates/clio-server/src/store_manager.rs::decode_rejects_mark_metric_interval_partial_and_legacy_v1_normalizes`

### req-b20009: Aggregation identity and precision

For interval aggregation partition by emitter (unless explicitly
combining emitters), metric name, value kind, point attributes, stream metadata and histogram compatibility key (zero threshold
or explicit bounds hash). Add delta sums, choose latest gauges with deterministic
equal-time ties, and merge compatible histograms. Report lossy numeric accumulation or
unmerged histogram contributions as incomplete rather than silently claiming exact
aggregation.

- Verified-by: `test:rust/crates/clio-fs/src/tests.rs::offline_metric_aggregation_marks_precision_loss_as_partial`
- Verified-by: `test:rust/crates/clio-server/src/store_manager.rs::round16_gauge_equal_ts_commutativity_corrupt_otlp_job_and_dormant_zst_reconcile`

### req-p2b001: Durable sample publication and retention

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
- Verified-by: `test:rust/crates/clio-fs/src/raw/tests.rs::interrupted_wal_manifest_seal_and_reclamation_preserve_prefix`
- Verified-by: `test:rust/crates/clio-fs/src/raw/tests.rs::compaction_faults_preserve_late_sequence_ledger`
- Verified-by: `test:rust/crates/clio-fs/src/raw/tests.rs::pruning_publishes_gaps_and_never_reuses_sequences`
- Verified-by: `test:rust/crates/clio-fs/src/raw/tests.rs::bounded_admission_and_recovery_do_not_fold_identities`
- Verified-by: `test:rust/crates/clio-fs/src/raw/tests.rs::in_order_seals_keep_disjoint_blocks_immutable`

### req-p2b002: Lock-free raw snapshot

Pin one manifest and open its blocks and bounded WAL prefixes without
a writer or lock. Retry discovery as a unit within a finite budget on
reclamation races. Validate lengths, checksums and index integrity
before trusting exclusions. Return each retained committed sequence
once across WAL and block overlap. Conflicting copies, missing ranges,
short reads, corruption and pruning yield explicit gaps. If no snapshot
answers, report unavailable. Use bounded `pread` first. Correctness
must never require `mmap`. Only `performance` may optimize sealed blocks
with mappings where truncation-induced `SIGBUS` is precluded.
- Verified-by: `test:rust/crates/clio-fs/src/raw/tests.rs::concurrent_readers_only_observe_committed_prefixes`
- Verified-by: `test:rust/crates/clio-fs/src/raw/tests.rs::damage_tails_and_unpublished_files_are_not_commit_proof`
- Verified-by: `test:rust/crates/clio-fs/src/raw/tests.rs::identical_overlap_conflict_and_missing_ranges`

### req-p2b003: Offline metric diagnostics

Offer bounded time and selector filters and stable JSON for
`clio metrics schema` (names, kinds, units, temporality, label keys),
`clio metrics cardinality` (active counts, churn, top contributors and
estimate error), `clio metrics targets` (opaque ID, schedule, last success,
health, duration, sample and missed counts) and `clio metrics gaps`
(source, bounds, cause and loss count). Omit arbitrary raw label values,
URLs and secrets by default, including errors. Report limits, truncation,
coverage, reasons and source attempts with standard diagnostic exits.
- Verified-by: `test:rust/crates/clio-cli/tests/compute.rs::raw_metric_cli_diagnostics_plans_and_privacy`
