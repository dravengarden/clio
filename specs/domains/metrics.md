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

- Verified-by: `test:rust/crates/vela-fs/src/tests.rs::emitted_metric_intervals_are_idempotent_and_readable`
- Verified-by: `test:rust/crates/vela-fs/src/tests.rs::cli_rejects_reserved_otlp_emitter_namespace`

### req-b20002: Recomputation replaces, not adds

For width I, interval k covers (kI, (k+1)I]. The emitter recomputes closed intervals
from logs and atomically replaces each interval file, including its coverage metadata.
By default, recompute the recent window of twice the lateness allowance plus one
interval width, as well as retained non-complete intervals; delete expired interval
files. A weaker scan must retain prior points and mark them stale rather than replace
them with reduced counts. Missing inputs and retention gaps are not evidence of zero
activity.

- Verified-by: `test:rust/crates/vela-fs/src/tests.rs::emitted_metric_intervals_are_idempotent_and_readable`
- Verified-by: `test:rust/crates/vela-fs/src/tests.rs::weaker_recomputation_keeps_stored_points_as_stale`
- Verified-by: `test:rust/crates/vela-fs/src/tests.rs::missing_or_weaker_inputs_never_replace_stored_intervals`

### req-b20003: Log-derived series

Emit record and error counts and optionally an exponential histogram of a selected
numeric field. Group dimensions become point attributes; series beyond the configured
cap are folded into an overflow series marked `otel.metric.overflow`. Defaults are
service and level grouping, 2,000 points per metric, 120 seconds lateness, and 30 days
retention.

- Verified-by: `test:rust/crates/vela-fs/src/tests.rs::series_beyond_the_cap_go_to_the_overflow_series`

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
- Verified-by: `test:rust/crates/vela-fs/src/raw/tests.rs::native_values_ties_schema_and_staleness_survive_restart`
- Verified-by: `test:rust/crates/vela-fs/src/raw/tests.rs::fanout_labels_resident_and_overlap_bytes_are_independent`
- Verified-by: `test:rust/crates/vela-server/src/store_manager.rs::expired_metric_points_are_rejected_without_creating_emitter_dir`
- Verified-by: `test:rust/crates/vela-server/src/store_manager.rs::metric_future_skew_and_bucket_fanout_are_bounded`

### req-b20005: Collector loss and replay

Persist bounded OTLP rejection counts by cause, affected source and
time range for offline coverage, including decode and late losses.
Coalesce ranges conservatively under pressure. If loss recording fails,
fail closed and flag uncertain coverage on recovery. The loss
ledger applies only to OTLP jobs, not independent log-derived emitters. A
visible delta makes whole-request retries unsafe (ADR-0003). Interval
gauges use latest timestamp with deterministic numeric tie-breaking. Storage sequence identity cannot deduplicate producer retries.

- Verified-by: `test:rust/crates/vela-server/src/store_manager.rs::decode_rejects_mark_metric_interval_partial_and_legacy_v1_normalizes`
- Verified-by: `test:rust/crates/vela-fs/src/tests.rs::round8_reopen_len_sidecar_halted_unreadable_compaction_and_metrics_loss_isolation`
- Verified-by: `test:rust/crates/vela-server/src/store_manager.rs::round16_gauge_equal_ts_commutativity_corrupt_otlp_job_and_dormant_zst_reconcile`
- Verified-by: `test:rust/crates/vela-fs/src/raw/tests.rs::full_disk_and_bounded_loss_ledger_are_visible_offline`
- Verified-by: `test:rust/crates/vela-fs/src/raw/tests.rs::recovery_uncertainty_is_published_bounded_and_expires`
- Verified-by: `test:rust/crates/vela-server/src/store_manager.rs::malformed_metric_loss_has_finite_receive_window`

### req-b20006: Exponential histogram

Use separate positive and negative exponential buckets and a zero bucket with a zero
threshold. Recording ignores non-finite samples; bucket ranges are downscaled to fit the
recording budget of 160 buckets per sign. Merge nonempty compatible histograms at a
common scale no lower than -10, rejecting differing zero thresholds or unrepresentable
merges without changing the destination. Disk validation checks scale (-10 through 20),
count consistency and bounded bucket ranges (at most 320 stored buckets per sign).

- Verified-by: `test:rust/crates/vela-core/src/metrics.rs::handles_zero_negative_and_wide_ranges`
- Verified-by: `test:rust/crates/vela-core/src/metrics.rs::merging_equals_recording_everything_in_one`
- Verified-by: `test:rust/crates/vela-core/src/metrics.rs::overflowed_sums_round_trip_and_invalid_histograms_are_detected`

### req-b20007: Explicit bucket histogram

Explicit bounds must be finite, strictly ascending and at most 256 in number. The
distribution has one more count than bounds and counts sum exactly to the total; the
count-only representation with neither bounds nor bucket counts is also valid. Optional
sum and extrema must be finite and ordered where applicable. Merge only compatible
bucket schemas (including distribution presence) and refuse overflow. Do not report
exponential relative-error bounds for explicit histograms.

- Verified-by: `test:rust/crates/vela-server/src/store_manager.rs::round15_histogram_ingest_crash_debris_and_gauge_replay_safety`
- Verified-by: `test:rust/crates/vela-server/src/store_manager.rs::unsupported_metric_diagnostic_lists_supported_histograms`

### req-b20008: Offline metric coverage

For interval queries read only intervals fully contained in the requested
window without taking an owner lock. Report missing, stale, partial or invalid intervals separately from complete
intervals, including applicable loss-ledger or interval metadata failures. Available
points from incomplete intervals are still useful, but do not imply complete coverage.

- Verified-by: `test:rust/crates/vela-fs/src/tests.rs::missing_or_weaker_inputs_never_replace_stored_intervals`
- Verified-by: `test:rust/crates/vela-server/src/store_manager.rs::decode_rejects_mark_metric_interval_partial_and_legacy_v1_normalizes`

### req-b20009: Aggregation identity and precision

For interval aggregation partition by emitter (unless explicitly
combining emitters), metric name, value kind, point attributes, stream metadata and histogram compatibility key (zero threshold
or explicit bounds hash). Add delta sums, choose latest gauges with deterministic
equal-time ties, and merge compatible histograms. Report lossy numeric accumulation or
unmerged histogram contributions as incomplete rather than silently claiming exact
aggregation.

- Verified-by: `test:rust/crates/vela-fs/src/tests.rs::offline_metric_aggregation_marks_precision_loss_as_partial`
- Verified-by: `test:rust/crates/vela-server/src/store_manager.rs::round16_gauge_equal_ts_commutativity_corrupt_otlp_job_and_dormant_zst_reconcile`

### req-p2b001: Durable sample publication and retention

Identify series by canonical resource, scope, metric name, unit, point
labels, kind, monotonicity and temporality. Reserve memory and cardinality
before interning labels or extending heads, indexes or overlap buffers.
Reject excess raw series with durable loss accounting. Never merge into
`__overflow__`. Bound samples older than the newest of their series by
the late window. Bound samples older than the newest sealed sample of their
series, which overlap sealed blocks, by bytes and count per partition until
the next seal. Samples out of order only within the WAL are sorted when it
is sealed and are not overlap. Reject excess with a reason. Sort by event
time then write sequence. Keep timestamp ties distinct in storage.

Append checksummed WAL records with strictly increasing store-wide write
sequences. Persist the high-water mark through restart and pruning.
Sync WAL data before publishing a checksummed committed prefix. Use
CLB2 for new immutable blocks as specified by req-p2b004.
Sync new blocks,
indexes, versioned manifest with exact block and WAL ranges, and required
directory entries before atomic `CURRENT` replacement. Sync its parent
before acknowledgment or reclamation. Publish pruning bounds in the
replacement before deleting files. Ignore unpublished files and
uncommitted tails on recovery. Never infer commitment from file size.

Only the owner schedules maintenance. Seal committed WAL at the existing
bounded threshold or partition rollover into L0 by event partition,
without reading historical blocks. Keep manifest `width_ns` fixed at
the configured 1–2 hours for admission, late accounting and L1. Use
half-open Unix epoch windows. Schedule L1 when eight L0 inputs accumulate
or the partition ends with pending L0 data. Merge all its seals and existing L1 into one L1
even for strictly in-order input. Promote a lone closed seal too. Treat
legacy blocks as L0 and split crossing inputs atomically.

Once a UTC day ends plus configured lateness according to maintenance
time, combine its L1 data into one 24-hour L2. Split non-dividing L1
windows at midnight and publish any remainder with the replacement.
Force L1 processing for a straddling partition before closing the day.
Include existing L2 when accepted late or backfilled rows reopen a day.
Do not change per-series late admission. Drain eligible work oldest
first with bounded slices between WAL commits. Prune whole blocks by
actual max event time below cutoff or oldest first under byte pressure.
Allow less than one extra day at the age boundary for daily blocks.
Record exact unique losses and bounds once even across overlap.

Stream sorted cursors with a bounded fan-in heap, remap IDs by canonical
identity and spill sorted runs for additional passes, postings and
sequence validation. Stream footer construction. Bound resident input,
output, codec, catalog and scratch buffers together. Never materialize
whole L1 or L2 blocks. Count live files, pinned retired bytes, scratch,
worst-case compressed output and publication metadata against both
metric and global caps before writing. Reserve incrementally with hard
limits, preserving WAL headroom. On insufficient space or memory discard
unpublished work and defer with a reason. Never exceed 4 MiB per manifest.
If admission cannot proceed, report durable loss. Preserve epoch, high
water, all loss and pruning ledgers, ties and stale markers. Collapse
only identical sequence copies. Abort on conflict or corrupt input.

Fsync staged outputs, rename to fresh immutable names, sync the parent,
then write, fsync, rename and directory-sync the versioned manifest.
Fsync a temporary CURRENT, atomically replace CURRENT and sync its parent
before reclaim() removes superseded files. Recheck the pinned generation
before publication and retry stale work. On uncertain publication stop
mutation until recovery validates CURRENT. Recover only that generation,
ignore abandoned outputs and clean orphans after validation.

- Verified-by: `test:rust/crates/vela-fs/src/raw/tests.rs::restart_at_each_publication_operation`
- Verified-by: `test:rust/crates/vela-fs/src/raw/tests.rs::threshold_spill_daily_reopen_and_prune`
- Verified-by: `test:rust/crates/vela-fs/src/raw/tests.rs::force_straddling_partition_then_split_at_midnight`
- Verified-by: `test:rust/crates/vela-fs/src/raw/tests.rs::promotion_yields_across_wal_commits_and_restart`
- Verified-by: `test:rust/crates/vela-fs/src/raw/tests.rs::promotions_back_off_without_blocking_or_rebuilding_on_append`
- Verified-by: `test:rust/crates/vela-fs/src/raw/tests.rs::interrupted_wal_manifest_seal_and_reclamation_preserve_prefix`
- Verified-by: `test:rust/crates/vela-fs/src/raw/tests.rs::compaction_faults_preserve_late_sequence_ledger`
- Verified-by: `test:rust/crates/vela-fs/src/raw/tests.rs::pruning_publishes_gaps_and_never_reuses_sequences`
- Verified-by: `test:rust/crates/vela-fs/src/raw/tests.rs::bounded_admission_and_recovery_do_not_fold_identities`
- Verified-by: `test:rust/crates/vela-fs/src/raw/tests.rs::in_order_seals_keep_disjoint_blocks_immutable`
- Verified-by: `test:rust/crates/vela-fs/src/raw/tests.rs::reordering_within_the_wal_is_not_overlap`
- Verified-by: `test:rust/crates/vela-fs/src/raw/tests.rs::unset_overlap_bounds_fit_the_resident_budget`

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

Push safe necessary equalities on metric_name, service and exact labels
from each MetricPlanV1 selector, CLI read and applicable diagnostic into
storage. Include all lookback and offset windows. Intersect postings
within conjunctions and union alternatives. Keep candidates when missing
labels can match or coercion, negation or regex prevents exact lookup.
Check actual dictionary identities and reapply full predicates to rows.

For each CLB2 file check regular file size against manifest, bound trailer
ranges then pread header, trailer and footer. Verify digest before bounded
decompression and validate the directory, postings and runs before any
exclusion. Stream large indexes in bounded passes. Read only groups whose
ID and event ranges intersect candidates, except for overlap verification.
Verify every touched SHA-256 before decoding, check decoded lengths,
order, counts, IDs, sequence membership and extrema before emitting.
Validate full v1 frames and committed WAL prefixes with existing checks.
No selective result certifies untouched payloads. Full scans verify every
group and reconstruct runs. Report mismatch, short read or corruption as
a bounded gap with reason and source, never as an empty complete answer.

Merge authenticated run streams, WAL intervals and validated v1 sequence
sets across the entire snapshot, including excluded times. Count skipped
groups via authenticated counts reconciled to block runs. Count each
sequence once and require union size equal to retained = high minus
pruned minus damaged, with all IDs in 1..=high. For actual intersections
decode all potentially contributing groups even outside the selector.
Compare full canonical records bitwise per repeated sequence before
filtering. Suppress conflicts with explicit gaps. Bound overlap state
by processing sequence ranges in passes. Charge index, I/O, decoding,
deduplication, evaluation and output against plan limits in both profiles.
Report exhaustion as incomplete. Preserve coverage, reasons, sources
tried, privacy defaults and exits 0 complete, 3 partial or unverified,
1 unavailable and 2 usage.

- Verified-by: `test:rust/crates/vela-fs/src/raw/tests.rs::indexed_mixed_store_matches_scan_and_skips_payload_ranges`
- Verified-by: `test:rust/crates/vela-fs/src/raw/tests.rs::daily_time_admission_reads_only_intersecting_groups`
- Verified-by: `test:rust/crates/vela-fs/src/raw/tests.rs::interleaved_index_passes_preserve_group_exclusions`
- Verified-by: `test:rust/crates/vela-fs/src/raw/tests.rs::repeated_block_fingerprints_cross_batch_boundary`
- Verified-by: `test:rust/crates/vela-fs/src/raw/tests.rs::corrupt_group_trailer_header_and_reauthenticated_footer`
- Verified-by: `test:rust/crates/vela-cli/tests/compute.rs::raw_metric_cli_diagnostics_plans_and_privacy`
- Verified-by: `test:rust/crates/vela-fs/src/raw/tests.rs::concurrent_readers_only_observe_committed_prefixes`
- Verified-by: `test:rust/crates/vela-fs/src/raw/tests.rs::damage_tails_and_unpublished_files_are_not_commit_proof`
- Verified-by: `test:rust/crates/vela-fs/src/raw/tests.rs::identical_overlap_conflict_and_missing_ranges`

### req-p2b003: Offline metric diagnostics

Offer bounded time and selector filters and stable JSON for
`vela metrics schema` (names, kinds, units, temporality, label keys),
`vela metrics cardinality` (active counts, churn, top contributors and
estimate error), `vela metrics targets` (opaque ID, schedule, last success,
health, duration, sample and missed counts) and `vela metrics gaps`
(source, bounds, cause and loss count). Omit arbitrary raw label values,
URLs and secrets by default, including errors. Report limits, truncation,
coverage, reasons and source attempts with standard diagnostic exits.
- Verified-by: `test:rust/crates/vela-cli/tests/compute.rs::raw_metric_cli_diagnostics_plans_and_privacy`

### req-g7c4m2: Group commit of concurrent metric requests

Commit concurrent raw metric requests as one transaction with a single WAL
sync and a single publication. Never delay a request to collect others; a
group holds only requests already waiting. Bound a group to 16 requests,
the frames remaining before the seal threshold and one transaction's WAL
workspace. Stage each request in its own frame with per-request limits, and
order members by their earliest sample time, ties in arrival order, so
that cumulative limits, including the out-of-order overlap limit, apply as
if they had been committed one by one in that order. Give each request its own accepted and
rejected counts and the group's committed position. On a failure before
visibility, roll back and commit the members one by one. On uncertain
publication or a leader panic, answer every unanswered member as
non-retryable.

- Verified-by: test:rust/crates/vela-fs/src/raw/tests.rs::group_commit_matches_sequential_commits
- Verified-by: test:rust/crates/vela-fs/src/raw/tests.rs::group_commit_isolates_retryable_failures
- Verified-by: test:rust/crates/vela-server/src/store_manager.rs::concurrent_metric_requests_share_publication
- Verified-by: test:rust/crates/vela-server/src/store_manager.rs::group_leader_panic_answers_followers
- Verified-by: test:rust/crates/vela-server/src/store_manager.rs::group_commit_orders_members_by_earliest_sample
