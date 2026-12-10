---
type: living
status: current
description: Distinguish recomputable log metrics from collector delta ingestion and offline aggregation.
---

# Metric intervals and aggregation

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

The collector stores OTLP gauges and delta sums, explicit histograms and exponential
histograms in 60-second interval files under `metrics/otlp-<service-slug>/` (or the
bounded `otlp-_other` overflow emitter). It merges received points into existing
intervals; it does not recompute them from logs. Cumulative sums and histograms are
rejected; the unsupported-semantics diagnostic lists all four supported
point kinds, including explicit-bucket delta histograms. Expired points are rejected without creating emitter directories; future
interval-end skew is bounded to five minutes and request bucket fan-out to 128 distinct
emitter/interval buckets.

- Verified-by: `test:rust/crates/clio-server/src/store_manager.rs::expired_metric_points_are_rejected_without_creating_emitter_dir`
- Verified-by: `test:rust/crates/clio-server/src/store_manager.rs::metric_future_skew_and_bucket_fanout_are_bounded`
- Verified-by: `test:rust/crates/clio-server/src/store_manager.rs::round15_histogram_ingest_crash_debris_and_gauge_replay_safety`
- Verified-by: `test:rust/crates/clio-server/src/store_manager.rs::unsupported_metric_diagnostic_lists_supported_histograms`

### req-b20005: Collector loss and replay

Attributable OTLP metric losses are recorded for offline interval coverage. The loss
ledger applies only to OTLP jobs, not independent log-derived emitters. A
replay-sensitive visible delta must not be treated as a safe whole-request retry; gauges
use latest timestamp with deterministic numeric tie-breaking. See
[ingest acknowledgments](../decisions/adr-0003-ingest-acknowledgments.md).

- Verified-by: `test:rust/crates/clio-server/src/store_manager.rs::decode_rejects_mark_metric_interval_partial_and_legacy_v1_normalizes`
- Verified-by: `test:rust/crates/clio-fs/src/tests.rs::round8_reopen_len_sidecar_halted_unreadable_compaction_and_metrics_loss_isolation`
- Verified-by: `test:rust/crates/clio-server/src/store_manager.rs::round16_gauge_equal_ts_commutativity_corrupt_otlp_job_and_dormant_zst_reconcile`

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

Read only intervals fully contained in the requested window without taking an owner
lock. Report missing, stale, partial or invalid intervals separately from complete
intervals, including applicable loss-ledger or interval metadata failures. Available
points from incomplete intervals are still useful, but do not imply complete coverage.

- Verified-by: `test:rust/crates/clio-fs/src/tests.rs::missing_or_weaker_inputs_never_replace_stored_intervals`
- Verified-by: `test:rust/crates/clio-server/src/store_manager.rs::decode_rejects_mark_metric_interval_partial_and_legacy_v1_normalizes`

### req-b20009: Aggregation identity and precision

Partition series by emitter unless explicitly combining emitters, metric name, value
kind, point attributes, stream metadata and histogram compatibility key (zero threshold
or explicit bounds hash). Add delta sums, choose latest gauges with deterministic
equal-time ties, and merge compatible histograms. Report lossy numeric accumulation or
unmerged histogram contributions as incomplete rather than silently claiming exact
aggregation.

- Verified-by: `test:rust/crates/clio-fs/src/tests.rs::offline_metric_aggregation_marks_precision_loss_as_partial`
- Verified-by: `test:rust/crates/clio-server/src/store_manager.rs::round16_gauge_equal_ts_commutativity_corrupt_otlp_job_and_dormant_zst_reconcile`

## Non-normative notes

The collector rejection diagnostic in `store_manager.rs` still names only gauges, delta
sums and exponential histograms, although explicit delta histograms are accepted. Its
wording is not the supported-type contract.
