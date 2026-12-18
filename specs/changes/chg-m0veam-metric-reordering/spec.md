# Admit metric samples reordered within the WAL

## Goal

Accept metric samples that concurrent exporters deliver slightly out of
order, as Prometheus and VictoriaMetrics do, while keeping out-of-order
writes bounded.

## Problem

With 16 concurrent connections sending consecutive batches of the same
series (as the OpenTelemetry Collector does with several queue consumers),
Vela rejected 161–3,152 of 300,800 points per run with
`raw overlap limit`; with 4 connections up to 742. VictoriaMetrics and
Prometheus (with an out-of-order window) rejected none.

Two causes:

1. Every sample older than the newest of its series counted as overlap, even
   when that newer sample was still in the WAL. Such samples cost nothing:
   sealing sorts the WAL by event time. Only samples older than data already
   sealed into blocks create overlapping blocks for later merges.
2. The bounds on real overlap, 256 samples and 2 MiB per partition between
   seals, are smaller than one delayed request of about 400 points. One
   exporter request that loses a race with a seal was rejected entirely.

## Design

- **Sealed head.** Keep, next to each series' newest event time, the newest
  event time in sealed blocks (8 more bytes per known series). A seal sets
  it to the newest time. Restart rebuilds it from blocks before WAL frames.
- **Overlap.** Count a sample against the per-partition overlap bounds only
  when it is older than the sealed head. Samples late only within the WAL
  are admitted under the late window (1 hour by default) as before.
- **Defaults.** When `overlap_bytes` is not configured, use what
  `resident_bytes` leaves after the series and label reservations, at least
  2 MiB (the earlier default) and at most 8 MiB; 8 MiB with the default
  32 MiB. When `overlap_chunks` is not configured, use 8,192, but no more
  than `overlap_bytes` (the earlier default was 256). Configured values are
  kept, and every configuration valid before stays valid.
- **Unchanged.** Late window, stored format, readers, merges, the HTTP
  contract. Readers already merge overlapping blocks
  (`series_of_a_query_are_those_of_all_records`).

## Measurements

Release build, 300,800 points in 720 requests, points lost to
`raw overlap limit`:

| Connections | Before | Sealed head only | Sealed head and new defaults |
| --- | --- | --- | --- |
| 4 | 0–742 | 0 (3 runs) | – |
| 16 | 161–3,152 | 995–2,252 | 0 (3 runs) |
| 32 | – | – | 0 |

Throughput, CPU (0.55 s at 16 connections) and peak memory (25.5 MB,
single connection) are unchanged.

## Delta



### MODIFIED req-p2b001 @ sha256:c19371e5ac3f: Durable sample publication and retention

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

## Verification

- Existing raw tests updated where they relied on in-WAL reordering counting
  as overlap; they now seal before the late sample.
- `nix develop -c just check` and `nix develop -c just release-tooling-check`.
- Benchmark above, with losses read from the stored ledger.
