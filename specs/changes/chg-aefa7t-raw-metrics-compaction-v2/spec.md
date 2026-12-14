# Raw metrics compact binary blocks (CLB2), time-window compaction and indexed selective pread

## Context

Phase 2 W4 in [the runbook](../../../docs/runbook.md) measured about
41 B/sample on sparse cohorts. JSON chunk tuples and byte arrays repeat
metadata. In-order traffic leaves roughly 1 MiB WAL seals separate until
overlap forces a rewrite. At 1,296,000,000 points the optimistic manifest
lower bound is 4,774,965 bytes. The file named by `CURRENT` is limited to
4 MiB. Whole-frame reads forced a 64 MiB query allowance.

## Options & Trade-offs

Raising either ceiling preserves file proliferation and read amplification.
Daily blocks amortize series metadata but increase rewrite cost and the
granularity of pruning. Independent groups add checksums and boundary
overhead. They let narrow queries verify what they read while a separate
full scan can detect latent damage elsewhere.

## Decision & Invariants

Modify req-p2b001 and req-p2b002 in `specs/domains/metrics.md`.
Add req-p2b004 to `specs/domains/storage.md` for the wire contract.
Keep storage ownership, MetricPlanV1 semantics, OTLP, diagnostic
output and remote isolation unchanged.

## Migration / Compatibility

Upgrade readers before enabling the new writer. Open existing v1 stores
lock-free without conversion. Leave WAL framing unchanged. Read mixed
generations indefinitely and convert legacy blocks only through normal
compaction. Older binaries cannot interpret CLB2. For rollback restore
a consistent pre-upgrade snapshot offline and account for later writes.
Never reinterpret v2 as v1 or reset the epoch during upgrade.

## Implementation Plan

1. Add golden vectors, dual readers and bounded binary encoders in clio-fs.
2. Integrate owner maintenance, retention and recovery in clio-fs and
   clio-server. Enable new seals only after mixed recovery tests pass.
3. Pass conservative selector hints through compute, CLI and diagnostics.
   Instrument positional reads and compare against the scan oracle.
4. Extend the sizing harness and publish commands, results, limits and
   upgrade guidance in the runbook before claiming full-density support.

## Delta

### MODIFIED req-p2b001 @ sha256:b7098d6b6ef9: Durable sample publication and retention

Identify series by canonical resource, scope, metric name, unit, point
labels, kind, monotonicity and temporality. Reserve memory and cardinality
before interning labels or extending heads, indexes or overlap buffers.
Reject excess raw series with durable loss accounting. Never merge into
`__overflow__`. Bound out-of-order writes by lateness, bytes and overlap
chunk count per partition. Reject excess with a reason. Sort by event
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

- Verified-by: manual:Interrupt both compaction levels at each publication boundary and compare recovered sequences and loss ledgers.
- Verified-by: `test:rust/crates/clio-fs/src/raw/tests.rs::interrupted_wal_manifest_seal_and_reclamation_preserve_prefix`
- Verified-by: `test:rust/crates/clio-fs/src/raw/tests.rs::compaction_faults_preserve_late_sequence_ledger`
- Verified-by: `test:rust/crates/clio-fs/src/raw/tests.rs::pruning_publishes_gaps_and_never_reuses_sequences`
- Verified-by: `test:rust/crates/clio-fs/src/raw/tests.rs::bounded_admission_and_recovery_do_not_fold_identities`
- Verified-by: `test:rust/crates/clio-fs/src/raw/tests.rs::in_order_seals_keep_disjoint_blocks_immutable`

### MODIFIED req-p2b002 @ sha256:ce5d88fc4ad1: Lock-free raw snapshot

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

- Verified-by: manual:Compare indexed reads and coverage against full scans and check positional read ranges.
- Verified-by: `test:rust/crates/clio-fs/src/raw/tests.rs::concurrent_readers_only_observe_committed_prefixes`
- Verified-by: `test:rust/crates/clio-fs/src/raw/tests.rs::damage_tails_and_unpublished_files_are_not_commit_proof`
- Verified-by: `test:rust/crates/clio-fs/src/raw/tests.rs::identical_overlap_conflict_and_missing_ranges`

### ADDED req-p2b004: Compact raw metric block wire format

Within `raw-metrics-v1/`, keep manifest `version: 1` and existing names.
Optional frame `format` defaults to 1 (legacy block or WAL). Only blocks
may use 2. Require offset zero and frame field `level` equal to 0, 1 or 2 for format 2. Reject
unknown formats or inconsistent magic. Keep v1 frame limits. For v2,
`len` is exact file length and `decoded` sums raw group and footer sizes.
Check all arithmetic before seeking, allocating or converting to host sizes.

Use little-endian fixed integers. V denotes shortest unsigned LEB128
through u64, S denotes ZigZag i64 as V. Prefix variable bytes and lists
with V byte length and V element count respectively. Use UTF-8 strings,
one-byte tags and booleans (0 or 1), 32 raw bytes per SHA-256 and raw
IEEE binary64 bits for floats. Reject overflow, noncanonical encodings,
unknown tags, trailing data and inconsistent lengths.

1. Write ASCII `CLB2`, level byte and three zero bytes, then contiguous
   groups, compressed footer and a fixed trailer of three u64s (footer
   offset, compressed bytes, decoded bytes). Each group and the footer
   is one independent zstd frame without external dictionary. Limit
   zstd windows to 1 MiB. Manifest `digest` is SHA-256 over the eight
   header bytes, compressed footer and trailer in that order. Require
   matching header and frame levels and pin exact
   sequence extrema `first`, `last`, event extrema `min_ns`, `max_ns` and
   unique sequence `count` in the checksummed manifest. This detects
   corruption assuming trusted publication of the root pointer.
2. Footer order is those five fields as V, series list, posting list,
   group directory list and sequence run list. Encode each distinct
   Series once as length-prefixed compact v1 serde_json Series bytes
   (declaration order, recursively byte-sorted map keys, no whitespace).
   Sort by metric name, service then canonical bytes, all bytewise.
   Assign dense zero-based u32 IDs by position. Preserve resource and
   scope schemas, typed labels, kind, unit, monotonicity and temporality.
3. For each name, service and point label, hash a domain byte (0, 1,
   2 respectively), length-prefixed key (empty for name and service)
   and length-prefixed value (raw name or service, canonical JSON for
   typed labels) with SHA-256. Store each distinct label_hash in byte
   order followed by a list of sorted unique IDs as V first ID then
   positive V deltas. Union collisions. Verify postings against the
   dictionary before trusting negative matches.
4. Directory entries in physical order hold V `offset`, `len`, `decoded`,
   SHA-256 of compressed group bytes, then V `min_series_id`,
   `max_series_id`, `min_ns`, `max_ns`, `count`. Require nonempty,
   ordered ID intervals (one ID may span groups), exact contiguous
   byte coverage between header and footer, in-range IDs, matching
   aggregate counts and extrema. Encode maximal sorted disjoint sequence
   runs as V gap after previous inclusive end (initial end zero), V
   positive length. Check extrema and total against the frame. Generate
   runs from actual rows and verify uniqueness before publishing.
5. Groups contain a list of chunks sorted by ID, then event time and
   sequence within each series. Target 128 KiB decoded, normally
   64–256 KiB. Split at row boundaries before 256 KiB, allowing small
   tails and a single oversized row within the legacy 32 MiB limit.
   Each chunk holds V ID, V positive row count, four columns in order
   (sequence, event_ns, received_ns, start_ns), explicit_time bitmap,
   flags width byte (0–32), packed u32 flags then one Values tag and
   payload. Pack least significant bit first with zero final padding
   per bitmap or packed column. For each time or sequence column write
   first V absolute, second S difference, remaining S differences of
   differences. Restart at every chunk. Use wrapping 64-bit differences
   and their exact inverse for all predictive columns.
6. Split chunks at type, stale or histogram schema changes. Use v1
   codec selection with binary payloads. Tag 0 Constant carries a byte
   (0 stale, 1 Int, 2 Double) followed by nothing, S or binary64
   respectively. Require bit-identical constants. Tag 1 Integer uses S
   second differences from zero value and delta. Tag 2 Decimal uses V
   power-of-ten factor from 1 through one million and S scaled integer
   deltas from zero only if division restores every bit. Tag 3 Xor uses
   V XOR of successive double bits from zero. Tag 4 Histograms writes
   one histogram per row according to Series kind. Explicit writes V
   count, optional sum, min and max (presence byte then float if set),
   float bounds list and V bucket counts list. Exponential writes S
   scale, V count, float sum, min, max, V zero count, float zero
   threshold then positive and negative buckets (S offset and V counts
   list each). Enforce i32 ranges for scale and offsets, schema and
   sample validity, exact row counts and bitwise fidelity including
   signed zero, NaN payloads and stale flags.

- Verified-by: manual:Round-trip mixed binary vectors and reject mutated headers, lengths, group hashes and footer entries.

## Verification

Require automated unit, integration and fault-injection tests before
implementation acceptance. Replace provisional manual anchors with
passing test identities.

- Freeze mixed v1, implicit and explicit format 1, WAL and CLB2 vectors.
  Exercise every tag, i64 extrema, signed zero, NaNs, explicit and
  exponential buckets, stale transitions, timestamp ties and flag bits.
- Inject failure and restart before and after each write, sync, rename,
  pointer swap and reclaim for WAL to L0, L0 to L1 and L1 to L2.
  Hold concurrent snapshots through reclamation. Require exactly the old
  or new committed set, no lost acknowledgments or reused sequences.
  Test midnight splits, late reopen, cap exhaustion and pruning ledgers.
- Differentially compare both profiles and diagnostics to exhaustive
  scans on randomized mixed stores including missing labels, simulated
  hash collisions, interleaved runs, identical and conflicting overlap
  and gaps. Assert pread ranges skip unrelated groups. Flip footer,
  header, trailer and group bytes, truncate files and forge inconsistent
  counts, lengths and postings with recomputed checksums. Require gaps
  on access and full-scan detection of untouched payload corruption.
- Extend `rust/crates/clio-fs/examples/metric_sizing.py` with a required
  release-build density gate. Replay seed 731 with six labels, rotating
  identities and stale markers over 30 days through production seals
  and maintenance. Use 2,000 each host and network plus 500 OTLP cgroup
  series every 15 s and 2,000 each unit, database and disk every 30 s.
  Verify 1,296,000,000 base points plus separately counted extras.
  Keep W4 worker, allocator, default window and 128/160 GiB metric/global
  settings. Retain the full interval during measurement.
- Require at most 64 current frames including WAL after eligible work
  drains with the latest day still live. Serialize the 30-day projection
  from the compacted frame inventory using production serialization and report measured manifest bytes too.
  Both must be below 128 KiB (expected 15–50 KiB, over 30× headroom).
  Require all live raw bytes including indexes, WAL and metadata divided
  by unique retained samples ≤ 6 B/sample. Record peak temporary and
  total space at each allocation and verify both caps.
- Repeat the 92 s live run with concurrent compaction and W4 one-second
  `avg(cgroup_usage)` queries. Sample serve RSS every second over the
  final minute, require nearest-rank p95 ≤ 40 MiB and report peak.
  Require complete correct single-metric answers under a 32 MiB query
  memory limit in each of `constrained` and `performance`. Report charged
  peak, bytes read and p95 latency per profile. Reconcile scheduled ticks,
  admissions and retained sequences with zero misses or drops. Fail on
  any breach. Sparse cohorts alone cannot satisfy this gate.
