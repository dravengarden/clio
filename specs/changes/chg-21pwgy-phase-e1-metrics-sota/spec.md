# Phase E1: Metrics binary WAL v2, configurable grouped sync, CLB3 shared-batch columnar encoding, and fast series interning

## Goal

Bring Vela's raw metrics storage and ingest path to parity with or better than
VictoriaMetrics (`<= 1.46 B/sample`, `<= 0.78 s/1M` ingest CPU, single-digit
millisecond PromQL latency) while preserving 100% OTel lossless fidelity,
crash/power-loss honesty, and lock-free offline reads:

1. **Binary Metrics WAL v2 (`WAL2`) + configurable grouped `sync_interval`**:
   eliminate per-sample JSON serialization and per-request manifest rewrites;
   append CRC32C-framed binary `SeriesDef` (strictly before dependent
   samples) + columnar `SampleBatch` frames to preallocated (`fallocate`) WAL
   segments with configurable grouped `fdatasync` (`[signals.metrics].sync_interval`,
   default `"1s"`, `"0s"` for strict per-batch sync), manifest updates only on
   block seal/compaction/pruning/shutdown, and durable `power_loss_gap`
   reporting on torn-tail recovery.
2. **Fast in-memory series interning & direct head-to-block sealing**: cache
   admitted series by borrowed canonical key (`hashbrown` + fast non-crypto
   hash) to avoid per-sample JSON canonicalization and SHA-256, decode OTLP
   resource/scope attributes once per batch, and seal `CLB3` blocks directly
   from bounded in-memory column buffers without re-reading WAL from disk.
3. **`CLB3` SOTA columnar metric block (`format = 3`, magic `CLB3`)**:
   shared group-level batch table `(seq_base, received_ns, common_event_ns)`
   collapsing metadata overhead with bit-exact reconstruction, 1,024–4,096
   sample chunks, constant-flag fast paths for `start_ns`/`explicit_time`/`flags`,
   2nd-order Decimal DoD (`10^0..=10^9` with bit-exact round-trip check),
   2nd-order Int DoD, Gorilla/Chimp bit-level XOR, and compact histograms.
4. **Honest `cutover_ns` on fresh raw-only stores**: avoid spurious
   `raw history before cutover unavailable` gaps on brand-new raw-only stores
   with no legacy interval history while preserving cutover gap reporting when
   an actual interval-to-raw cutover exists.

## Delta

### MODIFIED req-p2b001 @ sha256:e4885dd7717e: Durable sample publication and retention

Identify series by canonical resource, scope, metric name, unit, point labels, kind, monotonicity and temporality. Intern admitted series in a bounded in-memory table by canonical identity so repeated samples avoid per-sample JSON serialization and SHA-256. Reserve memory and cardinality before interning labels or extending heads, indexes or overlap buffers. Reject excess raw series with durable loss accounting; never merge into `__overflow__`. Bound samples older than the newest of their series by the late window, and bound samples overlapping sealed blocks by bytes and count per partition until the next seal. Samples out of order only within the WAL sort on seal and are not overlap. Reject excess with a reason. Sort by event time then write sequence and keep timestamp ties distinct.

Append self-framed CRC32C binary `WAL2` records (preallocated via `fallocate` where supported) with strictly increasing store-wide write sequences, writing each new `SeriesDef` strictly before any sample frame referencing it. Persist the high-water mark through restart and pruning. Honor configurable `[signals.metrics].sync_interval` (default `"1s"` grouped `fdatasync`, `"0s"` strict per-batch sync; overridable per stream, awaiting the strictest durability class in a mixed request). Under grouped sync, WAL frames become visible on write and update the manifest only on block seal, compaction, pruning, or clean shutdown; unclean recovery scans active `WAL2` frames forward by CRC32C, ignores uncommitted torn tails, and records a durable `power_loss_gap` for any lost acknowledged range. Use `CLB3` (req-p2b004) for new immutable blocks while keeping existing `CLB2` and v1 blocks readable. Never infer commitment from file size.

Only the owner schedules maintenance. Seal bounded in-memory head buffers or committed WAL at threshold or partition rollover into L0 by event partition without reading historical blocks. Keep manifest `width_ns` fixed at 1–2 hours for admission, late accounting and L1 over half-open Unix epoch windows. Schedule L1 when eight L0 inputs accumulate or a partition ends with pending L0 data, merging all seals and existing L1 into one L1 (promoting a lone closed seal too; treating legacy blocks as L0 and splitting crossing inputs atomically). Once a UTC day ends plus configured lateness, combine its L1 data into one 24-hour L2, splitting non-dividing L1 windows at midnight and forcing straddling partitions before closing the day; include existing L2 when late/backfilled rows reopen a day. Drain eligible work oldest first in bounded slices between WAL commits. Prune whole blocks by actual max event time below cutoff or oldest first under byte pressure (allowing < 1 extra day at the age boundary for daily blocks). Record exact unique losses and bounds once even across overlap.

Stream sorted cursors with a bounded fan-in heap, remap IDs by canonical identity, spill sorted runs when needed, and stream footer construction within combined resident memory and global/metric byte caps (preserving WAL headroom; never exceeding 4 MiB per manifest). On insufficient space or memory discard unpublished work and defer with a reason. Preserve epoch, high water, loss and pruning ledgers, ties and stale markers; collapse only identical sequence copies and abort on conflict or corruption. Fsync staged outputs, rename to fresh immutable names, sync the parent, then write, fsync, rename and directory-sync the versioned manifest; fsync temporary `CURRENT`, atomically replace `CURRENT` and sync its parent before `reclaim()` removes superseded files. Recheck pinned generation before publication, stop mutation on uncertain publication until recovery validates `CURRENT`, and clean orphans only after validation.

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

### MODIFIED req-p2b002 @ sha256:bb4c8dbbb80f: Lock-free raw snapshot

Pin one manifest and open its blocks (`CLB3`, `CLB2`, or legacy v1) and active `WAL2`/v1 prefixes without a writer or lock. Retry discovery as a unit within a finite budget on reclamation races. Validate lengths, checksums (SHA-256 for blocks, CRC32C per `WAL2` frame) and index integrity before trusting exclusions. Return each retained committed sequence once across WAL and block overlap. Conflicting copies, missing ranges, short reads, corruption, pruning, and `power_loss_gap` entries yield explicit gaps; if no snapshot answers, report unavailable. Use bounded `pread` first; correctness must never require `mmap`, and only `performance` may use mappings where truncation-induced `SIGBUS` is precluded. Record an interval-to-raw `cutover_ns` gap (`raw history before cutover unavailable`) only when legacy interval metrics actually preceded raw storage; a freshly initialized raw-only store with no legacy interval history does not fabricate cutover gaps for backfilled historical timestamps.

Push safe necessary equalities on `metric_name`, `service` and exact labels from each `MetricPlanV1` selector, CLI read and diagnostic into storage, including lookback and offset windows. Intersect postings within conjunctions and union alternatives, keeping candidates when missing labels can match or negation/regex prevents exact lookup; check actual dictionary identities and reapply full predicates to rows.

For each `CLB2`/`CLB3` file check regular file size against manifest, bound trailer ranges then pread header, trailer and footer. Verify digest before bounded decompression and validate directory, postings and runs before any exclusion. Stream large indexes in bounded passes and read only groups whose ID and event ranges intersect candidates, except for overlap verification. Verify every touched group SHA-256 before decoding, and check decoded lengths, order, counts, IDs, sequence membership and extrema before emitting. Validate active `WAL2` frames via CRC32C and legacy v1 WAL prefixes with existing checks. No selective result certifies untouched payloads; full scans verify every group and reconstruct runs. Report mismatch, short read or corruption as a bounded gap with reason and source, never an empty complete answer.

Merge authenticated run streams, WAL intervals and validated v1 sequence sets across the entire snapshot including excluded times. Count skipped groups via authenticated counts reconciled to block runs. Count each sequence once and require union size equal to `retained = high - pruned - damaged` with all IDs in `1..=high`. For actual intersections decode all potentially contributing groups, compare canonical records bitwise per repeated sequence before filtering, and suppress conflicts with explicit gaps. Bound overlap state in passes and charge index, I/O, decoding, deduplication, evaluation and output against plan limits in both profiles; report exhaustion as incomplete. Preserve coverage, reasons, sources tried, privacy defaults and exits 0 complete, 3 partial or unverified, 1 unavailable and 2 usage.

- Verified-by: `test:rust/crates/vela-fs/src/raw/tests.rs::indexed_mixed_store_matches_scan_and_skips_payload_ranges`
- Verified-by: `test:rust/crates/vela-fs/src/raw/tests.rs::daily_time_admission_reads_only_intersecting_groups`
- Verified-by: `test:rust/crates/vela-fs/src/raw/tests.rs::interleaved_index_passes_preserve_group_exclusions`
- Verified-by: `test:rust/crates/vela-fs/src/raw/tests.rs::repeated_block_fingerprints_cross_batch_boundary`
- Verified-by: `test:rust/crates/vela-fs/src/raw/tests.rs::corrupt_group_trailer_header_and_reauthenticated_footer`
- Verified-by: `test:rust/crates/vela-cli/tests/compute.rs::raw_metric_cli_diagnostics_plans_and_privacy`
- Verified-by: `test:rust/crates/vela-fs/src/raw/tests.rs::concurrent_readers_only_observe_committed_prefixes`
- Verified-by: `test:rust/crates/vela-fs/src/raw/tests.rs::damage_tails_and_unpublished_files_are_not_commit_proof`
- Verified-by: `test:rust/crates/vela-fs/src/raw/tests.rs::identical_overlap_conflict_and_missing_ranges`

### MODIFIED req-p2b004 @ sha256:67d2a59dcc9e: Compact raw metric block wire format

Within `raw-metrics-v1/`, keep manifest `version: 1` and existing names. Optional frame `format` defaults to 1 (legacy block or WAL); immutable blocks use `2` (`CLB2`) or `3` (`CLB3`), and active binary WAL segments use `WAL2` framing. Require offset zero and `level` in `0..=2` for format 2/3 blocks. Reject unknown formats or inconsistent magic. Keep v1 frame limits; `len` is exact file length and `decoded` sums raw group and footer sizes. Check all arithmetic before seeking, allocating or converting to host sizes.

Use little-endian fixed integers, shortest unsigned LEB128 `V`, ZigZag `i64` as `S`, `V`-prefixed variable bytes/lists, UTF-8 strings, one-byte tags/booleans, 32-byte SHA-256 digests, and raw IEEE binary64 bits. Reject overflow, noncanonical encodings, unknown tags, trailing data and inconsistent lengths.

1. **Envelope & trailer**: Write 8-byte header (`CLB2` or `CLB3`, level byte, three zero bytes), contiguous zstd-compressed groups (each one independent zstd frame, `<= 1 MiB` window), compressed footer, and fixed 24-byte trailer (`footer_offset`, `compressed_bytes`, `decoded_bytes`). Manifest `digest` is SHA-256 over header, compressed footer, and trailer; pin exact `first`, `last`, `min_ns`, `max_ns`, and unique `count` in the checksummed manifest.
2. **Footer, postings & directory**: Preserve `CLB2` footer order (five extrema as `V`, sorted distinct `Series` dictionary assigning dense `u32` IDs, SHA-256 domain-tagged label postings with delta-varint IDs, contiguous group directory with per-group SHA-256 and ID/time extrema, and sorted disjoint sequence runs).
3. **`CLB2` groups**: Retain full read compatibility for existing `CLB2` groups (64–256 KiB decoded, per-chunk `sequence`/`event_ns`/`received_ns`/`start_ns` DoD, packed flags, and tags 0..=4).
4. **`CLB3` SOTA columnar groups**: Target 256 KiB decoded groups (split at row boundaries before 512 KiB, allowing single oversized rows within 32 MiB) and 1,024–4,096 sample chunks per series. Each group begins with a delta-varint **shared batch table** `[(seq_base, received_ns, common_event_ns)]` capturing ingest batch headers shared across series. Each chunk encodes `V` series ID, `V` positive row count, metadata mode (referencing shared batch `(batch_id, slot)` + `event_ns` offset with 0-offset fast path, or direct DoD fallback for unbatched rows — reconstructing exact `sequence`, `event_ns`, and `received_ns` bit-for-bit), constant-flag fast paths for `start_ns`, `explicit_time`, and `flags`, and one value codec tag:
   - `Tag 0` Constant (`Stale`, `Int`, or bit-identical `Double`);
   - `Tag 1` Integer 2nd-order DoD (wrapping `i64` second differences);
   - `Tag 2` **Decimal 2nd-order DoD** (`scale = 10^k` for `k in 0..=9` using 2nd-order ZigZag differences on scaled `i64`, selected only when `(n as f64 / factor).to_bits() == bits` holds bit-for-bit for every row including `-0.0`);
   - `Tag 3` **Bit-level Gorilla/Chimp XOR** packing leading/trailing zero runs for arbitrary non-decimal IEEE-754 doubles (preserving exact NaN payloads and `-0.0`);
   - `Tag 4` Histograms (preserving explicit/exponential schemas, bounds, zero thresholds, and exact bucket counts, with delta-encoded monotonic counts where smaller).

- Verified-by: `test:rust/crates/vela-fs/src/raw/tests.rs::golden_mixed_store_and_pinned_reclamation`
- Verified-by: `test:rust/crates/vela-fs/src/raw/tests.rs::golden_histogram_payloads_preserve_nan_and_signed_zero`
- Verified-by: `test:rust/crates/vela-fs/src/raw/tests.rs::exact_columns_flags_predictors_and_decimal`
- Verified-by: `test:rust/crates/vela-fs/src/raw/tests.rs::corrupt_group_trailer_header_and_reauthenticated_footer`
- Verified-by: `test:rust/crates/vela-fs/src/raw/tests.rs::manifest_rejects_invalid_format_level_and_offsets`

### MODIFIED req-b20028 @ sha256:0c5e1c4e9163: Storage and signals defaults

Default data directory is `/var/lib/vela`, global maximum 2 GiB and maximum
streams 64. Logs and metrics are enabled by default. Logs retain 72 hours with
512 MiB per-stream cap, 8 MiB segments, one-hour rotation, 60-second idle seal
(`seal_idle = "60s"`, `"0s"` disables), and configurable grouped `sync_interval`
(default `"250ms"` on current LogFs; `"0s"` forces per-batch sync). Metrics
retain seven days with 256 MiB cap and configurable grouped `sync_interval`
(default `"1s"`, `"0s"` forces strict per-batch sync). Traces default to `off`,
with 1,000 ms slow threshold, 24-hour age, 128 MiB per-stream cap, 60-second
idle seal, 16 KiB `Diagnostic` payload cap, pending-ancestor LRU defaults of
64,000 entries and 60 s TTL (hard resident ceiling ≤ 4 MiB), optional per-kind
slow thresholds, optional additive `keep_if`, and opt-in `red_metrics` (default
`false`, flush interval `15 s`, per-service series cap default `2,000` with
minimum `32`, global RED series cap `16,000`, global RED service cap `64`, and
accumulator RAM ceiling ≤ 4 MiB). Preflight must reject `red_metrics.enabled =
true` when `signals.metrics.enabled = false` or when neither global
`signals.traces.mode` nor any `[[streams]]` override enables traces, and reject
per-service RED caps below the reserved overflow floor.

Each `[[streams]]` override may override `max_age` (including `"0"` for
age-unlimited retention bounded by byte caps), `max_bytes`, `sync_interval`,
`seal_idle`, `traces.mode` (`off | errors_slow | summary | full`), and
`traces.slow_threshold_ms` while inheriting every omitted field from global
defaults. Policy resolution happens per canonical `service.name` before trace
selection, RED processing, and stream opening.

Include raw WAL, blocks, indexes, loss metadata and compaction headroom in
metric and global byte limits. Validate finite positive caps for active
series, unique labels, resident bytes, overlap chunks and late window plus a
block width of 1–2 hours. Reject inconsistent budgets. Require explicit sizing
for 30 days. Surface early eviction as a gap.

- Verified-by: `test:rust/crates/vela-server/src/config.rs::raw_budgets_and_retention_preflight`
- Verified-by: `test:rust/crates/vela-fs/src/raw/tests.rs::byte_eviction_preserves_proof_and_records_gap`
- Verified-by: `test:rust/crates/vela-server/src/config.rs::diagnostic_and_red_preflight`

### MODIFIED req-7m3q6v @ sha256:67779bf3c77a: Acknowledge local outcomes

Successful requests return HTTP 200 (empty Protobuf response or JSON
object). Intentional trace-policy drops are counted separately from
rejections. Partial success returns HTTP 200 with signal-specific rejected
counts and error message, including decode and ingest rejections; JSON
int64 counts are decimal strings. A partial success is not a request to
retry the batch. If a storage durability failure occurs after an update
has become visible, the explicit nonretryable storage failure path returns
500 INTERNAL rather than retryable 503, avoiding replay of committed metric
deltas. This is not an exactly-once guarantee or per-request fsync guarantee.

For raw metrics wait for WAL append visibility honoring the configured
`sync_interval` (default `"1s"` grouped `fdatasync`; `"0s"` forces strict
per-batch durable publication before acknowledging accepted points) and
expose `synced_through` durability progress alongside `power_loss_gap`
detection on unclean restart. Allow bounded group commit. Classify uncertain
post-visibility publication as nonretryable (HTTP 500). Keep log sync proof
separate.

For a fully accepted single-stream log batch on the pull socket return
an additive `Vela-Log-Position` HTTP header carrying stream, epoch,
generation and exclusive end byte. Bind it to that append under writer
serialization. Preserve standard response bodies. Withhold receipts on
overflow routing, partial success, rejection or uncertain append.

Expose per-stream `synced_through` positions in GET `/stats` under
`storage`, bounded by stream admission and without journal contents.
Report counters and watermarks live. Serve disk totals from an earlier scan
of bounded age, so polling for proof never waits on or repeats a store scan.
A puller or fetcher may advance a checkpoint or retire an upstream
object only after full acceptance and a matching stream and epoch
watermark at or beyond every associated receipt. Missing, malformed,
stale or incomparable proof blocks retirement. Poll with bounded
backoff and deadline. Neither HTTP 200 alone nor remote delivery proves
sync. Retention can still expire previously durable data.

- Verified-by: `test:rust/crates/vela-server/src/server.rs::round14_empty_logs_json_string_partial_success_and_decode_drop_stats`
- Verified-by: `test:rust/crates/vela-server/src/server.rs::pull_unix_socket_emits_log_position_receipt_and_stats_synced_through`
- Verified-by: `test:rust/crates/vela-cli/tests/pull.rs::unread_body_503_honors_retry_after_despite_connection_reset`
- Verified-by: `test:rust/crates/vela-server/src/server.rs::log_sync_receipt_vector_matches_openapi_and_parser`
- Verified-by: `test:rust/crates/vela-server/src/store_manager.rs::stream_sync_position_validates_deserialization_and_covers`
- Verified-by: `test:rust/crates/vela-cli/src/pull/transport.rs::ambiguous_http_responses_never_confirm_acceptance`
- Verified-by: `test:rust/crates/vela-server/src/server.rs::metric_http_retryability_matches_publication_state`
- Verified-by: `test:rust/crates/vela-cli/tests/pull.rs::retry_then_wait_for_same_epoch_and_crash_before_checkpoint`

## Verification

- Verified-by: `check:check`
- Verified-by: `check:release-tooling-check`
- Verified-by: `manual:Run just bench-sota after Phase E1; confirm metrics storage <= 1.46 B/sample (target <= 0.9 B/sample), ingest CPU <= 0.78 s/1M samples, all 3 metrics queries return complete ground-truth answers, and crash-recovery / CLB2+CLB3 differential tests pass.`
