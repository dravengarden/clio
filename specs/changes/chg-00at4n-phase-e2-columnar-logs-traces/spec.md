# Phase E2: Columnar logs and traces (`VLC1`), Binary Fuse indexing, vectorized execution, and metrics range-rate fusion

## Context

Phase D (resident Unix `query_socket`) and Phase E1 (`WAL2` + `CLB3` metrics: `0.917 B/sample` in L1, `0.855–1.19 s/1M` ingest CPU) closed the transport and metrics storage gaps. Post-Phase-E1 `just bench-sota` shows the remaining bottlenecks are concentrated in row-oriented `.jsonl.zst` sealed segments for logs and traces, uncached per-query disk index loading, row-by-row JSON parsing during analytical queries, and per-step label/series churn in `vela-compute` metric range aggregations:

- **Storage density**: `struct` `128.2 B/rec` (vs VictoriaLogs `108.3`, ClickHouse `105.6`), `loghub` `19.2 B/rec` (vs `13.4`), `traces` `170.4 B/span` (vs VictoriaTraces `133.1`, ClickHouse `86.3`).
- **Query latency**: `struct`/`traces` `attr_eq` & `groupby_*_topk` `275–400 ms` (vs `0.6–4.1 ms`), `error_group_topk` `7.5–7.8 s` (vs `1.9–19.9 ms`), `trace_by_id` `191 ms` (vs `0.9 ms`), `loghub.phrase` `802 ms` (vs `9.6–18.6 ms`), `window_service` `23–40 ms` (vs `0.7–3.0 ms`), and `metrics.sum_by_rate_range_1h` `65.7 ms` (vs VictoriaMetrics `5.7 ms`, plus L0-uncompacted clock-boundary variance `2.26–2.63 B/sample`).

## Options & Trade-offs

1. **Keep row `.jsonl.zst` + add inverted sidecars** — rejected: still decompresses and parses full JSON lines for projections/group-bys and cannot match columnar compression (`<= 86 B/span`, `<= 12 B/loghub line`).
2. **Replace per-stream directories with a new partitioned engine immediately** — rejected for Phase E2: would rewrite `Vela-Log-Position`, `.len` sidecars, retention/pruning, and multi-stream discovery in one huge blast radius.
3. **Chosen: seal per-stream generations into single-file immutable columnar segments (`seg-<n>.col`, magic `VLC1`) with v8 `.idx.json` commit markers**, paired with a 64 MiB resident verified-footer LRU cache, vectorized columnar execution with dictionary/template pushdown, explicit `vela maintain --force-compact` for `raw-metrics-v1`, and series-major fused `agg(rollup(select))` metric evaluation. Preserves active `.jsonl` + `.len` durability receipts (`req-8n5r3x`), per-stream retention (`req-7q4n8m`), lock-free offline reads (`req-5v9k2h`), and 100% legacy v5/v6/v7 `.jsonl.zst` read compatibility.

## Decision & Invariants

1. **Single-file columnar segment (`seg-<n>.col`, magic `VLC1`, version 1)**:
   - **Envelope**: 16-byte header (`b"VLC1"`, `version: u16 = 1`, `flags: u16 = 0`, `generation: u64`), contiguous row-group blocks (4,096–8,192 rows, bounded `<= 16 MiB` decoded per block, allowing a single oversized record up to `MAX_RECORD_LINE_BYTES`), zstd-compressed binary footer, and fixed 64-byte authenticated trailer (`magic = b"VLC1END\0"`, `seal_id: [u8; 16]`, `generation: u64`, `footer_offset: u64`, `footer_compressed_len: u64`, `footer_decoded_len: u64`, `block_count: u32`, `flags: u32` — verified together with `footer_sha256` from the v8 `.idx.json` commit marker over the header, compressed footer, and trailer bytes; establishing trust reads only the 64-byte trailer and footer, zero data chunks).
   - **Per-column chunk integrity**: every column chunk inside a block is independently zstd-compressed with a 4-byte `CRC32C` over its decoded bytes and exact `(offset, compressed_len, decoded_len)` in the footer; readers check arithmetic and bounds BEFORE allocating, verify `CRC32C` on every touched chunk, and never decompress unreferenced columns.
   - **Typed structural columns + lossless OTLP fidelity**:
     - Fixed columns: `effective_ns` (`u64` checked 2nd-order DoD), `received_delta` (signed delta from `effective_ns`, const `0` fast path), `observed_delta` (presence bitmap + delta), `ordinal` (const stride `1` fast path), `def_id` (per-block dict referencing segment `Definition` table), `level` (packed 3-bit / const / RLE), `service_id` (dict), `event_name_id` (dict), `code` (dict/raw optional), `trace_id` (presence bitmap + per-block 16-byte raw binary dict), `span_id` (presence bitmap + raw 8-byte binary), `parent_span_id` (presence bitmap + in-block parent row-index varint with raw 8-byte fallback).
     - Typed `otel.span` columns (when spans present): `span_kind` (`u8`), `span_status` (`u8`), `span_name` (dict), `duration_ms` (`u64` varint), `start_delta` / `end_delta`, `projection_tier` (`u8`), `parent_provenance` (`u8`), `status_message` (dict/raw), `truncation_flags` (`u8`), and optional `events_links_json`.
     - Typed `body` / `msg` column: preserves exact UTF-8 strings, typed OTLP JSON values, or empty. For UTF-8 string bodies, deterministic lossless **CLP-style template splitting** (separating static ASCII template tokens from typed integer/hex/variable columns) is selected per block **only** when byte-exact reconstruction matches every row's original UTF-8 bytes bit-for-bit; otherwise raw dict/zstd string fallback is used.
     - Dynamic attributes: per block, top-K (`<= 64`) frequent keys get dedicated typed columns (`Bool`, `Int64`, `Float64`, `String` dict/raw, or `MixedJson` fallback when a key has heterogeneous types in that block); remaining long-tail keys spill into one compact **overflow column** (sorted key-dict + typed value list), with an optional `extra_json` column for any remaining legacy/non-canonical fields so every `LogRecord` / `Row` / `OriginId` round-trips 100% losslessly.
   - **No-false-negative pruning & pure-Rust 3-wise Binary Fuse (`BinaryFuse8`)**:
     - Footer stores per-block `(row_count, min_ts_ms, max_ts_ms, min_received_ns, max_received_ns, severity_counts[6], service_counts, max_duration_ms, dedicated_keys, overflow_keys, over_budget_keys)` and per-segment + per-block `BinaryFuse8` filters (~9 bits/key, pure Rust, zero external crates, deterministic bounded construction with omission fallback — never publishing an incomplete filter as complete) for `trace_id` (raw 16 B), `span_id` (raw 8 B), exact `(key, value)` attribute pairs (under every reachable filter path, respecting `over_budget_keys` and `overflow_keys`), and ASCII letter-run 3-byte fragments + delimited whole words for `--contains`.
2. **Resident bounded footer/index LRU cache (`<= 64 MiB` hard cap, `<= 16 MiB` max entry)**:
   - Keyed by `(path, len, seal_id, footer_sha256, dev, ino, mtime, ctime)` with upfront conservative memory accounting (including parsed `Definition`s, block directories, filter arrays, and `Vec` capacities) and explicit eviction on unlink/prune. Trusting a v8 `.idx.json` on cache miss reads only the 64-byte trailer + compressed footer (zero data blocks).
   - Resident `data_dir` stream/generation discovery validates directory `(dev, ino, mtime, ctime)` before reusing cached segment lists, guaranteeing zero stale reads across concurrent rotations or pruning.
3. **Vectorized columnar execution & metrics range-rate fusion (exact equivalence invariant)**:
   - `VLC1` execution pushes `PlanV1` projections, `min_level`, `service`, `span.status`, exact attribute equalities, and `--contains` into block/column pruning, evaluates predicates once per unique dictionary or CLP template entry to build per-block selection vectors, and aggregates dictionary-coded `GROUP BY` columns directly into per-block dense code counters before merging into `Engine`.
   - `vela-compute` adds a series-major vectorized fast path for `sum|count|avg|min|max` (by/without labels) over `rate|increase|*_over_time` of a single `select` node (no subqueries, binary joins, or histograms): precomputes each series' target group key once across all steps and sweeps contiguous `Numbers` slices with a sliding `[lo, hi)` window, preserving exact `req-p2e002` observed counter semantics, stale boundaries, predecessor loss, `Coverage`, `Quality`, and all `[compute.limits]`.
   - Every optimized path must satisfy `optimized_scan == reference_scan` on values, ordering, truncation, and coverage.
4. **Explicit bounded raw-metrics L1 compaction**:
   - `vela maintain --dir <raw-metrics-dir> --force-compact` (and `vela maintain --data-dir <dir> --force-compact`) acquires `owner.lock`, seals active `WAL2`, and promotes eligible L0 blocks into L1 within configured disk/memory budgets using existing atomic `CURRENT` publication. `bench/sota` reports both `steady_state_bytes` (before forced maintain) and `post_maintain_bytes` honestly.
5. **Borrowed OTLP log/trace ingest fast path**:
   - Avoid per-record intermediate `serde_json::Value` map churn when encoding OTLP logs/spans into `active-<n>.jsonl` and sealing `VLC1`, preserving exact pre-persistence PII/secret scrubbing (`req-b20011`, `req-e1d001`).

## Migration / Compatibility

- Zero breaking changes to active files (`active-<n>.jsonl` + `.len` + `Vela-Log-Position`), `pruned.json`, `policy.json`, or `raw-metrics-v1/` (`WAL2`/`CLB2`/`CLB3`).
- New sealed log/trace generations publish `seg-<n>.col` (`VLC1`) + v8 `seg-<n>.idx.json` (atomic `.tmp` -> `fsync` -> rename `.col` -> `.tmp` -> `fsync` -> rename `.idx.json` -> `sync_dir` -> unlink raw); existing v5/v6/v7 `seg-<n>.jsonl.zst` + `seg-<n>.blocks` remain 100% readable and verifiable indefinitely.
- Readers select exactly one representation per generation (`seg-<n>.col` via v8 idx, OR `seg-<n>.jsonl.zst` via v5–v7 idx, OR committed prefix of `active-<n>.jsonl`), never two. Interrupted `seg-<n>.col.tmp` / orphan `.col` without v8 `.idx.json` are ignored/reclaimed cleanly on owner reopen.

## Delta

### MODIFIED req-y4m7c2 @ sha256:747474eeecc1: Generation lifecycle

Each stream has `policy.json` and numbered `active-<n>.jsonl` raw
generations (zero-padded generation numbers), with committed-length
sidecars (`.len`). Rotation on size, age or idleness (no record for
`seal_idle_seconds`, default 60, `0` disables, in a generation of at least
64 KiB; only between batches) seals a generation and publishes an immutable
columnar segment `seg-<n>.col` (`VLC1`) and its version 8 `.idx.json`
commit marker before retiring raw input (syncing payload, index, and parent
directory in order). `vela serve`'s `StreamManager` periodically invokes
idle sealing on open log and trace streams in its background maintenance
loop so idle active generations seal without waiting for offline
`vela maintain`. Generation identity comes from filenames rather than
trusting the index's file field. Readers select one representation of a
generation (`seg-<n>.col`, legacy `seg-<n>.jsonl.zst`, or active raw), not
multiple. Older `.jsonl.zst` layouts (v5–v7) remain fully readable.

- Verified-by: `test:rust/crates/vela-fs/src/tests.rs::records_are_readable_before_and_after_compression_exactly_once`
- Verified-by: `test:rust/crates/vela-fs/src/tests.rs::legacy_layout_stays_readable_and_sidecar_file_field_is_not_trusted`
- Verified-by: `test:rust/crates/vela-fs/src/tests.rs::idle_generations_are_sealed`

### MODIFIED req-3h6v9k @ sha256:d8bcb8280d7c: Segment indexes

New columnar segment indexes use version 8 (`format: "vlc1"`). Metadata
contains generation filename, min/max effective timestamps, record/byte
counts, severity counts, services, ID/code presence, `seal_id`, payload
length, `footer_sha256`, and a metadata checksum. Trust a version 8 index
only when its checksum matches, `seg-<n>.col` has the indexed generation
name and exact byte length, and the 64-byte `VLC1` trailer matches
`seal_id`, `generation`, and footer bounds (verifying `footer_sha256` over
the header, compressed footer, and trailer before trusting block metadata
or filters); establishing trust reads zero data chunks. Cache verified immutable
segment footers and legacy v7 block indexes in a bounded process-wide LRU
cache (`<= 64 MiB` total, `<= 16 MiB` per entry) keyed by `(path, len,
seal_id, footer_sha256, dev, ino, mtime, ctime)` with upfront conservative
memory accounting and eviction on unlink/prune.

Retain version 7 (`.jsonl.zst` seal trailer), v6, and v5 decoding and
trust checks intact. Indexes may eliminate impossible matches only when
trusted; invalid or incomplete filters must never silently exclude
matches. Integrity mismatches, including any damaged column chunk or data
frame that a scan reads, are reported as unreadable even if other rows can
be recovered.

- Verified-by: manual:Mix v5, v6, v7 and v8 (`VLC1`), exceed filter budgets, corrupt metadata, trailer, footer and column chunks independently, and copy a same-length payload of another seal.
- Verified-by: `test:rust/crates/vela-fs/src/tests.rs::round15_full_digest_len_zero_recovery_corrupt_pruned_reopen_and_stats`
- Verified-by: `test:rust/crates/vela-fs/src/tests.rs::round16_meta_integrity_mismatch_orphan_idx_and_duplicate_ledger_keys`
- Verified-by: `test:rust/crates/vela-fs/src/tests.rs::v6_overflow_never_publishes_partial_search_sets`
- Verified-by: `test:rust/crates/vela-fs/src/tests.rs::v6_corruption_is_reported_even_on_negative_probes`
- Verified-by: `test:rust/crates/vela-fs/src/tests.rs::trust_reads_only_the_seal_trailer`
- Verified-by: `test:rust/crates/vela-fs/src/tests.rs::a_same_length_payload_of_another_seal_is_not_trusted`
- Verified-by: `test:rust/crates/vela-fs/src/tests.rs::frames_without_a_content_checksum_are_unreadable`
- Verified-by: `test:rust/crates/vela-fs/src/tests.rs::v6_segments_keep_their_payload_tag_check`

### MODIFIED req-bk7x2m @ sha256:8bb3da42c866: Columnar segment format (`VLC1`) and block indexing

Seal new generations into single-file immutable columnar segments
`seg-<n>.col` (`VLC1`, version 1) partitioned into independent row-group
blocks (4,096–8,192 rows, `<= 16 MiB` decoded per block, allowing one
oversized record up to `MAX_RECORD_LINE_BYTES`). Each column chunk is
independently zstd-compressed with a 4-byte `CRC32C` content checksum and
exact `(offset, compressed_len, decoded_len)` in the authenticated footer;
readers validate all arithmetic and allocation bounds before reading and
verify `CRC32C` on every touched chunk.

Encode structural fields in typed columns (`effective_ns` 2nd-order DoD,
`received`/`observed` deltas, `ordinal` stride, dictionary-coded `def_id`,
`level`, `service`, `event_name`, raw 16 B binary `trace_id` dict, raw 8 B
`span_id`, in-block `parent_span_id` row index with raw 8 B fallback, and
typed `otel.span` metadata). Encode UTF-8 string bodies with deterministic
lossless CLP-style template splitting only when byte-exact reconstruction
matches every row bit-for-bit, otherwise raw dict/zstd string fallback;
preserve non-string OTLP bodies and legacy/extra fields losslessly. Rank
attribute keys per block: top-K (`<= 64`) get dedicated typed columns
(`Bool`, `Int64`, `Float64`, `String`, or `MixedJson` fallback) while
long-tail keys spill into one compact overflow column; record
`dedicated_keys`, `overflow_keys`, and `over_budget_keys` in block
metadata.

Filters may have false positives and never false negatives; omit any filter
that exceeds budget or cannot be built cleanly. Build segment-level and
per-block pure-Rust 3-wise Binary Fuse (`BinaryFuse8`) filters over raw
`trace_id`, `span_id`, ASCII letter-run 3-byte fragments + delimited words
for searchable text, and exact `(key, value)` attribute pairs under every
reachable path (keying non-strings by JSON text; dropping highest-cardinality
keys first under size caps). Prune a block on attribute equality only when
the key is absent from both `dedicated_keys` and `overflow_keys`, or when
the key is not marked `over_budget` and its trusted filter or column
dictionary/zone-map excludes the value. Retain full read compatibility for
legacy v7 `seg-<n>.jsonl.zst` + `seg-<n>.blocks`.

- Verified-by: `test:rust/crates/vela-fs/src/blocks/tests.rs::every_block_decodes_alone_with_its_own_definitions`
- Verified-by: `test:rust/crates/vela-fs/src/blocks/tests.rs::a_search_text_can_start_and_end_within_words`
- Verified-by: `test:rust/crates/vela-fs/src/blocks/tests.rs::no_damage_to_the_index_changes_an_answer_or_panics`
- Verified-by: `test:rust/crates/vela-fs/src/blocks/tests.rs::an_index_of_another_payload_is_not_used`
- Verified-by: `test:rust/crates/vela-fs/src/blocks/tests.rs::without_room_a_segment_is_sealed_without_an_index`
- Verified-by: `test:rust/crates/vela-fs/src/blocks/tests.rs::the_seal_trailer_is_skipped_by_decoders`
- Verified-by: `test:rust/crates/vela-fs/src/blocks/tests.rs::value_filters_never_exclude_a_matching_block`
- Verified-by: `test:rust/crates/vela-fs/src/blocks/tests.rs::nested_and_typed_values_are_reachable_by_equality`
- Verified-by: `test:rust/crates/vela-fs/src/blocks/tests.rs::keys_over_budget_are_marked_and_never_pruned`
- Verified-by: `test:rust/crates/vela-fs/src/blocks/tests.rs::value_filters_are_dropped_before_the_index_is_omitted`

### MODIFIED req-bq4n8t @ sha256:355eb0a1ed29: Block selection and answers from counts

Skip a block (or an unreferenced column chunk inside a `VLC1` block) only
when the trusted footer/block index proves that none of its records match
or that the column is unreferenced. Verify the content checksum of every
touched chunk/frame, reporting a mismatch as unreadable while returning
records from intact blocks. Results, order, truncation, and coverage equal
those of a full scan, except that damage in a skipped block or unreferenced
column is not reported when it cannot change the answer.

Answer counts by service and level, with an optional time range, directly
from trusted block/footer counts for blocks wholly inside the range; decode
boundary blocks. Never mix index counts and row decoding for the same
block. Replay and `--verify` read full blocks/generations.

- Verified-by: `test:rust/crates/vela-cli/tests/blocks.rs::answers_do_not_depend_on_the_block_index`
- Verified-by: `test:rust/crates/vela-fs/src/blocks/tests.rs::damage_in_one_block_leaves_the_others`
- Verified-by: `test:rust/crates/vela-core/src/record.rs::intact_records_are_those_that_decode`
- Verified-by: `test:rust/crates/vela-cli/tests/blocks.rs::damage_in_a_skipped_block_does_not_change_a_complete_answer`

### MODIFIED req-bv6c3w @ sha256:77c9408e34c9: On-demand verification and explicit compaction

`vela maintain --verify` reads every sealed segment (`VLC1` `seg-<n>.col`
and legacy `seg-<n>.jsonl.zst`) in full within the background read limit
and checks it against its index: seal binding, footer SHA-256 (for `VLC1`),
every column chunk / frame content checksum, decoded lengths, and exact
record count. It needs no owner lock and runs while the owner is live,
reporting each damaged generation and exiting non-zero on damage without
mutating disk state. `vela serve` does not reread sealed segments, and
readers ignore legacy `checks.json`.

`vela maintain --force-compact` (for a raw-metrics store or `--data-dir`)
acquires `owner.lock`, seals active `WAL2`, and promotes eligible L0 blocks
into L1 within configured disk and memory caps via atomic `CURRENT`
publication without waiting for the idle `quiet_ns` delay.

- Verified-by: `test:rust/crates/vela-fs/src/blocks/tests.rs::verify_reads_every_frame_and_records_nothing`
- Verified-by: `test:rust/crates/vela-cli/tests/blocks.rs::maintain_verify_reports_damage_while_the_owner_runs`
- Verified-by: `test:rust/crates/vela-fs/src/tests.rs::a_leftover_checks_file_is_ignored`

### MODIFIED req-m5h8z2 @ sha256:7b7c987e67bc: Row predicates

Apply inclusive effective-time bounds, minimum severity, service (optional
systemd .service suffix is equivalent), exact code, case-insensitive ASCII
substring in message/code/string fields, and field equality (string value
or serialized JSON). Combine simple predicates and any Boolean filter
conjunctively.

For `--contains`, use only necessary fragments from ASCII alphanumeric
runs of at least three bytes in the folded needle, indexing those same
runs over every decoded searchable value. A whole-token miss cannot
exclude an infix match. On `VLC1` segments, trusted Binary Fuse filters,
column dictionaries, zone maps, and sound CLP template checks may exclude
impossible blocks or narrow candidate rows (short-circuiting template
literals that already contain the needle and verifying reconstructed text
whenever a match could span variable boundaries). Skip only on a trusted
negative for a required fragment, `trace_id`/`span_id`, or necessary
attribute equality when `overflow_keys` and `over_budget_keys` prove
absence. Scan candidates normally on positives, short/unsupported needles,
missing filters, legacy v5–v7, and raw generations. Preserve corruption
reporting, suffix order, and coverage, charging index and chunk reads to
active compute limits.

- Verified-by: manual:Compare optimized and forced scans across VLC1, v5-v7, and raw generations for infixes, CLP variable boundaries, punctuation, JSON escapes, mixed case, Unicode, attribute equality, overflow keys, nested/typed values, and Binary Fuse false positives.
- Verified-by: `test:rust/crates/vela-fs/src/tests.rs::service_filter_matches_the_same_records_before_and_after_compression`
- Verified-by: `test:rust/crates/vela-core/src/lib.rs::rfc3339_and_service_matching_work`
- Verified-by: `test:rust/crates/vela-fs/src/tests.rs::v6_search_matches_full_scan_with_v5_missing_filters_and_raw`
- Verified-by: `test:rust/crates/vela-fs/src/tests.rs::v6_suffix_retains_conservative_truncation_and_equal_time_order`
- Verified-by: `test:rust/crates/vela-fs/src/tests.rs::attribute_equality_matches_full_scan_with_and_without_value_filters`
- Verified-by: `test:rust/crates/vela-cli/tests/blocks.rs::absent_attribute_values_prune_every_block`

### MODIFIED req-c7m6t9 @ sha256:917771f13642: Tiered zero-alloc execution, shared dispatch, and equivalence

Physical execution separates Tier 0 index/metadata/Binary-Fuse pruning,
Tier 1 specialized typed predicates and vectorized `VLC1` columnar scans,
and Tier 2 compact slot-based register VM execution over reusable projected
`RowSlots` without constructing legacy `Row` or full `serde_json::Value`
trees for unreferenced fields:

- Warm scalar predicate evaluation performs zero heap allocations.
- On `VLC1` segments, read only columns referenced by the plan, evaluate
  predicates once per unique dictionary/CLP-template entry into selection
  vectors, and aggregate dictionary-coded `GROUP BY` columns directly into
  per-block dense code counters before merging into the reduction engine.
- For pure `MetricPlanV1` `sum|count|avg|min|max` over `rate|increase|*_over_time`
  of a single `select` node (without subqueries, binary joins, or
  histograms), fuse evaluation in series-major order: precompute each
  series' target group key once across all steps and sweep its contiguous
  `Numbers` slice with a sliding `[lo, hi)` window, preserving exact
  `req-p2e002` counter semantics, stale boundaries, predecessor loss,
  `Coverage`, `Quality`, and `[compute.limits]`.
- Live `vela serve` compiles active rules into a shared dispatch graph that
  extracts overlapping fields, evaluates shared predicates, and updates
  equivalent reductions once per record.
- Raw-byte prefilters and columnar pushdowns are emitted only when provably
  necessary; optimized execution must match reference execution on both
  results and coverage (`optimized_scan == reference_scan`).
- Integrity checks must report every damaged column chunk or frame that a
  scan reads and preserve v5/v6 payload corruption detection; trusting a v7
  or v8 index reads zero data chunks/frames.

- Verified-by: `test:rust/crates/vela-cel/tests/alloc.rs::both_tiers_are_allocation_free`
- Verified-by: `test:rust/crates/vela-cli/tests/live_alloc.rs::warmed_live_dispatch_does_not_allocate`
- Verified-by: `test:rust/crates/vela-cli/tests/compute.rs::projection_escapes_and_file_local_definitions`
- Verified-by: `test:rust/crates/vela-cli/tests/compute.rs::v5_full_payload_tag_and_pruning`
- Verified-by: `test:rust/crates/vela-cli/tests/compute.rs::catalog_ranges_cohorts_and_parallel_differential`
- Verified-by: `test:rust/crates/vela-fs/src/prefilter.rs::skipped_lines_never_match`
- Verified-by: `test:rust/crates/vela-fs/src/tests.rs::trust_reads_only_the_seal_trailer`

## Verification

- Verified-by: `check:check`
- Verified-by: `check:release-tooling-check`
- Verified-by: `manual:Run full 4-dataset just bench-sota after Phase E2; confirm VLC1 + legacy v5-v7 differential parity, crash/corruption tests, struct <= 105 B/rec, loghub <= 13 B/rec, traces <= 86 B/span, trace_by_id <= 2 ms, attr_eq/groupby/error_group_topk <= 20 ms, and metrics <= 1.0 B/sample with sum_by_rate_range_1h <= 15 ms.`
