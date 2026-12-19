# Phase E2: Columnar logs and traces (`VLC1`), Binary Fuse indexing, vectorized execution, and metrics range-rate fusion

## Context

Phase D (Unix `query_socket`) and Phase E1 (`WAL2` + `CLB3`: `0.917 B/sample` in L1, `0.855–1.19 s/1M` ingest CPU) closed transport and metrics storage gaps. Post-Phase-E1 `just bench-sota` shows remaining bottlenecks come from row-oriented `.jsonl.zst` sealed segments (`struct` `128.2 B/rec`, `loghub` `19.2 B/rec`, `traces` `170.4 B/span`), uncached per-query index reads (`window_service` `23–40 ms`, `trace_by_id` `191 ms`), row-by-row JSON parsing (`attr_eq`/`groupby` `275–400 ms`, `error_group_topk` `7.5–7.8 s`, `loghub.phrase` `802 ms`), uncompacted clock-boundary L0 metric blocks (`2.26–2.63 B/sample`), and per-step label churn in `vela-compute` (`sum_by_rate_range_1h` `65.7 ms`).

## Options & Trade-offs

1. **Keep `.jsonl.zst` + inverted sidecars** — rejected: still parses JSON lines on projections/group-bys and cannot hit columnar storage targets.
2. **Replace per-stream directories with a new partitioned engine immediately** — rejected: breaks `Vela-Log-Position`, `.len` sidecars, per-stream retention, and discovery in one blast radius.
3. **Chosen: seal per-stream generations into immutable single-file columnar segments (`seg-<n>.col`, magic `VLC1`) with v8 `.idx.json` commit markers**, paired with a process-wide bounded footer/index LRU cache, mergeable vectorized columnar execution, explicit config-backed `vela maintain --force-compact`, and step-batched series-major metric fusion. Preserves active `.jsonl`/`.len` receipts (`req-8n5r3x`), retention (`req-7q4n8m`), lock-free offline reads (`req-5v9k2h`), and full v5–v7 `.jsonl.zst` compatibility.

## Decision & Invariants

1. **`VLC1` wire format (`seg-<n>.col`, version 1) & hard decoder bounds**:
   - Little-endian fixed ints, shortest unsigned LEB128 varints, explicit codec tags. Hard caps checked BEFORE allocation/decompression: `footer_compressed_len <= 16 MiB`, `footer_decoded_len <= 32 MiB`, zstd window `<= 1 MiB`, `block_count <= 65_536`, `dedicated_keys <= 64`, decoded block cap `<= 16 MiB` (allowing one oversized record up to `MAX_RECORD_LINE_BYTES` = 2 MiB), bounded dictionary expansion (`<= 16 MiB`) and filter scratch (`<= 8 MiB`). Validate every nested count/length via checked conversion, `count <= remaining_bytes`, and cumulative memory budget BEFORE any `Vec` allocation; reject malformed/overlapping/non-contiguous chunk ranges (`[16 .. footer_offset)`).
   - **Envelope**: 16-byte header (`b"VLC1"`, `version: u16 = 1`, `flags: u16 = 0`, `generation: u64`), contiguous row-group blocks (target `4,096–8,192` rows; short final, byte-limited, single-record, and empty/definition-only generations permitted), zstd-compressed binary footer, and fixed 64-byte trailer (`magic = b"VLC1END\0"`, `seal_id: [u8; 16]`, `generation: u64`, `footer_offset: u64`, `footer_compressed_len: u64`, `footer_decoded_len: u64`, `block_count: u32`, `flags: u32`). Each column chunk is independently zstd-compressed with its expected decoded `CRC32C` and `(offset, compressed_len, decoded_len)` stored in its footer entry.
   - **Metadata-only trust**: on cache miss, read header (16 B), trailer (64 B), and compressed footer from the same open FD; verify `generation`/`flags` match across header/trailer, file length equals `footer_offset + footer_compressed_len + 64`, and `SHA-256(header || compressed_footer || trailer) == footer_sha256` from the checksummed v8 `.idx.json`. Zero data chunks are read to establish trust.
2. **100% lossless `LogRecord` & committed `Position` fidelity**:
   - Persist epoch marker runs `(epoch, marker_byte)`, original committed line byte bounds `(start_byte, end_byte)` (delta-varint), and definition bindings (including absent epochs, redefinitions, compact/full/unknown definitions) so `Position` and `OriginId` match pre-seal raw files identically.
   - Structural columns: `effective_ns` (checked wide delta/DoD or raw `u64`), source-time presence + explicit-zero flags + `received`/`observed` deltas, `ordinal` (stride-1 fast path), `def_id`, `level`, `severity_number`, `severity_text`, `flags`, dropped counts, scrub/redaction provenance, `service_id`, `event_name_id`, `code`, `trace_id` (raw 16 B per-block dict + lossless string fallback for non-hex/legacy IDs), `span_id` (raw 8 B + lossless string fallback), `parent_span_id` (in-block row-index varint or raw 8 B / string fallback).
   - Typed `otel.span` columns: `span_kind`, `span_status`, `span_name`, `duration_ms` (exact IEEE-754 `f64` bits, or derived from `end_ns - start_ns` only when bit-exact; footer stores conservative `Option<f64>` `max_duration_ms`), `start`/`end` deltas, `projection_tier`, `parent_provenance`, `status_message`, `truncation_flags`, `events_links_json`.
   - Typed `body`/`msg` column: UTF-8 string, typed OTLP JSON, or empty. Deterministic lossless CLP template splitting applies strictly to UTF-8 strings only when byte-exact reconstruction matches every row bit-for-bit; otherwise raw dict/zstd fallback.
   - Dynamic attributes: top-K (`<= 64`) frequent keys per block get dedicated typed columns (`Bool`/`Int64`/`Float64`/`String`/`MixedJson`); long-tail keys spill into one compact overflow column. Mandatory `residual_json` column stores any difference whenever typed reconstruction would diverge from the canonical stored record.
3. **No-false-negative pruning, joint counts & versioned `BinaryFuse8` (`v1`)**:
   - Per-block footer stores joint `(service_id, level, count)` tuples (not separate marginals), time bounds, `max_duration_ms`, complete logical reachable path presence set (matching `req-bk7x2m`, bounded with `key_directory_overflow` flag disabling absence pruning when exceeded), `over_budget_keys`, and `has_noncanonical_id` flags.
   - Versioned pure-Rust `BinaryFuse8` (`v1`): wire layout `version: u8 = 1`, `seed: u64`, `segment_length: u32` (`len`, power of 2, `mask = len - 1`), `segment_count: u32`, `segment_count_length: u32` (`scl`), `V`-prefixed `fingerprints: [u8]`. Domains: `0=trace_id, 1=span_id, 2=text_trigram, 3=text_word, 4=attr_pair, 5=code`. Hash: `key64 = u64::from_le_bytes(SHA256(domain:u8 || len_le_u32 || bytes)[0..8])`, `h = splitmix64(key64.wrapping_add(seed))`; indices `h0 = ((h as u128 * scl as u128) >> 64) as usize`, `h1 = (h0 + len) ^ ((h >> 16) as usize & mask)`, `h2 = (h0 + 2*len) ^ ((h >> 32) as usize & mask)`; fingerprint `f = (h ^ (h >> 32)) as u8`; hit iff `fp[h0] ^ fp[h1] ^ fp[h2] == f`. Validate geometry before probe, self-verify every inserted key after build, pin nonzero-seed golden vectors in tests, and omit on build failure or unknown version.
   - **Unified `v2` text tokenizer** shared by writer and reader: ASCII case-folded **alphanumeric** `[0-9a-z]` runs (`>= 3` bytes), indexing all overlapping 3-byte trigrams plus delimited whole runs. Unsupported/short probes or unknown versions disable negative pruning.
   - **Sound logical-path, ID, CLP & segment pruning**:
     - Prune attribute equality ONLY when the logical path is proven absent (and `!key_directory_overflow` and not shadowed by resource/structural precedence) OR not in `over_budget_keys` and excluded by trusted filter, OR via physical column dictionary/zone-map ONLY when that column is proven the sole exhaustive reachable source of the logical path in the block (no nested object, overflow, resource, or structural alias) or every reachable source is jointly checked.
     - Segment-level filters cover ALL blocks; if ANY block omits/overflows a key or filter, propagate unknown/omitted to segment level (never pruning on partial coverage).
     - ID filters index domain-tagged canonical/folded strings (or disable binary-only negative probes whenever `has_noncanonical_id` or application `span_id` fallback occurs).
     - CLP template pruning: if a template literal itself contains the folded needle, all its rows match immediately; otherwise never skip a template with variables unless the block's trusted `v2` trigram filter excludes the needle, and evaluate candidate rows against ASCII-folded reconstructed text (or an equivalent cross-boundary literal+variable matcher) with `memchr::memmem`.
4. **Bounded resident footer cache & fresh discovery**:
   - Hard cap `min(64 MiB, remaining available process memory headroom)` after reserving writer, queue, other resident index, and in-flight request budgets (`req-rm5h9d`), with `<= 16 MiB` per entry, charging retained AND pinned in-flight allocations until release, evicting or bypassing caching whenever headroom is insufficient.
   - v8 `VLC1` key: `(path, len, seal_id, footer_sha256, dev, ino, mtime, ctime)`. v7 `.blocks` key validates BOTH `.blocks` and `.idx.json` `(dev, ino, mtime, ctime, len, idx_meta_checksum, seal_id, payload_len)`. Evict on unlink/prune.
   - Discovery validates each stream directory individually, refreshes active `.len` and `pruned.json` independently, and retries up to 3 times on `ENOENT`/identity change (bypassing ambiguous cache hits or reporting a gap if retries exhaust).
5. **Mergeable vectorized execution & step-batched series-major metric fusion**:
   - Per-block dense dict-code `GROUP BY` runs ONLY when `Engine::mergeable()`, predicates depend solely on pushed columns, every selected row in the block shares the exact same window membership bitmap AND `Engine::ignores_time()` holds (for representative-timestamp batch merge), grouping keys have exact missing/invalid handling, and reducers are associative; otherwise fall back to ordered projected `RowSlots` preserving global admission and overflow accounting.
   - Series-major `MetricPlanV1` fusion runs ONLY for `sum|count|avg|min|max` over `rate|increase|*_over_time` of a single `select` node with NO subqueries, NO binary joins, NO histograms, and NO classic `le`-labeled counter buckets (`classic_resets` excluded), verifying post-rollup nameless label uniqueness (`METRIC_DUPLICATE`) and preserving canonical reduction order. Execute in bounded step batches (e.g. 16–64 steps), admitting accumulator memory upfront, charging per-step evidence/window/work/output/pacer limits, and emitting only completed prefix steps with `compute_budget_exceeded` on exhaustion.
6. **Config-backed `vela maintain --force-compact` & borrowed OTLP ingest**:
   - `--force-compact` (mutually exclusive with `--verify`) requires `--config` (or persisted validated policy) for authoritative disk/resident/lateness/width budgets; resolves `--dir` / `--data-dir` to the single canonical `raw-metrics-v1` root (rejecting missing/mismatched stores), preserves `EvidenceAccess`/ACLs, acquires `owner.lock` BEFORE any mutation, calculates headroom first, promotes open and closed L0 partitions (`>= 1` L0 input) to L1 in bounded slices until done or deferred (never deleting retained evidence on space deferral).
   - Borrowed OTLP log/trace ingest avoids intermediate `serde_json::Value` map churn while preserving pre-persistence scrubbing (`req-b20011`, `req-e1d001`).

## Migration / Compatibility

- Active files (`active-<n>.jsonl`, `.len`, `Vela-Log-Position`), `pruned.json`, `policy.json`, and `raw-metrics-v1/` remain compatible; legacy v5–v7 `seg-<n>.jsonl.zst` + `.blocks` stay 100% readable and verifiable.
- **Crash-safe publication & recovery (`req-6p2t8d`)**: reserve full peak bytes (`.col` + `.idx.json`) before staging; write with no-follow evidence writers preserving `EvidenceAccess`/ACLs (`seg-<n>.col.tmp` -> `fsync` -> rename `.col` -> v8 `.idx.json.tmp` carrying `raw_prefix_sha256` & `raw_prefix_len` -> `fsync` -> rename `.idx.json` -> `sync_dir` -> unlink raw). Retain raw on reservation/write failure.
- When both raw and `.col` coexist after a crash, NEVER retire or hide raw on footer trust alone: validate every `.col` chunk `CRC32C` AND verify `SHA-256(committed_raw_prefix) == raw_prefix_sha256` (plus record count) before retiring raw; preserve conflicts as unreadable on mismatch. Never delete an indexless `.col` unless an equivalent committed raw copy or durable pruning is proven; otherwise preserve the file, reserve its generation number, and report incomplete coverage.

## Delta

### MODIFIED req-y4m7c2 @ sha256:747474eeecc1: Generation lifecycle

Each stream has `policy.json` and numbered `active-<n>.jsonl` raw
generations (zero-padded generation numbers), with committed-length
sidecars (`.len`). Rotation on size, age or idleness (no record for
`seal_idle_seconds`, default 60, `0` disables, in a generation of at least
64 KiB; only between batches) seals a generation, reserving full peak bytes
and publishing immutable columnar `seg-<n>.col` (`VLC1`) and its version 8
`.idx.json` commit marker (preserving `EvidenceAccess`/ACLs via no-follow
writers, syncing payload, index, and parent directory in order) before
retiring raw input; retain raw on failure. `vela serve`'s `StreamManager`
periodically invokes idle sealing on open log and trace streams so idle
generations seal without waiting for offline `vela maintain`. Generation
identity comes from filenames rather than trusting the index's file field.
Readers select one verified representation per generation (`seg-<n>.col`,
legacy `seg-<n>.jsonl.zst`, or active raw), never multiple; when raw and
`.col` coexist after a crash, retire or supersede raw only after full chunk
`CRC32C` and `raw_prefix_sha256` replacement validation (`req-6p2t8d`).
Indexless `.col` payloads without a proven committed raw copy or durable
pruning are preserved as unreadable with their generation reserved. Older
`.jsonl.zst` layouts (v5–v7) remain fully readable.

- Verified-by: `test:rust/crates/vela-fs/src/tests.rs::records_are_readable_before_and_after_compression_exactly_once`
- Verified-by: `test:rust/crates/vela-fs/src/tests.rs::legacy_layout_stays_readable_and_sidecar_file_field_is_not_trusted`
- Verified-by: `test:rust/crates/vela-fs/src/tests.rs::idle_generations_are_sealed`

### MODIFIED req-3h6v9k @ sha256:d8bcb8280d7c: Segment indexes

New columnar segment indexes use version 8 (`format: "vlc1"`). Metadata
contains generation filename, min/max effective timestamps, record/byte
counts, joint `(service, level, count)` summaries, ID/code presence,
`seal_id`, payload length, `raw_prefix_sha256`, `raw_prefix_len`,
`footer_sha256`, and a metadata checksum. Trust a version 8 index only when
its checksum matches, `seg-<n>.col` has the indexed generation name and
exact length, and reading the 16-byte header, 64-byte trailer, and
compressed footer from one open file confirms matching `seal_id`,
`generation`, `flags`, exact footer bounds, and `SHA-256(header ||
compressed_footer || trailer) == footer_sha256`; establishing trust reads
zero data chunks. Cache verified immutable v8 footers and v7 block indexes
in a bounded process-wide LRU (`<= min(64 MiB, remaining available process
memory headroom)` after writer/queue/index/request reserves per `req-rm5h9d`,
`<= 16 MiB` per entry, charging retained and pinned in-flight bytes until
release, evicting or bypassing when headroom is insufficient). Validate all
sidecar identities on cache hit (both `.blocks` and `.idx.json` for v7; `(path, len, seal_id,
footer_sha256, dev, ino, mtime, ctime)` for v8) and evict on unlink/prune.
Validate stream directories per directory, refresh `.len`/`pruned.json`
independently, and retry discovery up to 3 times on races before reporting
a gap.

Retain version 7, v6, and v5 decoding and trust checks intact. Indexes may
eliminate impossible matches only when trusted; invalid or incomplete
filters must never silently exclude matches. Integrity mismatches in any
read chunk or frame are reported as unreadable.

- Verified-by: manual:Mix v5, v6, v7 and v8 (`VLC1`), exceed filter budgets, corrupt header, metadata, trailer, footer and column chunks independently, and copy a same-length payload of another seal.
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
`seg-<n>.col` (`VLC1`, version 1) using little-endian fixed ints, shortest
LEB128 varints, and explicit codec tags, partitioned into row-group blocks
(target 4,096–8,192 rows, `<= 16 MiB` decoded per block, allowing short
final, byte-limited, single oversized record up to `MAX_RECORD_LINE_BYTES`,
and empty/definition-only generations). Enforce hard footer/decoder caps
(`footer_compressed_len <= 16 MiB`, `footer_decoded_len <= 32 MiB`, zstd
window `<= 1 MiB`, `block_count <= 65_536`, dictionary expansion `<= 16 MiB`,
filter scratch `<= 8 MiB`, checked count/length `<= remaining_bytes` and
cumulative memory admission before every `Vec` allocation, non-overlapping
contiguous chunk coverage `[16 .. footer_offset)`) BEFORE allocation or
decompression, and verify each touched column chunk's decoded `CRC32C`
against its footer entry.

Preserve 100% lossless `LogRecord` and committed `Position` fidelity:
persist epoch marker runs, committed `(start_byte, end_byte)` line bounds,
definition bindings, source-time presence/explicit-zero flags, `severity_number`,
`severity_text`, `flags`, dropped counts, redaction provenance, exact
`f64` `duration_ms`, raw binary + string-fallback `trace_id`/`span_id`/
`parent_span_id`, deterministic bit-exact CLP template splitting (UTF-8
string bodies only, with raw fallback), top-K (`<= 64`) typed attribute
columns + compact overflow column, and mandatory `residual_json` whenever
typed reconstruction would differ from the canonical stored record.

Store per-block joint `(service_id, level, count)` tuples, conservative
`Option<f64>` `max_duration_ms`, bounded complete logical-path presence
metadata (with `key_directory_overflow` disabling absence pruning),
`over_budget_keys`, and `has_noncanonical_id` flags. Build versioned
pure-Rust `BinaryFuse8` (`v1`: `seed: u64`, `segment_length/count/count_length: u32`,
`V`-prefixed fingerprints, `domain || len_u32 || bytes` SHA-256 + SplitMix64
3-wise Graf & Lemire probe, post-build self-check, golden vectors; omit on
failure) using the shared `v2` ASCII-folded alphanumeric (`[0-9a-z]`)
trigram+word tokenizer for text, domain-tagged canonical/string IDs, and
reachable `(path, value)` pairs (dropping highest-cardinality keys first
under size caps). Propagate any omitted/over-budget block key to segment-level
unknown state so neither segment nor block filters ever false-negative prune.
Retain full read compatibility for legacy v7 `seg-<n>.jsonl.zst` +
`seg-<n>.blocks`.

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
from trusted joint `(service, level, count)` block entries for blocks
wholly inside the range when no other predicates require row evidence;
decode boundary or filtered blocks. Never mix index counts and row decoding
for the same block. Replay and `--verify` read full blocks/generations.

- Verified-by: `test:rust/crates/vela-cli/tests/blocks.rs::answers_do_not_depend_on_the_block_index`
- Verified-by: `test:rust/crates/vela-fs/src/blocks/tests.rs::damage_in_one_block_leaves_the_others`
- Verified-by: `test:rust/crates/vela-core/src/record.rs::intact_records_are_those_that_decode`
- Verified-by: `test:rust/crates/vela-cli/tests/blocks.rs::damage_in_a_skipped_block_does_not_change_a_complete_answer`

### MODIFIED req-bv6c3w @ sha256:77c9408e34c9: On-demand verification and explicit compaction

`vela maintain --verify` reads every sealed segment (`VLC1` `seg-<n>.col`
and legacy `seg-<n>.jsonl.zst`) in full within the background read limit
and checks it against its index: seal binding, `VLC1` header/footer/trailer
SHA-256, every column chunk / frame content checksum, decoded lengths, and
exact record count. It needs no owner lock, runs while the owner is live,
reports each damaged generation, exits non-zero on damage without mutating
disk state, and is mutually exclusive with `--force-compact`. `vela serve`
does not reread sealed segments, and readers ignore legacy `checks.json`.

`vela maintain --force-compact` requires `--config` (or persisted validated
policy) for authoritative global/metric disk caps, resident limits, block
width, and lateness. It resolves `--dir`/`--data-dir` unambiguously to the
existing canonical `raw-metrics-v1` root (rejecting missing or mismatched
stores), preserves `EvidenceAccess`/ACLs, acquires `owner.lock` before any
mutation, computes available headroom first, seals active `WAL2`, and
promotes eligible open and closed L0 partitions (`>= 1` L0 input) into L1
in bounded slices until complete or explicitly deferred (never deleting
retained evidence when space is insufficient).

- Verified-by: `test:rust/crates/vela-fs/src/blocks/tests.rs::verify_reads_every_frame_and_records_nothing`
- Verified-by: `test:rust/crates/vela-cli/tests/blocks.rs::maintain_verify_reports_damage_while_the_owner_runs`
- Verified-by: `test:rust/crates/vela-fs/src/tests.rs::a_leftover_checks_file_is_ignored`

### MODIFIED req-m5h8z2 @ sha256:7b7c987e67bc: Row predicates

Apply inclusive effective-time bounds, minimum severity, service (optional
systemd .service suffix is equivalent), exact code, case-insensitive ASCII
substring in message/code/string fields, and field equality (string value
or serialized JSON). Combine simple predicates and any Boolean filter
conjunctively.

For `--contains`, both writer and reader use the unified `v2` ASCII-folded
alphanumeric (`[0-9a-z]`) tokenizer over every decoded searchable value,
probing only necessary overlapping 3-byte fragments and delimited whole
runs. On `VLC1` segments, trusted `BinaryFuse8` filters, column dicts, and
zone maps may exclude impossible blocks; for CLP template bodies, a literal
match in the template short-circuits positively, while templates with
variables are never skipped negatively unless the block's trusted `v2`
trigram filter excludes the needle (otherwise evaluating candidate rows on
ASCII-folded reconstructed text or an equivalent cross-boundary
literal+variable matcher with `memchr::memmem`). Prune on logical attribute
equality ONLY when the complete logical-path directory
(`!key_directory_overflow`, respecting resource/structural precedence)
proves absence, when `!over_budget` and the trusted filter excludes the
value, or via a physical column dict/zone-map ONLY when proven the sole
exhaustive reachable source of that logical path in the block (or when all
reachable sources are jointly checked); disable negative ID probes whenever
`has_noncanonical_id` or application `span_id` fallback applies. Scan candidates normally on
positives, short/unsupported needles, omitted/unknown filters, legacy
v5–v7, and raw generations, preserving corruption reporting, suffix order,
coverage, and compute-limit charges.

- Verified-by: manual:Compare optimized and forced scans across VLC1, v5-v7, and raw generations for mixed alphanumeric infixes, CLP variable matches, nested/logical paths, noncanonical/attribute IDs, JSON escapes, Unicode, and BinaryFuse8 false positives.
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

## Verification

- Verified-by: `check:check`
- Verified-by: `check:release-tooling-check`
- Verified-by: `manual:Run full 4-dataset just bench-sota after Phase E2 (reporting steady-state, post-maintain, and any deferred compaction honestly); confirm VLC1 + v5-v7 differential parity, committed Position parity, crash/corruption tests, struct <= 105 B/rec, loghub <= 13 B/rec, traces <= 86 B/span, trace_by_id <= 2 ms, attr_eq/groupby/error_group_topk <= 20 ms, and metrics <= 1.0 B/sample with sum_by_rate_range_1h <= 15 ms.`
