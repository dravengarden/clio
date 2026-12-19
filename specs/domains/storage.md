---
type: domain
status: accepted
description: Single-owner log, span and raw metric storage, recovery, indexing and retention.
---

# Log, span and raw metric storage

The [record identity contract](records.md) specifies file-local epoch markers. The owner commits a marker with the first record of each new epoch. Record ordinals exclude definitions and remain stable through compression.

### req-5v9k2h: Exclusive ownership and independent reads

Only the writer or explicit ingestion/maintenance owns a stream's
`owner.lock`; a second owner is refused. Read-side scans work with the
owner running or absent and do not lock the stream.

- Verified-by: `test:rust/crates/vela-fs/src/tests.rs::second_owner_is_refused_and_maintain_reports_busy`

### req-y4m7c2: Generation lifecycle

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
- Verified-by: `test:rust/crates/vela-fs/src/tests/columnar.rs::recovery_completes_every_interrupted_seal`
- Verified-by: `test:rust/crates/vela-fs/src/tests/columnar.rs::raw_is_only_retired_for_an_equal_and_intact_payload`
- Verified-by: `test:rust/crates/vela-fs/src/tests.rs::a_seal_that_does_not_hold_never_retires_its_raw_generation`
- Verified-by: `test:rust/crates/vela-fs/src/tests.rs::a_generation_with_two_copies_is_read_once`

### req-8n5r3x: Committed prefix and durability

Read only the committed active prefix where length metadata is available;
current length sidecars alternate checksummed slots.
A torn or ambiguous length must not silently authorize extra data. When the
file is shorter than its newest length, read up to the older one and report the
loss. Appends
and their length updates are not fsynced per batch. Rotation syncs raw
data and length before compression; compressed payload and atomic metadata
publication use sync boundaries. Logical file-granularity consistency is
not transactional database durability: a sudden power loss can lose the
unsynced active tail, including acknowledged records.

For tracked log appends, order positions by generation and committed end
byte within a unique stream and writer epoch. Group pending syncs on a
bounded timer even when idle, and at rotation. Advance `synced_through`
only over a contiguous prefix after data, covering length metadata and
required directory entries are synced in that order. Preserve the proven
prefix through later length-slot reuse and generation replacement.
On any failed sync retain only proven progress and surface the error: a
stream that syncs every batch then fails the request as non-retryable, and a
shutdown does not report a clean drain. Accept nothing after the sync of a
shutdown.
Never compare across epochs. Change epoch on restart, rollback or stream
recreation to prevent reused offsets from confirming lost writes.

- Verified-by: manual:Inject data, length and directory sync faults and crash across slot reuse, idle flush and rotation.
- Verified-by: `test:rust/crates/vela-fs/src/tests.rs::len_sidecar_bounds_committed_prefix_and_prevents_reopen`
- Verified-by: `test:rust/crates/vela-fs/src/tests.rs::grouped_sync_enforces_order_and_retains_proven_prefix_on_injected_faults`
- Verified-by: `test:rust/crates/vela-fs/src/tests.rs::continuous_ingestion_does_not_starve_grouped_sync_deadline`
- Verified-by: `test:rust/crates/vela-fs/src/tests.rs::reopen_unsynced_tail_syncs_before_slot_reuse_and_refuses_reuse_on_sync_fault`
- Verified-by: `test:rust/crates/vela-fs/src/tests.rs::a_lost_tail_does_not_hide_what_was_synced_before`
- Verified-by: `test:rust/crates/vela-fs/src/tests.rs::a_batch_that_was_not_synced_is_not_accepted`
- Verified-by: `test:rust/crates/vela-fs/src/tests.rs::nothing_is_accepted_after_the_sync_of_closing`
- Verified-by: `test:rust/crates/vela-fs/src/tests.rs::closing_waits_for_records_that_are_being_sent`
- Verified-by: `test:rust/crates/vela-server/src/store_manager.rs::records_that_were_not_synced_fail_the_request_for_good`

### req-3h6v9k: Segment indexes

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
- Verified-by: `test:rust/crates/vela-fs/src/tests/columnar.rs::trust_reads_no_chunk_and_verification_reads_all`
- Verified-by: `test:rust/crates/vela-fs/src/tests/columnar.rs::an_index_is_kept_until_one_of_its_files_changes`

### req-6p2t8d: Interrupted publication and recovery

Recover interrupted compression without double-reading or losing a valid
committed raw generation. Temporary files are not published generations;
recover/reconcile raw and compressed representations only with evidence
of a valid replacement. Preserve conflicting or unreadable data rather
than treating it as safely indexed. Restore file-local definitions on
reopening an active generation.

- Verified-by: `test:rust/crates/vela-fs/src/tests.rs::recovery_handles_every_interrupted_compression_step`
- Verified-by: `test:rust/crates/vela-fs/src/tests.rs::round17_recovery_preserves_conflicts_indexless_and_enforces_line_limit`
- Verified-by: `test:rust/crates/vela-fs/src/tests.rs::sealing_never_replaces_a_segment_that_has_more`
- Verified-by: `test:rust/crates/vela-fs/src/tests.rs::sealing_never_trusts_the_index_of_another_segment`
- Verified-by: `test:rust/crates/vela-fs/src/tests.rs::a_segment_without_an_index_is_compared_with_its_raw_copy`
- Verified-by: `test:rust/crates/vela-fs/src/tests.rs::an_unfinished_seal_is_compared_within_the_budget`

### req-7q4n8m: Retention and evidence gaps

Enforce age and byte policies by reclaiming eligible generations, not
individual rows. Default standalone stream policy is 72 hours retention,
one hour rotation, 8 MiB segments, 512 MiB capacity and zstd level 3;
server policy may differ. Never unlink a live active file as an evictable
sealed raw file. Persist the greatest pruned effective timestamp in
`pruned.json` before deleting retained evidence, so interrupted retention
does not resurrect expired data. A query extending into the pruned range
reports a coverage gap; unreadable watermark metadata is itself evidence
of incomplete input.

- Verified-by: `test:rust/crates/vela-fs/src/tests.rs::interrupted_retention_does_not_resurrect_expired_data`
- Verified-by: `test:rust/crates/vela-fs/src/tests.rs::retention_reads_an_unchanged_segment_only_once`
- Verified-by: `test:rust/crates/vela-fs/src/tests.rs::sealed_raw_eviction_never_unlinks_live_active_file`
- Verified-by: `test:rust/crates/vela-fs/src/tests.rs::query_reports_unreadable_and_retention_gaps_as_incomplete`
- Verified-by: `test:rust/crates/vela-fs/src/tests.rs::the_watermark_of_a_pruned_raw_file_is_that_of_its_records`

See [storage ADR](../decisions/adr-0001-plain-file-storage.md) for the
durability trade-off.

### req-p2b004: Compact raw metric block wire format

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

### req-bk7x2m: Columnar segment format (`VLC1`) and block indexing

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
- Verified-by: `test:rust/crates/vela-fs/src/col/shred.rs::any_lines_come_back_as_they_were`
- Verified-by: `test:rust/crates/vela-fs/src/tests/columnar.rs::no_footer_makes_a_reader_panic`
- Verified-by: `test:rust/crates/vela-fs/src/col/fuse.rs::golden_vectors`
- Verified-by: `test:rust/crates/vela-fs/src/col/token.rs::no_part_of_a_text_is_missed`

### req-bq4n8t: Block selection and answers from counts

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
- Verified-by: `test:rust/crates/vela-fs/src/tests/columnar.rs::damage_anywhere_is_found_by_verification_and_never_changes_an_answer_silently`

### req-bv6c3w: On-demand verification and explicit compaction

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
- Verified-by: `test:rust/crates/vela-cli/tests/maintain.rs::force_compact_merges_the_store_of_a_configuration`
- Verified-by: `test:rust/crates/vela-cli/tests/maintain.rs::force_compact_refuses_other_and_missing_stores`
