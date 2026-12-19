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
64 KiB; only between batches) seals a generation and compression publishes
`seg-<n>.jsonl.zst` and its `.idx.json` sidecar before retiring raw input.
`vela serve`'s `StreamManager` periodically invokes idle sealing on open log
and trace streams in its background maintenance loop so idle active generations
compress without waiting for offline `vela maintain`. Generation identity comes
from filenames rather than trusting the index's file field. Readers select one
representation of a generation, not both. Older layouts remain readable.

- Verified-by: `test:rust/crates/vela-fs/src/tests.rs::records_are_readable_before_and_after_compression_exactly_once`
- Verified-by: `test:rust/crates/vela-fs/src/tests.rs::legacy_layout_stays_readable_and_sidecar_file_field_is_not_trusted`
- Verified-by: `test:rust/crates/vela-fs/src/tests.rs::idle_generations_are_sealed`

### req-8n5r3x: Committed prefix and durability

Read only the committed active prefix where length metadata is available;
current length sidecars alternate checksummed slots.
A torn or ambiguous length must not silently authorize extra data. Appends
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
On any failed sync retain only proven progress and surface the error.
Never compare across epochs. Change epoch on restart, rollback or stream
recreation to prevent reused offsets from confirming lost writes.

- Verified-by: manual:Inject data, length and directory sync faults and crash across slot reuse, idle flush and rotation.
- Verified-by: `test:rust/crates/vela-fs/src/tests.rs::len_sidecar_bounds_committed_prefix_and_prevents_reopen`
- Verified-by: `test:rust/crates/vela-fs/src/tests.rs::grouped_sync_enforces_order_and_retains_proven_prefix_on_injected_faults`
- Verified-by: `test:rust/crates/vela-fs/src/tests.rs::continuous_ingestion_does_not_starve_grouped_sync_deadline`
- Verified-by: `test:rust/crates/vela-fs/src/tests.rs::reopen_unsynced_tail_syncs_before_slot_reuse_and_refuses_reuse_on_sync_fault`

### req-3h6v9k: Segment indexes

New segment indexes use version 7. Metadata contains generation
filename, min/max effective timestamps, record/byte counts, severity counts,
services, ID/code presence and optional Bloom filters for trace IDs, span
IDs and code/event name. Integrity includes a metadata checksum and the
seal id of the payload's seal trailer (req-bk7x2m). Trust a version 7
index only when its checksum matches, the payload has the indexed
generation name and compressed length, and the seal trailer carries the
same seal id, generation, frame count and data length; establishing
trust reads no data frame. Require a content checksum in every data
frame. Indexes may eliminate impossible matches only when trusted;
invalid Bloom data must not silently exclude matches. Integrity
mismatches, including a damaged frame that a scan reads, are reported as
unreadable even if some payload rows can be recovered.

Retain v5 and v6 decoding. Trust their indexes only after a payload tag
computed over the length and entire compressed payload matches. Cover
optional per-token Bloom data, tokenizer version and parameters with the
metadata checksum. Cap added filters at 64 KiB total per segment and
bound decode allocations before use. Index exact unit values and
ASCII-folded searchable tokens with all overlapping three-byte fragments
within each token. Stream construction with bounded scratch space. Omit
unusable or incomplete filters entirely. Never publish a truncated set as
complete.

- Verified-by: manual:Mix v5, v6 and v7, exceed the filter budget, corrupt metadata, trailer and payload independently, and copy a same-length payload of another seal.
- Verified-by: `test:rust/crates/vela-fs/src/tests.rs::round15_full_digest_len_zero_recovery_corrupt_pruned_reopen_and_stats`
- Verified-by: `test:rust/crates/vela-fs/src/tests.rs::round16_meta_integrity_mismatch_orphan_idx_and_duplicate_ledger_keys`
- Verified-by: `test:rust/crates/vela-fs/src/tests.rs::v6_overflow_never_publishes_partial_search_sets`
- Verified-by: `test:rust/crates/vela-fs/src/tests.rs::v6_corruption_is_reported_even_on_negative_probes`
- Verified-by: `test:rust/crates/vela-fs/src/tests.rs::trust_reads_only_the_seal_trailer`
- Verified-by: `test:rust/crates/vela-fs/src/tests.rs::a_same_length_payload_of_another_seal_is_not_trusted`
- Verified-by: `test:rust/crates/vela-fs/src/tests.rs::frames_without_a_content_checksum_are_unreadable`
- Verified-by: `test:rust/crates/vela-fs/src/tests.rs::v6_segments_keep_their_payload_tag_check`

### req-6p2t8d: Interrupted publication and recovery

Recover interrupted compression without double-reading or losing a valid
committed raw generation. Temporary files are not published generations;
recover/reconcile raw and compressed representations only with evidence
of a valid replacement. Preserve conflicting or unreadable data rather
than treating it as safely indexed. Restore file-local definitions on
reopening an active generation.

- Verified-by: `test:rust/crates/vela-fs/src/tests.rs::recovery_handles_every_interrupted_compression_step`
- Verified-by: `test:rust/crates/vela-fs/src/tests.rs::round17_recovery_preserves_conflicts_indexless_and_enforces_line_limit`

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

### req-bk7x2m: Block index for sealed segments

Compress a sealed generation as independent zstd frames, each with a content
checksum, cut at line boundaries near 256 KiB of raw text and at most one record
larger, followed by one zstd skippable frame, the seal trailer. It carries a
random 128-bit seal id, the generation number, the number of data frames and
their total byte length. The concatenation remains a valid `.zst` file that
decompresses to the exact bytes of the raw generation. With the definitions in
the block index, a block decodes without any other block.

Publish `seg-<n>.blocks` before the version 7 index, which remains complete and
remains the commit marker. Bind the file to its payload and to that index by seal
id, generation, payload length and the index's metadata checksum. Use it only
when all of these equal those of the trusted index and seal trailer, when its
block lengths and the trailer cover the payload exactly, and when the payload
did not change after the seal time that it records. A block that is read must end
with the content checksum recorded for it. A missing, damaged, unknown or
mismatched block index never hides a record: read the segment through the version
7 index instead. Reserve and charge its size as part of the generation, publish
it with evidence access, and omit it when there is no room.
Bound every allocation made while reading the file before trusting its lengths.

Filters may have false positives and never false negatives. Omit a filter that
would be incomplete. Build text filters from every maximal run of ASCII letters
in every value that text search reads, and prune only on fragments that any match
must contain, or on a run that is delimited on both sides in the search text.

Build one exact-value filter per block over each key and value of resource and
record attributes, under every key by which field equality or a filter path
reaches the value, keying values other than strings by their JSON text. Mark
each key that occurs in the block, and separately each key whose distinct values
exceed the per-block budget; leave the values of a marked key out. Prune a block
for an equality only when the key does not occur in it, or when the key is not
marked and the value is absent. Omit the filter of a block whose keys exceed
their budget. When the file would exceed its size limit, leave out values of the
keys with most distinct values first, and omit the file only when that is not
enough.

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

### req-bq4n8t: Block selection and answers from counts

Skip a block only when the trusted block index proves that none of its records
match. Verify the frame checksum of each block that is read, and report a
mismatch as unreadable while returning records from the other blocks. Results,
order, truncation and coverage equal those of a full scan, except that damage in
a skipped block is not reported: it cannot change the answer.

Answer counts by service and level, with an optional time range, from the index
for blocks that lie wholly inside the range. Decode the others. Never mix the two
for the same block. Replay and verification of a snapshot read whole generations.

- Verified-by: `test:rust/crates/vela-cli/tests/blocks.rs::answers_do_not_depend_on_the_block_index`
- Verified-by: `test:rust/crates/vela-fs/src/blocks/tests.rs::damage_in_one_block_leaves_the_others`
- Verified-by: `test:rust/crates/vela-core/src/record.rs::intact_records_are_those_that_decode`
- Verified-by: `test:rust/crates/vela-cli/tests/blocks.rs::damage_in_a_skipped_block_does_not_change_a_complete_answer`

### req-bv6c3w: On-demand verification of sealed segments

`vela maintain --verify` reads every sealed segment in full within the
background read limit and checks it against its index: seal binding, the
content checksum of every frame, decoded length and record count. It needs no
owner lock and runs while the owner is live. It reports each damaged generation
and exits with an error when it finds one. It records nothing. `vela serve`
does not reread sealed segments, and readers ignore a `checks.json` file left
by an earlier version.

- Verified-by: `test:rust/crates/vela-fs/src/blocks/tests.rs::verify_reads_every_frame_and_records_nothing`
- Verified-by: `test:rust/crates/vela-cli/tests/blocks.rs::maintain_verify_reports_damage_while_the_owner_runs`
- Verified-by: `test:rust/crates/vela-fs/src/tests.rs::a_leftover_checks_file_is_ignored`
