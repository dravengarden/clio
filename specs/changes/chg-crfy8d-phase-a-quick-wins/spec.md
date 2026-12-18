# Phase A quick wins: exact-value block filters, seal binding instead of payload tags, metric admission, legacy ingest removal

## Goal

Phase A of the storage and query plan: four small, low-risk changes that remove
measured costs before the benchmark gate (Phase B) and the storage redesign
(Phase E). Numbers come from a local audit on synthetic OpenTelemetry-like data
(1.5M log records, 64 segments; 500k metric samples), release build.

### 1. Exact-value filters for string attributes

Today only `systemd.unit` has an exact-value filter in the block index
(`vela-fs/src/blocks.rs`, `Kind::Unit`). Every other attribute equality scans
every candidate block: `query --where user.id=<absent>` takes 454 ms wall and
1.76 CPU-s for an answer that the index could give in about 10 ms;
`vela.error.group`, `http.route`, `service.namespace` and similar drill-downs
pay the same.

Design:

- Replace `Kind::Unit` with one `Kind::Value` filter per block over
  `(key, value)` pairs of resource and record attributes, under every key by
  which field equality or a filter path reaches the value (top-level keys,
  `resource.<key>`, and keys inside nested objects joined with `.`). String
  values are keyed by their text and other values by their JSON text, as
  `QuerySpec::field_equals` compares them. The pair hash is length-prefixed
  (`len(key) ‖ key ‖ value`) so that keys and values cannot run together.
  `systemd.unit` becomes an ordinary key of this filter.
- The same filter holds two marker hashes per key: *present* (the key occurs in
  the block) and *left out* (the key exceeded its distinct-value budget, so its
  values are not in the filter). A block is pruned for `key == value` only if
  *present* is absent, or *left out* is absent and the pair is absent. Every
  probe can only err towards keeping a block, so the filter has no false
  negatives.
- Proposed budgets (owner may tune): at most 1,024 distinct values per key and
  block, at most 256 distinct keys per block (otherwise the block has no value
  filter), 12 bits and 8 probes per entry (about 0.3% false positives, the
  density already used for ids). When the block index would exceed its existing
  size limit (a quarter of the compressed payload, at least 64 KiB), drop value
  filters, highest-cardinality keys first, before omitting the whole file.
- Structure: keep the existing per-block Bloom filter code (`bits`, `probe`,
  `KeySet`). It needs no new dependency (`cargo deny` with
  `multiple-versions = "deny"`), is built from the same streaming key sets as the
  other kinds and stays consistent with them. A binary fuse filter (`xorf`) saves
  about 25% of filter bytes at equal false-positive rate. That is not worth a
  second filter family now; it is deferred to the columnar parts of Phase E,
  where filters are built once per immutable part.
- Wire pruning to `--where` (`QuerySpec::field_equals`) and to the necessary
  equality and membership constraints that `Filter::index_hints` extracts from
  `--filter`, `QueryV1` and MCP filters (`attributes.x == "v"`,
  `resource.x in ("a", "b")`). Only all-string literals produce a hint, as
  today for flexible attributes.
- The segment-level version 6/7 index keeps only its existing unit filter. The
  audit found segment-level filters redundant with block filters, so this change
  adds none there.

Expected: absent-value attribute drill-downs from 454 ms to about 10 ms;
error-group and route lookups touch only matching blocks. Cost: about
1.2 B/record more block index on the audit data (four constant resource
attributes, four record attributes, one of them about 500 distinct values per
block), about 3% of the 41 B/record payload. The bench must confirm this.

### 2. Seal binding instead of whole-file payload tags and daily re-verification

Today every sealed segment carries a 128-bit payload tag over its full
compressed bytes (`TaggedFile`, `compute_payload_tags`). A reader trusts an index
only after it recomputes that tag, so it reads the whole payload even when the
index prunes every block (search bench: `read_B` equals the full payload in every
mode; 0.36 s of the 0.39 s absent-needle query is throttled payload reading).
Block skipping is allowed only within 3 days of the seal or of the last full
check. To keep that window open, `vela serve` rereads every segment once a day
(`checks.rs`, `checks.json`, server `verify.rs`). About 650 LOC.

zstd content checksums already detect damage in every frame that is read
(req-bq4n8t). A block that a query skips cannot change its answer, so damage in
it does not need to be found for that query. This change therefore:

- Appends a **seal trailer** to every new payload: one zstd skippable frame
  (magic `0x184D2A5E`, 40 content bytes) that carries a random 128-bit seal id,
  the generation number, the number of data frames and the byte length of the
  data frames. Decoders skip it, so the `.zst` file still decompresses to the
  exact raw generation.
- Bumps new segment indexes to version 7. They carry `seal` (id) in place of
  `payload_tag`, covered by `meta_checksum`. The block index format moves to
  `VELABLK\x02` and carries the seal id, generation, payload length and the
  index's `meta_checksum` instead of the tag.
- **Replacement binding.** A version 7 index is trusted when:
  - its metadata checksum matches;
  - the payload file name matches its generation;
  - the payload length equals `compressed_bytes`;
  - the payload ends with a seal trailer whose seal id, generation, frame count
    and data length match the index.

  A block index is used only when, in addition:
  - its seal id, generation, payload length and `meta_checksum` equal those of
    the trusted version 7 index;
  - its block lengths plus the trailer cover the payload exactly;
  - its frame count equals the trailer's;
  - the payload's ctime is not later than the seal time it records (kept from
    today's rule).

  Each block that is read must end with the content checksum that the block
  index recorded, and zstd must verify that checksum. Establishing trust costs
  one `stat` and one read of 48 trailing bytes per segment, not a payload read.
  An index or block index of another payload (recompression, copied files, a
  same-length rewrite) has another seal id, so it is never trusted.
- Requires a content checksum in every data frame of a version 7 payload. A
  frame without one is unreadable.
- Queries keep honest coverage: every frame that a scan reads is
  checksum-verified, and a mismatch is reported as unreadable (`partial`, exit
  3). A full scan through the version 7 index (no usable block index) decodes
  every frame and so reports any damage.
- Removes `checks.json`, the 3-day trust window, the daily background verifier
  in `vela serve`, `Verification`/`save_verification` and the parallel tag lanes.
  A leftover `checks.json` is ignored, and the owner deletes it on open.
- Keeps `vela maintain --verify` as an on-demand, read-only full check. It runs
  without the owner lock, also while `vela serve` runs, and records nothing.
  Operators who want periodic scrubbing schedule it themselves (for example with
  a systemd timer).
- Legacy segments: v5 and v6 indexes (no seal trailer) keep today's whole-payload
  tag check on read until they are reclaimed (at most one retention period;
  default 72 h standalone, 336 h on the reference server). `VELABLK\x01` block
  indexes are treated as unknown, so those segments are read through their v5/v6
  index. The single-file `compute_payload_tag` stays for this legacy path only;
  the grouped variant is deleted.

Expected: removes a daily full read of the store (622 MB/day on the reference
host); queries outside the old trust window no longer read whole payloads; index
trust drops from O(payload) to O(1) reads per segment; about −650 LOC.

Risk: bit rot in a block that no query reads is no longer found proactively. This
is accepted because it cannot change an answer, and `vela maintain --verify`
finds it on demand. Snapshot replay (req-c0s001) already reads whole generations,
so "passing integrity verification" there now means: trusted version 7 index plus
every frame decoded with checksums. That requirement needs no text change.

### 3. Metric planner admission estimate (no requirement change)

req-c7m9x7 already specifies "candidate series × inclusive steps per node". The
audit saw `sum by (pool) (rate(...[1m]))` and `max by (pool)` over 4k series ×
20 min refused with `max_intermediate_bytes` (estimate 216 MB against the 32 MiB
CLI memory cap), although the store held only 500k samples. Reading the code:

- `MetricLimits::admit` (`vela-compute/src/metric/cost.rs`) does derive widths
  from `Bounds::series`. It is not a static worst case.
- `read_plan.rs` counts every record of an unindexed format-1 WAL frame as its
  own candidate series (`series += f.count`) and charges all frame samples
  regardless of the query range, until `select_wal` decodes the frame. Frames
  larger than `filter.memory / 8` are never decoded for selection, and the batch
  loop admits before that correction. With freshly ingested data (all in the WAL,
  before seal) the "candidate series" number becomes the number of samples.
- On top of that, every input sample is charged `SAMPLE_BYTES = 256` and every
  node-width × window entry 384 bytes.

Counting WAL records as series contradicts "candidate series" in req-c7m9x7, so
this is a **spec-conformance bug** (Tier 1) fixed in this package without a delta:

- count WAL candidates by distinct series identity (decode for selection first,
  within the existing memory share, or bound by the series of indexed frames when
  the WAL cannot be decoded);
- clip sample bounds to `[from − lookbehind, to]` with frame extrema;
- admit after that correction.

The constants stay. Phase E (binary WAL with series refs) removes the root cause.

### 4. Delete the test-only legacy metric ingest

`vela-server/src/store_manager.rs` lines about 2919–4550 hold about 1.6k LOC of
`#[cfg(test)]`-only OTLP → interval ingest (`legacy_ingest_metrics*`,
provisional emitter slots, `emitter_inproc_lock`). Production uses the raw sample
path. Twelve tests call it. The five of them that anchor requirements
(`expired_metric_points_are_rejected_without_creating_emitter_dir`,
`metric_future_skew_and_bucket_fanout_are_bounded`,
`decode_rejects_mark_metric_interval_partial_and_legacy_v1_normalizes`,
`round15_histogram_ingest_crash_debris_and_gauge_replay_safety`,
`unsupported_metric_diagnostic_lists_supported_histograms`) are ported to the
production `ingest_metrics` path under their existing names, so that
req-b20004, req-b20005, req-b20007, req-b20008, req-b20009, the OTLP requirement
and ADR-0003 keep valid anchors. The other seven are ported where they still test
production behavior and deleted otherwise. No behavior change; no delta.

### Test anchors

`manual:Planned test <identity>` anchors name the tests that the implementation
adds. The implementation commit turns each into a `test:` anchor under the same
identity. Existing tests that keep their names but change their assertions:

- `damage_in_one_block_leaves_the_others`: a query that needs only intact blocks
  is now complete;
- `an_index_of_another_payload_is_not_used`: a block index from another seal is
  rejected.

Deleted with item 2: `trust_ends_three_days_after_the_last_check`,
`checks_are_due_once_a_day_and_forget_reclaimed_segments`,
`only_the_owner_verifies`, `sealed_segments_are_read_again_once_they_are_due`
and `grouped_payload_tags_equal_single_file_tags`.

### Owner decisions

1. Legacy v5/v6 segments keep the whole-payload tag check until reclaimed
   (proposed). The alternative is to read them in full without trust and report
   them `partial` for one retention period.
2. Value-filter budgets: 1,024 values per key, 256 keys per block, 12 bits per
   entry.
3. The 3-day block-skip window and daily scrub end. Proactive scrubbing becomes
   an operator-scheduled `vela maintain --verify`.

### Out of scope

Columnar parts, segment-level filter removal, metric WAL v2, the legacy 0.1
layout and v5 removal (Phase C/E). `docs/storage.md` and
`docs/design/storage.md` (`checks.json`, daily verification) are updated in the
implementation commit.

## Delta

### MODIFIED req-3h6v9k @ sha256:49f77d7403bb: Segment indexes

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
- Verified-by: manual:Planned test rust/crates/vela-fs/src/tests.rs::trust_reads_only_the_seal_trailer
- Verified-by: manual:Planned test rust/crates/vela-fs/src/tests.rs::a_same_length_payload_of_another_seal_is_not_trusted
- Verified-by: manual:Planned test rust/crates/vela-fs/src/tests.rs::frames_without_a_content_checksum_are_unreadable
- Verified-by: manual:Planned test rust/crates/vela-fs/src/tests.rs::v6_segments_keep_their_payload_tag_check

### MODIFIED req-bk7x2m @ sha256:092250162d83: Block index for sealed segments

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
- Verified-by: manual:Planned test rust/crates/vela-fs/src/blocks/tests.rs::the_seal_trailer_is_skipped_by_decoders
- Verified-by: manual:Planned test rust/crates/vela-fs/src/blocks/tests.rs::value_filters_never_exclude_a_matching_block
- Verified-by: manual:Planned test rust/crates/vela-fs/src/blocks/tests.rs::nested_and_typed_values_are_reachable_by_equality
- Verified-by: manual:Planned test rust/crates/vela-fs/src/blocks/tests.rs::keys_over_budget_are_marked_and_never_pruned
- Verified-by: manual:Planned test rust/crates/vela-fs/src/blocks/tests.rs::value_filters_are_dropped_before_the_index_is_omitted

### MODIFIED req-bq4n8t @ sha256:3fb62ee31b36: Block selection and answers from counts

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
- Verified-by: manual:Planned test rust/crates/vela-cli/tests/blocks.rs::damage_in_a_skipped_block_does_not_change_a_complete_answer

### MODIFIED req-bv6c3w @ sha256:a4be3c93d327: On-demand verification of sealed segments

`vela maintain --verify` reads every sealed segment in full within the
background read limit and checks it against its index: seal binding, the
content checksum of every frame, decoded length and record count. It needs no
owner lock and runs while the owner is live. It reports each damaged generation
and exits with an error when it finds one. It records nothing. `vela serve`
does not reread sealed segments, and readers ignore a `checks.json` file left
by an earlier version.

- Verified-by: manual:Planned test rust/crates/vela-fs/src/blocks/tests.rs::verify_reads_every_frame_and_records_nothing
- Verified-by: manual:Planned test rust/crates/vela-cli/tests/blocks.rs::maintain_verify_reports_damage_while_the_owner_runs
- Verified-by: manual:Planned test rust/crates/vela-fs/src/tests.rs::a_leftover_checks_file_is_ignored

### MODIFIED req-m5h8z2 @ sha256:e416190a5838: Row predicates

Apply inclusive effective-time bounds, minimum severity, service (optional
systemd .service suffix is equivalent), exact code, case-insensitive ASCII
substring in message/code/string fields, and field equality (string value
or serialized JSON). Combine simple predicates and any Boolean filter
conjunctively.

For `--contains`, use only necessary fragments from ASCII alphanumeric
runs of at least three bytes in the folded needle. Index those same
runs over every decoded searchable value. A whole-token miss cannot
exclude an infix match. Skip only on a trusted negative for a required
fragment, or for a field equality or necessary attribute equality from a
Boolean filter that the block's exact-value filter excludes. Scan
candidates normally on positives, short or unsupported needles, missing
filters, v5 and raw generations. Preserve corruption reporting, suffix
order and coverage. Charge index and payload reads to active compute
limits where applicable.

- Verified-by: manual:Compare optimized and forced scans for infixes, punctuation, JSON escapes, mixed case, Unicode, attribute equality, nested and typed values and Bloom false positives.
- Verified-by: `test:rust/crates/vela-fs/src/tests.rs::service_filter_matches_the_same_records_before_and_after_compression`
- Verified-by: `test:rust/crates/vela-core/src/lib.rs::rfc3339_and_service_matching_work`
- Verified-by: `test:rust/crates/vela-fs/src/tests.rs::v6_search_matches_full_scan_with_v5_missing_filters_and_raw`
- Verified-by: `test:rust/crates/vela-fs/src/tests.rs::v6_suffix_retains_conservative_truncation_and_equal_time_order`
- Verified-by: manual:Planned test rust/crates/vela-fs/src/tests.rs::attribute_equality_matches_full_scan_with_and_without_value_filters
- Verified-by: manual:Planned test rust/crates/vela-cli/tests/blocks.rs::absent_attribute_values_prune_every_block

### MODIFIED req-4c8n6p @ sha256:9d36aa848241: Boolean filter language

Support and/or/not, parentheses, existence, comparisons, regex and
membership tests on projected row paths, including resource/scope fields.
Missing fields do not satisfy comparisons. Expressions are bounded (4096
bytes, 64 predicates and 64 membership items); malformed filters are
rejected. Extract only necessary pruning constraints, not substitutes for
the final row predicate. Attribute equality and membership with only
string literals yield value constraints; other literals, negations and
disjunctions over different keys yield none.

- Verified-by: `test:rust/crates/vela-core/src/filter.rs::evaluates_paths_operators_and_logic`
- Verified-by: `test:rust/crates/vela-core/src/filter.rs::rejects_malformed_or_oversized_expressions`
- Verified-by: `test:rust/crates/vela-core/src/filter.rs::in_operator_and_index_hints_work`
- Verified-by: manual:Planned test rust/crates/vela-core/src/filter.rs::attribute_equality_hints_are_necessary_constraints

### MODIFIED req-c7m6t9 @ sha256:a396f53429ea: Tiered zero-alloc execution, shared dispatch, and equivalence

Physical execution separates Tier 0 index/metadata pruning, Tier 1 specialized
typed predicates, and Tier 2 compact slot-based register VM execution over
reusable projected `RowSlots` without constructing legacy `Row` or full
`serde_json::Value` trees for unreferenced fields:

- Warm scalar predicate evaluation performs zero heap allocations.
- Live `vela serve` compiles active rules into a shared dispatch graph that
  extracts overlapping fields, evaluates shared predicates, and updates
  equivalent reductions once per record.
- Raw-byte prefilters are emitted only when provably necessary under JSON
  encoding rules; optimized execution must match reference execution on both
  results and coverage (`optimized_scan == reference_scan`).
- Integrity checks must report every damaged frame that a scan reads and
  preserve v5 and v6 payload corruption detection; trusting a version 7
  index reads no data frame.

- Verified-by: `test:rust/crates/vela-cel/tests/alloc.rs::both_tiers_are_allocation_free`
- Verified-by: `test:rust/crates/vela-cli/tests/live_alloc.rs::warmed_live_dispatch_does_not_allocate`
- Verified-by: `test:rust/crates/vela-cli/tests/compute.rs::projection_escapes_and_file_local_definitions`
- Verified-by: `test:rust/crates/vela-cli/tests/compute.rs::v5_full_payload_tag_and_pruning`
- Verified-by: `test:rust/crates/vela-cli/tests/compute.rs::catalog_ranges_cohorts_and_parallel_differential`
- Verified-by: `test:rust/crates/vela-fs/src/prefilter.rs::skipped_lines_never_match`
- Verified-by: manual:Planned test rust/crates/vela-fs/src/tests.rs::trust_reads_only_the_seal_trailer

## Verification

- Verified-by: check:check
- Verified-by: check:release-tooling-check
- Verified-by: manual:Planned test rust/crates/vela-fs/src/raw/tests.rs::wal_records_are_admitted_by_series_not_by_record
- Verified-by: manual:Planned test rust/crates/vela-cli/tests/compute.rs::sum_by_over_thousands_of_series_is_admitted
- Verified-by: test:rust/crates/vela-server/src/store_manager.rs::unsupported_metric_diagnostic_lists_supported_histograms
- Verified-by: manual:Rerun the audit query and search benches; require `--where user.id=<absent>` at most 20 ms, an absent-needle search with `read_B` equal to index bytes only, and block index growth at most 2 B/record.
