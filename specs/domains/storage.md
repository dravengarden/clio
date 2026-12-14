---
type: domain
status: accepted
description: Single-owner segmented file storage, recovery, indexing and retention.
---

# Log and span file storage

### req-5v9k2h: Exclusive ownership and independent reads

Only the writer or explicit ingestion/maintenance owns a stream's
`owner.lock`; a second owner is refused. Read-side scans work with the
owner running or absent and do not lock the stream.

- Verified-by: `test:rust/crates/clio-fs/src/tests.rs::second_owner_is_refused_and_maintain_reports_busy`

### req-y4m7c2: Generation lifecycle

Each stream has `policy.json` and numbered `active-<n>.jsonl` raw
generations (zero-padded generation numbers), with committed-length
sidecars (`.len`). Rotation on size or age seals a
generation and compression publishes `seg-<n>.jsonl.zst` and its
`.idx.json` sidecar before retiring raw input. Generation identity comes
from filenames rather than trusting the index's file field. Readers select
one representation of a generation, not both. Older layouts remain
readable.

- Verified-by: `test:rust/crates/clio-fs/src/tests.rs::records_are_readable_before_and_after_compression_exactly_once`
- Verified-by: `test:rust/crates/clio-fs/src/tests.rs::legacy_layout_stays_readable_and_sidecar_file_field_is_not_trusted`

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
- Verified-by: `test:rust/crates/clio-fs/src/tests.rs::len_sidecar_bounds_committed_prefix_and_prevents_reopen`
- Verified-by: `test:rust/crates/clio-fs/src/tests.rs::grouped_sync_enforces_order_and_retains_proven_prefix_on_injected_faults`
- Verified-by: `test:rust/crates/clio-fs/src/tests.rs::continuous_ingestion_does_not_starve_grouped_sync_deadline`
- Verified-by: `test:rust/crates/clio-fs/src/tests.rs::reopen_unsynced_tail_syncs_before_slot_reuse_and_refuses_reuse_on_sync_fault`

### req-3h6v9k: Version 6 segment indexes

New segment indexes use version 6. Metadata contains generation
filename, min/max effective timestamps, record/byte counts, severity counts,
services, ID/code presence and optional Bloom filters for trace IDs, span
IDs and code/event name. Integrity includes a metadata checksum and a
payload tag computed over the length and **entire compressed payload**.
Indexes may eliminate impossible matches only when trusted; invalid
Bloom data must not silently exclude matches. Integrity mismatches are
reported as unreadable even if some payload rows can be recovered.

Retain v5 decoding and integrity checks. Cover optional v6 per-token
Bloom data, tokenizer version and parameters with the metadata checksum.
Cap added filters at 64 KiB total per segment and bound decode allocations
before use. Index exact unit values and ASCII-folded searchable tokens
with all overlapping three-byte fragments within each token. Stream
construction with bounded scratch space. Omit unusable or incomplete
filters entirely. Never publish a truncated set as complete.

- Verified-by: manual:Mix v5 and v6, exceed the filter budget and corrupt metadata and payload independently.
- Verified-by: `test:rust/crates/clio-fs/src/tests.rs::round15_full_digest_len_zero_recovery_corrupt_pruned_reopen_and_stats`
- Verified-by: `test:rust/crates/clio-fs/src/tests.rs::round16_meta_integrity_mismatch_orphan_idx_and_duplicate_ledger_keys`
- Verified-by: `test:rust/crates/clio-fs/src/tests.rs::v6_overflow_never_publishes_partial_search_sets`
- Verified-by: `test:rust/crates/clio-fs/src/tests.rs::v6_corruption_is_reported_even_on_negative_probes`

### req-6p2t8d: Interrupted publication and recovery

Recover interrupted compression without double-reading or losing a valid
committed raw generation. Temporary files are not published generations;
recover/reconcile raw and compressed representations only with evidence
of a valid replacement. Preserve conflicting or unreadable data rather
than treating it as safely indexed. Restore file-local definitions on
reopening an active generation.

- Verified-by: `test:rust/crates/clio-fs/src/tests.rs::recovery_handles_every_interrupted_compression_step`
- Verified-by: `test:rust/crates/clio-fs/src/tests.rs::round17_recovery_preserves_conflicts_indexless_and_enforces_line_limit`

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

- Verified-by: `test:rust/crates/clio-fs/src/tests.rs::interrupted_retention_does_not_resurrect_expired_data`
- Verified-by: `test:rust/crates/clio-fs/src/tests.rs::sealed_raw_eviction_never_unlinks_live_active_file`
- Verified-by: `test:rust/crates/clio-fs/src/tests.rs::query_reports_unreadable_and_retention_gaps_as_incomplete`

See [storage ADR](../decisions/adr-0001-plain-file-storage.md) for the
durability trade-off.
