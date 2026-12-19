---
description: Describes the stream and metric directory formats, recovery, and read-only legacy layout.
---

# Storage format

This document describes the on-disk layout of a Vela stream directory as
written by Vela (`vela-observability-fs`), and how the read-only legacy layout of Vela
0.1 is handled. The design rationale is in
[design/storage.md](design/storage.md).

Files that are still written are plain NDJSON. Finished files hold the same
lines in columns, which need Vela to read, but neither the rest of the store nor
a running server:

```bash
rg 'timeout' /var/lib/myapp/logs/active-*.jsonl
vela query --json --level error --file /var/lib/myapp/logs/seg-00000000000000000007.col
```

## Layout

```text
<stream>/                           # private by default, optional reader group
  owner.lock                        # flock held by the single owner
  policy.json                       # rotation and retention settings
  pull.gap                          # persistent warning for unknown journal loss
  pruned.json                       # newest effective time ever removed by retention
  active-<n>.jsonl                  # current or not-yet-compressed file (plain NDJSON)
  seg-<n>.col                       # finished file in columns, with checksums, immutable
  seg-<n>.idx.json                  # index; its presence marks the segment complete
  seg-<n>.jsonl.zst, seg-<n>.blocks # finished file of an earlier version and its block index
```

`<n>` is a 20-digit, zero-padded, increasing file number. Only the owner
creates, renames, or deletes files. Temporary files end in `.tmp`.

### `policy.json`

```json
{"retain_seconds":259200,"rotate_seconds":3600,"segment_bytes":8388608,"max_bytes":536870912,"zstd_level":3,"seal_idle_seconds":60,"sync_interval_ms":250}
```

| Field | Default | Constraint |
| --- | --- | --- |
| `retain_seconds` | 259200 (72 h) | `0` (age-unlimited, bounded by byte caps) or ≥ 60 |
| `rotate_seconds` | 3600 (1 h) | ≥ 1 (and ≤ `retain_seconds` when finite) |
| `segment_bytes` | 8 MiB | ≥ 4096 |
| `max_bytes` | 512 MiB | ≥ 2 × `segment_bytes` |
| `zstd_level` | 3 | 1 ..= 19 |
| `seal_idle_seconds` | 60 | `0` never seals an idle file |
| `sync_interval_ms` | 250 | `0` forces per-batch `fsync` (`data -> len -> dir`) |

The owner writes the defaults when the file is missing. `vela maintain
--retain/--rotate/--segment-bytes/--max-bytes` replaces it.

### Lines

Each line is one of:

- a **definition line**, which declares a resource and scope for the records
  after it in the same file:

  ```json
  {"vela_def":"res","id":1,"resource":{"attributes":{"service.name":"api","host.name":"node-1"}},"scope":{"name":"api.http","version":"1.4.0"}}
  ```

- a **`record` line**, which references a definition through `res`:

  ```json
  {"time_unix_nano":1796028773002000000,"received_unix_nano":1796028773002104000,"severity_number":17,"severity_text":"ERROR","body":"upstream timeout","attributes":{"http.route":"/v1/items"},"trace_id":"5b8efff798038103d269b633813fc60c","span_id":"eee19b7ec3c1b174","res":1}
  ```

- a **compact `record` line**, written when the rest of the record implies some
  of its members. `"vela_c":[<received_unix_nano>,<mask>]` takes the place of
  `received_unix_nano`, and each bit of the mask names a member that was left
  out; readers restore them before anything else sees the record:

  | Bit | Member | Restored as |
  | --- | --- | --- |
  | 0 | `otel.span.start_unix_nano` | `time_unix_nano` |
  | 1 | `observed_time_unix_nano` | the span end, or `time_unix_nano` (non-zero) |
  | 2 | `otel.span.duration_ms` | both ends of the span |
  | 3 | `event_name` | `"otel.span"` |
  | 4–7 | `otel.span` `attrs_truncated`, `stack_truncated`, `dropped_count`, `projection` | `false`, `false`, `0`, `"full"` |
  | 8 | `severity_text` | the short name of `severity_number` |
  | 9 | `redaction` | the default provenance; its rewrite count is a third element of `vela_c` |

  A file can hold full and compact lines. Vela before this format reports
  compact lines as unreadable (partial coverage); do not downgrade a store
  that has them.

Definition ids are local to a file. A reader applies a definition to the
lines that follow it until a later definition line with the same id replaces
it. Field semantics are in [otel-mapping.md](otel-mapping.md).

### Index (`seg-<n>.idx.json`)

New seals write v8 for a columnar segment. It has the version, time range,
counts by level, service and event hints of the segment, the length and SHA-256
of the raw lines it replaces, its seal id, and a SHA-256 of the header, footer
and trailer of the segment. It is trusted when its metadata checksum matches and
so does that SHA-256, which reads no data of the segment.

Segments of v5 to v7 stay in place until retention removes them. A v7 payload ends with a seal trailer: one zstd skippable frame of 48
bytes with a random seal id, the file number, the number of data frames and
their total length. Decoders skip it, so `zstdcat` still prints the exact raw
file. The index names the seal id, and is trusted when its metadata checksum
matches and the trailer matches it. That costs a `stat` and one read of 48
bytes, not a read of the payload. Every data frame must have a content
checksum, which is verified whenever the frame is read. v5 and v6 indexes are
trusted only after the entire compressed payload matches their payload tag.
Alongside time, severity, service, ID and event hints, v6 and later add optional
bounded Bloom filters for exact units and ASCII-folded tokens and their
three-byte fragments. Positive probes require a normal scan. Short needles or
omitted filters fall back to scanning.

### Columnar segment (`seg-<n>.col`)

The file starts with `VLC1`, its version and file number. Blocks of up to 4,096
lines follow, then a compressed footer and a trailer of 64 bytes that says where
the footer is. In a block, each field of the records and each frequent
attribute is a column of its own: numbers as packed differences, texts as a
dictionary or as a template with the parts that change. Rare attributes share
one column. A line goes into columns only if its parts make up the same bytes
again, and is kept as it is otherwise, so a reader gets the exact raw file and
positions in it stay valid.

The footer says where each column is, with its length and CRC-32C. For each block
it has the time range, the number of records by service and level, the paths that
occur, the longest span duration, and filters (`BinaryFuse8`) for trace ids,
span ids, event names, words with their three-character parts, and exact values.
A query skips the blocks that cannot match, and reads only the columns it needs
of the others.

Vela before this format does not know these files. It reports them as missing
input, so do not downgrade a store that has them.

A process keeps the footers and indexes it used in a cache of at most 64 MiB,
less if little memory is left, and checks the identity of the file on each use.

### Block index of v7 (`seg-<n>.blocks`)

A v7 segment consists of independent zstd frames of about 256 KiB of raw text, each
with a checksum. This binary file says what each frame contains, so that a query
reads only those that can match. It holds nothing that is not in the segment or
its index. It names the seal id of its payload, and the metadata checksum of its
index. You can delete it: queries then take longer and return the same. Older
versions of Vela ignore it.

For each block it also holds the exact values of record and resource
attributes, so that a field equality (`--where key=value`) or a string equality
in a `--filter` skips blocks without that value. A key with more than 1,024
values in a block, or a block with more than 256 keys, keeps the block instead.

It is not written when there is no disk space for it. When it would be larger
than both 64 KiB and a quarter of the segment, the values of the keys with most
values are left out first, and the file is omitted only when that is not
enough.

`checks.json`, written by earlier versions, is ignored and deleted by the owner.
`vela maintain --verify` reads every segment in full on demand, also while
`vela serve` runs, and records nothing.

### `pruned.json`

Records the newest effective time (ms) that retention has removed. A query
or metric interval whose window starts at or before it is reported as
`partial` with a retention reason.

## Write lifecycle

1. **Append.** The owner publishes the committed active prefix via
   checksummed length slots. A log append acknowledgment can precede
   durable storage. Group sync covers data, length and directory entries
   in order on a timer and at rotation.
2. **Write error.** A failed append can leave a committed prefix. Check
   rejections and sync errors before deciding whether to resume.
3. **Rotate.** At `segment_bytes` or `rotate_seconds`, or between batches once
   an active file of at least 64 KiB has received nothing for
   `seal_idle_seconds`, `fsync` and close the active file and open
   `active-<n+1>.jsonl`. Smaller files wait for size or age, so that a stream
   that writes now and then does not make a segment of each record.
4. **Compress.** Write `seg-<n>.col.tmp` (ignoring a trailing partial
   line), `fsync`, rename; write `seg-<n>.idx.json.tmp`, `fsync`, rename
   (this completes the segment); delete `active-<n>.jsonl`; `fsync` the
   directory.
5. **Retain.** Delete the oldest segments (index first, then data) whose
   newest effective time is older than `retain_seconds`, or while the stream
   exceeds `max_bytes`. If compression fell behind, finished raw files are
   deleted too, oldest first; the newest active file is always kept.

## Startup recovery

Opening a stream as owner only removes incomplete work:

- `*.tmp` files are deleted.
- A segment without an index is deleted if its raw file still exists
  (interrupted compression) or its data expired (interrupted retention).
  Otherwise a `seg-<n>.col` stays, and queries report it as missing input.
- `active-<n>.jsonl` whose segment is complete is deleted, once every part of a
  `seg-<n>.col` is read and the SHA-256 of the raw lines is the one in the index.
- Older active files are queued for compression. The newest is reused if it
  ends with a newline and is within the rotation limits, so short-lived
  owners such as `vela emit` do not create a segment per run.

## Reading

Readers take no locks. For each file number they read the complete segment
if its index exists, otherwise the committed active prefix where length metadata is available. If an
active file disappears mid-scan, the segment with the same number is read
instead. A segment that fails to decompress or fails its checksum is skipped
and counted, and the result becomes `partial`.

## Metrics directories

Metric intervals written by `vela agg --emit-metrics` live in their own
directory, never inside a log stream:

```text
<out>/                               # mode 0700
  owner.lock                         # held while an emitter runs
  metrics/<emitter>/job.json         # emitter id, job hash, interval width
  metrics/<emitter>/<k>.json         # one interval, replaced atomically
```

`<k>` is the 20-digit interval index; the interval covers
`(k·I, (k+1)·I]` milliseconds. Interval files older than 30 days are
deleted by the emitter. The interval schema is described in
[otel-mapping.md](otel-mapping.md#metric-data-points).

## Legacy (0.1) compatibility

Vela 0.1 wrote a different layout:

```text
<dir>/
  policy.json
  active.jsonl                              # shared append-only hot file
  seg-<min_ts>-<max_ts>-<seq>.jsonl.zst     # cold segment
  seg-<min_ts>-<max_ts>-<seq>.meta.json     # sidecar metadata
```

with legacy rows such as
`{"ts_ms":1796028773002,"level":"error","service":"api","code":"E_TIMEOUT","msg":"upstream timeout","fields":{...}}`.

- **Read-only.** `vela query`, `agg`, `tail`, and `stats` read legacy
  files, including `active.jsonl` up to its last newline. Payload names are derived
  from the sidecar file name; the sidecar's `file` field is not trusted.
- **Never written.** Opening a legacy directory as owner (an embedded writer
  or `vela emit --dir`) or running `vela maintain` on it fails
  with "legacy (0.1) directory: this version only reads it; stop the 0.1
  writer and write to a new directory".
- **No migration.** Keep the old directory as a read-only source until its
  data expires. See [runbook.md](runbook.md#cut-over-from-a-legacy-directory).

Legacy rows are shown like `record` lines; see
[otel-mapping.md](otel-mapping.md#legacy-rows).


## Search measurement

Run `cargo run --release -p vela-observability-fs --example search` from `rust/` on
Linux. This sample uses 2,016,000 journal rows over 14 days with the
constrained profile and 20 samples per case. Cold runs request page
eviction. Warm runs repeat immediately. The benchmark checks ordered
matches and coverage. Costs vary with the host. The full payload check
explains why read volume stays high even when few segments decompress.

```text
mode needle cache index_B read_B segments peak_KiB p95_throttle_ms p95_us
forced checkpoint cold 386998 10234564 28 8740 2580 3451277
forced checkpoint warm 386998 10234564 28 8740 2558 3411340
forced journal cold 386998 10234564 28 8740 2434 3255893
forced journal warm 386998 10234564 28 8740 2439 3251646
forced missing cold 386998 10234564 28 8740 2590 3463309
forced missing warm 386998 10234564 28 8740 2647 3530743
v5 checkpoint cold 285334 10132900 28 6280 2571 3437710
v5 checkpoint warm 285334 10132900 28 6280 2533 3377181
v5 journal cold 285334 10132900 28 6280 2432 3251997
v5 journal warm 285334 10132900 28 6280 2414 3216724
v5 missing cold 285334 10132900 28 6280 2602 3484011
v5 missing warm 285334 10132900 28 6280 2568 3425427
v6 checkpoint cold 386998 10234564 1 6368 271 329995
v6 checkpoint warm 386998 10234564 1 6368 282 328559
v6 journal cold 386998 10234564 28 8740 2430 3251311
v6 journal warm 386998 10234564 28 8740 2421 3226293
v6 missing cold 386998 10234564 0 3700 279 305209
v6 missing warm 386998 10234564 0 3700 290 305209
```

## Raw metric samples

The store at `raw-metrics-v1/` has a single owner. `CURRENT` authenticates
one versioned manifest with the committed WAL ranges, sealed blocks,
pruning bounds and losses. Preserve the whole root for recovery. File
lengths and orphan blocks cannot establish commitment. Readers check
frame integrity and pin a consistent snapshot without an owner lock.

### Blocks and indexes

Manifest version 1 supports three generations of blocks alongside binary
`WAL2` active segments. A missing `format` or `format: 1` denotes a legacy
block or JSON WAL prefix. `format: 2` (`CLB2`) and `format: 3` (`CLB3`)
name complete immutable columnar files at offset zero, with level (`0..=2`),
exact length, decoded size, sequence and event extrema, sample count and
digest. All new immutable blocks are emitted in `CLB3`, while existing
`CLB2` and v1 blocks remain readable. Active metrics writes under grouped
`[signals.metrics].sync_interval` (default `"1s"`, `"0s"` for strict
per-batch sync; overridable per stream via `[[streams]]`) append CRC32C-framed
binary `WAL2` records (`SeriesDef` strictly before `SampleBatch`) to
preallocated `wal2-<id>` segments, avoiding per-request manifest rewrites
and recording a durable `power_loss_gap` on unclean torn-tail recovery.
The manifest still has a 4 MiB limit. See
[the wire contract](../specs/domains/storage.md#req-p2b004-compact-raw-metric-block-wire-format)
for field encodings and codec tags.

| Region in file order | Contents |
| --- | --- |
| Header | Four ASCII bytes `CLB3` (or `CLB2`), level byte, three zero bytes |
| Chunk groups | Independent zstd frames targeting 256 KiB decoded (`CLB3`, zstd level 3; 128 KiB for `CLB2`), ordered by series ID, event time and sequence |
| Footer | Independent zstd frame with bounds, canonical series dictionary, inverted postings, group directory and maximal sequence runs |
| Trailer | Three little-endian u64 values for footer offset, compressed size and decoded size |

Each `CLB3` group starts with a delta-varint shared batch table
`[(seq_base, received_ns, common_event_ns)]`, followed by 1,024–4,096 sample
columnar chunks with constant-flag fast paths, 2nd-order Int/Decimal DoD,
bit-level Gorilla/Chimp XOR, and compact explicit/exponential histograms. The
manifest SHA-256 covers the header, compressed footer and trailer. Each
directory entry authenticates its compressed group separately. Resident
readers (`vela serve` `query_socket`) cache verified immutable footers in a
bounded LRU while cold CLI reads always verify full footer integrity on disk.

Readers validate footer postings against the dictionary before using them.
They use only the sequence runs of a block outside the requested time.
Exact name, service and point-label predicates narrow the series IDs.
The group must intersect both those IDs and the requested time including
lookback and offsets. Readers also fetch scrape evidence and verify any
overlap across the entire snapshot, including excluded times. Repeated
sequences must agree before filtering. A successful selective read checks
only the payloads it touches. A full scan checks every group and rebuilds
the sequence runs. Treat partial coverage as a gap.

### Compaction and retention

The owner seals committed WAL prefixes into L0 by event partition, once the
WAL holds 4 MiB of decoded records (less with a small resident limit) or a
partition ends. Eight seals or a closed partition trigger L1, combining the
seals with any existing L1 for that window. A closed partition that still
receives records waits until none arrived for 30 seconds, so a backfill is
not merged again after each request. The configured one- or two-hour width
stays fixed. After midnight UTC plus lateness, maintenance merges the
day into L2, splitting windows that cross midnight. Accepted backfill
can reopen a day. Maintenance yields between batches and can defer work
when there is too little memory or temporary disk space.

Replacements become visible together through a synced manifest and
atomic `CURRENT` swap. Old files are reclaimed afterwards. Age retention
prunes whole blocks by maximum event time, so the oldest daily block
can keep nearly one additional day. Byte pressure can evict older blocks
earlier. Check reported pruning bounds and losses before interpreting
missing series.

### Upgrade and rollback

Stop acquisition, drain and sync the owner and take a consistent offline
snapshot of the data directory. Upgrade every offline reader before
starting the new owner. Existing v1 blocks stay readable alongside CLB2
and convert during ordinary compaction. Keep historical `metrics/otlp-*`
intervals through expiry. Raw queries report a gap before cutover and
cannot reconstruct samples from interval totals.

Older binaries cannot read CLB2. To roll back, stop acquisition and the
owner, save the current store separately, and restore the entire pre-upgrade
snapshot offline. Account for writes since that snapshot before resuming.
Never edit format tags, reset the epoch or mix files from two snapshots.
