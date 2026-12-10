---
description: Describes the stream and metric directory formats, recovery, and read-only legacy layout.
---

# Storage format

This document describes the on-disk layout of a Clio stream directory as
written by Clio 0.2 (`clio-fs`), and how the read-only legacy layout of Clio
0.1 is handled. The design rationale is in
[design/storage.md](design/storage.md).

Everything is plain NDJSON or zstd-compressed NDJSON, readable without Clio:

```bash
rg 'timeout' /var/lib/myapp/logs/active-*.jsonl
zstdcat /var/lib/myapp/logs/seg-*.jsonl.zst | jq -c 'select(.severity_number >= 17)'
```

## Layout

```text
<stream>/                           # mode 0700, owned by the writing user
  owner.lock                        # flock held by the single owner
  policy.json                       # rotation and retention settings
  pruned.json                       # newest effective time ever removed by retention
  active-<n>.jsonl                  # current or not-yet-compressed file (plain NDJSON)
  seg-<n>.jsonl.zst                 # finished file, zstd with content checksum, immutable
  seg-<n>.idx.json                  # index; its presence marks the segment complete
```

`<n>` is a 20-digit, zero-padded, increasing file number. Only the owner
creates, renames, or deletes files. Temporary files end in `.tmp`.

### `policy.json`

```json
{"retain_seconds":259200,"rotate_seconds":3600,"segment_bytes":8388608,"max_bytes":536870912,"zstd_level":3}
```

| Field | Default | Constraint |
| --- | --- | --- |
| `retain_seconds` | 259200 (72 h) | ≥ 60 |
| `rotate_seconds` | 3600 (1 h) | 1 ..= `retain_seconds` |
| `segment_bytes` | 8 MiB | ≥ 4096 |
| `max_bytes` | 512 MiB | ≥ 2 × `segment_bytes` |
| `zstd_level` | 3 | 1 ..= 19 |

The owner writes the defaults when the file is missing. `clio maintain
--retain/--rotate/--segment-bytes/--max-bytes` replaces it.

### Lines

Each line is one of:

- a **definition line**, which declares a resource and scope for the records
  after it in the same file:

  ```json
  {"clio_def":"res","id":1,"resource":{"attributes":{"service.name":"api","host.name":"node-1"}},"scope":{"name":"api.http","version":"1.4.0"}}
  ```

- a **`record` line**, which references a definition through `res`:

  ```json
  {"time_unix_nano":1796028773002000000,"received_unix_nano":1796028773002104000,"severity_number":17,"severity_text":"ERROR","body":"upstream timeout","attributes":{"http.route":"/v1/items"},"trace_id":"5b8efff798038103d269b633813fc60c","span_id":"eee19b7ec3c1b174","res":1}
  ```

Definition ids are local to a file. A reader applies a definition to the
lines that follow it until a later definition line with the same id replaces
it. Field semantics are in [otel-mapping.md](otel-mapping.md).

### Index (`seg-<n>.idx.json`)

```json
{"version":2,"file":"seg-00000000000000000001.jsonl.zst","min_ts_ms":1796051950164,"max_ts_ms":1796051950167,"record_count":2,"raw_bytes":397,"compressed_bytes":168,"level_counts":{"info":1,"warning":1},"services":["cli"]}
```

Times are effective times in milliseconds. Queries use the time range,
severity counts, and services to skip a segment without decompressing it.

### `pruned.json`

Records the newest effective time (ms) that retention has removed. A query
or metric interval whose window starts at or before it is reported as
`partial` with a retention reason.

## Write lifecycle

1. **Append.** The owner appends batches to `active-<n>.jsonl` (about once
   per second for the embedded writer; every second or at each batch end for
   `clio ingest`). No `fsync`.
2. **Write error.** The batch is dropped and counted and the active file is
   sealed; readers stop at its last newline. The next batch opens a new file.
3. **Rotate.** At `segment_bytes` or `rotate_seconds`, `fsync` and close the
   active file and open `active-<n+1>.jsonl`.
4. **Compress.** Write `seg-<n>.jsonl.zst.tmp` (ignoring a trailing partial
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
- `seg-<n>.jsonl.zst` without an index is deleted (interrupted compression,
  whose raw file still exists, or interrupted retention, whose data expired).
- `active-<n>.jsonl` whose segment is complete is deleted.
- Older active files are queued for compression. The newest is reused if it
  ends with a newline and is within the rotation limits, so short-lived
  owners such as `clio emit` do not create a segment per run.

## Reading

Readers take no locks. For each file number they read the complete segment
if its index exists, otherwise the active file up to its last newline. If an
active file disappears mid-scan, the segment with the same number is read
instead. A segment that fails to decompress or fails its checksum is skipped
and counted, and the result becomes `partial`.

## Metrics directories

Metric intervals written by `clio agg --emit-metrics` live in their own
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

Clio 0.1 wrote a different layout:

```text
<dir>/
  policy.json
  active.jsonl                              # shared append-only hot file
  seg-<min_ts>-<max_ts>-<seq>.jsonl.zst     # cold segment
  seg-<min_ts>-<max_ts>-<seq>.meta.json     # sidecar metadata
```

with legacy rows such as
`{"ts_ms":1796028773002,"level":"error","service":"api","code":"E_TIMEOUT","msg":"upstream timeout","fields":{...}}`.

- **Read-only.** `clio query`, `agg`, `tail`, and `stats` read legacy
  files, including `active.jsonl` up to its last newline. Payload names are derived
  from the sidecar file name; the sidecar's `file` field is not trusted.
- **Never written.** Opening a legacy directory as owner (an embedded writer,
  `clio ingest`, `clio emit --dir`) or running `clio maintain` on it fails
  with "legacy (0.1) directory: this version only reads it; stop the 0.1
  writer and write to a new directory".
- **No migration.** Keep the old directory as a read-only source until its
  data expires. See [runbook.md](runbook.md#cut-over-from-a-legacy-directory).

Legacy rows are shown like `record` lines; see
[otel-mapping.md](otel-mapping.md#legacy-rows).
