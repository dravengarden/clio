# Clio v2 storage

Status: **Draft, revision 10** (re-evaluated: plain files, modelled on
journald and VictoriaMetrics). Part of the [v2 design](v2-overview.md).

## 0. Principle and prior art

Clio stores diagnostic logs. **Logs must be reliable with very high
probability, not absolutely.** Losing the last second of records on a crash
or power loss, or a damaged file on bad hardware, is acceptable; slowing the
application or adding machinery to prevent such rare losses is not.

Two widely deployed systems make exactly this trade-off, and Clio follows
them rather than a database:

- **VictoriaMetrics/VictoriaLogs** have no write-ahead log: ingested data is
  buffered in memory for about a second and then written as an immutable
  part; an unclean shutdown can lose the last seconds, but new parts and
  merges are all-or-nothing, so stored data is never left half-written, and
  incomplete parts are deleted at the next start.
  ([docs](https://docs.victoriametrics.com/victoriametrics/single-server-victoriametrics/))
- **systemd-journald** appends to mostly append-only files, rotates them by
  size or time, never modifies a rotated file again, and when a file is
  found corrupted it is renamed with a `~` suffix and a fresh file is
  started; readers work around damage instead of repairing it.
  ([systemd-journald.service(8)](https://man7.org/linux/man-pages/man8/systemd-journald.service.8.html),
  [design rationale](https://bugs.freedesktop.org/show_bug.cgi?id=64116))

Revisions 6–9 used SQLite. It worked, but it added a native dependency,
roughly doubled bytes written (WAL plus checkpoint), made hot data opaque to
`rg`/`jq`, and bought transactional guarantees logs do not need. Revision 10
returns to plain files — essentially v1's format with its one real bug fixed.

What v2.0 guarantees:

1. **Crash consistency at file granularity.** A completed segment is either
   fully present or absent; a crash never leaves a half-written segment or
   index visible.
2. **No application impact.** The caller only enqueues; writes happen once per
   second on a background thread; `fsync` only at rotation.
3. **Idempotent metrics.** Recomputing a metric interval atomically replaces
   its file.

Accepted: up to `flush_interval` (1 s) of records on a process crash; the
active file's unsynced tail on power loss; a damaged file on hardware
corruption (quarantined and skipped); approximate budgets; best-effort
ingest.

## 1. Layout

```text
<store>/<stream>/                 # 0700, owned by the store uid
  owner.lock                      # flock held by the single writer
  policy.json                     # retention and rotation settings
  active-<n>.jsonl                # current file, appended by the owner
  seg-<n>.jsonl.zst               # finished file, compressed, immutable
  seg-<n>.idx.json                # index; its presence marks the segment complete
  seg-<n>.jsonl.zst~              # quarantined damaged segment (journald style)
  metrics/<emitter>/<interval>.json   # metric interval, replaced atomically
```

`<n>` is a 20-digit increasing file number. Only the owner creates, renames,
or deletes files. Everything is plain NDJSON (`active-*`) or zstd-compressed
NDJSON (`seg-*`), readable with `rg`, `jq`, and `zstdcat`.

## 2. Ownership

- One owner per stream holds `flock(owner.lock)`; another writer gets
  `stream_busy`. This removes v1's data-loss race, where `clio maintain`
  renamed `active.jsonl` while a writer still held it: in v2 nobody but the
  owner ever touches the active file.
- Owners: a Rust program embedding `clio-fs`; `clio ingest` (used by the Go,
  Python, and Node SDKs and any NDJSON/OTLP producer); `clio maintain` when no
  other owner is running.
- Readers take no locks.

## 3. Writing

- **Caller:** validates bounded fields, serializes the record, and pushes it
  onto a bounded in-memory queue (default 32 MiB). It never blocks and never
  does I/O; when the queue is full the record is dropped and counted.
- **Writer thread:** every `flush_interval` (default 1 s) it appends the queued
  records to `active-<n>.jsonl` with one `write`. Before the first record that
  references a resource/scope, it writes that definition line into the same
  file (data model §5), so every file is self-describing.
- **No `fsync` on the write path.** Data written with `write` survives a
  process crash; only power loss can drop the OS cache.
- **Write errors** (disk full): the batch is dropped and counted; the writer
  retries with the next batch.
- **Rotation:** when `active-<n>` reaches `segment_bytes` (default 8 MiB) or
  `rotate_seconds` (default 1 h), the writer `fsync`s it, closes it, and
  starts `active-<n+1>`. The finished file is handed to the background
  thread; nothing renames it.

## 4. Compression (background, low priority)

For a finished `active-<n>.jsonl`:

1. Compress it to `seg-<n>.jsonl.zst.tmp` (zstd with content checksum),
   ignoring a trailing partial line; `fsync`; rename to `seg-<n>.jsonl.zst`.
2. Write `seg-<n>.idx.json.tmp` (record count, effective and received time
   range, severity counts, services, event names), `fsync`, rename to
   `seg-<n>.idx.json`. **The index rename completes the segment.**
3. Delete `active-<n>.jsonl`; `fsync` the directory.

The background thread runs at the lowest CPU and I/O priority with a rate
limit (default 32 MiB/s) and pauses while the write queue is above half full.

## 5. Startup recovery

Like VictoriaMetrics, startup only removes incomplete work:

- `*.tmp` files are deleted.
- `seg-<n>.jsonl.zst` without its index is deleted if `active-<n>.jsonl` still
  exists (compression is redone); otherwise its index is rebuilt.
- `active-<n>.jsonl` with a complete segment is deleted (step 3 was
  interrupted).
- Older `active-<n>` files (from a crashed owner) are compressed; the newest
  becomes the next file's predecessor, and writing continues in a new file.

## 6. Reading

- List the directory. For each `n`, read the complete segment if its index
  exists, otherwise `active-<n>.jsonl` up to its last newline. If a file
  disappears during the scan (compression or retention), re-list once.
- Indexes let queries skip segments by time, severity, service, and event
  name without decompressing them.
- A segment that fails to decompress or whose checksum fails is skipped and
  reported as `partial`; the owner renames it to `seg-<n>.jsonl.zst~` and
  never touches it again.
- Coverage is `partial` (`retention`) for windows older than the oldest
  retained data.

## 7. Retention and budget

The owner deletes the oldest segments (index first, then data) when their
newest receive time is older than `retain` (default 72 h) or while the
stream exceeds `max_bytes` (default 512 MiB). When the active file cannot
grow (disk full), records are dropped and counted. Budgets are approximate.

## 8. Metrics files

`clio agg --emit-metrics` and SDK meters write each interval as
`metrics/<emitter>/<interval_id>.json` (points plus the scan's coverage) via
write-temp-then-rename, so recomputing an interval replaces it atomically and
can never double-count (data model §6). Retention deletes interval files by
age.

## 9. `clio ingest` (pipe owner)

- The client checks `clio version --json` and spawns
  `clio ingest --stream <dir>`; batches are NDJSON with a small header
  (`{"batch":<seq>,"lines":<n>}`) and their own definition lines; a metric
  interval batch carries the complete point set and is written as one
  interval file.
- Replies: `ok` or `error{reason}`. Delivery is best effort: no retries; a
  batch without reply when the child exits is counted as unknown; the client
  restarts the child (at most 3 times per minute) and drops records meanwhile.

## 10. v1 compatibility

v2's layout is v1's plus the owner lock and file numbers. A `log_fs` source
reads both layouts: v1's `active.jsonl` (up to the last newline) and
`seg-<min>-<max>-<seq>.jsonl.zst` with v1 sidecars (payload names derived
from sidecar file names, fixing the current code that trusts `meta.file`).
Cutover: stop the v1 writer and its maintenance timer, start the v2 writer on
a new directory, and query both until the v1 data expires.

## 11. Tests

- Kill the owner at every step of sections 3–5 and 7, restart, and read:
  nothing half-written is visible; at most the last flush interval is lost.
- Disk full during writes and compression; readers during rotation,
  compression, and retention; a corrupted segment is quarantined and skipped.
- Benchmarks (query doc §7).
