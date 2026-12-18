---
description: Explains the plain-file storage design, single-owner lifecycle, and legacy compatibility.
---

# Vela storage

Status: **Draft, revision 11** (plain files, modelled on journald and
VictoriaMetrics; review round 1 applied; phase 1 implemented). Part of the [design](overview.md).

## 0. Principle and prior art

Vela stores diagnostic logs. **Logs must be reliable with very high
probability, not absolutely.** Losing the last second of records on a crash
or power loss, or a damaged file on bad hardware, is acceptable; slowing the
application or adding machinery to prevent such rare losses is not.

Two widely deployed systems make exactly this trade-off, and Vela follows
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
returns to plain files — essentially the 0.1 format with its one real bug fixed.

What 0.2.0 guarantees:

1. **Crash consistency at file granularity.** A completed segment is either
   fully present or absent; a crash never leaves a half-written segment or
   index visible.
2. **No application impact.** The caller only enqueues; writes happen once per
   second on a background thread; `fsync` only at rotation.
3. **Idempotent metrics.** Recomputing a metric interval atomically replaces
   its file.

Accepted: up to `flush_interval` (1 s) of records on a process crash; the
active file's unsynced tail on power loss; a damaged file on hardware
corruption (skipped and reported); approximate budgets; best-effort
ingest.

## 1. Layout

```text
<store>/<stream>/                 # 0700, owned by the store uid
  owner.lock                      # flock held by the single writer
  policy.json                     # retention and rotation settings
  pruned.json                     # newest effective time removed by retention
  active-<n>.jsonl                # current file, appended by the owner
  seg-<n>.jsonl.zst               # finished file, compressed, immutable
  seg-<n>.idx.json                # index; its presence marks the segment complete
  seg-<n>.blocks                  # what each block of the segment contains
```

`<n>` is a 20-digit increasing file number. Only the owner creates, renames,
or deletes files. Everything is plain NDJSON (`active-*`) or zstd-compressed
NDJSON (`seg-*`), readable with `rg`, `jq`, and `zstdcat`.

## 2. Ownership

- One owner per stream holds `flock(owner.lock)`; another writer gets
  `stream_busy`. This removes the 0.1 data-loss race, where `vela maintain`
  renamed `active.jsonl` while a writer still held it: now nobody but the
  owner ever touches the active file.
- Owners: a Rust program embedding `vela-observability-fs`; `vela ingest` (used by the Go,
  Python, and Node SDKs and any NDJSON/OTLP producer); `vela maintain` when no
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
- **Write errors** (disk full): the batch is dropped and counted, and the
  active file is sealed immediately, so a partial line left by a short write is
  never followed by more data (readers stop at the last newline). The next
  batch starts a new file.
- **Rotation:** when `active-<n>` reaches `segment_bytes` (default 8 MiB) or
  `rotate_seconds` (default 1 h), the writer `fsync`s it, closes it, and
  starts `active-<n+1>`. The finished file is handed to the background
  thread; nothing renames it.

## 4. Compression (background, low priority)

For a finished `active-<n>.jsonl`:

1. Compress it to `seg-<n>.jsonl.zst.tmp`, ignoring a trailing partial line;
   `fsync`; rename to `seg-<n>.jsonl.zst`. A new zstd frame with its own
   checksum starts about every 256 KiB of raw text. The frames together are
   still one ordinary `.zst` file. Levels 2 and 3 use the `fast` strategy of
   zstd with matches of 7 bytes or more: records repeat long keys and values, so
   that this is both faster and smaller than the defaults of these levels.
2. Write `seg-<n>.blocks` the same way. It says what each of these blocks
   contains (see below). It is left out when there is no room for it.
3. Write `seg-<n>.idx.json.tmp` (record count, effective and received time
   range, severity counts, services, event names), `fsync`, rename to
   `seg-<n>.idx.json`. **The index rename completes the segment.**
4. Delete `active-<n>.jsonl`; `fsync` the directory.

The background thread is rate limited (default 32 MiB/s of raw input), pauses
while the write queue is above half full, and periodically picks up any
finished raw file that was not compressed yet (for example after a failed
attempt on a full disk). `vela maintain` frees space by retention before it
compresses. (Lowering the OS CPU/I/O priority is planned.)

## 5. Startup recovery

Like VictoriaMetrics, startup only removes incomplete work:

- `*.tmp` files are deleted.
- `seg-<n>.jsonl.zst` without its index is deleted: either compression was
  interrupted (the raw file is still there and is compressed again) or
  retention was interrupted after removing the index (the data had expired and
  must not come back).
- `active-<n>.jsonl` with a complete segment is deleted (step 4 was
  interrupted).
- Older `active-<n>` files (from a crashed owner, or sealed after a write
  error) are compressed in the background. The newest one is reused as the
  active file if it ends with a newline and is within the rotation limits, so
  short-lived owners (one `vela emit` per call) do not create a segment per
  run.

## 6. Reading

- List the directory. For each `n`, read the complete segment if its index
  exists, otherwise `active-<n>.jsonl` up to its last newline. If an active
  file disappears during the scan, that file number's segment is read instead
  (it was just compressed); a vanished segment was removed by retention.
- `seg-<n>.blocks` lets queries read only the blocks that can match. For each
  block it holds the time range, the number of records by service and level,
  filters for trace ids, span ids, event names, words and exact attribute
  values, and the longest span duration. It also holds the resource definitions, so that a block can be
  decoded without the ones before it.
- Counts by service and level come from the index alone, for blocks that lie
  completely inside the time range.
- A v7 index is trusted when its metadata checksum matches and the seal
  trailer at the end of the payload names the same seal id, file number, frame
  count and length. A block index is used only when it names the same seal and
  index, and the payload did not change after the seal. Neither reads a data
  frame.
- Without a usable block index, a reader decodes every frame through
  `seg-<n>.idx.json`. v5 and v6 segments are verified in full against their
  payload tag first, as older versions do.
- A block or segment whose checksum fails is skipped and counted as unreadable
  (`partial`).

A query cannot see damage in a block that it skips, and that damage cannot
change its answer. `vela maintain --verify` reads every segment in full on
demand, without the owner lock, and records nothing. Operators who want regular
scrubbing schedule it, for example with a systemd timer.

Every line of an active file is checked as it is read, but only lines that can
match are parsed into records.

Retention uses **effective time** (the index's newest record time), the same
clock queries use. The owner keeps `pruned.json` with the newest effective
time ever pruned; a window starting at or before it is `partial`
(`retention`).

## 7. Retention and budget

The owner deletes the oldest segments (index first, then data) when their
newest effective time is older than `retain` (default 72 h) or while the
stream exceeds `max_bytes` (default 512 MiB). If compression falls behind and
segments alone cannot bring the stream under budget, finished raw files are
deleted too, oldest first; the file being written is always kept. Retention
runs after every compression and every minute. When the disk is full, records
are dropped and counted. Budgets are approximate.

## 8. Metrics files

Metrics live in their **own** stream directory, owned by whoever computes
them (`vela agg --emit-metrics --out <dir>` or an SDK meter), never inside a
log stream owned by another process. Each interval is
`<dir>/metrics/<emitter>/<interval_id>.json` (points plus the scan's
coverage), written via write-temp-then-rename, so recomputing an interval
replaces it atomically and can never double-count (data model §6). The owner
deletes interval files by age.

On shutdown the writer stops accepting records, appends everything already
queued, lets the background thread finish its current job, and only then
releases `owner.lock`.

Every write path follows the single-owner rule: `vela emit --dir` and
`vela ingest` fail with `stream_busy` when an application already owns the
directory; they are meant for directories they own (for example a CLI-only
stream).

## 9. `vela ingest` (pipe owner)

- The sink checks `vela --version` (at least 0.2.0) and spawns
  `vela ingest --stream <dir>`; batches are NDJSON with a small header
  (`{"batch":<seq>,"lines":<n>}`) and their own definition lines; a metric
  interval batch carries the complete point set and is written as one
  interval file.
- **Sink side:** a `Logger` call only enqueues into a bounded
  in-memory queue (drops counted); a background thread writes batches to the
  pipe and reads replies, so a slow or stuck child never blocks the caller.
- **Replies:** `ok` (after the batch was appended) or `error{reason}`. On a
  clean close the sink sends EOF and waits briefly (default 2 s) for the
  replies; the child appends everything it received before exiting.
- Delivery is best effort: no retries; a batch without reply when the child
  exits is counted as unknown; the sink restarts the child (at most 3 times
  per minute) and drops records meanwhile.

## 10. Legacy (0.1) compatibility

Vela never owns or maintains a legacy directory: opening one for writing or
`vela maintain` fails with `legacy_layout` and explains the cutover. A
`log_fs` source reads both layouts: the legacy `active.jsonl` (up to the last
newline) and `seg-<min>-<max>-<seq>.jsonl.zst` with legacy sidecars (payload
names derived from sidecar file names, fixing the 0.1 code that trusted
`meta.file`). Cutover: stop the legacy writer and its maintenance timer,
start the new writer on a new directory, and query both until the legacy
data expires.

## 11. Tests

- Kill the owner at every step of sections 3–5 and 7, restart, and read:
  nothing half-written is visible; at most the last flush interval is lost;
  interrupted retention never brings data back. (Implemented in `vela-observability-fs`
  tests for each compression step, torn lines, interrupted retention, raw
  backlog reclamation, legacy reading, corrupted segments, and the async writer.)
- Disk full during writes and compression; readers during rotation,
  compression, and retention; a corrupted segment is quarantined and skipped.
- Benchmarks (query doc §7).
