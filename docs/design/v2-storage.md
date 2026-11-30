# Clio v2 storage

Status: **Draft, revision 9** (simplified). Part of the
[v2 design](v2-overview.md).

## 0. Principle

Clio stores diagnostic logs. **Losing a few records in a rare failure is
acceptable; slowing the application or adding complexity to prevent rare
losses is not.** The design therefore handles the common cases well —
process crashes, disk full, concurrent readers, restarts — and accepts that
power loss, hardware corruption, or hostile local users may lose or damage
recent data. Every mechanism below exists for a common case.

What v2.0 guarantees:

1. **Crash consistency.** A process crash never corrupts a stream and never
   duplicates records; committed records survive it.
2. **One copy.** Each committed record is stored once: in a hot frame row or
   in a cold segment, never both, never neither (until retention removes it).
3. **No application impact.** Logging never blocks or does I/O on the caller's
   thread (section 3).
4. **Idempotent metrics.** Recomputing a metric interval replaces it.

Accepted: a power loss may drop the last minute of records; a corrupted
database is detected by SQLite and the stream is set aside; ingest is best
effort; budgets are approximate.

## 1. Layout

```text
<store>/<stream>/            # directory 0700, owned by the store uid
  owner.lock                 # flock held by the single writer
  stream.db, stream.db-wal, stream.db-shm      # SQLite (WAL)
  seg-<n>-<token>.jsonl.zst                    # cold segment (immutable)
```

- One **owner** process writes a stream, holding `flock(owner.lock)`; a second
  writer gets `stream_busy`. Readers are any number of processes on the same
  host using SQLite read transactions.
- Owners: a Rust program embedding `clio-fs`; `clio ingest` (used by the Go,
  Python, and Node SDKs and by any NDJSON/OTLP producer); `clio maintain`
  when no other owner runs.
- Paths: the stream directory is created `0700`; files are opened without
  following symlinks; segment names are derived from the generation number
  and a random token stored in the database, never read from data.
- Writing requires a local filesystem (ext4, xfs, btrfs, zfs, f2fs, apfs,
  tmpfs); network filesystems are refused because SQLite WAL needs local
  locking.

## 2. Database

- Settings: `journal_mode=WAL`, `synchronous=NORMAL` (no `fsync` per commit;
  commits survive process crashes), `auto_vacuum=INCREMENTAL`,
  `temp_store=MEMORY`, bounded page cache. SQLite is the pinned bundled
  amalgamation.
- Tables (essentials):

```sql
stream(stream_uuid, signal, created_at, schema_version, emitter_json NULL)
generations(n PRIMARY KEY, state IN ('open','sealed','committed','pruned'),
            records, raw_bytes, received_min, received_max, eff_min, eff_max,
            segment_token NULL, index_json NULL)
definitions(n, id, def_json, PRIMARY KEY(n, id))
frames(n, frame_no, records, received_min, received_max, eff_min, eff_max,
       body BLOB,              -- zstd level 1 NDJSON, with zstd checksum
       PRIMARY KEY(n, frame_no))
metric_intervals(emitter, interval_id, computed_at, coverage, points,
                 PRIMARY KEY(emitter, interval_id))
metric_points(emitter, interval_id, series_key, point_json,  -- resource inline
              PRIMARY KEY(emitter, interval_id, series_key))
watermark(pruned_effective_max)       policy(from_ns, to_ns, mode)
```

- `u64` nanosecond times are stored as signed `INTEGER` `v − 2^63`, which
  keeps ordering.

## 3. Writing and performance

- **Caller:** an embedded `log` call validates bounded fields, serializes
  the record, and pushes it onto a bounded queue. It never blocks and never
  does I/O; when the queue (default 32 MiB) is full the record is dropped and
  counted. Go/Python/Node clients write to the ingest pipe from a background
  thread in the same way.
- **Writer thread** (one per stream): every `commit_interval` (default 1 s)
  it compresses the queued records into one frame (zstd level 1, built-in
  checksum), inserts the frame and any new definitions in **one
  transaction**, and updates the open generation's counters. A frame holds at
  most 10 000 records / 16 MiB; definitions are capped at 256 per generation.
- **Checkpoints:** `wal_checkpoint(PASSIVE)` when the WAL exceeds 16 MiB or
  every 60 s. These are the only regular `fsync`s.
- **Disk full** (`SQLITE_FULL`): the transaction is rolled back, the frame's
  records are dropped and counted, the owner keeps running. Other I/O errors
  stop the owner; it restarts from the last committed state.
- **Generations:** the open generation is sealed when its size reaches
  `segment_bytes` (default 8 MiB), after `rotate_seconds`, at the definition
  cap, or on close; an empty generation is deleted.
- **Background work** (compaction, retention, vacuum) runs on a separate
  low-priority thread (`nice 19`, idle I/O class) with an I/O rate limit
  (default 32 MiB/s), pausing while the write queue is above half full.
- **Bytes written:** frames are compressed before they reach the WAL, so WAL,
  checkpoint, and segment writes together are expected to stay at or below
  v1's ≈ 1.1× of raw input (benchmark gate, query doc §7).

## 4. Compaction

For a sealed generation:

1. Read its definitions and frames (zstd checksums verify each frame) and
   write `seg-<n>-<token>.jsonl.zst`: definition lines first, then the
   records; `fsync` the file and the directory.
2. Decompress it once and compare record counts.
3. In **one transaction**: mark the generation `committed` with its token and
   index, and delete its frame rows.

If the process dies before step 3, the frames remain authoritative and the
unreferenced file is removed at startup. After step 3, the file is
authoritative. This is the only file protocol Clio owns.

## 5. Retention and budget

- Oldest committed generations are pruned when `received_max` is older than
  `retain`, or while the stream's size exceeds `max_bytes`. One transaction
  marks the generation `pruned` and raises `pruned_effective_max`; then the
  segment file is deleted. Freed database pages are returned with
  `incremental_vacuum`.
- Size = database pages in use + WAL + segment files. When it exceeds
  `max_bytes` after pruning, new records are dropped and counted. The limit
  is approximate.

## 6. Startup

Acquire `owner.lock`; open the database (if SQLite reports corruption, the
stream is refused — `clio stream retire` moves the directory aside and a new
stream is started); run `wal_checkpoint(TRUNCATE)`; delete segment files
whose token is not referenced by a `committed` generation (interrupted
compactions or prunes); leave unknown files alone.

## 7. Reading

- A query opens a read transaction (a consistent snapshot of committed
  state) and reads hot frames and cold segments of the snapshot's
  generations; zstd checksums detect damaged data, which is skipped and
  reported as `partial`.
- If a segment was pruned while the query ran, its records are simply absent
  and the result is `partial` (`retention`) when it overlapped the window.
- Coverage is `partial` (`retention`) for windows that start at or before
  `pruned_effective_max`, and `partial` (`before_stream_start`) for windows
  before the stream's `created_at`.
- `clio stream export` copies a stream (SQLite backup API plus segments) for
  reading on another host.

## 8. `clio ingest` (pipe owner)

- The client checks `clio version --json` (exact release version before 1.0)
  and spawns `clio ingest --stream …`, which prints
  `{"clio_pipe":1,"version":"x.y.z"}`.
- Each batch is a header `{"batch":<seq>,"lines":<n>,"bytes":<b>}` followed by
  its definition lines and records (limits enforced while reading; a framing
  error ends the child). A metric interval batch adds
  `"metric_interval":{"emitter":…,"interval_id":k}` and carries the complete
  point set (≤ 9 000 points), applied as one replacement.
- Replies: `committed` or `failed{reason}`. Delivery is best effort: the
  client never retries; batches without a reply when the child exits are
  counted as `unknown`. The client restarts the child (at most 3 times per
  minute) and drops records while it is unavailable.

## 9. Legacy v1 directories

v2 does not migrate v1 stores; their default retention is 72 hours.
Cutover: stop the v1 writer and its maintenance timer, start writing to a new
v2 stream, and query the old directory read-only (a `log_fs` source detects
the v1 layout) together with the new stream until the old data expires; then
delete it. The legacy reader reads committed v1 segments and `active.jsonl`
up to its last newline, derives payload names from sidecar file names (fixing
the current code that trusts `meta.file`), and reports `partial` if staging
files are present.

## 10. Tests

- Crash tests: kill the owner at every step of sections 3, 4, 5, and 6, then
  restart and read; every committed record is present exactly once and no
  uncommitted record is visible.
- `SQLITE_FULL` in the middle of a commit; readers running during commits,
  compaction, and retention.
- Benchmarks (query doc §7): caller latency, writer CPU, bytes written.
