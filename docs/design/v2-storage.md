# Clio v2 storage: SQLite metadata and hot frames, zstd cold segments

Status: **Draft, revision 8** (SQLite design with reduced guarantees; storage
review round 2 addressed). Part
of the [v2 design](v2-overview.md).

## 0. Guarantees (and non-guarantees)

Clio is a local diagnostic log store. v2.0 promises:

1. **Crash consistency.** After any crash or power loss, a stream contains
   exactly the transactions that committed durably, nothing partial; and
   every committed record is stored in **exactly one** authoritative place
   (a hot frame row or a verified cold segment) until retention removes it.
2. **Durable commit on request.** Every commit survives a crash of the
   process; a stream opened with `durability=power` additionally survives
   power loss. Results report the level actually provided:
   `power` (durable), `process` (default), or `volatile` (tmpfs).
3. **Idempotent metrics.** Recomputing a metric interval replaces it; it can
   never be counted twice (data model §6).
4. **Path safety.** Clio never reads, writes, or deletes files outside its
   stream directories.

Not promised in v2.0 (documented non-goals): exactly-once or at-least-once
delivery from producers (ingest is **best effort**), exact disk budgets
(budgets are **soft**), automatic repair or salvage of a corrupted database,
and tracking of records that arrive after a metric interval was computed
(recomputation picks them up; see data model §6.2).

## 1. Invariants

1. **The database is the truth.** Each stream has one SQLite database holding
   all state: identity, generations, hot frames, segment references and
   hashes, definitions, metric intervals, retention watermarks, policy
   history. Files are trusted only through it.
2. **Commit = SQLite transaction.** Readers use read transactions and see
   only committed state.
3. **One authoritative copy.** Compaction switches a generation from frame
   rows to a verified segment file in one transaction.
4. **Single owner.** One process holding `flock` on `owner.lock` writes a
   stream.
5. **Fail closed on I/O errors.** `SQLITE_IOERR*`, `SQLITE_CORRUPT`, a failed
   rollback, or a failed `fsync` stops the owner. A database failing
   `quick_check` is never written again (section 9).

Owners: a Rust program embedding `clio-fs`; `clio ingest` (used by the Go,
Python, and Node SDKs and any NDJSON/OTLP producer); `clio maintain` when no
other owner is alive.

## 2. Layout and path safety

```text
<root>/…/<store>/<stream>/
  owner.lock                       # stable inode; never replaced or deleted
  readers.lock                     # shared by readers, exclusive for retire/export
  CORRUPT                          # present only after detected corruption
  stream.db  stream.db-wal  stream.db-shm
  seg-<n>-<token>.jsonl.zst        # immutable cold segment
  seg-<n>-<token>.jsonl.zst.tmp    # segment being written
```

- `<stream>` matches `^[a-z0-9][a-z0-9._-]{0,63}$`; `<n>` is a 20-digit
  generation number; `<token>` is 16 random hex characters per compaction
  attempt. A segment name is valid only if it matches this grammar **and** its
  `<n>` equals the generation that references it; the database stores only
  the token, and the name is always derived, never taken from data.
- **Trusted path (StrictModes).** Every directory from `/` to the stream must
  be owned by root or the store uid and not writable by group/others; the
  store and stream are `0700`; **no directory on the path may carry an ACL
  that grants write or delete rights to another principal** (POSIX ACLs on
  Linux via `system.posix_acl_access`; extended ACLs on macOS via
  `acl_get_link_np`) — any such ACL fails the check. The path is resolved by
  a component walk with `openat(…, O_DIRECTORY|O_NOFOLLOW)`. Because no other user can modify any
  ancestor, absolute-path opens by SQLite cannot be redirected. The owner
  repeats the check on a timer (default 60 s) and stops on change.
- **Checked files.** Before SQLite opens the database, the owner and readers
  check `owner.lock`, `stream.db`, and (if present) `stream.db-wal` and
  `stream.db-shm` with `fstatat(…, AT_SYMLINK_NOFOLLOW)`: regular file, owned
  by the uid, mode `0600`, `st_nlink == 1`; the same checks apply to every
  segment opened (`O_NOFOLLOW|O_NONBLOCK`). The lock is taken on the inode just
  checked, and after SQLite opens the database the owner compares its inode
  with the checked one. **Every one of these files must be on the stream
  directory's mount**: same `st_dev` and same mount id (`statx` `STATX_MNT_ID`
  on Linux; `statfs` `f_mntonname`/`f_fsid` on macOS), so a bind-mounted
  database or WAL from another filesystem is refused and persistence is
  determined by the files SQLite actually uses.
- Temporaries are created only with `O_EXCL` and removed with `unlinkat`;
  final names are installed with no-replace renames relative to the stream
  descriptor (`renameat2(RENAME_NOREPLACE)` / `renameatx_np(RENAME_EXCL)`).
- **Creation.** Creating a stream creates the directory, `owner.lock`,
  `readers.lock`, and the database, then `fsync`s the stream directory **and
  each parent whose entry was created**, and only then sets
  `stream.created_complete = 1`. An owner opening a stream whose flag is 0
  (interrupted creation) repeats the directory `fsync`s up to the store and
  sets the flag before reporting any commit.

### 2.1 Platforms

- **Owning** requires Linux ≥ 4.19 or macOS ≥ 11 and a filesystem on the
  allowlist (ext4, xfs, btrfs, zfs, f2fs, apfs). `tmpfs` is allowed and
  reported as `volatile`. The filesystem type is probed on the stream
  directory itself.
- **Reading a live stream** uses SQLite WAL shared memory and locks, so
  readers must run on the same host as the owner, as the store uid, on an
  allowlisted local filesystem; they hold `readers.lock` shared during each
  read transaction. Other access (remote mounts, other hosts) uses
  `clio stream export`, which requires `owner.lock` (it is offline: the owner
  is stopped, or `clio maintain` holds the lock), takes `readers.lock`
  exclusively, copies the database with the SQLite backup API and every
  referenced segment, verifies the copy, and writes it as a new closed stream
  with the same `stream_uuid` marked `exported`.
- **Fork.** After `fork` without `exec`, a child must not use SQLite or the
  embedded writer at all (inherited SQLite mutexes may be held by vanished
  threads); after-fork handlers poison the writer and close its descriptors
  without flushing or unlocking.

## 3. Database

### 3.1 Settings

`journal_mode=WAL`, `synchronous=NORMAL` by default (WAL commits are
atomic and survive process crashes; a power loss can drop the commits since
the last checkpoint, never corrupt the database) or `synchronous=FULL` for
streams or ingest sessions with `durability=power` / `--require-durable`;
`auto_vacuum=INCREMENTAL`,
`foreign_keys=ON`; on macOS additionally `fullfsync=ON` and
`checkpoint_fullfsync=ON` (verified with `PRAGMA` reads on every writing
connection). Automatic checkpoints are disabled (`wal_autocheckpoint=0`);
the owner runs checkpoints explicitly and checks their results (3.3).
`temp_store=MEMORY` with a bounded `cache_size` and
`sqlite3_hard_heap_limit64`, so SQLite never writes temporary files outside
the stream directory; queries that would need more memory fail with
`query_too_large`. SQLite is the pinned amalgamation.

### 3.2 Schema (essentials)

```sql
stream(singleton, stream_uuid, signal, created_at, created_complete,
       data_since, stream_rev,  -- first commit time; per-transaction counter
       schema_version, store_dev, store_ino, stream_dev, stream_ino,
       emitter_json NULL)
generations(n PRIMARY KEY,
       state CHECK(state IN ('open','sealed','committed','quarantined','pruned')),
       opened_at, sealed_at, records, raw_bytes,
       received_min, received_max, eff_min, eff_max,          -- ordered u64 (3.4)
       segment_token NULL, segment_len NULL, segment_blake3 NULL,
       raw_blake3 NULL, index_json NULL,
       hot_chain BLOB,    -- running digest over definitions and frames, in order
       meta_blake3 NULL)  -- digest of (ranges, counts, index_json, definitions)
definitions(n, id, def_json, PRIMARY KEY(n, id))
frames(n, frame_no, records, raw_bytes, received_min, received_max,
       eff_min, eff_max, body BLOB /* zstd-1 NDJSON */, body_blake3,
       PRIMARY KEY(n, frame_no))
metric_intervals(emitter, interval_id, computed_at, coverage, points,
       status, last_error NULL, PRIMARY KEY(emitter, interval_id))
metric_points(emitter, interval_id, series_key, resource_hash, point_json,
       PRIMARY KEY(emitter, interval_id, series_key))
metric_resources(resource_hash PRIMARY KEY, def_json)  -- content-addressed
       -- (canonical encoding); unreferenced rows are deleted with the last
       -- interval that used them
watermarks(singleton, pruned_effective_max, pruned_effective_unknown)
losses(n PRIMARY KEY, reason, received_min, received_max,
       eff_min NULL, eff_max NULL)
policy(from_ns, to_ns, mode)   heartbeat(singleton, tick_ns)
```

### 3.3 Checkpoints and WAL size

- The owner runs `wal_checkpoint(PASSIVE)` when the WAL exceeds
  `checkpoint_bytes` (default 16 MiB) or every `checkpoint_interval`
  (default 60 s) — not after every commit; every `rotate_seconds` and before
  any destructive file operation it runs
  `wal_checkpoint(TRUNCATE)` through `sqlite3_wal_checkpoint_v2` and requires
  the returned `checkpointed == log` (all frames copied) and `SQLITE_OK`;
  anything less defers the destructive operation. Checkpoints run **after**
  the commit's outcome is recorded: a checkpoint `SQLITE_FULL` never changes
  an already committed tick, it only applies backpressure; other checkpoint
  I/O errors stop the owner.
- **WAL cap:** the owner measures the actual WAL file size and the
  checkpoint's reported progress; when the WAL exceeds `wal_max_bytes`
  (default 64 MiB), **all** writes except checkpoints — frames, metric
  replacements, compaction switches, heartbeats — wait (`wal_full`); metric
  replacements also go through the same space admission as frames (6.2), until a
  checkpoint reports full progress. Readers bound their read transactions by the query
  timeout (default 60 s).
- A single commit tick is bounded (≤ 32 MiB of frame bytes), so one
  transaction cannot exceed the WAL cap by more than that.

### 3.4 Timestamps

All `u64` nanosecond values (times, ranges, watermarks) are stored as signed
`INTEGER` `v − 2^63`, which preserves order exactly; conversions are
checked. Tests compare values on both sides of `2^63`.

## 3.5 Performance budget (application impact)

Logging must not slow the application. The design keeps all I/O off the
caller's path:

- **Caller cost.** An embedded `log` call validates bounded fields,
  serializes the record into a pre-allocated buffer, and pushes it onto a
  bounded lock-free queue; it never blocks, never allocates beyond the
  record, never performs I/O, and never takes a lock shared with the writer
  thread. When the queue is full the record is dropped and counted
  (`on_full: drop`, default). Go/Python/Node clients do the same and write
  to the ingest pipe from a background thread.
- **Writer thread** (one per stream): one SQLite transaction per
  `commit_interval` (default 1 s) batching every queued frame; zstd level 1
  and BLAKE3 per frame. Default `synchronous=NORMAL` means **no `fsync` per
  commit**; syncs happen only at checkpoints (by size or every 60 s) and
  when compaction publishes a segment. `durability=power` adds one WAL
  `fsync` per commit tick.
- **Background work** (compaction, retention, integrity scans, incremental
  vacuum) runs on a separate thread at the lowest CPU and I/O priority
  (`nice 19`, `ioprio IDLE` on Linux; `PRIO_DARWIN_BG` on macOS), with a
  configurable I/O rate limit (default 32 MiB/s) and pauses while the commit
  queue is above half full.
- **Bytes written.** Hot frames are zstd-1 compressed (typically 4–8× on
  logs) before they reach the WAL, so WAL + checkpoint writes are usually
  well below the raw log size; the cold segment adds roughly another
  compressed copy. Total bytes written per input byte are expected to be
  **below v1's ≈ 1.1×**; the benchmark gate (query doc §7) enforces ≤ 1.2×.
- **Memory:** queue ≤ 32 MiB, SQLite page cache ≤ 16 MiB, heap limit for
  queries, compaction buffers ≤ 2 × `segment_bytes` streaming.
- **Gates** (query doc §7): caller `log` p99 ≤ 2 µs and zero allocations
  beyond the record; writer CPU ≤ 2% of one core at 10 000 records/s of
  200-byte records; no `fsync` on the commit path in default mode.

## 4. Writing

### 4.1 Frames and commit ticks

- A frame is one embedded-writer flush or one ingest batch: records (≤ 10 000,
  each ≤ 1 MiB, frame ≤ 16 MiB uncompressed) stored as zstd-1 NDJSON with
  `body_blake3` over the uncompressed bytes. Definitions it needs are inserted
  into `definitions` (≤ 256 per generation, each ≤ 16 KiB; the owner seals
  early when needed). A batch whose definitions cannot fit an empty
  generation is rejected.
- **Batch-local definitions.** Ingest batches carry their own definition
  lines with batch-local ids; the owner maps them to generation-local ids in
  the same transaction that inserts the frame.
- One writer thread commits queued frames once per `commit_interval`
  (default 1 s) in one transaction, updating generation ranges, the
  generation's `hot_chain` (`blake3(previous ‖ each new definition ‖ frame_no
  ‖ body_blake3)`), and `heartbeat.tick_ns`.
- Configuration requires `segment_bytes ≥ max_frame_bytes + 256 × 16 KiB`, so
  every legal frame fits an empty generation together with a full
  definition prefix.

### 4.2 Failure handling

- **`SQLITE_FULL`:** the owner checks `sqlite3_get_autocommit`; if a
  transaction is still open it issues `ROLLBACK` and confirms autocommit is
  restored. Only then are that tick's frames reported failed (`write_failed`)
  and the owner continues. If rollback fails or cannot be confirmed, the
  owner stops.
- **Any other error** stops the owner; frames not yet committed have unknown
  outcome.
- Commits are reported with their persistence level (`power`, `process`, or
  `volatile`) everywhere
  (embedded API, ingest replies, OTLP ingest output).

### 4.3 Generations

The owner keeps one `open` generation and seals it (one transaction) when its
uncompressed size would exceed `segment_bytes` with the next frame (so the
cap is exact), at `rotate_seconds`, at the definition cap, or on close. A
generation with no frames is deleted instead.

### 4.4 Heartbeat and path checks

Independently of activity, every `heartbeat_interval` (default 60 s) and on
clean shutdown the owner commits `heartbeat.tick_ns` and re-runs the trusted
path check. Trace policy coverage uses the heartbeat (data model §7).

## 5. Compaction

For a `sealed` generation `n`, on the compactor thread:

1. In one read transaction, read its definitions and frames; verify every
   `body_blake3` and recompute `hot_chain` — a mismatch (changed definition,
   missing or reordered frame) ⇒ quarantine. Serialize the **cold format**: canonical definition lines
   first (data model §10.1), then the frame bodies in order. `raw_blake3` is
   the BLAKE3 of exactly these bytes. A frame hash mismatch ⇒ quarantine
   (section 7).
2. Create `seg-<n>-<token>.jsonl.zst.tmp` (`O_EXCL`), compress, `fsync` (with
   `F_FULLFSYNC` on macOS); decompress and require `raw_blake3`; build
   `index_json` from the decoded bytes and compute `meta_blake3`.
3. No-replace rename to the final name; `fsync` the directory.
4. One write transaction: require `state='sealed'`; set `committed`,
   `segment_token`, `segment_len`, `segment_blake3`, `raw_blake3`,
   `index_json`, `meta_blake3`; delete the frame rows.

Before step 4 commits, frame rows are authoritative and the file is
unreferenced; after it, the file is authoritative.

## 6. Retention and soft budget

### 6.1 Retention

- Generations are pruned oldest first in number order; `open` and `sealed`
  generations stop the scan; `quarantined` generations are pruned like
  committed ones (their loss is already recorded).
- A generation is pruned when its `received_max` is older than `retain`, or
  while the stream's **projected size** (the same quantity admission uses,
  6.2) exceeds `max_bytes`. Before an age-based decision the owner verifies
  `meta_blake3` (which covers the ranges); on mismatch it does not prune by
  age, quarantines the generation for verification, and reports it.
- One transaction: `state='pruned'`; fold `eff_max` into
  `pruned_effective_max` (or set `pruned_effective_unknown` if the range is
  unknown); delete its definitions; for a quarantined generation also delete
  its frame rows. The `losses` row is kept until `pruned_effective_max`
  covers its effective bounds (or forever while they are unknown and the
  unknown flag is set, which already marks overlapping windows partial).
- Then `wal_checkpoint(TRUNCATE)` (durability barrier), `unlinkat` the
  segment, `fsync` the directory. The pruned row keeps its `segment_token`
  until that directory `fsync` has succeeded, so startup can always identify
  the exact file a prune decided to delete. Periodically `incremental_vacuum` returns
  freed pages to the filesystem.
- Pruned generation rows older than `retain` are compacted into the
  watermark and deleted.

### 6.2 Soft budget

`projected size` = (`page_count − freelist_count`) × `page_size` + WAL size +
segment bytes + queued bytes + compaction reserve
(`zstd_compress_bound(segment_bytes)` + 64 KiB). Admission rejects frames
(`budget`) when it exceeds `max_bytes`, or when filesystem free space is below
`min_free_bytes` plus the same amounts, after trying to prune. The limit is
soft: concurrent growth of other files on the filesystem can still exhaust
it, in which case `SQLITE_FULL` handling (4.2) applies.

## 7. Verification and quarantine

- Hot frames are verified by `body_blake3` and cold segments by
  `segment_blake3` on every read; rows from a segment are released only after
  its hash verified. Before a sidecar index or range is used to **skip** a
  generation, the reader verifies `meta_blake3`; on mismatch it scans the
  generation instead.
- A verification failure makes the scan `partial` and is recorded by the
  owner as quarantine: one transaction sets `state='quarantined'` and inserts
  a `losses` row with the generation's bounds (or unknown). Quarantined data
  is never read; queries overlapping a loss are `partial`
  (`lost_generation`).

## 8. Startup

1. Trusted path and file checks (section 2); acquire `owner.lock`.
2. Open the database, verify settings, run `quick_check`; failure ⇒ section 9.
3. Verify stream identity and schema version.
4. **Durability barrier:** `wal_checkpoint(TRUNCATE)` must succeed before any
   file is deleted, so cleanup only acts on durably committed state.
5. List the directory once. For each name matching the segment grammar:
   - `.tmp`: unlink;
   - final name whose generation row is `committed` (or `quarantined`) with
     the same token: keep;
   - final name whose generation row is `sealed` (an interrupted compaction;
     its frame rows are verified authoritative), or `pruned` **with the same
     token**: unlink, then `fsync` the directory before the pruned row's token
     is cleared;
   - any other case (no row, different token, unexpected state): **keep**
     and report `unexplained_segment` in `clio doctor`.
   Unknown names are never touched.
6. A `committed` generation whose segment is missing ⇒ quarantine.

## 9. Corruption

When a `quick_check` fails or SQLite reports `SQLITE_CORRUPT` anywhere, the
owner first creates `CORRUPT` (`O_EXCL`, contents: time and error), `fsync`s
it and the directory, then exits. Any owner or reader that finds `CORRUPT`
refuses the stream (`failed`, `corrupt`); the refusal survives restarts.
The operator runs `clio stream retire <stream>`: it takes `owner.lock` and
`readers.lock` **exclusively** (readers hold `readers.lock` shared for the
whole read transaction, so retirement waits for them or times out), renames
the directory to `<stream>.retired-<timestamp>`, `fsync`s the parent, and
releases the locks; a new stream may then be created at the old path. Retired
directories are kept for inspection and `clio stream export`. There is no
automatic repair or salvage in v2.0.

## 10. `clio ingest` (pipe owner)

- **Negotiation.** The client runs `clio version --json` (exact release
  version before 1.0, protocol `pipe/1`) and spawns
  `clio ingest --expect-version X.Y.Z --protocol pipe/1 --stream …`; the child
  checks the version and the path before creating or opening anything, then
  prints `{"clio_pipe":1,"version":"x.y.z","persistence":"power"|"process"|"volatile"}`
  (`--require-durable` selects `durability=power` and refuses volatile
  filesystems).
- **Framing.** Header `{"batch":<seq>,"lines":<n>,"bytes":<b>}` (`seq` is
  only a client correlation id), then exactly `n` lines totalling `b` bytes:
  batch-local definitions, then records. A **metric interval** batch's header
  adds `"metric_interval":{"emitter":…,"interval_id":k,"points":p}`; its
  lines are the definitions and the interval's complete point set
  (`p ≤ 9 000`, `p` may be 0), applied as **one** replace transaction (data
  model §6.2). An interval that does not fit one batch is rejected; it is
  never split. Limits are enforced while reading;
  violations are a protocol error and the child exits.
- **Control messages:** `{"meter_start":{"session":…,"meter":…}}` and
  `{"meter_stop":{"session":…}}` are committed like batches and answered with
  `committed`/`failed`; they define an SDK meter session (data model §6.2).
  A session started but never stopped reports intervals after its last
  heartbeat as `unknown`.
- **Replies:** `accepted` → `committed{persistence}` or `failed{reason}`;
  or `rejected{reason}` before admission. Every batch the client has fully
  written to the pipe without receiving a **terminal** reply (whether or not
  `accepted` arrived) has outcome **unknown** if the child or the reply
  channel is lost: the client counts it as `unknown` (not as lost) and never
  resends it.
- Delivery is **best effort**: no retries, no duplicates. The client queue is
  bounded (default 32 MiB, never smaller than the batch limit); when full the
  client drops and counts, or blocks if configured. Respawns are limited (3
  per minute).

## 11. Legacy v1 directories (read-only)

v2 does not migrate v1 stores. Cutover: stop the v1 writer and maintenance
(release doc §2.1), write to a new v2 stream, and configure the old directory
as a `log_fs_legacy` source combined with the new stream in one composite
fan-out source.

**Layout detection** (shared with query doc §6): a directory is **v1** if all
entries match the v1 grammar — `policy.json`, `active.jsonl`,
`seg-<min>-<max>-<seq>.jsonl.zst` and `.meta.json`, `.rotating-*`,
`.seg-*.jsonl.zst.tmp`, and the v1 atomic-write temporaries; **v2** if it
contains `owner.lock` and `stream.db` and only v2 names; anything else
(including any mix) ⇒ `failed` (`ambiguous_layout`), before reading or
creating anything.

The legacy reader uses read-only checked opens with the **v1** policy:
directories owned by the uid and not writable by others (v1 created `0750`),
regular files owned by the uid, not group/world-writable (v1 segments are
commonly `0644`), `st_nlink == 1`, no symlinks. It derives payload names from
validated sidecar file names (never `meta.file`), reads committed v1 segments
and `active.jsonl` up to its last newline, and never reads staging or
temporary files. Their presence, unpaired entries, unreadable files, or a
**non-empty unterminated tail** in `active.jsonl` make coverage `partial`,
and `clio legacy check` reports each of them as unresolved. The old directory may be deleted after its data expired and
`clio legacy check` reports nothing unresolved (or the operator exported or
acknowledged it). Phase 1 also fixes the current v1 code that trusts
`meta.file`.

## 12. Reading

1. Trusted path and file checks; open read-only; begin a read transaction.
2. Hot data: frames of `open`/`sealed` generations. Cold data: segments of
   `committed` generations. Verification per section 7.
3. A segment missing during the scan: re-read the generation's current
   state; if now `pruned`, the result is `partial` (`retention`) when its
   effective range overlaps the window; otherwise it is a loss
   (`missing_segment`) and the owner quarantines it.
4. Coverage: `partial` (`before_stream_start`) for windows starting before
   `data_since` (a new or replacement stream never claims history it does not
   have); `partial` (`retention`) for windows starting at or before
   `pruned_effective_max` or when `pruned_effective_unknown` is set and the
   window could overlap; `partial` (`lost_generation`) for overlapping
   `losses`.

## 13. Model checking and tests

- **Model checking** (`stateright`): compaction, retention, startup cleanup,
  and reads, with SQLite transactions atomic, a volatile/durable split for
  file contents, directory entries, and the WAL, crashes and power losses
  between every step (including during startup cleanup), and concurrent
  readers. Invariants: each committed record has exactly one authoritative
  copy until pruned; no referenced or unexplained file is deleted; readers
  never return unverified bytes.
- **Per-interval oracle** for metric replacement: after any crash, each
  interval holds exactly its old or its new point set (including shrinking to
  fewer or zero points, and failed recomputations that keep the old set).
- **Lifecycle tests:** interrupted creation then power loss; retire with live
  readers; export during load; corruption marker persistence.
- **Power-loss tests** with a fault-injecting filesystem layer that drops
  unsynced writes and directory entries, run against the real
  implementation, with an **independent ledger** of committed batches and
  prune decisions as the oracle.
- **Fault injection:** `SQLITE_FULL` in the middle of a tick, injected
  `SQLITE_IOERR` (test VFS), segment and metadata corruption, failed
  `fsync`, `ENOSPC` during compaction.
- Path safety: symlinks, writable ancestors, hard-linked or special SQLite
  files, wrong owner or mode.
- Ingest: framing, reply sequences, child exit with unknown outcome, volatile
  filesystem, oversized batch.
- Benchmark (query doc §7) also reports write amplification (WAL +
  checkpoint + segment) per input byte against v1.
