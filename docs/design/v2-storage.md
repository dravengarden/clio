# Clio v2 storage: SQLite metadata and hot frames, zstd cold segments

Status: **Draft, revision 6** (SQLite redesign). Part of the
[v2 design](v2-overview.md).

Revisions 2–5 used a hand-written CRC manifest, an append-only active file,
and a "durable frontier". Three review rounds kept finding crash-ordering
defects in exactly those mechanisms (manifest tail handling, compaction,
publication pointers, active-file rollback and suffix recovery). Revision 6
delegates all of them to SQLite, a storage engine with decades of
crash-recovery validation, and keeps only one small file protocol of our own:
writing immutable compressed segments.

## 1. Invariants

1. **The database is the truth.** Each stream has one SQLite database. Every
   piece of state — stream identity, generations, hot frames, segment
   references and hashes, producers, receipts, losses, retention watermarks,
   policy history — lives in it. A file on disk that the database does not
   reference is never read and may be deleted.
2. **Commit = SQLite transaction.** A frame becomes visible, durable, and
   acknowledged exactly when the transaction that inserts it commits. Readers
   use read transactions, so they see a consistent snapshot of committed
   state and never anything else.
3. **One authoritative copy.** Hot data lives in frame rows; cold data lives
   in a segment file referenced by its generation row. Compaction switches
   from rows to file in **one** transaction that both references the verified
   file and deletes the rows.
4. **Single owner.** One process — the owner, holding `flock` on
   `owner.lock` — writes a stream. Readers are any number of processes.
5. **Fatal I/O.** An I/O error reported by SQLite during commit or
   checkpoint (`SQLITE_IOERR*`), or a failed `fsync` of a segment or
   directory, stops the owner; SQLite's own recovery decides on restart.
   `SQLITE_FULL` is not fatal (section 5.3).

Owners: a Rust program embedding `clio-fs`; `clio ingest` (the pipe owner for
Go, Python, and Node SDKs and any NDJSON/OTLP producer); `clio maintain` when
no other owner is alive.

## 2. Layout and trusted paths

```text
<root>/                        # trusted parent: not writable by others
  <store>/                     # 0700, owned by the store uid
    <stream>/                  # 0700, owned by the store uid, same device as <store>
      owner.lock               # stable inode; never replaced or deleted
      stream.db                # SQLite database (WAL mode)
      stream.db-wal, stream.db-shm
      seg-<n>-<token>.jsonl.zst            # immutable cold segment
      seg-<n>-<token>.jsonl.zst.tmp        # segment being written
```

- `<stream>` matches `^[a-z0-9][a-z0-9._-]{0,63}$`; `<n>` is a 20-digit
  generation number; `<token>` is 16 random hex characters chosen per
  compaction attempt, so a retry never collides with a leftover file.
- **Component walk.** The store path is resolved from `/` one component at a
  time with `openat(…, O_DIRECTORY|O_NOFOLLOW|O_CLOEXEC)`; the store's parent
  must be owned by the uid or root and not writable by group/others; store and
  stream must be owned by the uid with mode `0700`; the stream must be on the
  store's device (no mount crossing). The owner records the store and stream
  `(st_dev, st_ino)` in the database at creation and re-checks them on every
  heartbeat (section 5.4); a mismatch stops it (`store_replaced`).
- SQLite opens `stream.db` by its canonical absolute path (just verified by
  the component walk, whose directories nobody else can modify) with
  `SQLITE_OPEN_NOFOLLOW`; after open the owner verifies that the database
  file's `(st_dev, st_ino)` equals `fstatat(dirfd, "stream.db",
  AT_SYMLINK_NOFOLLOW)` and that the stream path still resolves to the pinned
  directory inode, and refuses otherwise.
- Segment files are opened only by name relative to the stream descriptor,
  with `O_NOFOLLOW|O_NONBLOCK|O_CLOEXEC`; `fstat` must show a regular file
  owned by the uid with `st_nlink == 1`. Temporaries are only ever created
  with `O_EXCL` and removed with `unlinkat`. Final names are installed with
  no-replace renames relative to the stream descriptor (`renameat2(…,
  RENAME_NOREPLACE)` / `renameatx_np(…, RENAME_EXCL)`).

### 2.1 Platform requirements

Writing requires Linux ≥ 4.19 or macOS ≥ 11 on an allowlisted filesystem
(ext4, xfs, btrfs, zfs, f2fs, apfs); `tmpfs` is allowed as **volatile**.
Other filesystems (NFS, SMB/CIFS, FUSE, 9P, CephFS, …) cannot be owned: SQLite
WAL mode requires shared memory and correct locking. The owner probes the
filesystem type and primitives on the **stream** descriptor (or the store
descriptor before the stream exists) before creating, locking, or opening the
database. Reads work on any POSIX kernel, as the store uid (WAL readers need
write access to `stream.db-shm`).

## 3. Database

### 3.1 Settings

`journal_mode=WAL`, `synchronous=FULL` (every commit `fsync`s the WAL),
`foreign_keys=ON`, `wal_autocheckpoint` default, `busy_timeout` 5 s for
readers. SQLite is linked statically (`rusqlite` with the bundled amalgamation,
pinned version). On open the owner runs `PRAGMA quick_check`; a failure stops
it (`database_corrupt`) and readers report `failed`.

### 3.2 Schema (essentials)

```sql
stream(singleton, stream_uuid, signal, created_at, store_dev, store_ino,
       stream_dev, stream_ino, emitter_json NULL, incomplete INTEGER,
       receipts_intact_from INTEGER, schema_version)
generations(n PRIMARY KEY, state CHECK(state IN ('open','sealed','committed',
       'quarantined','pruned')), opened_at, sealed_at,
       records, received_min, received_max, eff_min, eff_max,
       segment_name NULL, segment_len NULL, segment_blake3 NULL,
       raw_blake3 NULL, index_json NULL)
definitions(n, id, def_json, PRIMARY KEY(n, id))
frames(n, frame_no, kind, producer NULL, seq NULL, interval_id NULL,
       records, lines, received_min, received_max, eff_min, eff_max,
       body BLOB,              -- zstd level-1 compressed NDJSON
       body_blake3, PRIMARY KEY(n, frame_no))
producers(id PRIMARY KEY, epoch, mode, last_seq, last_active, expires_at,
          state CHECK(state IN ('active','expired')))
seq_outcomes(producer, seq, outcome CHECK(outcome IN ('rejected','abandoned')),
             reason, PRIMARY KEY(producer, seq))
receipts(interval_id PRIMARY KEY, n, frame_no, points, inputs_json,
         status CHECK(status IN ('committed','lost','expired')))
interval_failures(interval_id PRIMARY KEY, reason, terminal)
losses(n PRIMARY KEY, reason, received_min, received_max,
       eff_min NULL, eff_max NULL, acked INTEGER, keep_until)
watermarks(singleton, pruned_effective_max, pruned_effective_unknown)
policy(from_ns, to_ns, mode)      heartbeat(singleton, tick_ns)
```

Schema migrations are versioned and run by the owner in one transaction.

## 4. Frames

A frame is one embedded-writer flush, one pipe batch, or one metric interval.
Its records reference definitions by generation-local id; new definitions are
inserted into `definitions` in the same transaction.

- Bounds: a frame ≤ 16 MiB uncompressed, ≤ 10 000 records; a record ≤ 1 MiB;
  ≤ 256 definitions per generation (the owner seals early when more are
  needed), each ≤ 16 KiB.
- `body` is the frame's records as NDJSON compressed with zstd level 1;
  `body_blake3` covers the uncompressed bytes.
- `kind` is `flush`, `batch` (with `producer`/`seq`), or `interval` (with
  `interval_id`; a metric interval sent through the pipe also has
  `producer`/`seq`).

## 5. Writing

### 5.1 Writer thread and transactions

One writer thread performs all writes. Frames submitted by application
threads or the pipe reader are queued (after admission, 5.3) and written in a
transaction per **commit tick**: every `commit_interval` (default 1 s), or
immediately for frames whose client requires durability and for metric
intervals. Each transaction inserts the frames (and definitions, producer
updates, receipts) of that tick. When it commits, the frames are durable and
visible; durable replies are sent only after commit.

### 5.2 Generations

A generation is the unit of compaction. The owner keeps one `open`
generation; it seals it (`state='sealed'`, `sealed_at`) in a transaction when
its uncompressed size reaches `segment_bytes`, its age reaches
`rotate_seconds`, its definitions cap is reached, or on close. A generation
with no frames is deleted instead of sealed.

### 5.3 Failure handling

- `SQLITE_FULL` (disk full) during a commit: SQLite rolls the transaction
  back; the frames of that tick are reported `nack{write_failed,
  retryable:true}` (pipe) or failed (embedded); the owner continues.
- `SQLITE_IOERR*` or any other unexpected error: the owner stops; frames not
  yet committed have outcome **unknown** (pipe replies `failed`), resolved by
  replay against the producer table after restart.
- A failed commit never leaves partial state visible: that is SQLite's
  atomicity guarantee.

### 5.4 Heartbeat

When nothing was committed for `heartbeat_interval` (default 60 s), and on
clean shutdown, the owner commits `heartbeat.tick_ns = now`. Emitter
completeness (data model §6.2) and trace policy coverage use it.

## 6. Compaction, verification, quarantine

### 6.1 Compaction of a sealed generation

1. In a read transaction, stream the generation's frames in order,
   decompressing each and checking its `body_blake3`; any mismatch ⇒
   quarantine (6.3). The concatenation's BLAKE3 is `raw_blake3`.
2. Create `seg-<n>-<token>.jsonl.zst.tmp` with `O_EXCL`, write the zstd
   stream (level per policy), `fsync`; decompress it back and require the
   same `raw_blake3`; build the sidecar index from the decoded bytes.
3. No-replace rename to `seg-<n>-<token>.jsonl.zst`; `fsync` the directory.
4. **One transaction:** check the generation is still `sealed`; set
   `state='committed'`, `segment_name`, `segment_len`, `segment_blake3` (of
   the compressed file), `raw_blake3`, `index_json`, ranges; delete its
   `frames` rows. This is the switch from rows to file.

If the owner dies anywhere before step 4 commits, the frames are still the
authoritative copy and the file is unreferenced; startup removes it. There is
no state in which both or neither copy is authoritative.

### 6.2 Startup cleanup

After `quick_check`, the owner lists the stream directory once and removes,
with `unlinkat`, every entry matching the segment patterns that is **not**
the `segment_name` of a `committed` or `quarantined` generation. This is safe
because a referenced file is never removed, and an unreferenced one is either
an interrupted compaction (rows still authoritative) or a pruned generation
(already decided by a committed transaction). Unknown names are preserved.

### 6.3 Verification and quarantine

- **Every read of a cold segment verifies `segment_blake3` while streaming.**
  Rows from a segment are released to the caller only after its hash
  verified; aggregations discard the segment's contribution on mismatch. A
  mismatch makes the scan `partial` (`corrupt_segment`) and the owner
  records quarantine on its next pass.
- Hot frames are verified by `body_blake3` on every read.
- Quarantine is a transaction: `state='quarantined'` and a `losses` row with
  the generation's receive and effective bounds (known from the generation
  row). Quarantined data is never read; queries whose windows overlap its
  bounds are `partial` (`lost_generation`).
- The index (`index_json`) is in the database, protected by SQLite, so a
  damaged index cannot hide records; an index never decides deletion.
- `clio loss ack <stream> <n>` requires ownership (`stream_busy` otherwise),
  verifies the stream identity and that `n` is quarantined, and sets
  `acked`. Acknowledgement only lets retention delete the file; the `losses`
  row stays until `keep_until` = receive bound + max(retain, longest emitter
  horizon), continuing to make overlapping queries `partial` and disqualify
  overlapping emission scans.
- `clio salvage <stream> <n> --to <new-stream>` reads the quarantined
  segment read-only and writes parseable records into a **new** stream whose
  `stream.incomplete = 1` and whose frames carry provenance
  (`salvaged_from`); queries and emission treat an incomplete stream as
  `partial` until salvage finishes and clears the flag.
- `clio repair <stream>` handles a database that fails `quick_check`: it
  uses SQLite's recovery API into a new database, quarantines every
  generation whose frames or segment cannot be verified, raises
  `receipts_intact_from` past every interval whose receipt cannot be proven,
  and installs the new database only while holding ownership.

## 7. Retention and budget

### 7.1 Retention

Generations are pruned oldest first, in number order, skipping none: an
`open` or `sealed` generation blocks the prefix; a `quarantined` one blocks it
until acknowledged. A generation is pruned when its `received_max` is older
than `retain`, or while the stream exceeds `max_bytes`. Pruning is one
transaction (`state='pruned'`, fold `eff_max` into `pruned_effective_max`,
mark the segment unreferenced), followed by `unlinkat` of the file and a
directory `fsync`; a crash in between leaves an unreferenced file that
startup removes. Emitter streams never prune generations holding intervals
without a receipt (receipts are written in the same transaction as the
interval, so this is always satisfied).

### 7.2 Budget

- `used` = database + WAL + segment files + reserved bytes of queued frames.
- Permanent reservations: compaction workspace `W` =
  `zstd_compress_bound(segment_bytes) + max_index_bytes`, and WAL headroom
  equal to the checkpoint threshold.
- A frame is admitted only if `used + frame + W + WAL headroom ≤ max_bytes`
  and filesystem free space ≥ `min_free_bytes + frame + W`; otherwise the
  owner prunes the oldest eligible generation if that can make room, or
  rejects (`budget`/`free_space`). Application threads never block by
  default (`on_full: drop|block`).
- Bounded tables: `producers` (≤ 4 096 active; expired rows kept for
  2 × `replay_horizon`), `receipts` (≤ `horizon / I` per emitter stream),
  `policy` (merged per 10 minutes when older than the retention window).

## 8. Reading

1. Open the database read-only through the pinned path; begin a read
   transaction (snapshot). Every query result is computed from that snapshot,
   which also defines its scan boundary (reported as the WAL frame count /
   `data_version` and `scan_started_at`).
2. Hot data: frames of `open` and `sealed` generations, verified by
   `body_blake3`. Cold data: segments of `committed` generations, verified by
   `segment_blake3` (6.3). Quarantined and pruned generations are never read.
3. A segment whose file disappears during the scan was pruned after the
   snapshot: the result is `partial` (`retention`) if the generation's
   effective range overlaps the window, otherwise unaffected.
4. Coverage: `partial` (`retention`) when the window starts at or before
   `pruned_effective_max` (or `pruned_effective_unknown`); `partial`
   (`lost_generation`) for overlapping `losses` rows; `partial`
   (`incomplete_stream`) for an incomplete salvage destination.
5. Readers bound their read transaction by the query timeout (default 60 s)
   so the WAL can be checkpointed.
6. Pruning by `index_json` is allowed (it is inside the database).

## 9. `clio ingest` (pipe owner)

### 9.1 Negotiation

The client runs `clio version --json` (exact release version before 1.0,
protocol `pipe/1`) and spawns `clio ingest --expect-version X.Y.Z --protocol
pipe/1 --stream … [--require-durable]`. The child checks the version, walks
and probes the stream directory (or store), and rejects `--require-durable`
on a volatile filesystem before creating, locking, or opening anything. It
then becomes owner and prints
`{"clio_pipe":1,"version":"x.y.z","persistence":"durable"|"volatile"}`.

### 9.2 Producers

- `best_effort` clients send batches without a producer; they are never
  sequenced.
- `at_least_once` clients send `{"hello":{"resume":<id>|null}}`. With `null`
  the owner registers a **new** random 128-bit id with an epoch and expiry
  (`replay_horizon`, default 24 h) **in a committed transaction** and returns
  it; with an id it resumes that producer if it is `active`, or replies
  `replay_expired` if it is `expired` (expired rows are kept for
  2 × horizon) or `unknown_producer` otherwise. A new client always gets a
  fresh id, so an expired producer's replay can never be mistaken for a new
  one.

### 9.3 Framing and replies

Header `{"batch":<seq>,"producer":"<id>"?,"lines":<n>,"bytes":<b>[,
"metric_interval":{…}]}` then exactly `n` lines totalling `b` bytes; limits
enforced while reading; violations are a protocol error (`nack framing`,
non-retryable) and the child exits.

| Case | Replies (terminal reply in bold) |
|---|---|
| batch admitted and committed | `accepted` → **`durable`** (on tmpfs: **`durable{volatile:true}`**) |
| batch rejected before admission (validation, budget) | **`nack{reason, retryable}`** |
| batch admitted, commit failed with `SQLITE_FULL` | `accepted` → **`nack{write_failed, retryable:true}`** |
| owner stopping with the batch uncommitted | `accepted` → **`failed`** (outcome unknown) |
| replay of a committed batch | **`duplicate`** (terminal; same guarantee as `durable`) |
| replay of a rejected or abandoned seq | the recorded terminal outcome again |

- **Sequencing** (sequenced producers only): the owner accepts
  `seq = last + 1`, where `last` advances past every seq that is committed,
  rejected, or abandoned. A non-retryable rejection of `k` is recorded in
  `seq_outcomes` in the same transaction that would have committed it, so it
  never blocks `k + 1`. A client that gives up on retryable batches sends
  `{"abandon":{"through":k}}`; the owner records `abandoned` for every
  uncommitted seq ≤ `k`. A larger `seq` than `last + 1` is nacked
  `sequence_gap` (retryable).
- Producer `last_seq` and outcomes are updated in the **same transaction** as
  the frames, so they can never disagree with stored data.

### 9.4 Delivery modes

- `best_effort` (default): release at `accepted`; losses (commit failure,
  child crash) are counted; never duplicates; a loss never blocks later
  batches.
- `at_least_once`: retain until `durable`/`duplicate`; on `failed` or child
  exit, start a new child with `hello{resume:id}` and resend in order;
  retryable nacks back off until `retry_deadline` (30 s) and are then
  abandoned. Never duplicates within `replay_horizon`. On a volatile
  filesystem this mode requires the client option `accept_volatile`, and its
  guarantee covers process restarts only.
- The retained queue (default 32 MiB) is never smaller than the frame limit;
  a batch larger than the queue is rejected immediately. Respawns are
  limited (3 per minute), then retained batches fail explicitly. A client
  process crash loses its retained batches.

## 10. Fork

The embedded writer and the Python pipe client register after-fork child
handlers that poison the object and close its descriptors without flushing,
unlocking, or touching the database (SQLite connections are never used
across `fork`). A child must open its own writer or client.

## 11. Legacy v1 directories (read-only)

v2 does not migrate v1 stores. Cutover: stop the v1 writer and maintenance
(release doc §2.1), write to a new v2 stream, and configure the old directory
as a `log_fs_legacy` source combined with the new stream in one composite
fan-out source. Layout detection is exact: a directory containing
`stream.db` is a v2 stream; a directory containing only v1 names
(`active.jsonl`, `.rotating-*`, `seg-<min>-<max>-<seq>.jsonl.zst` and their
sidecars) is legacy; anything else is `failed` (`ambiguous_layout`).

The legacy reader uses checked opens, derives payload names from validated
sidecar file names (never `meta.file`), reads committed v1 segments and
`active.jsonl` up to its last newline, and never reads `.rotating-*` files.
Coverage is `partial` when any recognized entry cannot be accounted for
(`legacy_staging_present`, `legacy_unpaired_entry`, unreadable file). The old
directory may be deleted only after its data expired and `clio legacy check`
reports nothing unresolved (or the operator exported, archived, or
acknowledged it). Phase 1 also fixes the current v1 code that trusts
`meta.file`.

## 12. Model checking and tests

- **Model checking.** The compaction/retention/startup-cleanup protocol (the
  only file protocol of our own) is modeled with `stateright` (Rust), with
  crashes allowed between every step, a reader running concurrently, and
  SQLite transactions modeled as atomic. Invariants: every committed record
  is readable exactly once from exactly one authoritative copy until pruned;
  no referenced file is deleted; no unreferenced file is ever read.
- **Crash injection** on the real implementation (kill at every step of
  sections 5, 6, 7, 9), then restart and full read. Oracle: every record
  whose transaction committed and whose generation was not pruned is
  returned exactly once; nothing uncommitted is visible; sequenced replays
  within the horizon never duplicate.
- **Fault injection:** `SQLITE_FULL`, injected `SQLITE_IOERR` (via a test
  VFS), segment corruption after commit, short writes and `ENOSPC` during
  compaction, failed `fsync`.
- Concurrent readers during commits, compaction, retention, checkpointing.
- Path safety: symlinked ancestors, replaced store/stream, mount crossing,
  hard links, FIFOs, wrong owner, unsafe modes.
- Pipe: every reply in 9.3, gaps, rejections, abandonment, resume, expiry,
  volatile filesystem, oversized batch.
- **Benchmark** (query doc §7) additionally reports write amplification: hot
  frames are written to the WAL and checkpointed into the database (≈ 2× of
  the zstd-1 frame size) and then once more into the cold segment; the gate
  compares total bytes written per input byte against v1.
