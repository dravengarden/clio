# Clio v2 storage: single-owner streams

Status: **Draft, revision 3** (after storage review round 1 and release
review cross-findings). Part of the
[v2 design](v2-overview.md).

Revision 2 replaces directory-inferred state with a LevelDB-style
**manifest**, makes every write unit an atomic **frame**, pins directories
by descriptor, and drops in-place v1 migration (legacy directories are read
only until they expire, section 11).

## 1. Invariants

1. **Single owner.** Exactly one process — the owner — mutates a stream
   directory. Readers never mutate anything.
2. **Manifest is the truth.** Which generations exist, their state, valid
   byte lengths, hashes, time ranges, and retention watermarks are recorded
   only in the CRC-protected manifest. Directory listings are never used to
   decide what exists or what may be deleted.
3. **Frames are atomic.** A record is visible only if a commit line covering
   it follows in the same generation within the generation's valid length.
   Generations rotate only between frames.
4. **No unverified deletion.** A byte sequence that may be the last copy of
   committed data is deleted only after the manifest durably records a
   verified replacement or an explicit retention decision.

Who can own a stream: a Rust program embedding the `clio-fs` writer;
`clio ingest` (the pipe owner used by the Go, Python, and Node SDKs and any
program writing NDJSON or OTLP/JSON); `clio maintain` when no other owner is
alive. Several programs need several streams; a store is a directory of
streams.

## 2. Layout and trusted paths

```text
<store>/                          # 0700, owned by the store uid
  <stream>/                       # 0700, owned by the store uid
    owner.lock                    # stable inode; never replaced or deleted
    CURRENT                       # names the live manifest file
    MANIFEST-<m>                  # CRC-framed snapshot + edit log
    active-<n>.jsonl              # current generation
    sealed-<n>.jsonl              # sealed, awaiting compression
    seg-<n>.jsonl.zst             # compressed payload
    seg-<n>.meta.json             # sidecar (query index only; never authorizes deletion)
```

- `<stream>` matches `^[a-z0-9][a-z0-9._-]{0,63}$`; `<n>` and `<m>` are
  20-digit zero-padded `u64`.
- **Owner temporaries** have exactly these names: `seg-<n>.jsonl.zst.tmp`,
  `seg-<n>.meta.json.tmp`, `MANIFEST-<m>.tmp`, `CURRENT.tmp`. No other name
  is ever created, deleted, or trusted; unknown entries are preserved.
- **Pinned directories.** The store directory is opened with
  `openat2(RESOLVE_NO_SYMLINKS|RESOLVE_NO_MAGICLINKS)` on Linux (≥ 5.6) or
  with `O_NOFOLLOW_ANY` on macOS (≥ 11), so no path component is a symlink.
  It must be owned by the effective uid and not group/world-writable; the
  stream directory is opened relative to it with the same checks. After
  taking the lock, and again before every seal, the owner verifies that the
  stream path still resolves (descriptor-relative) to the inode it holds;
  on mismatch it stops writing (`stream_replaced`).
- **Checked opens for every file**, reads included: descriptor-relative,
  `O_NOFOLLOW|O_NONBLOCK|O_CLOEXEC`, then `fstat` must show a regular file
  owned by the uid with `st_nlink == 1`; otherwise the file is skipped and
  the outcome is `partial` (`unsafe_entry`).
- Renames into final names use no-replace semantics (`renameat2(...,
  RENAME_NOREPLACE)` on Linux, `renamex_np(..., RENAME_EXCL)` on macOS); the
  only replacing rename is `CURRENT.tmp` → `CURRENT`. `EEXIST` is an
  invariant violation: the owner stops and reports it.
- **Directory durability.** Creating a stream `fsync`s the stream directory
  and then the store directory before any acknowledgement.

### 2.1 Platform requirements

Ownership (writing) requires Linux ≥ 5.6 or macOS ≥ 11, and the owner probes
on open: `openat2` (Linux) or `O_NOFOLLOW_ANY` (macOS), no-replace rename (`renameat2` / `renamex_np`),
`flock`, and directory `fsync`, on an allowlisted filesystem: ext4, xfs,
btrfs, zfs, f2fs (Linux), apfs (macOS). `tmpfs` is allowed with **volatile**
persistence (section 9.1). Any other filesystem (NFS, SMB/CIFS, FUSE, 9P,
CephFS, …) cannot be owned at all; there is no override. Reads are allowed
everywhere.

## 3. Ownership and the manifest

### 3.1 Ownership

- `owner.lock` is created once with `O_CREAT|O_EXCL` at stream creation and
  never renamed or unlinked. A process becomes owner by taking
  `flock(LOCK_EX|LOCK_NB)` on it; on failure it touches nothing
  (`stream_busy`).
- The owner runs recovery (section 8) before its first append, and joins all
  of its worker threads (compressor, retention, integrity scan) before
  releasing the lock.
- **Fork.** The embedded writer registers an after-fork child handler that
  poisons the writer and disposes of it without flushing buffers and without
  `LOCK_UN`: descriptors are closed with `close(2)` only, buffers are leaked.
  A child that keeps running still holds the inherited lock description, so
  the stream stays busy until it exits, but it cannot write. `clio doctor`
  reports lock holders.

### 3.2 Manifest

- Format: the LevelDB pattern. `MANIFEST-<m>` is a sequence of records, each
  `length (u32) | crc32c (u32) | JSON edit`. It starts with a **snapshot**
  edit (the full state) followed by incremental edits. `CURRENT` contains the
  name of the live manifest.
- Every state change is one edit, appended and `fdatasync`ed **before** the
  change is acted upon or acknowledged, by a single manifest writer under the
  owner's state mutex. All worker threads submit edits through it; the
  in-memory state is the only source for new edits, so no thread can publish
  a stale snapshot.
- **Compaction:** choose `m'` greater than every `MANIFEST-*` number present;
  write `MANIFEST-<m'>.tmp` with a snapshot, `fdatasync`, no-replace rename
  to `MANIFEST-<m'>`, `fsync` the directory; write `CURRENT.tmp`,
  `fdatasync`, rename over `CURRENT`, `fsync` the directory; then unlink the
  old manifest. Recovery deletes every `MANIFEST-*` other than the one
  `CURRENT` names (an interrupted compaction's output is never
  authoritative).
- Readers read `CURRENT`, then the named manifest up to the last record with
  a valid CRC. A torn tail is ignored (the owner never acted on it). If the
  named manifest was just unlinked by compaction, the reader re-reads
  `CURRENT`.
- **Integrity:** a CRC failure before the tail, or a snapshot that
  contradicts itself, stops the owner (`manifest_corrupt`) and makes readers
  report `failed`; no destructive work proceeds without a valid manifest.

### 3.3 Generation states

```text
allocated ──publish──▶ active ──seal──▶ sealed ──commit──▶ committed ──release──▶ segment
     │                                     │                                      │
     └──abandon                            └──quarantine        quarantine ◀──────┤
                                                                         prune ◀──┘
```

Edit kinds: `alloc{n, at}`, `publish{n}`, `abandon{n}`,
`seal{n, valid_len, lines, records, blake3}`,
`commit{n, payload_len, payload_blake3, meta_blake3, eff_min, eff_max,
received_min, received_max, records}`, `release{n}`,
`quarantine{n, reason, received_max}`, `prune{n}`, `policy{…}`,
`producer{id, last_seq}`, `receipt{emitter, interval_id}`, `counters{…}`.

Generation numbers are allocated from the manifest and never reused.

## 4. Frames

A **frame** is the atomic write unit: one embedded-writer flush, one pipe
batch, or one metric interval block. Its lines are the definitions it needs
that are not yet in the destination generation, then its records, then one
commit line:

```json
{"clio_commit":{"frame":17,"lines":42,"records":40,"kind":"batch","producer":"9f…","seq":118}}
```

`kind` is `flush` (embedded writer), `batch` (pipe, with `producer`/`seq`),
or `interval` (metric emitter, with `emitter`/`interval_id`); batch and
interval keys never share a namespace.

- The commit line is valid only if it is the exact envelope above and its
  `lines` equals the number of lines since the previous commit line (or the
  generation start). Readers count records only inside committed frames.
- **Bounds:** a frame is ≤ `max_frame_bytes` (default 16 MiB) and ≤ 10 000
  lines; a record line ≤ 1 MiB.
- **Preflight:** before writing a frame the writer computes its exact encoded
  size and definition count; if it does not fit the current generation
  (`segment_bytes`, 256 definitions), the writer seals first; a frame that
  cannot fit an empty generation is rejected before any byte is written.
- Definition ids in a frame's input are **frame-local**; the owner maps them
  to generation-local ids and writes each needed definition into the
  destination generation before its first use.
- Overhead: one commit line per flush (≈ 60 bytes per flush interval, default
  1 s) — measured by the benchmark gate.

## 5. Writing

### 5.1 Starting generation `n`

1. Manifest edit `alloc{n}`.
2. Create `active-<n>.jsonl` (`O_CREAT|O_EXCL|O_WRONLY|O_APPEND|O_CLOEXEC`),
   `fsync` the directory.
3. Manifest edit `publish{n}`. Only published generations can hold
   acknowledged data. An `alloc` without `publish` is resolved by recovery as
   `abandon` (deleting the empty file if present).

### 5.2 Appending a frame

- **Admission reserves the whole frame** against the in-memory budget
  (section 7.2) before any write; the reservation is released at the next
  commit or rollback.
- The writer keeps `committed_len` (the offset after the last written commit
  line) and a running BLAKE3 over `[0, committed_len)`.
- It writes the frame body, then the commit line, with `write(2)` loops (no
  library buffering beyond the frame), then optionally `fdatasync` (policy
  `durability`: `frame` = every frame, `seal` = at seal only; default
  `seal`; pipe clients that require durability force `frame`).
- **Write failure before the commit line is fully written** (error, short
  write, `ENOSPC`): the commit line is not complete, so the frame is
  invisible to readers and to recovery. The writer discards the frame from
  memory, `ftruncate`s to `committed_len`, and `fdatasync`s; if that
  succeeds, writing continues and the frame is reported `failed`. If the
  truncation or its sync fails, the owner **stops** (below).
- **`fdatasync` failure is fatal** (the PostgreSQL "fsyncgate" rule: after a
  failed sync the kernel may have dropped dirty pages and a retry can report
  false success). The owner stops accepting frames, reports `failed` for
  every unacknowledged frame — meaning *outcome unknown* — and exits.
  Recovery then decides from the bytes on disk: a frame whose commit line is
  intact is committed. Pipe clients resolve the unknown outcome by replay;
  because the commit line carries `producer`/`seq`, a replay of a frame that
  did commit is acknowledged without rewriting (section 9.3).

### 5.3 Sealing

Triggers: size, age (`rotate_seconds`) at the next frame or flush tick, a
write failure, a definition-cap or preflight overflow, or close. Steps:
`fdatasync` the active file; no-replace rename to `sealed-<n>.jsonl`;
`fsync` the directory; manifest edit `seal{n, valid_len = committed_len,
lines, records, blake3}`; close the descriptor; start `n + 1` unless
closing.

## 6. Compression and release

Run by the owner's compressor thread, one generation at a time, oldest first.
For a `sealed` generation `n`:

1. Read `sealed-<n>.jsonl` over `[0, valid_len)` with a checked open and
   verify its BLAKE3 equals the manifest's `seal.blake3`. On mismatch, record
   `quarantine{n, reason: "sealed_hash_mismatch"}` (section 6.1) and stop.
2. Write `seg-<n>.jsonl.zst.tmp`; `fdatasync`. **Verify the candidate before
   publishing anything:** decompress it and compare its BLAKE3 with the
   sealed hash; compute the sidecar (time ranges, counts, definitions,
   indexes) from the decoded content. On mismatch, unlink the temporary and
   retry once; a second mismatch stops compression for this generation and
   reports `compression_failed` (the sealed file stays).
3. No-replace rename the payload to `seg-<n>.jsonl.zst`; write and rename
   `seg-<n>.meta.json` the same way; `fsync` the directory.
4. Manifest edit `commit{…}` with the payload and meta hashes and the ranges
   computed in step 2. **This edit is the commit point.** Readers use the
   segment only after it.
5. Re-read the published payload and meta and verify them against the
   hashes in the `commit` edit; only then unlink `sealed-<n>.jsonl`, `fsync`
   the directory, and record `release{n}`.

No step deletes a file that the manifest records as committed, and no
committed payload is ever deleted except by retention. A leftover payload or
meta for a generation that is not committed (crash between 3 and 4) is
deleted only while the sealed file still verifies against `seal.blake3`;
otherwise both are kept and the generation is quarantined.

### 6.1 Quarantine

`quarantine{n, reason, received_max}` is recorded **before** anything else
happens to the generation; files keep their names, so there are no renames to
reconcile. Quarantined data is excluded from queries, makes every query whose
window could overlap it `partial` (`lost_generation`; an unknown time range
counts as overlapping every window), and is removed only by retention (7.1).
Salvage is a separate explicit command (`clio salvage`), never automatic.

## 7. Retention and budget

### 7.1 Retention

- Retention acts only on a **contiguous prefix** of generations in number
  order, each with a final disposition (`committed`/released, `quarantined`,
  or `abandoned`). A generation still `sealed` or `active` blocks the prefix.
- Age is judged by the manifest's `received_max` (every record has a receive
  time; it is CRC-protected and independent of sidecars). A generation is
  pruned when `received_max < now − retain`, or while the stream exceeds
  `max_bytes`.
- Steps: manifest edit `prune{n}`, which also folds the generation's
  `eff_max` into the stream's `pruned_effective_max` (or sets
  `pruned_effective_unknown` for quarantined generations); then unlink its
  files, each followed by a directory `fsync`. Recovery finishes interrupted
  unlinks of generations the manifest marks pruned.
- Emitter streams never prune a generation containing an interval commit not
  yet recorded as a `receipt` edit (data model §6.2).

### 7.2 Budget

- **In-memory accounting** under the state mutex: `used` = bytes of all
  files plus **reserved** bytes (pending frames, temporaries in progress).
- `W` = `zstd_compress_bound(segment_bytes + max_frame_bytes) +
  max_meta_bytes` is permanently reserved. `max_meta_bytes` is a hard
  encoded limit (default 2 MiB) enforced while building the sidecar: optional
  indexes (event names, definitions copy) are omitted when they would exceed
  it, and the reader then cannot prune by them.
- A frame is admitted only if `used + frame + W ≤ max_bytes` **and** the
  filesystem free space (`statvfs`) is at least `min_free_bytes + frame + W`.
  If not, and pruning the oldest eligible generation could make room under
  `max_bytes`, it prunes and re-checks; it never prunes to make room for a
  frame that could not fit even in an empty stream. Otherwise the frame is
  rejected (`budget`/`free_space`).
- `ENOSPC` during any write follows 5.2.
- Raw backlog cap: if sealed-but-uncompressed bytes exceed
  `max_raw_backlog` (default `4 × segment_bytes`), frames are rejected until
  compression catches up.
- Application threads never block on logging by default
  (`on_full: drop|block`).

### 7.3 Integrity scanning

Optional, bounded by an I/O rate (default 8 MiB/s): verifies committed
payload hashes against the manifest. A mismatch records
`quarantine{n, "payload_hash_mismatch"}`.

## 8. Recovery

Run by a new owner before its first append; it is the only mutator.

1. Load the manifest (3.2); stop on corruption.
2. For generations that are not committed, delete owner temporaries and
   uncommitted payload/meta files (exact names, section 2) **only after**
   confirming the sealed file verifies against `seal.blake3`, or that the
   generation is `abandoned` or pruned; otherwise keep them and record
   `quarantine`.
3. `alloc` without `publish`: record `abandon`, delete the empty active file
   if present.
4. `active` generation (previous owner died): find the last valid commit line
   by scanning from the start (lines and counts must match); `ftruncate` to
   its end (checked open), `fdatasync`, then seal as in 5.3 with that
   `valid_len`. Records after the last commit were never acknowledged.
5. Sealed file present but manifest still says `active` (crash between rename
   and `seal` edit): compute `valid_len` the same way and record `seal`.
6. Resume compression (section 6) for `sealed` generations. For a
   `committed` generation whose sealed file still exists, re-verify the
   payload and meta against the manifest hashes before unlinking the sealed
   file; on mismatch keep the sealed file, record `quarantine` for the
   payload, and recompress from the sealed source. For a `committed`
   generation whose sealed file is gone, record the missing `release`.
7. Finish unlinks for pruned generations.
8. Rebuild the producer table (9.3) and emitter receipts (data model §6.2)
   from committed frames not yet reflected in the manifest, and record them.
9. Close the previous **policy session** at its last durable heartbeat and
   record the downtime as `unknown` (data model §7).

## 9. `clio ingest` (pipe owner)

### 9.1 Negotiation (side-effect free)

The client runs `clio version --json` and requires its own exact release
version (before 1.0) and protocol `pipe/1`. It then spawns
`clio ingest --expect-version X.Y.Z --protocol pipe/1 --stream …
[--require-durable]`. The child validates `--expect-version` before opening
anything. Then it becomes owner and prints
`{"clio_pipe":1,"version":"x.y.z","persistence":"durable"|"volatile"}`.
With `--require-durable` on a volatile filesystem, the child exits
`volatile_not_allowed` before accepting any batch.

### 9.2 Framing

- Header: `{"batch":<seq>,"producer":"<id>","lines":<n>,"bytes":<b>}`, then
  exactly `n` lines totalling `b` bytes. Limits (`n ≤ 10 000`, line ≤ 1 MiB,
  `b ≤ max_frame_bytes`) are enforced **while reading**; a violation or an
  incomplete frame at EOF is a protocol error: the child replies
  `{"nack":seq,"reason":"framing","retryable":false}`, discards the frame,
  and exits (the client restarts it).
- `producer` is a random 128-bit id chosen once per client process; `seq`
  increases by one per batch.
- A batch marked `metric_interval` is written as an interval frame (data
  model §6.2).

### 9.3 Replies and idempotent replay

Legal transitions per batch: `accepted` → (`durable` | `failed`), or
`nack`. `accepted` means validated and admitted; `durable` means its commit
line is `fdatasync`ed in a published generation whose directory entries are
durable; `failed` reports a post-accept write failure (5.2). On a volatile
filesystem `durable` carries `"volatile":true`.

**Gap-free sequencing.** Per producer the owner accepts only
`seq = last_committed + 1`; a batch with `seq ≤ last_committed` is a replay
and is **not rewritten** (the owner replies `durable`, or `accepted` if the
original is not yet synced); a batch with a larger `seq` is a gap and is
nacked (`sequence_gap`, retryable) — the client then resends from its oldest
unconfirmed batch. Since a frame is either committed or invisible,
`last_committed` always equals the highest `seq` whose commit line is on
disk. The manifest `producer{id, last_seq}` cache (4 096 most recently active
producers) is advanced only after the corresponding frame is durable, and
recovery rebuilds it from committed frames. Replay after a lost reply or an
unknown outcome is therefore idempotent and never acknowledges a batch that
was not written.

### 9.4 Client delivery modes

- `best_effort` (default): the batch is released at `accepted`. A later
  `failed`, or a child crash before the commit is synced, loses it; such
  losses are counted. No duplicates.
- `at_least_once`: the batch is retained until `durable`; on child exit the
  client starts a new child and resends retained batches in order with the
  same `producer`/`seq`. Because of 9.3 replay does not duplicate while the
  producer is in the owner's table; a producer evicted from the table can
  duplicate, which is counted (`possible_duplicates`). A `failed` or
  retryable `nack` is retried with backoff until `retry_deadline` (default
  30 s); a non-retryable `nack` fails only that batch.
- The retained queue is bounded (default 4 MiB); when full the client drops
  and counts, or blocks if configured. Respawns are limited (default 3 per
  minute); beyond that, retained batches fail explicitly. A crash of the
  client process loses its retained batches.

## 10. Reading

Readers are read-only and take no lock.

1. Load the manifest from `CURRENT` (3.2). It lists every published
   generation, its state, `valid_len`, and hashes; nothing is inferred from
   the directory. An allocated but unpublished generation holds no data.
2. Choose per generation: committed segment (after `commit`) > sealed file
   (bounded by the manifest `valid_len`) > active file (bounded by the last
   valid commit line within the length observed at open). Quarantined and
   pruned generations are not read.
3. Every open is a checked open (section 2). On `ENOENT`, re-load the
   manifest and re-resolve that generation (it may have advanced or been
   pruned). A generation that is missing while the manifest still lists it
   makes the outcome `partial` (`missing_generation`).
4. **Scan boundary:** the generations listed by the manifest read in step 1,
   plus the active file up to its last commit line at open time. Output
   reports `manifest_seq` and `scan_started_at`.
5. Coverage: `partial` (`retention`) when the window starts at or before
   `pruned_effective_max`, or whenever `pruned_effective_unknown` is set and
   still within `lost_generation_report_ttl` (default = `retain`);
   `partial` (`lost_generation`) for quarantined generations (6.1).
6. Files are opened lazily in effective-time order, at most `2 × jobs`
   descriptors; the catalogue costs ≤ 64 bytes per generation; sidecars and
   definitions are loaded per file and released.
   **Sidecars are authenticated** against the manifest `meta_blake3` before
   any index field is used for pruning or early exit; on mismatch the reader
   scans the payload without pruning and, if the payload cannot be read,
   reports `partial` (`corrupt_sidecar`). Pruning by manifest time ranges
   (CRC-protected) is always allowed.
7. Records are counted by commit lines and the manifest `records`; physical
   line counts are verified against `lines`.

## 11. Legacy v1 directories (read-only)

v2 does not migrate v1 stores. v1 retention is short (default 72 h), so the
supported upgrade is a cutover:

1. Stop the v1 writer (its `Close` flushes the buffer) and any v1
   `clio maintain` timer.
2. Start writing to a **new** v2 stream directory (embedded Rust writer or
   the ingest client).
3. Configure the old directory as a `log_fs_legacy` source **combined with
   the new stream in one composite source** (fan-out of exactly those two,
   placed where the old source was in the fallback order), so a window
   spanning the cutover returns records from both sides; it is queried
   read-only until its data expires, then the operator deletes it. A test
   covers a window with one record on each side.

The legacy reader uses checked opens for every file, derives payload names
from validated sidecar file names (never `meta.file`), reads committed v1
segments and `active.jsonl` up to its last newline, and never reads
`.rotating-*` staging files; their presence makes the legacy source's
coverage `partial` (`legacy_staging_present`). Legacy and v2 data live in
different directories written at different times, so nothing is read twice.
Phase 1 also fixes the current v1 code that trusts `meta.file`.

## 12. Tests required before release

- Crash injection at every numbered step and manifest edit of sections 3.2,
  5, 6, 7.1, 8, and 9, followed by recovery and a full read, asserting:
  every acknowledged-durable record is present exactly once; no record from
  an uncommitted or failed frame is visible; no committed payload was
  deleted.
- Fault injection: short writes, `ENOSPC`, failed `ftruncate`, failed
  `fdatasync`, manifest CRC corruption, sidecar corruption (must not affect
  retention decisions).
- Concurrent readers during sealing, compression, retention, compaction, and
  recovery.
- Path safety: symlinked ancestors, replaced stream directory, hard links,
  FIFOs, wrong owner, unsafe modes.
- Pipe: framing limits, every reply transition, child crash at each point,
  replay idempotence, producer table eviction, volatile filesystem with
  `--require-durable`.
- Fork with an open writer in Rust, Python, and Node children.
