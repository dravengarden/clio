# Clio v2 storage: single-owner streams

Status: **Draft, revision 5** (after storage review rounds 1–2 and release
review cross-findings). Part of the
[v2 design](v2-overview.md).

Revision 2 introduced the CRC manifest and atomic frames. Revision 4 adds the
**durable frontier**: the only boundary at which data becomes visible to
readers, acknowledged as durable, and protected by recovery.

## 1. Invariants

1. **Single owner.** Exactly one process — the owner — mutates a stream
   directory, and inside it exactly one **writer thread** performs all
   active-file I/O. Readers never mutate anything.
2. **Manifest is the truth.** Generations, their states, frontiers, hashes,
   time and receive ranges, producer outcomes, receipts, stream identity, and
   policy history live only in the CRC-protected manifest. Directory listings
   never decide what exists or what may be deleted.
3. **Frames are atomic; the frontier is the visibility boundary.** A record
   is part of a frame that ends in a commit line. Data becomes visible,
   durable-acknowledged, and recovery-protected only when a manifest
   `frontier` edit covering it is durable. Bytes beyond the frontier are never
   shown and never acknowledged as durable.
4. **No unverified deletion.** A byte sequence that may be the last copy of
   committed data is deleted only after the manifest durably records a
   verified replacement or an explicit retention decision.
5. **Failure of durability primitives is fatal.** A failed `fdatasync`,
   `fsync`, or metadata write stops the owner (the PostgreSQL "fsyncgate"
   rule); recovery decides from what is on disk.

Owners: a Rust program embedding the `clio-fs` writer; `clio ingest` (the
pipe owner used by the Go, Python, and Node SDKs and by any program writing
NDJSON or OTLP/JSON); `clio maintain` when no other owner is alive.

## 2. Layout and trusted paths

```text
<root>/                           # trusted parent: not writable by others
  <store>/                        # 0700, owned by the store uid
    <stream>/                     # 0700, owned by the store uid
      owner.lock                  # stable inode; never replaced or deleted
      CURRENT                     # names the live manifest
      MANIFEST-<m>                # CRC-framed snapshot + edit log
      PUBLISHED                   # last durable edit sequence readers may use
      active-<n>.jsonl            # current generation
      sealed-<n>.jsonl            # sealed, awaiting compression
      seg-<n>.jsonl.zst           # compressed payload
      seg-<n>.meta.json           # sidecar index (authenticated by the manifest)
```

- `<stream>` matches `^[a-z0-9][a-z0-9._-]{0,63}$`; `<n>`, `<m>` are 20-digit
  zero-padded `u64`.
- **Owner temporaries** have exactly these names: `seg-<n>.jsonl.zst.tmp`,
  `seg-<n>.meta.json.tmp`, `MANIFEST-<m>.tmp`, `CURRENT.tmp`,
  `PUBLISHED.tmp`. They are only
  ever **created** with `O_CREAT|O_EXCL`; an existing temporary is never
  opened, only removed with `unlinkat` (which cannot modify another file's
  contents). Unknown entries are preserved.
- **Pinned directories.** The store path is resolved by a **component walk**:
  starting from `/`, each component is opened with
  `openat(dirfd, name, O_DIRECTORY|O_NOFOLLOW|O_CLOEXEC)`, so no component can
  be a symlink, on every supported kernel (readers and owners alike). The
  stream directory must be on the same device as the store (`st_dev` equal;
  no mount crossing). The store's parent must be owned by the uid
  or root and not writable by group/others, the store and stream must be
  owned by the uid with mode `0700`. The owner records the store and stream
  `(st_dev, st_ino)` in the manifest at creation and, on every frontier tick,
  re-resolves the configured store path and the stream entry inside it; any
  mismatch stops the owner (`store_replaced`).
- **Checked opens for every existing file**, reads included:
  descriptor-relative `openat` with `O_NOFOLLOW|O_NONBLOCK|O_CLOEXEC` and
  **no** `O_TRUNC`/`O_CREAT`; then `fstat` must show a regular file owned by
  the uid with `st_nlink == 1` before any read or mutation; otherwise the
  entry is skipped and the outcome is `partial` (`unsafe_entry`).
- **Renames** are descriptor-relative on both endpoints: `renameat2(...,
  RENAME_NOREPLACE)` (Linux) or `renameatx_np(..., RENAME_EXCL)` (macOS) for
  final names; the only replacing rename is `CURRENT.tmp` → `CURRENT` via
  `renameat`. `EEXIST` on a no-replace rename is an invariant violation and
  stops the owner.
- Creating a stream `fsync`s the stream directory and then the store
  directory before any acknowledgement.

### 2.1 Platform requirements

Writing requires Linux ≥ 4.19 or macOS ≥ 11 and an allowlisted filesystem:
ext4, xfs, btrfs, zfs, f2fs, apfs; `tmpfs` with **volatile** persistence.
Other filesystems (NFS, SMB/CIFS, FUSE, 9P, CephFS, …) cannot be owned; there
is no override. The owner probes the primitives (no-replace rename, `flock`,
directory `fsync`) and the filesystem type through the pinned **stream**
descriptor (after checking it does not cross a mount) — or the store
descriptor when the stream does not exist yet — before creating, locking, or
recovering it. Reads work on any POSIX kernel (component walk, `openat`).

## 3. Ownership and the manifest

### 3.1 Ownership

- `owner.lock` is created once with `O_CREAT|O_EXCL` and never renamed or
  unlinked; a process becomes owner with `flock(LOCK_EX|LOCK_NB)`, otherwise
  it touches nothing (`stream_busy`).
- The owner runs recovery (section 8) before accepting frames and joins all
  worker threads before releasing the lock.
- **Fork.** The embedded writer and the Python pipe client register
  after-fork child handlers that poison the object and close its descriptors
  with `close(2)` only — no flush, no `LOCK_UN`, no pipe I/O — and leak its
  buffers. A child must create its own writer or client (new producer id) to
  write. Node has no `fork`; Go forks only with `exec`.

### 3.2 Manifest

- **Format** (LevelDB pattern): `MANIFEST-<m>` is a sequence of records
  `length (u32) | crc32c (u32) | JSON edit`, beginning with a **snapshot**
  edit; `CURRENT` names the live manifest.
- **One manifest writer** under the owner's state mutex appends each edit and
  `fdatasync`s it **before** the change is acted on or acknowledged. The
  in-memory state is the only source of new edits.
- **Publication pointer.** After an edit (or batch of edits) is synced, the
  owner writes `PUBLISHED.tmp` (`{"manifest":"MANIFEST-<m>","seq":<k>}`) and
  renames it over `PUBLISHED`. Readers use manifest edits only up to the
  sequence named by `PUBLISHED`, so an edit that is appended but not yet
  synced — or whose sync then fails — is never used by a reader. `PUBLISHED`
  itself need not be durable: it is renamed only after the edits it names
  are synced, so whatever version survives a crash names durable edits.
  Recovery rewrites it as its first action after loading the manifest. If it
  is missing (a stream that never published), readers see an empty stream
  with coverage `unverified`. If the manifest it names was removed by
  compaction, readers re-read `PUBLISHED`.
- **Stream identity** is the first edit of the first manifest and every
  snapshot: `stream{stream_uuid, signal, created_at, store_dev, store_ino,
  stream_dev, stream_ino}` (`stream_uuid` is 128 random bits) and, for metric emitter streams, `emitter{emitter_id,
  job_hash, interval_ns, sources}`. An owner opening the stream with a
  different signal or emitter identity refuses (`stream_identity_mismatch`).
- **Tail rule.** On open, if the file ends inside a record (fewer bytes than
  its length header), that record was never synced; the owner truncates it
  under `flock`, `fdatasync`s, and continues. A complete record with a bad
  CRC, at the tail or anywhere else, is **corruption**: the owner stops
  (`manifest_corrupt`), readers report `failed`, and only an explicit
  operator repair (section 6.2) proceeds.
- **Compaction** when the manifest exceeds 4 MiB: allocate `m'` greater than
  every `MANIFEST-*` present; create `MANIFEST-<m'>.tmp` exclusively, write a
  snapshot, `fdatasync`, no-replace rename to `MANIFEST-<m'>`, `fsync` the
  directory; create `CURRENT.tmp`, `fdatasync`, `renameat` over `CURRENT`,
  `fsync` the directory; update `PUBLISHED` to the new manifest's snapshot
  sequence; unlink the old manifest. On open, the owner first
  unlinks every `MANIFEST-*` and temporary other than the one `CURRENT`
  names, so an interrupted compaction never blocks the next one.
- **Bounded snapshot.** Snapshot content is bounded by construction: at most
  4 096 producers (9.3), receipts for at most `horizon / interval` intervals
  (emitter streams), at most 1 024 retained generations' summaries (older
  generations are force-compacted by sealing larger ones), and loss
  tombstones (6.2). The owner computes the maximal encoded snapshot size
  `S_max` from these limits at open; compaction triggers at `max(4 MiB,
  2·S_max)` and the control space `C = 2 × that threshold + 64 KiB` is
  permanently reserved in the budget (section 7.2). Admission refuses a new
  producer or receipt that would exceed its bound. A failed manifest write
  (including `ENOSPC`) is fatal.

### 3.3 Generation states and edits

```text
allocated ──publish──▶ active ──seal──▶ sealed ──commit──▶ committed ──release──▶ segment
     └──abandon                │            └──quarantine          quarantine ◀──┤
                               └──quarantine                             prune ◀──┘
```

Edits: `alloc{n}`, `publish{n}`, `abandon{n}`,
`frontier{n, end, prefix_blake3, records, tick_time, received_min,
received_max, eff_min, eff_max, producers:{id: seq}, receipts:[{interval_id,
frame, points, inputs}]}`, `heartbeat{tick_time}`,
`seal{n, valid_len, lines, records, blake3, received_min, received_max}`,
`commit{n, payload_len, payload_blake3, meta_blake3, eff_min, eff_max}`,
`release{n}`, `quarantine{n, reason, received_max | unknown, eff_bounds |
unknown}`, `prune{n}`, `interval_failed{k, reason, terminal}`, `policy{…}`,
`ack_loss{n}`, `producer_abandon{id, through}`, `repair{receipts_intact_from}`.
Receipts live inside `frontier` edits and are carried into snapshots as
compact ranges (data model §6.2).

## 4. Frames

A frame is one embedded-writer flush, one pipe batch, or one metric interval:
the definitions it needs that are not yet in the destination generation, its
records, and one commit line:

```json
{"clio_commit":{"frame":17,"lines":42,"records":40,"transport":{"producer":"9f…","seq":118},"interval":{"emitter":"web-errors","interval_id":2994}}}
```

- `transport` is present for pipe batches; `interval` for metric intervals;
  a metric interval sent over the pipe carries both, so recovery can rebuild
  both the transport outcome and the receipt from the same durable line.
- The commit line is valid only as this exact envelope with `lines` equal to
  the number of lines since the previous commit line or the generation start.
- Definition lines use exactly the envelope of data model §5 (keys
  `clio_def`, `id`, and optionally `resource`, `resource_schema_url`,
  `scope`, `scope_schema_url`); writers, recovery, and readers share one
  classifier (data model §10.1).
- **Bounds:** frame ≤ `max_frame_bytes` (16 MiB), ≤ 10 000 lines; line ≤ 1 MiB.
- **Preflight:** the writer thread computes the frame's exact encoded size
  and new definitions; if they do not fit the current generation
  (`segment_bytes`, 256 definitions) it seals first; a frame that cannot fit
  an empty generation is rejected before any byte is written.
- Input definition ids are frame-local; the writer maps them to generation
  ids and writes needed definitions before first use.

## 5. Writing

### 5.1 Writer thread

All preflight, definition assignment, active-file writes, rollback,
frontier ticks, and sealing run on one writer thread; producers (application
threads, the pipe reader) submit frames through a bounded queue, after
admission reserved their bytes (section 7.2). No two frames' bytes can
interleave.

### 5.2 Starting generation `n`

`alloc{n}`; create `active-<n>.jsonl` exclusively; `fsync` the directory;
`publish{n}`. Only published generations hold data; recovery abandons an
`alloc` without `publish`.

### 5.3 Appending a frame

- The writer remembers `pre_len`, the file length before the frame, and
  writes the frame body and commit line with `write(2)` loops.
- If any write fails (error, short write, `ENOSPC`), it `ftruncate`s to
  `pre_len` (the frame was never covered by a frontier, so this removes only
  unacknowledged bytes); the frame is reported `failed`. If the truncation
  fails, the owner stops.
- A successful write makes the frame `accepted`; it is not yet visible.

### 5.4 Frontier ticks

Every `frontier_interval` (default 1 s) when frames were appended, and
immediately for a frame whose client requires durability or that holds a
metric interval:

1. `fdatasync` the active file (failure is fatal);
2. append and `fdatasync` a `frontier` edit with the new end offset, the
   BLAKE3 of the whole prefix `[0, end)` (maintained incrementally), the
   committed record count, receive and effective ranges, the highest
   committed `seq` per producer within the prefix, and the interval ids
   committed within it;
3. only then update `PUBLISHED` (3.2) and send `durable` replies for the
   covered frames. Receipts are part of the frontier edit itself. Frames
   with no rows get the tick time as their receive bounds.

When no frames were appended, the owner writes a `heartbeat{tick_time}` edit
every `heartbeat_interval` (default 60 s) and on clean shutdown, so idle
streams keep advancing their tick time (used by emitter completeness and by
trace policy coverage); recovery closes a policy session at its last
`frontier` or `heartbeat` tick.

Readers therefore see data with at most `frontier_interval` delay, and a
frame that failed is never visible.

### 5.5 Sealing

Triggers: size, age (`rotate_seconds`), preflight overflow, or close. On
the writer thread: run a frontier tick (5.4); no-replace rename
`active-<n>.jsonl` → `sealed-<n>.jsonl`; `fsync` the directory; `seal{n,
valid_len = frontier end, …, blake3 = frontier prefix hash}`; close; start
`n + 1` unless closing.

## 6. Compression, release, quarantine, repair

### 6.1 Compression and release

On the compressor thread, one `sealed` generation at a time:

1. Checked-open `sealed-<n>.jsonl`; verify `[0, valid_len)` against
   `seal.blake3`. Mismatch ⇒ `quarantine{n, "sealed_hash_mismatch"}` with the
   seal's receive range and the last frontier's effective bounds.
2. If final `seg-<n>.*` files exist from an interrupted attempt (no `commit`
   edit), the sealed source was verified in step 1, so they are derived and
   uncommitted: `unlinkat` them and `fsync` the directory. (If step 1 failed,
   the generation is already quarantined and nothing is unlinked.)
   Create `seg-<n>.jsonl.zst.tmp` exclusively, compress, `fdatasync`;
   decompress it and verify its BLAKE3 equals `seal.blake3`; build the sidecar
   from the decoded bytes. Mismatch ⇒ unlink the temporary, retry once, then
   stop compressing this generation (`compression_failed`; the sealed file
   stays).
3. No-replace rename the payload; create, write, sync, and rename the meta the
   same way; `fsync` the directory.
4. `commit{…}` with payload and meta hashes — **the commit point**.
5. Release: re-verify the published payload and meta against the commit
   edit (under the state mutex, so quarantine and release of the same
   generation are serialized); only then unlink the sealed file, `fsync` the
   directory, `release{n}`. On mismatch, keep the sealed file, quarantine the
   payload, and recompress from the sealed source.

Nothing deletes a committed payload except retention.

### 6.2 Quarantine, loss acknowledgement, salvage, repair

- `quarantine{…}` is recorded before anything else happens to the
  generation; files keep their names. Quarantined data is excluded from
  queries and makes every query whose window may overlap its bounds
  `partial` (`lost_generation`); unknown bounds overlap every window.
- `clio loss ack <stream> <n>` records `ack_loss{n}`, which only allows
  retention to remove the files. The **loss tombstone** (generation,
  receive bounds, effective bounds or `unknown`) stays in the manifest and in
  every snapshot until both `retain` and the longest emitter horizon reading
  the stream have passed beyond its receive bound; until then it keeps making
  overlapping queries `partial` and disqualifies overlapping emission scans.
  There is no other expiry.
- `clio salvage <stream> <n> --to <new-stream>` is **read-only** on the
  source: it extracts parseable committed frames into a new stream through the
  ingest path (new producer id, new frames) and never republishes data in the
  quarantined stream.
- `clio repair <stream>` handles manifest corruption: read-only report by
  default; `--rebuild` requires ownership, writes a new manifest from verified
  generations only (everything unverifiable is quarantined), and installs it
  through the compaction procedure.

## 7. Retention and budget

### 7.1 Retention

- Acts on a **contiguous prefix** of generations in number order, each with a
  final disposition (released, quarantined-and-acknowledged, or abandoned);
  `sealed`, `active`, or unacknowledged quarantined generations block it.
- Age uses the manifest receive range (`received_max` from `seal`/`frontier`
  edits). A generation whose receive range is unknown is never age-pruned;
  it can be removed only by byte pressure after `ack_loss`.
- Steps: `prune{n}` (folding `eff_max` into `pruned_effective_max`, or the
  quarantine's effective bounds when known), then `unlinkat` its files with
  directory `fsync`s. Recovery finishes interrupted unlinks.
- Emitter streams never prune a generation holding an interval without a
  `receipt`.

### 7.2 Budget

- In-memory accounting on the state mutex: `used` = all file bytes +
  reserved bytes (queued frames, temporaries in progress).
- Permanent reservations: `W = zstd_compress_bound(segment_bytes +
  max_frame_bytes) + max_meta_bytes` and the control space `C` (3.2).
  `max_meta_bytes` (2 MiB) is enforced while building the sidecar by omitting
  optional indexes.
- A frame is admitted only if `used + frame + W + C ≤ max_bytes` and
  `statvfs` free space ≥ `min_free_bytes + frame + W + C`. If pruning the
  oldest eligible generation could make room under `max_bytes`, the owner
  prunes and re-checks; it never prunes for a frame that could not fit an
  empty stream. Otherwise the frame is rejected (`budget`/`free_space`).
- `ENOSPC` on a frame write follows 5.3; on compression it abandons that
  attempt (temporaries unlinked, sealed file kept); on a metadata write it is
  fatal (3.2).
- Raw backlog cap `max_raw_backlog` (default `4 × segment_bytes`).
- Application threads never block by default (`on_full: drop|block`).

### 7.3 Integrity scanning

Optional, rate-limited (default 8 MiB/s): verifies committed payloads and
sidecars against the manifest; a mismatch records `quarantine`.

## 8. Recovery

Run by a new owner before accepting frames.

1. Remove non-current manifests and owner temporaries (3.2, section 2);
   load the manifest, applying the tail rule.
2. Verify stream identity (3.2) and the pinned directory identities.
3. `alloc` without `publish` ⇒ `abandon`, unlink the empty file if present.
4. **Active generation** (previous owner died): checked-open the file and
   verify `[0, last frontier end)` against the frontier's `prefix_blake3`.
   - Match: scan the suffix after the frontier; keep the longest run of
     complete, valid frames (commit envelope and line counts correct),
     `fdatasync`, record a `frontier` covering them (these frames were
     accepted but never acknowledged durable; their producer seqs are
     recorded so a client replay is recognized), and truncate anything after
     them. Then seal (5.5).
   - Mismatch or file missing: record `quarantine{n,
     "frontier_hash_mismatch"}` with the frontier's ranges; nothing is
     truncated or deleted.
5. **Interrupted seal** (sealed file exists, manifest says `active`): `fsync`
   the directory first, then proceed as in step 4 on the sealed file and
   record `seal`.
6. Resume compression for `sealed` generations; for `committed` generations
   with a sealed file still present, perform the release verification of
   6.1 step 5; for committed generations whose sealed file is gone, record
   `release` after verifying the payload.
7. Finish unlinks of pruned generations.
8. For interval frames recovered past the last frontier (step 4), the new
   frontier edit carries their receipts; rebuild the producer table from
   frontier edits.
9. Close the previous policy session at its last `frontier`/`heartbeat` tick
   and record the downtime as `unknown` (data model §7).

## 9. `clio ingest` (pipe owner)

### 9.1 Negotiation (side-effect free)

The client runs `clio version --json` (exact release version before 1.0,
protocol `pipe/1`), then spawns `clio ingest --expect-version X.Y.Z
--protocol pipe/1 --stream … [--require-durable]`. The child checks the
version, opens the pinned store, probes the platform and persistence, and
rejects `--require-durable` on a volatile filesystem — all **before**
creating, locking, or recovering the stream. Then it becomes owner and prints
`{"clio_pipe":1,"version":"x.y.z","persistence":"durable"|"volatile"}`.

### 9.2 Framing

Header `{"batch":<seq>,"producer":"<id>","lines":<n>,"bytes":<b>[,
"metric_interval":{…}]}` then exactly `n` lines totalling `b` bytes; limits
(`n ≤ 10 000`, line ≤ 1 MiB, `b ≤ max_frame_bytes`) are enforced while
reading; a violation or a truncated frame is a protocol error (`nack`
framing, non-retryable) and the child exits.

### 9.3 Replies and sequencing

**Producer ids are issued by the owner.** A client that wants
`at_least_once` delivery sends `{"hello":{"mode":"at_least_once"}}` and
receives `{"producer":"<id>","epoch":<owner-start counter>}` with a random
128-bit id; `best_effort` clients send batches without a producer and are
never sequenced. A batch naming an id the owner did not issue, or one that
expired from the table, is nacked `unknown_producer` / `replay_expired`
(non-retryable), so a new client can never be confused with an expired one.

Per batch, exactly one of these reply sequences:

| Case | Replies |
|---|---|
| new batch, written | `accepted` → `durable` (or `failed` if the owner stops before the frontier covers it — outcome unknown, resolve by replay) |
| new batch, rejected before writing | `nack{reason, retryable}` |
| replay of a batch covered by a frontier | `duplicate{durable:true}` (terminal) |
| replay of a batch written but not yet covered | `duplicate{durable:false}` → `durable` when the frontier covers it |

- **Gap-free** for sequenced producers: the owner accepts only
  `seq = last + 1`, where `last` is the highest `seq` written or explicitly
  abandoned; a larger `seq` is nacked `sequence_gap` (retryable) and the
  client resends from its oldest unresolved batch; a smaller `seq` is a
  replay.
- **Abandonment.** When a sequenced client gives up on batches (retry
  deadline, non-retryable nack, or a batch it no longer holds after a crash
  of the child), it sends `{"abandon":{"producer":id,"through":k}}`; the
  owner records `producer_abandon{id, through: k}` (only for seqs not
  written) and accepts `k + 1` next. Abandoned seqs are reported as lost by
  the client. Tests cover commits after each failure path.
- The durable producer table is part of each `frontier` edit, so a persisted
  `seq` always refers to data inside a synced prefix. It retains up to 4 096
  producers active within `replay_horizon` (default 24 h); admission of a new
  producer beyond that bound evicts the least recently active one, whose
  later replays are nacked `replay_expired`.

### 9.4 Client delivery modes

- `best_effort` (default): unsequenced; release a batch at `accepted`; a later
  `failed` or a child crash before the frontier loses it (counted). No
  duplicates, and a loss never blocks later batches.
- `at_least_once`: sequenced; retain until `durable` /
  `duplicate{durable:true}`; on child exit or `failed`, start a new child,
  present the same producer id, and resend retained batches in order;
  retryable nacks back off until `retry_deadline` (default 30 s), after
  which the client abandons them (9.3). Within `replay_horizon` this never
  duplicates.
- The retained queue (default 32 MiB) is never smaller than
  `max_frame_bytes`; a batch larger than the queue capacity is rejected
  immediately. When full the client drops and counts, or blocks if
  configured. Respawns are limited (default 3 per minute), after which
  retained batches fail explicitly. A client process crash loses its retained
  batches.

## 10. Reading

1. Read `PUBLISHED`, then the manifest it names, using edits only up to its
   sequence (a bad CRC within that range ⇒ `failed`).
2. Choose per generation: committed segment (after `commit`) > sealed file
   over `[0, valid_len)` > active file over `[0, last frontier end)`.
   Quarantined and pruned generations are not read. Bytes beyond a frontier
   are never read.
3. Checked opens only. On `ENOENT`, reload the manifest and re-resolve the
   generation; one still listed but missing ⇒ `partial`
   (`missing_generation`).
4. **Sidecars are authenticated** against `meta_blake3` before any index is
   used for pruning or early exit; on mismatch the payload is scanned without
   pruning, or `partial` (`corrupt_sidecar`) if it cannot be read. Pruning by
   manifest ranges is always allowed.
5. Scan boundary: the manifest as loaded in step 1 (reported as
   `manifest_seq`) and `scan_started_at`.
6. Coverage: `partial` (`retention`) for windows starting at or before
   `pruned_effective_max`; `partial` (`lost_generation`) for quarantined
   generations without `ack_loss` whose bounds may overlap.
7. Lazy opening in effective-time order, ≤ `2 × jobs` descriptors; catalogue
   ≤ 64 bytes per generation.

## 11. Legacy v1 directories (read-only)

v2 does not migrate v1 stores. Cutover: stop the v1 writer and maintenance
(release doc §2.1), write to a new v2 stream, and configure the old directory
as a `log_fs_legacy` source combined with the new stream in one composite
fan-out source, so windows spanning the cutover return both sides. The old
directory may be deleted only after its data has expired **and**
`clio legacy check <dir>` reports no unresolved `.rotating-*`, unpaired, or
unreadable entries; such entries must first be extracted
(`clio legacy export`), archived, or explicitly acknowledged as lost
(`clio legacy ack-loss`). A test covers a window with one record
on each side.

The legacy reader uses checked opens, derives payload names from validated
sidecar file names (never `meta.file`), reads committed v1 segments and
`active.jsonl` up to its last newline, and never reads `.rotating-*` files.
Coverage is `partial` when any recognized entry cannot be accounted for:
`.rotating-*` present (`legacy_staging_present`), a payload without a
readable sidecar or a sidecar without a payload (`legacy_unpaired_entry`), or
an unreadable recognized file. Phase 1 also fixes the current v1 code that
trusts `meta.file`.

## 12. Tests required before release

- **Crash injection** at every numbered step and manifest edit of sections
  3.2, 5, 6, 7.1, 8, and 9, then recovery and a full read. Oracle: every
  record covered by a durable frontier, in a generation not pruned by
  retention, is present exactly once; no record outside a frontier is ever
  visible; no committed payload is deleted except by `prune`; replays within
  `replay_horizon` never duplicate; quarantine is reported, never silent.
- **Fault injection:** short writes, `ENOSPC` (frame, compression, manifest),
  failed `ftruncate`, failed `fdatasync`, manifest CRC corruption (tail and
  interior), sidecar corruption, payload corruption after commit.
- Concurrent readers during frontier ticks, sealing, compression, release,
  retention, compaction, and recovery.
- Path safety: symlinked ancestors, replaced store or stream, hard links
  (including hard-linked temporaries), FIFOs, wrong owner, unsafe modes,
  writable store parent.
- Pipe: framing limits, every reply sequence in 9.3, sequence gaps, child
  crash at each point, replay within and beyond the horizon, volatile
  filesystem with `--require-durable` (stream must not be created), oversized
  batch vs. queue.
- Fork with an open writer (Rust) and pipe client (Python).
