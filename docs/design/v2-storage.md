# Clio v2 storage: single-owner streams

Status: **Draft**. Part of the [v2 design](v2-overview.md).

## 1. Invariant

**Exactly one process — the owner — mutates a stream directory.** It
creates, appends, renames, truncates, compresses, and deletes every file in
it. Readers never mutate anything. There is no separate maintainer process,
no cross-process ledger, and no orphan detection of other live writers.

This replaces v1, where `clio maintain` renamed `active.jsonl` while an
in-process `LogFsStore` or Go `AppendWriter` still held a buffered handle, so
later writes landed in a file that was then compressed and deleted.

Who can own a stream:

- a Rust program embedding the `clio-fs` writer;
- `clio ingest` (the pipe owner used by Go, Python, and Node.js SDKs, and by
  any program that writes NDJSON or OTLP/JSON logs to stdin), section 9;
- `clio maintain`, which takes ownership only when no other owner is alive,
  performs recovery and retention, and releases it.

Several programs need several streams; a store is a directory of streams and
readers scan all streams of a signal.

## 2. Layout

```text
<store>/
  <stream>/                       # 0700, owned by the store uid
    owner.lock                    # stable inode; never replaced or deleted
    state.json                    # owner-maintained stream state
    active-<n>.jsonl              # the current generation, appended by the owner
    sealed-<n>.jsonl              # sealed, awaiting compression
    sealed-<n>.limit              # optional: valid byte length of sealed-<n>
    seg-<n>.jsonl.zst             # compressed payload
    seg-<n>.meta.json             # sidecar; its presence commits the generation
    corrupt-<n>.<suffix>          # quarantined, never deleted by recovery
    receipts.json                 # metric emitter streams only (data model §6.2)
    <name>.tmp                    # owner temporaries
```

- `<stream>` matches `^[a-z0-9][a-z0-9._-]{0,63}$`. The signal (`logs`,
  `metrics`, `traces`) is fixed in `state.json` at creation.
- `<n>` is the generation number, a 20-digit zero-padded `u64`. Generation
  numbers are allocated from `state.json.next_generation`, which is made
  durable **before** the generation's first file is created, so a number is
  never reused, even after every file of the stream has been pruned.
- Every name is validated against the patterns above before any operation.
  Unknown names are ignored and never modified or deleted.

### 2.1 Safe file operations

- The stream directory is opened once with `O_DIRECTORY|O_NOFOLLOW`; it must
  be owned by the effective uid and not group- or world-writable, otherwise
  the owner refuses to start (`unsafe_directory`). Streams have no
  subdirectories.
- Every file operation is relative to that descriptor (`openat`, `renameat`,
  `unlinkat`) with `O_NOFOLLOW`/`AT_SYMLINK_NOFOLLOW`, and new files use
  `O_EXCL`.
- Before an in-place destructive operation (`ftruncate`), `fstat` must show a
  regular file, owned by the uid, with `st_nlink == 1`.
- Renames into a final name use no-replace semantics (`renameat2(...,
  RENAME_NOREPLACE)` on Linux, `renamex_np(..., RENAME_EXCL)` on macOS).
  Because generation numbers are unique, `EEXIST` is an invariant violation:
  the owner stops writing and reports `invariant_violation`.

### 2.2 Filesystems

Durability and locking semantics are trusted on an allowlist: ext4, xfs,
btrfs, zfs, f2fs (Linux) and apfs (macOS). `tmpfs` is allowed but marked
**volatile**: nothing on it is ever acknowledged as durable (section 9.3).
Any other filesystem (NFS, SMB/CIFS, FUSE, 9P, CephFS, …) is refused for
ownership with `unsupported_filesystem` unless `allow_unverified_fs: true`.
Reads are always allowed.

## 3. Ownership

- `owner.lock` is created once with `O_CREAT|O_EXCL` when the stream is
  created and is never renamed or unlinked, so its inode is stable.
- A process becomes owner by opening it with `O_RDWR|O_CLOEXEC|O_NOFOLLOW`
  and taking `flock(LOCK_EX|LOCK_NB)`. If the lock is held, the attempt fails
  with `stream_busy`; nothing else is touched.
- The owner runs recovery (section 7) before its first append.
- **Fork.** The owning library records its pid and refuses every operation
  from a different pid. A child created by `fork` without `exec` still holds
  the inherited lock description until it exits; this keeps the stream busy
  but cannot corrupt it, because the child cannot write. `clio doctor`
  reports lock holders (via `/proc/locks` on Linux).

### 3.1 `state.json`

```json
{"version":1,"signal":"logs","next_generation":42,
 "pruned_through_generation":17,"pruned_max_time_unix_nano":1796000000000000000,
 "lost_generations":[],"heartbeat_unix_nano":1796028773002000000,
 "policy_history":[{"from":1795900000000000000,"mode":"off"}],
 "counters":{"records_dropped_budget":0,"records_rejected_too_large":0,"torn_bytes":0}}
```

Updated only by the owner: write `state.json.tmp`, `fdatasync`, `renameat` over
`state.json`, `fsync` the directory. (This is the single deliberate
replace-rename; `state.json` is not a lock and is read only after the rename
completes.) The heartbeat and counters are refreshed every 10 s;
`policy_history` (trace mode intervals, ≤ 256 entries) keeps every entry that
overlaps the retention window and coalesces older ones.

## 4. Writing

### 4.1 Starting generation `n`

1. Persist `next_generation = n + 1` (section 3.1).
2. Create `active-<n>.jsonl` with
   `O_CREAT|O_EXCL|O_WRONLY|O_APPEND|O_CLOEXEC|O_NOFOLLOW`.
3. `fsync` the directory, so the name is durable before any record is
   acknowledged as durable.

### 4.2 Appending

- Records are serialized by the writer, which holds one mutex for append,
  flush, seal, and close. A record larger than `max_record_bytes` (default
  64 KiB) is rejected and counted.
- The writer tracks `valid_len`, the file offset after the last complete
  line it has flushed.
- **Write failure.** If a write or flush fails (including short writes), the
  records of that flush are reported as failed. The writer then
  `ftruncate`s to `valid_len`. If truncation succeeds, it continues. If it
  fails, it writes `sealed-<n>.limit` containing `valid_len` (temp + rename,
  synced), seals the generation (4.3), and starts a new one; nothing is ever
  appended after an unrepaired partial write.
- **Durability policy** `durability`: `seal` (default; `fdatasync` at seal) or
  `every_flush` (`fdatasync` after each flush; flushes happen at least every
  `flush_interval`, default 1 s, or when the buffer is full).

### 4.3 Sealing

Triggers: `segment_bytes` reached, age (`rotate_seconds`) at the next append
or flush tick, a write failure, or close. Steps: flush; `fdatasync`;
no-replace rename `active-<n>.jsonl` → `sealed-<n>.jsonl`; `fsync` the
directory; close the descriptor; start generation `n + 1` (unless closing).

## 5. Compression

Run by the owner (a background thread in the Rust engine), one sealed
generation at a time, oldest first. For `sealed-<n>`, with content limited to
`sealed-<n>.limit` if present and always to the last complete line:

1. If `seg-<n>.meta.json` exists, `fsync` the directory and go to step 4.
2. If `seg-<n>.jsonl.zst` exists (an earlier attempt crashed before the
   commit), unlink it and `fsync` the directory. Write
   `seg-<n>.jsonl.zst.tmp`, `fdatasync`, no-replace rename to
   `seg-<n>.jsonl.zst`, `fsync` the directory.
3. Write `seg-<n>.meta.json.tmp` (section 5.1), `fdatasync`, no-replace
   rename to `seg-<n>.meta.json`, `fsync` the directory. **The meta rename is
   the commit point.**
4. **Release:** read the payload once and verify its length and BLAKE3 hash
   against the meta and that it decodes to `record_count` lines. On success
   unlink `sealed-<n>.jsonl` and `sealed-<n>.limit` and `fsync` the
   directory. On failure, unlink the meta, `fsync`, unlink the payload,
   `fsync`, and retry from step 2 (the sealed file is still the source).

The sealed file is the only copy until step 4 has verified a durable,
committed payload; after that the committed segment is the only copy and no
routine operation deletes it except retention.

### 5.1 Sidecar

`seg-<n>.meta.json`: `version`, `generation`, `signal`, payload `length` and
`blake3`, `record_count`, `raw_bytes`, effective-time `min`/`max`,
`severity_range_counts`, the generation's definitions table, `event_names`
(omitted when > 256 distinct), optional `migrated_from` (section 10). Size is
bounded: at most 256 definitions per generation (a writer seals early when a
257th is needed), each ≤ 4 KiB encoded, so `max_meta_bytes` ≤ 1.1 MiB.

## 6. Retention and disk budget

### 6.1 Retention

Generations are pruned **strictly in generation order**, oldest first, so no
gap is ever created in the middle. The oldest committed generation is pruned
when its sidecar max effective time is older than `retain`, or while the
stream exceeds `max_bytes`. Steps:

1. Update `state.json`: `pruned_through_generation = n`,
   `pruned_max_time_unix_nano = max(previous, sidecar max)`; durable.
2. Unlink the meta, `fsync`; unlink the payload, `fsync`.

A crash between 1 and 2 leaves files of a generation already marked pruned;
recovery deletes them (they are at or below `pruned_through_generation`).
`corrupt-<n>.*` files are pruned by the same rule when their generation
number is reached.

### 6.2 Budget

The owner knows every file it created, so accounting is in-process:

- `used` = sum of sizes of all files in the stream.
- `W` = `zstd_compress_bound(segment_bytes) + max_meta_bytes` is a permanent
  reservation, so one compression can always run.
- A record is admitted only if `used + size + W ≤ max_bytes` and the
  filesystem free space (`statvfs`) is at least `min_free_bytes + W`
  (`min_free_bytes` default 256 MiB, also covering space held by readers of
  unlinked files). If not, the owner first prunes the oldest committed
  generation (6.1) and retries; otherwise the record is dropped and counted
  (`records_dropped_budget` or `records_dropped_free_space`).
- Raw backlog: if sealed-but-uncompressed bytes exceed
  `max_raw_backlog` (default `4 × segment_bytes`), records are dropped and
  counted until compression catches up.
- Application threads never block on logging by default
  (`on_full: drop|block`, default `drop`).

### 6.3 Integrity scanning

Committed segments are not re-verified by routine work. An optional
background scan verifies hashes at a bounded I/O rate (default 8 MiB/s). A
mismatching segment is renamed to `corrupt-<n>.*` (no-replace), recorded in
`state.json.lost_generations`, and kept until retention reaches it.

## 7. Recovery

Run by a new owner before its first append. Because the new owner is the only
mutator, every step is unambiguous:

1. Unlink validated `*.tmp` files (all were created by an owner, and no
   other owner exists).
2. Unlink files of generations `≤ pruned_through_generation`.
3. **Previous active file** `active-<n>.jsonl` (the previous owner died):
   `ftruncate` to the last newline — for metric emitter streams, to the end
   of the last commit line (data model §6.2) — with the safe-operation checks
   of 2.1; removed bytes are counted in `torn_bytes`. Then `fdatasync`, rename
   to `sealed-<n>.jsonl`, `fsync` the directory.
4. For every `sealed-<n>`: run compression (section 5) from the applicable
   step.
5. For every generation without a sealed file:
   - meta and payload present: committed; nothing to do;
   - payload without meta: **keep** it and rebuild the meta by decoding the
     payload (reindex); if decoding fails, rename the payload to
     `corrupt-<n>.jsonl.zst` and add `n` to `lost_generations`;
   - meta without payload: rename it to `corrupt-<n>.meta.json` and add `n`
     to `lost_generations`.
6. Persist `state.json`.

Recovery never deletes a payload that might be the last copy of data.

## 8. Reading

Readers are read-only and take no lock.

1. Read `state.json` (`pruned_through_generation`,
   `pruned_max_time_unix_nano`, `lost_generations`).
2. List the directory. For each generation `n > pruned_through_generation`
   choose one representation: committed segment (meta present) > sealed >
   active. This prevents double counting during compression.
3. Re-read `state.json`. If `pruned_through_generation` advanced, drop those
   generations from the catalogue.
4. Generation numbers between `pruned_through_generation + 1` and the
   largest listed number must be contiguous; a hole not in
   `lost_generations` marks coverage `partial` (`missing_generation`).
   (Holes can only come from loss, because pruning is in order.)
5. **Scan boundary:** the scanned set is the catalogue plus, for the active
   generation, the bytes up to the last newline before its length at open.
   Records written later are outside the boundary; output reports
   `max_generation_scanned` and `scan_started_at`.
6. Files are opened lazily in effective-time order (using sidecar ranges;
   sealed and active files are always scanned), with at most `2 × jobs`
   descriptors open. On `ENOENT`, re-resolve the generation (active → sealed
   → segment). If it is gone, re-read `state.json`: if it was pruned, the
   result is `partial` (`retention`) when the query window starts at or
   before `pruned_max_time_unix_nano`; otherwise `partial`
   (`missing_generation`).
7. A query whose window starts at or before `pruned_max_time_unix_nano` is
   `partial` with reason `retention`, even if nothing vanished during the
   scan. Generations in `lost_generations` that may overlap the window make
   it `partial` (`lost_generation`).
8. Catalogue memory is O(generations) at ≤ 64 bytes per generation;
   sidecars and definition tables are loaded per file while it is scanned
   and released afterwards. The benchmark measures this bound.

## 9. `clio ingest` (pipe owner)

`clio ingest --stream <store>/<stream> --protocol pipe/1` owns the stream and
reads batches from stdin.

### 9.1 Handshake and batches

- **Side-effect-free negotiation first.** The client runs
  `clio version --json` and requires the exact same release version (before
  1.0) and protocol `pipe/1`, then spawns
  `clio ingest --expect-version X.Y.Z --protocol pipe/1 --stream …`. The
  child checks `--expect-version` against itself **before** opening the
  stream directory, so a mismatched binary exits with
  `ingest_version_mismatch` without acquiring ownership, running recovery,
  or touching any file. Only then does it become owner and print
  `{"clio_pipe":1,"version":"x.y.z"}`. A test runs a mismatched child
  against an existing store and asserts it is byte-for-byte unchanged.
- A batch is a header line `{"batch":<seq>,"lines":<n>}` followed by exactly
  `n` lines: the definitions its records reference, then the records. Every
  batch is self-describing, so it can be replayed to any new child.

### 9.2 Acknowledgements

- `{"accepted":<seq>}`: the whole batch was validated and appended to the
  owner's buffer.
- `{"durable":<seq>}`: those records were `fdatasync`ed in a generation whose
  name was already durable (4.1). On a volatile filesystem the child sends
  `{"durable":<seq>,"volatile":true}` instead.
- `{"nack":<seq>,"reason":"…","retryable":<bool>}`: nothing from the batch was
  appended (validation happens before any append; on a write failure the
  writer truncates back to `valid_len` per 4.2, and if that fails the batch is
  nacked only after the generation is sealed with its limit, so no partial
  batch is ever visible).

### 9.3 Client delivery modes

- `best_effort` (default): the client releases a batch when it is
  `accepted`. A child crash can lose accepted-but-unsynced batches; the client
  counts child restarts.
- `at_least_once`: the client retains each batch until `durable` (and treats
  `volatile` as not durable if configured to require durability). On child
  exit it starts a new child and resends retained batches in order; resent
  batches may duplicate records and are counted as `possible_duplicates`.
- A non-retryable `nack` fails only that batch (reported to the error
  callback); other batches continue. A retryable `nack` (budget) is retried
  with backoff until `retry_deadline` (default 30 s), then fails that batch.
- The retained queue is bounded (default 4 MiB); when full the client drops
  and counts new records, or blocks if configured. Respawns are limited
  (default 3 per minute); when exceeded the client fails all retained batches
  explicitly.
- A crash of the client process itself loses its retained batches; this
  boundary is documented.

## 10. Migration from v1

v1 stores (shared `active.jsonl`, `.rotating-*` staging files, `seg-*` with
v1 sidecars) are migrated by **copy**, never in place.

- `clio migrate <legacy-dir> --to <store>/<stream>`:
  1. Refuses unless no process has any file under `<legacy-dir>` open
     (`/proc/*/fd` on Linux, `lsof` on macOS; refuses when the check cannot
     run), then fences by renaming `<legacy-dir>` to `<legacy-dir>.migrating`
     and re-checks open handles into it; if any appeared, renames it back
     and aborts.
  2. Becomes owner of the target stream.
  3. Inventories inputs: committed v1 segments (payload name **derived from
     the validated sidecar filename**, never from `meta.file`),
     `active.jsonl`, and `.rotating-*`. A `.rotating-*` file is skipped as
     already committed **only** if some committed segment's decompressed
     content is byte-identical to the staging file's content up to its last
     newline (compared by BLAKE3); every other `.rotating-*` file is
     converted. Inputs that cannot be read or classified are listed as
     `ambiguous` and not converted.
  4. Converts each input into one v2 generation (sealed, then compressed and
     committed as in section 5) whose meta records `migrated_from` = (relative
     path, size, mtime, BLAKE3). Before converting an input, it checks
     existing metas for the same `migrated_from`, so a restarted migration is
     idempotent.
- Legacy files are never modified or deleted by migration.
  `clio migrate --finalize <legacy-dir>.migrating --to …` deletes the fenced
  directory only when every input is converted (its generation committed and
  its content hash verified against `migrated_from`) or explicitly discarded
  with `--discard <relative-path>`; any remaining `ambiguous` input blocks
  finalization.
- Until migrated, a legacy directory is readable as a read-only legacy
  source: committed v1 segments plus `active.jsonl`. `.rotating-*` files are
  not read; their presence makes coverage `partial`
  (`legacy_staging_present`). After the fence rename the old path no longer
  exists, so legacy and migrated data are never both read.
- Phase 1 also fixes the current v1 code that trusts `meta.file` when
  pruning.

## 11. Tests required before release

- Crash injection (kill at every numbered step of sections 4, 5, 6.1, 7, 10)
  followed by recovery and a full read, asserting no lost, duplicated, or
  partial-line records relative to acknowledged-durable input.
- Fault injection for short writes, `ENOSPC`, and failed `ftruncate`.
- Concurrent readers during sealing, compression, retention, and recovery.
- Symlink, hard-link, wrong-owner, and unsafe-mode directory fixtures.
- Pipe protocol: child crash before/after accepted/durable, nacks,
  respawn limits, replay of self-describing batches.
- Migration: fence races, `.rotating-*` ambiguity, idempotent restart.
