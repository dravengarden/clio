---
description: Target v0.4+ architecture for SOTA columnar storage, vectorized query execution, per-stream config inheritance, and minimal OTLP-native agent/eval rebuilds.
---

# SOTA Columnar Storage, Query Execution, and Minimal Agent/Eval Rebuilds

Status: **Draft design** (incorporating Opus High + Astra High R1/R2 design reviews; informs Phases D, E, F, and post-Phase E rebuilds; zero legacy on-disk compatibility required).

## 1. Performance Bar and Workload Scope

Vela targets three domain-neutral workloads from one single-owner Rust binary:
1. **Infrastructure observability** (`infra-ops`: logs, metrics, `errors_slow` traces + pre-drop RED, rules, zero-SPOF offline triage).
2. **Full-sequence AI agent execution tracing** (`traces.mode = "full"`, canonical `records`, running-span lifecycles, exact `i128` token/cost sums, $O(N)$ multi-turn payload deduplication).
3. **Evaluation analytics** (fast cohort filtering/group-by over immutable traces, late grader/human annotations, long-horizon per-stream retention and export).

On `just bench-sota` (4 cores, 8 GiB memory cap, identical OTLP datasets, tested on the **shipped static musl binary** as well as glibc), the target is **parity with or faster/smaller than the best production baseline**:
- **Structured logs** (5,000 logical streams, ~930 B raw JSON): `<= 57 B/line` (VictoriaLogs bar), ingest `>= 25k lines/s/core`.
- **Unstructured / semi-structured logs** (Loghub-2.0): beat VictoriaLogs (`13.3 B/line`) and ClickHouse via Phase E2 deterministic CLP template splitting (`<= 8–10 B/line`).
- **Traces** (Jaeger/OTel spans): `<= 76 B/span`, trace-by-ID lookup `<= 1 ms` via resident Unix socket.
- **Metrics** (node_exporter-like): `<= 0.6 B/sample`, ingest CPU `<= 0.57 s / 1M samples` (VictoriaMetrics bar).
- **Attribute filter & group-by**: `2–20 ms` (100–290× speedup over current row-JSON scanning).

---

## 2. Flexible Configuration: Global Defaults × Per-Stream Overrides

Different streams have fundamentally different retention, durability, and fidelity needs (e.g. noisy `infra` logs kept 72h with `errors_slow` traces and `1s` grouped fsync, versus `agent-*` or `eval-*` streams kept 365d or indefinitely with `full` traces and tighter `sync_interval`).

Configuration uses **global defaults with deterministic per-stream overrides**:
- Global defaults live in `[storage]` and `[signals.{logs,traces,metrics}]`.
- Per-stream overrides live in `[[streams]]` with canonical selectors:
  - Optional `signal` (`"logs" | "traces" | "metrics"`; omitted matches all signals), so one service can keep logs 30d and traces 365d.
  - `service` matched against the canonical unsanitized `service.name` (exact name or single trailing prefix glob such as `"eval-*"` or `"agent-*"`).
  - **Deterministic precedence & preflight**: exact match strictly beats prefix glob; among globs, longest literal prefix wins; duplicate selectors or equal-length ties are rejected at `vela config check`. Every selector compiles into a fully validated effective policy at preflight (validating `red_metrics` interactions, trace modes, and budgets). Shortening `max_age` emits a preflight warning estimating bytes eligible for immediate reclamation.
  - Overridable fields (omitted fields inherit global defaults): `retention.class` / `retention.max_age` (including `"0"` = age-unlimited up to byte cap), `retention.max_bytes` (class budget + global store hard cap), `durability.sync_interval` (default `"1s"`, configurable down to `"250ms"` or `"0s"` for `per_batch` fsync), `traces.mode` (`off | errors_slow | summary | full`), `traces.slow_threshold_ms`, and `compression.level`.
  - Policy resolution runs **before** trace selection and RED processing; cross-service traces traversing mixed `traces.mode` streams reflect partial retention honestly in `trace_completeness`.

---

## 3. Storage Engine Architecture (Phase E)

### 3.1 Physical Partition Key: `(signal, retention_class, received_day)`

To enforce independent age/byte retention without short-lived streams being held hostage by 365d streams — and to prevent clock-skewed producers (year 1970 or 2100) from exploding partitions or breaking retention:
- **Partition & retention clock**: partition by owner **`received_unix_nano` day** (never untrusted producer event time); producer `time_unix_nano` is stored as a zone-map column with a configurable past/future acceptance window (rejecting and counting out-of-window events like VictoriaLogs).
- **Retention-class isolation**: physical parts are partitioned by `(signal, retention_class, received_day)`. Incompatible retention classes **never** share a part and **never** merge together. Class byte caps and a store-wide hard disk cap enforce bounded space; per-stream/class loss watermarks live in root metadata outside removable day directories.

### 3.2 Logical Streams vs. Bounded Staging Buffers & Decoupled Seal Cadence

A naive per-`(service, resource)` builder explodes to 5–10 GiB × cores on 5,000-stream workloads, while sealing every 1–5s creates tiny ~23 KiB blocks that wreck zstd compression.

Therefore:
- **Canonical vs. physical stream identity**: `OriginId.stream_id` uses the **stable canonical hash** of `(signal, service.name, canonical resource)` (immutable across days, merges, and restarts); compact integer stream IDs are strictly part-internal dictionary codes.
- **Bounded per-core staging buffer**: each ingest worker holds one shared columnar staging buffer bounded by global `storage.ingest_buffer_bytes` (e.g. 64–128 MiB across all cores), tagged with `(retention_class, stream_id, lsn)`.
- **Seal cadence decoupled from journal durability**: because the post-scrub journal already provides crash and power-loss durability, columnar parts seal only at **`>= 8–64 MiB` or `30–60 s`** (configurable), sorting by `(retention_class, stream_id, received_ts, lsn)`. Streams below a per-block row threshold pack into shared mixed blocks with a dict-coded `stream_id` column and are re-grouped into pure per-stream blocks during background merge.

### 3.3 Post-Scrub Active Journal, Per-Durability-Class Group Commit, and Exact Journal-to-Part Handoff

1. **Pre-persistence scrubbing invariant**: journal frames store **post-scrub, post-exception-normalization** canonical records (never raw pre-scrub OTLP wire bytes), compressed with `zstd -1` or `lz4` and CRC32C-checksummed (`crc32c` hardware acceleration), with monotonic `(journal_id, epoch, lsn)` assigned before acknowledgment.
2. **Per-durability-class journals & `fallocate` WAL**:
   - Maintain separate `fallocate`-preallocated journal segments per active durability class (`0s` strict, `250ms`, `1s` grouped) so `fdatasync` skips file-size metadata updates (PostgreSQL WAL technique).
   - Maintain separate **visible** (`write()` complete) and **durable** (`fdatasync` complete) LSN watermarks. Schedule group commit by the **earliest outstanding deadline**; a mixed-stream OTLP request awaits its strictest required durability class before ack.
   - `Vela-Log-Position` / `synced_through` receipts migrate to `(journal_id, epoch, lsn)` across `otlp.md`, `metrics.md`, `spec/openapi.yaml`, and ADR-0003.
   - On unclean restart, detect CRC torn tails and emit a durable `power_loss_gap` covering `(synced_through, last_acked]` so overlapping queries report `coverage: "partial"`.
3. **Metrics WAL v2**: binary append-only WAL persisting series-ID dictionary entries strictly **before** dependent sample frames; default ack after committed-prefix `write()` (preserving non-retryable `500` after uncertain post-visibility delta failures) with configurable `sync_interval` (default `1s`, `"0s"` for strict per-batch); manifest updates occur only on block/part seal.
4. **Atomic `CURRENT` Generation Manifest & Zero-Gap/Zero-Duplicate Handoff**:
   - Every `CURRENT` manifest atomically publishes `(active_parts[], journal_incorporated_lsn_through, pruned_through_watermarks)` after fsyncing all new part files AND the part directory, then fsyncing the manifest, atomically renaming `CURRENT`, and fsyncing the store directory.
   - Lock-free readers read `CURRENT`, pin the active journal tail (`> journal_incorporated_lsn_through`) plus active parts, deduplicate any boundary overlap strictly by monotonic `lsn`, and report any missing sequence range as `partial`.
   - Superseded parts use **delayed unlink** (grace `>= 2 × max_wall_ms`); readers open part files on demand and retry `CURRENT` up to 3 times on `ENOENT` (returning `partial` + `concurrent_compaction` if exhausted). Journal segments truncate **strictly after** `CURRENT` fsync confirms all contained records are covered by published parts.
   - Records preserve immutable `OriginId` `(node_id, canonical_stream_id, epoch, generation, ordinal)` across merges.

### 3.4 SOTA-Beating Columnar Encodings & Rust/Linux Systems Optimizations

| Layer / Column | Production-Proven + Cutting-Edge Choice | Correctness & SOTA Rationale |
|---|---|---|
| **Allocator & Hashing** | `mimalloc` global allocator on static musl; `hashbrown` + seeded `foldhash` on hot-path dicts/maps; worker-level attribute key interning | Eliminates musl multi-thread malloc bottleneck (huge ingest CPU gain) without proc-macro bloat; seeded hash preserves HashDoS safety. |
| **3-Timestamp Packing** | Primary `effective_ts` (`u64`, checked wider delta/DoD + **FastLanes 1024-lane transposed SIMD bitpacking** + zstd); `(time - received)` & `(observed - received)` as signed deltas (typically const `0`) + presence bitmap for absent (`0` never pollutes deltas). Metrics share one timestamp vector across series in the same scrape batch. | Preserves full `u64` domain; amortizes node_exporter timestamps to ~0 B/sample. |
| **Trace & Span IDs** | Raw `16 B` / `8 B` binary; **per-block `trace_id` dict encoding** (5–50 spans/trace shrinks 16 B → 1–2 B) + `parent_span_id` encoded as **in-block row index** (with raw 8 B fallback); global `trace_id -> [first_ts, last_ts]` side index + per-part `BinaryFuse8` + merged sorted `trace_id -> block` map. | Saves ~20 B/span inside the 76 B/span budget and keeps 365d multi-day Agent trace lookups $O(1)$ without probing every part. |
| **Dynamic OTLP Attributes** | Per-block column cap (top-K keys get dedicated typed columns with adaptive per-page codec: `const` / RLE / dict / FSST / delta-bitpack / raw + zstd); long-tail keys spill into one **overflow column** (key-dict + typed value array). Block header carries `overflow_keys` presence filter so missing dedicated columns never false-negative prune. | Handles arbitrary OTel schemas with zero schema rigidity and zero false negatives. |
| **Floats & Metrics** | Exact lossless 64-bit decimal mantissa/exponent + delta/DoD + zstd, or **DuckDB ALP / `pco`** with per-value round-trip check and raw IEEE-754 fallback (preserving `-0.0` and NaN/stale payloads). | Hits `<= 0.5–0.6 B/sample` with GB/s SIMD decode. |
| **Log & Structured Bodies** | Explicit typed OTLP body column (handling arrays, kvlists, bytes, non-finite floats, reserved-key objects losslessly). **Phase E2 Uber CLP** deterministic lossless template splitting applies **strictly to UTF-8 string bodies** with per-row byte-exact round-trip fallback; substring/infix queries bypass template pruning when unsafe. | Beats VictoriaLogs/ClickHouse by 1.5–2.5× on free-text logs while remaining 100% OTLP-lossless. |
| **Linux I/O & Compaction** | `fallocate` journals; `sync_file_range` progressive writeback on big part writes (RocksDB `bytes_per_sync`); `posix_fadvise(DONTNEED)` post-merge to protect hot query page cache; ClickHouse-style **vertical merge** for wide schemas to cap compaction RAM. | Prevents fsync latency spikes, page-cache eviction, and wide-schema merge OOMs. |

---

## 4. Vectorized Query Execution, Pruning, and Pre-Aggregates (Phase E/F)

1. **5-Layer No-False-Negative Pruning Cascade**: retention/day partition → part metadata (`min_ts`, `max_ts`, stream set, `trace_id` Binary Fuse) → block header (severity bitset, numeric min/max, `const` shortcuts, `overflow_keys` check) → per-`(block, col)` **3-wise Binary Fuse Filter (`xorf`)** (~9 bits/key, ~3.5 ns/probe) → selective column decode.
2. **Vectorized Execution & Dictionary-Code Pushdown**:
   - 1,024–2,048-row selection vectors; evaluate predicates **once per unique dictionary entry** to produce a code bitmap, then intersect bitmasks across filter columns before decoding projected columns (late materialization); low-cardinality `GROUP BY` indexes directly by dictionary code array.
   - `memchr::memmem` for substring search, `simdutf8` for UTF-8 validation, runtime-dispatched AVX2/NEON kernels with scalar differential parity tests.
3. **Safe Global Newest-First Top-N Early Exit**:
   - Maintain a bounded candidate heap ordered by complete ordering tuples `(ts, tie_key)`, treating unsealed active journal frames as `+∞`.
   - Finalize the newest contiguous suffix (respecting both `max_rows` and `max_bytes` caps) **only** once every unvisited block/part has proven strict `max_ts < N-th accepted row's ts` (preserving ADR-0004 `discard_max_ts` for federation).
4. **Pre-Drop RED & Eligible Pre-Aggregates (Materialized Views)**:
   - Under `errors_slow`, RED remains a **pre-drop streaming accumulator** (never reconstructed from post-drop trace parts), flushing into the same mergeable aggregate format (`u64` counts, `i128` sums, OTel base-2 exponential histograms).
   - Per-part pre-aggregates are built only for **declared rule/dashboard MVs and fixed RED** with explicit eligibility metadata (supported dimensions, time buckets, predicates, state versions, completeness); partial buckets or arbitrary filters decode raw rows, verified against forced raw scans.
5. **Zero-Copy OTLP Decode & Resident Unix Socket (Phase D)**:
   - Borrowed view OTLP decoding writes directly into per-core staging buffers.
   - `vela serve` exposes one `SO_PEERCRED` (`getpeereid` on macOS) Unix query socket enforcing `ExecPolicy`, eliminating 2–20 ms CLI startup overhead while preserving lock-free offline CLI diagnostics.

---

## 5. Honest `bench/sota` Harness Improvements

1. **Validate every timed query answer** outside the timed window against ground truth, requiring `coverage == complete` and failing on exit 3, silent truncation, or ingest/seal errors.
2. **Measure the real shipped static musl binary** (with `mimalloc`), not only glibc debug/release builds.
3. **Report both steady-state (including uncompacted journal, no forced `maintain`) and post-merge footprints**, plus **both offline CLI and resident Unix socket** query latencies, resident peak RSS, compaction write amplification, and forced-scan differential / crash-recovery gates.

---

## 6. Post-Phase E Minimal OTLP-Native Rebuilds (Agent Full-Sequence Tracing & Evals)

Built cleanly on top of Phase D/E with **zero proprietary client SDKs** and **zero extra HTTP ports** (~300–500 LOC each, single-owner):

1. **Transparent OTLP-Native Local Blob Store (`<data_dir>/blobs/`)**:
   - Clients continue emitting standard OTel GenAI attributes (e.g. `gen_ai.input.messages`, large tool outputs) over standard OTLP/HTTP.
   - At ingest, Vela chunks per message, **scrubs first** (preserving `req-a0f001`), hashes the post-scrub chunk (`sha256`), writes immutable zstd-packed blobs under a bounded pending-upload lease, and stores a compact append-only prefix reference list (`base_ref` + `[new_chunk_sha256, ...]`, bounded chain depth with periodic checkpoints) on the span/event — achieving genuine $O(N)$ storage with zero client SDK changes and zero hash-vs-scrub mismatch.
   - **Zero-row-scan Blob GC**: every columnar Part's metadata carries a sorted, compressed `blob_ref_set`; GC marks strictly by unioning live Part metadata sets + active journals + annotations + exported bundles (with transitive marking across prefix chains and crash-safe pack compaction).
2. **OTLP-Native Append-Only Annotations (`<data_dir>/annotations/`)**:
   - Ingested via standard OTLP log events (`event_name = "vela.annotation.*"`) into an independent long-retention stream `(target_id, key, source, value, recorded_ns, note?, blob_refs?)` (default `max_age = "365d"` or `"0"`), latest-write-wins per `(target_id, key, source)` with full history preserved, queryable through `vela query` / `vela exec` / stdio MCP.
   - Combined with `[[streams]]` long retention and `vela export --run-id / --session-id`, this delivers complete agent trajectory analysis and frontier eval support at <10% of the retired code footprint.
