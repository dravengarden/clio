---
description: Target v0.4+ architecture for SOTA columnar storage, vectorized query execution, per-stream config inheritance, and minimal post-Phase E agent/eval rebuilds.
---

# SOTA Columnar Storage, Query Execution, and Minimal Agent/Eval Rebuilds

Status: **Draft design** (informs Phases D, E, F, and post-Phase E rebuilds; zero legacy on-disk compatibility required).

## 1. Performance Bar and Workload Scope

Vela targets three domain-neutral workloads from one single-owner Rust binary:
1. **Infrastructure observability** (`infra-ops`: logs, metrics, `errors_slow` traces + pre-drop RED, rules, zero-SPOF offline triage).
2. **Full-sequence AI agent execution tracing** (`traces.mode = "full"`, canonical `records`, running-span lifecycles, exact `i128` token/cost sums, $O(N)$ multi-turn payload deduplication).
3. **Evaluation analytics** (fast cohort filtering/group-by over immutable traces, late grader/human annotations, long-horizon per-stream retention and export).

On `just bench-sota` (4 cores, 8 GiB memory cap, identical OTLP datasets), the target is **parity with or faster/smaller than the best production baseline**:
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
- Per-stream overrides live in `[[streams]]` (matched by exact `service` name or single trailing prefix glob such as `service = "eval-*"` or `service = "agent-*"`; longest literal prefix wins, ties rejected at `vela config check` preflight):
  - Any omitted field inherits the global default.
  - Overridable fields per stream: `retention.max_age` (including `"0"` = age-unlimited up to byte budget), `retention.max_bytes`, `durability.sync_interval` (default `"1s"`, configurable down to `"250ms"` or `"0s"` for `per_batch` fsync), `traces.mode` (`off | errors_slow | summary | full`), `traces.slow_threshold_ms`, and `compression.level` (fast seal vs dense merge).
- This replaces the 3,000-LOC cross-stream `pins.json` / `SnapshotFrontierV1` system: long-lived eval and agent datasets simply route to streams with long/unlimited `max_age` and optional `vela export` archives.

---

## 3. Storage Engine Architecture (Phase E)

### 3.1 Logical Streams vs. Bounded Physical Writers (Fixing the 5,000-Stream RAM Trap)

A naive "one 1–2 MiB per-core column builder per `(service, resource)` stream" explodes to 5–10 GiB × cores on workloads with 5,000 logical streams (such as the VM `logs-benchmark` dataset under an 8 GiB cap).

Instead, Vela separates **logical stream identity** from **bounded physical write buffers** (following VictoriaLogs' production architecture):
- **Logical `stream_id`**: compact integer ID mapped from `(signal, service.name, canonical resource attributes)` in a bounded per-partition stream dictionary.
- **Bounded physical per-core staging buffer**: each ingest worker holds **one** shared columnar staging buffer capped by a global memory budget (`storage.ingest_buffer_bytes`, e.g. 64–128 MiB across all cores). Rows from all logical streams append into that buffer tagged with their `stream_id`.
- **Seal / Flush (`1–5 s` or buffer cap)**: sort the staging buffer by `(stream_id, timestamp_u64, ingest_seq)`, split into contiguous single-stream blocks (~1–2 MiB uncompressed; sparse streams share a part without requiring separate writers or open FDs), encode each column, and publish one immutable **Part**.

### 3.2 Committed Offline-Readable Active Journal & Configurable Durability

To preserve **zero-SPOF offline reads** and **`vela pull` checkpoint proofs** while achieving SOTA write throughput:
- **Logs & Traces**: before returning HTTP `200`, accepted OTLP batches are synchronously `write()`-appended as length-prefixed, CRC32C-checksummed frames into an active append-only journal (visible immediately in OS page cache to lock-free offline readers even before a columnar part seals).
  - Process crash / `kill -9` loses **zero** acknowledged records (already in kernel page cache).
  - Power-loss window is governed by configurable `durability.sync_interval` (default `1s` grouped `fsync`, overridable per stream down to `"0s"` / `per_batch`).
  - `storage.synced_through` advances strictly after `fsync`, preserving `vela pull`'s crash-safe checkpoint proof (`req-p1a5c7`).
- **Metrics WAL v2**: replace per-request JSON manifest rewrites and per-batch fsyncs with a binary append-only WAL:
  - Series-ID dictionary records are persisted in the WAL **before** any dependent sample record referencing that ID.
  - Each batch writes a checksummed committed prefix before ack; `fsync` runs on configurable `sync_interval` (default `1s`, or `"0s"` for strict per-batch durability).
  - Explicitly amend ADR-0003 / `req-g7c4m2`: default mode acknowledges after committed-prefix `write()` (bounded power-loss window `sync_interval`); non-retryable HTTP `500` handling after uncertain post-visibility delta failures is preserved.
  - Manifest updates happen only on immutable block/part seal, never per HTTP request.

### 3.3 Atomic Generation Manifests, Tiered LSM Merges, and Safe Retention

Direct `rmdir` of day directories or uncoordinated file replacement can race lock-free readers, cause double counting during compaction, or erase pruning watermarks.

Therefore, every partition (`data/<signal>/<day>/` plus root store metadata) uses an **atomic generation manifest (`CURRENT`)**:
- **Publication**: write immutable part files → `fsync` files → write new `manifest-<gen>` (recording the exact active part set, per-part `[min_ts, max_ts]` and stream sets, and exact `pruned_through` watermarks) → `fsync` manifest → atomic rename `CURRENT` → `fsync` directory.
- **Logical `OriginId` stability across merges**: records retain their immutable `(node_id, epoch, generation, ordinal)` origin columns (delta/bitpacked) across LSM merges so `OriginId` never mutates during compaction.
- **Lock-free readers**: read `CURRENT` once, pin the referenced immutable parts by opening their descriptors, and if a concurrent reclamation removes a superseded part before open, retry `CURRENT` discovery once (bounded retry).
- **Tiered LSM merges**: merge small parts into larger parts with bounded fan-in, bounded scratch budget, and tracked write amplification; retire old parts only after the replacement `manifest-<gen+1>` is committed via `CURRENT`.
- **Day retention**: when all parts in a day partition fall outside every stream's retention window (respecting per-stream `max_age` overrides; late data or long-retention streams live in their own retention tier/parts so a short-retention sweep never drops a 365d stream), record the updated `pruned_through` watermark in the next committed `CURRENT` manifest **first**, then unlink the retired day directory.

### 3.4 Columnar Encodings (Lossless, SOTA-Beating)

| Column Kind | Encoding | Notes / Correctness Guardrails |
|---|---|---|
| **Timestamps (`time_unix_nano`, `observed`, `received`)** | Unsigned `u64` base + checked wider (`i128` / unsigned zigzag) Delta or Delta-of-Delta + SIMD bitpacking + zstd | Preserves full `u64` domain (never narrows to `i64`); raw `u64` fallback on extreme gaps; preserves absent (`0`) vs present distinction. |
| **Low-cardinality metadata (`service`, `severity`, `scope`, `event_name`)** | `Const` (0 B/row when constant in block) or `Dictionary` (bitpacked codes) + zstd | `Const` columns short-circuit filter evaluation at $O(1)$ per block. |
| **`trace_id` / `span_id` / `parent_span_id`** | Raw `16 B` / `8 B` binary (zero hex expansion) + zstd | Merged big parts build a sorted `trace_id -> block_id` side index + per-part `BinaryFuse8` filter. |
| **Dynamic OTLP attributes** | Per-block column cap (e.g. top-K frequent keys get dedicated typed columns: `const`, `dict`, `int64/u64`, `f64`, `bool`, `string`); remaining long-tail keys spill into one **overflow column** (key-dict + typed value array) | Each block header records an explicit `overflow_keys` presence filter/bloom so a missing dedicated column **never** causes a false-negative prune when the key lives in overflow (or uses a literal dotted key). |
| **Numeric & Metric Values** | Integers: Delta + SIMD bitpacking + zstd. Floats: **VM-style exact decimal mantissa/exponent** (lossless 64-bit only, never lossy `precisionBits < 64`) or **DuckDB ALP / `pco`** with raw IEEE-754 bit fallback preserving `-0.0` and NaN payloads (including Prometheus stale markers). | Targets `<= 0.5–0.6 B/sample` on node_exporter and GB/s SIMD decode. |
| **Log Body (Phase E1 → E2)** | Phase E1: length-prefixed UTF-8/bytes column + zstd. Phase E2: **Uber CLP deterministic lossless template splitting** (`logtype` dict + numeric variable columns + dict variable column) with **per-row byte-exact round-trip fallback** to raw string whenever `decode(encode(s)) != s`. | Beats VictoriaLogs/ClickHouse by 1.5–2.5× on free-text logs; substring/infix queries fall back cleanly when CLP variables cannot be pruned safely. |

---

## 4. Query Execution, Pruning, and Pre-Aggregates (Phase E/F)

### 4.1 5-Layer No-False-Negative Pruning Cascade
1. **Day / Retention Partition** (`[day_min_ts, day_max_ts]` vs query range).
2. **Part Metadata** (`min_ts`, `max_ts`, `stream_id` set, per-part `trace_id` Binary Fuse Filter).
3. **Block Header** (stream match, severity bitset, numeric column min/max, `const` column $O(1)$ match/reject, overflow-key presence check).
4. **Per-`(block, column)` 3-wise Binary Fuse Filter (`xorf`)** (~9 bits/key, ~0.39% FP, ~3.5 ns/probe vs ~17 ns for Bloom). Only applied to provably necessary equality / whole-token predicates across every representation (dedicated column AND overflow); missing/damaged/unsuitable filters fall back to column decode so **zero false negatives** can occur.
5. **Selective Column Decode + Vectorized Late Materialization**: decode filter columns first into tight contiguous slices, evaluate SIMD / auto-vectorized predicates to build a bitmask selection vector, and decode projected columns **only for surviving rows**.

### 4.2 Safe Newest-First Top-N Early Exit
Because late-arriving data can create parts with overlapping time ranges, early exit **never** stops in arbitrary physical part order. Instead:
- Maintain a max-heap over candidate parts/blocks ordered by proven `(max_ts, tie_key)`.
- Emit matches from the highest upper-bound block first; stop early **only** once `N` rows (or the byte cap) are collected and every remaining unvisited part/block has `max_ts < N-th accepted row's (ts, tie_key)`.
- Strictly separated from full-population aggregates and trace completeness scans.

### 4.3 Pre-Drop RED & Mergeable Pre-Aggregates (Materialized Views)
- **Pre-drop RED preservation**: under `signals.traces.mode = "errors_slow"`, healthy spans are discarded before storage. Therefore RED metrics **remain a pre-drop streaming accumulator** (never reconstructed from post-drop trace parts), flushing into the same mergeable aggregate/metric state format (`vela_span_calls_total`, `vela_span_duration_seconds` OTel exponential histogram).
- **Mergeable per-part pre-aggregates (AggregatingMergeTree model)**: for retained logs, metrics, and full-mode traces, seal computes mergeable aggregate states (exact `i128` counts/sums, min/max, OTel base-2 exponential histograms) per part and merges them during compaction. Alert rules and dashboards read pre-aggregates while preserving receive-time / write-sequence ordering for alert recomputation.

### 4.4 Ingest & Resident Query Latency
- **Zero-copy OTLP decode**: upgrade `vela-otlp` to borrowed view decoding writing straight into column builders (avoiding per-string heap allocations).
- **Resident Unix Query Socket (Phase D)**: `vela serve` exposes one `SO_PEERCRED` (`getpeereid` on macOS) Unix socket enforcing `ExecPolicy` ceilings, eliminating the 2–20 ms CLI cold-start tax for local agents and `vela uplink` drill-down while keeping lock-free offline CLI reads intact.

---

## 5. Honest `bench/sota` Harness Improvements

To ensure every Phase D/E claim is measured honestly:
1. **Validate every timed query answer** (outside the timed interval) against ground truth, requiring `coverage == complete` and zero silent truncation or exit-3 acceptance.
2. **Report two distinct query modes**:
   - **Offline CLI mode** (zero-SPOF direct disk read, `vela serve` stopped — current gate);
   - **Resident Unix socket mode** (same limits and semantics, `vela serve` running — fair apples-to-apples latency comparison against ClickHouse/VictoriaLogs/VictoriaMetrics daemons), also accounting for resident RSS and shutdown/compaction CPU.

---

## 6. Post-Phase E Minimal Rebuilds (Agent Full-Sequence Tracing & Evals)

Once Phase D (Unix socket) and Phase E (columnar engine + per-stream overrides) are green on `bench-sota`, rebuild only the two thin, strictly single-owner primitives (~300–500 LOC each, zero multi-tenancy, zero extra HTTP ports):

1. **Simple Local Blob Store (`<data_dir>/blobs/`)**:
   - Solves $O(N^2)$ multi-turn agent context blowup **genuinely**: callers store immutable **per-message / per-chunk** blobs (`sha256` content-addressed, zstd-compressed in simple append-only packs + standalone large files) and attach lightweight **append-only prefix reference lists** (`base_ref` + `[new_chunk_sha256, ...]`) to spans/events rather than hashing concatenated whole prompts on every turn.
   - Blobs are scrubbed (or explicitly marked unredacted per policy) and durably committed before referencing telemetry is emitted; GC retains blobs reachable from active retention windows, annotations, and exported session bundles.
2. **Simple Append-Only Annotations Store (`<data_dir>/annotations/`)**:
   - Single-owner append-only log/columnar table `(target_id, key, source, value, recorded_ns, note?, blob_refs?)` with independent retention (default 365d / configurable `"0"`), latest-write-wins per `(target_id, key, source)` with full history preserved, queryable through `vela query` / `vela exec` / stdio MCP.
   - Paired with per-stream long retention (`max_age = "365d"` / `"0"`) and `vela export --run-id / --session-id` archives, this covers frontier eval workflows at <10% of the retired code size.
