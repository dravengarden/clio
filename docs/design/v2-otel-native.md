# Clio v2: OTel-native, local-first observability core

Status: **Draft, revision 2** (revised after design review round 1; see
Appendix B). Nothing here is implemented yet.

This document defines the next Clio contract generation and the work needed to
make Clio a first-class public project: an OpenTelemetry-native data model with
Clio's own compact local encoding, configurable trace support, a stronger local
query and aggregation engine, crash-safe storage, SDKs published to crates.io,
npm, PyPI, and Go modules, and a project website.

## 1. Goals and non-goals

### Goals

1. **OTel-native data model.** Logs, metrics, and spans use the OpenTelemetry
   data models. Any OTLP input Clio accepts round-trips to equivalent OTLP
   output; anything Clio cannot represent faithfully is rejected or counted,
   never silently altered (section 4.1).
2. **Keep Clio's cost model.** Raw data stays on the machine; local encoding
   stays append-only NDJSON + zstd with sidecar pruning; SDK cores take no
   third-party runtime dependency.
3. **Clio remains the local engine** for query, complex filtering,
   aggregation into metrics, rotation, compression, and retention (section 3).
4. **Crash-safe, multi-writer storage** that fixes the existing
   rename-while-writing data-loss race (section 5).
5. **Configurable traces, off by default** (section 6).
6. **Top-level project standard**: lockstep releases, curated changelog,
   CI and supply-chain gates, documentation website (sections 10–12).

### Non-goals

- OTel SDKs, the OTel Collector, or OTLP protobuf as the local format.
- A distributed trace backend, tail-sampling cluster, or central log database.
- Alert routing, paging, and dashboards.
- The OTel Profiles signal.
- Network filesystems as a write target (section 5.7).

## 2. Pinned upstream baseline

Verified on 2026-11-30 against `opentelemetry-proto` `main`, the OTel
specification site, and the semantic-conventions registry. Implementation
phase 1 must pin exact tags (proto release, spec release, semconv release) in
`docs/otel-mapping.md`, vendor the relevant `.proto` files under
`contracts/upstream/` with their commit, and regenerate wire fixtures from an
independent implementation (section 10.3).

| Fact | Source | Status |
|---|---|---|
| `LogRecord` fields: `time_unix_nano`(1), `observed_time_unix_nano`(11), `severity_number`(2), `severity_text`(3), `body`(5), `attributes`(6), `dropped_attributes_count`(7), `flags`(8, bits 0–7 W3C flags), `trace_id`(9, 16 B), `span_id`(10, 8 B), `event_name`(12, since OTLP v1.5.0) | `logs.proto` | Logs data model **Stable** |
| A record with **non-empty** `EventName` is an Event | logs data model | Stable |
| `ResourceLogs{resource, scope_logs, schema_url}`, `ScopeLogs{scope, log_records, schema_url}` | `logs.proto` | — |
| Severity ranges TRACE 1–4, DEBUG 5–8, INFO 9–12, WARN 13–16, ERROR 17–20, FATAL 21–24; 0 unspecified | logs data model | Stable |
| Metric types: Gauge (no temporality), Sum (temporality, monotonic), Histogram, ExponentialHistogram, Summary; `NumberDataPoint.value` is `as_int` xor `as_double`; `flags` bit 0 = no recorded value | `metrics.proto` | — |
| ExponentialHistogram point: `count`, optional `sum`/`min`/`max`, `scale`, `zero_count`, `zero_threshold`, `positive`/`negative{offset, bucket_counts}` | `metrics.proto` | — |
| Exemplar: `filtered_attributes`, `time_unix_nano`, `as_int`/`as_double`, optional `trace_id`/`span_id` (no flags) | `metrics.proto` | — |
| Cardinality limit default 2000; overflow attribute set is the single boolean `otel.metric.overflow=true`; no double-counting or drops | metrics SDK spec | Stable |
| Base-2 exponential histogram defaults `MaxSize=160`, `MaxScale=20` | metrics SDK spec | — |
| `log.record.uid`: records with equal IDs are duplicates | semconv log registry | **Development** — Clio does not emit it from legacy data |
| OTLP/JSON: lowerCamelCase field names, hex `traceId`/`spanId`, int64 as decimal strings, enums as integers, `AnyValue` as typed arms | OTLP spec | Stable |

## 3. Responsibility boundary

| Capability | Owner |
|---|---|
| Writing records, metric points, spans | SDK writers and `clio ingest` |
| Sealing an active file | its owning writer; `clio maintain` only for provably dead writers |
| Compression, retention, crash recovery, disk budget | Rust engine (`clio maintain`, in-process maintainer) |
| Query, complex filtering, tail/follow | Rust engine (`clio query`, `clio tail`) |
| Aggregation and logs→metrics | Rust engine (`clio agg`, `clio metrics`) |
| Multi-source fallback / fan-out | `clio-sources` |
| OTLP encode/decode, ingest, export | `clio-otlp`, `clio-receiver` |
| Bounded events, redaction, storm budget, transports | `clio-core` and the SDKs |

Out of scope: alert routing, dashboards, central storage, host log
collection (journald, Vector, Collector remain sources).

The high-performance API is the **Rust crates plus the `clio` CLI**; its
versioned JSON output is the cross-language and agent interface. Other SDKs do
not reimplement the query engine.

## 4. Data model v2

### 4.1 Fidelity principle

- **Clio-originated data** (SDK writers, `clio agg`) is always representable.
- **Imported OTLP data** is stored faithfully for every field listed in the
  section 2 table and in 4.6/4.7, including resource and scope schema URLs,
  attributes, and dropped counts. Inputs Clio does not support (for example
  OTLP Summary points, unknown future fields) are **rejected with a counted
  reason** (`clio.ingest.rejected{signal,reason}`) and partial-success
  responses (section 7.3), never coerced.
- Policy truncation (attribute, event, link limits) is applied before storage
  and recorded in the corresponding `dropped_*_count` field, exactly as OTel
  SDK limits do.

### 4.2 Typed JSON values

Local NDJSON uses natural JSON for the common case and a reserved wrapper
only where natural JSON is ambiguous. The same encoding applies to bodies,
attribute values, resource and scope attributes, exemplar attributes, and
span/event/link attributes.

| `AnyValue` arm | Local JSON |
|---|---|
| string | JSON string |
| bool | JSON bool |
| int64 | JSON integer literal (no `.`, no exponent) |
| double, finite | JSON number **with** a `.` or exponent (`1.0`, `2.5e-3`) |
| double, non-finite | `{"@t":"f64","v":"NaN"\|"Infinity"\|"-Infinity"}` |
| bytes | `{"@t":"bytes","v":"<base64>"}` |
| array | JSON array of encoded values |
| kvlist | JSON object of encoded values; **if any key is `@t`**, the whole kvlist is written as `{"@t":"kvlist","v":[["k",value],...]}` |
| empty | `null` |

Rules:

- A JSON object is a wrapper iff it has exactly the keys `@t` and `v` and `@t`
  is one of `f64`, `bytes`, `kvlist`; any other object is a kvlist. Because a
  kvlist containing the key `@t` is always wrapped, the two cannot collide.
- **All integers are exact.** Every conforming reader must parse JSON integers
  losslessly across the full signed and unsigned 64-bit range: Rust
  (`serde_json` integers), Go (`json.Decoder.UseNumber`, never `any`→float64),
  Python (native `int`), TypeScript (section 4.3). Integer vs. double is
  decided by the literal's text form, which is why doubles always carry `.` or
  an exponent.
- `jq` is a convenience viewer only; it is not a conforming reader.

### 4.3 TypeScript and 64-bit integers

Decision on open question 1: timestamps and all other 64-bit integers stay
JSON integer literals. Rationale: decimal strings would make every typed
64-bit field ambiguous with real strings inside attributes (requiring the
wrapper anyway), slow every Rust/Go/Python reader, and still leave nested
integers unsolved. Instead the TS SDK ships `parseLine()` — a small structural
JSON tokenizer (no regex extraction, no `JSON.parse` on untrusted numeric
text) that returns integers outside `Number.MIN_SAFE_INTEGER..MAX_SAFE_INTEGER`
as `bigint`, distinguishes int from double by literal form, and range-checks
against int64/uint64. Writers serialize `bigint` and integer fields by string
concatenation. Conformance fixtures include `2^53−1`, `2^53`, `2^53+1`,
`2^63−1`, `−2^63`, and `2^64−1` (where unsigned).

### 4.4 `record-v2`: a flattened OTel LogRecord

```json
{"time_unix_nano":1796028773002000000,"severity_number":17,"severity_text":"ERROR","body":"upstream timeout","attributes":{"http.request.method":"GET","retry.count":3,"backoff.ratio":1.5},"trace_id":"5b8efff798038103d269b633813fc60c","span_id":"eee19b7ec3c1b174","flags":1,"res":2}
```

| Field | Required | Notes |
|---|---|---|
| `time_unix_nano` | no | Event time; omitted when unknown (OTLP 0). |
| `observed_time_unix_nano` | yes | Set by the writer if the source did not provide it. Written even when equal to `time_unix_nano`; never elided. |
| `severity_number` | no | 0–24; omitted when unspecified. |
| `severity_text` | no | Stored verbatim whenever the source provided it; never derived or elided. |
| `body` | no | Typed value (4.2). |
| `attributes` | no | Typed values; flat dotted keys. |
| `dropped_attributes_count` | no | |
| `trace_id` / `span_id` | no | 32 / 16 lowercase hex, **non-zero**; `span_id` requires `trace_id`. |
| `flags` | no | Full 32-bit value preserved (bits 8–31 must be 0 on write; preserved on read). |
| `event_name` | no | Non-empty when present. |
| `res` | no | File-local definition id (4.5); absent means "no resource/scope". |

- **Effective timestamp** (used for indexing, ordering, pruning, retention)
  = `time_unix_nano` if present and non-zero, else `observed_time_unix_nano`.
  Because `observed_time_unix_nano` is mandatory locally, no record is ever
  indexed at epoch zero.
- Clio's own `--level` filters and display operate on `severity_number`;
  records with only `severity_text` match no level filter but remain queryable.
- Unknown top-level keys: rejected by validators, ignored by readers.

### 4.5 Resource and scope definitions (file-local)

Decision on open question 2: **file-local integer ids**, not content hashes.
Each active file has exactly one owning writer (section 5), so a per-file
counter is collision-free and cheaper than hashing.

```json
{"clio_def":"res","id":2,"resource":{"attributes":{"service.name":"api","host.name":"node-1"},"dropped_attributes_count":0,"schema_url":"https://opentelemetry.io/schemas/1.30.0"},"scope":{"name":"api.http","version":"1.4.0","attributes":{},"dropped_attributes_count":0,"schema_url":""}}
```

- A definition preserves resource attributes, scope name/version/attributes,
  both dropped counts, and **both** schema URLs. `resource` or `scope` may be
  absent, which is distinct from present-but-empty.
- Ids start at 1 per file and are never reused within that file. A writer
  emits a definition before the first record that references it. Readers
  reject a file region whose record references an undefined id (counted as
  `unresolved_definition`, coverage partial) and reject a redefinition of an
  id with different content.
- Definitions are per file; segments are never merged, so ids never need
  cross-file reconciliation. Sidecars copy the table for pruning.
- `service.name` is **recommended**, not required. Clio-originated writers
  always set it; imported data without it is stored as-is and matches
  `--service` filters only via an explicit `--service ''`.
- Query, tail, and export output resolve `res`: JSON output carries a
  `resources` dictionary keyed by `<file-generation>:<id>`, and every returned
  record references that key, so extracted records remain self-describing.

Trade-off kept: `rg <service> active-*.jsonl` no longer finds records by
service; the CLI is the supported resource filter.

### 4.6 `metric-v1`

One line per data point. Two profiles share one schema:

- **Clio-generated** points (SDK instruments, `clio agg --emit-metrics`) are
  always `sum` (delta, with `is_monotonic`), `gauge`, or `exp_histogram`
  (delta).
- **Imported** points additionally allow `sum` with cumulative temporality and
  explicit-bucket `histogram` (delta or cumulative). OTLP **Summary** is
  rejected with a counted reason.

Common fields: `name`, `description`, `unit`, `type`, `temporality`
(`delta`/`cumulative`; absent for `gauge`), `start_time_unix_nano`
(absent for gauge if the source omitted it), `time_unix_nano`, `attributes`,
`flags` (bit 0 = no recorded value), `res`, `exemplars`, plus a writer-owned
`emitter` and `interval_id` (4.6.2).

| `type` | Fields |
|---|---|
| `sum` | `value` (typed int or double), `is_monotonic` |
| `gauge` | `value` |
| `histogram` | `count`, `sum?`, `min?`, `max?`, `bucket_counts`, `explicit_bounds` |
| `exp_histogram` | `count`, `sum?`, `min?`, `max?`, `scale`, `zero_count`, `zero_threshold`, `positive{offset,bucket_counts}`, `negative{offset,bucket_counts}` |

`?` fields are omitted when absent; absent is distinct from `0`.

Exemplars: `time_unix_nano`, `value` (typed), optional `trace_id`/`span_id`,
`filtered_attributes`. At most `max_exemplars_per_point` (default 1, cap 4),
each at most 1 KiB encoded; a `clio.evidence_ref` attribute holds an
`evidence-ref-v1` object passed through the event sanitizer.

#### 4.6.1 Merge semantics

- **Series identity** = (`name`, `unit`, `type`, `temporality`, resolved
  resource, scope, `attributes`).
- Delta `sum`: add values of non-overlapping intervals of the same series.
- Delta `exp_histogram`: downscale both to the smaller scale, align offsets,
  require equal `zero_threshold` (else keep separate and report
  `incompatible`), add counts; `sum` adds only if both present; `min`/`max`
  combine only if both present.
- Cumulative inputs: converted to deltas at query time per series by
  differencing consecutive points; a changed `start_time_unix_nano` or a
  decrease marks a reset and starts a new run.
- `gauge`: never added. Window queries return `last` by default, or
  `min`/`max`/`avg` on request.
- Points with the no-recorded-value flag contribute nothing and are counted.

#### 4.6.2 Exactly-once emission

- Interval boundaries are aligned: `[k·I, (k+1)·I)` for the configured
  interval `I`. `interval_id = k`.
- Each emitter (an SDK meter or an `agg --emit-metrics` job) has a stable
  `emitter` id. Its checkpoint file `metrics/checkpoints/<emitter>.json`
  records the highest emitted `interval_id`, updated with temp-file + rename
  **after** the points' file is flushed.
- `agg --emit-metrics` emits only intervals that are complete
  (`end ≤ now − lateness`, default 2 m), whose source query coverage is
  `complete` and not truncated, and that are above the checkpoint.
- Readers deduplicate points with equal (`emitter`, `interval_id`, series
  identity), keeping the last written, so a crash between flush and
  checkpoint cannot double count.

#### 4.6.3 Cardinality

Per writer, per metric, per interval: at most `max_series_per_metric`
(default 2000, matching OTel) distinct non-overflow attribute sets; further
measurements go to a single overflow series with attributes exactly
`{"otel.metric.overflow": true}`. The per-interval bound is therefore
`max_series_per_metric + 1` points per metric per writer, and nothing is
double counted or dropped. Attributes not on a metric's allowlist are removed
before series selection and counted. The metrics stream also has a byte
budget (section 5.6). Any upload step must enforce its own aggregate series
and byte caps across writers; that step is outside the local store.

#### 4.6.4 Accuracy

Clio-generated exponential histograms start at `MaxScale=20`, `MaxSize=160`
and downscale as needed. For scale `s`, the bucket base is `2^(2^−s)` and the
maximum relative error of a quantile estimate (bucket midpoint) is
`(base − 1)/(base + 1)`; every agg/metrics output reports `scale` and this
bound.

### 4.7 Spans and trace context

**Trace context on non-span data** — records: `trace_id`, `span_id`, `flags`;
exemplars: `trace_id`, `span_id` only (OTLP exemplars have no flags);
`evidence-ref-v1`: a hint `{"kind":"trace","query":"<32 hex>"}` (no schema
change; `query` grammar documented in `docs/otel-mapping.md`).

**`span-v1`** (traces stream): `trace_id`, `span_id`, `trace_state`,
`parent_span_id`, `flags`, `name`, `kind`, `start_time_unix_nano`,
`end_time_unix_nano`, `status{code,message}`, `attributes`,
`dropped_attributes_count`, `events[{time_unix_nano,name,attributes,dropped_attributes_count}]`,
`dropped_events_count`, `links[{trace_id,span_id,trace_state,flags,attributes,dropped_attributes_count}]`,
`dropped_links_count`, `res`. Event and link limits (default 32 each) are
applied before storage and reflected in the dropped counts.

**`span-summary-v1`** (traces stream, `summary` level): `trace_id`,
`span_id`, `parent_span_id`, `flags`, `name`, `kind`, `start_time_unix_nano`,
`duration_ns`, `status_code`, `res`, and at most 8 allowlisted attributes.

### 4.8 `event-v1` stays; projection is specified

`event-v1` is a bounded delivery contract with `additionalProperties: false`;
adding fields would break deployed receivers, so it is unchanged. Projection
to an OTel Event (used by `clio emit` local logging and OTLP export):

| event-v1 | OTel Event |
|---|---|
| `created_at` | `time_unix_nano` (RFC 3339 parse; invalid ⇒ event rejected) |
| `source` | resource `service.name` |
| `machine` | resource `host.name` |
| `severity` | `severity_number` (trace 1, debug 5, info 9, warning 13, error 17, critical 21) and `severity_text` = original string |
| — | `event_name = "clio.event"` |
| `title`, `body` | body kvlist `{"title":…, "body":…}` |
| `id`, `episode_key`, `tier`, `kind`, `triage_policy`, `target_url` | attributes `clio.event.<name>` |
| `labels.*` | attributes `clio.event.label.<key>` |
| `actions` | attribute `clio.event.actions` (array of kvlists) |
| `evidence_ref` | attribute `clio.event.evidence_ref` (kvlist) |
| `attrs.*` | attributes `clio.event.attr.<key>`; `attrs.trace_id`/`attrs.span_id` that are valid non-zero hex also populate `trace_id`/`span_id` |

The shared fixture `valid-event-critical.json` and its expected projection are
part of the parity suite. Namespacing under `clio.event.*` prevents collisions
with user attributes.

**4 KiB ceiling (fix to existing behavior).** Every transport enforces that
the final sanitized, serialized UTF-8 payload is ≤ 4096 bytes. If it is
larger, the transport truncates `body` (UTF-8 safe, `…` marker), then drops
`attrs`, then `labels`; if still larger it fails with `payload_too_large`
before sending. This is implemented in all SDKs in phase 1.

## 5. Local storage v2

### 5.1 Layout

```text
<store>/
  logs/      policy.json  maintain.lock
             active-<w>.jsonl                 # owned by live writer <w>
             sealed-<w>-<n>.jsonl             # immutable, awaiting compression
             seg-<w>-<n>.jsonl.zst            # immutable, compressed
             seg-<w>-<n>.meta.json            # commit marker + sidecar
  metrics/   (same) + checkpoints/
  traces/    (same; created only when the trace level is not `off`)
  status/    writer-<w>.json                   # policy intervals and drop counters
```

- `<w>` = writer id, 16 lowercase hex random; `<n>` = per-writer generation
  counter, zero-padded decimal. **Generation id `<w>-<n>` is globally unique**
  and every file name is derived from it; nothing is named by time range, so
  two maintainers can never pick the same name.
- All file names are validated against
  `^(active|sealed|seg)-[0-9a-f]{16}(-[0-9]{10})?\.(jsonl|jsonl\.zst|meta\.json)$`
  before use; a sidecar carries no path, and the payload path is derived from
  the sidecar's own generation id. Anything else in the directory is ignored
  and never deleted.

### 5.2 Writer lifecycle

1. **Open.** Generate `<w>`; create `active-<w>.jsonl.new` with
   `O_CREAT|O_EXCL|O_CLOEXEC` (retry with a new id on `EEXIST`); take
   `flock(LOCK_EX)` **on that same descriptor**; write nothing yet; rename it
   to `active-<w>.jsonl`. The lock travels with the inode, so the published
   active file is locked from the moment it is visible. Maintainers ignore
   `.new` files younger than 1 h; older lockable ones are deleted.
2. **Append.** Appends, flush ticks, sealing, and close are serialized by one
   writer mutex. The writer re-emits any definitions needed by a new file.
3. **Seal.** Under the mutex: flush the buffer, `fdatasync` (policy
   `durability`: `none`/`seal`/`every_flush`, default `seal`), rename
   `active-<w>.jsonl` → `sealed-<w>-<n>.jsonl`, `fsync` the directory, then
   close the descriptor (releasing the lock) and open a fresh active file as
   in step 1 with a new generation. The old descriptor is closed **before**
   the next append, so no writable handle to a sealed file survives.
4. **Triggers.** Size (`segment_bytes`), age at the next append, and a flush
   tick (default 1 s) so idle writers still rotate.
5. **Fork.** Descriptors are `O_CLOEXEC`. SDK writers record their pid; a
   writer used from a forked child detects the pid change, abandons the
   inherited buffer without writing, and opens a new writer id.
6. **Close.** Seal, then mark `status/writer-<w>.json` as closed.

### 5.3 Maintainer protocol

Exactly one maintainer runs per stream at a time: it takes
`flock(LOCK_EX|LOCK_NB)` on `maintain.lock` and exits as a no-op if the lock is
held. SDK compressors (for example a Go writer with zstd) must take the same
lock. Steps, each idempotent:

1. **Recover.** Delete `*.tmp`. For each generation: if `seg-*.meta.json`
   exists, the generation is committed; delete any leftover
   `sealed-<g>.jsonl`. If only `seg-*.jsonl.zst` exists without meta, delete
   it (the sealed file is still present).
2. **Orphans.** For each `active-<w>.jsonl`, open it and try
   `flock(LOCK_EX|LOCK_NB)`. Success proves the owner is dead: truncate a
   trailing partial line (after copying it to `status/torn-<w>.jsonl` for
   forensics, bounded to 64 KiB) and rename to `sealed-<w>-<next>.jsonl`.
   Failure means a live owner; never touch it.
3. **Compress** each `sealed-<g>.jsonl`: write `seg-<g>.jsonl.zst.tmp` and
   `seg-<g>.meta.json.tmp`, `fsync` both; rename payload to final; rename meta
   to final — **this rename is the commit point**; `fsync` the directory;
   unlink the sealed file; `fsync` the directory.
4. **Retain** (section 5.6), always deleting meta first, then payload, so a
   crash leaves at worst an orphan payload that step 1 deletes.

### 5.4 Reader protocol

1. List the directory once and build a map generation → {committed segment,
   sealed file, active file}. A generation is read from exactly one
   representation: committed segment if its meta exists, else sealed, else
   active. This prevents double counting during the compression overlap.
2. Open each chosen file and keep the descriptor for the whole scan, so
   later unlinks by retention do not affect the scan.
3. If opening a sealed file fails with `ENOENT`, re-list once: if the
   generation is now committed, read the segment; if it is gone entirely and
   overlapped the query window, mark coverage `partial` with reason
   `pruned_during_scan`.
4. Active files: record the file length at open and read only up to the last
   newline before that length.

### 5.5 Migration from v1 writers

Legacy writers (Rust `LogFsStore` v0.1, Go `AppendWriter`) write the shared
root `active.jsonl` without locks. v2 handles them conservatively:

- v2 readers read the legacy layout (`<store>/active.jsonl`,
  `<store>/seg-*` with v1 sidecars) as part of the `logs` stream.
- v2 maintainers **never** rename or truncate the legacy `active.jsonl` and
  never run v1-style rotation. They do prune legacy segments by retention.
- Sealing the legacy file requires the explicit command
  `clio migrate --seal-legacy <store>`, documented as: stop legacy writers
  and legacy `clio maintain` timers, then run it. It refuses if the file was
  modified in the last 60 s.
- The v1 code paths in this repository are replaced, not kept.

### 5.6 Disk budget and backpressure

- `max_bytes` per stream counts **every** file class: active, `.new`, sealed,
  temporaries, segments, sidecars, and `status/`.
- The maintainer keeps headroom equal to the largest sealed file before
  compressing; if absent it prunes oldest committed segments first.
- Writers check a stream-level byte gauge (`stat` sum cached for 1 s). When
  raw backlog (active + sealed) exceeds `max_raw_bytes` (default 25% of
  `max_bytes`) or the stream exceeds `max_bytes`, new records are **dropped
  and counted** (`clio.records.dropped{reason="budget"}`); application threads
  never block on logging by default (`on_full: drop|block`, default `drop`).
- Who runs maintenance: the Rust in-process writer runs it in a background
  thread every `maintain_interval` (default 60 s). Other SDKs rely on
  `clio maintain` scheduled by the packaged systemd timer / launchd agent, or
  on the pipe writer whose child is the Rust engine. `clio doctor` reports
  streams whose oldest sealed file is older than 3× the interval.

### 5.7 Filesystems

`flock` and rename semantics are only trusted on local filesystems. Writers
and maintainers check `statfs` on Linux (`NFS`, `SMB/CIFS`, `FUSE`, `9P`
magic numbers) and `MNT_LOCAL` on macOS, and refuse to write with
`unsupported_filesystem` unless `allow_unverified_fs: true` is set. Reads are
always allowed.

### 5.8 Pipe writer

For environments without `flock` (Node.js), the SDK spawns
`clio ingest --protocol pipe/1 --stream <s>`:

- **Handshake:** the child prints `{"clio_pipe":1,"version":"x.y.z"}`; the
  parent refuses incompatible major versions.
- **Framing:** NDJSON batches prefixed by a header line
  `{"batch":<seq>,"lines":<n>}`.
- **Acks:** the child writes `{"ack":<seq>,"durable":<bool>}` after the batch
  is appended (and synced if the policy requires); errors are
  `{"nack":<seq>,"reason":"…"}`.
- **Backpressure:** the parent keeps a bounded queue (default 4 MiB); on
  overflow it drops and counts, or blocks if configured.
- **Delivery:** at-least-once. On child exit, unacked batches are resent to a
  new child once; duplicates of the last unacked batch are possible and
  documented. The child owns its writer, re-emits definitions after its own
  rotations, and maps parent `res` ids to its file-local ids.

Cloudflare Workers cannot spawn processes and do not use the pipe writer.

### 5.9 Sidecar v2

`seg-<g>.meta.json` (`version: 2`): `generation`, `signal`, effective-time
min/max, `record_count`, `raw_bytes`, `compressed_bytes`,
`severity_range_counts`, the definitions table, `event_names` (omitted when
> 256 distinct), `trace_levels_seen`, and for the traces stream an optional
Bloom filter over `trace_id` (≤ 64 KiB, target 1% false positives).

## 6. Configurable trace levels

| Level | Behavior |
|---|---|
| `off` (default) | Spans are not stored; each is counted in `clio.spans.dropped{reason="off"}`. Trace context on logs is unaffected. |
| `summary` | Each completed span becomes one `span-summary-v1` line in the **traces** stream (own budget), so spans never consume log retention. |
| `sampled` | Completed spans are stored as `span-v1` per the sampling rule below. |
| `full` | All completed spans are stored. Optional export follows section 7.2. |

**Sampling rule (`sampled`).** Clio stores only completed spans, so the
decision is made when the span ends, with its final status and duration
known:

1. If the span arrived with `tracestate` `ot=th:<hex>` (OTel consistent
   probability sampling), keep it iff its randomness value `R` (the lower 56
   bits of the trace id, or `rv` from tracestate when present) is ≥ the
   **store-wide** threshold derived from `sample_ratio`; otherwise compute the
   same comparison directly. The rule is a pure function of trace id and
   ratio, so every process and language keeps or drops the same traces.
2. Otherwise, keep it if `keep_errors` and status is ERROR, or if duration ≥
   `slow_threshold_ms`. Such spans get attribute `clio.partial_trace=true`.
3. Per-service overrides may change the **mode** only; the ratio is
   store-wide, preserving consistency.

**Hard limits take precedence** over every keep rule: `max_spans_per_second`
per writer (token bucket) and the traces stream byte budget. Every drop is
counted by reason (`off`, `not_sampled`, `rate_limit`, `budget`,
`unsupported`).

**Policy reporting.** Each writer appends to `status/writer-<w>.json` (bounded
ring of 256 entries) the intervals `[from, to)` during which each
(service, mode, ratio) was in effect plus drop counters, and exports
`clio.trace.mode` and `clio.spans.dropped` metric points to the metrics
stream even when the level is `off`. Query output adds a `collection`
section: per service, the trace policy intervals overlapping the window, or
`unknown` when no writer status covers it.

Configuration is validated against the capability matrix of the running
version: a mode not shipped in that version (for example `sampled` in 0.2.0)
is rejected at load time.

## 7. OTLP boundary

### 7.1 Wire contract

`clio-otlp` implements OTLP/JSON by hand (protobuf behind an optional
`proto` feature using `prost`). Encoder/decoder rules, all covered by
fixtures generated from the pinned upstream protos with an independent
implementation:

- Field names lowerCamelCase on the wire; local snake_case.
- `KeyValue` lists ↔ local objects; duplicate keys on input ⇒ last wins and
  `dropped_attributes_count` + 1.
- `AnyValue` typed arms ↔ section 4.2.
- int64/uint64/fixed64 accepted as decimal strings or JSON integers on input,
  emitted as decimal strings; range-checked.
- Enums as integers on output; accept integers on input (names rejected).
- `traceId`/`spanId` hex on JSON; zero or wrong-length ids rejected.
- Unknown fields ignored and counted (`clio.ingest.unknown_fields`).

### 7.2 Export (crosses the L0 boundary deliberately)

`docs/architecture.md` promises that raw L0 data stays local. OTLP export is
therefore an **explicit policy exception**, disabled by default:

```json
{"export":{"enabled":false,"endpoint":null,"bearer_token_file":null,
  "signals":["logs"],"redact":true,"attribute_allowlist":null,
  "max_bytes_per_day":104857600}}
```

- Requires `enabled: true`, an `https://` endpoint (or loopback `http://`),
  and a token file if the endpoint requires auth.
- When `redact` is true (default), every string body, attribute, and exemplar
  `clio.evidence_ref` field passes through `redact_str` before encoding; an
  `attribute_allowlist`, when set, removes all other attributes.
- `max_bytes_per_day` counts encoded bytes **including retries**; on
  exhaustion export stops and counts.
- `clio query --output otlp-json` writes to stdout only (local, not egress).
  Because an `ExportLogsServiceRequest` cannot carry coverage, the CLI writes
  the Clio status object (`sources_tried`, `coverage`, `truncated`,
  `collection`) as one JSON line to **stderr** and exits `0` only when
  coverage is complete and not truncated, `3` when partial, `1` on failure.

### 7.3 Ingest and receiver

- `clio ingest --format otlp-json|ndjson [--stream …]` reads stdin or files
  through the writer protocol, applying limits, allowlists, and trace levels.
- Decision on open question 5: the receiver is a **separate opt-in binary**,
  `clio-receiver`, sharing the writer crate, so the `clio` CLI stays
  daemon-free. Limits: binds only to loopback addresses or a Unix socket
  (refuses others); accepts OTLP/HTTP JSON, and protobuf only when built with
  `proto` (otherwise `415`); `Content-Encoding: gzip` with compressed ≤ 4 MiB
  and decoded ≤ 16 MiB per request; ≤ 4 concurrent requests; responses use
  OTLP partial success (`rejectedLogRecords` etc.) for rejected items, `429`
  with `Retry-After` when the stream budget or rate limit is hit, `400` for
  undecodable payloads (non-retryable).

### 7.4 Sources

New read-only `otlp_file` source kind (Collector file exporter, JSON lines).
`sources-v2` adds it; `sources-v1` files remain accepted.

## 8. Query and aggregation engine

### 8.1 Filters

Existing flags are kept unchanged, including repeatable `--where key=value`
(field equality; on v2 records `key` resolves to `attributes.key`, and the v1
keys `service`, `code`, `id` resolve per section 9.2) and `--code`. New:

- `--event <name>`, `--trace-id <hex>`, `--attr k=v`, `--resource k=v`.
- `--filter <expr>` (a new flag; `--where` keeps its meaning):

  ```text
  expr  := or
  or    := and ("or" and)*
  and   := unary ("and" unary)*
  unary := "not" unary | "(" expr ")" | pred
  pred  := path op literal | "exists" path
  op    := "=" | "!=" | "<" | "<=" | ">" | ">=" | "=~" | "!~"
  path  := "body" | "severity" | "event_name" | "trace_id" | "span_id"
         | "attributes." key | "resource." key | "scope.name"
  ```

  Regexes use the `regex` crate (linear time). Expressions ≤ 4 KiB, ≤ 64
  predicates, compiled regex size capped. Resource and scope predicates are
  evaluated against definitions, not raw line bytes.

### 8.2 Performance without dropping matches

- **Segment pruning** by sidecar: time, severity ranges, definitions, event
  names, Bloom filter.
- **Byte prefilter only on proven negatives.** For literal predicates on body
  or attribute values the engine searches the raw line bytes for the needle;
  a line is skipped without parsing only if the line contains no `\` (so no
  JSON escapes could hide the needle) and the needle is absent. For
  case-insensitive `--contains` the search is ASCII-case-insensitive. Lines
  with `\` are always parsed.
- **Parallel scan** across files with `std::thread::scope`, `--jobs` default
  = available parallelism capped at 8, merged by effective time.
- **Early exit** for newest-first `--limit N`: stop only when the N-th result's
  time is greater than the maximum effective time of every input not yet
  scanned (sidecar max; active and sealed files are always scanned).

### 8.3 Aggregation

- Group by `attributes.*`, `resource.*`, `scope.name`, `severity`,
  `event_name`, optional time buckets; numeric summary = count, sum, min, max,
  exponential histogram (with `scale` and error bound in the output).
- **Memory is bounded by groups, not histograms**: `--max-groups` (default
  10 000) and `--max-key-bytes` (default 1 KiB per group key). Measurements
  for groups beyond the limit go to one `__overflow__` group; output reports
  `groups_truncated: true`.
- `--exact` keeps exact percentiles with a sample cap (default 1 M values)
  and reports truncation.
- `--emit-metrics` refuses to emit when the result is truncated, when coverage
  is not complete, or for incomplete intervals (section 4.6.2).
- `clio metrics` queries the metrics stream with the merge rules in 4.6.1.

### 8.4 Output contract

JSON output gains `"clio_output": 2` and the `resources`/`collection`
sections. Consumers in other repositories (agent skills, scripts) must be
updated in the same release; there is no v1 output shim before 1.0.

## 9. Compatibility and migration

### 9.1 Line classification (mixed files)

Applied in order to each line:

1. Object with `clio_def` whose value is a known definition kind **and**
   without `ts_ms` ⇒ definition.
2. Object with all of `ts_ms`, `level`, `service`, `msg` (the v1 required
   set) ⇒ `record-v1`, regardless of any extra keys (v1 allows additional
   properties).
3. Object with `observed_time_unix_nano` ⇒ `record-v2`.
4. Otherwise ⇒ invalid line, counted, skipped.

### 9.2 `record-v1` → `record-v2`

| v1 | v2 |
|---|---|
| `ts_ms` | `time_unix_nano = observed_time_unix_nano = ts_ms × 10^6` (checked; overflow ⇒ record rejected and counted) |
| `level` | `severity_number` 1/5/9/13/17/21 and `severity_text` = original string |
| `service` | resource `service.name` (synthetic definition per distinct service) |
| `msg` | `body` |
| `id` | attribute `clio.v1.id` (**not** `log.record.uid`: v1 ids carry no uniqueness guarantee) |
| `code` | attribute `clio.v1.code` |
| `trace_id` | `trace_id` if 32 hex and non-zero, else attribute `clio.v1.trace_id` |
| `fields.*` | `attributes.*`; if a key equals one of the `clio.v1.*` names above, the field value wins and the mapped value is dropped and counted |

### 9.3 Deduplication

Multi-source fan-out currently collapses records on (ms, service, message),
which merges distinct records. v2 deduplicates fan-out results only on
(`effective time`, `service.name`, `body`, `trace_id`, `span_id`,
`severity_number`) and reports `deduplicated: <n>`; `--no-dedupe` disables it.
Clio never treats `clio.v1.id` or any non-guaranteed id as a dedup key.

### 9.4 Contracts

`event-v1`, `verdict-v1`, `evidence-ref-v1` unchanged. `record-v1` remains a
read-only legacy contract; its removal requires a release note after known
external writers migrate and retention expires.

## 10. SDKs, packages, and release

### 10.1 Packages

One lockstep version across all packages.

| Ecosystem | SDK | CLI distribution |
|---|---|---|
| crates.io | `clio-core`, `clio-otlp`, `clio-fs`, `clio-sources`, `clio-transport` | `clio-cli` (`cargo install clio-cli`, binary `clio`); `clio-receiver` |
| npm | `@dravengarden/clio-core` (built ESM + `.d.ts`, zero deps, portable: Workers, Node 22+, Bun) and `@dravengarden/clio-core/node` (Node-only pipe adapter, version-checked) | `@dravengarden/clio` (native binary via per-platform optional dependencies) |
| PyPI | `clio-sdk` (import `clio_sdk`, pure Python ≥ 3.10, zero deps) | `clio-cli` (platform wheels with the binary) |
| Go | module `github.com/dravengarden/clio/go`, package `github.com/dravengarden/clio/go/clio` (stdlib only) | GitHub Release archives |

Decision on open question 6: the native CLI is always a **separate** package;
SDK installs stay portable. CLI targets: `x86_64-unknown-linux-musl`,
`aarch64-unknown-linux-musl`, `aarch64-apple-darwin`; other platforms use the
SDKs and fail clearly when the pipe adapter cannot find a binary.

### 10.2 SDK surface (all languages unless noted)

- Types and validators for `record-v2`, `metric-v1`, `span-v1`,
  `span-summary-v1`, `event-v1`, `verdict-v1`, `evidence-ref-v1`; the typed
  value codec (4.2) and lossless line parser.
- Redaction, `sanitize_event`, `EpisodeBudget`, the 4 KiB payload guard.
- Event transports: HTTP (all), Unix socket (Rust/Go/Python), Service Binding
  (TS). **Every network transport requires an explicit endpoint**; the
  current TS default of an internal URL is removed. The Service Binding
  adapter accepts only a binding object, never a plain `fetch`.
- D1 rotate helper (TS).
- Local writer per section 5 (Rust/Go/Python); pipe adapter (TS on Node).
- Metric instruments (counter, up-down counter, gauge, exponential
  histogram) honoring allowlists, cardinality limits, and exactly-once
  emission.
- Span helper (`start`/`end`) honoring trace levels; only levels in the
  release's capability matrix are accepted.
- OTLP/JSON mapping per section 7.1.

### 10.3 Parity and conformance

`contracts/fixtures/` holds valid and invalid documents for every contract,
v1→v2 mappings, typed-value edge cases (4.2/4.3), event projection, OTLP/JSON
wire vectors generated from the pinned upstream protos by an independent
implementation, exponential-histogram vectors (negative and zero buckets,
absent `sum`/`min`/`max`, downscaling, merge), and sampling vectors (trace
id + ratio → decision). Every SDK's test suite runs all of them.

### 10.4 Release integrity

- **Name control first.** Before the first tag, confirm ownership or claim
  every normalized name: crates `clio-core`, `clio-otlp`, `clio-fs`,
  `clio-sources`, `clio-transport`, `clio-cli`, `clio-receiver`; npm scope
  `@dravengarden` and packages `clio-core`, `clio`, and each platform
  package; PyPI `clio-sdk`, `clio-cli`. An availability check is not
  ownership; the release runbook records the owner of each.
- **Trusted publishing bootstrap.** Configure crates.io, npm, and PyPI
  trusted publishers (repository, workflow file, environment `release`) and
  document each registry's first-publish procedure (pending publisher on
  PyPI; initial manual publish where a registry requires one).
- **Cargo.** Internal dependencies declare `version = "=X.Y.Z"` alongside
  `path`; publishing follows dependency order (`clio-core` → `clio-otlp` →
  `clio-fs` → `clio-sources` → `clio-transport` → `clio-cli`,
  `clio-receiver`); `cargo install clio-cli --version X.Y.Z` is tested from an
  empty directory after publication.
- **Go.** The release script creates both `vX.Y.Z` and `go/vX.Y.Z` at the same
  commit and verifies them; a clean consumer module runs
  `go get github.com/dravengarden/clio/go@vX.Y.Z` and imports
  `github.com/dravengarden/clio/go/clio`. A future major version ≥ 2 moves the
  module path to `…/go/v2`.
- **Byte binding.** Release artifacts (CLI archives, npm tarballs, wheels,
  `.crate` files) are built and tested locally, and their SHA-256 digests are
  recorded in `SHA256SUMS` attached to the GitHub Release created from the
  protected tag. Each OIDC publish job downloads the exact artifacts, verifies
  them against `SHA256SUMS` and the tag commit, and publishes those bytes
  For crates, which the registry always builds from a `cargo publish`
  upload, the job runs `cargo package` with the pinned toolchain at the tag
  commit, requires the `.crate` digest to equal the one in `SHA256SUMS`
  (packaging is deterministic for identical source and toolchain), publishes,
  then compares the registry index `cksum` with the same digest.
- **Partial failure.** Publish jobs are idempotent: before publishing, each
  checks whether the version exists; if it exists with the same digest it
  succeeds, if with a different digest it fails loudly. A failed registry is
  retried alone; versions are never reused with different bytes.
- **Capability matrix.** Each release's notes and website state which
  contract versions, trace levels, metric types, and platforms are supported.
  0.2.0 ships trace levels `off` and `summary` only.

## 11. Repository standard

Modelled on the heimdall repository:

- Root: `README.md`, `AGENTS.md`, `CHANGELOG.md` (curated; mandatory
  Highlights and Known limitations), `CONTRIBUTING.md`, `SECURITY.md`,
  `ROADMAP.md`, `LICENSE` (MIT).
- `docs/`: `INDEX.md`, `product-contract.md` (normative), `architecture.md`,
  `segment-format.md`, `otel-mapping.md`, `query-language.md`, `install.md`,
  `releasing.md`, `runbook.md`, `cloudflare-guide.md`.
- `skills/clio/`: canonical agent skill.
- `.github/`: issue/PR templates, Dependabot, `ci.yml` (all language gates,
  `cargo deny`, `actionlint`, `shellcheck`), `docs-pages.yml`,
  `publish-{cargo,npm,pypi}.yml`; actions pinned by SHA.
- `packaging/` and `tests/{package,npm,pypi,cargo,go,site}/` acceptance
  scripts that install each final artifact (including built JS and `.d.ts`
  from the npm tarball) and scan it for private strings and build paths.

## 12. Website

Static site in `site/`, GitHub Pages (`https://dravengarden.github.io/clio/`),
no build step, structure as in heimdall: hero ("OTel-native, local-first
logs, metrics, and traces"), L0–L3 cost tiers as the central visual,
per-ecosystem quick start tabs, CLI showcase, zero-SPOF source diagram, trace
level table, the release capability matrix, docs pages, JSON Schemas under
`/schemas/`. A new Clio mark is offered to the owner as several HTML-rendered
options before adoption.

## 13. Benchmark gates

`just bench` runs a reproducible harness (fixed seed, recorded machine, rustc,
and settings) on a synthetic corpus; a private real corpus may be run locally
but is never committed.

- **Equal-work comparison.** v1 and v2 runs both end after maintenance has
  compressed everything and all files are synced; time includes maintenance.
- **Bytes:** total on-disk bytes of every file class, plus peak raw backlog.
- **Scenarios:** steady logs; resource churn (new service every 100 records);
  high group cardinality; overlapping segments from 4 writers; a metrics
  stream; histogram accuracy against exact quantiles.
- **Gates vs. v1:** total bytes ≤ +5%; write+maintain throughput ≥ −10%;
  query p50/p99 latency ≤ +10%; agg throughput ≥ −10%; agg peak memory
  bounded by `--max-groups`, independent of record count; histogram quantile
  error within the reported bound.
- If the byte gate fails, the fallback is a short-key profile of the same
  fields, decided by measurement.

## 14. Phases

1. **Storage and contracts:** writer/maintainer/reader protocols (5.x) with
   crash-injection tests, migration command, `record-v2`, typed values,
   definitions, sidecar v2, event payload guard and transport endpoint fix,
   `--filter`, bounded agg, benchmark gate; trace levels `off`/`summary`.
2. **OTLP and metrics:** `clio-otlp`, ingest, `clio-receiver`, export policy,
   `otlp_file` source, `metric-v1` with merge/exactly-once, `clio metrics`.
3. **SDKs and packaging:** Python SDK, TS build and pipe adapter, Go writer,
   parity suite, CLI packages, release tooling, CI.
4. **Repository standard, website, first public release 0.2.0.**
5. **Traces `sampled`:** span storage, sampling vectors, `clio trace show`,
   Bloom filter. `full`, export of spans, and tail sampling on demand.

## Appendix A. Resolved open questions

1. `time_unix_nano` and all 64-bit integers: JSON integers, lossless readers
   required (4.2, 4.3).
2. Definition ids: file-local counters (4.5).
3. Network filesystems: refused for writes (5.7).
4. Span summaries: traces stream with its own budget (6).
5. OTLP receiver: separate `clio-receiver` binary (7.3).
6. CLI packages: always separate from SDK packages (10.1).

## Appendix B. Review round 1 resolution

| Finding | Resolution |
|---|---|
| Concurrent maintainers overwrite segments | Generation-derived names; single maintainer lock (5.1, 5.3) |
| No crash-safe commit point | Meta rename is the commit; idempotent recovery (5.3) |
| Lock must cover the append handle | Lock taken on the creating descriptor before publication; mutex; fork rules (5.2) |
| Live v1 writers | No automatic sealing; explicit migrate command (5.5) |
| Readers miss/double count | Single representation per generation; held descriptors; retry (5.4) |
| Sidecar path escape | No paths in sidecars; strict name regex (5.1) |
| Disk not bounded between runs | All file classes counted; drop-with-counter; maintenance ownership (5.6) |
| Pipe writer delivery | Handshake, acks, bounded queue, at-least-once (5.8) |
| AnyValue not reconstructible | Typed JSON values (4.2) |
| Resource schema identity | Definitions keep schema URLs, scope attributes, dropped counts, presence (4.5) |
| Resource id hash/collision | File-local counters; resolved output dictionary (4.5) |
| Field elision | Mandatory observed time; verbatim severity text; effective timestamp (4.4) |
| JS integers beyond two fields | Lossless tokenizer for all integers (4.3) |
| Metric round-trip | Clio vs. imported profiles; flags; int/double; Summary rejected (4.6) |
| Delta double counting | Aligned intervals, emitter checkpoints, reader dedup (4.6.2) |
| Legacy ids as dedup keys | `clio.v1.*` namespace; no dedup on them; fan-out dedup redefined (9.2, 9.3) |
| Overflow bound | Bound stated as limit + 1, per writer/metric/interval; upload caps (4.6.3) |
| Head sampling vs. later errors | Decision at span end; consistent rule; partial marker (6) |
| Summaries evict logs | Summaries in traces stream; hard limits precede keep rules (6) |
| Export crosses L0 | Explicit, disabled-by-default export policy with redaction and egress budget (7.2) |
| Agg memory | Group and key caps with overflow group (8.3) |
| Histogram example | Example removed; accuracy bound defined; vectors required (4.6.4, 10.3) |
| Trace context per signal | Separate mappings; span/link trace_state and flags (4.7) |
| Trace coverage for empty intervals | Writer status intervals and `collection` output (6) |
| OTLP/JSON wire contract | Wire rules and pinned fixtures (7.1, 2) |
| OTLP output hides coverage | Status on stderr and exit codes (7.2) |
| Receiver resources | Separate binary with limits and response semantics (7.3) |
| Prefilter/early exit | Proven-negative prefilter; safe early exit (8.2) |
| `--where` conflict | `--where` kept; new `--filter` (8.1) |
| v1/v2 misclassification | Ordered classification; checked conversion; non-zero ids (9.1, 9.2) |
| Event projection loses data | Full projection table and fixture (4.8) |
| 4 KiB ceiling unenforced | Payload guard in every transport (4.8) |
| Benchmark loopholes | Equal-work comparison and scenario list (13) |
| Cargo publishability | Versioned path deps and publish order (10.4) |
| Name ownership and bootstrap | Ownership and trusted-publisher bootstrap steps (10.4) |
| CLI vs. SDK packages | Separate packages; Node-only pipe adapter (10.1) |
| TS internal default endpoint | Explicit endpoint required (10.2) |
| Go tags and import path | Dual tags, import test, path documented (10.4) |
| OIDC byte binding | `SHA256SUMS` binding and idempotent publish (10.4) |
| Release advertises unshipped traces | Capability matrix; load-time rejection (6, 10.4) |
