# Clio v2: OTel-native, local-first observability core

Status: **Draft, revision 3** (revised after design review rounds 1 and 2;
see Appendices B and C). Nothing here is implemented yet.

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
  section 2 table and in 4.5–4.7, including resource and scope schema URLs,
  attributes, metric metadata, exemplars, and dropped counts.
- Two distinct input failure classes, never mixed:
  - **Unknown fields** inside an otherwise valid message are ignored, as
    proto3 JSON parsing requires, and counted in
    `clio.ingest.unknown_fields{signal}`. The item is stored.
  - **Unsupported or malformed items** (an OTLP Summary point, a duplicate
    attribute key, an invalid id, a value outside a hard cap) are rejected
    whole, counted in `clio.ingest.rejected{signal,reason}`, and reported
    through OTLP partial success (7.3). They are never coerced or truncated.
- Policy limits on **Clio-originated** data (attribute, event, link limits)
  are applied before storage and recorded in the corresponding
  `dropped_*_count` field, as OTel SDK limits do. Imported data that exceeds a
  hard cap is rejected, not truncated, because OTLP offers no dropped counter
  for every capped field (for example exemplars).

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
integers unsolved.

The TS SDK therefore exposes two representations:

- **Typed** (`ClioValue`): `{int: bigint} | {double: number} | {string} |
  {bool} | {bytes: Uint8Array} | {array: ClioValue[]} | {kvlist:
  [string, ClioValue][]} | null`. `parseLine(text, {typed: true})` uses a
  structural JSON tokenizer (no regex extraction, no `JSON.parse` on numeric
  text) and returns this form; `encodeLine()` accepts it and reproduces the
  input byte-for-byte for canonical lines, including `1` vs `1.0` and `-0.0`.
- **Plain** (default for convenience): JavaScript values, with integers
  outside the safe range returned as `bigint`. Plain mode does not preserve
  int-vs-double for small values and is documented as lossy for re-encoding.

Writers accept `bigint` for any integer field and **throw** when given a
`number` that is not a safe integer for an integer field, so precision can
never be lost silently before encoding. Conformance fixtures include
`2^53−1`, `2^53`, `2^53+1`, `2^63−1`, `−2^63`, `2^64−1` (unsigned fields),
and parse → modify → encode round trips for `1`, `1.0`, and `-0.0`.

### 4.4 `record-v2`: a flattened OTel LogRecord

```json
{"time_unix_nano":1796028773002000000,"observed_time_unix_nano":1796028773002104000,"received_unix_nano":1796028773002104000,"severity_number":17,"severity_text":"ERROR","body":"upstream timeout","attributes":{"http.request.method":"GET","retry.count":3,"backoff.ratio":1.5},"trace_id":"5b8efff798038103d269b633813fc60c","span_id":"eee19b7ec3c1b174","flags":1,"res":2}
```

| Field | Required | Notes |
|---|---|---|
| `time_unix_nano` | no | Source event time; omitted when unknown (OTLP 0). Never invented. |
| `observed_time_unix_nano` | no | Source observed time; omitted when the source did not provide it. Never invented, never elided when provided. |
| `received_unix_nano` | **yes** | Clio extension: when this writer received the record. Local only; never exported. |
| `severity_number` | no | 0–24; omitted when unspecified. |
| `severity_text` | no | Stored verbatim whenever the source provided it. |
| `body` | no | Typed value (4.2). |
| `attributes` | no | Typed values; flat dotted keys. |
| `dropped_attributes_count` | no | |
| `trace_id` / `span_id` | no | 32 / 16 lowercase hex, **non-zero**; `span_id` requires `trace_id`. |
| `flags` | no | Full 32-bit value preserved (bits 8–31 must be 0 on write; preserved on read). |
| `event_name` | no | Non-empty when present. |
| `res` | no | File-local definition id (4.5); absent means "no resource/scope". |

- **Effective timestamp** (indexing, ordering, pruning, retention) = the
  first non-zero of `time_unix_nano`, `observed_time_unix_nano`,
  `received_unix_nano`. Because `received_unix_nano` is mandatory and set by
  the writer, a v2 record is never indexed at epoch zero. (Legacy v1 records
  with `ts_ms = 0` keep effective time 0 and are retained until their
  segment ages out by its sidecar maximum.)
- OTLP export emits `time_unix_nano` and `observed_time_unix_nano` exactly as
  stored (0 when absent), so imported timestamps round-trip unchanged.
- `--level` filters and display operate on `severity_number`; records with
  only `severity_text` match no level filter but remain queryable.
- Unknown top-level keys: rejected by validators, ignored by readers.

### 4.5 Resource and scope definitions (file-local)

Decision on open question 2: **file-local integer ids**, not content hashes.
Each active file has exactly one owning writer (section 5), so a per-file
counter is collision-free and cheaper than hashing.

```json
{"clio_def":"res","id":2,"resource":{"attributes":{"service.name":"api","host.name":"node-1"},"dropped_attributes_count":0},"resource_schema_url":"https://opentelemetry.io/schemas/1.30.0","scope":{"name":"api.http","version":"1.4.0","attributes":{},"dropped_attributes_count":0},"scope_schema_url":""}
```

- `resource` and `scope` are the OTLP submessages and may each be **absent**,
  which is distinct from present-but-empty. `resource_schema_url` and
  `scope_schema_url` are stored **beside** them, independent of submessage
  presence, because OTLP carries them on the enclosing `ResourceLogs` /
  `ScopeLogs` (and their metrics/traces equivalents). Fixtures cover a URL
  with an absent submessage in both positions.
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
  `resources` dictionary keyed by `<generation>:<id>`, and every returned
  record references that key, so extracted records remain self-describing.

Trade-off kept: `rg <service> active-*.jsonl` no longer finds records by
service; the CLI is the supported resource filter.

### 4.6 `metric-v1`

One line per data point. Two profiles share one schema:

- **Clio-generated** points (SDK instruments, `clio agg --emit-metrics`) are
  always `sum` (delta), `gauge`, or `exp_histogram` (delta), and are written
  only as committed interval batches (4.6.2).
- **Imported** points additionally allow `sum` with cumulative temporality,
  explicit-bucket `histogram`, and `exp_histogram` with either temporality.
  OTLP **Summary** is rejected with a counted reason.

Common fields: `name`, `description`, `unit`, `metadata` (the OTLP
`Metric.metadata` key-values, typed), `type`, `temporality`
(`delta`/`cumulative`; absent for `gauge`), `start_time_unix_nano` (absent if
the source omitted it), `time_unix_nano`, `attributes`, `flags` (bit 0 = no
recorded value), `res`, `exemplars`, `received_unix_nano`, and for
Clio-generated points only `emitter` and `interval_id`.

| `type` | Fields |
|---|---|
| `sum` | `value` (typed int or double), `is_monotonic` |
| `gauge` | `value` |
| `histogram` | `count`, `sum?`, `min?`, `max?`, `bucket_counts`, `explicit_bounds` |
| `exp_histogram` | `count`, `sum?`, `min?`, `max?`, `scale`, `zero_count`, `zero_threshold`, `positive{offset,bucket_counts}`, `negative{offset,bucket_counts}` |

`?` fields are omitted when absent; absent is distinct from `0`.

Exemplars: `time_unix_nano`, `value` (typed), optional `trace_id`/`span_id`,
`filtered_attributes`. Clio-generated points keep at most
`max_exemplars_per_point` (default 1, max 4), each ≤ 1 KiB encoded; a
`clio.evidence_ref` attribute holds an `evidence-ref-v1` object passed
through the event sanitizer. Imported points keep every exemplar up to a hard
cap of 64 per point and 16 KiB encoded; a point above the cap is rejected
whole (4.1).

#### 4.6.1 Merge and conversion semantics

**Series identity** = (`name`, `unit`, `type`, `temporality`, `is_monotonic`
for sums, resolved resource and scope including schema URLs, `attributes`).
Imported points are never deduplicated: two valid observations of one series
in the same window are both kept. OTLP intervals are start-exclusive,
end-inclusive `(start, time]`; Clio preserves imported timestamps exactly.

- **Delta `sum`:** add values of points whose intervals do not overlap.
  Overlapping delta intervals of one series are reported as `overlap` and
  summed only with `--allow-overlap`.
- **Delta `exp_histogram`:** compute the combined bucket index span of both
  inputs at the lower of the two scales **before allocating**; while the span
  of either sign exceeds `MaxSize` (160), decrement the scale and recompute.
  Then align offsets and add counts. Merging requires equal
  `zero_threshold`, otherwise the inputs stay separate and are reported as
  `incompatible`. `sum` adds only if both present; `min`/`max` combine only
  if both present.
- **Explicit `histogram`:** merged only when `explicit_bounds` are identical;
  otherwise reported as `incompatible` (no re-bucketing).
- **Cumulative → delta** (query time, per series, ordered by time): a point
  converts only against a valid predecessor with the same
  `start_time_unix_nano`. A changed start time is a reset: the point's own
  value becomes the delta of `(start, time]`. A gap (predecessor missing from
  the scanned window) yields no delta for that interval and is reported as
  `gap`.
  - monotonic `sum`: a decrease with the same start time is a reset (as
    above) and is counted as `reset_inferred`;
  - non-monotonic `sum` (up-down counter): delta = current − previous, which
    may be negative; decreases are never resets;
  - cumulative histograms: `count`, `sum`, and bucket counts are differenced;
    `min`/`max` are **omitted** from converted deltas because interval
    extrema cannot be recovered.
- **`gauge`:** never added. Window queries return `last` by default, or
  `min`/`max`/`avg` on request.
- Points with the no-recorded-value flag contribute nothing and are counted.

#### 4.6.2 Exactly-once emission for Clio-generated metrics

- Interval boundaries are aligned: interval `k` covers `[k·I, (k+1)·I)` for
  the emitter's interval width `I`; emitted points carry
  `start_time_unix_nano = k·I` and `time_unix_nano = (k+1)·I`.
- An **emitter** is `(emitter_id, job definition hash, I)`; the job
  definition hash covers the query, grouping, and metric names. One emitter
  runs at a time: it holds `flock` on `metrics/emitters/<emitter>.lock`.
- Each interval is committed as **one batch file**
  `metrics/batch-<emitter>-<k>.jsonl`: write to `.tmp`, `fdatasync`, publish
  with a no-replace rename (5.2), `fsync` the directory. The existence of the
  committed batch **is** the checkpoint; there is no separate checkpoint file
  that could become durable before the data.
- Per-series uniqueness within a batch (one point per series per interval) is
  enforced by the emitter; readers reject a batch that violates it.
- **Contiguous progress, not a high-water mark:** within a lookback horizon
  (default 24 h), the emitter lists committed batches and processes every
  missing complete interval, oldest first. An interval is complete when
  `(k+1)·I ≤ now − lateness` (default 2 m) and its source query coverage is
  complete and not truncated. Intervals that cannot complete within the
  horizon are recorded once as `gap` points in `clio.metrics.emitter_gaps`.
- **Late data:** records whose effective time falls in an already-committed
  interval are not re-emitted; they are counted per emitter in
  `clio.metrics.late_records`.
- Batch files are compressed and retained like other generations (their
  generation id is `<emitter>-<k>`).

#### 4.6.3 Cardinality

Per writer, per metric, per collection interval, the limit
`max_points_per_metric` (default 2000, matching the OTel default) counts
**all** points including overflow: at most `max_points_per_metric − 1`
distinct ordinary attribute sets, and further measurements go to one overflow
series with attributes exactly `{"otel.metric.overflow": true}`. A limit of 1
means every measurement goes to the overflow series. Nothing is double counted
or dropped. Attributes not on a metric's allowlist are removed before series
selection and counted. Any cloud upload step must enforce its own aggregate
series and byte caps across writers; that step is outside the local store.

#### 4.6.4 Accuracy

Clio-generated exponential histograms start at `MaxScale=20`, `MaxSize=160`
and downscale as needed. For a quantile `q` of `count` observations, the
estimator finds the bucket containing rank `⌈q·count⌉` (negative buckets,
then the zero bucket, then positive buckets, in value order) and returns:

- for a non-zero bucket `(lo, hi]`, the harmonic midpoint
  `2·lo·hi / (lo + hi)` (sign-adjusted for negative buckets), whose maximum
  relative error is `(base − 1)/(base + 1)` with `base = 2^(2^−scale)`;
- for the zero bucket, `0`, with absolute error ≤ `zero_threshold`;
- the result is clamped to `[min, max]` when both are present.

Every agg/metrics output reports `scale`, the relative bound, and
`zero_threshold`.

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

### 5.1 Layout and names

```text
<store>/
  logs/      policy.json  maintain.lock  budget.ledger
             active-<w>-<n>.jsonl             # owned by live writer <w>
             sealed-<w>-<n>.jsonl             # immutable, awaiting compression
             seg-<w>-<n>.jsonl.zst            # immutable, compressed
             seg-<w>-<n>.meta.json            # commit marker + sidecar
             status/writer-<w>.json           # heartbeat, policy intervals, counters
             torn/<w>-<n>.jsonl               # bounded torn-line evidence
  metrics/   (same) + batch-<emitter>-<k>.jsonl + emitters/
  traces/    (same; created only when the trace level is not `off`)
```

- `<w>` = writer id, 32 lowercase hex (128 random bits); `<n>` = per-writer
  generation number, 10-digit zero-padded decimal, contiguous from 1.
  **Generation id `<w>-<n>`** names every file of that generation in every
  state (active, sealed, segment), so a path never changes meaning and the
  maintainer never needs to infer a number.
- 128-bit random writer ids make collisions negligible; in addition every
  publication into a final name is **no-replace** (`renameat2(...,
  RENAME_NOREPLACE)` on Linux, `renamex_np(..., RENAME_EXCL)` on macOS); on
  `EEXIST` the writer discards the id and starts over with a new one.
- All names are validated against
  `^(active|sealed|seg)-[0-9a-f]{32}-[0-9]{10}\.(jsonl|jsonl\.zst|meta\.json)$`
  (and the batch/status/torn patterns) before any operation; everything else
  is ignored and never modified or deleted.
- **Safe file operations.** Every open is directory-relative (`openat` on the
  stream directory descriptor) with `O_NOFOLLOW`; after open, `fstat` must
  report a regular file owned by the store's owner uid. Symlinks and other
  types are skipped and counted. Destructive steps (truncate, rename, unlink)
  operate only on entries validated this way.

### 5.2 Writer lifecycle

1. **Open generation `n`.** Create `active-<w>-<n>.jsonl.new` with
   `openat(O_CREAT|O_EXCL|O_WRONLY|O_APPEND|O_CLOEXEC|O_NOFOLLOW)`; take
   `flock(LOCK_EX)` on that descriptor; publish it with a no-replace rename to
   `active-<w>-<n>.jsonl`. The lock lives on the inode, so the published file
   is locked from the moment it is visible.
2. **Append.** Appends, flush ticks, sealing, and close are serialized by one
   writer mutex. Records larger than `max_record_bytes` (default 64 KiB) are
   rejected and counted. Definitions needed by a new file are re-emitted.
3. **Seal.** Under the mutex: flush the buffer; `fdatasync` (policy
   `durability`: `none`/`seal`/`every_flush`, default `seal`); no-replace
   rename `active-<w>-<n>.jsonl` → `sealed-<w>-<n>.jsonl`; `fsync` the
   directory; close the descriptor (releasing the lock). Then open generation
   `n+1`. No writable handle to a sealed file survives the seal.
4. **Triggers.** Size (`segment_bytes`), age at the next append, and a flush
   tick (default 1 s) so idle writers rotate.
5. **Heartbeat.** Every 10 s the writer rewrites `status/writer-<w>.json`
   (temp + rename, ≤ 64 KiB) with `last_heartbeat`, current generation,
   policy intervals, and counters.
6. **Fork.** A writer must not be used across `fork()`. Python and Node SDKs
   register an after-fork handler in the child that closes the inherited
   descriptor **without** unlocking (the parent's shared lock is unaffected)
   and discards the buffer; Go has no `fork` without `exec`; the Rust crate
   documents the rule and checks the pid on every append, refusing writes in
   a child. Descriptors are `O_CLOEXEC` for `fork`+`exec`.
7. **Close.** Seal, then write a final heartbeat marked `closed`.

### 5.3 Maintainer protocol

Exactly one maintainer runs per stream at a time: it takes
`flock(LOCK_EX|LOCK_NB)` on `maintain.lock` and exits as a no-op if the lock
is held. Any SDK that compresses must take the same lock and follow the same
steps. Each step is idempotent.

1. **Recover committed state.** Delete validated `*.tmp` files. For each
   generation `g` with a `seg-<g>.meta.json`:
   - if `seg-<g>.jsonl.zst` is missing, or its length or content hash
     (`blake3` recorded in the meta) does not match: delete the meta (the
     sealed file is still present, because it is deleted only after a
     verified commit — step 3);
   - else if `sealed-<g>.jsonl` still exists: delete it.
   A `seg-<g>.jsonl.zst` without meta is deleted (its sealed file still
   exists).
2. **Orphans.** For each validated `active-<g>.jsonl`: open it with
   `O_NOFOLLOW`, try `flock(LOCK_EX|LOCK_NB)`. On success, **re-verify** that
   the descriptor still is the directory entry (`fstat(fd).st_ino/st_dev ==
   fstatat(dirfd, name, AT_SYMLINK_NOFOLLOW)`); if not, close and skip (the
   owner sealed it in between and `<g>` is no longer active). If it is: copy a
   trailing partial line (≤ 64 KiB) to `torn/<g>.jsonl`, truncate it away,
   `fdatasync`, no-replace rename to `sealed-<g>.jsonl`, `fsync` the
   directory. Because the generation is in the name and never reused, the
   rename can only ever move that exact dead generation.
3. **Compress** each `sealed-<g>.jsonl`:
   1. write `seg-<g>.jsonl.zst.tmp`, `fdatasync`, no-replace rename to
      `seg-<g>.jsonl.zst`, `fsync` the directory — the payload name is now
      durable;
   2. write `seg-<g>.meta.json.tmp` (including payload length and `blake3`),
      `fdatasync`, no-replace rename to `seg-<g>.meta.json`, `fsync` the
      directory — **the meta rename is the commit point**;
   3. re-open the committed payload, verify length and hash against the meta,
      then unlink `sealed-<g>.jsonl` and `fsync` the directory.
4. **Retain** (5.6), deleting meta first and payload second, each followed by
   a directory `fsync`.
5. **Housekeeping.** Delete `status/writer-<w>.json` of writers that are
   closed or whose last heartbeat is older than the longest stream retention
   and which own no remaining files; keep at most 64 `torn/` files (oldest
   deleted first); delete `.new` files older than 1 h that are lockable.

### 5.4 Reader protocol

1. **Catalogue.** List the directory and build a map generation → best
   representation (committed segment if its meta exists, else sealed, else
   active). Per writer, generation numbers must be contiguous from the
   oldest retained one; a hole not explained by retention marks coverage
   `partial` with reason `missing_generation`.
2. **Lazy, bounded opening.** Files are opened in effective-time order with
   at most `2 × --jobs` descriptors pinned at once. When opening a
   generation, if its chosen representation is gone, re-resolve that
   generation (active → sealed → segment). A generation that no longer
   exists and overlapped the window marks coverage `partial`
   (`pruned_during_scan`).
3. **Scan boundary.** After the scan the reader lists again; generations that
   appeared in the second listing and overlap the window are scanned too.
   Output reports `scan_started_at`; records appended after it may or may
   not be included.
4. Active files: record the length at open and read only up to the last
   newline before it.
5. Reader-pinned unlinked files still consume space; the budget therefore
   also checks physical free space (5.6).

### 5.5 Migration from v1 writers

Legacy writers (Rust `LogFsStore` 0.1, which self-rotates, and Go
`AppendWriter`) use the shared root `active.jsonl` without locks, and a v1
crash can leave `.rotating-*` staging files. v2 handles them conservatively:

- v2 readers read the legacy layout (`active.jsonl`, `.rotating-*`, `seg-*`
  with v1 sidecars) as part of the `logs` stream. v1 sidecars are loaded with
  the 5.1 safe-open rules, and the payload name is **derived** from the
  validated sidecar file name, never taken from `meta.file`.
- v2 maintainers never rename, truncate, or rotate legacy files; they only
  prune legacy segments by retention (deleting the derived payload only).
- `clio migrate --seal-legacy <store>` is the only operation that converts
  legacy files. It requires that no process holds any legacy file open
  (checked via `/proc/*/fd` on Linux and `lsof` on macOS; it refuses if the
  check is impossible), then inventories `active.jsonl`, `.rotating-*`, and
  payloads without sidecars, converts each into a v2 sealed generation of a
  dedicated migration writer id, and records an idempotent migration journal
  in `status/migration.json`. Copies that cannot be classified are moved to
  `torn/` and reported.
- The v1 code paths in this repository are replaced, not kept. Phase 1 also
  fixes the v1 sidecar path trust in the current code.

### 5.6 Disk budget and backpressure

- `max_bytes` per stream counts every file class: active, `.new`, sealed,
  temporaries, segments, sidecars, batches, `status/`, `torn/`.
- **Reservation ledger.** Writers admit bytes from reservations, not from a
  cached gauge. `budget.ledger` (guarded by `flock`) records the stream's
  committed usage and each live writer's outstanding reservation. A writer
  reserves chunks of `reserve_chunk` (default 1 MiB) before appending and
  returns unused bytes at seal. The worst-case overshoot is therefore bounded
  by the reservations already granted, all of which are counted. The
  maintainer reconciles the ledger with actual file sizes on each run and
  reclaims reservations of dead writers.
- **Compression workspace.** Before compressing a sealed file of size `s`, the
  maintainer reserves `zstd_bound(s) + 64 KiB` (incompressible worst case plus
  sidecar); if unavailable it prunes oldest committed segments first.
- **Physical free space.** Independently, writers refuse admission and the
  maintainer refuses compression when `statvfs` free space is below
  `min_free_bytes` (default 256 MiB), which also covers space held by
  reader-pinned unlinked files.
- When admission fails, new records are **dropped and counted**
  (`clio.records.dropped{reason="budget"|"free_space"|"record_too_large"}`);
  application threads never block on logging by default
  (`on_full: drop|block`, default `drop`).
- Who runs maintenance: the Rust in-process writer runs it in a background
  thread every `maintain_interval` (default 60 s). Other SDKs rely on
  `clio maintain` scheduled by the packaged systemd timer / launchd agent, or
  on the pipe writer whose child is the Rust engine. `clio doctor` reports
  streams whose oldest sealed file is older than 3× the interval.

### 5.7 Filesystems

`flock`, no-replace rename, and directory `fsync` semantics are trusted only
on an **allowlist** of tested local filesystems: ext4, xfs, btrfs, zfs,
f2fs, and tmpfs on Linux; apfs on macOS. Any other filesystem (including
NFS, SMB/CIFS, FUSE, 9P, CephFS) is refused for writes with
`unsupported_filesystem` unless `allow_unverified_fs: true` is set. Reads are
always allowed.

### 5.8 Pipe writer

For environments without `flock` (Node.js), the SDK spawns
`clio ingest --protocol pipe/1 --stream <s>`:

- **Handshake:** the child prints `{"clio_pipe":1,"version":"x.y.z"}`; the
  parent refuses incompatible major versions.
- **Self-describing batches:** each batch is a header line
  `{"batch":<seq>,"lines":<n>}` followed by the definitions its records
  reference and then the records. A batch never depends on an earlier batch,
  so it can be replayed to any child.
- **Two acknowledgements:** `{"accepted":<seq>}` after the batch is appended
  to the child's buffer, and `{"durable":<seq>}` after the data has been
  `fdatasync`ed **and** its file name is durable (the active file was
  published with a directory `fsync` before its first append). Errors:
  `{"nack":<seq>,"reason":…,"retryable":<bool>}`.
- **Retention:** the parent retains each batch until the acknowledgement its
  `delivery` policy requires (`accepted` by default, `durable` when the
  stream's durability is `every_flush`). The retention queue is bounded
  (default 4 MiB); when full, new records are dropped and counted, or the
  caller blocks if configured.
- **Failure:** on child exit, retained batches are resent in order to a new
  child, up to `max_respawns` (default 3 per minute). When respawn fails
  permanently or a batch is nacked as non-retryable, the SDK drops the
  retained batches, counts them, and surfaces a `delivery_failed` error to
  the registered error callback. Delivery is at-least-once; batches resent
  after an ambiguous child exit can be duplicated and are counted as
  `possible_duplicates`.

Cloudflare Workers cannot spawn processes and do not use the pipe writer.

### 5.9 Sidecar v2

`seg-<g>.meta.json` (`version: 2`): `generation`, `signal`, payload length
and `blake3`, effective-time min/max, `record_count`, `raw_bytes`,
`compressed_bytes`, `severity_range_counts`, the definitions table,
`event_names` (omitted when > 256 distinct), `trace_levels_seen`, and for the
traces stream an optional Bloom filter over `trace_id` (≤ 64 KiB, target 1%
false positives).

## 6. Configurable trace levels

| Level | Behavior |
|---|---|
| `off` (default) | Spans are not stored; each is counted in `clio.spans.dropped{reason="off"}`. Trace context on logs is unaffected. |
| `summary` | Each completed span becomes one `span-summary-v1` line in the **traces** stream (own budget), so spans never consume log retention. |
| `sampled` | Completed spans are stored as `span-v1` per the sampling rule below. |
| `full` | All completed spans are stored. Optional export follows section 7.2. |

### 6.1 Sampling rule (`sampled`)

Clio stores only completed spans, so the decision is made when a span ends.
The base decision follows OTel consistent probability sampling
(TraceState `ot` `th`/`rv`); test vectors are shared across SDKs.

1. **Randomness `R`** (56 bits): `rv` from the span's `tracestate` `ot`
   entry if present and valid (14 hex digits); otherwise the lower 56 bits of
   the trace id. When neither `rv` nor the W3C random flag (trace flags
   bit 1) is present, randomness is still taken from the trace id, and the
   span is counted in `clio.spans.nonrandom_ids` so possible bias is visible.
2. **Local threshold `T_local`** = `round((1 − sample_ratio) · 2^56)`,
   `sample_ratio` ∈ [0, 1], encoded and compared as 56-bit integers exactly as
   the OTel `th` encoding defines (`ratio = 1` ⇒ `T = 0`, keep all;
   `ratio = 0` ⇒ keep none by base decision).
3. **Incoming threshold:** if the span carries `th` = `T_in` (it was already
   sampled upstream at that threshold), the effective threshold is
   `max(T_in, T_local)` — Clio can only reduce, never increase, the sampling
   probability. If the span carries a sampled=false parent flag and no `th`,
   it is treated as `T_in = 2^56` (not sampled) for the base decision.
4. **Base decision:** keep iff `R ≥ T_effective`. Kept spans get their
   tracestate `th` updated to `T_effective`.
5. **Rescue (after the base decision):** a span rejected by step 4 is still
   kept if `keep_errors` and its status is ERROR, or if its duration ≥
   `slow_threshold_ms`. Rescued spans get `clio.partial_trace=true` and no
   `th` update, so downstream consumers do not treat them as part of the
   probability sample.
6. Per-service overrides may change the **mode** only; `sample_ratio` is
   store-wide, which keeps decisions consistent across processes.

### 6.2 Limits and accounting

**Hard limits take precedence** over every keep and rescue rule:
`max_spans_per_second` per writer (token bucket) and the traces stream byte
budget. Every drop is counted by reason (`off`, `not_sampled`,
`rate_limit`, `budget`, `unsupported`).

### 6.3 Collection coverage

Each writer's `status/writer-<w>.json` records, per service, the intervals
during which each (mode, ratio) was in effect, bounded at the end by the
**last heartbeat** (never an assumed end time), plus drop counters; writers
also emit `clio.trace.mode` and `clio.spans.dropped` metric points even when
the level is `off`. Query output adds a `collection` section: for each
service and writer, the policy intervals overlapping the window; time not
covered by any heartbeat-bounded interval is reported as `unknown`. Coverage
from different writers is listed separately, never merged.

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
- `KeyValue` lists ↔ local objects. A **duplicate key** in any key-value list
  (attributes, scope/resource attributes, nested kvlists, exemplar
  attributes, metric metadata) makes the containing item malformed: it is
  rejected whole and counted (4.1). No `dropped_*_count` is synthesized.
- `AnyValue` typed arms ↔ section 4.2.
- int64/uint64/fixed64 accepted as decimal strings or JSON integers on input,
  emitted as decimal strings; range-checked.
- Enums as integers on output; integers accepted on input (names rejected).
- `traceId`/`spanId` hex on JSON; zero or wrong-length ids make the item
  malformed.
- Unknown fields are ignored and counted (`clio.ingest.unknown_fields`); the
  item is kept (4.1).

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
- **Key-aware recursive redaction** (default on) applies to every exported
  signal before encoding:
  - any key at any depth (attributes, resource/scope attributes, nested
    kvlists, metric metadata, exemplar attributes, span event/link
    attributes) matching the secret-key pattern already used by
    `redact_str` (`token|secret|password|passwd|api_?key|authorization`,
    case-insensitive) has its value replaced by `"[REDACTED]"`, whatever its
    type;
  - every string value, log body, span name, span status message, and event
    name passes through `redact_str`;
  - `bytes` values are dropped unless their key is on `attribute_allowlist`;
  - `clio.evidence_ref` and `clio.event.evidence_ref` keep only `machine`,
    `service`, `unit`, `window_ms`, and hint `kind`; hint `locator` and
    `query` are removed.
- `attribute_allowlist`, when set, removes all other attribute keys.
- **Egress ledger:** `export/ledger-<UTC date>.json` under `flock`, shared by
  all exporters of the store. Each attempt reserves its encoded byte size
  (retries reserve again) before sending; when the daily budget is exhausted,
  export stops and counts. The UTC day boundary resets the ledger.
- `clio query --output otlp-json` writes to stdout only (local, not egress).
  Because an `ExportLogsServiceRequest` cannot carry coverage, the CLI writes
  the Clio status object (`sources_tried`, `coverage`, `truncated`,
  `collection`) as one JSON line to **stderr**. Exit codes for every query
  output format: `0` complete and not truncated (a fallback source may have
  served it; `fallback_used` says so), `3` partial or truncated, `1` failure,
  `2` usage error.

### 7.3 Ingest and receiver

- `clio ingest --format otlp-json|ndjson [--stream …]` reads stdin or files
  through the writer protocol, applying limits, allowlists, and trace levels.
- Decision on open question 5: the receiver is a **separate opt-in binary**,
  `clio-receiver`, sharing the writer crate, so the `clio` CLI stays
  daemon-free. Limits: binds only to loopback addresses or a Unix socket
  (refuses others); accepts OTLP/HTTP JSON, and protobuf only when built with
  `proto` (otherwise `415`); `Content-Encoding: gzip` with compressed ≤ 4 MiB
  and decoded ≤ 16 MiB per request; ≤ 4 concurrent requests.
- **Response semantics without replay duplication:**
  1. Decode and validate the whole request first; undecodable ⇒ `400`
     (non-retryable).
  2. Reserve budget, rate tokens, and free space for **all** valid items
     before appending anything. If the reservation fails, nothing is
     appended and the response is `429` (or `503` for free space) with
     `Retry-After`.
  3. Append. If an append fails after some items were written (I/O error),
     the response is `200` with OTLP partial success stating the exact
     rejected count and message, never a retryable status.
  4. Malformed items rejected in step 1 are reported as partial success
     alongside the accepted ones.

### 7.4 Sources

New read-only `otlp_file` source kind (Collector file exporter, JSON lines).
`sources-v2` adds it; `sources-v1` files remain accepted.

## 8. Query and aggregation engine

### 8.1 Filters

Existing flags keep their exact semantics, including repeatable
`--where key=value` (equality on the record's field map: `fields.key` for v1
records and `attributes.key` for v2 records, for **every** key including
`service`, `code`, and `id`) and `--code`. Top-level and resource fields are
reached through dedicated flags or `--filter`. New:

- `--event <name>`, `--trace-id <hex>`, `--attr k=v`, `--resource k=v`.
- `--filter <expr>`:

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
- **Byte prefilter only for logically necessary positive literals.** The
  planner extracts string literals that every matching record must contain:
  operands of `=` (string literal, compared as text) or `--contains` that
  appear in a pure conjunction path from the root (not under `not`, `or`,
  `!=`, or `!~`). Numeric literals are never used for prefiltering. A line is
  skipped without parsing only if it contains no `\` and lacks at least one
  necessary literal (ASCII-case-insensitively for case-insensitive
  predicates). All other lines are parsed and evaluated fully.
- **Differential testing:** a property test compares prefiltered results with
  full evaluation over generated records and expressions.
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

### 8.4 Coverage propagation and output contract

- The `LogSource` trait changes to return a `SourceOutcome { records,
  truncated, coverage, reasons }`, where `coverage` is `complete`, `partial`,
  or `failed` and `reasons` lists machine-readable causes
  (`missing_generation`, `pruned_during_scan`, `unresolved_definition`, …).
  `SourceChain` uses the source's own coverage instead of assuming `complete`
  on success, so a LogFs read that lost a generation is reported as partial
  and blocks `--emit-metrics`. All built-in sources implement it; the change
  ships in phase 1 with the storage protocol.
- JSON output gains `"clio_output": 2` and the `resources`, `collection`, and
  per-source `coverage`/`reasons` sections. Exit codes are those of 7.2.
- Consumers in other repositories (agent skills, scripts) must be updated in
  the same release; there is no v1 output shim before 1.0.

## 9. Compatibility and migration

### 9.1 Line classification (mixed files)

Applied in order to each line:

1. Object with `clio_def` whose value is a known definition kind **and**
   without `ts_ms` ⇒ definition.
2. Object with all of `ts_ms`, `level`, `service`, `msg` (the v1 required
   set) ⇒ `record-v1`, regardless of any extra keys (v1 allows additional
   properties).
3. Object with `received_unix_nano` ⇒ `record-v2` (or `metric-v1` /
   `span-v1` according to the stream).
4. Otherwise ⇒ invalid line, counted, skipped.

### 9.2 `record-v1` → `record-v2`

| v1 | v2 |
|---|---|
| `ts_ms` | `time_unix_nano = received_unix_nano = ts_ms × 10^6` (checked multiplication; overflow ⇒ record rejected and counted); `observed_time_unix_nano` absent |
| `level` | `severity_number` 1/5/9/13/17/21 and `severity_text` = original string |
| `service` | resource `service.name` (synthetic definition per distinct service) |
| `msg` | `body` |
| `id` | attribute `clio.v1.id` (**not** `log.record.uid`: v1 ids carry no uniqueness guarantee) |
| `code` | attribute `clio.v1.code` |
| `trace_id` | `trace_id` if 32 hex and non-zero, else attribute `clio.v1.trace_id` |
| `fields.*` | `attributes.*`; if a key equals one of the `clio.v1.*` names above, the field value wins and the mapped value is dropped and counted |

### 9.3 Deduplication

Multiplicity is preserved by default: identical-looking records are distinct
occurrences. The current behavior of collapsing fan-out records on (ms,
service, message) is removed. Deduplication happens only:

- when two sources expose the **same physical origin identity**: journald
  entries carry `__CURSOR` (or `_BOOT_ID` + `__SEQNUM`), and the VictoriaLogs
  and journald adapters map it to attribute `clio.origin_id`; records with
  equal `clio.origin_id` are merged and counted as `deduplicated`;
- or when the user passes `--dedupe heuristic`, which collapses records with
  equal effective time, resolved resource, body, attributes, event name,
  trace/span ids, and severity, and reports the count.

Clio never treats `clio.v1.id` or any id without a uniqueness guarantee as a
dedup key.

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
  trusted publishers (repository, workflow file, environment `release` with
  required reviewers) and document each registry's first-publish procedure
  (pending publisher on PyPI; initial manual publish where required).
- **Signed release manifest.** The local release builds and tests every
  artifact and writes `release-manifest.json`: tag, commit, and for every
  expected file its registry, package, filename, platform, and SHA-256. The
  manifest is signed with the project's release signing key (minisign); the
  public key is committed in the repository at `packaging/release.pub`, so
  it is protected by the same branch protection as the source. Release
  assets and the signature are attached to the GitHub Release. Each publish
  job verifies the signature with the public key from the **tag's commit**,
  checks the tag commit matches, and verifies each downloaded file's digest
  before uploading. A substituted asset or manifest fails signature
  verification.
- **Cargo.** Internal dependencies declare `version = "=X.Y.Z"` alongside
  `path`; publishing follows dependency order (`clio-core` → `clio-otlp` →
  `clio-fs` → `clio-sources` → `clio-transport` → `clio-cli`,
  `clio-receiver`). Because crates.io receives what `cargo publish`
  packages, the job runs `cargo package` with the pinned toolchain at the tag
  commit, requires each `.crate` digest to equal the signed manifest
  **before** uploading, and then uploads with `cargo publish`, whose package
  step is the same deterministic operation (CI asserts determinism by
  packaging twice and comparing). After publication the index `cksum` is
  compared with the manifest as a final check. `cargo install clio-cli
  --version X.Y.Z` is tested from an empty directory.
- **Go.** The release script creates both `vX.Y.Z` and `go/vX.Y.Z` at the same
  commit and verifies them; a clean consumer module runs
  `go get github.com/dravengarden/clio/go@vX.Y.Z` and imports
  `github.com/dravengarden/clio/go/clio`. A future major version ≥ 2 moves the
  module path to `…/go/v2`.
- **Per-file idempotent publishing.** Each publish job reads the expected
  file list for its registry from the manifest, queries which files already
  exist for the version (for example each PyPI wheel filename and digest, each
  npm platform package version and integrity), uploads only missing files,
  fails loudly on any existing file with a different digest, and succeeds
  only after verifying that every manifest entry for that registry is
  present with the right digest. npm platform packages are published before
  the meta package that depends on them.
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
- **Equal results.** Both runs must retain the same number of records and
  return identical results for a fixed set of queries and aggregations, with
  **zero** budget or rate drops. Multi-writer scenarios run v1 with a single
  writer, because v1's multi-writer race loses data.
- **Bytes:** total on-disk bytes of every file class, plus peak raw backlog.
- **Scenarios:** steady logs; resource churn (new service every 100 records);
  high group cardinality; overlapping segments from 4 writers (v2 only);
  histogram accuracy against exact quantiles.
- **Gates vs. v1:** total bytes ≤ +5%; write+maintain throughput ≥ −10%;
  query p50/p99 latency ≤ +10%; agg throughput ≥ −10%; agg peak memory
  bounded by `--max-groups`, independent of record count.
- **v2-only targets** (no v1 equivalent): metrics stream write ≥ 200 k
  points/s per core; metric batch commit p99 ≤ 50 ms; histogram quantile
  error within the reported bound for every scenario.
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
3. Network and other unverified filesystems: refused for writes unless
   explicitly overridden; allowlist of tested local filesystems (5.7).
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

## Appendix C. Review round 2 resolution

| Finding | Resolution |
|---|---|
| Orphan recovery seals a live replacement | Generation id in every name; inode re-verification after lock (5.1, 5.3 step 2) |
| Recovery deletes only complete copy | Payload name made durable before meta; hash-verified commit before deleting the seal; recovery for bad payloads (5.3 steps 1, 3) |
| Exclusive creation only protects temp name | 128-bit ids; no-replace publication for every final name; no inferred generation numbers (5.1, 5.2) |
| Listing is not a reader snapshot | Generations in names; contiguity gap detection; re-resolution; second listing (5.4) |
| Checkpoint durable before points | Committed batch file is the checkpoint (4.6.2) |
| High-water mark skips gaps | Contiguous processing within a horizon; gaps and late data counted; emitter bound to job hash and width (4.6.2) |
| Dedup discards imported points | Imported points never deduplicated; OTLP interval convention kept (4.6.1) |
| Cumulative differencing errors | Per-type conversion; monotonicity in identity; extrema omitted (4.6.1) |
| Histogram merge allocation | Span computed before allocation; downscale to MaxSize; explicit bounds must match (4.6.1) |
| Cached usage cannot enforce budget | Reservation ledger, record size cap, compression workspace, free-space floor (5.6) |
| Destructive ops follow symlinks | `openat` + `O_NOFOLLOW` + regular-file/owner checks; legacy payload names derived (5.1, 5.5) |
| Pipe ack loses replay copy | Separate accepted/durable acks; retention by delivery policy; explicit failure (5.8) |
| Pipe replay loses definitions | Self-describing batches (5.8) |
| Mid-request 429 duplicates | Reserve-all-then-append; partial success after prefix (7.3) |
| Redaction misses structured secrets | Key-aware recursive redaction across signals (7.2) |
| Checksums share asset trust boundary | Signed manifest verified with key from the tag commit; Cargo digest checked before upload (10.4) |
| Fan-out removes legitimate records | Multiplicity preserved; dedup only on physical origin id or explicit heuristic (9.3) |
| Prefilter rejects matches | Only logically necessary positive string literals; differential tests (8.2) |
| Sampling not consistently defined | Randomness, thresholds, incoming `th`, rounding, rescue order specified (6.1) |
| v1 staging files in migration | Open-handle check, inventory of `.rotating-*` and orphan payloads, journal (5.5) |
| Fork keeps dead parent's lock | After-fork handlers close without unlocking; Rust pid check (5.2) |
| Filesystem denylist | Allowlist plus explicit override (5.7) |
| Status/torn/checkpoint growth | Housekeeping with bounds and expiry (5.3 step 5) |
| TS round trip | Typed `ClioValue` representation; unsafe numbers rejected (4.3) |
| Invented observed time | Source timestamps verbatim; local `received_unix_nano` (4.4) |
| Schema URL vs. absent submessage | URLs stored beside submessages (4.5) |
| Metric metadata and exemplars | `metadata` field; import exemplar cap rejects instead of truncating (4.6) |
| Unknown-field rules conflict | Unknown fields kept+counted vs. malformed items rejected (4.1, 7.1) |
| Overflow exceeds limit | Limit counts the overflow point (4.6.3) |
| Histogram midpoint | Harmonic midpoint estimator; zero-bucket absolute error (4.6.4) |
| Export budget not shared | Durable per-day ledger with reservations (7.2) |
| Crashed writer policy coverage | Heartbeat-bounded intervals; per-writer reporting (6.3) |
| Partial coverage not propagated | `SourceOutcome` coverage in `LogSource` (8.4) |
| `--where service=` changes meaning | Legacy field-map semantics for every key (8.1) |
| Opening all files | Lazy bounded opening; free-space floor (5.4, 5.6) |
| Benchmark can pass by dropping | Equal results, zero drops, v2-only targets (13) |
| Release retries per file | Manifest-driven per-file idempotent publishing (10.4) |
