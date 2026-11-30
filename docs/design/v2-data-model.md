# Clio v2 data model

Status: **Draft**. Part of the [v2 design](v2-overview.md).

## 1. Upstream baseline

Verified on 2026-11-30 against `opentelemetry-proto` `main`, the OTel
specification site, and the semantic-conventions registry. Phase 2 pins exact
proto/spec/semconv releases in `docs/otel-mapping.md`, vendors the relevant
`.proto` files under `contracts/upstream/` with their commit, and generates
OTLP wire fixtures from an independent implementation.

| Fact | Status |
|---|---|
| `LogRecord`: `time_unix_nano`(1), `observed_time_unix_nano`(11), `severity_number`(2), `severity_text`(3), `body`(5), `attributes`(6), `dropped_attributes_count`(7), `flags`(8; bits 0–7 W3C flags), `trace_id`(9, 16 B), `span_id`(10, 8 B), `event_name`(12, since OTLP v1.5.0) | Logs data model **Stable** |
| A record with a **non-empty** `EventName` is an Event | Stable |
| `ResourceLogs{resource, scope_logs, schema_url}`, `ScopeLogs{scope, log_records, schema_url}` | — |
| Severity ranges TRACE 1–4, DEBUG 5–8, INFO 9–12, WARN 13–16, ERROR 17–20, FATAL 21–24; 0 unspecified | Stable |
| Sum (temporality, monotonic), Gauge (no temporality), ExponentialHistogram point fields `count`, optional `sum`/`min`/`max`, `scale`, `zero_count`, `zero_threshold`, `positive`/`negative{offset,bucket_counts}`, `flags` | — |
| Cardinality limit default 2000; overflow attribute set is exactly `otel.metric.overflow=true`; no double counting or drops | metrics SDK **Stable** |
| Exponential histogram defaults `MaxSize=160`, `MaxScale=20` | — |
| `log.record.uid`: equal ids mean duplicates | semconv **Development**; Clio does not derive it from legacy ids |
| OTLP/JSON: lowerCamelCase, hex ids, 64-bit integers as decimal strings, enums as integers | Stable |

## 2. Fidelity principle

- **Imported logs** (`clio ingest --format otlp-json`) are stored exactly:
  every `LogRecord` field, resource and scope (including their attributes,
  dropped counts, and schema URLs), unchanged. No allowlist, limit, or
  truncation is applied to imported data. Two failure classes, never mixed:
  - unknown fields inside an otherwise valid message are ignored (proto3 JSON
    rules) and counted in `ingest_unknown_fields`; the item is stored;
  - malformed items (duplicate key in any key-value list, zero or
    wrong-length id, out-of-range integer, value above a hard size cap) are
    rejected whole and counted in `ingest_rejected{reason}`.
- **Clio-generated data** (SDK log helpers, metric emission, span summaries)
  applies Clio's limits *before* the value is created and records them in
  the matching `dropped_*_count` fields, as OTel SDKs do.

## 3. Typed JSON values

Local NDJSON uses natural JSON plus a reserved wrapper where natural JSON is
ambiguous. It applies to bodies and every attribute map at every depth.

| `AnyValue` arm | Local JSON |
|---|---|
| string / bool | JSON string / bool |
| int64 | JSON integer literal (no `.`, no exponent) |
| double, finite | JSON number **with** `.` or exponent (`1.0`, `2.5e-3`, `-0.0`) |
| double, non-finite | `{"@t":"f64","v":"NaN"\|"Infinity"\|"-Infinity"}` |
| bytes | `{"@t":"bytes","v":"<base64>"}` |
| array | JSON array of encoded values |
| kvlist | JSON object; **if any key is `@t`**, the kvlist is written as `{"@t":"kvlist","v":[["k",value],…]}` |
| empty | `null` |

- An object is a wrapper iff its keys are exactly `@t` and `v` and `@t` is
  `f64`, `bytes`, or `kvlist`. A kvlist containing key `@t` is always
  wrapped, so the two cannot collide.
- **Integers are exact.** Conforming readers parse JSON integers losslessly
  across the signed and unsigned 64-bit ranges (Rust `serde_json` integers;
  Go `json.Decoder.UseNumber`; Python `int`; TypeScript as below).
  Integer vs. double is decided by the literal's text.
- `jq` is a convenience viewer, not a conforming reader.

### 3.1 TypeScript

Timestamps and all 64-bit integers stay JSON integer literals (decimal
strings would collide with real string attributes). The TS SDK offers:

- **Typed** `ClioValue` (`{int: bigint} | {double: number} | {string} |
  {bool} | {bytes: Uint8Array} | {array} | {kvlist: [string, ClioValue][]} |
  null`) via `parseLine(text, {typed: true})`, a structural tokenizer that
  never runs `JSON.parse` on numeric text; `encodeLine()` round-trips it,
  including `1` vs `1.0` and `-0.0`.
- **Plain** values (default) with unsafe integers as `bigint`; documented as
  lossy for re-encoding small doubles.
- Writers accept `bigint` for integer fields and throw on a `number` that is
  not a safe integer.

Fixtures: `2^53−1`, `2^53`, `2^53+1`, `2^63−1`, `−2^63`, `2^64−1`
(unsigned), and parse → modify → encode round trips for `1`, `1.0`, `-0.0`.

## 4. `record-v2`

```json
{"time_unix_nano":1796028773002000000,"observed_time_unix_nano":1796028773002104000,"received_unix_nano":1796028773002104000,"severity_number":17,"severity_text":"ERROR","body":"upstream timeout","attributes":{"http.request.method":"GET","retry.count":3,"backoff.ratio":1.5},"trace_id":"5b8efff798038103d269b633813fc60c","span_id":"eee19b7ec3c1b174","flags":1,"res":2}
```

| Field | Required | Notes |
|---|---|---|
| `time_unix_nano` | no | Source event time; absent when unknown. Never invented. |
| `observed_time_unix_nano` | no | Source observed time; absent when not provided. Never invented. |
| `received_unix_nano` | **yes** | Clio extension: when the owner received the record. Local only; never exported. |
| `severity_number` | no | 0–24. |
| `severity_text` | no | Verbatim whenever provided. |
| `body` | no | Typed value. |
| `attributes` | no | Typed values; flat dotted keys. |
| `dropped_attributes_count` | no | |
| `trace_id` / `span_id` | no | 32 / 16 lowercase hex, non-zero; `span_id` requires `trace_id`. |
| `flags` | no | Full 32-bit value preserved. |
| `event_name` | no | Non-empty when present. |
| `res` | no | File-local definition id (section 5). |
| `origin` | no | Clio extension set **only** by trusted source adapters (section 9); stripped from ingest input. Local only. |

- **Effective timestamp** = first non-zero of `time_unix_nano`,
  `observed_time_unix_nano`, `received_unix_nano`; used for indexing,
  ordering, pruning, retention.
- Export (deferred) would emit both source timestamps exactly as stored (0
  when absent).
- `--level` operates on `severity_number`; records with only
  `severity_text` match no level filter but remain queryable.
- Unknown top-level keys: rejected by validators, ignored by readers.

## 5. Resource and scope definitions

File-local integer ids; each generation has one owner, so a counter is
collision-free.

```json
{"clio_def":"res","id":2,"resource":{"attributes":{"service.name":"api","host.name":"node-1"},"dropped_attributes_count":0},"resource_schema_url":"https://opentelemetry.io/schemas/1.30.0","scope":{"name":"api.http","version":"1.4.0","attributes":{},"dropped_attributes_count":0},"scope_schema_url":""}
```

- `resource` and `scope` may each be absent (distinct from empty). Schema URLs
  are stored beside them, independent of submessage presence, because OTLP
  carries them on the enclosing `ResourceLogs`/`ScopeLogs`.
- Ids start at 1 per file, are never reused within it, and a definition
  precedes the first record that references it. A reference to an undefined
  id, or a redefinition with different content, makes that file region
  `partial` (`unresolved_definition`).
- At most 256 definitions per generation, each ≤ 4 KiB encoded; the owner
  seals early when more are needed (see storage §5.1).
- `service.name` is recommended, not required. Clio-originated writers always
  set it.
- Query and tail output resolve `res` into a `resources` dictionary keyed by
  `<stream>:<generation>:<id>`, which every returned record references.

## 6. `metric-v1` (Clio-generated only)

v2.0 stores only metrics Clio generates: delta `sum`, `gauge`, and delta
`exp_histogram`. OTLP metric import is deferred.

Fields: `name`, `description`, `unit`, `type`, `temporality` (`delta`; absent
for `gauge`), `start_time_unix_nano`, `time_unix_nano`, `attributes`, `flags`,
`res`, `exemplars`, `received_unix_nano`, `emitter`, `interval_id`.

| `type` | Fields |
|---|---|
| `sum` | `value` (typed), `is_monotonic` |
| `gauge` | `value` |
| `exp_histogram` | `count`, `sum?`, `min?`, `max?`, `scale`, `zero_count`, `zero_threshold`, `positive{offset,bucket_counts}`, `negative{offset,bucket_counts}` |

Exemplars: at most 1 per point by default (max 4), ≤ 1 KiB each, optional
`trace_id`/`span_id`, `filtered_attributes` (a `clio.evidence_ref` value is
an `evidence-ref-v1` object passed through the event sanitizer).

### 6.1 Intervals use OTLP boundaries

Interval `k` of width `I` is `(k·I, (k+1)·I]` — start-exclusive, end-inclusive,
as OTLP defines delta points. An observation at time `t` belongs to
`k = ⌈t / I⌉ − 1`. Emitted points carry `start_time_unix_nano = k·I`,
`time_unix_nano = (k+1)·I`, and `interval_id = k`. Fixtures cover
observations exactly at both endpoints.

### 6.2 Exactly-once emission (`clio agg --emit-metrics`)

- An emitter is `(emitter_id, job definition hash, I)`; it **owns its own
  metrics stream** (`metrics.<emitter_id>`), so emission has a single writer.
- Each interval is written as the points of that interval followed by a
  commit line `{"clio_commit":{"interval_id":k,"points":<n>}}`, then
  `fdatasync`. Readers count an interval's points only when its commit line
  is present in the same generation with the matching point count;
  uncommitted points are invisible. After a crash the owner's recovery
  truncates an uncommitted trailing interval (it follows the last commit
  line) before sealing.
- **Receipts survive retention:** the emitter keeps `receipts.json` in its
  stream directory (owner-written, durable): the set of committed interval
  ids within the lookback horizon (default 24 h), updated after each commit
  is durable. Compression and retention do not touch it.
- **Reconciliation on every start:** before processing, the emitter takes
  the union of `receipts.json` and the commit lines present in all
  non-pruned generations of its stream (after the owner's recovery has
  truncated any uncommitted tail), persists that union, and only then
  computes missing intervals. A crash between a durable commit line and the
  receipt update therefore cannot cause re-emission. Intervals inside the
  horizon that are older than the oldest retained generation and absent from
  the receipts are not provable: they are treated as committed (never
  re-emitted) and listed as `unknown`.
- The emitter processes every missing complete interval in the horizon,
  oldest first. Complete means `(k+1)·I ≤ now − lateness` (default 2 m) and
  the source scan outcome for exactly that interval is `complete` and not
  truncated (query doc §4). Intervals that cannot complete within the
  horizon become `emitter_gaps` counters.
- Late records (effective time in a committed interval) are not re-emitted;
  they are counted in `late_records`.
- SDK meters in every language, including Rust, are best-effort: they
  aggregate in memory, so measurements of an uncommitted interval are lost on
  a crash and counted as gaps, not replayed. Exactly-once applies only to
  `clio agg --emit-metrics`, which can recompute intervals from logs.

### 6.3 Merge

Series identity = (`name`, `unit`, `type`, `temporality`, `is_monotonic`,
resolved resource and scope, `attributes`). Committed generated intervals of
one emitter never overlap. Across emitters:

- `sum`: add.
- `exp_histogram`: before allocating, compute the combined index span at
  the lower scale and decrement the scale until each sign fits `MaxSize`;
  then align and add. Different `zero_threshold` ⇒ kept separate,
  `incompatible`. `sum`/`min`/`max` combine only if present on both.
- `gauge`: never added; `last` by default, or `min`/`max`/`avg`.

### 6.4 Cardinality

Per emitter, per metric, per interval: `max_points_per_metric` (default 2000)
counts all points including overflow — at most `max_points_per_metric − 1`
ordinary attribute sets, then a single series with attributes exactly
`{"otel.metric.overflow": true}`. A limit of 1 sends everything to overflow.
Attributes not on the metric's allowlist are removed before series selection
(this is generated data) and counted.

### 6.5 Quantile accuracy

For quantile `q`, take the bucket containing rank `⌈q·count⌉` (negative
buckets, zero bucket, positive buckets in value order). A non-zero bucket
`(lo, hi]` returns the harmonic midpoint `2·lo·hi/(lo+hi)` (sign-adjusted),
whose relative error is at most `(base−1)/(base+1)`, `base = 2^(2^−scale)`;
the zero bucket returns 0 with absolute error ≤ `zero_threshold`; results are
clamped to `[min, max]` when present. Output reports `scale`, the bound, and
`zero_threshold`.

## 7. Traces in v2.0

- **Trace context** is always kept: records carry `trace_id`, `span_id`,
  `flags`; exemplars carry `trace_id`, `span_id`; `evidence-ref-v1` uses a
  hint `{"kind":"trace","query":"<32 hex>"}` (no schema change).
- **Levels:** `off` (default; spans are not stored and are counted) and
  `summary`. `sampled`/`full` are rejected at configuration load in v2.0.
- **`span-summary-v1`** lines live in a traces stream. Every line has
  `"kind":"span_summary"` and `received_unix_nano`, plus `trace_id`,
  `span_id`, `parent_span_id?`, `flags`, `name`, `span_kind`,
  `start_time_unix_nano`, `duration_ns`, `status_code`, `res`, and at most 8
  allowlisted attributes. Summaries are produced only by the Clio span helper
  (generated data).
- **Collection coverage:** the traces stream's `state.json.policy_history`
  (storage §3.1) records mode intervals bounded by the last heartbeat; query
  output reports per stream the intervals overlapping the window, and
  `unknown` for time not covered.

## 8. `event-v1` and its projection

`event-v1`, `verdict-v1`, `evidence-ref-v1` are unchanged
(`additionalProperties: false`). Projection to an OTel Event (used when
`clio emit` also logs locally):

| event-v1 | OTel Event |
|---|---|
| `created_at` | `time_unix_nano` (RFC 3339; invalid ⇒ rejected) |
| `source` | resource `service.name` |
| `machine` | resource `host.name` |
| `severity` | `severity_number` (1/5/9/13/17/21) and `severity_text` = original |
| — | `event_name = "clio.event"` |
| `title`, `body` | body kvlist `{"title":…, "body":…}` |
| `id`, `episode_key`, `tier`, `kind`, `triage_policy`, `target_url` | attributes `clio.event.<name>` |
| `labels.*` | `clio.event.label.<key>` |
| `actions` | `clio.event.actions` (array of kvlists) |
| `evidence_ref` | `clio.event.evidence_ref` (kvlist) |
| `attrs.*` | `clio.event.attr.<key>`; valid non-zero hex `attrs.trace_id`/`span_id` also set `trace_id`/`span_id` |

The fixture `valid-event-critical.json` and its expected projection are part
of the parity suite.

**4 KiB payload guard (fix to existing behavior):** every transport enforces
that the final sanitized, serialized UTF-8 payload is ≤ 4096 bytes; it
truncates `body` (UTF-8 safe, with `…`), then drops `attrs`, then `labels`;
if still larger it fails with `payload_too_large` before sending.

## 9. Physical origin identity

Source adapters that read the same underlying journal set `origin` to a
journal-scoped identity: `{"journal": {"seqnum_id": "<__SEQNUM_ID>",
"seqnum": <__SEQNUM>}}` when both are available (journald directly, or
VictoriaLogs records shipped from journald that preserve both fields). The
field is never accepted from ingest input or legacy records. Fan-out
deduplication uses only equal `origin` values (query doc §5).

## 10. Legacy `record-v1`

### 10.1 Line classification

1. Object with `clio_def` (known kind) and without `ts_ms` ⇒ definition.
2. Object with `clio_commit` ⇒ commit line (metric streams only).
3. Object with all of `ts_ms`, `level`, `service`, `msg` ⇒ `record-v1`
   (regardless of extra keys).
4. Object with `"kind":"span_summary"` and `received_unix_nano` ⇒
   `span-summary-v1` (traces streams only).
5. Object with `received_unix_nano` ⇒ `record-v2` (logs) or `metric-v1`
   (metrics), by stream signal.
6. Otherwise invalid, counted, skipped.

### 10.2 Mapping

| v1 | v2 |
|---|---|
| `ts_ms` | `time_unix_nano = received_unix_nano = ts_ms × 10^6` (checked; overflow ⇒ rejected and counted); no observed time |
| `level` | `severity_number` 1/5/9/13/17/21; `severity_text` = original |
| `service` | resource `service.name` |
| `msg` | `body` |
| `id` | attribute `clio.v1.id` (not `log.record.uid`) |
| `code` | attribute `clio.v1.code` |
| `trace_id` | `trace_id` if 32 hex and non-zero, else attribute `clio.v1.trace_id` |
| `fields.*` | `attributes.*`; on a key collision with a `clio.v1.*` name the field value wins and the mapped value is dropped and counted |
