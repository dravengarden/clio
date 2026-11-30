# Clio v2 data model

Status: **Draft, revision 5** (after data/query reviews; aligned with storage
revision 8). Part of the
[v2 design](v2-overview.md).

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
  every `LogRecord` field, resource and scope (attributes, dropped counts,
  `entity_refs`, schema URLs), unchanged. No allowlist, limit, or truncation
  is applied to imported data. Failure classes, never mixed:
  - unknown fields inside a `LogRecord`, `ScopeLogs`, or `ResourceLogs`
    message are ignored (ProtoJSON rules) and counted in
    `ingest_unknown_fields`; the item is stored;
  - unknown fields inside `Resource`, `InstrumentationScope`, `KeyValue`,
    `EntityRef`, `ArrayValue`, `KeyValueList`, and the request envelope are
    treated the same way (ignored,
    counted); definition identity is computed over the known fields only,
    which is documented. An `AnyValue` with an **unknown arm** cannot be
    represented and makes its item malformed (rejected, counted).
    `--strict-import` instead rejects any item containing unknown fields;
  - malformed items (duplicate key in any key-value list, wrong-length or
    all-zero id, out-of-range integer, conflicting `oneof` arms, a value above
    a hard size cap) are rejected whole and counted in
    `ingest_rejected{reason}`; valid sibling records continue.
- **Clio-generated data** (SDK log helpers, metric emission, span summaries)
  applies Clio's limits *before* the value is created and records them in the
  matching `dropped_*_count` fields, as OTel SDKs do. Generated evidence and
  attributes pass the recursive event sanitizer (release doc §2) before they
  are projected into records or exemplars.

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
| kvlist | JSON object; **if any key is `@t`**, the kvlist is written as `{"@t":"kvlist","v":[["k",value],…]}` with pairs **sorted by the canonical key order** |
| `AnyValue` present with no arm set | `null` |
| `KeyValue` with **no** `value` submessage | `{"@t":"unset"}` |
| integer outside int64 (legacy v1 rows and event projections only; local) | `{"@t":"bigint","v":"<decimal>"}` |
| legacy v1 number not exactly representable as binary64 (legacy rows only; local) | `{"@t":"decimal","v":"<original token>"}` |

- An object is a wrapper iff its keys are exactly `@t` and `v` (or only `@t`
  for `unset`) and `@t` is one of the kinds above. A kvlist containing key `@t`
  is always wrapped, so the two cannot collide.
- `bigint` never appears in OTLP-derived data; export (deferred) would emit it
  as a decimal string and count it.
- **Integers are exact.** Conforming readers parse JSON integers losslessly
  across the signed and unsigned 64-bit ranges (Rust `serde_json` integers;
  Go `json.Decoder.UseNumber`; Python `int`; TypeScript per §3.1). Integer
  vs. double is decided by the literal's text.
- `jq` is a convenience viewer, not a conforming reader.
- **Canonical encoding** (used for every hash and every definition
  comparison): RFC 8785 (JCS) key ordering and string escaping, with Clio's
  number rules — integers as minimal decimal literals; finite doubles as the
  shortest round-trip form that contains `.` or an exponent (`1.0`, not
  `1e0`); wrappers as `{"@t":…,"v":…}`. All SDKs produce identical bytes for
  the shared fixtures.

### 3.1 TypeScript

Timestamps and all 64-bit integers stay JSON integer literals (decimal
strings would collide with real string attributes). The TS SDK offers:

- **Typed** `ClioValue` (`{int: bigint} | {double: number} | {string} |
  {bool} | {bytes: Uint8Array} | {array} | {kvlist: [string, ClioValue][]} |
  {unset: true} | null`) via `parseLine(text, {typed: true})`, a structural
  tokenizer that never runs `JSON.parse` on numeric text; `encodeLine()`
  round-trips it byte-for-byte for canonical lines, including `1` vs `1.0`,
  `-0.0`, and uint64 timestamps.
- **Plain** values (default) with unsafe integers as `bigint`; documented as
  lossy for re-encoding small doubles.
- Writers accept `bigint` for integer fields and throw on a `number` that is
  not a safe integer.

Fixtures: `2^53−1`, `2^53`, `2^53+1`, `2^63−1`, `−2^63`, `2^64−1`
(unsigned), and parse → modify → encode round trips for `1`, `1.0`, `-0.0`
in bodies, attributes, definitions, and timestamps.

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
| `body` | no | Typed value; absent body is distinct from `null`. |
| `attributes` | no | Typed values; flat dotted keys. |
| `dropped_attributes_count` | no | |
| `trace_id` | no | 32 lowercase hex, non-zero. On import, an empty value (the protobuf default, e.g. `"traceId":""`) means absent. |
| `span_id` | no | 16 lowercase hex, non-zero; empty on import means absent. Validated **independently** of `trace_id` (a span-only record is valid, as OTel allows). |
| `flags` | no | Full 32-bit value preserved. |
| `event_name` | no | Non-empty when present; an imported empty string means absent. |
| `res` | no | Generation-local definition id (section 5). |
| `origin` | no | Clio extension, set only by the journald source (section 9); stripped from ingest input. Local only. |
| `legacy` | no | Present only on rows read from legacy v1 directories (section 10). Never stored in v2 streams. |

- **Effective timestamp** = first non-zero of `time_unix_nano`,
  `observed_time_unix_nano`, `received_unix_nano`. Every record written by an
  owner has one. Rows read directly from an `otlp_file` source with both source
  timestamps zero have **no** effective time: they are excluded from
  time-windowed queries unless `--include-untimed` is given, and never feed
  metric emission. Legacy v1 rows read through the read-only mapping (§10.2)
  with `ts_ms = 0` have effective time 0 (`--from 0 --to 0` returns them);
  they appear only in queries whose window includes 0 and never feed emission.
- `--level` operates on `severity_number`; records with only
  `severity_text` match no level filter but remain queryable.
- Unknown top-level keys: rejected by validators, ignored by readers.

## 5. Resource and scope definitions

Generation-local integer ids (stored in the `definitions` table and written at
the start of each cold segment); each generation has one owner, so a counter is
collision-free.

```json
{"clio_def":"res","id":2,"resource":{"attributes":{"service.name":"api","host.name":"node-1"},"dropped_attributes_count":0,"entity_refs":[]},"resource_schema_url":"https://opentelemetry.io/schemas/1.30.0","scope":{"name":"api.http","version":"1.4.0","attributes":{},"dropped_attributes_count":0},"scope_schema_url":""}
```

- `resource` and `scope` may each be absent (distinct from empty). Schema URLs
  are stored beside them, independent of submessage presence, because OTLP
  carries them on the enclosing `ResourceLogs`/`ScopeLogs`.
- `resource.entity_refs` stores every OTLP `EntityRef` (`schema_url`,
  `type`, `id_keys`, `description_keys`) verbatim. Definition equality is
  over the complete definition, including entity refs and both schema URLs.
- Ids start at 1 per file, are never reused within it, and a definition
  precedes the first record that references it. A reference to an undefined
  id, or a redefinition with different content, makes that file region
  `partial` (`unresolved_definition`).
- At most 256 definitions per generation, each ≤ 16 KiB encoded; the owner
  seals early when a 257th is needed. A definition larger than 16 KiB is
  rejected, and **every** record referencing it is rejected and counted
  (`definition_too_large`); valid sibling records continue.
- `service.name` is recommended, not required. Clio-originated writers always
  set it.
- **Query-local definition keys.** Query and tail output never expose stored
  ids: the engine remaps every resolved definition to a query-local key
  (`d1`, `d2`, … assigned per distinct definition content across all sources
  and stores in the result), places them in a `resources` dictionary, and
  rewrites each returned record's `res` to that key. Two stores with the same
  stream, generation, and id therefore cannot collide.

## 6. `metric-v1` (Clio-generated only)

v2.0 stores only metrics Clio generates: delta `sum`, `gauge`, and delta
`exp_histogram`. OTLP metric import is deferred.

Fields: `name`, `description`, `unit`, `type`, `temporality` (`delta`; absent
for `gauge`), `start_time_unix_nano`, `time_unix_nano`, `attributes`, `flags`,
`res`, `exemplars`, `emitter`, `interval_id`. Points are stored in the
`metric_points` table of the emitter's stream (storage §3.2), one row per
series, keyed by (`emitter`, `interval_id`, series key).

| `type` | Fields |
|---|---|
| `sum` | `value` (int64 or double only), `is_monotonic` |
| `gauge` | `value` (int64 or double only) |
| `exp_histogram` | `count`, `sum?`, `min?`, `max?`, `scale`, `zero_count`, `zero_threshold`, `positive{offset,bucket_counts}`, `negative{offset,bucket_counts}` |

- Accumulation is checked: an int64 overflow, or a non-finite double, fails
  the interval with reason `numeric_overflow`/`non_finite` (counted; the
  interval is not committed). Measurements of non-finite doubles are rejected
  at record time.
- The no-recorded-value flag is set on a point whose series had no
  measurements in the interval but must be reported (gauges only).
- Exemplars: `time_unix_nano`, `value` (int64 or double), optional
  `trace_id`/`span_id`, `filtered_attributes`; at most 1 per point by default
  (max 4), ≤ 1 KiB each. A `clio.evidence_ref` value is an `evidence-ref-v1`
  object passed through the recursive sanitizer; an evidence object whose
  integers exceed int64 cannot be represented, so the exemplar is omitted and
  counted (`exemplar_unrepresentable`) while the point is kept.

### 6.1 Intervals use OTLP boundaries

Interval `k ≥ 0` of width `I > 0` is `(k·I, (k+1)·I]` — start-exclusive,
end-inclusive, as OTLP defines delta points. An observation with effective
time `t ≥ 1` belongs to `k = ⌈t / I⌉ − 1` (checked integer arithmetic);
observations with `t = 0` are excluded from emission and counted. Emitted
points carry `start_time_unix_nano = k·I`, `time_unix_nano = (k+1)·I`, and
`interval_id = k`. Scans for an interval use exact nanosecond bounds
`(k·I, (k+1)·I]`, independent of the CLI's inclusive millisecond bounds.
Fixtures cover observations exactly at both endpoints.

### 6.2 Idempotent emission (`clio agg --emit-metrics`)

v2.0 does not promise exactly-once *delivery*; it guarantees that a metric
interval can **never be counted twice**, because every (re)computation of an
interval **replaces** it.

- **Emitter identity** = (`emitter_id`, output `stream_uuid`, job definition
  hash, `I`, input set). The input set is the sorted, de-duplicated list of
  resolved input `stream_uuid`s (aliases collapse; a recreated stream has a
  new uuid and therefore changes the identity). The job hash covers the query and filter, grouping keys,
  aggregation operations, measured fields, metric names and units, and every
  output-affecting limit. The output stream (`metrics.<emitter_id>`) stores
  the identity in its `stream` row; reopening with a different identity is
  refused (`stream_identity_mismatch`). `I ≥ 10 s`.
- **Resources of points** are stored content-addressed (`metric_resources`,
  keyed by the hash of the canonical definition), so they live exactly as
  long as the points that reference them.
- **Replace, never append.** Computing interval `k` writes, in **one**
  transaction, `DELETE FROM metric_points WHERE emitter=? AND
  interval_id=k`, the new points, and the `metric_intervals` row
  (`computed_at`, `coverage`, `points`). Readers see either the old or the new
  set, never both.
- **Coverage is recorded, not enforced.** The emitter reads its input streams
  in read transactions and stores the outcome (`complete`, or `partial` with
  reasons) on the interval row. `clio metrics` reports, per interval,
  `complete`, `partial`, or `missing`, and any non-complete interval makes the
  result `partial` (exit 3).
- **Recomputation picks up late data.** The emitter recomputes every interval
  still inside `recompute_window` (default 2 × lateness + 1 interval) on each
  run, and any interval whose coverage was `partial`, while its inputs are
  retained. A record that arrives later than that window is not reflected —
  the documented limitation.
- **Bounds:** ≤ `max_interval_points` (default 100 000) points and ≤ 64 MiB of
  accumulator memory per interval. A computation that exceeds a bound or
  overflows writes **no** points: if the interval had no previous set it is
  recorded `failed`; if it had one, the old points are kept and the row
  becomes `stale` with `last_error`. Readers report `stale` intervals as
  non-complete.
- **Keys are owned by the writer:** a point's `emitter`, `interval_id`,
  `start_time_unix_nano`, and `time_unix_nano` are **not** accepted from the
  producer; the owner derives them from the replacement key (batch header or
  emitter run) and rejects a point that supplies conflicting values.
- **Validation on write:** within an interval, series keys are unique; every
  populated histogram bucket must contain at least one finite binary64 value
  (its lower edge is below `f64::MAX`); `MaxSize ≥ 2`; a
  histogram's `count` equals `zero_count` plus all bucket counts; `sum`/`min`
  /`max` are consistent with emptiness; values are int64 or finite doubles of
  one type per series. Invalid sets are rejected.
- **Drop counters:** each `metric_intervals` row records
  `dropped_attributes`, `overflow_points`, and `exemplars_omitted`; span
  summaries carry `dropped_attributes_count`.
- Metric intervals are pruned by age (`retain`) in one transaction per
  interval; they are not compacted into segment files.
- **Valid inputs only:** the input set must be non-empty and consist of v2
  log streams; legacy directories, `otlp_file`, and remote sources are
  rejected when the emitter is configured. If every input fails to scan, the
  interval is written as `failed` (or `stale` if it had points) without
  points.
- **SDK meter sessions:** a meter commits `meter_start{session}` before its
  first interval and `meter_stop{session}` on clean shutdown; the owner's
  heartbeat records the last time each open session was seen. Intervals are
  expected only between start and stop (or, for a session that never stopped,
  up to its last heartbeat — later intervals are `unknown`, not `missing`).
- **SDK meters** are best-effort: they aggregate in memory and write each
  closed interval through the same replace operation — the Rust meter via the
  embedded owner, Go/Python/Node meters via an ingest batch marked
  `metric_interval`. A meter's emitter id includes its `service.instance.id`
  and a per-process **session id**, so processes and restarts never overwrite
  each other; an interval interrupted by a crash is simply missing for that
  session (reported `missing`), never marked complete by a successor. The portable TypeScript entry
  (Workers) has no meter. Measurements not yet written are lost on a crash.

### 6.3 Merge

Series identity = (`emitter`, `name`, `unit`, `type`, `temporality`,
`is_monotonic`, resolved resource and scope, `attributes`).

- **Within one emitter:** intervals never overlap; `sum` and
  `exp_histogram` add across intervals; `gauge` returns `last` by default, or
  `min`/`max`/`avg` (ties broken by larger `interval_id`).
- **Same emitter in several sources** (for example a live stream and its
  export): rows with the same emitter identity (`stream_uuid`, `emitter_id`)
  and `interval_id` are deduplicated before merging — the one with the latest
  `computed_at` wins — and the count is reported, so an interval is never
  added twice.
- **Across emitters:** never added by default, because two emitters may have
  aggregated the same observations. `clio metrics --combine-emitters a,b`
  adds them only when the caller asserts disjointness, and only over windows
  aligned to every emitter's interval width.
- **Window selection:** `clio metrics` takes exact nanosecond boundaries
  `--after <ns> --through <ns>` (meaning `(after, through]`) or an
  interval-id range `--intervals k1..k2`; millisecond `--from/--to` remain for
  convenience. A window includes only intervals fully inside it; a bisected
  interval is excluded and the outcome is `partial` (`unaligned_window`).
- **Reconciliation:** every closed interval in the window is reported as
  `complete` (including intervals with zero points), `partial`, `failed`, or
  `missing` from its `metric_intervals` row; anything but `complete` makes the
  outcome `partial` (exit 3), so a rollup never silently bridges a gap.
- **Overflow-safe rollups:** integer sums accumulate in 128-bit integers and
  are reported exactly (as a decimal string when beyond int64); histogram
  counts accumulate in u128; a series mixing int and double points is
  reported as double with `precision_loss: true`. Double sums (including
  histogram `sum`) are checked: a non-finite result is reported as `null`
  with `overflow: true` and makes the outcome `partial`.
- Only `sum` and `exp_histogram` are ever added; points flagged
  no-recorded-value are skipped for every type.
- `exp_histogram` merge: before allocating, compute the combined index span
  at the lower scale and decrement the scale until each sign fits `MaxSize`
  (never below scale −10; a merge that still does not fit is reported as
  `incompatible` instead of looping);
  then align and add. Different `zero_threshold` ⇒ kept separate,
  `incompatible`. `sum`/`min`/`max` combine only if present on both.

### 6.4 Cardinality

Per emitter, per metric, per interval — **across all resources and
scopes** — `max_points_per_metric` (default 2000) counts all points
including overflow: at most `max_points_per_metric − 1` ordinary
(resource, scope, attributes) series, then a single series attributed to the
emitter's own resource (`service.name = clio-emitter/<emitter_id>`) with
attributes exactly `{"otel.metric.overflow": true}`. The
attribute key `otel.metric.overflow` is reserved: a measurement or group key
that supplies it is rejected. Overflow is applied during accumulation, so
the generic `--max-groups` truncation (query doc §3) never applies to an
emitting job. Attributes not on the metric's allowlist are removed before
series selection and counted.

### 6.5 Quantile accuracy

For quantile `q` of a non-empty histogram, take rank `r = max(1, ⌈q·count⌉)`
(`q = 0` returns `min` when present) and the bucket containing it (negative
buckets, zero bucket, positive buckets in value order).

- With `d = 2^−scale`, positive bucket index `i` (any integer, including
  negative indices for values below 1) covers `(2^(i·d), 2^((i+1)·d)]`. The
  estimate is the harmonic midpoint, computed in log space as
  `log2(estimate) = i·d + 1 − log2(1 + 2^−d)`, then converted once with
  `exp2`; negative buckets mirror this with the sign restored. Nothing
  overflows for any representable bucket.
- **Reported bound:** the returned binary64 value `e` is compared with the
  bucket's attainable endpoints (`lo` exclusive, `hi` inclusive, each
  rounded **outward**), and the output reports
  `max((|e| − |lo|)/|lo|, (|hi| − |e|)/|hi|)` over **magnitudes** (negative
  buckets mirror the endpoint inclusivity), computed with outward rounding — a bound
  that holds for every observation the bucket can contain, including after
  rounding and outside the normal range. The nominal `(base−1)/(base+1)` is
  shown only as documentation.
- If the outward-rounded lower edge is 0 or the upper edge is infinite (the
  extreme subnormal and maximum-finite buckets), the bound for that bucket is
  reported as `null` (unbounded) rather than computed.
- The zero bucket returns 0 with absolute error ≤ `zero_threshold`. Results
  are clamped to `[min, max]` when present. An empty histogram returns no
  quantiles. Tests cover scale 0 bucket `(1,2]`, negative indices, extreme
  exponents, and subnormals against an independent computation, and the
  benchmark uses the same reported bound.

## 7. Traces in v2.0

- **Trace context** is always kept: records carry `trace_id`, `span_id`,
  `flags`; exemplars carry `trace_id`, `span_id`; `evidence-ref-v1` uses a
  hint `{"kind":"trace","query":"<32 hex>"}` (no schema change).
- **Levels:** `off` (default; spans are counted, no summary is written) and
  `summary`. `sampled`/`full` are rejected at configuration load in v2.0.
- **`span-summary-v1`** lines live in a traces stream. Every line has
  `"kind":"span_summary"` and `received_unix_nano`, plus `trace_id`,
  `span_id`, `parent_span_id?`, `flags`, `name`, `span_kind`,
  `start_time_unix_nano`, `duration_ns`, `status_code`, `res`, and at most 8
  allowlisted attributes. Summaries are produced only by the Clio span helper.
  A summary's time extent is `[start, start + duration_ns]` (checked); a
  window matches it on overlap, and frame/generation effective bounds use
  that extent.
- **Collection coverage:** `policy` rows in the stream database record owner
  sessions: each entry is `{from, to, mode}` where an open session's `to` is
  its latest durable heartbeat. When a new owner starts, it first closes the
  previous session at that session's last durable heartbeat and appends an
  explicit `{from: last_heartbeat, to: now, mode: "unknown"}` entry for the
  downtime, then opens its own session. When the 256-entry cap is reached,
  adjacent entries with the same mode are merged; if still full, the oldest
  entries are merged into one `unknown` entry — never into a known mode.
  Query output reports, per stream, the entries overlapping the window and
  `unknown` for any time not covered.

## 8. `event-v1` and its projection

`event-v1`, `verdict-v1`, `evidence-ref-v1` are unchanged
(`additionalProperties: false`). Projection to an OTel Event (used when
`clio emit` also logs locally) happens **after** the recursive sanitizer
(release doc §2):

| event-v1 | OTel Event |
|---|---|
| `created_at` | `time_unix_nano`, parsed by a checked RFC 3339 parser that keeps all nine fractional digits (further digits must be zero, otherwise the projection fails) and applies the offset; a date at or before the epoch (0 means "unknown" in OTel) or beyond `u64` nanoseconds makes the projection fail (`unrepresentable_time`, counted) while the event itself is still delivered |
| `source` | resource `service.name` |
| `machine` | resource `host.name` |
| `severity` | `severity_number` (1/5/9/13/17/21) and `severity_text` = original |
| — | `event_name = "clio.event"` |
| `title`, `body` | body kvlist `{"title":…, "body":…}` |
| `id`, `episode_key`, `tier`, `kind`, `triage_policy`, `target_url` | attributes `clio.event.<name>` |
| `labels.*` | `clio.event.label.<key>` |
| `actions` | `clio.event.actions` (array of kvlists) |
| `evidence_ref` | `clio.event.evidence_ref` (kvlist) |
| `attrs.*` | `clio.event.attr.<key>`; valid non-zero hex `attrs.trace_id`/`span_id` also set `trace_id`/`span_id`; integers outside int64 (valid in `event-v1`) use the local-only `bigint` wrapper (§3) |

Fixtures: `valid-event-critical.json` and its projection; an offset with nine
fractional digits; a valid event whose time is out of range.

**4 KiB payload guard:** every transport enforces that the final sanitized,
serialized UTF-8 payload is ≤ 4096 bytes; it truncates `body` (UTF-8 safe,
with `…`), then drops `attrs`, then `labels`; if still larger it fails with
`payload_too_large` before sending.

## 9. Physical origin identity

In v2.0 only the **journald** source sets `origin`, from the trusted journal
address fields that journald itself assigns: `{"journal": {"seqnum_id":
"<__SEQNUM_ID, 32 hex>", "seqnum": <__SEQNUM, u64>}}`, validated for form; it
is absent when either is missing or invalid. VictoriaLogs and other remote
sources never set it in v2.0, because field names alone do not authenticate
provenance. `origin` is never accepted from ingest input or legacy records.
Fan-out deduplication uses only equal `origin` values (query doc §5).

## 10. Legacy `record-v1`

### 10.1 Line classification

- **Legacy v1 directories** (read-only, storage §11) contain only v1 rows:
  every object with all of `ts_ms`, `level`, `service`, `msg` is a
  `record-v1` regardless of extra keys; anything else is invalid and
  counted.
- **v2 hot frames** (frame `body`) contain only record lines of the stream's
  signal; definitions live in the `definitions` table.
- **Metric streams have no frames or segments**: metric points live only in
  the `metric_points` table and change only through interval replacement.
- **v2 cold segments** (logs and traces streams only) begin with the generation's definition lines
  (canonical, compact, `clio_def` as the first key; keys a subset of
  {`clio_def`, `id`, `resource`, `resource_schema_url`, `scope`,
  `scope_schema_url`}), followed by record lines. By stream signal, a record
  line with `received_unix_nano` is a `record-v2` (logs), `metric-v1`
  (metrics), or — with `"kind":"span_summary"` — a `span-summary-v1`
  (traces). Anything else is invalid and counted. v1 rows never appear in v2
  streams.

### 10.2 Read mapping (lossless)

Rows read from legacy directories are presented as v2 records in query
output. The mapping keeps the v1 namespaces separately, so legacy filters
keep their exact results:

| v1 | v2 |
|---|---|
| `ts_ms` | `time_unix_nano = received_unix_nano = ts_ms × 10^6`; the original value is kept as `legacy.ts_ms`. If the multiplication overflows, the row is kept with **no** effective time: it is returned by queries without a time bound, filtered by `legacy.ts_ms` for millisecond bounds, and never used for metrics |
| `level` | `severity_number` 1/5/9/13/17/21; `severity_text` = original |
| `service` | resource `service.name` |
| `msg` | `body` |
| `fields.*` | `attributes.*`, **exactly** the original field map (integers outside int64 use the `bigint` wrapper) |
| `id`, `code`, `trace_id` | `legacy.id`, `legacy.code`, `legacy.trace_id`, verbatim; additionally `trace_id` is set if the v1 value is 32 hex and non-zero |
| any other top-level property | `legacy.extra.<name>`, verbatim (typed) |

Legacy filters run on the **original v1 values** (kept alongside the mapped
row), so `--where` compares exactly the text v1 compared, even for integers
beyond int64 or objects containing `@t`. Lossless mapping of extra top-level
properties requires the raw-row adapter method (query doc §4.2); the default
compatibility method sees only v1's typed `Record` and documents that extras
and absent-vs-null distinctions are lost.
Legacy query semantics on legacy rows (query doc §1): `--code` and
`--service` read the v1 namespaces (`legacy.code`, resource `service.name`),
and `--where key=value` reads exactly the original field map
(`attributes`), so results equal the v1 results on the same data.
