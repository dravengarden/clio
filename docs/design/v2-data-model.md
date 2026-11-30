# Clio v2 data model

Status: **Draft, revision 3** (after data/query review rounds 1–2). Part of the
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
  - unknown fields inside `Resource` or `InstrumentationScope` are treated
    the same way (ignored, counted); definition identity is computed over the
    known fields only, which is documented. `--strict-import` instead rejects
    such groups;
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
| kvlist | JSON object; **if any key is `@t`**, the kvlist is written as `{"@t":"kvlist","v":[["k",value],…]}` |
| `AnyValue` present with no arm set | `null` |
| `KeyValue` with **no** `value` submessage | `{"@t":"unset"}` |
| integer outside int64 (legacy v1 rows and event projections only; local) | `{"@t":"bigint","v":"<decimal>"}` |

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
| `res` | no | File-local definition id (section 5). |
| `origin` | no | Clio extension, set only by the journald source (section 9); stripped from ingest input. Local only. |
| `legacy` | no | Present only on rows read from legacy v1 directories (section 10). Never stored in v2 streams. |

- **Effective timestamp** = first non-zero of `time_unix_nano`,
  `observed_time_unix_nano`, `received_unix_nano`. Every record written by an
  owner has one. Rows read directly from an `otlp_file` source with both source
  timestamps zero have **no** effective time: they are excluded from
  time-windowed queries unless `--include-untimed` is given, and never feed
  metric emission. Migrated v1 rows with `ts_ms = 0` have effective time 0;
  they appear only in queries whose window includes 0 and never feed emission.
- `--level` operates on `severity_number`; records with only
  `severity_text` match no level filter but remain queryable.
- Unknown top-level keys: rejected by validators, ignored by readers.

## 5. Resource and scope definitions

File-local integer ids; each generation has one owner, so a counter is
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
`res`, `exemplars`, `received_unix_nano`, `emitter`, `interval_id`.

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
  object passed through the recursive sanitizer.

### 6.1 Intervals use OTLP boundaries

Interval `k ≥ 0` of width `I > 0` is `(k·I, (k+1)·I]` — start-exclusive,
end-inclusive, as OTLP defines delta points. An observation with effective
time `t ≥ 1` belongs to `k = ⌈t / I⌉ − 1` (checked integer arithmetic);
observations with `t = 0` are excluded from emission and counted. Emitted
points carry `start_time_unix_nano = k·I`, `time_unix_nano = (k+1)·I`, and
`interval_id = k`. Scans for an interval use exact nanosecond bounds
`(k·I, (k+1)·I]`, independent of the CLI's inclusive millisecond bounds.
Fixtures cover observations exactly at both endpoints.

### 6.2 Exactly-once emission (`clio agg --emit-metrics`)

- **Emitter identity** = (`emitter_id`, output `stream_uuid`, job definition
  hash, `I`, source set). The job definition hash covers the query and
  filter, grouping keys, aggregation operations, measured fields, metric
  names and units, and every output-affecting limit; the source set lists the
  stores/streams read. `stream_uuid` is a random id created with the emitter
  stream, so two stores running the same job are different emitters and
  their points are never added together. The emitter's stream is named
  `metrics.<emitter_id>` and its manifest records the full identity in an
  `emitter{…}` edit at creation (kept in every snapshot); reopening with a different identity is refused
  (`emitter_identity_mismatch`) — a changed job needs a new `emitter_id`.
- **Exhaustive sources only.** In v2.0, an emitter reads only `log_fs`
  streams on a durable (non-volatile) filesystem, scans each configured
  stream **completely** for the interval — no `--limit`, no `--top`, no
  early exit, no fallback (every configured stream must be scanned), no
  pruning by unauthenticated indexes — and requires every stream's coverage
  to be `complete` with no truncation and no overlapping quarantined or
  loss-acknowledged generation. Remote or capped sources cannot drive
  emission.
- **Interval-wide bounds during the scan:** ≤ `max_interval_points`
  (default 100 000) output points, ≤ 256 definitions, and ≤
  `max_interval_accumulator_bytes` (default 64 MiB). Exceeding a bound fails
  the interval before any byte is written; it records `interval_failed{k,
  reason}` and is reported `failed`, never receipted.
- **One interval = one frame** (storage §4): the definitions it needs, its
  points, then the commit line with `producer = emitter_id` and
  `seq = interval_id`. Preflight guarantees the whole frame fits one
  generation (the owner seals first if needed); a frame larger than
  `max_frame_bytes` fails the interval (`interval_too_large`, counted) before
  any byte is written. The interval is visible only once a storage frontier
  covers its frame (storage §5.4), so it is never split or partially
  visible; the emitter forces an immediate frontier tick after each interval.
- **Receipts** are manifest edits `receipt{interval_id, generation, frame,
  points}` recorded in the same frontier tick that makes the interval's frame
  durable; an interval with no observations is receipted with `points: 0`
  (committed-empty). On **every** start, owner recovery
  (storage §8 step 8) first records receipts for committed interval frames
  that lack one; only then does the emitter compute missing intervals.
  Receipts within the lookback horizon (default 24 h) survive manifest
  compaction **and retention of their generations**, so within the horizon
  absence of a receipt proves the interval was never committed, and it is
  retried (backfill). A receipt whose generation was quarantined reports that
  interval as `lost`; one whose generation was pruned by retention reports
  `expired`; neither is re-emitted.
- The emitter processes every missing complete interval in the horizon,
  oldest first. Complete means `(k+1)·I ≤ now − lateness` (default 2 m) and
  the scan outcome for exactly that interval is `complete` and not truncated.
- **Limitation:** records that arrive after an interval was committed are not
  reflected and are not counted in v2.0 (no durable arrival cursor). This is
  stated in the capability matrix.
- Pipe replays of interval frames carry both identities (storage §4); the
  owner checks the interval receipt as well as the producer sequence before
  admitting a replay.
- **SDK meters** are best-effort: they aggregate in memory and write each
  closed interval as one frame — the Rust meter directly through the
  embedded owner of its emitter stream, Go/Python/Node meters as one ingest
  batch marked `metric_interval` (storage §9.2). The portable TypeScript entry
  (Workers) has no meter; Workers report through events. An interval becomes
  visible exactly when its frame commits.
  Measurements of an interval not yet sent are lost on a crash; such loss
  cannot be measured and is reported as `unknown` coverage for that emitter.

### 6.3 Merge

Series identity = (`emitter`, `name`, `unit`, `type`, `temporality`,
`is_monotonic`, resolved resource and scope, `attributes`).

- **Within one emitter:** committed intervals never overlap; `sum` and
  `exp_histogram` add across intervals; `gauge` returns `last` by default, or
  `min`/`max`/`avg` (ties on equal end time broken by larger `interval_id`,
  then by later generation).
- **Across emitters:** never added by default, because two emitters may have
  aggregated the same observations. `clio metrics --combine-emitters a,b`
  adds them only when the caller asserts disjointness, and only over windows
  aligned to every emitter's interval width.
- **Window alignment:** a `clio metrics` window includes only intervals fully
  inside it; if the window bisects an interval of any emitter read, that
  interval is excluded and the outcome is `partial` (`unaligned_window`).
- Only `sum` and `exp_histogram` are ever added; points flagged
  no-recorded-value are skipped for every type.
- `exp_histogram` merge: before allocating, compute the combined index span
  at the lower scale and decrement the scale until each sign fits `MaxSize`;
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
buckets, zero bucket, positive buckets in value order). A non-zero bucket
`(lo, hi]` with `hi = lo·base` returns the harmonic midpoint computed as
`lo · (2·base / (1 + base))` (sign-adjusted), which cannot overflow when `lo`
and `hi` are finite; its relative error is at most `(base−1)/(base+1)`,
`base = 2^(2^−scale)`. Bucket bounds and the estimate are computed in log space (`log2`
of the bucket index scaled by `2^−scale`) and converted once; when the
rounded estimate falls outside the normal binary64 range, the output reports
the **actual** relative error of the rounded estimate for that bucket
instead of the nominal bound. The zero bucket returns
0 with absolute error ≤ `zero_threshold`. Results are clamped to `[min, max]`
when present. An empty histogram returns no quantiles. Output reports
`scale`, the bound, and `zero_threshold`; tests cover extreme exponents and
subnormals against an independent computation.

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
  window matches it on overlap, and sidecar/frontier effective bounds use
  that extent.
- **Collection coverage:** manifest `policy{…}` edits (kept in snapshots for
  the retention window) record owner sessions: each entry is `{from, to, mode}` where an open session's `to` is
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
| `created_at` | `time_unix_nano`, parsed by a checked RFC 3339 parser that keeps all nine fractional digits and applies the offset; a date before the epoch or beyond `u64` nanoseconds makes the projection fail (`unrepresentable_time`, counted) while the event itself is still delivered |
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
- **v2 streams** (all signals): an object whose keys are a subset of
  {`clio_def`, `id`, `resource`, `resource_schema_url`, `scope`,
  `scope_schema_url`}, including `clio_def` with a known kind and `id`, is a
  definition (section 5); an object whose only key is `clio_commit` with a
  valid envelope (storage §4) is a commit line; otherwise, by stream signal, an object
  with `received_unix_nano` is a `record-v2` (logs), `metric-v1` (metrics),
  or — with `"kind":"span_summary"` — a `span-summary-v1` (traces). Anything
  else is invalid and counted. v1 rows never appear in v2 streams.

### 10.2 Read mapping (lossless)

Rows read from legacy directories are presented as v2 records in query
output. The mapping keeps the v1 namespaces separately, so legacy filters
keep their exact results:

| v1 | v2 |
|---|---|
| `ts_ms` | `time_unix_nano = received_unix_nano = ts_ms × 10^6` (checked; overflow ⇒ row skipped and counted, coverage `partial`) |
| `level` | `severity_number` 1/5/9/13/17/21; `severity_text` = original |
| `service` | resource `service.name` |
| `msg` | `body` |
| `fields.*` | `attributes.*`, **exactly** the original field map (integers outside int64 use the `bigint` wrapper) |
| `id`, `code`, `trace_id` | `legacy.id`, `legacy.code`, `legacy.trace_id`, verbatim; additionally `trace_id` is set if the v1 value is 32 hex and non-zero |
| any other top-level property | `legacy.extra.<name>`, verbatim (typed) |

Legacy query semantics on legacy rows (query doc §1): `--code` and
`--service` read the v1 namespaces (`legacy.code`, resource `service.name`),
and `--where key=value` reads exactly the original field map
(`attributes`), so results equal the v1 results on the same data.
