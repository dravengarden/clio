---
description: Records the historical 0.2 design for telemetry records, metrics, and legacy row mapping.
---

# Vela data model

Status: **Draft, revision 7** (aligned with the file-based storage,
revision 10). Part of the [design](overview.md).

## 1. Upstream baseline

Verified on 2026-11-30 against `opentelemetry-proto` `main` and the OTel
specification; phase 2 pins exact releases in `docs/otel-mapping.md`.

| Fact | Status |
|---|---|
| `LogRecord`: `time_unix_nano`, `observed_time_unix_nano`, `severity_number`, `severity_text`, `body`, `attributes`, `dropped_attributes_count`, `flags`, `trace_id` (16 B), `span_id` (8 B), `event_name` (since OTLP v1.5.0) | Logs data model **Stable** |
| A record with a non-empty `EventName` is an Event | Stable |
| Severity ranges TRACE 1–4, DEBUG 5–8, INFO 9–12, WARN 13–16, ERROR 17–20, FATAL 21–24 | Stable |
| Sum, Gauge, ExponentialHistogram data points; cardinality overflow attribute `otel.metric.overflow=true` | Stable |
| `log.record.uid` (equal ids mean duplicates) | Development; not used for legacy ids |

## 2. Import fidelity

- OTLP/JSON logs (`vela ingest --format otlp-json`) are stored as received:
  all `LogRecord` fields, resource and scope (with attributes, dropped counts,
  schema URLs), unchanged. Unknown fields are ignored and counted; malformed
  items (invalid ids, out-of-range integers, unrepresentable values) are
  rejected and counted; valid siblings continue.
- Vela-generated data applies Vela's limits when it is created and records
  them in `dropped_*_count`.

## 3. Values

Records are JSON lines. Natural JSON is used, with a small wrapper where JSON
would lose information:

| `AnyValue` | Local JSON |
|---|---|
| string, bool, array, kvlist | JSON string, bool, array, object |
| int64 | integer literal |
| double | number with `.` or exponent (`1.0`) |
| NaN / ±Infinity | `{"@t":"f64","v":"NaN"}` |
| bytes | `{"@t":"bytes","v":"<base64>"}` |

A kvlist that itself contains the key `@t` is written as
`{"@t":"kvlist","v":[[k,v],…]}`. Readers parse integers losslessly (Rust
`serde_json`, Go `UseNumber`, Python `int`); the TS SDK parses large
integers as `bigint` and writes them without going through `number`.

The logging APIs accept only these value types, so a log call cannot carry
an arbitrary object: Rust `vela_core::AttrValue` (`Str`, `Int`, `Float`,
`Bool`, `Bytes`, `Array`), Go `vela.AttrValue` built with `StringValue`,
`IntValue`, `FloatValue`, `BoolValue`, `BytesValue`, `ArrayValue`,
TypeScript `AttrValue` (`string | number | bigint | boolean | Uint8Array` or
an array of these; integral numbers are written as integers), and Python
`str`, `int`, `float`, `bool`, `bytes`, or lists and tuples of these. A `Resource`
becomes a definition (§5) with `service.name` plus its attributes and an
optional scope name; a typed event (`LogEvent`, or `defineEvent` in
TypeScript) sets `event_name`, the severity, and the attributes.

## 4. `record`

```json
{"time_unix_nano":1796028773002000000,"received_unix_nano":1796028773002104000,"severity_number":17,"severity_text":"ERROR","body":"upstream timeout","attributes":{"http.request.method":"GET"},"trace_id":"5b8efff798038103d269b633813fc60c","span_id":"eee19b7ec3c1b174","res":2}
```

| Field | Required | Notes |
|---|---|---|
| `time_unix_nano`, `observed_time_unix_nano` | no | As provided by the source; never invented. |
| `received_unix_nano` | yes | When the owner received the record (local only). |
| `severity_number`, `severity_text` | no | As provided. |
| `body`, `attributes`, `dropped_attributes_count` | no | Values per §3. |
| `trace_id`, `span_id`, `flags` | no | Lowercase hex; empty or all-zero means absent. |
| `event_name` | no | Non-empty when present. |
| `res` | no | Resource/scope definition id within the file (§5). |

Stored lines can be compact: they leave out members that the rest of the
record implies and mark them in `vela_c`, which replaces `received_unix_nano`
([storage.md](../storage.md#lines)). Readers restore them, so every reader sees
the record above.

**Effective time** (ordering, filtering, retention) is the first non-zero of
`time_unix_nano`, `observed_time_unix_nano`, `received_unix_nano`.

## 5. Resource and scope definitions

Resource and scope are written once per file, not on every record:

```json
{"vela_def":"res","id":2,"resource":{"attributes":{"service.name":"api","host.name":"node-1"}},"resource_schema_url":"","scope":{"name":"api.http","version":"1.4.0"},"scope_schema_url":""}
```

The writer emits a definition line before the first record that references
it in each file, so every active file and segment is self-describing.
Readers decode a file in order: a definition applies to the lines after it
until a later definition line with the same id replaces it (a new owner that
reuses an active file starts its ids again and re-emits its definitions). Ingest
batches carry their own definitions with batch-local ids, which the owner
maps to file ids. Query output returns a `resources`
dictionary with query-local keys.

## 6. Metrics

0.2.0 stores metrics that Vela computes: delta `sum`, `gauge`, and delta
`exp_histogram`, following the OTel data-point fields. OTLP metric import is
deferred.

### 6.1 Intervals

Interval `k` of width `I` (≥ 10 s) covers `(k·I, (k+1)·I]`, matching OTLP
delta semantics; points carry `start_time_unix_nano = k·I` and
`time_unix_nano = (k+1)·I`.

### 6.2 Idempotent emission (`vela agg --emit-metrics`)

- An emitter is identified by `emitter_id` plus a hash of its job definition
  (query, grouping, aggregations, names, width); reopening its stream with a
  different definition is refused, so a changed job needs a new id.
- Computing interval `k` **replaces** it: the emitter writes the interval's
  points and the scan's coverage to `metrics/<emitter>/<k>.json` via a
  temporary file and an atomic rename (storage §8). An interval can never be
  counted twice.
- Each run recomputes the intervals inside `recompute_window` (default
  2 × lateness + one interval, lateness 2 min) and any interval whose
  coverage was partial, so late records are picked up; records arriving
  later than that are not reflected.
- Memory is bounded while scanning: once an interval holds
  `max_points_per_metric − 1` series, further new series are added to the
  overflow series (§6.4), so a run never needs more than that many
  accumulators per interval.
- A recomputation whose input coverage is **weaker** than the stored
  interval's (for example because retention removed some input) keeps the
  stored points and marks the interval `stale` with the reason; only an equal
  or better scan replaces it.
- Inputs are log streams, scanned completely for the interval.
- SDK meters (best effort) aggregate in memory and write each closed interval
  the same way (Rust directly, Go/Python/Node as an ingest
  `metric_interval` batch of ≤ 9 000 points); the emitter id includes the
  process's `service.instance.id`. Measurements not yet written are lost on a
  crash.

### 6.3 Reading metrics

- `vela metrics` reports each interval in the window as `complete`,
  `partial`, `stale`, or `missing`; anything but `complete` makes the result
  `partial`.
- Within one emitter, `sum` and `exp_histogram` add across intervals and
  `gauge` returns the last value (or min/max/avg). Different emitters are not
  added unless `--combine-emitters` is given.
- Exponential histograms merge by downscaling to a common scale (never below
  −10); different `zero_threshold`s are kept separate. Integer sums
  accumulate in 128 bits.

### 6.4 Cardinality and quantiles

- Per metric and interval at most `max_points_per_metric` (default 2000)
  series including one overflow series with attributes
  `{"otel.metric.overflow": true}`; attributes outside the metric's
  allowlist are removed and counted.
- A quantile is estimated as the harmonic midpoint of the bucket holding the
  requested rank (relative error ≤ `(base−1)/(base+1)`,
  `base = 2^(2^−scale)`), clamped to `[min, max]`.

## 7. Traces in 0.2.0

- Logs keep `trace_id`/`span_id` always; evidence references may carry a
  trace hint `{"kind":"trace","query":"<trace id>"}`.
- Trace levels: `off` (default) and `summary`. A `span summary` line
  (`"kind":"span_summary"`, trace and span ids, parent, name, kind, start,
  duration, status, `res`, ≤ 8 allowlisted attributes) is written by the Vela
  span helper into a traces stream. `sampled` and `full` are later work.
- The writer records trace-level changes as `{"vela_policy":…}` lines in the
  traces stream, and query output lists those periods.

## 8. `event`

`event`, `verdict`, and `evidence-ref` are unchanged. When
`vela emit` also logs an event locally it is projected to an OTel Event:
`created_at` → `time_unix_nano`; `source` → `service.name`; `machine` →
`host.name`; severity → `severity_number` (1/5/9/13/17/21) plus the original
text; `event_name = "vela.event"`; title and body → body; the remaining
fields → attributes under `vela.event.*`. Every transport checks the
**final serialized** payload against 4 KiB and trims in a fixed order — body,
then `attrs`, `labels`, evidence hint `query`/`locator` values, `actions` —
and returns `payload_too_large` if the required fields alone exceed it.

## 9. Legacy rows

Legacy rows (Vela 0.1, `contracts/legacy-row.json`) read from legacy
directories are shown like `record` lines: `ts_ms` → time,
`level` → severity, `service` → `service.name`, `msg` → body, `fields` →
attributes, and `id`, `code`, `trace_id` → `legacy.id`, `legacy.code`,
`legacy.trace_id` (a valid hex `trace_id` is also set as `trace_id`). Legacy
filters (`--where`, `--code`, `--service`) behave as in 0.1.
