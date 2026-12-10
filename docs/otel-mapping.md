---
description: Describes the mapping between OpenTelemetry fields and Clio records, metric points, and legacy rows.
---

# OpenTelemetry mapping

Clio stores logs in the OpenTelemetry (OTel) logs data model and computes
metrics as OTel delta data points. This document maps Clio's local JSON to
the OTel model and explains the conversions Clio performs. Rationale is in
[design/data-model.md](design/data-model.md).

## `record` and `LogRecord`

A `record` line is a flattened OTel `LogRecord` in natural JSON with
snake-case field names. Resource and scope are not repeated on every line;
`res` points to a [definition line](#resource-and-scope-definitions).

| `record` field | OTel `LogRecord` field | Notes |
| --- | --- | --- |
| `time_unix_nano` | `time_unix_nano` | Optional; as provided by the source, never invented |
| `observed_time_unix_nano` | `observed_time_unix_nano` | Optional |
| `received_unix_nano` | — | Required; when the owner received the record (local only) |
| `severity_number` | `severity_number` | Optional; 1–24 |
| `severity_text` | `severity_text` | Optional |
| `body` | `body` | `AnyValue`, see [Values](#values) |
| `attributes` | `attributes` | JSON object; see [Values](#values) |
| `dropped_attributes_count` | `dropped_attributes_count` | Omitted when 0 |
| `trace_id` | `trace_id` | 32 lowercase hex characters; empty or all-zero means absent |
| `span_id` | `span_id` | 16 lowercase hex characters; empty or all-zero means absent |
| `flags` | `flags` | Omitted when 0 |
| `event_name` | `event_name` | Non-empty when present (OTLP 1.5.0 and later). A record with an event name is an OTel Event |
| `res` | resource + instrumentation scope | Definition id within the same file |

**Effective time** — used for ordering, `--from`/`--to`, segment indexes, and
retention — is the first non-zero of `time_unix_nano`,
`observed_time_unix_nano`, and `received_unix_nano`.

## Resource and scope definitions

```json
{"clio_def":"res","id":2,"resource":{"attributes":{"service.name":"api","host.name":"node-1"}},"resource_schema_url":"https://opentelemetry.io/schemas/1.26.0","scope":{"name":"api.http","version":"1.4.0"},"scope_schema_url":""}
```

| Definition field | OTel field |
| --- | --- |
| `resource.attributes` | `Resource.attributes` |
| `resource.dropped_attributes_count` | `Resource.dropped_attributes_count` |
| `resource_schema_url` | `ResourceLogs.schema_url` |
| `scope.name`, `scope.version`, `scope.attributes` | `InstrumentationScope` |
| `scope_schema_url` | `ScopeLogs.schema_url` |

The writer emits a definition line before the first record that references
it in each file, so every file is self-describing. Ids are file-local; a
later definition line with the same id replaces the earlier one for the lines
after it. Ingest batches carry their own batch-local ids, which the owner
maps to file ids.

`service.name` is the record's **service** in query output, `--service`, and
grouping. A record without a definition, or whose definition has no
`service.name`, has service `-`.

## Values

| OTel `AnyValue` | Local JSON |
| --- | --- |
| string, bool | JSON string, bool |
| int64 | Integer literal (parsed losslessly) |
| double | Number with `.` or an exponent (`1.0`) |
| NaN, +Infinity, −Infinity | `{"@t":"f64","v":"NaN"}` (or `"Infinity"`, `"-Infinity"`) |
| bytes | `{"@t":"bytes","v":"<base64>"}` |
| array | JSON array |
| kvlist | JSON object; if it contains the key `@t`, `{"@t":"kvlist","v":[[k,v],...]}` |
| empty | Omitted (`null` inside arrays and kvlists) |

Readers keep integers exact: Rust uses `serde_json`, Go `UseNumber`, Python
`int`, and the TypeScript SDK writes times as `bigint` and accepts `bigint`
attribute values without passing them through `number`.

## Severity

OTel severity number ranges map to Clio's six levels, which `--level`,
`level` in filters, segment indexes, and aggregation use:

| OTel range | OTel name | Clio level | Number Clio writes |
| --- | --- | --- | --- |
| 1–4 | TRACE | `trace` | 1 |
| 5–8 | DEBUG | `debug` | 5 |
| 9–12 | INFO | `info` | 9 |
| 13–16 | WARN | `warning` | 13 |
| 17–20 | ERROR | `error` | 17 |
| 21–24 | FATAL | `critical` | 21 |

When `severity_number` is absent or 0, the level is parsed from
`severity_text` (`trace`, `debug`, `info`, `warn`/`warning`,
`err`/`error`, `crit`/`critical`/`fatal`, case-insensitive); otherwise it is
`info`. The SDK `Logger` calls (`trace`, `debug`, `info`, `warn`, `error`,
`fatal`) write only the canonical number (1, 5, 9, 13, 17, 21) and omit
`severity_text`.

OTLP/JSON accepts `severityNumber` as a number or as an enum name such as
`SEVERITY_NUMBER_ERROR2` (= 18).

journald and VictoriaLogs rows carry syslog priorities: 0–2 → `critical`,
3 → `error`, 4 → `warning`, 5–6 → `info`, 7 → `debug`.

## OTLP/JSON logs import

`clio ingest --format otlp-json` reads `ExportLogsServiceRequest` documents,
one per line, as written by the OTel Collector file exporter:

- `resourceLogs[].resource` and `scopeLogs[].scope` become definitions; every
  `logRecords[]` entry becomes a `record` with `received_unix_nano` set to
  the ingest time.
- camelCase and snake_case field names are both accepted. Integers may be
  numbers, strings, or exact decimal/exponent forms (`"1.0"`, `"1.5e3"`).
- `traceId` and `spanId` are hex strings in OTLP/JSON and are stored
  lowercased.
- Unknown fields are ignored and counted (`unknown_fields`). A malformed
  record (invalid ids, out-of-range integers, unrepresentable values, nesting
  deeper than 32) is rejected and counted; valid siblings continue.
- Lines longer than 16 MiB are skipped and counted (`oversized_lines`).
- Documents containing `resourceMetrics` or `resourceSpans` are rejected as
  unsupported. OTLP metrics and traces import is deferred.

`clio query --file` and the `ndjson_file` source decode the same OTLP/JSON
lines directly, without ingesting them.

## Query projection

Query, tail, and aggregation output use a compact record shape (the same
shape Clio 0.1 used), projected from `record`:

| Output field | Source |
| --- | --- |
| `ts_ms` | Effective time in milliseconds |
| `level` | [Severity](#severity) |
| `service` | Definition `resource.attributes."service.name"`, else `-` |
| `code` | `attributes."legacy.code"`, else `event_name` |
| `id` | `attributes."legacy.id"` |
| `trace_id` | `trace_id` |
| `msg` | `body` if it is a string, else its JSON text |
| `fields` | `attributes`, plus `event_name`, `span_id`, `resource.<key>` for every resource attribute except `service.name`, and `scope.name` / `scope.version` |

These `fields` keys are also the paths that `--where`, `--filter`, and
`--group-by` see. See [query-language.md](query-language.md).

## Legacy rows

Legacy rows (the Clio 0.1 shape, `contracts/legacy-row.json`) read from
legacy directories keep their shape (`ts_ms`, `level`, `service`, `code`,
`id`, `trace_id`, `msg`, `fields`) in query output, and the 0.1 filters
(`--where`, `--code`, `--service`) behave as in Clio 0.1.

When a legacy row is written (`LogFsStore::write_legacy_row`,
`clio emit --dir`, or a legacy row sent to
`clio ingest`), it is stored as `record`:

| Legacy row field | `record` |
| --- | --- |
| `ts_ms` | `time_unix_nano` (× 1 000 000) |
| `level` | `severity_number` (canonical number) |
| `service` | Definition with `service.name` |
| `msg` | `body` |
| `fields` | `attributes` |
| `code` | `attributes."legacy.code"` |
| `id` | `attributes."legacy.id"` |
| `trace_id` | `trace_id` |

The projection above maps `legacy.code` and `legacy.id` back to `code` and
`id`, so consumers of legacy rows see the same values.

## Metric data points

`clio agg --emit-metrics` computes OTel **delta** data points per interval.
Interval `k` of width `I` (at least 10 s) covers `(k·I, (k+1)·I]`; every
point has `start_time_unix_nano = k·I` and `time_unix_nano = (k+1)·I`.

| Metric name | Kind | Value |
| --- | --- | --- |
| `<prefix>.records` | `sum` (delta, integer) | Matching records in the interval |
| `<prefix>.errors` | `sum` (delta, integer) | Matching records at `error` or above |
| `<prefix>.<metric-field>` | `exp_histogram` (delta) | Values of the numeric field |

`<prefix>` defaults to `clio.logs`. Point attributes are the `--group-by`
dimensions (string values). Per metric and interval at most `--max-points`
series exist (default 2000) including one overflow series with attributes
`{"otel.metric.overflow": true}`, the OTel cardinality-overflow convention.

One interval file:

```json
{
  "schema": "clio-metric-interval",
  "emitter": "api-logs",
  "job_hash": "9c1d2e3f4a5b6c7d",
  "interval_ms": 60000,
  "k": 29934198,
  "status": "complete",
  "coverage": {"complete": true, "unreadable_files": 0, "retention_gap": false},
  "computed_unix_nano": 1796051941000000000,
  "points": [
    {"name": "clio.logs.records", "attributes": {"service": "api", "level": "error"},
     "start_time_unix_nano": 1796051880000000000, "time_unix_nano": 1796051940000000000,
     "kind": "sum", "as_int": 12}
  ]
}
```

- `sum` and `gauge` values are `{"as_int": n}` or `{"as_double": x}` flattened
  into the point. Clio 0.2 itself emits only sums and histograms.
- `exp_histogram` points carry `scale`, `count`, `sum`, `min`, `max`,
  `zero_count`, `zero_threshold`, and `positive`/`negative` buckets
  (`offset`, `bucket_counts`), as in OTel. Recording starts at scale 20 and
  downscales to stay within 160 buckets.
- **Reading** (`clio metrics`): within one emitter, sums add across intervals
  (integers in 128 bits) and histograms merge by downscaling to a common
  scale (never below −10); histograms with different `zero_threshold`s are
  not merged and are counted as `unmerged`. Different emitters are kept apart
  unless `--combine-emitters` is given.
- **Quantiles** (p50/p95/p99) are the harmonic midpoint of the bucket holding
  the requested rank, clamped to `[min, max]`; the relative error is at most
  `(base − 1)/(base + 1)` with `base = 2^(2^−scale)` and is reported as
  `relative_error`.

## Not mapped in 0.2.0

- OTLP metrics and traces import.
- Span storage and span summaries; logs keep `trace_id`/`span_id` for
  correlation.
- `log.record.uid` (still in development upstream) is not interpreted.
