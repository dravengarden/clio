# Clio v2 query, aggregation, and ingest

Status: **Draft, revision 2** (after data/query review round 1). Part of the
[v2 design](v2-overview.md).

## 1. Filters

### 1.1 Legacy flags keep v1 semantics

- `--where key=value` (repeatable; for a repeated key the last value wins):
  textual equality on the record's **original field map** — `fields` for v1
  rows (presented as `attributes`, data model §10.2), `attributes` for v2
  rows. As in v1,
  a string value compares as itself and any other value compares as its
  compact JSON text.
- `--code`: legacy rows `legacy.code`; v2 rows `attributes["code"]`.
- `--service`: v1 `service`; v2 resource `service.name`.
- `--level`, `--contains`, `--from`/`--to` (inclusive millisecond bounds,
  converted exactly to nanoseconds).

### 1.2 New flags

`--event <name>`, `--trace-id <hex>`, `--attr k=v`, `--resource k=v`,
`--include-untimed`, and `--filter <expr>`.

### 1.3 `--filter` grammar

```text
expr    := or
or      := and ("or" and)*
and     := unary ("and" unary)*
unary   := "not" unary | "(" expr ")" | pred
pred    := path op literal | "exists" path
op      := "=" | "!=" | "<" | "<=" | ">" | ">=" | "=~" | "!~"
path    := "body" | "severity" | "event_name" | "trace_id" | "span_id"
         | "attributes" key | "resource" key | "scope.name"
key     := "." ident ("." ident)*  |  "[" string "]"
ident   := [A-Za-z_][A-Za-z0-9_-]*
literal := string | integer | decimal | "true" | "false" | "null"
string  := '"' (any char except '"' and '\' | '\' escape)* '"'   (JSON escapes)
integer := "-"? digit+                     (exact, i128 range)
decimal := "-"? digit+ "." digit+ exponent? | "-"? digit+ exponent
```

- `attributes.http.route` addresses the single flat key `http.route`; keys
  that contain other characters use `attributes["k with spaces"]`.
- **Missing vs. null:** a missing key makes every comparison false and
  `exists` false; a present `null` satisfies only `= null` and `exists`.
- **Numbers:** an integer literal is compared with an int64 value exactly,
  and with a double value by exact rational comparison (no conversion of
  the integer to double), so `9007199254740993` ≠ `9007199254740992.0`.
  Strings compare only with strings, booleans only with booleans.
- `severity` compares as an integer (`severity_number`).
- Regexes use the `regex` crate (linear time). Expressions ≤ 4 KiB, ≤ 64
  predicates, compiled regex size capped.
- Resource and scope predicates evaluate against resolved definitions.

## 2. Performance without dropping matches

- **Segment pruning** by sidecar: effective-time range, severity ranges,
  definitions, event names.
- **Byte prefilter.** Eligible literals are string operands of `=` or
  `--contains` on **line-resident paths only** (`body`, `attributes…`,
  `event_name`, `trace_id`, `span_id`) reachable from the root through `and`
  nodes only (never under `not`, `or`, `!=`, `!~`). Resource and scope
  predicates are never prefiltered (their values live in definition lines);
  numeric literals are never used. A line is skipped without parsing only if
  it contains no `\` and lacks an eligible literal (ASCII case-insensitive
  where the predicate is). A property test compares prefiltered and full
  evaluation over generated records, definitions, and expressions.
- **Parallel scan** with `std::thread::scope`; `--jobs` defaults to available
  parallelism capped at 8; results merged by effective time with the stable
  tie-breaker (source index, stream, generation, line number).
- **Early exit** for newest-first `--limit N`: N counts records after
  filtering and origin deduplication. The scan stops when the N-th result's
  time exceeds the maximum effective time of every unscanned input (sidecar
  max; sealed and active files are always scanned); the outcome then reports
  `limit_reached: true` (section 4).

## 3. Aggregation

- Group by `attributes…`, `resource…`, `scope.name`, `severity`,
  `event_name`, optional time buckets; numeric summary = count, sum, min,
  max, and an exponential histogram (data model §6.5).
- **Bounded memory** for interactive use: `--max-groups` (default 10 000) and
  `--max-key-bytes` (default 1 KiB); excess measurements go to one
  `__overflow__` group and the outcome reports `truncated.groups`.
  `--exact` keeps exact percentiles up to a sample cap (default 1 M) and
  reports `truncated.samples`. Emitting jobs use metric overflow instead
  (data model §6.4) and never apply `--max-groups`.
- `--emit-metrics` follows data model §6.2 and commits an interval only when
  its outcome is `complete` with no truncation of any kind.
- `clio metrics` reads committed metric intervals and merges them per data
  model §6.3.

## 4. Results, outcomes, and exit codes

### 4.1 Result type

Every read path — `SourceChain` queries **and** direct filesystem calls such
as the CLI's `aggregate_dir` — produces:

```text
QueryResultV2 {
  rows: [RecordV2 with query-local `res` keys],
  resources: { key -> definition },
  outcome: ScanOutcome,
}
ScanOutcome {
  coverage: complete | partial | unverified | failed,
  reasons: [missing_generation | lost_generation | retention |
            unresolved_definition | legacy_staging_present | backend_capped |
            malformed_rows_skipped | legacy_adapter | source_error | ...],
  limit_reached: bool,                       # user --limit hit
  truncated: { bytes, groups, samples },     # engine caps hit
  sources_tried: [ {name, kind, status, coverage, reasons, rows} ],  # every
                                                     # attempted, failed, or
                                                     # bypassed source
  max_generation_scanned, scan_started_at,
}
```

### 4.2 Source ports

- The existing `LogSource::query` port is unchanged. A new provided method
  `LogSource::query_v2` has a default implementation that calls `query`,
  maps v1 rows through data model §10.2, preserves the v1 truncation flag as
  `truncated.bytes`, and reports coverage `unverified` with reason
  `legacy_adapter`.
- Built-in sources implement `query_v2`:
  - `log_fs`: `complete` when the storage reader proves it (storage §10);
  - VictoriaLogs, journald, command: `complete` **only** if the adapter
    paginates through the whole requested window and observes exhaustion;
    a server-side limit, an input cap applied before local filtering, or
    skipped malformed rows yields `partial` (`backend_capped`,
    `malformed_rows_skipped`). In v2.0 these adapters report `unverified`
    whenever exhaustion is not proven.

### 4.3 Combining sources

- **Fallback mode** (sources in priority order): a source's result is
  accepted only if its coverage is `complete`; otherwise the chain records it
  and tries the next. If no source is complete, the result is the one with
  the best coverage (`partial` > `unverified` > `failed`, then priority),
  marked accordingly; rows from rejected attempts are not mixed in.
  `fallback_used` reports whether a lower-priority source served the result.
- **Fan-out mode:** rows from all sources are merged; the combined coverage
  is the **worst** coverage of any source, and reasons are unioned.

### 4.4 Exit codes (every output format)

| Outcome | Exit |
|---|---|
| `complete`, no `truncated.*` (a `limit_reached` alone is still 0) | 0 |
| `partial`, `unverified`, or any `truncated.*` | 3 |
| `failed` | 1 |
| usage error | 2 |

JSON output carries `"clio_output": 2`, `rows`, `resources`, `collection`
(trace policy coverage, data model §7), and the outcome. Consumers in other
repositories (agent skills, scripts) are updated in the same release; no v1
output shim before 1.0.

## 5. Multi-source deduplication

Multiplicity is preserved by default. The current collapse of fan-out records
on (ms, service, message) is removed. Records are merged only when:

- both carry equal `origin` identities (data model §9; journald only in v2.0);
- or the user passes `--dedupe heuristic`, which collapses records equal in
  effective time, resolved resource, body, attributes, event name, trace and
  span ids, and severity, and reports the count.

## 6. OTLP logs ingest

`clio ingest --stream <store>/<stream> --format otlp-json [FILE…]` reads
`ExportLogsServiceRequest` JSON documents (one per line, as written by the
OTel Collector file exporter, or from stdin) and writes them as the stream's
owner (storage §9 for the pipe variant).

- **Bounded decoding.** A streaming decoder enforces, before allocation: line
  ≤ 16 MiB, nesting depth ≤ 32, ≤ 100 000 log records per line. A line over a
  limit is rejected whole (`request_too_large`), counted, and skipped to the
  next newline; ingestion continues.
- **Wrong signal.** A line whose top-level keys are `resourceMetrics` or
  `resourceSpans` is rejected as `unsupported_signal`; a line with
  `resourceLogs: []` or `{}` is a valid empty request.
- **ProtoJSON numbers.** For 64-bit integer fields and `intValue`, accept
  decimal strings, JSON integers, and integral exponent forms (`"1e2"`,
  `1e2`) as ProtoJSON allows; the original token is range-checked exactly
  before conversion (never via a binary double). `null` means unset. Enums
  are integers (names rejected). `bytes` accept standard and URL-safe base64
  with or without padding. A `oneof` with two arms set is malformed.
- lowerCamelCase wire names; typed `AnyValue` arms map to data model §3;
  hex trace/span ids, each validated independently.
- Unknown fields and malformed items follow data model §2.
- Each distinct definition content becomes a definition; records are stored
  unchanged otherwise. `received_unix_nano` is set by the owner; `origin` is
  never accepted.
- Output `{accepted, rejected{reason}, unknown_fields}`; exit 3 if anything
  was rejected.

A read-only `otlp_file` source kind lets `clio query` read Collector
file-exporter output directly (`sources-v2`; `sources-v1` files remain
accepted). It uses the same decoder; rows without source timestamps are
untimed (data model §4). Its coverage is `complete` only when every line in
the file was decoded.

## 7. Benchmark gates

`just bench` (fixed seed, recorded machine, toolchain, settings; synthetic
corpus committed; a private real corpus may run locally only):

- **Equal work:** v1 and v2 runs end after all compression has committed and
  all files are synced; time includes compression. Single writer for both.
- **Equal results on shared semantics:** the corpus has unique (ms, service,
  message) keys so v1's collapse does not apply; counts, sums, min, and max
  are compared after normalizing v1's output (v1 average × count = sum).
  Ordering ties and overflow groups are excluded from equality. Quantiles are
  checked against an independent exact oracle within the bound computed from
  each histogram's scale and `zero_threshold`. Zero budget drops in both runs.
- **v2-only semantics** (multiplicity, overflow, untimed rows) are checked by
  a separate multiplicity-aware oracle.
- **Bytes:** total on-disk bytes of every file class, plus peak raw backlog.
- **Scenarios:** steady logs; resource churn (new service every 100
  records); high group cardinality; many small generations.
- **Gates vs. v1:** total bytes ≤ +5%; write+compress throughput ≥ −10%;
  query p50/p99 latency ≤ +10%; agg throughput ≥ −10%; agg peak memory bounded
  by `--max-groups`; catalogue memory ≤ 64 bytes per generation.
- **v2-only targets:** metric interval commit p99 ≤ 50 ms measured until the
  receipt is durable; histogram quantile error within the bound.
- If the byte gate fails, a short-key profile of the same fields is measured
  as the fallback.
