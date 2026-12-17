---
description: Records the historical query, aggregation, ingest, and performance design.
---

# Vela query, aggregation, and ingest

Status: **Draft, revision 7** (aligned with the file-based storage,
revision 10). Part of the [design](overview.md).

## 1. Filters

- Existing flags keep their 0.1 meaning: `--from/--to` (inclusive
  milliseconds), `--level`, `--service`, `--code`, `--contains`, and
  repeatable `--where key=value` (equality on the record's attributes, or the
  legacy row field map for legacy rows).
- New flags: `--event`, `--trace-id`, `--attr k=v`, `--resource k=v`, and
  `--filter <expr>`:

```text
expr  := or ;  or := and ("or" and)* ;  and := unary ("and" unary)*
unary := "not" unary | "(" expr ")" | pred
pred  := path op literal | "exists" path
op    := = | != | < | <= | > | >= | =~ | !~
path  := body | severity | event_name | trace_id | span_id
       | attributes.<key> | attributes["<key>"] | resource.<key> | scope.name
literal := "string" | number | true | false | null
```

- `resource.<key>` and `scope.name`/`scope.version` read the record's
  definition; query output shows them as `resource.<key>` and `scope.*`
  fields (`service.name` is the record's service).
- Regexes use the linear-time `regex` crate; expressions are limited in size.
- Numbers compare numerically; strings only with strings. A missing key makes
  comparisons false.

## 2. Performance

- **Pruning:** segments whose index (time range, severity counts, services,
  event names) cannot match are skipped without decompressing them. In others,
  only the blocks that can match are read. Counts by service and level need no
  records at all.
- **Byte prefilter:** for `--contains` and string equality on the body or an
  attribute that every match must satisfy (a pure `and` chain), lines that do
  not contain the literal bytes are skipped before JSON parsing, using the
  same ASCII case folding as the predicate (the 0.1 `--contains` folds case); lines
  with JSON escapes (`\`) are always parsed, and the full predicate always
  runs on the lines that pass. Service pruning by index uses the same
  equivalence as row matching (`api` matches `api.service`).
- **Parallel scan** across files (default up to 8 threads), merged by
  effective time.
- **Early exit** for newest-first `--limit N` once no unscanned segment
  can hold a newer record.

## 3. Aggregation

- `vela agg` groups by attributes, resource attributes, severity, event name,
  and time buckets, and computes count, sum, min, max, and an exponential
  histogram for quantiles.
- Memory is bounded: `--max-groups` (default 10 000) with an `__overflow__`
  group, and a query-wide accumulator budget (default 512 MiB).
- `--emit-metrics` writes metric intervals as described in data model §6.2.

## 4. Results and sources

- Every result carries an outcome: `coverage` (`complete`, `partial`, or
  `unverified`), `reasons`, whether a `--limit` or a cap truncated it, and
  `sources_tried`.
- `log_fs` streams report `complete` when nothing was missing. Remote sources
  (journald, VictoriaLogs, command) cannot prove completeness and report
  `unverified`.
- **Fallback:** sources are tried in priority order; the first result with
  records is used (an empty complete result never wins over records, since
  sources may hold different data); when all are empty, coverage is the
  weakest of the sources asked.
  **Fan-out:** rows from all sources are merged; coverage is the weakest of
  them.
- Records from the same journald entry (same `__SEQNUM_ID`/`__SEQNUM`) are
  merged across sources; other records are never deduplicated unless
  `--dedupe` is given.
- A `composite` source kind (`mode: fanout`, `members`) behaves as one
  source; the legacy cutover uses a composite of the old directory and the
  new stream.
- Exit codes: `0` complete, `3` partial or unverified, `1` failure, `2` usage.
- The existing `LogSource` trait is unchanged; a new method takes a full
  query request. Adapters declare which predicates they can evaluate; the default
  implementation passes the part expressible with the 0.1 flags down **without** a result
  limit, applies every remaining predicate locally, then applies the limit,
  and reports `unverified`. An adapter that caps rows before local filtering
  reports `partial`.
- The JSON output carries no format-version field; Vela is pre-1.0 and
  consumers are updated in the same release as the output.

## 5. `log_fs` layout detection

A `log_fs` source reads both layouts in the same directory listing: store
files (`active-<n>.jsonl`, `seg-<n>.jsonl.zst` + `.idx.json`) and legacy (0.1)
files (`active.jsonl`, `seg-<min>-<max>-<seq>.jsonl.zst` + legacy sidecars). A plain
NDJSON file can be queried directly with `vela query --file` (read-only;
legacy rows and `record` lines detected automatically, other JSON lines via `--map`).

## 6. OTLP logs ingest

`vela ingest --stream <dir> --format otlp-json [FILE…]` reads
`ExportLogsServiceRequest` documents (one per line, as written by the OTel
Collector file exporter, or from stdin), decodes them with bounded memory
(line ≤ 16 MiB, nesting ≤ 32), and writes them as the stream owner.
ProtoJSON number forms (strings, exponents, `1.0`) are accepted when the
value is an in-range integer; files containing metrics or spans are rejected
as unsupported. The command prints counts of committed, rejected, and failed
records.

`vela query --file` (and the `ndjson_file` source) also reads Collector
output directly: lines that are OTLP/JSON logs requests are decoded with the
same decoder.

## 7. Benchmark gates

`just bench` on a synthetic corpus (fixed seed):

- **Application impact:** embedded `Logger` call p99 ≤ 2 µs; writer CPU ≤ 2% of
  one core at 10 000 records/s of 200-byte records; no `fsync` per commit.
- **Bytes written** to disk per input byte ≤ 1.2 (0.1 ≈ 1.1); total disk
  footprint ≤ 0.1 + 5%.
- **Query and agg:** p50/p99 latency and throughput within 10% of 0.1 on the
  same data, with identical counts, sums, min, and max.
- Quantile estimates within the stated relative error.
