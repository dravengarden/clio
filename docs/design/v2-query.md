# Clio v2 query, aggregation, and ingest

Status: **Draft**. Part of the [v2 design](v2-overview.md).

## 1. Filters

Existing flags keep their exact semantics:

- repeatable `--where key=value`: equality on the record's **field map** —
  `fields.key` for v1 records, `attributes.key` for v2 records — for every
  key, including `service`, `code`, and `id`;
- `--code`, `--service`, `--level`, `--contains`, `--from`/`--to`.

New flags: `--event <name>`, `--trace-id <hex>`, `--attr k=v`,
`--resource k=v`, and `--filter <expr>`:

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
evaluated against resolved definitions, never raw line bytes. Comparisons
between an integer and a double compare numerically; strings compare only
with strings.

## 2. Performance without dropping matches

- **Segment pruning** by sidecar: effective-time range, severity ranges,
  definitions, event names.
- **Byte prefilter** only for *necessary positive string literals*: operands
  of string `=` or `--contains` reachable from the root through `and` nodes
  only (never under `not`, `or`, `!=`, `!~`). Numeric literals are never
  used. A line is skipped without parsing only if it contains no `\` and lacks
  a necessary literal (ASCII case-insensitive when the predicate is). A
  property test compares prefiltered and full evaluation over generated
  records and expressions.
- **Parallel scan** with `std::thread::scope`; `--jobs` defaults to available
  parallelism capped at 8; results merged by effective time.
- **Early exit** for newest-first `--limit N`: stop only when the N-th
  result's time exceeds the maximum effective time of every unscanned input
  (sidecar max; sealed and active files are always scanned).

## 3. Aggregation

- Group by `attributes.*`, `resource.*`, `scope.name`, `severity`,
  `event_name`, optional time buckets; numeric summary = count, sum, min,
  max, and an exponential histogram (data model §6.5).
- **Bounded memory:** `--max-groups` (default 10 000) and `--max-key-bytes`
  (default 1 KiB). Excess measurements go to one `__overflow__` group and the
  output reports `groups_truncated: true`. `--exact` keeps exact percentiles
  up to a sample cap (default 1 M) and reports truncation.
- `--emit-metrics` follows data model §6.2 and refuses to commit an interval
  whose scan outcome (section 4) is not `complete` or is truncated in any way
  (results, groups, samples).
- `clio metrics` reads committed metric intervals and merges them per data
  model §6.3.

## 4. Scan outcome and coverage

Every read path — `SourceChain` queries **and** direct filesystem calls such
as the CLI's `aggregate_dir` — returns the same outcome type:

```text
ScanOutcome { coverage: complete | partial | failed,
              reasons: [missing_generation | lost_generation | retention |
                        unresolved_definition | legacy_staging_present |
                        source_error | ...],
              truncated: { records, groups, samples, bytes },
              max_generation_scanned, scan_started_at }
```

- **Backward-compatible port.** The existing `LogSource::query` signature is
  unchanged. A new provided method `LogSource::query_outcome` has a default
  implementation that calls `query` and reports coverage `unverified`.
  Built-in sources override it. `SourceChain` uses `query_outcome`.
  `--emit-metrics` requires `complete`, so external adapters that do not
  implement the method can be queried but cannot drive metric emission.
- **Output:** JSON gains `"clio_output": 2`, `resources`, `collection`
  (trace policy coverage), and per-source `coverage`/`reasons`.
- **Exit codes** for every output format: `0` complete and untruncated
  (`fallback_used` says whether a lower-priority source served it), `3`
  partial or truncated, `1` failure, `2` usage error.
- Consumers in other repositories (agent skills, scripts) are updated in the
  same release; no v1 output shim before 1.0.

## 5. Multi-source deduplication

Multiplicity is preserved by default. The current collapse of fan-out records
on (ms, service, message) is removed. Records are merged only when:

- both carry equal `origin` identities (data model §9), which only trusted
  source adapters set; or
- the user passes `--dedupe heuristic`, which collapses records equal in
  effective time, resolved resource, body, attributes, event name, trace and
  span ids, and severity, and reports the count.

## 6. OTLP logs ingest

`clio ingest --stream <store>/<stream> --format otlp-json [FILE…]` reads
`ExportLogsServiceRequest` JSON documents (one per line, as written by the
OTel Collector file exporter, or from stdin) and writes them as the stream's
owner (storage §9 for the pipe variant). Decoding rules:

- lowerCamelCase wire names; typed `AnyValue` arms map to data model §3;
  64-bit integers accepted as decimal strings or JSON integers and
  range-checked; enums as integers (names rejected); hex trace/span ids.
- Unknown fields ignored and counted; malformed items rejected whole and
  counted (data model §2).
- Each distinct (resource, resource schema URL, scope, scope schema URL)
  becomes a definition; records are stored unchanged otherwise.
- `received_unix_nano` is set by the owner; `origin` is never accepted.
- The command reports `{accepted, rejected, unknown_fields}` and exits `3` if
  anything was rejected.

A read-only `otlp_file` source kind lets `clio query` read Collector
file-exporter output directly (`sources-v2`; `sources-v1` files remain
accepted).

## 7. Benchmark gates

`just bench` (fixed seed, recorded machine, toolchain, settings; synthetic
corpus committed; a private real corpus may run locally only):

- **Equal work:** v1 and v2 runs end after all compression has committed and
  all files are synced; time includes compression. Single writer for both
  (v1's multi-writer path loses data).
- **Equal results:** same retained record count; identical results for a
  fixed query set; for aggregations, identical counts, sums, min, and max.
  Approximate quantiles are not compared with v1's estimator; they are
  checked against an independent exact oracle within the reported bound. Zero
  budget drops in both runs.
- **Bytes:** total on-disk bytes of every file class, plus peak raw backlog.
- **Scenarios:** steady logs; resource churn (new service every 100
  records); high group cardinality; many small generations (catalogue memory
  bound, storage §8).
- **Gates vs. v1:** total bytes ≤ +5%; write+compress throughput ≥ −10%;
  query p50/p99 latency ≤ +10%; agg throughput ≥ −10%; agg peak memory bounded
  by `--max-groups`; catalogue memory ≤ 64 bytes per generation.
- **v2-only targets:** metric interval commit p99 ≤ 50 ms; histogram quantile
  error within the reported bound in every scenario.
- If the byte gate fails, a short-key profile of the same fields is measured
  as the fallback.
