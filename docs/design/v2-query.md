# Clio v2 query, aggregation, and ingest

Status: **Draft, revision 3** (after data/query review rounds 1–2). Part of the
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
- `--level`, `--contains`, `--from`/`--to`: inclusive millisecond bounds,
  evaluated as `from_ms ≤ floor(effective_ns / 10^6) ≤ to_ms`, so the whole
  final millisecond is included. (Emission uses its own nanosecond
  intervals, data model §6.1.)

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
- **Numbers:** every numeric literal — integer or decimal — is parsed as an
  **exact rational** (a decimal literal is never rounded to binary64),
  represented as a bounded significand (≤ 40 decimal digits) and a decimal
  exponent (|e| ≤ 400); longer literals are a parse error. Comparisons use the
  significand/exponent form (and a double's exact binary expansion) without
  materializing powers of ten, so work is bounded. The OTLP decoder applies the
  same representation and limits to integer tokens before its range check.
  Stored int64, `bigint`, and finite double values are also exact rationals,
  so every comparison, in either operand order, is exact: `9007199254740993`
  ≠ `9007199254740992.0`, and stored `9007199254740992` ≠ literal
  `9007199254740993.0`. Non-finite stored doubles compare unequal to every
  literal and satisfy no ordering predicate.
  Strings compare only with strings, booleans only with booleans.
- `severity` compares as an integer (`severity_number`).
- Regexes use the `regex` crate (linear time). Expressions ≤ 4 KiB, ≤ 64
  predicates, compiled regex size capped.
- Resource and scope predicates evaluate against resolved definitions.

## 2. Performance without dropping matches

- **Segment pruning** by authenticated sidecar indexes (effective-time range,
  severity ranges, definitions, event names) skips a segment only when the
  **entire** predicate is provably false for it: each index answers
  true/false/unknown per atomic predicate, and the expression is evaluated in
  three-valued logic; an omitted index yields unknown. A property test
  compares indexed and full scans for disjunction, negation, and service-name
  normalization.
- **Byte prefilter.** Applied only to **canonical v2 data rows** (never to
  legacy sources, whose ids and spellings are normalized after parsing).
  Control lines are written canonically — compact JSON with `clio_def` or
  `clio_commit` as the **first** key (enforced by the writer and rejected
  otherwise by the reader) — and any line containing the bytes `"clio_def"`
  or `"clio_commit"` is always parsed, so frame counts and definitions stay
  correct. Eligible literals are string operands of `=`
  or `--contains` on `body`, `attributes…`, or `event_name`, reachable from
  the root through `and` nodes only (never under `not`, `or`, `!=`, `!~`);
  `trace_id`/`span_id` literals are lowercased first, matching the stored
  canonical form. Resource and scope
  predicates are never prefiltered (their values live in definition lines);
  numeric literals are never used. A line is skipped without parsing only if
  it contains no `\` and lacks an eligible literal (ASCII case-insensitive
  where the predicate is). A property test compares prefiltered and full
  evaluation over generated records, definitions, and expressions.
- **Parallel scan** with `std::thread::scope`; `--jobs` defaults to available
  parallelism capped at 8; results merged by effective time with the stable
  tie-breaker (source index, stream, generation, line number).
- **Early exit** for newest-first `--limit N`: N counts records after
  filtering and **after the selected deduplication mode** (origin or
  heuristic); if deduplication removes rows, scanning continues until N
  survivors or exhaustion. The scan stops when the N-th result's
  time exceeds the maximum effective time of every unscanned input (sidecar
  max; sealed and active files are always scanned); the outcome then reports
  `limit_reached: true` (section 4).

## 3. Aggregation

- Group by `attributes…`, `resource…`, `scope.name`, `severity`,
  `event_name`, optional time buckets; numeric summary = count, sum, min,
  max, and an exponential histogram (data model §6.5).
- **Bounded memory** for interactive use: `--max-groups` (default 10 000),
  `--max-key-bytes` (default 1 KiB), and a **query-wide** accumulator budget
  (default 512 MiB, shared across groups and worker threads); excess
  measurements go to one `__overflow__` group and the outcome reports
  `truncated.groups`. `--exact` keeps exact percentiles up to a sample cap
  that is **query-wide** (default 1 M values total) and reports
  `truncated.samples`.
- **Bounded output:** the serialized result — rows **and** the `resources`
  dictionary — is capped by `max_bytes` (default 256 KiB); rows that would
  exceed it are omitted and `truncated.bytes` is set. Emitting jobs use metric overflow instead
  (data model §6.4) and never apply `--max-groups`.
- `--emit-metrics` follows data model §6.2: it disables `--limit`, `--top`,
  early exit, and fallback, scans every configured stream completely, and
  commits an interval only when every stream's outcome is `complete` with no
  truncation of any kind.
- `clio metrics` reads committed metric intervals and merges them per data
  model §6.3.

## 4. Results, outcomes, and exit codes

### 4.1 Result types

Every read path — `SourceChain` queries **and** direct calls such as the
CLI's `aggregate_dir` — returns one shared outcome with an operation-specific
payload:

```text
QueryResultV2 { rows: [QueryRow], resources: {key -> definition}, outcome }
AggResultV2   { groups: [Group], resources, outcome }
QueryRow      = record-v2 fields, with `received_unix_nano` optional
                (absent for rows read from read-only sources such as
                otlp_file) and `res` rewritten to a query-local key
ScanOutcome {
  coverage: complete | partial | unverified | failed,
  reasons: [missing_generation | lost_generation | retention |
            unresolved_definition | legacy_staging_present |
            legacy_unpaired_entry | backend_capped | legacy_capped |
            malformed_rows_skipped | corrupt_sidecar | unaligned_window |
            source_error | ...],
  limit_reached: bool,                 # user --limit hit
  truncated: { bytes, groups, samples },
  sources_tried: [ {name, kind, status: used|failed|bypassed|skipped,
                    coverage, reasons, rows, truncated} ],
  streams: [ {stream, manifest_seq, max_generation_scanned} ],
  scan_started_at,
}
```

### 4.2 Source ports

- The existing `LogSource::query` port is unchanged. A new provided method
  `LogSource::query_v2(&QuerySpecV2)` has a default implementation that
  pushes down the subset of the request that `QuerySpec` can express
  conservatively (time widened to whole milliseconds, level, service,
  contains), calls `query`, maps rows through data model §10.2, then applies
  the **full** v2 predicate (including `--filter`, resource predicates, and
  exact bounds) to the mapped rows, so no false matches are returned. The v1
  truncation flag becomes reason `legacy_capped` (cause unknown) with
  coverage `unverified`.
- Built-in sources implement `query_v2`:
  - `log_fs`: `complete` when the storage reader proves it (storage §10);
  - VictoriaLogs, journald, command: `complete` **only** if the adapter
    paginates through the whole requested window, observes exhaustion,
    **and** has evidence that the backend retains the window (journald: the
    earliest retained entry of the matched journal files precedes the window
    start; VictoriaLogs: the configured retention covers it); otherwise
    `unverified`. A server-side limit, an input cap applied before local
    filtering, or skipped malformed rows yields `partial` (`backend_capped`,
    `malformed_rows_skipped`). Legacy adapters are `unverified` regardless of
    their truncation flag.

### 4.3 Combining sources

A source result is **good** if its coverage is `complete` and nothing is
truncated (a user `limit_reached` alone is still good).

- **Fallback mode** (priority order): the first good result is used and
  later sources are `skipped`. If none is good, the result is the best one by
  (coverage `complete` > `partial` > `unverified` > `failed`, then fewer
  truncations, then priority); rows of other attempts are never mixed in;
  the final outcome takes that result's coverage, and any truncation makes it
  `partial`.
- **Fan-out mode:** rows from all sources are merged.

| Source outcomes in a fan-out | Combined coverage |
|---|---|
| all good | `complete` |
| at least one `failed` and at least one usable | `partial` (`source_error`) |
| all `failed` | `failed` |
| otherwise | worst of `partial`/`unverified`; any truncation ⇒ `partial` |

Reasons are unioned; `backend_capped` (a known server limit) and
`unverified` (exhaustion not proven) stay distinct.

### 4.4 Exit codes (every output format)

| Outcome | Exit |
|---|---|
| `complete`, no `truncated.*` (a `limit_reached` alone is still 0) | 0 |
| `partial` or `unverified` (truncation always yields `partial`) | 3 |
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

- **Bounded decoding, validated before writing.** A streaming decoder
  enforces, before allocation: line ≤ 16 MiB, nesting depth ≤ 32, ≤ 100 000
  log records per line. Each request line is **fully decoded and validated
  in memory before its first frame is written**; a line over a limit is
  rejected whole (`request_too_large`), counted, and skipped to the next
  newline. A valid request may span several storage frames; if a later frame
  fails to write (for example `ENOSPC`), the command reports the exact
  accepted and failed record counts for that request rather than claiming
  whole-request rejection.
- **Wrong signal.** A line whose top-level keys are `resourceMetrics` or
  `resourceSpans` is rejected as `unsupported_signal`; a line with
  `resourceLogs: []` or `{}` is a valid empty request.
- **ProtoJSON numbers.** For 64-bit integer fields and `intValue`, accept
  any numeric token or numeric string whose **mathematical value is an
  integer** — `"12"`, `12`, `1e2`, `"1e2"`, `1.0`, `"1.0"` — checking
  integrality and the destination range exactly on the token (never via a
  binary double); `1.5` is rejected. Fixtures cover each form. `null` means unset. Enums
  are integers (names rejected). `bytes` accept standard and URL-safe base64
  with or without padding. A `oneof` with two arms set is malformed.
- lowerCamelCase wire names; typed `AnyValue` arms map to data model §3;
  hex trace/span ids, each validated independently.
- Unknown fields and malformed items follow data model §2.
- Each distinct definition content becomes a definition; records are stored
  unchanged otherwise. `received_unix_nano` is set by the owner; `origin` is
  never accepted.
- Output `{durable, failed, uncertain, rejected{reason}, unknown_fields}`:
  `durable` records are covered by a frontier; `failed` records hit a write
  failure (`ENOSPC`, …) before their frame committed; `uncertain` records
  were written when a fatal sync error stopped the owner. The command
  finishes a final frontier tick before reporting. Exit 0 only when every
  input record is `durable`; 3 when some are rejected or failed; 1 when any
  are uncertain (the owner stopped).

A read-only `otlp_file` source kind lets `clio query` read Collector
file-exporter output directly (`sources-v2`; `sources-v1` files remain
accepted). It uses the same decoder; rows without source timestamps are
untimed (data model §4). Its coverage is `complete` only when every line in
the file was decoded and no record inside a decoded line was skipped.

**Layout detection for `log_fs`.** A `log_fs` source (including unchanged
`sources-v1` files and `--dir`) detects the layout read-only by **distinct
name formats**: v2 artifacts are `CURRENT`, `PUBLISHED`, `MANIFEST-<20
digits>`, and `{active,sealed,seg}-<20 digits>.*`; v1 artifacts are
`active.jsonl`, `.rotating-*`, and `seg-<min>-<max>-<seq>.jsonl.zst` with
v1 sidecars. Only v2 artifacts with a valid `CURRENT` ⇒ v2 stream; v2
artifacts without a valid manifest pointer ⇒ **damaged v2** (`failed`,
`manifest_missing`), never legacy; only v1 artifacts ⇒ legacy reader
(storage §11); both kinds ⇒ `failed` (`ambiguous_layout`).
`log_fs_legacy` forces the legacy reader. Tests cover an unchanged v1 config
and `--dir` against a legacy directory.

## 7. Benchmark gates

`just bench` (fixed seed, recorded machine, toolchain, settings; synthetic
corpus committed; a private real corpus may run locally only):

- **Equal work:** v1 and v2 runs end after all compression has committed and
  all files are synced; time includes compression. Single writer for both.
- **Equal results on shared semantics:** the corpus has unique (ms, service,
  message) keys so v1's collapse does not apply; record counts, min, and max
  are compared with v1; **sums** are compared against an independent exact
  oracle (not reconstructed from v1's average). Row comparisons use identical
  unpaginated row sets (or explicitly aligned pages); ordering ties and
  overflow groups are excluded from equality. Quantiles are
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
