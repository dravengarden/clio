# Clio roadmap

This is the public planning surface for Clio. It describes capability
boundaries, not delivery dates. A feature moves to **Available** only when its
contract, failure behaviour, and tests are documented. Every item is judged
against the design principle: very-high-probability reliability, minimal
application impact, and no complexity for rare losses.

## Status definitions

| Status | Meaning |
| --- | --- |
| Available | Shipped with a documented contract and tests |
| Planned | Direction accepted; not yet implemented |
| Deferred | Intentionally outside the current product boundary |
| Non-goal | Will not be built; contradicts the design principle |

## Available in 0.2.0

- Single-owner plain-file store with crash consistency at file granularity,
  background compression, and retention by age and bytes.
- `record` (OTel `LogRecord`) with per-file resource/scope definitions;
  read-only compatibility with legacy (0.1) directories.
- `clio query` over stores, NDJSON/OTLP files, journald, VictoriaLogs, and
  commands with fallback and fan-out, `--filter` expressions, explicit
  coverage, and exit codes `0`/`3`/`1`.
- `clio agg` grouping with p50/p95/p99, and idempotent metric intervals via
  `--emit-metrics` read back by `clio metrics`.
- OTLP/JSON logs ingest; one explicit typed `Logger` API (typed attributes
  and events) in every SDK: an embedded writer for Rust and a best-effort
  `Sink` for Go, Node, and Python.
- `event` / `verdict` / `evidence-ref` contracts, redaction, storm
  budgets, and HTTP, Unix-socket, and Service Binding transports.
- CLI packages for Linux x86_64/aarch64 and macOS Apple silicon.

## Planned

### Query performance

- **Parallel scans** across files (bounded thread count), merged by effective
  time.
- **Byte prefilter** for `--contains` and string equality in pure `and`
  chains, skipping lines that cannot match before JSON parsing.
- **Newest-first early exit refinements** for `--limit N`, extending today's
  index-based segment skipping so scans stop as soon as no unscanned file can
  hold a newer match.
- Richer segment indexes (event names, received-time range) for pruning.
- Dedicated filter flags (`--event`, `--trace-id`, `--attr`, `--resource`) as
  shorthands for `--filter` expressions.

### Aggregation and metrics

- A bounded group count with an overflow group and coverage/exit codes for
  `clio agg` output.
- SDK meters (best-effort in-memory instruments that write closed intervals)
  and gauge points.
- Configurable lateness and interval-file retention for `--emit-metrics`.

### Sources

- A `composite` source kind (a fan-out group that behaves as one source) and
  optional `--dedupe`, including journald entry merging across sources.

### Store maintenance

- `clio maintain --verify`, renaming damaged segments with a `~` suffix
  (journald style) so they are skipped without rescanning.
- Lower OS CPU and I/O priority for background compression.

### Traces

- Span summaries (`span summary`) written by a span helper into a traces
  stream, with `off` and `summary` trace levels recorded in the stream.

## Deferred

- **OTLP metrics and traces import.** `clio ingest` accepts OTLP logs only.
- **Sampled and full trace storage.**
- **A receiver daemon** (OTLP/HTTP or gRPC listener) and OTLP export. Clio
  stays a library plus CLI with no network listener.
- **At-least-once ingest.** The ingest pipe is best effort by design; retries
  and acknowledgements beyond the batch reply are not planned for now.
- **Multiple writers per stream.**
- **Migration of legacy stores.** Legacy (0.1) directories remain read-only
  until their data expires.
- **Windows** builds, and Intel macOS CLI builds.

## Non-goals

- Exactly-once delivery, write-ahead logs, or `fsync` per record.
- Automatic repair of damaged files.
- Shipping raw logs to a central service by default.
