# Changelog

All notable changes to Clio are documented here. Clio is pre-1.0; this file
records release-level changes. Every package (crates, npm, PyPI, Go module)
shares one version.

## [Unreleased]

## [0.2.0] - 2026-11-30

### Highlights

- **Low application impact, measured.** `just bench` checks the gates at
  10 000 records/s of ~200-byte records: `log` p50 ≈ 0.3 µs and p99 ≈ 1.3 µs
  on the calling thread, writer CPU ≈ 1 % of one core, write amplification
  ≈ 1.03 (Linux x86_64; numbers vary by machine).
- **OpenTelemetry-native records.** Local logs are stored as `record-v2`, a
  flattened OTel `LogRecord` (times, severity, body, attributes, trace and
  span ids, event name) whose resource and scope are written once per file.
- **A single-owner plain-file store.** Each stream directory has exactly one
  writer holding `owner.lock`. Records are appended about once per second
  without `fsync`; finished files become immutable zstd segments completed by
  an index rename. Logging never blocks the caller.
- **Honest query results.** `clio query` reports `coverage`
  (`complete`, `unverified`, `partial`, `unavailable`), the reasons, and every
  source tried, and its exit code says whether the answer can be trusted.
- **Boolean filters.** `--filter` accepts expressions such as
  `level >= warning and attributes.http.route =~ '^/v1' and resource.k8s.namespace.name = prod`.
- **Idempotent metrics.** `clio agg --emit-metrics` writes OTel delta
  interval files that are atomically replaced on recomputation and never
  double-count; `clio metrics` reads them back with per-interval status.
- **OTLP logs ingest.** `clio ingest --format otlp-json` stores OTel Collector
  file-exporter output as received.
- **SDKs for four languages.** Rust embeds the store; Go, Node, and Python
  use a best-effort ingest client that feeds a `clio ingest` child process.

### Added

- `clio-fs`: v2 layout (`active-<n>.jsonl`, `seg-<n>.jsonl.zst`,
  `seg-<n>.idx.json`, `policy.json`, `pruned.json`, `owner.lock`), startup
  recovery that only removes incomplete work, background compression rate
  limited to 32 MiB/s, retention by effective time and total bytes, and the
  non-blocking `AsyncLogWriter` / `LogHandle` with a bounded 32 MiB queue and
  drop counters.
- `record-v2` with per-file resource/scope definition lines
  (`{"clio_def":"res",...}`), effective time (source time, else observed,
  else received), and lossless JSON values (`{"@t":"bytes"|"f64"|"kvlist"}`).
- `clio query --filter EXPR` and `clio agg --filter EXPR` with paths over
  body, severity, service, code, trace id, attributes, `resource.<key>`, and
  `scope.name`/`scope.version`; comparison, regex (linear time), `exists`,
  `and`/`or`/`not`, and parentheses.
- `clio query --file FILE...` (read-only, `.zst` supported) over Clio lines,
  OTLP/JSON logs requests, or arbitrary JSON lines with `--map`; the
  `ndjson_file` source kind in `sources.json`.
- Retention watermark (`pruned.json`): a query or metric interval whose window
  reaches into data already removed by retention is reported as `partial`.
- `clio agg --emit-metrics --out DIR --emitter ID [--interval 60s]
  [--metric-prefix clio.logs] [--max-points 2000]`, producing
  `<prefix>.records` and `<prefix>.errors` delta sums and an optional
  `<prefix>.<field>` exponential histogram per group, with an
  `otel.metric.overflow` series beyond the cardinality cap.
- `clio metrics` with `complete`/`partial`/`stale`/`missing` interval status,
  `--emitter`, `--name`, and `--combine-emitters`.
- `clio ingest --stream DIR [--format ndjson|otlp-json] [FILE...]` with the
  framed batch protocol (`{"batch":<seq>,"lines":<n>}` header, one JSON reply
  per batch on stdout).
- `clio-otlp` crate: bounded OTLP/JSON logs decoder (16 MiB lines, nesting
  depth 32, all ProtoJSON integer forms).
- Go `IngestClient` (`StartIngest`), TypeScript `IngestClient`
  (`@dravengarden/clio-core/node`), and the new Python package `clio-sdk`
  with contracts, redaction, `EpisodeBudget`, HTTP and Unix-socket
  transports, and `IngestClient`.
- `RecordV2`, `Definition`, `serviceDefinition`/`ServiceDefinition`/
  `service_definition`, `newRecord`/`NewRecord`/`new_record`, and
  `severityNumber` helpers in every SDK.

### Changed

- **Breaking:** `clio query --json` output carries `"clio_output": 2`. The
  v1 coverage value `fallback` is gone; coverage is now `complete`,
  `unverified`, `partial`, or `unavailable`, and a `reasons` array explains
  anything less than complete.
- **Breaking:** `clio query` and `clio metrics` exit `3` when the result is
  partial or unverified and `1` when no source answered (previously always
  `0`). Scripts that treat any non-zero exit as fatal must accept `3`.
- **Breaking:** journald, VictoriaLogs, and command sources report
  `unverified` because they cannot prove completeness. In fallback mode the
  first answer with records wins, in priority order; when every source is
  empty, coverage is the weakest of the sources asked.
- **Breaking:** writers produce the v2 layout only. Opening a v1 directory
  (`active.jsonl`, `seg-<min>-<max>-<seq>.jsonl.zst`) for writing or running
  `clio maintain` on it fails with a legacy-layout error. v1 directories stay
  readable by `clio query`, `agg`, `tail`, and `stats`.
- **Breaking:** `clio emit --dir` and `clio ingest` refuse a directory that
  another process owns (`stream is owned by another process`). `clio
  maintain` on an owned stream reports `owner_busy: true` and changes nothing.
- v1 segments are read using payload names derived from the sidecar file name
  instead of trusting the sidecar's `file` field.
- The TypeScript Service Binding transport requires an explicit endpoint URL;
  no default endpoint is built in.

### Removed

- **Breaking:** Go `OpenAppendWriter` / `AppendWriter`, which appended to a
  shared v1 `active.jsonl` and could lose records when maintenance rotated the
  file. Upgrade: stop the v1 maintenance timer and the application, switch to
  `clio.StartIngest` with a new stream directory, and keep the old directory
  as a read-only query source until its data expires. See
  [docs/runbook.md](docs/runbook.md#cut-over-from-a-v1-directory).

### Known limitations

- Traces: logs keep `trace_id` and `span_id`, but span summaries and trace
  levels are not shipped in 0.2.0; sampled and full span storage are deferred.
- OTLP metrics and traces import are deferred; `clio ingest` rejects such
  documents as unsupported.
- Metrics are computed by Clio from logs only: delta sums and exponential
  histograms. SDK meters and gauge emission are not yet available.
- Ingest is best effort: no retries; a batch without a reply when the child
  exits is counted as unknown and the client restarts the child at most three
  times per minute.
- `clio agg` reports scan counters (including unreadable segments) but not a
  coverage value or exit code `3`, and keeps one accumulator per group.
- Queries scan files sequentially; there is no byte prefilter or parallel
  scan yet.
- The CLI ships for Linux x86_64/aarch64 (static musl) and macOS on Apple
  silicon only. There is no Intel macOS or Windows build.

## [0.1.0] - 2026-11-28

### Highlights

- First public cut of the multi-language core: `event-v1`, `verdict-v1`,
  `evidence-ref-v1`, `record-v1`, and `sources-v1` contracts verified in Rust,
  TypeScript, and Go against shared fixtures.
- `LogFs`: append-only `active.jsonl` plus zstd cold segments with sidecar
  metadata for decompression-free pruning.
- `clio` CLI with `query`, `agg`, `stats`, `tail`, `maintain`, `emit`, and
  `validate`; multi-source fallback and fan-out over `log_fs`, VictoriaLogs,
  journald, and commands; default `sources.json` discovery; RFC 3339 bounds.

### Known limitations

- `clio maintain` could rename `active.jsonl` while a writer still held it,
  losing later writes. Fixed by the single-owner design in 0.2.0.
