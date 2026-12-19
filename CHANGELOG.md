# Changelog

All notable changes to Vela are documented here. Vela was called Clio up to
0.3.0, and is pre-1.0; this file
records release-level changes. Every CLI distribution channel (GitHub Release archives, crates.io, npm, PyPI)
shares one lockstep version.

## [Unreleased]

### Added

- `vela maintain --force-compact --config FILE` merges all blocks of raw metrics of a
  stopped server. It deletes no samples.
- Reproducible reads with `capture_snapshot` and `snapshot`, and
  `vela snapshot capture|verify`. Results state `reproducible` or
  `snapshot_expired` with reasons.
- Durable log and trace stream pins with `vela pin create|list|release` and the
  opt-in, host-scoped `[pins_api]`.
- `semi_join` and `left_join` assertion modes with typed `value_filter`.
- Validated reference configuration profiles outside Core under
  `examples/profiles/` (`infra-ops`, `agent-dev`, `frontier-eval`) and
  `docs/profiles.md`.
- `vela maintain --verify` reads every sealed segment in full and reports the
  damaged ones.
- `[limits]` in `vela.toml` bounds the threads, memory, connections, ingest rate,
  write rate and background work of `vela serve`. Every field is optional, and
  requests over a limit are refused as a whole with `Retry-After`. `GET /stats`
  and `vela capabilities` show each limit, its use and how often it was reached.
- Every command that reads stored data accepts the compute limit options, and
  the profile `interactive` with up to 4 threads is the default where someone
  waits for the answer. `vela serve` uses `[compute.limits]` for remote queries.
- `vela pull status` reports how far journal acquisition is behind and exits 1
  when it is late, stopped or in a gap.

### Changed

- New log and trace segments are columnar, `seg-<n>.col`. A store takes about half
  the space that it took, and queries read only the columns and blocks they need.
  On a million records, an attribute equality went from 470 to 14 ms, a count by an
  attribute from 518 to 16 ms, and the largest error groups from 7.6 s to 55 ms.
  One trace among a million spans went from 190 to 5 ms. Sealing takes more CPU
  time than before. Existing segments are read as before. `zstdcat` does not read
  the new ones, but `vela query --file` does. Older versions of Vela report them
  as missing input: do not downgrade a store that has them.
- `vela metrics query` evaluates `sum`, `avg`, `min`, `max` and `count` of rates and
  other functions over time series by series. A rate over an hour with
  289 series for each of 10 targets went from 80 to 35 ms.
- Log and trace stores take less disk. Records leave out members that the rest
  of the record implies (span start and duration, default span flags, the
  observed time, the canonical severity text and default redaction provenance)
  in compact lines with `vela_c`, and an active file of at least 64 KiB that has
  received nothing for `seal_idle_seconds` (default 60) is sealed and
  compressed. Older Vela
  versions report compact lines as unreadable: do not read a store with an
  older `vela` or downgrade after upgrading.
- Log queries and `vela agg` skip stored lines that cannot match before parsing
  them, and check the integrity of several segments at a time. On a corpus of 2
  million records a text search took a fifth of the time and a lookup by trace
  id half. Results and the stored format are unchanged.
- `vela errors top` and `vela errors show` take about a fifth of the time, and
  less with `--service`.
- Log ingest needs about a third of the CPU time, and trace ingest two thirds.
  Attribute names and ordinary text skip the redaction rules that cannot match
  them, with the same output. A record is written as JSON once. Sealing reads
  records in place and makes both search indexes in one pass over the text.
- Segments are compressed with the fast strategy of zstd at level 3 and take 3%
  to 14% less space. They remain ordinary zstd files.
- `vela metrics query` is about five times as fast for gauges and more than twenty
  times as fast for rates and quantiles over many series. It reads blocks with
  several threads, and only the columns that a query evaluates. Counters and
  histograms are evaluated from these columns, and records that are not in a
  block yet are parsed only if the query selects them. Queries of a host with
  10,000 series take at most a third of the time. The process
  remembers up to 4 MiB of facts about series that it checked. Results are
  unchanged.
- Log queries check the lines of a file that is not a segment yet several times as
  fast. Where no line can match, they search the text as a whole. A trace id
  lookup takes about a third less CPU time.
- Queries measure how long their work takes and what starting a thread costs on
  the machine, and start another thread only if it saves twice that. `max_threads`
  is the most they use. Small queries need less CPU time, and slow cores of a
  hybrid CPU get less of the work. `vela metrics query` also evaluates the steps
  of a range with several threads. The answer, and where it ends if a limit is
  reached, do not depend on their number.
- Metric ingest needs less than a third of the CPU time, and accepts more than
  twice as many points per second from one sender. Labels are parsed and written
  once, and blocks are made from the records in memory. The write-ahead log grows
  to 4 MiB of records, from 1 MiB, before it becomes a block. Records for past
  hours are merged once none arrived for 30 seconds, not after every request. The
  process keeps up to 2 MiB of parsed labels. The stored format is unchanged.
- New segments get a block index, `seg-<n>.blocks`. Queries read only the parts
  of a segment that can match, and count by service and level from the index. On
  2 million records, a trace id lookup went from 101 to 17 ms, the newest errors
  of a service from 92 to 18 ms, a rare phrase from 476 to 40 ms and a count by
  service from 376 to 16 ms. Among 800,000 spans, one trace went from 84 to 18 ms
  and the 20 slowest spans from 286 to 33 ms. Segments take about 2% more space,
  ingest no more CPU time. Existing segments are read as before, and older
  versions can read new ones.
- A query reports damage in the parts of a segment that it reads, no longer in
  all segments. New segments end with a seal trailer that binds their indexes,
  so a query no longer reads a whole segment to trust its index, and `vela
  serve` no longer rereads segments. `vela maintain --verify` reads them all on
  demand, also while `vela serve` runs, and records nothing.
- `--where key=value` and string equalities in `--filter` skip the blocks of a
  segment that lack the value. Among 1.5 million records, an absent `user.id`
  went from 450 to 4 ms; the block index grows from 3.9 to 5.7 B per record.
- Reading a stored record no longer copies it. Compressing a segment and every
  query that parses records needs less CPU time.

### Removed

- **Breaking:** the off-host shipping stack that was added after 0.3.0 and never
  published in a release. A Cloudflare-native event Hub for alerts, host
  liveness and an authenticated query gateway replaces it in a later release;
  raw data stays on the hosts.
  - The `[hub]` and `[relay]` sections of `vela.toml`, `/v1/import/batch` and
    `/v1/relay/*`. `vela config check` rejects these sections.
  - `vela ship` and its configuration.
  - Raw L0 off-host export and import (ADR-0009, `allow_raw_relay`,
    `allow_raw_l0`, `l0_record_v1`).
  - The edge Worker under `edge/cloudflare`: the relay, the D1 summary Hub, the
    Doorbell, `/v1/usage` cost accounting, edge artifacts, HTTPS fan-out to
    leaf targets, static `AUTH` tokens, D1 migrations and Cron Triggers. Only
    the `vela-wasm` bridge and its parity tests remain.

### Fixed

- After a power loss, a log or trace file that was shorter than its newest recorded
  length was not read at all. The part that had been synced is read again, and the
  loss is reported.
- With `sync_interval = "0s"`, a log or trace request whose sync failed was still
  answered with 200. It gets a non-retryable 500. `vela serve` exits with an error
  if the last sync at shutdown failed, where it reported a clean drain.
- A raw metric sync that failed once could be taken for done when it was tried
  again, although the kernel had dropped the data. A failed seal could also keep
  the durable position from moving on.
- Background compression no longer replaces a segment whose records differ from the
  raw file of the same generation.
- Requests for metrics that are committed together no longer share the limit of 128
  partitions, and each has its own frame in the write-ahead log.
- Two separate losses of one source no longer count as a loss of all the time in
  between. Retention of a raw file records the time of its newest record, not that of
  the last write to it. A query of recent metrics is not charged for the
  records of other series.
- Queries report a damaged search filter that they had to ignore, and list a directory
  again if a file was sealed meanwhile.
- `--filter` compares integers and doubles exactly. Beyond 2^53 unequal numbers could
  be equal.
- `vela metrics query` with more matching series than its limit could panic.
- Counter functions over a subquery bridged the end of a series, or missed a
  restart, if it was between two steps.
- `absent()` took a healthy scrape as proof for services that it does not collect,
  if the service was excluded with `!=`, `=~` or `!~`.
- `sum` and `avg` of histograms without buckets lost their counts, and
  `histogram_quantile(1, ...)` of a rate could have no answer.
- The minimum and maximum of nothing but NaN are NaN, not infinite. `topk`,
  `bottomk` and `quantile` no longer depend on the sign of a NaN, and `clamp` keeps
  it.
- Raw metrics could lose a block of acknowledged samples when the server restarted.
  While blocks were merged, a new block could get the name of a file that the
  merge wrote next. The next start reported the lost samples as a damaged frame.
  No release had this fault.
- `vela slow top`, `vela status`, `vela compare` and the `errors.top`,
  `errors.show` and `episodes` query operations read every record in the
  requested range. They saw only the newest 2,048 to 16,384 records of each
  stream, and all but `status` and `compare` still claimed `complete` coverage.
- `vela agg`, `vela stats` and `vela tail` refuse a directory that holds several
  streams. They reported an empty stream with `complete` coverage.
- `vela metrics query` refused histograms by an estimate of their buckets that was
  about ten times too high, and stopped at the memory limit because it counted the
  labels of a series again for every sample. Queries over some hundred series
  with windows of an hour, and quantiles over as many histograms, now answer.
  Recent records, not yet in a block, no longer count as one series each.
- The memory estimate of `vela metrics query` charged a query for all series that
  share a part of a block with the selected ones, and 1 KiB for each sample. The
  `constrained` profile, which is the default in a pipe, refused one gauge over
  some hours. It now charges what the query keeps, 256 bytes for each number.
- `vela serve` no longer reads every retained segment again after each rotation
  and on each sweep. The cost grew with the amount of stored data. Only a
  segment that changed, or is about to be removed, is read.
- Uncompressed OTLP Protobuf batches over about 128 KiB are stored in full. The
  decoder rejected the last records of ordinary batches and reported them only
  as a partial success.
- `vela pull` recovers from journal and delivery failures without a restart.
  It stops only after 10 uncertain deliveries, a refused group or a gap.
- `vela pull` no longer stops permanently at a journal entry above 128 KiB. It
  stores the entry's metadata with `journal.message_omitted` and continues.
- `GET /stats` no longer rereads every retained segment each second while polled.
  Disk totals refresh in the background at most once per minute.
- `vela serve` reads the body of a request that it refuses for lack of memory.
  Senders saw a closed connection instead of `503` and `Retry-After`, and some
  gave up.
- `vela pull` honors `503` with `Retry-After` when a busy collector closes the
  socket before reading the request body, instead of stopping on the reset.

## [0.3.0] - 2026-12-02

### Highlights

- **Single-binary OpenTelemetry local telemetry blackbox (`clio serve`).**
  Accepts standard OTLP/HTTP (`application/x-protobuf` and `application/json`,
  including multi-member `Content-Encoding: gzip`) on loopback TCP
  (`127.0.0.1:4318`) and/or a local Unix domain socket (`0660`), storing logs,
  delta/gauge metrics, and policy-filtered traces directly into local plain
  files with zero proprietary language SDKs.
- **Zero-SPOF offline correlation (`clio trace <trace_id>`).** Correlates
  spans and logs across local `traces/` and `logs/` stream directories (plus
  optional `--dir` and `--sources` inputs) into a single chronological timeline
  with explicit `coverage` (`complete`, `partial`, `unavailable`).
- **Decoupled HTTP-only remote sinks (`[[remote.otlp]]`, `[[remote.webhook]]`,
  `[[remote.command]]`).** Disabled by default; each sink runs on a bounded
  queue and dedicated worker with explicit attribute allowlisting, recursive
  key-aware secret redaction, `<= 4 KiB` webhook capping, delivery-settled
  `EpisodeBudget` storm protection, `flush_interval` OTLP batching,
  send-boundary hourly byte budgets, and per-attempt HMAC-SHA256 signing.
- **OpenAPI 3.1 contract & preflight tooling.** Added `spec/openapi.yaml`,
  deterministic webhook signing vector `spec/vectors/webhook-signed.json`,
  `clio config check` (validating TOML, runtime `Policy` invariants, secret
  files, and directory writability in one pass), and `clio webhook test`.

### Breaking changes

- **Removed proprietary Go, TypeScript, and Python SDK packages** (`go/`,
  `ts/`, `python/`, `@dravengarden/clio-core`, `clio-sdk`, `go/vX.Y.Z`) and
  `clio-transport`. Applications now instrument with official OpenTelemetry
  SDKs (or native `tracing` / `slog` / `logging` bridges) over standard
  OTLP/HTTP. See [`docs/integration.md`](docs/integration.md).
- CLI distribution channels remain unchanged: GitHub Release static archives,
  `crates.io` (`clio-cli` + workspace crates including `clio-server`), npm
  (`@dravengarden/clio` + 3 platform packages), and PyPI (`clio-logs` 3
  platform wheels).

### Security

- Private-by-default local storage (`0700` directories, `0600` metric files,
  exclusive `owner.lock` on `<data_dir>/metrics/`).
- Webhook receivers bind `X-Clio-Delivery-Id == event.event_id` after verifying
  the HMAC-SHA256 signature and timestamp window, preventing header-spoofed
  deduplication attacks.
- Outbound remote sinks drop dynamic attributes by default unless explicitly
  listed in `allow_attributes`, and recursively redact secret keys/values in
  structured bodies and attributes.

### Known limitations

- Remote OTLP export currently supports `encoding = "protobuf"` for `logs` and
  `metrics`; remote OTLP `json` encoding and `traces` forwarding are rejected
  explicitly by `clio config check` until implemented.
- Local OTLP metric interval storage supports `Gauge` and `Delta`-temporality
  `Sum`, explicit-bucket `Histogram`, and `ExponentialHistogram` points;
  cumulative-temporality sums and histograms are reported via OTLP `partialSuccess`.
- The `aarch64-apple-darwin` GitHub Release archive is ad hoc signed; browser
  downloads require `xattr -d com.apple.quarantine clio` before first run
  (Cargo, npm, and PyPI installs are unaffected).


## [0.2.0] - 2026-11-30

### Highlights

- **Low application impact, measured.** `just bench` checks the gates at
  10 000 records/s of ~200-byte records: `log` p50 ≈ 0.3 µs and p99 ≈ 1.3 µs
  on the calling thread, writer CPU ≈ 1 % of one core, write amplification
  ≈ 1.03 (Linux x86_64; numbers vary by machine).
- **OpenTelemetry-native records.** Local logs are stored as `record`, a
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
- **One explicit, typed logging API in four languages.** Clio code is meant
  to be written mostly by AI, so every SDK has one obvious shape: open a
  writer or sink, get a `Logger` for a `Resource` (service, resource
  attributes, optional scope), and log a message with typed attributes or a
  typed event. There is no global logger. Rust embeds the store; Go, Node,
  and Python use a best-effort `Sink` that feeds a `clio ingest` child
  process.
  The same input rules everywhere: attribute values are strings, signed
  64-bit integers, floats, booleans, bytes, or arrays nested at most 8 deep;
  text must be valid Unicode; `service.name` always comes from the
  resource's service; severities and event names are checked. Anything else
  drops the call and counts it instead of writing a loose record.
- **No version suffixes.** Clio is pre-1.0, so names carry no versions: the
  stored format is `record`, query rows are `Row`, and the 0.1 layout and rows
  are called legacy.

### Added

- `clio-fs`: the store layout (`active-<n>.jsonl`, `seg-<n>.jsonl.zst`,
  `seg-<n>.idx.json`, `policy.json`, `pruned.json`, `owner.lock`), startup
  recovery that only removes incomplete work, background compression rate
  limited to 32 MiB/s, retention by effective time and total bytes, and the
  non-blocking `AsyncLogWriter` with a bounded 32 MiB queue and drop
  counters; applications log only through its `Logger`. The synchronous
  `LogFsStore::write` (records) and `write_legacy_row` (legacy rows) serve
  importers such as `clio ingest`.
- `record` with per-file resource/scope definition lines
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
- The `Logger` API in every SDK, with methods `trace`, `debug`, `info`,
  `warn`, `error`, `fatal`, `log` (explicit severity), `event` (typed event),
  and `scope` (instrumentation scope); every call returns `false` when the
  record was dropped and counts it.
  - Rust: `AsyncLogWriter::logger(Resource::service("api").attr(...))`;
    attributes are `clio_core::Attr` (`Attr::str`/`int`/`float`/`bool`/
    `bytes`/`new`) with values from the closed `AttrValue` enum; typed events
    implement `clio_core::LogEvent` (`NAME`, `SEVERITY`, `attrs()`).
  - Go: `clio.Open(clio.SinkOptions{...})` returns a `Sink`;
    `sink.Logger(clio.Resource{...})`; attributes via `clio.String`/`Int`/
    `Int64`/`Float`/`Bool`/`Bytes`/`Array`; typed events implement
    `clio.LogEvent` (`EventName`, `EventSeverity`, `EventAttrs`);
    `sink.Stats()` and `sink.Close(ctx)`.
  - TypeScript: `Sink` in `@dravengarden/clio-core/node`; attributes are
    `AttrValue` (`string | number | bigint | boolean | Uint8Array` or arrays
    of these); typed events are declared with `defineEvent<A>(name,
    severity)`. The platform-neutral entry point exports `encodeRecord`,
    `encodeAttributes`, and `encodeResource`.
  - Python: the new package `clio-sdk` with contracts, redaction,
    `EpisodeBudget`, HTTP and Unix-socket transports, and `Sink`
    (a context manager); typed events are frozen dataclasses subclassing
    `LogEvent`.
- Invalid attribute values (`null`, objects, functions, an unset Go
  `AttrValue`) drop the record and count it instead of being stored.

### Changed

- **Breaking:** in `clio query --json` output the 0.1 coverage value
  `fallback` is gone; coverage is now `complete`,
  `unverified`, `partial`, or `unavailable`, and a `reasons` array explains
  anything less than complete.
- **Breaking:** `clio query` and `clio metrics` exit `3` when the result is
  partial or unverified and `1` when no source answered (previously always
  `0`). Scripts that treat any non-zero exit as fatal must accept `3`.
- **Breaking:** journald, VictoriaLogs, and command sources report
  `unverified` because they cannot prove completeness. In fallback mode the
  first answer with records wins, in priority order; when every source is
  empty, coverage is the weakest of the sources asked.
- **Breaking:** writers produce the store layout only. Opening a legacy (0.1)
  directory (`active.jsonl`, `seg-<min>-<max>-<seq>.jsonl.zst`) for writing
  or running `clio maintain` on it fails with a legacy-layout error. Legacy
  directories stay readable by `clio query`, `agg`, `tail`, and `stats`.
- **Breaking:** `clio emit --dir` and `clio ingest` refuse a directory that
  another process owns (`stream is owned by another process`). `clio
  maintain` on an owned stream reports `owner_busy: true` and changes nothing.
- Legacy segments are read using payload names derived from the sidecar file name
  instead of trusting the sidecar's `file` field.
- **Breaking:** names lose their version suffixes: contracts are
  `contracts/{event,verdict,evidence-ref,sources,legacy-row}.json`, the
  stored format is `record`, the Rust types are `LogRecord` and `Row`, and
  the metric interval schema is `clio-metric-interval`. Event and verdict
  JSON keep their `"version": 1` field.
- The TypeScript Service Binding transport requires an explicit endpoint URL;
  no default endpoint is built in.

### Removed

- **Breaking:** Go `OpenAppendWriter` / `AppendWriter`, which appended to a
  shared legacy `active.jsonl` and could lose records when maintenance rotated
  the file. Upgrade: stop the legacy maintenance timer and the application,
  switch to `clio.Open` with a new stream directory, and keep the old directory
  as a read-only query source until its data expires. See
  [docs/runbook.md](docs/runbook.md#cut-over-from-a-legacy-directory).

### Known limitations

- Traces: logs keep `trace_id` and `span_id`, but span summaries and trace
  levels are not shipped in 0.2.0; sampled and full span storage are deferred.
- OTLP metrics and traces import are deferred; `clio ingest` rejects such
  documents as unsupported.
- Metrics are computed by Clio from logs only: delta sums and exponential
  histograms. SDK meters and gauge emission are not yet available.
- Ingest is best effort: no retries; a batch without a reply when the child
  exits is counted as unknown and the sink restarts the child at most three
  times per minute.
- `clio agg` reports scan counters (including unreadable segments) but not a
  coverage value or exit code `3`, and keeps one accumulator per group.
- Queries scan files sequentially; there is no byte prefilter or parallel
  scan yet.
- The CLI ships for Linux x86_64/aarch64 (static musl) and macOS on Apple
  silicon only. There is no Intel macOS or Windows build.

## [0.1.0] - 2026-11-28

### Highlights

- First public cut of the multi-language core: `event`, `verdict`,
  `evidence-ref`, `legacy row`, and `sources` contracts verified in Rust,
  TypeScript, and Go against shared fixtures.
- `LogFs`: append-only `active.jsonl` plus zstd cold segments with sidecar
  metadata for decompression-free pruning.
- `clio` CLI with `query`, `agg`, `stats`, `tail`, `maintain`, `emit`, and
  `validate`; multi-source fallback and fan-out over `log_fs`, VictoriaLogs,
  journald, and commands; default `sources.json` discovery; RFC 3339 bounds.

### Known limitations

- `clio maintain` could rename `active.jsonl` while a writer still held it,
  losing later writes. Fixed by the single-owner design in 0.2.0.
