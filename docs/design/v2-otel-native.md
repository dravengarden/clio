# Clio v2: OTel-native, local-first observability core

Status: **Draft for design review**. Nothing here is implemented yet.

This document defines the next Clio contract generation and the work needed to
make Clio a first-class public project: an OpenTelemetry-native data model with
Clio's own compact local encoding, configurable trace support, a stronger local
query/aggregation engine, SDKs published to crates.io, npm, PyPI, and Go
modules, and a project website.

## 1. Goals and non-goals

### Goals

1. **OTel-native data model.** Logs, metrics, and trace context use the
   OpenTelemetry data models field-for-field, so data crosses an OTLP boundary
   in either direction without a lossy mapping layer.
2. **Keep Clio's cost model.** Raw data stays on the machine; the local
   encoding stays append-only NDJSON + zstd with sidecar pruning; no SDK takes a
   third-party runtime dependency for its core.
3. **Clio remains the local engine.** Clio owns fast local query, complex
   filtering, aggregation into metrics, automatic rotation, compression, and
   retention (section 3).
4. **Configurable traces, off by default** (section 6).
5. **Top-level project standard**: lockstep releases to crates.io, npm, PyPI,
   and Go modules; curated changelog and release notes; CI and supply-chain
   gates; a documentation website (sections 10–12).

### Non-goals

- Using the OpenTelemetry SDKs, the OTel Collector, or OTLP protobuf as the
  local storage format.
- A distributed trace backend, tail-sampling cluster, or central log database.
  Central storage remains an external choice (VictoriaLogs or any OTLP
  backend).
- Alert routing, paging, and dashboards. Clio emits `event-v1` and metrics;
  routers such as an alert service own delivery policy.
- The OTel Profiles signal.

## 2. Verified OTel baseline

Checked against the upstream specification and `opentelemetry-proto` on
2026-11-30:

- The **Logs Data Model is Stable**. `LogRecord` fields: `time_unix_nano`,
  `observed_time_unix_nano`, `severity_number` (0 unspecified, 1–24 in six
  ranges TRACE/DEBUG/INFO/WARN/ERROR/FATAL), `severity_text`, `body`
  (`AnyValue`), `attributes`, `dropped_attributes_count`, `flags` (bits 0–7 W3C
  trace flags), `trace_id` (16 bytes), `span_id` (8 bytes), and `event_name`
  (proto field 12, added in OTLP v1.5.0; a non-empty value makes the record an
  Event).
- `ResourceLogs { resource, scope_logs, schema_url }` and
  `ScopeLogs { scope, log_records, schema_url }`: resource and instrumentation
  scope are factored out of individual records.
- OTLP/JSON encodes `trace_id`/`span_id` as hex strings and 64-bit integers as
  decimal strings; enums are integers.

Implementation must re-verify the metrics data model (Sum, Gauge,
ExponentialHistogram, delta temporality, exemplars) and the semantic
convention stability of every attribute key Clio documents before freezing the
v2 schemas. Clio only *requires* `service.name`; other semconv keys are
recommended, never validated.

## 3. Responsibility boundary

Clio owns, on each machine:

| Capability | Owner in Clio |
|---|---|
| Writing records, metric points, spans | SDK writers (all languages) and `clio ingest` |
| Sealing the active file | the owning writer (or `clio maintain` when the owner is gone) |
| Compression, retention by age and bytes, crash recovery | Rust engine (`clio maintain`, `LogFsStore`) |
| Query with complex filters, tail/follow | Rust engine (`clio query`, `clio tail`) |
| Aggregation into metrics (counts, rates, histograms) | Rust engine (`clio agg`, `clio metrics`) |
| Multi-source fallback / fan-out | `clio-sources` |
| OTLP ingest / export | `clio-otlp` |
| Bounded events, redaction, storm budget, transports | `clio-core` + per-language SDKs |

Clio does not own alert routing, dashboards, central storage, or host log
collection (journald, Vector, Collector stay as they are and become sources).

The high-performance API is the **Rust crates plus the `clio` CLI**. The CLI
JSON output is the stable cross-language and agent interface; other language
SDKs do not reimplement the query engine.

## 4. Data model v2

### 4.1 `record-v2`: a flattened OTel LogRecord

One NDJSON line per record. Keys are the OTel proto field names; values use
natural JSON instead of the `AnyValue` wrapper:

```json
{"time_unix_nano":1796028773002000000,"severity_number":17,"body":"upstream timeout","attributes":{"http.request.method":"GET","clio.code":"E_UPSTREAM"},"trace_id":"5b8efff798038103d269b633813fc60c","span_id":"eee19b7ec3c1b174","flags":1,"res":"9f2c4e1a0b7d6c35"}
```

| Field | Type | Required | Notes |
|---|---|---|---|
| `time_unix_nano` | integer | yes | Event time; writers with only ms precision multiply by 10^6. |
| `observed_time_unix_nano` | integer | no | Only when it differs from `time_unix_nano` (ingest of foreign data). |
| `severity_number` | integer 0–24 | yes | Canonical severity. |
| `severity_text` | string | no | Only when the source text is not the canonical name of its range. |
| `body` | JSON value | no | `AnyValue` mapping in 4.4. |
| `attributes` | object | no | Flat; dotted semconv keys. Values per 4.4. |
| `dropped_attributes_count` | integer | no | Set when limits truncated attributes. |
| `trace_id` | 32 lowercase hex | no | All-zero is invalid. |
| `span_id` | 16 lowercase hex | no | All-zero is invalid; requires `trace_id`. |
| `flags` | integer | no | W3C trace flags in bits 0–7. |
| `event_name` | string ≤ 256 | no | Present ⇒ the record is an OTel Event. |
| `res` | 16 lowercase hex | no | Resource+scope definition id (4.3); absent ⇒ empty resource. |

Unknown top-level keys are rejected by validation and ignored by readers, so a
future additive field can be read by older readers without failing.

**v1 → v2 field mapping** (used by the reader shim in section 9):

| v1 `record-v1` | v2 |
|---|---|
| `ts_ms` | `time_unix_nano = ts_ms × 10^6` |
| `level` trace/debug/info/warning/error/critical | `severity_number` 1/5/9/13/17/21 |
| `service` | resource `service.name` |
| `msg` | `body` (string) |
| `id` | attribute `log.record.uid` |
| `code` | attribute `clio.code` |
| `trace_id` (free text) | `trace_id` if 32 hex, else attribute `clio.legacy_trace_id` |
| `fields.*` | `attributes.*` |

Severity display uses the canonical range names (`trace`, `debug`, `info`,
`warn`, `error`, `fatal`); CLI filters accept both the names and the v1 names
(`warning`, `critical`).

### 4.2 JavaScript integer precision

`time_unix_nano` exceeds 2^53. Rust, Go, Python, and jq ≥ 1.7 parse it
exactly; `JSON.parse` does not. The TS SDK therefore:

- writes the field by string concatenation from a `bigint` or from
  `ms × 10^6` (`` `${ms}000000` ``), never through a `number`;
- reads records with `parseRecordLine()`, which extracts the two time fields
  textually before `JSON.parse` and returns them as `bigint`.

Storing the timestamp as a decimal string (OTLP/JSON style) was rejected: it
penalises every Rust/Go/Python reader and every jq comparison to help the one
SDK that rarely reads segments. Reviewers should challenge this choice.

### 4.3 Resource and scope definitions

Resource attributes (`service.name`, `host.name`, …) and instrumentation scope
are not repeated on every line. A definition line declares them once per
active file:

```json
{"clio_def":"res","id":"9f2c4e1a0b7d6c35","resource":{"service.name":"api","host.name":"node-1"},"scope":{"name":"api.http","version":"1.4.0"}}
```

- `id` is the first 64 bits (hex) of SHA-256 over the canonical JSON of
  `{resource, scope}` (sorted keys, no whitespace). Content addressing makes ids
  collision-safe across independent writers and idempotent: repeating a
  definition is harmless.
- A writer emits the definition before its first record that references it **in
  each active file**, so every file and every sealed segment is
  self-describing; pruning one segment never breaks another.
- Lines with `clio_def` are not records: they never count toward
  `record_count` and never match a query.
- The sealed segment sidecar copies the definitions table, so
  `--service`/resource filters prune segments without decompression.

Trade-off: `rg api active.jsonl` no longer finds records by service name. The
CLI is the supported way to filter by resource; the file stays valid NDJSON
for jq.

### 4.4 Value mapping (`AnyValue` ↔ JSON)

| AnyValue | Local JSON |
|---|---|
| string / bool / double | string / bool / number |
| int64 | integer. The TS SDK writes values beyond ±2^53 as decimal strings and lists their keys in attribute `clio.lossy_keys`. |
| array | array |
| kvlist | object |
| bytes | base64 string plus attribute `clio.bytes_keys` listing affected keys |
| empty | `null` |

### 4.5 `metric-v1`: OTel metric data points

Only three point types, always **delta** temporality:

```json
{"name":"http.server.request.duration","unit":"s","type":"exp_histogram","start_time_unix_nano":1796028760000000000,"time_unix_nano":1796028770000000000,"attributes":{"http.route":"/v1/items"},"res":"9f2c4e1a0b7d6c35","count":120,"sum":9.82,"min":0.004,"max":0.91,"scale":3,"zero_count":0,"positive":{"offset":-62,"bucket_counts":[1,0,4,9]},"exemplars":[{"time_unix_nano":1796028769000000000,"value":0.91,"trace_id":"5b8e…","span_id":"eee1…","filtered_attributes":{"clio.evidence_ref":{"machine":"node-1","window_ms":[1796028768000,1796028770000]}}}]}
```

| `type` | Extra fields |
|---|---|
| `sum` | `value`, `is_monotonic` |
| `gauge` | `value` |
| `exp_histogram` | `count`, `sum`, `min`, `max`, `scale`, `zero_count`, `positive`, `negative` (each `{offset, bucket_counts}`) |

- Delta temporality makes points mergeable by addition across processes,
  restarts, and machines; edge workers only merge.
- ExponentialHistogram uses OTel's base-2 scheme with at most 160 buckets per
  side; scale decreases automatically, giving constant memory and a bounded
  relative error.
- Exemplars may carry `clio.evidence_ref` (an `evidence-ref-v1` object) in
  `filtered_attributes`: an anomalous point links straight to local raw logs.

**Cardinality control** lives in the metric stream policy:

```json
{"metrics":{"allow":{"http.server.request.duration":["http.route","http.response.status_code"]},"max_series_per_metric":1000}}
```

Attributes not on a metric's allowlist are dropped and counted. Series beyond
`max_series_per_metric` in one interval fold into one series with attribute
`otel.metric.overflow=true` (the OTel SDK overflow convention). Uploading to the
cloud is a separate, explicit step that reads this already-bounded stream.

### 4.6 Trace context and spans

Every record, metric exemplar, and `evidence-ref` hint may carry `trace_id`,
`span_id`, and `flags`, independent of the trace level: correlation is always
on and costs only the bytes of the ids.

`span-v1` (stored only at trace levels `sampled`/`full`) is a flattened OTel
Span: `trace_id`, `span_id`, `parent_span_id`, `name`, `kind`,
`start_time_unix_nano`, `end_time_unix_nano`, `status_code`, `status_message`,
`attributes`, `events` (≤ 16), `links` (≤ 16), `res`, plus dropped counts.

### 4.7 `event-v1` is unchanged

`event-v1` is a bounded *delivery* contract (≤ 4 KiB, `evidence_ref`, episode
budget), not a telemetry record, and its schema has
`additionalProperties: false`, so adding fields would break deployed
receivers. v2 documents a normative mapping instead: an `event-v1` corresponds
to an OTel Event with `event_name = "clio.event"`, severity mapped as in 4.1,
`body = body`, and attributes `clio.event.id`, `clio.event.tier`,
`clio.event.kind`, `clio.event.episode_key`. Trace context travels in
`attrs.trace_id` / `attrs.span_id` and as an `evidence_ref.hints[]` entry of
kind `trace`.

## 5. Local storage v2

### 5.1 Layout: one directory per stream

```text
<store>/
  logs/      policy.json  active-<writer>.jsonl  seg-*.jsonl.zst  seg-*.meta.json
  metrics/   (same layout, metric-v1 lines)
  traces/    (same layout, span-v1 lines; created only when traces != off)
```

Each stream has its **own** `retain`, `max_bytes`, `segment_bytes`, and
`rotate` policy, so a trace burst can never evict logs. A v1 store (files
directly in `<store>`) is read as the `logs` stream.

### 5.2 Writer protocol (fixes a v1 data-loss race)

v1 has a real race: `clio maintain` renames `active.jsonl` while an in-process
`LogFsStore` or the Go `AppendWriter` still holds a buffered handle, so later
writes land in a file that is then compressed and deleted. v2 fixes it:

1. Each writer process owns **its own** `active-<writer_id>.jsonl`
   (`writer_id` = 16 random hex chars) and holds an exclusive `flock` on
   `active-<writer_id>.lock` for its lifetime. Multiple producers in one stream
   need no coordination.
2. Only the lock owner seals its active file: flush, `fsync` (policy), rename
   to `sealed-<writer_id>-<seq>.jsonl`, then open a new active file. Rotation
   triggers on size, on age at the next write, and on a flush tick (default
   1 s) so idle writers still rotate.
3. `clio maintain` (any process) compresses `sealed-*.jsonl` into
   `seg-*.jsonl.zst` + sidecar via temp-file + rename, prunes by age/bytes, and
   seals the active file of a writer whose lock it can acquire (crashed
   writer). It never touches a locked active file.
4. Readers scan sealed and active files as well as segments; a partial last
   line in an active file is ignored.
5. Writers without `flock` (Node.js, which lacks it in the standard library)
   use the **pipe writer**: spawn `clio ingest --stream logs` and write NDJSON
   to its stdin; the child owns the store.

SDK writers only append and seal; compression, pruning, and indexing are done
by the Rust engine, so Python and Go SDKs stay dependency-free (no zstd). A
writer may compress itself only if it produces byte-compatible segments and
sidecars (the existing Go fork prototype does).

### 5.3 Sidecar v2

`seg-*.meta.json` gains `version: 2`, `min/max_time_unix_nano`,
`severity_counts` (by range), the `resources` definitions table,
`event_names` (omitted when more than 256 distinct names, which disables that
pruning), and, when traces are enabled, an optional fixed-size trace-id Bloom
filter (target 1% false positives) for `--trace-id` lookups.

## 6. Configurable trace levels

| Level | Behavior | Cost |
|---|---|---|
| `off` (default) | Incoming spans are dropped and counted (`clio.spans.dropped`). Trace context on logs is kept. | ~0 |
| `summary` | Each span becomes one log Event `clio.span.summary` with attributes `clio.span.name`, `clio.span.kind`, `clio.span.parent_id`, `clio.span.duration_ns`, `clio.span.status_code`, written to the `logs` stream. | Same as logs |
| `sampled` | Full `span-v1` into the `traces` stream. Consistent head sampling by trace id (all spans of a trace share one decision across processes) at `sample_ratio`; spans with error status or duration ≥ `slow_threshold_ms` are always kept (possibly as partial traces). | Bounded by the traces policy |
| `full` | All spans stored locally; optional OTLP/HTTP forwarding to an external trace backend. | User-owned |

```json
{
  "traces": {
    "mode": "off",
    "sample_ratio": 0.1,
    "keep_errors": true,
    "slow_threshold_ms": 1000,
    "max_spans_per_second": 2000,
    "max_attributes_per_span": 64,
    "export": { "otlp_http_endpoint": null },
    "overrides": { "checkout-api": { "mode": "sampled" } }
  }
}
```

- The level is enforced by **the writer**, wherever spans enter: the SDK span
  helper, `clio ingest`, or the optional receiver (7.2).
- A level change applies at the writer's next rotation; lowering the level
  never deletes stored data, which expires by retention.
- Query results report the trace level in effect for each scanned segment in
  `coverage`, so "no spans" is never mistaken for "nothing happened".
- Tail sampling with a bounded per-trace buffer is deferred (section 14).

## 7. OTLP boundary

Implemented in a new `clio-otlp` crate (hand-written OTLP/JSON; OTLP/protobuf
behind an optional `proto` feature using `prost`), never in `clio-core`.

### 7.1 Export

- `clio query --output otlp-json` and `clio metrics --output otlp-json` emit
  `ExportLogsServiceRequest` / `ExportMetricsServiceRequest` JSON, grouping
  records by their resource definitions.
- `clio export --stream logs --to <otlp-http-url>` pushes a bounded window
  with batching, retries, and a byte budget.

### 7.2 Ingest

- `clio ingest --format otlp-json|ndjson [--stream logs|metrics|traces]` reads
  stdin or files and writes through the same writer protocol, applying
  attribute limits, metric allowlists, and trace levels.
- `clio receive --listen 127.0.0.1:4318` is an **optional**, loopback-only
  OTLP/HTTP receiver for programs that only speak OTLP (for example coding
  agents with native OTel exporters). Clio still needs no daemon for anything
  else.

### 7.3 Sources

New read-only `otlp_file` source kind for Collector file-exporter output, so
OTLP data on disk joins `clio query` fallback/fan-out. Sources config becomes
`sources-v2` (adds `otlp_file`; `sources-v1` files remain accepted).

## 8. Query and aggregation engine

### 8.1 Filters

Existing flags stay (`--from/--to`, `--level`, `--service`, `--contains`,
`--field k=v`). New:

- `--event <name>`, `--trace-id <hex>`, `--attr k=v`, `--resource k=v`.
- `--where <expr>` with a small, bounded grammar shared by query and agg:

  ```text
  expr  := or
  or    := and ("or" and)*
  and   := unary ("and" unary)*
  unary := "not" unary | "(" expr ")" | pred
  pred  := path op literal | "exists" path
  op    := "=" | "!=" | "<" | "<=" | ">" | ">=" | "=~" | "!~"
  path  := "body" | "severity" | "event_name" | "trace_id" | "attributes.<key>" | "resource.<key>"
  ```

  Regexes use the `regex` crate (linear time, no backtracking); expression
  size and regex size are capped.

### 8.2 Performance

- Segment pruning by sidecar (time, severity, resources, event names, Bloom).
- A `memchr` substring prefilter on raw line bytes before JSON parsing for
  `--contains` and literal equality predicates.
- Parallel decompression and scanning across segments with `std::thread::scope`
  (bounded by `--jobs`, default = available parallelism, capped at 8), merged
  in time order.
- With `--limit` and newest-first order, scan segments from newest and stop
  early.

### 8.3 Aggregation

`clio agg` groups by any `attributes.*`, `resource.*`, `severity`, or
`event_name`, with optional time buckets, and summarises a numeric path with
count/sum/min/max and an **ExponentialHistogram** (constant memory; p50/p95/p99
derived with bounded relative error). `--exact` keeps exact percentiles with a
hard sample cap and reports truncation. `clio agg --emit-metrics` writes the
result into the `metrics` stream as `metric-v1` points, which is how logs
become L1 metrics on the machine.

`clio metrics` queries the metrics stream and merges delta points over a
requested window and attribute subset.

### 8.4 Output contract

`--json` output gains a version marker (`"clio_output": 2`). Consumers in
other repositories (agent skills, scripts) must be updated in the same
release; pre-1.0 there is no v1 output shim.

## 9. Compatibility and migration

- Readers accept `record-v1` and `record-v2` line by line (`ts_ms` vs.
  `time_unix_nano`), mixed within one file, and sidecar versions 1 and 2. v1
  records are mapped with the table in 4.1.
- All writers in this repository write v2 only. External writers already
  producing v1 keep working; the v1 read path is removed only in a release
  whose notes announce it after known writers have migrated and retention has
  expired.
- `event-v1`, `verdict-v1`, `evidence-ref-v1` are unchanged.
- No other compatibility shims (pre-1.0).

## 10. SDKs and packages

One lockstep version for every package. Contracts carry their own schema ids.

| Ecosystem | SDK | CLI distribution |
|---|---|---|
| crates.io | `clio-core`, `clio-fs`, `clio-sources`, `clio-transport`, `clio-otlp` | `clio-cli` (`cargo install clio-cli`, binary `clio`) |
| npm | `@dravengarden/clio-core` (ESM + `.d.ts`, zero deps; Workers, Node 22+, Bun) | `@dravengarden/clio` (bundles the native binary per platform) |
| PyPI | `clio-sdk` (import `clio_sdk`, pure Python ≥ 3.10, zero deps) | `clio-cli` (platform wheels carrying the binary, heimdall pattern) |
| Go | `github.com/dravengarden/clio/go` (stdlib only; tags `go/vX.Y.Z`) | GitHub Release archives |

The PyPI name `clio` is taken; `clio-sdk` and `clio-cli` were free when
checked. CLI platforms: `x86_64-linux-musl`, `aarch64-linux-musl`,
`aarch64-darwin`.

### SDK surface parity (all four languages)

- Types and validation for `record-v2`, `metric-v1`, `span-v1`, `event-v1`,
  `verdict-v1`, `evidence-ref-v1`.
- Redaction, `sanitize_event`, `EpisodeBudget`.
- Event transports: HTTP (all), Unix socket (Rust/Go/Python), Service Binding
  (TS), D1 rotate helper (TS).
- Local writer implementing the 5.2 protocol (Rust/Go/Python; TS uses the pipe
  writer on Node).
- Metric instruments (counter, gauge, exponential histogram) with delta
  export into the metrics stream, enforcing allowlists.
- A minimal span helper (`start`/`end`) honouring the trace level.
- OTLP/JSON mapping functions for records, metrics, and spans.

Parity is proven by shared fixtures in `contracts/fixtures/` (valid and
invalid documents, v1→v2 mappings, OTLP/JSON round trips, exponential
histogram merge vectors) run by every language's test suite.

## 11. Repository standard

Modelled on the heimdall repository:

- Root: `README.md`, `AGENTS.md`, `CHANGELOG.md` (curated, Keep a Changelog
  headings plus mandatory Highlights and Known limitations), `CONTRIBUTING.md`,
  `SECURITY.md`, `ROADMAP.md`, `LICENSE` (MIT, unchanged).
- `docs/`: `INDEX.md`, `product-contract.md` (normative), `architecture.md`,
  `segment-format.md`, `otel-mapping.md`, `query-language.md`,
  `install.md`, `releasing.md`, `runbook.md`, `cloudflare-guide.md`.
- `skills/clio/`: the canonical agent skill shipped with the repository.
- `.github/`: issue/PR templates, Dependabot, `ci.yml` (all language gates,
  `cargo deny`, `actionlint`), `docs-pages.yml`, and `publish-{cargo,npm,pypi}.yml`
  using registry trusted publishing (OIDC), triggered by a published GitHub
  Release built and verified locally first.
- `packaging/{cargo,npm,pypi}/` and `tests/{package,npm,pypi,cargo,site}/`
  acceptance scripts that install each final artifact and run it.
- Supply chain: pinned toolchains, `deny.toml`, pinned action SHAs, artifact
  hygiene checks (no build paths, static musl binaries), SHA-256 checksums.

## 12. Website

Static site in `site/`, deployed to GitHub Pages
(`https://dravengarden.github.io/clio/`), no build step, same structure as the
heimdall site:

- Hero: "OTel-native, local-first logs, metrics, and traces"; the L0–L3 cost
  tiers as the central visual.
- Quick start with tabs per ecosystem (cargo / npm / pip / go / binary).
- CLI showcase (query, `--where`, agg → metrics, maintain), multi-source
  zero-SPOF diagram, trace-level table, OTel compatibility section.
- Docs pages rendered from `docs/`, JSON Schemas published under `/schemas/`.
- Brand: a new Clio mark, offered to the owner as several HTML-rendered
  options before adoption; dark-first palette.

## 13. Benchmark gates

A benchmark harness (`just bench`) writes one corpus as v1 and v2 and reports
hot bytes, sealed+compressed bytes, write throughput, query latency, and agg
throughput. The committed corpus is synthetic; a private real corpus may be run
locally but is never committed.

v2 ships only if, against v1 on the same corpus: compressed bytes ≤ +5%,
write throughput ≥ −10%, `agg` throughput ≥ −10%, and peak agg memory is
constant in record count. If the gate fails, the fallback is a short-key
profile of the same fields, decided by data rather than taste.

## 14. Phases

1. **Contracts + engine**: `record-v2`, `metric-v1`, trace context, writer
   protocol fix, sidecar v2, `--where`, exponential-histogram agg, benchmark
   gate; trace levels `off` and `summary`; v1 read path.
2. **OTLP + metrics**: `clio-otlp`, ingest/export, `otlp_file` source,
   `clio metrics`, `--emit-metrics`.
3. **SDKs + packaging**: Python SDK, TS build, parity fixtures, CLI packaging
   for npm/PyPI/cargo, release tooling, CI.
4. **Repository standard + website + first public release (0.2.0)**.
5. **Traces `sampled`**: `traces` stream, `span-v1`, `clio trace show`, Bloom
   filter. `full`, forwarding, and tail sampling only on demand.

## 15. Open questions for review

1. Integer vs. string `time_unix_nano` (4.2).
2. Content-hash resource definitions vs. a simpler per-file counter (4.3).
3. Per-writer active files plus `flock` (5.2): sufficient on NFS or other
   network filesystems, or should Clio refuse them?
4. Whether `summary` span events belong in the `logs` stream or a separate
   stream with its own retention.
5. Whether `clio receive` (7.2) belongs in the CLI or in a separate binary to
   keep the core CLI daemon-free by construction.
6. Whether PyPI/npm CLI binaries should be separate packages (`clio-cli`,
   `@dravengarden/clio`) or optional extras of the SDK packages.
