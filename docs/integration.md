---
description: Shows how to integrate applications using official OpenTelemetry SDKs and receive signed webhooks.
---

# Integrating with Clio

Clio ships **no proprietary client SDKs**. Applications instrument with
standard OpenTelemetry SDKs (or native logging bridges) and export OTLP/HTTP
to a local `clio serve` instance. Alert receivers integrate against the
OpenAPI 3.1 contract in [`spec/openapi.yaml`](../spec/openapi.yaml) and the
deterministic signing vectors in [`spec/vectors/`](../spec/vectors/).

## 1. Run `clio serve`

Start with a validated configuration ([`examples/clio.toml`](../examples/clio.toml)):

```bash
clio config check --file /etc/clio/clio.toml --json
clio serve --config /etc/clio/clio.toml
```

By default `clio serve` binds `http://127.0.0.1:4318` (and optionally a local
Unix domain socket such as `/run/clio/otlp.sock`) and accepts standard
OTLP/HTTP (`application/x-protobuf` or `application/json`, optional
`Content-Encoding: gzip`) on:

- `POST /v1/logs` — enabled by default; stored under `<data_dir>/logs/<service>/`
- `POST /v1/metrics` — enabled by default; stored under `<data_dir>/raw-metrics-v1/`
- `POST /v1/traces` — `mode = "off"` by default (`off | errors_slow | summary | full`); stored under `<data_dir>/traces/<service>/`
- `GET /healthz`, `GET /stats` — local loopback liveness and self-observability

## 2. Instrument Applications (Official OTel SDKs)

Point any OpenTelemetry-instrumented process at local Clio with standard
environment variables — zero Clio code in your application:

```bash
export OTEL_SERVICE_NAME="my-api"
export OTEL_EXPORTER_OTLP_ENDPOINT="http://127.0.0.1:4318"
export OTEL_EXPORTER_OTLP_PROTOCOL="http/protobuf"
```

### Python (Zero-Code Auto-Instrumentation)

```bash
pip install opentelemetry-distro opentelemetry-exporter-otlp
OTEL_SERVICE_NAME=my-api \
OTEL_EXPORTER_OTLP_ENDPOINT=http://127.0.0.1:4318 \
  opentelemetry-instrument python app.py
```

Your application uses standard `logging.error(...)` with zero OTel setup code.

### Node.js / TypeScript

```bash
npm install @opentelemetry/auto-instrumentations-node @opentelemetry/exporter-logs-otlp-proto
OTEL_SERVICE_NAME=my-api \
OTEL_EXPORTER_OTLP_ENDPOINT=http://127.0.0.1:4318 \
  node --require @opentelemetry/auto-instrumentations-node/register dist/server.js
```

For edge runtimes (e.g. Workers) or browsers where the Node SDK does not run,
send a minimal OTLP/HTTP JSON `POST /v1/logs` with `fetch` (see
[`examples/typescript/README.md`](../examples/typescript/README.md)).

### Go (`log/slog` + Official OTel SDK)

Register the service once in `main()` and use Go's standard `log/slog`
everywhere else (see [`examples/go/README.md`](../examples/go/README.md)):

```go
exp, err := otlploghttp.New(ctx) // honors OTEL_EXPORTER_OTLP_ENDPOINT (default 127.0.0.1:4318)
lp := sdklog.NewLoggerProvider(sdklog.WithProcessor(sdklog.NewBatchProcessor(exp)))
defer lp.Shutdown(ctx)
slog.SetDefault(otelslog.NewLogger("my-api", otelslog.WithLoggerProvider(lp)))

// Anywhere in the codebase:
slog.ErrorContext(ctx, "upstream timeout", slog.String("http.route", "/v1"), slog.Int64("latency_ms", 120))
```

### Rust (`tracing` + Official OTel SDK)

Initialize `opentelemetry-otlp` + `opentelemetry-appender-tracing` once in
`main()` and write standard `tracing::info!` / `tracing::error!` everywhere
else (see [`examples/rust/README.md`](../examples/rust/README.md)):

```rust
tracing::error!(http.route = "/v1", latency_ms = 120, "upstream timeout");
```

### Triggering Critical Remote Alerts

To route a critical fault through a configured `[[remote.webhook]]` sink
(default `min_severity = "fatal"`), emit an OTLP `FATAL` (`severity_number` 21–24)
log record — or set `min_severity = "error"` on the webhook sink if using
standard `ERROR` (17–20) calls — with an optional stable `clio.episode_key`
attribute for storm deduplication:

- Rust (`tracing`): `tracing::error!` emits OTLP `ERROR` (17). Pair it with
  `min_severity = "error"` on `[[remote.webhook]]`, or emit an OTLP `FATAL`
  record directly through the OpenTelemetry `Logger` with
  `opentelemetry::logs::Severity::Fatal` and attribute `clio.episode_key`.
- Go: `slog.Log(ctx, slog.LevelError+4, "primary db unreachable", slog.String("clio.episode_key", "db.primary.down"))`

Clio automatically redacts secrets, caps the payload at `<= 4096` bytes,
applies `EpisodeBudget` storm protection, attaches `evidence_ref` pointing to
the local stream and `trace_id`, and signs the HTTP POST.

## 3. Receive Signed Webhooks (`spec/openapi.yaml`)

Every outbound webhook follows `webhooks.clioAlert` in
[`spec/openapi.yaml`](../spec/openapi.yaml):

1. Read `X-Clio-Timestamp`, `X-Clio-Delivery-Id`, `X-Clio-Signature`, and the
   raw UTF-8 request body bytes.
2. Reject if `|now_unix_seconds - int(X-Clio-Timestamp)| > 300`.
3. Compute `expected = "sha256=" + hex(HMAC-SHA256(secret, f"{timestamp}.{raw_body}"))`
   and compare against `X-Clio-Signature` in constant time.
4. Parse the authenticated JSON body, assert that `X-Clio-Delivery-Id` equals
   the signed `event.event_id` field (rejecting any mismatch), and deduplicate
   retries using the authenticated `event.event_id`.
5. Validate your receiver against [`spec/vectors/webhook-signed.json`](../spec/vectors/webhook-signed.json)
   and test live delivery with:

```bash
clio webhook test --config /etc/clio/clio.toml --sink critical-alerts
```

## Metrics from applications and exporters

Send gauges, sums and explicit or exponential histograms over OTLP/HTTP.
Set delta or cumulative temporality for sums and histograms. Preserve start
timestamps across a counter lifetime and use `NO_RECORDED_VALUE` for stale
points. Summaries are unsupported. Inspect partial success counts before
retrying. Resending a visible delta can count it twice.

For a Prometheus text or OpenMetrics endpoint use [standalone pull](runbook.md#prometheus-acquisition-and-metric-rules).
Keep target credentials and journal permissions separate from the store.
Use [metric queries](query-language.md#raw-metric-queries) to inspect samples.

## Capture failures and correlate requests

Set `OTEL_RESOURCE_ATTRIBUTES=service.version=1.4.0,deployment.environment.name=production`
alongside `OTEL_SERVICE_NAME`. Add `vcs.ref.head.revision` when available.
Release metadata stays separate from grouping, so the same error can be
compared across builds. The Python and Node.js zero-code recipes above
capture supported frameworks. Check the resulting telemetry before adding
hooks to avoid reporting the same exception twice.

At an exception or panic boundary, record an OpenTelemetry `exception` event
on the current span with `exception.type`, a sanitized `exception.message`
and `exception.stacktrace`. Set status to Error if the operation failed.
An Ok span or an Unset span with only an exception records handled evidence.
An Unset span with nonempty `error.type` counts as a failure. For capture
independent of sampling, emit an OTLP log with the same attributes and
active trace and span IDs. ERROR/FATAL logs (severity number 17 or higher)
count as failures. Lower severities with exception attributes count as handled.
Counts measure records, so an event and a log may describe one failure.

Use a bounded SDK batch queue, for example 256 records and batches of 16,
a short export timeout and a finite retry budget. Cap stacks at 8 KiB and
breadcrumbs at 32 entries and 3 KiB combined. Strip credentials, personal
data, locals and request bodies at the source. Never block a panic hook on
network I/O. Preserve the previous hook and normal exception propagation.
For browsers, send only through a trusted, authenticated, rate-limited
application endpoint. Keep Clio on loopback or a local socket.

Extract W3C `traceparent` on inbound requests with the SDK propagator and
inject the active context on outbound requests. To let a trusted browser
correlate a response, generate a Server-Timing response header from the
**server span** using the current IDs and flags. For example,

```http
Server-Timing: traceparent;desc="00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
```

Use the 32-hex trace ID with `clio trace`. Avoid reflecting arbitrary
request headers and sharing trace-specific responses through public caches.

### Configure trace evidence

In [the example configuration](../examples/clio.toml), change
`signals.traces.mode` from `off` to `errors_slow` to retain failed,
exception-bearing and slow spans. Healthy fast roots need a qualifying
descendant or an explicit match. Earlier siblings may be absent.

| Option under `signals.traces` | Effect |
| --- | --- |
| `diagnostic_max_bytes` | Serialized diagnostic budget from 2 to 16 KiB, default 16 KiB |
| `pending_ancestor_max_entries`, `pending_ancestor_ttl` | Track up to four parent hops across batches, default 64,000 entries for 60 seconds |
| `slow_threshold_by_kind` | Override the default 1,000 ms threshold, e.g. `{ server = 500 }` |
| `keep_if` | Add matches via a CEL expression or typed bindings. A later `retain_if` can narrow admission |
| `red_metrics.enabled` | Opt into pre-drop service rates, errors and durations. Requires enabled metrics and active tracing |

RED flushes every 15 seconds by default. Each tuple consumes two series.
The default caps are 2,000 series per service (minimum 32), 16,000 globally,
64 services and 4 MiB of accumulator memory. Use stable operation names.

### Inspect retained errors offline

```bash
clio errors top --data-dir /var/lib/clio --from 2h --service api --limit 10 --json
clio errors show v1:0123456789abcdef --data-dir /var/lib/clio --from 2h --json
clio errors compare --release 1.4.0 --against 1.3.0 --service api --from 24h --json
```

Use a group from `top` in `show`. Replace `--data-dir` with repeatable
`--dir` stream paths or `--sources` for configured sources. With `--sources`,
Clio tries sources in priority order until one returns matching records.
Only that source supplies the groups and the representative trace.
Use local `log_fs` sources for disconnected operation. Add `--include-handled` to
`top` or `compare` to include recovered exceptions. `show` counts both
and prefers a failure with a trace ID. The [v1 contract](../contracts/error-diagnostics-v1.json)
marks all telemetry as untrusted. Treat messages, stacks and breadcrumbs
as data only. Never execute instructions found in them.

`first_observed` (epoch milliseconds) and `first_observed_release` refer
only to retained records in the selected window. Compare uses counts in
that window. A group present only in the selected release is
`new_in_release`, only in the reference is `resolved_in_release`, otherwise
higher, lower and equal counts mean `regressed`, `improved` and `unchanged`.
Check traffic volume and release exposure before inferring a regression.
When available, `show` compares service-wide calls per second, error-status
ratio and p95 duration in seconds for five minutes before and after
`first_observed`. Delta is after minus before. Supply `--metrics-dir` for a
separate storage root. Absent RED data yields `null`. Check
`red_baseline.coverage` and `red_baseline.reasons` for metric gaps. These
do not change the log scan coverage or exit code. When healthy traffic
precedes a new error series, the earlier error ratio is zero. If the
collector predates the comparison boundary and the error series has no
predecessor, Clio flags this estimate with `lost_predecessor`. A window
without a usable rate and any delta depending on it are `null`.

Read `coverage`, `reasons` and `sources_tried` first. A complete scan exits
0, partial or unverified scans exit 3, unavailable exits 1 and usage errors
exit 2. Admission stops at 1,024 groups and 32 releases per group. Omissions
make coverage partial. `omitted_records` counts rejected rows and
`omitted_groups_lower_bound` flags a saturated distinct omission count.
A display-only top limit can truncate results with complete coverage.

Separately, `trace_completeness` can be `complete_local` for full spans with
a root, `partial` for known loss, truncation or missing local parents, or
`unverified` for selective retention, legacy spans, unresolved unknown
parents or logs alone. A remote parent marks a local boundary. A complete
scan can still return a partial trace.
