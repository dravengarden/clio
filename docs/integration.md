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
