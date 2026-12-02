---
name: clio
description: Integrate applications with Clio via official OpenTelemetry SDKs and OpenAPI 3.1 webhooks, operate and validate `clio serve` (`clio.toml`), and perform zero-SPOF multi-source log, metric, and trace diagnosis (`clio query`, `clio trace`, `clio agg`, `clio metrics`, `clio stats`). Use when wiring an application to Clio, validating `clio.toml` or webhook receivers, or diagnosing production faults with explicit `coverage`.
---

# Clio Agent Skill

Clio is a single Rust binary: a local, 100% OpenTelemetry-compatible telemetry
blackbox (`clio serve`) and a zero-SPOF diagnostic CLI (`clio query`,
`clio trace`, `clio agg`, `clio metrics`, `clio tail`, `clio stats`).

There are **no proprietary Clio client SDKs**. Always integrate applications
using official OpenTelemetry SDKs over OTLP/HTTP and integrate webhook
receivers against [`../../spec/openapi.yaml`](../../spec/openapi.yaml) and
[`../../spec/vectors/webhook-signed.json`](../../spec/vectors/webhook-signed.json).

## 1. Gate on the binary

```bash
clio --version
clio --help
```

If `clio` is missing, report it instead of falling back to ad-hoc `grep`.

## 2. Integrating an Application (Official OTel SDKs)

Never invent a custom logging transport or spawn a `clio ingest` child process
from application code. Instead:

1. Validate `clio.toml` before starting or replacing `clio serve`:
   ```bash
   clio config check --file /etc/clio/clio.toml --json
   ```
2. Instrument the application with its language's **official OpenTelemetry SDK**
   and point it at local Clio with standard environment variables:
   ```bash
   OTEL_SERVICE_NAME=<service>
   OTEL_EXPORTER_OTLP_ENDPOINT=http://127.0.0.1:4318
   OTEL_EXPORTER_OTLP_PROTOCOL=http/protobuf
   ```
   - **Rust:** `opentelemetry` + `opentelemetry-otlp` + `opentelemetry-appender-tracing`; register once in `main()`, emit with `tracing::info!` / `tracing::error!` everywhere. See `examples/rust/README.md`.
   - **Go:** `go.opentelemetry.io/otel/exporters/otlp/otlplog/otlploghttp` + `otelslog`; call `slog.SetDefault(...)` once in `main()`, emit with standard `log/slog` everywhere. See `examples/go/README.md`.
   - **Python:** `opentelemetry-distro` + `opentelemetry-exporter-otlp`; run with `opentelemetry-instrument python app.py` and use standard `logging`. See `examples/python/README.md`.
   - **TypeScript / Node / Edge:** `@opentelemetry/auto-instrumentations-node` for Node; minimal `fetch` POST of OTLP/JSON for edge Workers/browsers. See `examples/typescript/README.md`.
3. For **critical remote alerts**, configure `[[remote.webhook]]` in `clio.toml`
   (default `min_severity = "fatal"`), keep raw `L0` logs local, and verify
   receivers against `spec/openapi.yaml` + `spec/vectors/webhook-signed.json`:
   ```bash
   clio validate --kind webhook-event --file event.json
   clio webhook test --config /etc/clio/clio.toml --sink <name>
   ```

## 3. Zero-SPOF Diagnosis (`query`, `trace`, `agg`, `metrics`)

Read commands (`query`, `trace`, `agg`, `tail`, `stats`, `metrics`) never
modify a store and do **not** require `clio serve` to be running.

### Query logs (always use `--json` + explicit time window)

```bash
clio query --dir /var/lib/clio/logs/api --from 30m --level error --json
clio query --sources /etc/clio/sources.json --service api --from 1h \
  --filter 'level >= warning and attributes.http.route =~ "^/v1/"' --json
```

### Correlate spans and logs for one request (including cross-machine fan-out)

```bash
clio trace <32-hex-trace-id> --data-dir /var/lib/clio --from 2h --json
```

Clio stores cold segments compressed with zstd and v4 per-segment Bloom indexes
(`trace_id`, `span_id`, `code`/`event_name`) plus raw-line byte prefiltering, so
local trace lookups skip non-matching cold segments with near-zero CPU/memory overhead.

**Cross-Machine Trace Playbook (zero centralized trace backend required):**
1. Start from the `trace_id`, `machine`, and `from`/`to` window in an alert's `evidence_ref` (or any error log).
2. Run `clio trace <trace_id> --data-dir /var/lib/clio --from <from> --to <to> --json` on that machine.
3. Inspect the returned JSON discovery hints:
   - `missing_parent_span_ids`: local spans whose parent ran on an **upstream caller machine**.
   - `remote_peers`: downstream services/hosts observed in span/log attributes (`peer.service`, `server.address`, `rpc.service`, `url.host`).
   - `linked_trace_ids`: sibling/async trace IDs connected via OTel span links (e.g. queues/fan-out).
4. Run `clio trace <trace_id> --from <from> --to <to> --json` on each relevant peer host (e.g. over SSH) and stitch the combined `entries` by `parent_span_id -> span_id` and `ts_ms`.
5. For multi-trace or multi-service batch queries in one shot, use `in (...)`:
   ```bash
   clio query --dir /var/lib/clio/logs/api --from 1h \
     --filter 'trace_id in ("<tid1>", "<tid2>") and level >= warning' --json
   ```

### Aggregate counts and latency percentiles

```bash
clio agg --dir /var/lib/clio/logs/api --from 1h --group-by service --metric-field latency_ms --json
```

### Read local OTLP or emitted metrics

```bash
clio metrics --dir /var/lib/clio --from 1h --json
```

### Judge completeness before reporting

| Exit | `coverage` | Interpretation |
| --- | --- | --- |
| `0` | `complete` | Nothing is known to be missing |
| `3` | `unverified` | Answer came from journald, VictoriaLogs, or command; usable, not provably complete |
| `3` | `partial` | Some input is missing (unreadable files, retention gap, row cap, failed fan-out) — quote `reasons` |
| `1` | `unavailable` | No source answered — quote `sources_tried[].error` |
| `2` | — | Invalid CLI usage |

Never claim "no errors found" from an exit `3` or `1` result without stating
the coverage caveat. Check `truncated` and narrow the time window or filter
instead of raising `--limit` blindly.
