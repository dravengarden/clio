---
description: Describes the Clio collector, local storage, remote delivery, and offline read paths.
---

# Clio Architecture

Clio is a single Rust binary combining a local OTLP/HTTP telemetry blackbox
(`clio serve`) with a lock-free, multi-source diagnostic CLI (`clio query`,
`clio trace`, `clio agg`, `clio metrics`, `clio tail`, `clio stats`).

## Components

```mermaid
flowchart LR
    Apps["Any App (Official OTel SDKs)"] -->|"OTLP/HTTP (Protobuf/JSON)
127.0.0.1:4318 or Unix socket"| S["clio serve"]
    E["Prometheus or OpenMetrics endpoint"] --> P
    J["journalctl"] --> P["clio pull (Linux)"]
    P -->|"Unix OTLP and sync polling"| S
    S --> FS[("clio-fs
logs/<svc>/, traces/<svc>/, metrics/, raw-metrics-v1/")]
    S -.->|"Isolated Bounded Queues"| R["RemotePipeline (RemoteSink)"]
    FS --> Q["clio query / trace / agg / metrics"]
    EXT["journald / VictoriaLogs / NDJSON / command"] --> Q
    R -->|"otlp_http (allowlisted L1)"| OTLP["Remote OTLP Backend"]
    R -->|"webhook (signed L3, <=4 KiB)"| WH["Alert Router / Webhook"]
    R -->|"command (extensible)"| CMD["External Adapter"]
```

| Crate | Role |
| --- | --- |
| `clio-core` | OTel `LogRecord`, `Attr`, `Filter`, histograms, `QueryResult`/`Coverage`, `EpisodeBudget`, `redact`, OpenAPI `WebhookEvent`/`EvidenceRef`. Compiles to `wasm32`. |
| `clio-compute` | Bounded row and metric plans, evaluation clocks, coverage and episode state |
| `clio-cel` | Typed CEL expressions for rows and decisions |
| `clio-promql` | Strict PromQL subset compiled to MetricPlanV1 |
| `clio-otlp` | Zero-macro OTLP v1 Protobuf and JSON codecs for logs, metrics, and traces. |
| `clio-fs` | Single-owner plain-file store (`active-<n>.jsonl`, `seg-<n>.jsonl.zst`, `.idx.json`), zstd compression, retention, query/agg scans, metric intervals and raw sample storage. |
| `clio-sources` | Multi-source fallback and fan-out (`log_fs`, `ndjson_file`, `journald`, `victoria_logs`, `command`). |
| `clio-server` | `clio.toml` validation (`config check`), HMAC-SHA256 webhook signing/verification, per-service `StreamManager`, OTLP/HTTP loopback/Unix-socket server, and `RemoteSink` pipeline. |
| `clio-cli` | The `clio` binary. |

## Write Path (`clio serve`)

1. Applications instrument with official OpenTelemetry SDKs (or native
   `tracing` / `slog` / `logging` bridges) and export OTLP/HTTP Protobuf or
   JSON (optionally gzipped) to local loopback (`127.0.0.1:4318`) or a Unix
   domain socket (`/run/clio/otlp.sock`).
2. `clio serve` enforces `server.max_request_bytes`, decodes the batch, and
   routes logs/traces by sanitized `service.name` (capped at `max_streams`,
   overflow `_other`) into per-service `clio-fs` `AsyncLogWriter`s.
3. Traces obey `signals.traces.mode` (`off` by default, `errors_slow`,
   `summary`, or `full`). Metric acceptance waits for durable WAL
   prefix publication under `<data_dir>/raw-metrics-v1/`. The independent
   compute worker evaluates raw queries on aligned clocks, including silence.
4. Local `clio-fs` writers append batches, group syncs on a timer and at rotation, compress cold
   segments with rate-limited zstd, and enforce both per-stream and
   `storage.global_max_bytes` caps.

The [standalone pull process](runbook.md#journal-acquisition-on-linux)
holds its own checkpoints and only needs journal permissions for journal acquisition. Only serve writes the
stream. A log append receipt identifies the stream, writer epoch,
generation and exclusive end byte. Pull waits for a covering watermark
on that same stream and epoch before retiring the group.

## Remote Pipeline (`RemoteSink`)

Remote delivery is disabled by default and strictly decoupled from local disk
writes:

- Every configured sink (`[[remote.otlp]]`, `[[remote.webhook]]`,
  `[[remote.command]]`) owns an independent bounded queue and worker thread.
- `otlp_http` requires an explicit `allow_metrics` list or `min_severity`
  floor plus an hourly byte budget (`max_bytes_per_hour`).
- `webhook` filters by `min_severity` (default `fatal`), redacts secrets,
  caps payloads to `<= 4096` bytes, enforces `EpisodeBudget` deduplication,
  attaches `evidence_ref`, and signs every request with HMAC-SHA256
  (`X-Clio-Delivery-Id`, `X-Clio-Timestamp`, `X-Clio-Signature`) per
  [`spec/openapi.yaml`](../spec/openapi.yaml).
- Self-observability counters (`sent`, `retried`, `dropped`, `backlog`,
  `last_error`, `actual_retention_hours`, `total_bytes`) are exposed on
  `GET /stats`.

## Read Path (Zero-SPOF)

`clio query`, `clio trace`, `clio agg`, `clio metrics`, `clio tail`, and
`clio stats` read files directly without locks and without requiring
`clio serve` to be alive. Multi-source fallback and fan-out always return
explicit `coverage` (`complete`, `unverified`, `partial`, `unavailable`),
`reasons`, and `sources_tried`.
