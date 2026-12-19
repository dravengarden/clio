---
description: Describes the Vela collector, local storage, remote delivery, and offline read paths.
---

# Vela Architecture

Vela is a single Rust binary combining a local OTLP/HTTP telemetry blackbox
(`vela serve`) with a lock-free, multi-source diagnostic CLI (`vela query`,
`vela trace`, `vela agg`, `vela metrics`, `vela tail`, `vela stats`).

## Components

```mermaid
flowchart LR
    Apps["Any App (Official OTel SDKs)"] -->|"OTLP/HTTP (Protobuf/JSON)
127.0.0.1:4318 or Unix socket"| S["vela serve"]
    E["Prometheus or OpenMetrics endpoint"] --> P
    J["journalctl"] --> P["vela pull (Linux)"]
    P -->|"Unix OTLP and sync polling"| S
    S --> FS[("vela-observability-fs
logs/<svc>/, traces/<svc>/, metrics/, raw-metrics-v1/")]
    S -.->|"Isolated Bounded Queues"| R["RemotePipeline (remote.webhook)"]
    FS --> Q["vela query / trace / agg / metrics"]
    EXT["journald / NDJSON files"] --> Q
    R -->|"webhook (signed L3, <=4 KiB)"| WH["Alert Router / Webhook"]
```

| Crate | Role |
| --- | --- |
| `vela-observability-core` | OTel `LogRecord`, `Attr`, `Filter`, histograms, `QueryResult`/`Coverage`, `EpisodeBudget`, `redact`, OpenAPI `WebhookEvent`/`EvidenceRef`. Compiles to `wasm32`. |
| `vela-observability-compute` | Bounded row and metric plans, evaluation clocks, coverage and episode state |
| `vela-observability-cel` | Typed CEL expressions for rows and decisions |
| `vela-observability-promql` | Strict PromQL subset compiled to MetricPlanV1 |
| `vela-observability-otlp` | Zero-macro OTLP v1 Protobuf and JSON codecs for logs, metrics, and traces. |
| `vela-observability-fs` | Single-owner plain-file store (`active-<n>.jsonl`, `seg-<n>.jsonl.zst`, `.idx.json`), zstd compression, retention, query/agg scans, metric intervals and raw sample storage. |
| `vela-observability-sources` | Multi-source fallback and fan-out (`log_fs`, `ndjson_file`, `journald`). |
| `vela-observability-query` | Shared diagnostic query engine, target resolver, `vela exec`, and deterministic federation merge. |
| `vela-observability-mcp` | Read-only 5-tool stdio MCP server (`vela mcp --stdio`). |
| `vela-observability-wasm` | Zero-dependency `wasm32` bridge over `vela-observability-core`. |
| `vela-observability-server` | `vela.toml` validation (`config check`), HMAC-SHA256 webhook signing/verification, per-service `StreamManager`, OTLP/HTTP loopback/Unix-socket server, and `remote.webhook` pipeline. |
| `vela-observability` | The `vela` binary. |

## Write Path (`vela serve`)

1. Applications instrument with official OpenTelemetry SDKs (or native
   `tracing` / `slog` / `logging` bridges) and export OTLP/HTTP Protobuf or
   JSON (optionally gzipped) to local loopback (`127.0.0.1:4318`) or a Unix
   domain socket (`/run/vela/otlp.sock`).
2. `vela serve` enforces `server.max_request_bytes`, decodes the batch, and
   routes logs/traces by sanitized `service.name` (capped at `max_streams`,
   overflow `_other`) into per-service `vela-observability-fs` `AsyncLogWriter`s.
3. Traces obey `signals.traces.mode` (`off` by default, `errors_slow`,
   `summary`, or `full`). Metric acceptance waits for durable WAL
   prefix publication under `<data_dir>/raw-metrics-v1/`. The independent
   compute worker evaluates raw queries on aligned clocks, including silence.
4. Local `vela-observability-fs` writers append batches, group syncs on a timer and at rotation, compress cold
   segments with rate-limited zstd, and enforce both per-stream and
   `storage.global_max_bytes` caps.
5. Optional [`[limits]`](runbook.md#limit-memory-cpu-disk-and-network) bound
   threads, memory, connections and rates. A request is refused as a whole before
   step 4, and background work waits before that happens.

The [standalone pull process](runbook.md#journal-acquisition-on-linux)
holds its own checkpoints and only needs journal permissions for journal acquisition. Only serve writes the
stream. A log append receipt identifies the stream, writer epoch,
generation and exclusive end byte. Pull waits for a covering watermark
on that same stream and epoch before retiring the group.

## Remote Pipeline (`RemoteSink`)

Remote delivery is disabled by default and strictly decoupled from local disk
writes:

- Every configured `[[remote.webhook]]` sink owns an independent bounded queue
  and worker thread.
- `webhook` filters direct log alerts by `min_severity` (default `fatal`) and
  delivers live rule transitions (`Firing`/`Resolved`), redacts secrets, caps
  payloads to `<= 4096` bytes, enforces `EpisodeBudget` deduplication,
  attaches `evidence_ref`, and signs every request with HMAC-SHA256
  (`X-Vela-Delivery-Id`, `X-Vela-Timestamp`, `X-Vela-Signature`) per
  [`spec/openapi.yaml`](../spec/openapi.yaml).
- Self-observability counters (`sent`, `retried`, `dropped`, `backlog`,
  `last_error`, `actual_retention_hours`, `total_bytes`) are exposed on
  `GET /stats`.

## Read Path (Zero-SPOF)

`vela query`, `vela trace`, `vela agg`, `vela metrics`, `vela tail`, and
`vela stats` read files directly without locks and without requiring
`vela serve` to be alive. Multi-source fallback and fan-out always return
explicit `coverage` (`complete`, `unverified`, `partial`, `unavailable`),
`reasons`, and `sources_tried`.
