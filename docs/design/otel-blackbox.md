---
description: Explains the redesign around standard OTLP ingress, offline diagnosis, and optional remote sinks.
---

# Vela Redesign: Local OTel Blackbox & Zero-SPOF Diagnostic CLI

Status: **Accepted** (Phase 1 in progress)

## 1. Why Redesign

The 0.2.0 iteration achieved a strong plain-file storage engine (`vela-observability-fs`) and
zero-SPOF multi-source CLI (`vela query/agg/stats`), but drifted in three ways:

1. **Inverted OTel value proposition.** Claimed "OTel-native" while shipping
   four proprietary logging SDKs (Rust, Go, TypeScript, Python) that locked
   callers into a Vela-specific `Logger` API, yet lacked a standard OTLP
   network receiver.
2. **Awkward cross-language write path.** Non-Rust SDKs spawned a per-process
   `vela ingest` child process over stdin/stdout pipes, duplicating queueing,
   framing, restart throttling, and shutdown logic that official OTel SDKs
   already solve.
3. **Mixed responsibilities.** Product-specific alert triage contracts
   (`verdict`), Cloudflare D1 SQL helpers, and multi-ecosystem SDK release
   machinery were coupled into a general-purpose local log tool.

This redesign realigns Vela around a sharp, minimal boundary:

> **Vela is a single Rust binary: an ultra-low-cost, 100% OpenTelemetry-compatible
> local telemetry blackbox (`vela serve`) paired with a zero-SPOF diagnostic
> CLI (`vela query / agg / trace / tail / stats`).**

### Core Rules

- **Zero proprietary client SDKs.** Applications instrument with official
  OpenTelemetry SDKs (or native `tracing` / `slog` / `logging` bridges) and
  export standard OTLP/HTTP. Changing `OTEL_EXPORTER_OTLP_ENDPOINT` switches
  away from Vela with zero application code changes.
- **OpenAPI 3.1 + deterministic test vectors as the only Vela contract.**
  Vela's own HTTP surface (`/healthz`, `/stats`, and outbound `webhooks`) is
  specified in [`spec/openapi.yaml`](../../spec/openapi.yaml) with test vectors
  in `spec/vectors/`. Any language or AI agent can integrate cleanly without
  Vela maintaining language SDK packages.
- **Raw telemetry stays local; cloud cost defaults to $0.** Local disk holds
  compressed diagnostic history under strict age and byte budgets. Remote
  uploads are **off by default** and forward only explicitly allowlisted
  low-cardinality metrics (`L1`) or critical alerts (`L3`).
- **Very-high-probability reliability, minimal overhead.** Losing the last ~1 s
  on process crash or unsynced tail on power loss is acceptable. Blocking the
  application, running a heavy database, or adding WAL/consensus machinery is
  not.
- **Zero single point of failure for diagnosis.** Every query command reads
  files directly without requiring `vela serve` to be running, falls back
  across multiple sources (`log_fs`, `journald`, `victoria_logs`, `ndjson_file`,
  `command`), and always reports explicit `coverage`, `reasons`, and
  `sources_tried`.

---

## 2. Architecture & Data Flow

```mermaid
flowchart LR
    subgraph Apps["Any Application (Official OTel SDKs)"]
      R["Rust (tracing + otel)"]
      G["Go (slog + otelslog)"]
      T["TS / Node / Workers"]
      P["Python (logging + otel)"]
    end

    Apps -->|"OTLP/HTTP (Protobuf / JSON)\n127.0.0.1:4318 or Unix socket"| S["vela serve"]

    subgraph Vela["Single Rust Binary (vela)"]
      S --> FS[("Local Store (vela-observability-fs)\nlogs/<svc>/, metrics/, traces/<svc>/\nactive.jsonl + seg.col + idx")]
      S -.->|"Optional Remote Pipeline\n(Filter -> Redact -> Budget -> EvidenceRef)"| RS["RemoteSink Trait"]
      FS --> CLI["vela query / agg / trace / tail / stats\n(direct disk read, no daemon needed)"]
    end

    J["journald / VictoriaLogs / NDJSON / command"] --> CLI

    RS -->|"otlp_http (allowlisted L1 / error samples)"| R_OTLP["Remote OTLP Backend"]
    RS -->|"webhook (signed L3 critical, <=4 KiB)"| R_WH["Alert Router / Webhook"]
    RS -->|"command (extensible custom sink)"| R_CMD["External Adapter"]
```

### Runtime Separation

| Role | Process / Mode | Failure Isolation |
| --- | --- | --- |
| **Collector + Store Owner** | `vela serve --config /etc/vela/vela.toml` | Holds `owner.lock` on its streams. If `vela serve` stops, apps keep running (OTel SDK drops on full queue) and critical stderr still reaches `journald`. |
| **Offline Query & Analysis** | `vela query / agg / trace / tail / stats / metrics` | Lock-free direct reads over local segments + multi-source fallback. Never requires `vela serve` to be alive. |
| **Batch Import (optional)** | `vela ingest --stream <dir> --format otlp-json` | Retained for offline/batch OTLP/JSON or NDJSON files when no daemon is running. |
| **Config Preflight & Testing** | `vela config check`, `vela webhook test` | Validates candidate configs before rolling restart and verifies signed webhook delivery end-to-end. |

---

## 3. Standard OTLP Ingress (Three Signals)

`vela serve` exposes a standard **OTLP/HTTP** receiver on loopback
(`127.0.0.1:4318` by default) and/or a local Unix domain socket
(`/run/vela/otlp.sock`, mode `0660`). It never binds to `0.0.0.0` unless
explicitly configured.

- **Encodings:** `application/x-protobuf` (preferred for speed and size) and
  `application/json`, with optional `Content-Encoding: gzip`.
- **Bounded ingress:** Configurable `max_request_bytes` (default `4 MiB`) and
  per-signal queue caps. Over-limit requests return `413` / `429` cleanly so
  senders never OOM `vela serve`.
- **Stream routing:** Incoming records are partitioned by sanitized
  `resource["service.name"]` (fallback `unknown`), with a bounded maximum
  stream count (default `64`, overflow bucket `_other`) so dynamic/malicious
  service names cannot exhaust file descriptors or disk quotas.

### Signal Policies

| Endpoint | Default | Local Storage | Behavior |
| --- | --- | --- | --- |
| `POST /v1/logs` | **enabled** | `<data_dir>/logs/<service>/` | Decodes OTLP `ExportLogsServiceRequest` into `vela-observability-fs` `record` lines with per-file resource/scope definitions. Preserves `trace_id`, `span_id`, `event_name`, severity, body, and typed attributes. |
| `POST /v1/metrics` | **enabled** | `<data_dir>/metrics/` | Decodes OTLP `ExportMetricsServiceRequest` (Gauge plus delta-temporality Sum, explicit Histogram, and ExponentialHistogram) into bounded interval files readable by `vela metrics`. Cumulative Sums/Histograms are rejected with `partialSuccess`; configure OTel SDKs with `OTEL_EXPORTER_OTLP_METRICS_TEMPORALITY_PREFERENCE=delta`. Complements log-derived metrics from `vela agg --emit-metrics`. |
| `POST /v1/traces` | **`off`** | `<data_dir>/traces/<service>/` | Configurable trace retention level (below). |

### Configurable Trace Modes (`signals.traces.mode`)

1. **`off` (default):** Accepts `POST /v1/traces` with `200 OK` (empty
   `ExportTraceServiceResponse`), drops spans without disk I/O, and increments
   `traces_dropped_by_policy` in `/stats`. Returning `200` prevents client SDKs
   from flooding retry queues when tracing is intentionally disabled.
2. **`errors_slow`:** Stores spans whose `status.code == ERROR` or
   `duration_ms >= slow_threshold_ms` (plus matching root span in the same
   batch when present).
3. **`summary`:** Stores compact span summaries (IDs, parent, service, name,
   kind, status, timestamps, bounded attributes; omits verbose events/links).
4. **`full`:** Stores full spans subject to `signals.traces.max_bytes` and
   `signals.traces.max_age`.

### Cross-Signal Correlation (`vela trace <trace_id>`)

Because logs carry `trace_id` and `span_id` natively from the official OTel
SDK, `vela trace <trace_id>` scans:
- stored spans (when `traces.mode != off`), and
- all logs matching `trace_id` across local streams and configured fallback
  sources,

and prints a single chronological timeline (human or `--json` with explicit
`coverage`) for fast AI root-cause diagnosis.

---

## 4. Storage Engine (Reused from `vela-observability-fs`)

The existing `vela-observability-fs` storage engine is retained as-is for its proven
performance and crash-consistency properties:

- **Layout per stream:** `owner.lock`, `policy.json`, `pruned.json`,
  `active-<n>.jsonl`, immutable `seg-<n>.col` (`seg-<n>.jsonl.zst` before VLC1),
  atomic `seg-<n>.idx.json`.
- **Write path:** Bounded in-memory queue → ~1 s append batches → `fsync` only
  on rotation (`8 MiB` or `1 h`) → rate-limited background zstd compression →
  age + byte-budget retention.
- **Global disk cap:** In addition to per-stream caps, `vela serve` enforces a
  `storage.global_max_bytes` ceiling (evicting oldest cold segments across
  streams first) so multi-service hosts cannot exceed disk budgets.
- **Index extension:** Add optional `trace_ids` bloom/hash filter or span index
  metadata to `seg-<n>.idx.json` so `vela trace <id>` skips unrelated segments
  without decompression.
- **Legacy compatibility:** Read-only compatibility with 0.1 directories
  remains intact in `vela query` / `agg` / `tail` / `stats`.

---

## 5. Unified Configuration (`vela.toml`) & Preflight Check

All server and remote settings live in one validated TOML file. Unknown keys
are rejected (`serde(deny_unknown_fields)`) to catch typos immediately.

### Candidate Preflight (`vela config check`)

```bash
vela config check --file /etc/vela/vela.toml.new --json
```

Checks before starting or rolling-restarting `vela serve`:
1. TOML syntax and strict schema validation (no unknown keys, valid durations,
   sizes, URLs, and regex filters).
2. Secret files referenced by `*_file` exist, are non-empty, and are readable
   (permissions warning if world-readable).
3. Storage paths are writable (or parent directory is writable when new).
4. Remote sinks obey safety invariants:
   - Every remote sink must declare an explicit allowlist or severity floor
     (never accidentally ship raw `L0` debug/info logs to a remote endpoint).
   - Webhook sinks must cap `max_payload_bytes <= 4096`.
5. Emits structured JSON diagnostics (`field`, `code`, `message`, `hint`) so AI
   agents can fix config errors deterministically before replacing a running
   instance.

### Example `vela.toml`

```toml
machine = "node-1"

[server]
# Bind loopback HTTP and/or a local Unix socket; never wildcard by default.
http_listen = "127.0.0.1:4318"
unix_socket = "/run/vela/otlp.sock"
max_request_bytes = "4 MiB"

[storage]
data_dir = "/var/lib/vela"
global_max_bytes = "2 GiB"
max_streams = 64

[signals.logs]
enabled = true
max_age = "72h"
max_bytes_per_stream = "512 MiB"
segment_bytes = "8 MiB"
rotate_interval = "1h"

[signals.metrics]
enabled = true
max_age = "7d"
max_bytes = "256 MiB"

[signals.traces]
mode = "off"               # off | errors_slow | summary | full
slow_threshold_ms = 1000
max_age = "24h"
max_bytes_per_stream = "128 MiB"

# --- Optional Remote Sinks (all disabled unless explicitly configured) ---

# 1. Forward allowlisted low-cardinality metrics or critical logs via OTLP/HTTP.
[[remote.otlp]]
name = "central-metrics"
endpoint = "https://metrics.example.com/v1/metrics"
signal = "metrics"         # logs | metrics (traces remain local for `vela trace`)
encoding = "protobuf"      # protobuf (JSON forwarding not yet supported; rejected at preflight)
compression = "gzip"
bearer_token_file = "/run/secrets/vela-metrics-token"
allow_metrics = ["http.server.request.duration", "process.runtime.memory"]
flush_interval = "60s"
queue_capacity = 256
max_bytes_per_hour = "10 MiB"

# 2. Push signed, deduplicated critical alerts (<= 4 KiB) to any webhook router.
[[remote.webhook]]
name = "critical-alerts"
url = "https://alerts.example.com/api/vela/webhook"
signing_secret_file = "/run/secrets/vela-webhook-secret"
min_severity = "fatal"     # critical-only alert path
episode_key_attr = "vela.episode_key"
max_payload_bytes = 4096
max_events_per_hour = 30
cooldown = "5m"
queue_capacity = 128

# 3. Extensible custom sink via external adapter process (optional).
# [[remote.command]]
# name = "custom-bridge"
# argv = ["/usr/local/bin/my-vela-sink"]
# signal = "webhook_event"
# timeout = "10s"
```

---

## 6. Remote Pipeline & `RemoteSink` Interface

Remote delivery is strictly isolated from local storage:

```text
Incoming Record/Metric
   │
   ├──▶ Local Store (always first, never waits on remote)
   │
   └──▶ Remote Pipeline (per configured sink, independent bounded queue)
          1. Filter / Allowlist   (only allowed metrics, or severity >= min_severity)
          2. Redact & Truncate    (strip secret keys/patterns, cap <= 4 KiB for webhooks)
          3. EpisodeBudget        (deduplicate active critical episodes; settle state on delivery)
          4. EvidenceRef Enrich   (attach machine, service, stream path, time window, trace_id)
          5. RemoteSink::send()   (async HTTP / command, exponential backoff, drop on overflow)
```

### Rust Trait Contract

```rust
pub enum DeliveryOutcome {
    Delivered,
    Retryable { reason: String, retry_after_ms: Option<u64> },
    Permanent { reason: String },
}

pub trait RemoteSink: Send + Sync {
    fn name(&self) -> &str;
    fn kind(&self) -> &'static str;
    fn send(&self, payload: &OutboundPayload) -> DeliveryOutcome;
}
```

### Delivery & Self-Observability Guarantees

- **HTTP-only built-in network transports (`otlp_http` and `webhook`):** Zero
  idle connections, zero heartbeats, zero stateful server requirements. `2xx`
  acknowledges delivery; OTLP retries `429` / `502` / `503` / `504` (never `500`, preventing delta replay double-counting) and webhooks retry `429` / `5xx`, both with capped exponential backoff;
  other `4xx` counts as permanent failure and drops immediately.
- **No WebSocket built in:** Unidirectional low-frequency uploads do not need
  long-lived sockets. Future bidirectional or custom transports plug into
  `RemoteSink` or `[[remote.command]]` without complicating Vela core.
- **HMAC Webhook Authentication:** Every webhook request includes:
  - `X-Vela-Delivery-Id`: unique idempotency key (stable across retries of the
    same event)
  - `X-Vela-Timestamp`: Unix epoch seconds
  - `X-Vela-Signature`: `sha256=<hex(HMAC-SHA256(secret, "{timestamp}.{raw_body}"))>`
- **Self-Observability (`/stats`):** Exposes `ingest_accepted`, `ingest_dropped`,
  `storage_bytes`, `actual_retention_hours`, and per-sink `sent`, `retried`,
  `dropped`, `backlog`, `last_error`, `last_success_ms`.
- **Live Verification (`vela webhook test`):** Sends a signed synthetic test
  event (`kind: "test"`) to a configured sink and prints the HTTP status and
  latency.

---

## 7. OpenAPI 3.1 Contract & Test Vectors

Instead of publishing Go, TypeScript, and Python SDKs, the repository ships:

1. **`spec/openapi.yaml`** (OpenAPI 3.1.0):
   - Local loopback endpoints: `GET /healthz`, `GET /stats`
   - Outbound `webhooks.velaAlert` (`POST`): exact headers, `WebhookEvent`,
     `EvidenceRef`, size limits, and status code semantics.
2. **`spec/vectors/`**:
   - Deterministic JSON fixtures containing exact `secret`, `timestamp`,
     `delivery_id`, `raw_body`, and expected `X-Vela-Signature` hex digest.
   - Any receiver (Rust, Go, TypeScript, Python, Cloudflare Worker) can verify
     its signature check and parser against these vectors in a few lines of
     code.
3. **`examples/{rust,go,typescript,python}/`**:
   - Short (~20–30 line) official OpenTelemetry SDK setup recipes showing
     one-place service registration (`tracing` in Rust, `slog` + `otelslog` in
     Go, `logging` in Python, OTel JS / minimal `fetch` OTLP JSON in
     TypeScript/Workers). These are documentation examples, not published SDKs.

---

## 8. Repository Pruning & Migration Plan

### Keep / Evolve / Remove Map

| Path | Action | Rationale |
| --- | --- | --- |
| `rust/crates/vela-fs` | **Keep & evolve** | Core plain-file store, zstd compression, retention, crash tests, metrics intervals, legacy 0.1 reader. Add multi-stream manager and span/metric storage. |
| `rust/crates/vela-core` | **Keep & prune** | Keep OTel `LogRecord`, `Attr`, `Filter`, `metrics`, `QueryResult`/`Coverage`, `EpisodeBudget`, `redact`. Remove `Verdict`, D1 rotation SQL, and `LocalSink` legacy write helpers. |
| `rust/crates/vela-otlp` | **Evolve** | Add OTLP/Protobuf (`prost`) alongside OTLP/JSON for logs, metrics, and traces. |
| `rust/crates/vela-sources` | **Keep** | Multi-source zero-SPOF queries (`log_fs`, `ndjson_file`, `journald`, `victoria_logs`, `command`, fallback/fan-out). |
| `rust/crates/vela-cli` | **Evolve** | Add `serve`, `config check`, `trace`, `webhook test`; keep `query`, `agg`, `tail`, `stats`, `metrics`, `maintain`, `ingest`. |
| `rust/crates/vela-transport` | **Replace** | Replace with clean `RemoteSink` pipeline (`otlp_http`, `webhook`, `command`) inside `vela-observability-server` (or `vela-remote`). |
| `go/`, `ts/`, `python/` | **Remove** | Replaced by official OTel SDKs + `spec/openapi.yaml` + `examples/`. Eliminates child-process ingest pipes and 3 language toolchains. |
| `packaging/npm/`, `packaging/pypi/`, `packaging/cargo/` | **Keep CLI channels** | Keep single-CLI multi-ecosystem distribution (`vela-observability` + platform packages on npm, `vela-observability` platform wheels on PyPI, `vela-observability` and workspace crates on crates.io, static tarballs on GitHub Releases). Drop SDK packages (`vela-observability-core`, `vela-sdk`, `go/vX.Y.Z`). |
| `skills/vela/` | **Evolve** | Primary AI-agent integration & diagnostic skill: guides agents through official OTel SDK integration, `vela.toml` configuration, webhook verification, and `vela query/agg/trace` diagnosis. |
| `contracts/event.json`, `contracts/verdict.json` | **Replace** | Superseded by `spec/openapi.yaml` and `spec/vectors/`. Business triage verdicts belong to alert routers, not Vela. |
| `docs/cloudflare-guide.md` | **Remove** | Edge D1 table rotation is application-specific, not part of Vela. |
| `spec/openapi.yaml`, `spec/vectors/`, `examples/` | **Add** | Single source of truth for Vela's HTTP/webhook contracts and official OTel SDK usage recipes. |

### Phased Execution Plan

1. **Phase 1 — Prune & Contract Lock:**
   - Remove `go/`, `ts/`, `python/`, unused SDK packaging, `Verdict`, and D1
     SQL helpers; simplify `justfile` and CI to pure Rust + spec checks.
   - Finalize `spec/openapi.yaml`, `spec/vectors/`, `vela.toml` parser, and
     `vela config check` with unit tests.
2. **Phase 2 — OTLP/HTTP Receiver & Multi-Signal Local Store (`vela serve`):**
   - Implement lightweight `vela serve` (loopback HTTP + Unix socket, `gzip`,
     Protobuf + JSON) for `/v1/logs`, `/v1/metrics`, `/v1/traces`
     (`off | errors_slow | summary | full`), `/healthz`, and `/stats`.
   - Add per-service stream routing with `global_max_bytes` and `max_streams`.
   - Add `vela trace <trace_id>` combining spans and logs.
3. **Phase 3 — RemoteSink Pipeline:**
   - Implement `RemoteSink` trait, bounded async queues, allowlist filters,
     redaction, `EpisodeBudget` delivery-settled storm protection, automatic
     `evidence_ref`, `otlp_http`, `webhook` (HMAC signed), `command` sink, and
     `vela webhook test`.
4. **Phase 4 — Recipes, Benchmarks & Docs:**
   - Add minimal official OTel SDK recipes under `examples/`.
   - Verify benchmark gates (below) and update `README.md`, `AGENTS.md`,
     `docs/`, and `skills/vela/`.

### Performance & Resource Gates

- **Idle footprint (`vela serve`):** RSS `<= 25 MiB`, CPU `~0%`.
- **Ingest throughput:** `>= 10,000` logs/s (200-byte OTLP/Protobuf batches)
  with server CPU `<= 5%` of one core and write amplification `<= 1.2`.
- **Disk compression:** `>= 5x` on typical structured diagnostic logs via zstd
  cold segments.
- **Query latency:** 200,000 local records scanned and aggregated in `< 500 ms`
  without row-budget truncation.
- **Zero-SPOF test:** Killing `vela serve` leaves all previously appended data
  immediately queryable via `vela query`, with accurate `coverage`.
