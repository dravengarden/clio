# AGENTS.md — Clio

Operating rules for coding agents and humans working in this repository.

## Project at a glance

- **What:** a single-binary Rust local OpenTelemetry blackbox (`clio serve`)
  and zero-SPOF diagnostic CLI (`clio query`, `clio trace`, `clio agg`,
  `clio metrics`, `clio tail`, `clio stats`, `clio config check`,
  `clio webhook test`).
- **No proprietary client SDKs:** Applications integrate with official
  OpenTelemetry SDKs over standard OTLP/HTTP. Clio's own HTTP and outbound
  webhook contracts live in [`spec/openapi.yaml`](spec/openapi.yaml) with
  deterministic test vectors in [`spec/vectors/`](spec/vectors/). Integration
  guidance lives in [`docs/integration.md`](docs/integration.md),
  [`examples/`](examples/), and [`skills/clio/SKILL.md`](skills/clio/SKILL.md).
- **Crate layout:**

  | Directory | Contents |
  | --- | --- |
  | `rust/crates/clio-core` | OTel `LogRecord`, `Attr`, `Filter`, metrics/histograms, `QueryResult`/`Coverage`, `EpisodeBudget`, `redact`, OpenAPI `WebhookEvent`/`EvidenceRef` (WASM-compatible) |
  | `rust/crates/clio-compute` | Bounded row and metric plans, evaluation clocks, coverage and episode state |
  | `rust/crates/clio-cel` | Typed CEL expressions for rows and decisions |
  | `rust/crates/clio-promql` | Strict PromQL subset compiled to MetricPlanV1 |
  | `rust/crates/clio-otlp` | Zero-macro OTLP v1 Protobuf (`prost::encoding`) & JSON codecs for logs, metrics, and traces |
  | `rust/crates/clio-fs` | Single-owner plain-file store (`active-<n>.jsonl`, `seg-<n>.jsonl.zst`, `.idx.json`, `pruned.json`), zstd compression, retention, query/agg scans, intervals and raw metric WAL, blocks and manifests |
  | `rust/crates/clio-sources` | `log_fs`, `ndjson_file`, `journald`, `victoria_logs`, and `command` sources; fallback and fan-out |
  | `rust/crates/clio-server` | Strict `clio.toml` parser & `config check`, HMAC-SHA256 webhook signing/verification, multi-service `StreamManager`, OTLP/HTTP server (`clio serve`), and decoupled `RemoteSink` pipeline (`otlp_http`, `webhook`, `command`) |
  | `rust/crates/clio-cli` | The `clio` binary |
  | `spec/` | `openapi.yaml` (OpenAPI 3.1) and deterministic `vectors/` |
  | `examples/` | Reference `clio.toml` and 20-line official OTel SDK recipes |
  | `skills/clio/` | Agent skill for integrating with Clio and diagnosing production systems |

## Living specifications

- Use [specs/README.md](specs/README.md) for durable architecture, domain
  contracts, and ADRs. Migrate progressively from verified source and tests;
  distinguish documentation drift, intentional trade-offs, and suspected bugs
  rather than turning accidental behavior into a requirement.
- Keep operational guidance in [docs/INDEX.md](docs/INDEX.md) and the HTTP
  contract and vectors in `spec/`. Run `just check-spec` for both the OpenAPI
  contract check and the strict Vasco documentation/specification gate.

## Invariants

- **100% OTLP/HTTP compatibility:** Never add proprietary client logging SDKs
  or child-process ingest wrappers in other languages.
- **One owner per stream, zero-SPOF reads:** Only `clio serve` (or explicit
  `clio ingest`/`maintain`) holds `owner.lock`. Query/trace/agg/metrics never
  take locks and never require `clio serve` to be alive.
- **Cost & isolation:** Remote sinks default to disabled, require explicit
  metric allowlists or error/fatal severity floors, cap webhooks at 4 KiB,
  and run on isolated bounded queues that never block local storage or OTLP
  ingress.
- **Honest results:** Every query and trace result carries `coverage`,
  `reasons`, and `sources_tried`. Exit codes: `0` complete, `3` partial or
  unverified, `1` unavailable/error, `2` usage.
- **No duplicate crate versions:** `cargo deny` enforces
  `multiple-versions = "deny"`. Avoid adding proc-macro crates that pull
  older `syn` versions.
- **No private information:** Public repository — never commit private
  hostnames, internal domains, personal paths, or credentials. Verify with
  `just release-tooling-check`.

## Quality gates

```bash
nix develop -c just check
nix develop -c just release-tooling-check
```
