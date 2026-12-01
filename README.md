<p align="center"><img src="site/assets/clio-mark.svg" width="96" height="96" alt="Clio"></p>

<h1 align="center">Clio</h1>

<p align="center">
  A single-binary, ultra-low-cost, 100% OpenTelemetry-compatible local
  telemetry blackbox and zero-SPOF diagnostic CLI.
</p>

<p align="center">
  <a href="LICENSE"><img src="https://img.shields.io/badge/license-MIT-132A62.svg" alt="MIT license"></a>
  <img src="https://img.shields.io/badge/engine-Rust-132A62.svg" alt="Rust engine">
  <img src="https://img.shields.io/badge/protocol-OTLP%2FHTTP-3476E8.svg" alt="OTLP/HTTP">
  <img src="https://img.shields.io/badge/contract-OpenAPI%203.1-20B779.svg" alt="OpenAPI 3.1">
</p>

Clio keeps raw logs, metrics, and optional traces on the machine that produced
them, in plain NDJSON and zstd files you can read with `rg`, `jq`, and
`zstdcat`. Applications use **official OpenTelemetry SDKs** with zero Clio
lock-in; one static `clio` binary receives standard OTLP/HTTP (`clio serve`),
queries local files, journald, VictoriaLogs, or commands without requiring a
running daemon (`clio query`, `clio trace`, `clio agg`, `clio metrics`), and
forwards only explicitly allowlisted metrics or signed critical alert webhooks
(`spec/openapi.yaml`).

Website: <https://dravengarden.github.io/clio/>

## Design Principles

- **100% standard OpenTelemetry ingress, zero proprietary SDKs.** Point any
  Rust (`tracing`), Go (`slog`), Python (`logging`), Node.js, or edge app at
  `OTEL_EXPORTER_OTLP_ENDPOINT=http://127.0.0.1:4318`. Switch backends anytime
  by changing one environment variable.
- **Zero default cloud cost.** Raw telemetry (`L0`) stays local under strict
  age and byte budgets (zstd cold segments, 6x-15x compression). Remote sinks
  are off by default and enforce explicit metric allowlists or critical-only
  alert policies with storm budgets (`<= 4 KiB` redacted payloads).
- **Minimal machine impact.** Very-high-probability reliability without WAL or
  per-record `fsync`: losing ~1 s on crash is acceptable; slowing applications
  or running a heavy database is not.
- **Zero-SPOF diagnosis for humans and AI.** `clio query`, `clio trace`,
  `clio agg`, and `clio metrics` read disk directly even when `clio serve` is
  stopped, fall back across multiple sources, and always report `coverage`,
  `reasons`, and `sources_tried`.
- **OpenAPI 3.1 + Skills instead of SDK maintenance.** Clio ships
  [`spec/openapi.yaml`](spec/openapi.yaml), deterministic signing vectors in
  [`spec/vectors/`](spec/vectors/), 20-line official SDK recipes in
  [`examples/`](examples/), and an agent skill in [`skills/clio/`](skills/clio/).

## Install

One static CLI binary for Linux (`x86_64`, `aarch64`) and macOS (Apple silicon):

```bash
cargo install clio-cli --locked        # crates.io
npm install --global @dravengarden/clio
uv tool install clio-logs              # or: pip install clio-logs
clio --version
```

## Quick Start

```bash
# Terminal 1: validate examples/clio.toml (data_dir = "/tmp/clio-example") and run the OTLP receiver
clio config check --file examples/clio.toml --json
clio serve --config examples/clio.toml
```

```bash
# Terminal 2: point any official OTel SDK application at local Clio, then query offline
OTEL_SERVICE_NAME=api OTEL_EXPORTER_OTLP_ENDPOINT=http://127.0.0.1:4318 ./my-app

# Query, aggregate, and correlate traces directly from data_dir (works even after clio serve stops)
clio query --dir /tmp/clio-example/logs/api --from 30m --level error --json
clio trace 4bf92f3577b34da6a3ce929d0e0e4736 --data-dir /tmp/clio-example --json
clio agg --dir /tmp/clio-example/logs/api --from 1h --group-by service --metric-field latency_ms --json
clio metrics --dir /tmp/clio-example --from 1h --json

# Optional: test a signed alert webhook once configured in your clio.toml
clio webhook test --config examples/clio.toml --sink critical-alerts
```

## Documentation

| Document | Purpose |
| --- | --- |
| [docs/integration.md](docs/integration.md) | Official OTel SDK recipes (Rust, Go, TS, Python) & webhook verification |
| [spec/openapi.yaml](spec/openapi.yaml) | OpenAPI 3.1 contract (`/healthz`, `/stats`, signed `clioAlert` webhook) |
| [docs/design/otel-blackbox.md](docs/design/otel-blackbox.md) | Complete local OTel blackbox redesign & architecture rationale |
| [docs/architecture.md](docs/architecture.md) | Components, OTLP ingress, local store, `RemoteSink`, failure behaviour |
| [docs/product-contract.md](docs/product-contract.md) | Normative guarantees and non-guarantees |
| [docs/query-language.md](docs/query-language.md) | Filters, sources, coverage, and exit codes |
| [docs/storage.md](docs/storage.md) | On-disk layout (current and read-only legacy 0.1) |
| [docs/install.md](docs/install.md) | Installation, checksums, and upgrades |
| [skills/clio/SKILL.md](skills/clio/SKILL.md) | AI agent skill for integrating with and diagnosing via Clio |
| [docs/INDEX.md](docs/INDEX.md) | Index of every Markdown document |

## Development

```bash
nix develop -c just check
nix develop -c just release-tooling-check
```

## License

[MIT](LICENSE).
