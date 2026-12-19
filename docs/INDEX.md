---
type: docs_index
description: Vela OTel-native logs and metrics core — product contract, architecture, storage format, OpenTelemetry mapping, query language, operations, install and release, design records, and the agent skill.
---

# Documentation index

## Scope

Vela is a single-binary, OpenTelemetry-compatible local telemetry blackbox
(`vela serve`) and zero-SPOF offline diagnostic CLI (`vela query`, `vela trace`,
`vela agg`, `vela metrics`, `vela stats`, `vela config check`, `vela webhook test`).
Applications integrate with official OpenTelemetry SDKs over standard OTLP/HTTP
with zero proprietary client SDKs. This index lists every Markdown document in the
repository and separates the normative contract, reference material,
operations, and design records.

## Reading order

1. [`README.md`](../README.md) — Overview, install, `vela serve`, and CLI quick start
2. [`getting-started.md`](getting-started.md) — Install, store a first record, and read coverage
3. [`integration.md`](integration.md) — Official OpenTelemetry SDK recipes (Rust, Go, TypeScript, Python) and signed webhooks
4. [`design/otel-blackbox.md`](design/otel-blackbox.md) — 0.3.0 architecture, local OTLP blackbox, `RemoteSink`, and OpenAPI 3.1 contract
5. [`architecture.md`](architecture.md) — Components, write and read paths, source chain, metrics, events, failure behaviour
6. [`query-language.md`](query-language.md) — Filters, sources, output, coverage, and exit codes
7. [`runbook.md`](runbook.md) — Prometheus acquisition, metric rules and sizing, Linux journal acquisition, operating streams, retention, full disk, owner busy, legacy cutover, metric intervals

## Documents

### Project

- [`README.md`](../README.md) — Project overview and quick start
- [`CHANGELOG.md`](../CHANGELOG.md) — Curated release notes (0.3.0 OTel blackbox redesign, breaking changes, known limitations)
- [`ROADMAP.md`](../ROADMAP.md) — Available, planned, deferred, and non-goal capabilities
- [`CONTRIBUTING.md`](../CONTRIBUTING.md) — Dev shell, `just check`, code style, Conventional Commits
- [`SECURITY.md`](../SECURITY.md) — Vulnerability reporting and threat model
- [`AGENTS.md`](../AGENTS.md) — Rules and layout for coding agents

### Contract and reference

- [Living Specs](../specs/README.md) — Canonical normative contracts, architecture invariants, and ADRs managed with Vasco (authoritative where historical docs below differ)

- [`product-contract.md`](product-contract.md) — Historical 0.2/0.3 product contract reference (superseded by [Living Specs](../specs/README.md) where they differ)
- [`architecture.md`](architecture.md) — Crates and SDKs, data flow, fallback and fan-out, L0–L3 event tiers, failure table
- [`storage.md`](storage.md) — Stream layout, `policy.json`, index and retention files, write lifecycle, recovery, metrics directories, legacy (0.1) compatibility
- [`otel-mapping.md`](otel-mapping.md) — `record` versus OTel `LogRecord`, definitions, values, severity, OTLP import, query projection, legacy rows, metric data points
- [`query-language.md`](query-language.md) — Input selection, time bounds, filter grammar and semantics, `--file`/`--map`, sources, result document, coverage and exit codes, `agg`, `metrics`, `tail`

### Operations

- [`getting-started.md`](getting-started.md) — First record, first query, and how to read coverage
- [`runbook.md`](runbook.md) — Inspecting and maintaining streams, retention changes, disk full, owner busy, damaged segments, legacy cutover, metric intervals, ingest, non-zero exits, fleet Hub status
- [`install.md`](install.md) — Installing and upgrading the `vela` CLI (npm, PyPI, Cargo, GitHub Releases)
- [`releasing.md`](releasing.md) — Release process and artifact verification
- [`integration.md`](integration.md) — Integrating applications via official OTel SDKs and OpenAPI 3.1 webhooks
- [`../bench/sota/README.md`](../bench/sota/README.md) — `just bench-sota`: reproducible size, ingest and query comparison against VictoriaLogs, VictoriaTraces, VictoriaMetrics, ClickHouse and Prometheus, with a 1.10x gate
- [`profiles.md`](profiles.md) — Composable workload profiles (`infra-ops`, `agent-dev`, `frontier-eval`) built purely in TOML over the domain-neutral Vela binary

### Design records

Design documents explain why Vela works the way it does. Where they differ
from the documents above, the product contract and reference documents
describe the shipped 0.3.0 behaviour (note: `product-contract.md` covers the foundational `vela-observability-fs` storage guarantees; see `integration.md`, `design/otel-blackbox.md`, and `spec/openapi.yaml` for 0.3.0 OTLP/HTTP and remote sinks).

- [`design/otel-blackbox.md`](design/otel-blackbox.md) — Local OTel blackbox redesign, `RemoteSink`, and OpenAPI 3.1 contract
- [`design/sota-storage-query.md`](design/sota-storage-query.md) — Target v0.4+ SOTA columnar storage, vectorized query execution, per-stream config overrides, and minimal agent/eval rebuilds
- [`design/overview.md`](design/overview.md) — Historical 0.2 design overview
- [`design/storage.md`](design/storage.md) — Plain-file storage modelled on journald and VictoriaMetrics, single owner, ingest pipe, legacy compatibility
- [`design/data-model.md`](design/data-model.md) — OTel-native records, values, definitions, idempotent metrics, traces, event projection, legacy row mapping
- [`design/query.md`](design/query.md) — Filters, performance, aggregation, outcomes, OTLP logs ingest, benchmark gates
- [`design/release.md`](design/release.md) — Packages, SDK surface, repository standard, website, release pipeline

### Package READMEs, SDK, and skill

- [`../spec/openapi.yaml`](../spec/openapi.yaml) — OpenAPI 3.1 contract (`/healthz`, `/stats`, `velaAlert` webhook)
- [`../examples/vela.toml`](../examples/vela.toml) and [`../examples/`](../examples/rust/README.md) — Reference config and official OTel SDK recipes
- [`../examples/profiles/infra-ops/README.md`](../examples/profiles/infra-ops/README.md), [`../examples/profiles/agent-dev/README.md`](../examples/profiles/agent-dev/README.md), and [`../examples/profiles/frontier-eval/README.md`](../examples/profiles/frontier-eval/README.md) — Validated Stage D workload profiles (`infra-ops`, `agent-dev`, `frontier-eval`)
- [`../packaging/npm/vela-observability/README.md`](../packaging/npm/vela-observability/README.md) — npm `vela-observability` CLI launcher
- [`../packaging/pypi/vela-observability/README.md`](../packaging/pypi/vela-observability/README.md) — PyPI `vela-observability` wheels
- [`../packaging/cargo/vela-observability.md`](../packaging/cargo/vela-observability.md), [`vela-observability-core.md`](../packaging/cargo/vela-observability-core.md), [`vela-observability-fs.md`](../packaging/cargo/vela-observability-fs.md), [`vela-observability-otlp.md`](../packaging/cargo/vela-observability-otlp.md), [`vela-observability-sources.md`](../packaging/cargo/vela-observability-sources.md), [`vela-observability-server.md`](../packaging/cargo/vela-observability-server.md) — crates.io READMEs
- [`../edge/cloudflare/README.md`](../edge/cloudflare/README.md) — TypeScript bridge to the `vela-wasm` module and its parity tests (no deployable Worker until the Cloudflare-native Hub lands)
- [`../skills/vela/SKILL.md`](../skills/vela/SKILL.md) — Agent skill for querying, aggregating, and reading metrics with the `vela` CLI
- [`../skills/vela/references/output.md`](../skills/vela/references/output.md) — JSON output shapes for the skill
