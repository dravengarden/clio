---
type: docs_index
description: Clio OTel-native logs and metrics core — product contract, architecture, storage format, OpenTelemetry mapping, query language, operations, install and release, v2 design records, and the agent skill.
---

# Documentation index

## Scope

Clio is a low-cost, OpenTelemetry-native logs and metrics core: an embedded
single-owner plain-file store, zero-SPOF multi-source queries, aggregation
into idempotent metric intervals, OTLP logs ingest, and SDKs for Rust, Go,
TypeScript, and Python. This index lists every Markdown document in the
repository and separates the normative contract, reference material,
operations, and design records.

## Reading order

1. [`README.md`](../README.md) — Overview, design principle, install, quick start, CLI and SDK snippets
2. [`product-contract.md`](product-contract.md) — Normative guarantees and non-guarantees
3. [`architecture.md`](architecture.md) — Components, write and read paths, source chain, metrics, events, failure behaviour
4. [`query-language.md`](query-language.md) — Filters, sources, output, coverage, and exit codes
5. [`runbook.md`](runbook.md) — Operating streams, retention, full disk, owner busy, v1 cutover, metric intervals

## Documents

### Project

- [`README.md`](../README.md) — Project overview and quick start
- [`CHANGELOG.md`](../CHANGELOG.md) — Curated release notes (0.2.0 highlights, breaking changes, known limitations)
- [`ROADMAP.md`](../ROADMAP.md) — Available, planned, deferred, and non-goal capabilities
- [`CONTRIBUTING.md`](../CONTRIBUTING.md) — Dev shell, `just check`, code style, Conventional Commits
- [`SECURITY.md`](../SECURITY.md) — Vulnerability reporting and threat model
- [`AGENTS.md`](../AGENTS.md) — Rules and layout for coding agents

### Contract and reference

- [`product-contract.md`](product-contract.md) — What writing, reading, metrics, and ingest guarantee, and what they deliberately do not
- [`architecture.md`](architecture.md) — Crates and SDKs, data flow, fallback and fan-out, L0–L3 event tiers, failure table
- [`storage.md`](storage.md) — v2 stream layout, `policy.json`, index and retention files, write lifecycle, recovery, metrics directories, v1 compatibility
- [`otel-mapping.md`](otel-mapping.md) — `record-v2` versus OTel `LogRecord`, definitions, values, severity, OTLP import, query projection, legacy rows, metric data points
- [`query-language.md`](query-language.md) — Input selection, time bounds, filter grammar and semantics, `--file`/`--map`, sources, result document, coverage and exit codes, `agg`, `metrics`, `tail`

### Operations

- [`runbook.md`](runbook.md) — Inspecting and maintaining streams, retention changes, disk full, owner busy, damaged segments, v1 cutover, metric intervals, ingest, non-zero exits
- [`install.md`](install.md) — Installing and upgrading the CLI and SDK packages
- [`releasing.md`](releasing.md) — Release process and artifact verification
- [`cloudflare-guide.md`](cloudflare-guide.md) — Low-cost edge pattern with Workers and D1

### Design records

Design documents explain why Clio works the way it does. Where they differ
from the documents above, the product contract and reference documents
describe the shipped 0.2.0 behaviour.

- [`design/v2-overview.md`](design/v2-overview.md) — Principle, goals, and phases of v2
- [`design/v2-storage.md`](design/v2-storage.md) — Plain-file storage modelled on journald and VictoriaMetrics, single owner, ingest pipe, v1 compatibility
- [`design/v2-data-model.md`](design/v2-data-model.md) — OTel-native records, values, definitions, idempotent metrics, traces, event projection, v1 mapping
- [`design/v2-query.md`](design/v2-query.md) — Filters, performance, aggregation, outcomes, OTLP logs ingest, benchmark gates
- [`design/v2-release.md`](design/v2-release.md) — Packages, SDK surface, repository standard, website, release pipeline

### Package READMEs, SDK, and skill

- [`../python/README.md`](../python/README.md) — Python `clio-sdk` package
- [`../packaging/npm/clio/README.md`](../packaging/npm/clio/README.md) — npm `@dravengarden/clio` CLI launcher
- [`../packaging/pypi/clio-logs/README.md`](../packaging/pypi/clio-logs/README.md) — PyPI `clio-logs` wheels
- [`../packaging/cargo/clio-cli.md`](../packaging/cargo/clio-cli.md), [`clio-core.md`](../packaging/cargo/clio-core.md), [`clio-fs.md`](../packaging/cargo/clio-fs.md), [`clio-otlp.md`](../packaging/cargo/clio-otlp.md), [`clio-sources.md`](../packaging/cargo/clio-sources.md), [`clio-transport.md`](../packaging/cargo/clio-transport.md) — crates.io READMEs
- [`../skills/clio/SKILL.md`](../skills/clio/SKILL.md) — Agent skill for querying, aggregating, and reading metrics with the `clio` CLI
- [`../skills/clio/references/output.md`](../skills/clio/references/output.md) — JSON output shapes for the skill
