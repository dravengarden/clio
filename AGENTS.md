# AGENTS.md — Clio

Operating rules for coding agents and humans working in this repository.

## Project at a glance

- **What:** a low-cost, OpenTelemetry-native logs and metrics core: an
  embedded single-owner plain-file store, multi-source zero-SPOF queries,
  aggregation into idempotent metric intervals, OTLP logs ingest, and SDKs for
  Rust, Go, TypeScript, and Python.
- **Start reading:** [`README.md`](README.md), then
  [`docs/product-contract.md`](docs/product-contract.md) (what is guaranteed)
  and [`docs/architecture.md`](docs/architecture.md). The full document list
  is [`docs/INDEX.md`](docs/INDEX.md); design rationale is in
  [`docs/design/`](docs/design/v2-overview.md).
- **Start coding:**

  | Directory | Contents |
  | --- | --- |
  | `rust/crates/clio-core` | Contracts, `record-v2`, filter language, histograms, query result and coverage (WASM-compatible) |
  | `rust/crates/clio-fs` | Store: owner lock, writer, compression, retention, query/agg scans, metric intervals |
  | `rust/crates/clio-otlp` | OTLP/JSON logs decoder |
  | `rust/crates/clio-sources` | `log_fs`, `ndjson_file`, journald, VictoriaLogs, command sources; fallback and fan-out |
  | `rust/crates/clio-transport` | HTTP and Unix-socket `event-v1` transports |
  | `rust/crates/clio-cli` | The `clio` binary |
  | `go/clio` | Go SDK and ingest client |
  | `ts/src` | `@dravengarden/clio-core` (`index.ts`) and the Node ingest client (`node.ts`) |
  | `python/src/clio_sdk` | Python SDK and ingest client |
  | `contracts/` | JSON Schemas and fixtures shared by every SDK |

## Design principle

Logs need very-high-probability reliability, not absolute reliability.

- Never block or do I/O on the caller's thread; never add `fsync` per record.
- Mechanisms exist only for common situations: process crashes, full disks,
  concurrent readers, restarts, ordinary misconfiguration.
- Do not add machinery (write-ahead logs, exactly-once delivery, repair tools)
  to prevent rare losses. Report loss instead: counters, `coverage`, `reasons`.

## Invariants

- **One owner per stream.** Only the process holding `owner.lock` creates,
  renames, or deletes files in a stream; readers take no locks. Other
  languages write through `clio ingest`, never directly.
- **Crash consistency at file granularity.** A segment is complete only after
  its `.idx.json` rename; startup removes incomplete work and nothing else.
- **Honest results.** Every query result carries `coverage`, `reasons`, and
  `sources_tried`. Remote sources are `unverified`; known missing input is
  `partial`. Exit codes: `0` complete, `3` partial or unverified, `1` no
  source answered or an error, `2` usage.
- **Idempotent metrics.** Recomputing an interval replaces its file
  atomically; a weaker scan never overwrites a stronger one.
- **Cross-language parity.** Rust, Go, TypeScript, and Python validate the
  shared fixtures in `contracts/fixtures/`. A contract change updates every
  SDK, the docs, and `skills/clio/` together.
- **Small dependency surface.** SDKs use only their standard library;
  `clio-fs` adds only `zstd`.
- **v1 is read-only.** Never write to or maintain a v1 directory.

## No private information

This is a public repository. Never commit private hostnames, LAN addresses,
internal domains, personal paths, employer identifiers, or credentials — not
in code, comments, docs, fixtures, or commit messages. Use `example.com`,
`example.test`, `node-1`, and generic paths such as `/var/lib/myapp/logs`.

## Quality gate

```bash
nix develop -c just check
```

Run it before every commit. It covers Rust (fmt, clippy `-D warnings`, tests,
`wasm32` check of `clio-core`), TypeScript, Go (`-race`), and Python. Use the
CLI's `--help` as the source of truth for flags and keep
[`docs/query-language.md`](docs/query-language.md) in sync with it.

## Commits

Conventional Commits in English (`feat(fs): ...`, `fix(query): ...`,
`docs: ...`); see [`CONTRIBUTING.md`](CONTRIBUTING.md). Record user-visible
changes in [`CHANGELOG.md`](CHANGELOG.md) under `## [Unreleased]`.
