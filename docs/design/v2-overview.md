# Clio v2 design overview

Status: **Draft** (scope-reduced redesign). Nothing here is implemented yet.
Earlier monolithic drafts (revisions 1–3 of `v2-otel-native.md`, in Git
history) went through three design-review rounds; their findings showed that
multi-writer storage, OTLP metric import, receivers, and export could not be
made safe in one step. v2.0 therefore ships a smaller core with simple
invariants, and defers the rest.

## Documents

| Document | Scope | Review risk |
|---|---|---|
| [`v2-data-model.md`](v2-data-model.md) | OTel-native contracts: records, typed values, definitions, generated metrics, span summaries, event projection, v1 mapping | high (public contracts) |
| [`v2-storage.md`](v2-storage.md) | Single-owner stream store: SQLite (WAL) holds all metadata and hot frames, zstd files hold cold segments; ingest pipe; legacy read-only access | high (data loss, concurrency) |
| [`v2-query.md`](v2-query.md) | Filters, `--filter` language, aggregation, coverage, OTLP logs ingest | high (correctness of results) |
| [`v2-release.md`](v2-release.md) | SDK packages, CLI distribution, repository standard, website, release pipeline (heimdall pattern) | routine |

## Goals of v2.0

1. **OTel-native data model** for logs, Clio-generated metrics, and span
   summaries, with Clio's own compact local storage (SQLite for metadata and
   hot data, NDJSON + zstd cold segments).
2. **Simple, explicit guarantees** (storage §0): crash consistency with one
   authoritative copy of every committed record, durable commits on request,
   idempotent metrics, path safety. Ingest is best effort and budgets are
   soft.
3. **Clio remains the local engine**: fast query, complex filtering,
   aggregation into metrics, rotation, compression, retention.
4. **One owner per stream.** Exactly one process writes a stream directory.
   That single invariant replaces the cross-process protocols of the earlier
   drafts and fixes the existing v1 rename-while-writing data-loss race.
5. **Only the Rust engine writes stores.** Rust programs embed the writer;
   Go, Python, and Node.js programs write through `clio ingest` (a child
   process that owns the stream). SDKs in those languages provide contracts,
   events, transports, and the ingest client — not a storage implementation.
6. **Traces: `off` (default) and `summary`.** Trace context on logs is always
   kept.
7. **Top-level project standard** and public release of SDKs for crates.io,
   npm, PyPI, and Go, using the heimdall release pipeline.

## Responsibility boundary

| Capability | Owner |
|---|---|
| Writing, sealing, compressing, retaining, recovering a stream | the stream's owner process (Rust engine) |
| Query, filtering, tail, aggregation, logs → metrics | Rust engine (`clio` CLI, crates) |
| Multi-source fallback / fan-out | `clio-sources` |
| OTLP logs ingest (file/stdin) | `clio ingest` |
| Bounded events, redaction, storm budget, transports | `clio-core` and every SDK |

Out of scope: alert routing, dashboards, central storage, host log
collection.

## Deferred (not in v2.0)

Each item needs its own design and review before it is built:

- Multiple concurrent writers per stream directory.
- OTLP metric import (cumulative sums, explicit histograms, Summary) and
  cumulative-to-delta conversion.
- Full span storage (`sampled`/`full`), probability sampling, span import.
- OTLP export of local data and the `clio-receiver` daemon.
- Exactly-once or at-least-once delivery from producers (ingest is best
  effort), exactly-once metric emission (v2.0 metrics are idempotent:
  recomputation replaces an interval), exact disk budgets (soft in v2.0), and
  automatic repair or salvage of a corrupted database (storage §0, §9).
- Signed release manifests beyond the tag-bound release record.
- Migration of v1 stores: v1 directories are read-only sources until their
  data expires (storage §11).

## Phases

1. Storage (`v2-storage.md`) with crash- and fault-injection tests and the
   v1 sidecar path fix.
2. Data model and query (`v2-data-model.md`, `v2-query.md`), OTLP logs ingest,
   coverage reporting, bounded aggregation, `--emit-metrics`, benchmark gate.
3. SDKs, ingest clients, packaging, CI (`v2-release.md`).
4. Repository standard, website, first public release 0.2.0.
