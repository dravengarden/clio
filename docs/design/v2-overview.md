# Clio v2 design overview

Status: **Draft** (simplified). Implemented in 0.2.0 except where docs/ROADMAP.md lists items as planned or deferred.

## Principle

Clio stores diagnostic logs. **Losing a few records in a rare failure is
acceptable; slowing the application, or adding complexity to prevent rare
losses, is not.** Mechanisms exist only for common situations: process
crashes, disk full, concurrent readers, restarts, ordinary configuration
mistakes. Earlier drafts that tried to make every rare failure lossless
(exactly-once delivery, manifests, repair, signed release chains) are in Git
history and were deliberately abandoned.

## Documents

| Document | Scope |
|---|---|
| [`v2-storage.md`](v2-storage.md) | Plain files modelled on journald and VictoriaMetrics: append-only active NDJSON, immutable zstd segments with indexes, single writer, ingest pipe, v1 compatibility |
| [`v2-data-model.md`](v2-data-model.md) | OTel-native records, values, definitions, idempotent metrics, span summaries, event projection, v1 mapping |
| [`v2-query.md`](v2-query.md) | Filters, performance, aggregation, outcomes, OTLP logs ingest, benchmark gates |
| [`v2-release.md`](v2-release.md) | SDK packages, repository standard, website, release pipeline (heimdall scheme) |

## Goals of v2.0

1. **OTel-native data model** for logs, Clio-computed metrics, and span
   summaries.
2. **No application impact:** logging never blocks or does I/O on the
   caller's thread; no `fsync` per commit.
3. **Clio remains the local engine:** fast query, complex filtering,
   aggregation into metrics, rotation, compression, retention.
4. **Simple, explicit guarantees** (storage §0): crash consistency, one copy
   of every record, idempotent metrics.
5. **One writer per stream;** only the Rust engine writes stores, other
   languages go through `clio ingest`.
6. **Top-level project standard** and public SDK releases for crates.io, npm,
   PyPI, and Go.

## Not in v2.0

Multiple writers per stream; OTLP metric import; full span storage and
sampling; OTLP export and a receiver daemon; at-least-once ingest; automatic
repair; migration of v1 stores (they are read-only until they expire).

## Phases

1. Storage and its crash tests; the v1 `meta.file` fix.
2. Data model, query, OTLP logs ingest, metrics, benchmarks.
3. SDKs, ingest clients, packaging, CI.
4. Repository standard, website, first public release 0.2.0.
