---
description: Summarizes the historical 0.2 architecture and design goals.
---

# Clio design overview

Status: **Draft** (simplified). Implemented in 0.2.0 except where docs/ROADMAP.md lists items as planned or deferred.

## Principle

Clio stores diagnostic logs. **Losing a few records in a rare failure is
acceptable; slowing the application, or adding complexity to prevent rare
losses, is not.** Mechanisms exist only for common situations: process
crashes, disk full, concurrent readers, restarts, ordinary configuration
mistakes. Earlier drafts that tried to make every rare failure lossless
(exactly-once delivery, manifests, repair, signed release chains) are in Git
history and were deliberately abandoned.

## AI-first API

Code that uses Clio is meant to be written by AI, not by humans, so the API
optimizes for AI correctness and efficiency over human ergonomics. Each SDK
has one explicit, typed way to log: open a writer (Rust) or sink (Go, Node,
Python), get a `Logger` for a `Resource` (service, resource attributes,
optional scope), and log a message with typed attributes or a typed event
(`LogEvent` in Rust, Go, and Python; `defineEvent` in TypeScript). There is no
global logger, attribute values are a closed set of types, and mistakes are
rejected by the compiler or type checker where the language allows it. Names
carry no version suffixes; the 0.1 layout and rows are called legacy.

## Documents

| Document | Scope |
|---|---|
| [`storage.md`](storage.md) | Plain files modelled on journald and VictoriaMetrics: append-only active NDJSON, immutable zstd segments with indexes, single writer, ingest pipe, legacy (0.1) compatibility |
| [`data-model.md`](data-model.md) | OTel-native records, values, definitions, idempotent metrics, span summaries, event projection, legacy row mapping |
| [`query.md`](query.md) | Filters, performance, aggregation, outcomes, OTLP logs ingest, benchmark gates |
| [`release.md`](release.md) | SDK packages, repository standard, website, release pipeline (heimdall scheme) |

## Goals of 0.2.0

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
6. **One explicit, typed logging API** per language (see above).
7. **Top-level project standard** and public SDK releases for crates.io, npm,
   PyPI, and Go.

## Not in 0.2.0

Multiple writers per stream; OTLP metric import; full span storage and
sampling; OTLP export and a receiver daemon; at-least-once ingest; automatic
repair; migration of legacy stores (they are read-only until they expire).

## Phases

1. Storage and its crash tests; the legacy `meta.file` fix.
2. Data model, query, OTLP logs ingest, metrics, benchmarks.
3. SDKs (`Sink` and `Logger`), packaging, CI.
4. Repository standard, website, first public release 0.2.0.
