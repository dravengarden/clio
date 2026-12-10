---
type: adr
status: accepted
description: Record synchronous stream append and delta-metric retry decisions.
---

# ADR 0003 — Truthful ingest acknowledgments

## Status

Accepted — reflects the current collector implementation.

## Context

Queue admission alone does not establish that a log or span is available to an offline
reader. Metric deltas are additive: replaying a request after any delta has become
visible risks counting it twice. A failure after atomic replacement can be visible
without confirmed durability.

## Decision

For logs and traces, use synchronous batch append and count per-item accepted, permanent
rejection and storage failure outcomes. Report HTTP 200 for success, HTTP 200 with OTLP
partialSuccess for rejected items when not a total storage failure, and HTTP 503 for
total storage failure. Policy-discarded spans are tracked separately and are not
rejected counts. Do not acknowledge mere enqueue as an append.

For metrics, classify storage failures across the entire request. Pre-visible failure
can return retryable 503; after a replay-sensitive delta becomes visible, an uncertain
storage/sync/loss-ledger failure is non-retryable HTTP 500 rather than 503. A gauge-only
visible update does not by itself prohibit retry because latest-value merge is
replay-safe. The outbound OTLP client treats 500 as permanent. See
[metrics](../domains/metrics.md) and [remote delivery](../domains/remote-sinks.md).

The HTTP response mapping is implemented in
[server.rs](../../rust/crates/clio-server/src/server.rs); the stream writer in
[writer.rs](../../rust/crates/clio-fs/src/writer.rs) returns synchronous batch
outcomes. The regression test
`round15_histogram_ingest_crash_debris_and_gauge_replay_safety` in
[store_manager.rs](../../rust/crates/clio-server/src/store_manager.rs) checks
the gauge-only retry case.

- Verified-by: `test:rust/crates/clio-server/src/store_manager.rs::round15_histogram_ingest_crash_debris_and_gauge_replay_safety`
- Verified-by: `test:rust/crates/clio-server/src/server.rs::otlp_http_ingests_protobuf_json_gzip_and_metrics_are_readable_offline`

## Consequences

The request is not an atomic transaction over all streams or buckets. A non-retryable
failure does not assert that nothing was written, nor does synchronous append promise
power-loss durability for every log line. Local acceptance is independent of
asynchronous remote delivery. Loss metadata and counters preserve evidence of incomplete
results; this policy avoids one class of delta duplication without promising
exactly-once delivery.
