---
description: Historical context for the 0.2 contract and a guide to current collector guarantees.
---

# Product contract

The single normative summary for Vela 0.2 is historical. The
[Living Specs](../specs/README.md) define current behavior and
[OpenAPI](../spec/openapi.yaml) defines the HTTP contract.

## Collection and durability

Applications use official OpenTelemetry SDKs. Their queueing, blocking
and loss policies depend on the exporter. `vela serve` accepts bounded
OTLP/HTTP logs, metrics and traces on loopback by default. Unix sockets
and explicitly authorized external binds are deployment options.
[Linux journal acquisition](runbook.md#journal-acquisition-on-linux)
runs separately. Explicit `vela ingest` can import logs offline.

One owner holds each stream's lock. Local log acknowledgment follows
append. Check partial success for rejected siblings. A crash or power
loss can lose acknowledged bytes in the unsynced active tail. Group
sync runs even while idle and at rotation. Pull waits for the Unix
socket receipt and a matching stream and writer epoch in
`storage.synced_through` covering its generation and end byte.
A restart before checkpoint publication can duplicate records.
Retention can expire durable data.

## Diagnostics

Readers take no writer lock and work while the collector is down.
Read `coverage`, `reasons`, `truncated` and `sources_tried` together.

| Coverage | Meaning | Exit |
| --- | --- | --- |
| complete | No known gap in the scanned evidence | 0 |
| unverified | A source such as live journald cannot prove completeness | 3 |
| partial | An input gap, damaged evidence or interrupted scan affects the answer | 3 |
| unavailable | No source answered | 1 |

Usage errors exit 2. A result limit can truncate the newest matching
suffix without changing coverage. Omitted input, including an unresolved
journal interval or groups omitted at the aggregation cap, affects
coverage. Fan-out can return duplicates. Legacy 0.1 directories remain
read-only.

## Metrics and delivery

Recomputing an emitted log-derived interval replaces the interval for its
emitter and can retain older points marked stale when input is incomplete.
Ingested OTLP deltas are additive. Replaying an accepted delta can double
count it.

Local evidence can contain unredacted data. Private defaults are 0700
directories and 0600 files. Optional reader access grants access to that
evidence. Restrict ingress separately. Remote sinks default to disabled,
use isolated bounded queues and can retry within policy or drop work.
Signed webhook payloads are sanitized and capped at 4 KiB. Remote delivery
provides no local durability proof or exactly-once guarantee.
