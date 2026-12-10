---
type: adr
status: accepted
description: Choose file-granularity consistency and independent reads over transactional storage.
---

# ADR 0001: Plain-file storage

## Context

The local blackbox must remain useful after the collector stops. A single
owner writes each stream and readers scan files without depending on a
database service. Diagnostic evidence is bounded by age and size rather
than retained indefinitely.

## Decision

Use numbered append-only raw JSONL generations, compressed immutable
segments and separate index metadata. Keep a committed-length prefix for
active readers; sync data and length at rotation, publish compressed data
and index before retiring raw input, and persist retention watermarks
before deletion. Recover interrupted publication at generation
granularity instead of providing a multi-file transaction.

## Consequences

Readers can inspect files directly while the writer is absent or active.
A live batch acknowledgment is not a per-batch fsync: unexpected power
loss may discard the unsynced active tail (F27). Multi-file or multi-signal
ingest is not atomic, and concurrent readers do not obtain a transactional
snapshot. This is a deliberate cost and independence trade-off against
transactional database storage, not a promise of crash-proof durability.

The detailed contract and recovery test anchors live in
[storage](../domains/storage.md).
