---
type: adr
status: draft
description: Separate local retention, selective notification and full export guarantees.
---

# ADR 0008 — Export delivery tiers

## Status

Draft — preserve existing defaults and reserve full export for future work.

## Context

A bounded alert queue can drop work under pressure. An archive consumer
needs to know which generations were delivered and which are missing.
Neither consumer should control local acceptance.

## Decision

- **Tier 0 — local only.** Default to zero background pull or export
  overhead. Start no acquisition process, queues or export workers.
- **Tier 1 — selective notification.** Preserve the opt-in `RemoteSink`
  [contract](../domains/remote-sinks.md) (req-b20015 through req-b20020).
  Require metric allowlists or error/fatal floors, sanitize attributes,
  cap signed webhooks at 4 KiB and isolate bounded queues and retries.
- **Tier 2 — full streaming export or durable archive.** Require separate
  explicit opt-in, destination and data selection. A nonblocking seal
  hook signals a worker that reconciles published generations against a
  durable acknowledgment cursor. Order by generation within each stream,
  with no cross-stream ordering guarantee. Bound backlog by bytes and age.
  On exhaustion or retention overrun, record the missing range and alert.
  Require explicit reconciliation before advancing across an archive gap.

## Consequences

Local ingestion and retention continue even when a destination stalls.
Charge export I/O and spool space to separate caps and suspend export
first. Expose lag, retries and loss independently of local acknowledgments.
Receivers can see duplicates after restart. Full export needs a separate
privacy and recovery contract before implementation.
