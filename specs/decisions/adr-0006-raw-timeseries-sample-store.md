---
type: adr
status: draft
description: Preserve raw metric samples across block publication and offline reads.
---

# ADR 0006 — Raw time-series sample store

## Status

Draft — future metrics work outside Phase 1.

## Context

The collector merges points into 60-second JSON [intervals](../domains/metrics.md).
Recomputable log emitters benefit from interval replacement. Counter resets,
scrape timing and staleness require the original sample sequence.

## Decision

Keep the interval store and emitter widths. Add a separate single-owner
raw sample domain. Append checksummed WAL records with monotonic write
sequences. Publish a committed WAL prefix only after sync. Build immutable
time-partitioned blocks, sync blocks and manifest, atomically replace
`CURRENT` and sync its parent before reclaiming previous files.

Lock-free readers pin one manifest and open its blocks and bounded WAL
prefixes, retrying discovery if reclamation races open. Cover every retained
committed sequence at that snapshot once, deduplicating block/WAL overlap
by write sequence even for late samples. Recovery ignores uncommitted
tails. Report missing or corrupt committed ranges as gaps. Use bounded
`pread` or buffered reads to handle short reads without depending on
`mmap` or risking truncation-induced `SIGBUS`.

Keep cumulative and delta series distinct, preserve exact `i64` values
and record staleness explicitly. Reject excess raw series with durable
loss accounting. Folding identities into `__overflow__` invents counters.

## Consequences

Adaptive chunk encoding and sorted varint postings trade decode work for
a smaller working set. Validate the provisional 20–40 MiB steady-state
memory target on real 10K-series hosts including churn and compaction
before fixing a budget. Size one million series as a separate capacity
class. Storage deduplication cannot identify retried producer requests.
