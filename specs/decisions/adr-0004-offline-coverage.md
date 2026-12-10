---
type: adr
status: accepted
description: Record retained-suffix consistency and trace coverage semantics.
---

# ADR 0004 — Conservative offline coverage

## Status

Accepted — reflects current offline source and trace correlation behavior.

## Context

Independent bounded sources can each discard older rows or hit byte limits. Simply
merging their survivors can retain an older row despite a newer matching row having been
discarded. External sources may succeed without proving completeness. A trace timeline
is particularly easy to mistake for a complete distributed execution.

## Decision

For source-chain fan-out, maintain a newest retained suffix across source discards that
expose a maximum discarded timestamp. Compare candidate rows against other sources’
discard boundaries using (timestamp, source order); retain a source’s own surviving
equal-time rows. Sort by timestamp, source index and row position, then apply the global
record and byte limits to the newest suffix. Propagate truncation independently from
coverage. Do not infer that bounded scans saw all matching rows.

For trace correlation, propagate configured-source unverified or partial coverage to
partial, even when local evidence exists. Mark all failed or absent sources unavailable;
report complete only when attempted sources succeed without an incomplete or truncated
scan. See [trace coverage](../domains/traces.md).

The source-chain regression test
`fallback_preserves_primary_scan_cap_even_when_fallback_hits_limit` in
[clio-sources](../../rust/crates/clio-sources/src/lib.rs) exercises the byte
cap and equal-time discard cases as well as fallback.

- Verified-by: `test:rust/crates/clio-sources/src/lib.rs::fallback_preserves_primary_scan_cap_even_when_fallback_hits_limit`

## Consequences

Limits can yield an empty result rather than an inconsistent older prefix. Equal
timestamps have deterministic source ordering. Query coverage and truncation are
distinct; a trace scan is stricter about truncation. Trace coverage is scoped to
available evidence, not a claim about instrumentation, sampling or remote machines.
Parent and peer hints guide further offline investigation.
