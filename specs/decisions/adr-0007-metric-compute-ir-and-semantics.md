---
type: adr
status: draft
description: Define typed metric plans and lookbehind counter semantics for replay.
---

# ADR 0007 — Metric compute IR and semantics

## Status

Draft — future metrics work outside Phase 1.

## Context

A counter delta depends on sample order and the predecessor of the
window. Row reductions lose that context. Alerts still need the same
clocks, evidence and episode transitions as [log rules](../domains/compute.md).

## Decision

Compile a strict PromQL subset with a lightweight hand-written
`clio-promql` frontend (zero proc-macros). Reject unsupported syntax and
invalid type combinations before execution. Lower to a typed `MetricPlanV1`
DAG over `Scalar`, `InstantVector<T>`, `RangeVector<T>`, `Histogram`
and `LabelSet`. Bound nodes, series, samples and execution under
`[compute.limits]`. Share `EvalContext` clocks and the `Decide`/`RuleV1`
episode machine between live evaluation and offline `replay`.

For cumulative counters in `(start, end]`, include the latest sample at
or before start within bounded lookbehind. Sum observed increments,
counting the new value after a reset. Compute integer deltas exactly in
checked wide arithmetic before division. Divide by elapsed time between
first and last observed samples for `rate`. Never extrapolate `increase`
or `rate` to window edges or bridge staleness. Fewer than two usable
samples yield no estimate.

## Consequences

Use VictoriaMetrics-aligned lookbehind semantics and differential fixtures
for resets, irregular spacing and boundary ties. For samples 10 at second
9 and 16 at second 12 over (10, 15], increase is 6 and rate is 2/s.
Preserve `Coverage`, reasons and source attempts. A complete scrape can
establish absence. Missed scrapes, lost predecessors or budget gaps
degrade evidence and cannot resolve firing episodes.
