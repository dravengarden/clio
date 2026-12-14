---
type: adr
status: draft
description: Isolate journal and scrape permissions from the storage owner.
---

# ADR 0005 — Pull acquisition and privilege separation

## Status

Draft — Phase 1 proposes journal acquisition only.

## Context

A [query source](../domains/sources.md) answers a diagnostic request.
Continuous acquisition also needs source privileges, pacing and restart
state. Giving the collector those privileges combines access to the host
journal, retained evidence and outbound secrets in one process.

## Decision

Ship one binary. Run opt-in `clio pull` as a separate service unit with
its own UID, narrow source permissions, private checkpoint directory and
access to a restricted Unix socket. Deny storage writes and access to
webhook or sink credentials. Send standard [OTLP/HTTP](../domains/otlp.md)
to `clio serve`, which retains admission control and sole stream ownership.

Prioritize two adapters (P0):

- `journald` uses bounded `journalctl` invocations to preserve static musl
  builds without mandatory `libsystemd`. Route one stream with an indexed
  unit field. Durably checkpoint cursor and `boot_id` together for a
  contiguous group only after the collector confirms sync.
- `prometheus` bounds HTTP time, response bytes and series for `/metrics`
  text and OpenMetrics. Group classic `_bucket{le}` samples by family and
  remaining labels, validate cumulative counts against `+Inf` and `_count`,
  then difference adjacent counts into native explicit histogram buckets.
  Preserve cumulative temporality and reject inconsistent families.

## Consequences

A crash between sync and checkpoint can replay logs. Scraping needs
[cumulative sample support](adr-0006-raw-timeseries-sample-store.md)
before rollout. Limit pull `command` to transporting OpenMetrics on
stdout. Defer `file_tail` and arbitrary HTTP probes. Existing read-only
command and journal sources keep their independent contracts.
