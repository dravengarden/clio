---
type: adr
status: accepted
description: Keep raw telemetry on hosts and replace all off-host export with a Cloudflare-native event Hub.
---

# ADR 0010 — Cloudflare-native Hub, no raw off-host export

## Status

Accepted. Supersedes [ADR 0009](adr-0009-opt-in-l0-off-host-relay.md).
Architecture: change `chg-n0s034` (Cloudflare-native event Hub).

## Context

Vela had several overlapping ways to move data off a host: a self-hosted
`[hub]`, `[relay]` and `vela ship`, an R2 Forward Relay, a D1 summary Hub
and opt-in raw L0 export. They duplicated Hub logic in Rust and TypeScript,
needed inbound reachability to leaves, and still could not provide
reliable cross-host alerting or dead-man detection.

## Decision

- Raw logs, traces, metrics and artifacts never leave the host.
- The only off-host component is one Hub built on Cloudflare Workers and
  Durable Objects. It receives alert transitions and liveness, decides and
  delivers notifications, and proxies bounded, redacted drill-down queries
  to hosts through a connection the host opens.
- `vela serve` opens no non-loopback listener and holds no Hub credential;
  a separate `vela uplink` process owns the Hub connection.
- The self-hosted Hub, the Relay, `vela ship`, `vela-spool`, batch
  envelopes, raw L0 import and the legacy edge Worker are removed in 0.4.

## Consequences

- Fleet views of metrics are live drill-downs; a host that is down shows
  only its alert samples and its liveness state until it returns.
- The edge directory keeps only the `vela-wasm` bridge until the new Hub
  Worker lands.
- Configurations containing `[hub]`, `[relay]` or removed fields fail
  `vela config check` with a migration message.
