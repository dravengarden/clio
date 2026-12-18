# Vela roadmap

This is the public planning surface for Vela. It describes capability
boundaries, not delivery dates. A feature moves to **Available** only when its
contract, failure behaviour, and tests are documented. Every item is judged
against the design principle: very-high-probability reliability, minimal
application impact, and no complexity for rare losses.

## Status definitions

| Status | Meaning |
| --- | --- |
| Available | Shipped with a documented contract and tests |
| Planned | Direction accepted; not yet implemented |
| Deferred | Intentionally outside the current product boundary |
| Non-goal | Will not be built; contradicts the design principle |

## Available

- Single-owner plain-file store with crash consistency at file granularity,
  background compression, and retention by age and bytes.
- `record` (OTel `LogRecord`) with per-file resource/scope definitions;
  read-only compatibility with legacy (0.1) directories.
- `vela query` over stores, NDJSON/OTLP files, journald, VictoriaLogs, and
  commands with fallback and fan-out, `--filter` expressions, explicit
  coverage, and exit codes `0`/`3`/`1`.
- `vela agg` grouping with p50/p95/p99, and idempotent metric intervals via
  `--emit-metrics` read back by `vela metrics`.
- OTLP/HTTP collector for logs, metrics and traces including opt-in full
  traces. Use official OpenTelemetry SDKs. Offline `vela ingest` imports logs.
- Selective opt-in remote sinks, signed webhooks and delivery budgets.
- [Standalone Linux journal acquisition](docs/runbook.md#journal-acquisition-on-linux)
  with grouped sync proof, explicit gap recovery and optional reader access.
- v5 event indexes and v6 substring and unit pruning. Bounded aggregation
  omits excess groups and reports partial coverage.
- CLI packages for Linux x86_64/aarch64 and macOS Apple silicon.

## Planned

### Query performance

- Extend bounded parallel compute scans to additional query paths.
- **Newest-first early exit refinements** for `--limit N`, extending today's
  index-based segment skipping so scans stop as soon as no unscanned file can
  hold a newer match.
- Received-time range indexes for pruning.
- Dedicated filter flags (`--event`, `--trace-id`, `--attr`, `--resource`) as
  shorthands for `--filter` expressions.

### Aggregation and metrics

- Configurable lateness and interval-file retention for `--emit-metrics`.
- **Declarative materialized views.** Generalize the built-in span RED
  metrics into operator-declared views that store mergeable aggregate states
  (counts, sums, histograms) per interval, recompute late data, roll up
  1m to 1h, and are selected automatically by queries they cover.

### Sources

- A `composite` source kind (a fan-out group that behaves as one source) and
  optional `--dedupe`, including journald entry merging across sources.

### Fleet Hub

- **Cloudflare-native event Hub.** One outbound connection per host carries
  alert transitions and liveness to a Worker with one Durable Object per host.
  The Hub notifies, detects silent hosts and offers an authenticated query
  gateway that reads through each host. Raw data stays on the hosts.

### Store maintenance

- `vela maintain --verify`, renaming damaged segments with a `~` suffix
  (journald style) so they are skipped without rescanning.
- Lower OS CPU and I/O priority for background compression.

## Deferred

- Archive backfill, full export, gRPC reception and additional acquisition
  adapters. Read-only sources remain independent of acquisition.
- **Multiple writers per stream.**
- **Migration of legacy stores.** Legacy (0.1) directories remain read-only
  until their data expires.
- **Windows** builds, and Intel macOS CLI builds.

## Non-goals

- Exactly-once delivery, a log storage write-ahead log, or `fsync` per record.
- Automatic repair of damaged files.
- Shipping raw logs, traces or metrics off the host.
