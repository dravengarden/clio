---
type: living
status: current
description: Define private process health counters, latency histograms and bounded snapshots.
---

# Process health and self-observability

Use `--meta-report` for a short command. The summary goes to stderr. For
periodic snapshots, pass `--meta-state-dir` to serve or ship run with a private
state root outside the collector and spool. Pull uses `--meta` and its own
configured state root. Each role locks a separate directory, budgets both the
published and temporary snapshot, and samples every 30 seconds.

### req-a1m001: Privilege-separated, zero-dependency `clio-meta` self-observability plane

Provide a dedicated zero-extra-dependency workspace crate `clio-meta`
(`rust/crates/clio-meta`) for bounded Clio self-observability covering five
golden KPI groups (ingest/drop, query/latency, spool/relay, storage/retention,
and health/budget) without coupling to business telemetry pipelines:
- `clio-meta` must not depend on `clio-fs`, `clio-server`, or `clio-spool`,
  and must never write into business telemetry `data_dir`, `spool_dir`, or
  OTLP ingest queues.
- Define strictly bounded, constant-memory typed atomic counters, fixed-bucket
  histograms (<= 512 series / <= 32 histograms / <= 256 KiB per-process
  resident state), closed-enum typed meta events containing an explicit
  `Unknown(u32)` variant for forward compatibility and zero free-form user
  strings, and a pluggable `MetaSink` trait.
- Enforce strict privilege separation (`req-p1a5c7`, `req-p2a001`): each
  long-running binary (`clio serve`, `clio pull`, `clio ship`) writes optional
  meta snapshots/rings exclusively to its own configured private state
  directory with a hard directory-wide byte cap (default opt-in / bounded);
  `clio pull` never touches collector state or any shared meta directory.
- Short-lived CLI commands (`clio query`, `clio exec`, `clio mcp`, `clio trace`,
  `clio status`) perform zero meta disk I/O by default, optionally emit a
  bounded summary via `--meta-report`, and print a concise single-line stderr
  meta summary on non-zero exits when enabled or when errors occur without
  polluting stdout JSON contracts.
- Cloudflare edge (`edge/cloudflare`) emits zero extra D1, R2, or Durable
  Object operations for self-observability.

- Verified-by: `manual:Automated bounded clio-meta registry, closed-enum Unknown(code), directory-cap, privilege-separated serve/pull/ship state, and zero-I/O CLI tests to be anchored in clio-meta and clio-cli during implementation.`
- Verified-by: `check:release-tooling-check`
