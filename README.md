# Clio

**Clio** is a minimal, ultra-stable, multi-language observability core (Rust, TypeScript, Go) and high-performance segmented log CLI designed for **low cloud cost**, **low machine overhead**, **extreme extensibility**, and **zero single point of failure**.

## Core Philosophy

1. **Keep raw logs local; send only signal to the cloud.**
   - `L0` raw process logs stay on the machine in append-only hot NDJSON + zstd-compressed cold segments (~1.0x write amplification, 8–15x compression, O(1) rotation/pruning).
   - `L1` pre-aggregated low-cardinality metrics are computed on the client/machine (or only cross-node aggregates at the edge).
   - `L2` quiet state transitions and `L3` critical alerts emit compact, redacted `event-v1` envelopes (`<= 4 KiB`) with storm protection (`EpisodeBudget`) and neutral `evidence_ref` pointers back to full machine logs.
2. **Zero single point of failure for agents & humans.**
   - Diagnostic queries never lock you to one backend. `clio query --sources sources.json` supports priority fallback and fan-out across `victoria_logs`, direct on-disk `log_fs` (zero running daemon!), `journald`, and arbitrary read-only CLI/SSH commands, always returning explicit `sources_tried` and `coverage`.
3. **Frozen minimal core, open extension surfaces.**
   - Versioned JSON contracts in [`contracts/`](contracts/) (`event-v1`, `evidence-ref-v1`, `verdict-v1`, `record-v1`, `sources-v1`) verified across Rust, TypeScript, and Go against shared fixtures.
   - Product-neutral outbound transports (`HTTP`, `Unix socket`, Cloudflare Worker `Service Binding`) and safe chunked `D1` rotation helpers.

## Repository Layout

```text
contracts/           Versioned JSON Schemas and cross-language test fixtures
rust/                Rust workspace:
  crates/clio-core       WASM-ready contracts, redaction, EpisodeBudget, D1Rotate, ports
  crates/clio-fs         High-speed segmented NDJSON + zstd store, sidecar pruning, streaming agg
  crates/clio-sources    Zero-SPOF multi-source fallback/fan-out query chain
  crates/clio-transport  HTTP webhook & Unix domain socket event-v1 transports
  crates/clio-cli        `clio` CLI: query, agg, stats, tail, maintain, emit, validate
ts/                  @dravengarden/clio-core (zero deps; Cloudflare Workers, Node 22+, Bun)
go/                  github.com/dravengarden/clio/go/clio (zero third-party deps; Go stdlib)
docs/                Architecture, segment format, Cloudflare cost guide, multi-source query spec
```

## Quick CLI Usage

```bash
# Instant metadata-only summary (zero cold-segment decompression)
clio stats --dir /var/lib/myapp/logs --json

# Single-pass constant-memory streaming aggregation with p50/p95/p99
clio agg --dir /var/lib/myapp/logs --group-by service,level --metric-field latency_ms --from 6h

# Zero-SPOF multi-source fallback query (e.g. VictoriaLogs -> on-disk LogFs -> journald)
clio query --sources /etc/myapp/log-sources.json --mode fallback --level error --from 30m --json

# Standalone rotation, zstd compression, and age/byte pruning (safe for systemd timers/cron)
clio maintain --dir /var/lib/myapp/logs --retain 72h --rotate 6h --max-bytes 536870912
```

## Development

```bash
nix develop -c just check
```
