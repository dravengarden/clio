# Clio — agent guide

Clio is a public, product-neutral, multi-language observability core and
high-performance segmented log CLI (Rust, TypeScript, Go).

## Invariants

- **Public and product-neutral.** Never hardcode private infrastructure names,
  internal hostnames, private domains, or credentials anywhere in this repository.
- **Frozen minimal core, open extension surfaces.** Keep `contracts/` schemas
  and core interfaces (`LocalSink`, `LogSource`, `MetricSource`, `EventTransport`,
  `BudgetGuard`) minimal, explicit, and backwards-compatible. Business-specific
  fields belong in `attrs` and `hints`.
- **Zero single point of failure.** Query adapters must support multi-source
  fallback (`log_fs`, `victoria_logs`, `journald`, custom CLI/SSH) and always
  report explicit `sources_tried` and `coverage`.
- **Low machine & cloud cost.** Local logs use append-only hot NDJSON + zstd
  cold segments with sidecar metadata for zero-decompression time/service pruning.
  Edge/cloud helpers enforce bounded payloads, episode deduplication, and chunked
  rotation deletes.
- **Cross-language parity.** Rust (`rust/`), TypeScript (`ts/`), and Go (`go/`)
  must all validate and pass against the shared fixtures in `contracts/fixtures/`.

## Quality gate

Run `nix develop -c just check` (or `just check` in a shell with Rust 1.97+,
Node 22+, and Go 1.24+) before committing.
