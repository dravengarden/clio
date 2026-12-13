---
type: architecture
status: accepted
description: Clio collector, local stores, and independent diagnostics.
---

# System architecture

Clio v0.3.0 is a single Rust binary with two roles: a local OTLP/HTTP
collector and an offline diagnostic CLI. It is not the former library-only
logging system. The canonical HTTP contract is [OpenAPI](../../spec/openapi.yaml).

### req-6jx4ha: Native telemetry boundary

Applications use OpenTelemetry SDKs to export logs, metrics and traces over
OTLP/HTTP to `clio serve`. No Clio-specific client SDK or child-process
logging wrapper is needed. The collector decodes and routes signals into
local storage; it exposes health and statistics independently of query
execution.

- Verified-by: `test:rust/crates/clio-server/src/server.rs::otlp_http_ingests_protobuf_json_gzip_and_metrics_are_readable_offline`

### req-r3m8vk: Local storage ownership

The server's stream manager controls per-service stores under the log and
trace roots and separate metric interval storage. `clio-fs` owns segmented
file I/O, rotation, compression, retention and read-side scans. A stream has
one writer at a time; explicit maintenance or ingestion must acquire
ownership too. Readers do not acquire the writer lock.

- Verified-by: `test:rust/crates/clio-fs/src/tests.rs::second_owner_is_refused_and_maintain_reports_busy`
- Verified-by: `test:rust/crates/clio-fs/src/tests.rs::records_are_readable_before_and_after_compression_exactly_once`

### req-4z8q2n: Independent diagnostics

`clio-cli` reads local stores directly for query, trace, aggregation, metrics,
tail and statistics. Local diagnostic availability must not depend on a
running collector or remote sink. Multi-source queries can also use
independent backends via `clio-sources`; coverage and source attempts
distinguish evidence from missing or unverifiable input.

- Verified-by: `test:rust/crates/clio-server/src/server.rs::otlp_http_ingests_protobuf_json_gzip_and_metrics_are_readable_offline`
- Verified-by: `test:rust/crates/clio-sources/src/lib.rs::fallback_chain_recovers_when_primary_source_is_unavailable`

### req-h7c5r2: Isolation and cost boundaries

Local storage is the primary ingestion destination. Remote sinks are
disabled unless configured and use isolated bounded queues; remote network
or command execution must not block local writes or HTTP ingress. Local
admission and retention protect bounded resources; remote delivery is not a
condition of local acceptance.

### req-c7m2p4: Domain-neutral compute boundary and crate separation

Clio owns generic telemetry computation primitives only and must not introduce
product-specific rule types or business KPIs into its public schema. Execution
lives in `clio-compute` (pure deterministic kernel depending primarily on
`clio-core` with virtual-clock testability) and expression compilation lives in
`clio-cel` (bounded frontend lowering to `clio-compute`), keeping parsing
dependencies isolated from runtime execution and preserving lock-free offline
diagnostics and isolated collector queues.

- Verified-by: `manual:Phase 1 architecture gate — verify crate dependency graph and public JSON Schema contain zero domain-specific rule types`

## Crate boundaries

- `clio-core`: typed records, projection, filters, coverage and shared models.
- `clio-compute`: deterministic bounded compute kernel, projections, reductions,
  windows, bounded track automata, performance ceilings, and episode machine.
- `clio-cel`: bounded standard CEL (`cel-v1`) parser, type checker, and lowering
  frontend targeting `clio-compute`.
- `clio-otlp`: OTLP JSON and Protobuf codecs independent of HTTP serving.
- `clio-fs`: single-owner storage and lock-free readers.
- `clio-server`: configuration, HTTP handling, service routing, budgets and
  remote sink dispatch.
- `clio-sources`: read-only source adapters and source chains.
- `clio-cli`: command entry points and diagnostic output/exit status.

See [storage](../domains/storage.md), [OTLP](../domains/otlp.md),
[query](../domains/query.md), [compute](../domains/compute.md),
[records](../domains/records.md) and [native integration ADR](../decisions/adr-0002-otlp-native-integration.md).
