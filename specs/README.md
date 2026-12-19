# Living specifications

This map is the entry point for durable architecture, domain contracts, and
architecture decision records (ADRs). Production areas enforce `requireSpec: true`
via [specs/vasco-spec.ts](vasco-spec.ts). Existing HTTP
contracts and deterministic vectors remain in [spec/](../spec/openapi.yaml);
operational guidance and historical design records remain in
[docs/INDEX.md](../docs/INDEX.md).

<!-- vasco:auto-index:start -->

## specs/architecture

- [System architecture](architecture/system.md) — Vela collector, local stores, and independent diagnostics.

## specs/decisions

- [ADR 0001: Plain-file storage](decisions/adr-0001-plain-file-storage.md) — Choose file-granularity consistency and independent reads over transactional storage.
- [ADR 0002: Native OTLP integration](decisions/adr-0002-otlp-native-integration.md) — Replace proprietary client SDKs with official OpenTelemetry integrations.
- [ADR 0003 — Truthful ingest acknowledgments](decisions/adr-0003-ingest-acknowledgments.md) — Record synchronous stream append and delta-metric retry decisions.
- [ADR 0004 — Conservative offline coverage](decisions/adr-0004-offline-coverage.md) — Record retained-suffix consistency and trace coverage semantics.
- [ADR 0005 — Pull acquisition and privilege separation](decisions/adr-0005-pull-acquisition-and-privilege-separation.md) — Isolate journal and scrape permissions from the storage owner.
- [ADR 0006 — Raw time-series sample store](decisions/adr-0006-raw-timeseries-sample-store.md) — Preserve raw metric samples across block publication and offline reads.
- [ADR 0007 — Metric compute IR and semantics](decisions/adr-0007-metric-compute-ir-and-semantics.md) — Define typed metric plans and lookbehind counter semantics for replay.
- [ADR 0008 — Export delivery tiers](decisions/adr-0008-export-delivery-tiers.md) — Separate local retention, selective notification and full export guarantees.
- [ADR 0009 — Opt-in L0 off-host relay](decisions/adr-0009-opt-in-l0-off-host-relay.md) — Permit raw L0 export only under explicit privacy, quota and recovery controls.
- [ADR 0010 — Cloudflare-native Hub, no raw off-host export](decisions/adr-0010-cloudflare-native-hub.md) — Keep raw telemetry on hosts and replace all off-host export with a Cloudflare-native event Hub.

## specs/domains

- [Artifact storage and inspection](domains/artifacts.md) — Specify isolated opaque payloads, tree manifests, retention and bounded inspection.
- [Assertions and bounded analysis](domains/assertions.md) — Specify late assertions, chain retention, bounded joins and cohort comparisons.
- [Multi-window burn rates](domains/burn-rates.md) — Define multi-window burn-rate alerting over verified populations.
- [Bounded compute engine](domains/compute.md) — Define domain-neutral compute plans, bounded CEL profile, tiered execution, coverage algebra, resource ceilings, and replay parity.
- [Configuration and integration](domains/configuration.md) — Describe strict TOML defaults, preflight and standard OpenTelemetry integration.
- [Distribution and release contracts](domains/distribution.md) — Specify release artifact inventory, native executable hygiene and publishing gates.
- [Read-only Vela MCP](domains/mcp.md) — Specify five read-only tools, progressive discovery and bounded evidence.
- [Process health and self-observability](domains/meta-observability.md) — Define private process health counters, latency histograms and bounded snapshots.
- [Metric samples, intervals and aggregation](domains/metrics.md) — Define raw sample publication, lock-free diagnostics and recomputable metric intervals.
- [OTLP ingress](domains/otlp.md) — OTLP HTTP signal ingestion, budgets, and acknowledgment semantics.
- [Query protocol and remote execution](domains/query-protocol.md) — Define bounded queries, federation, service health and release comparisons.
- [Query and ordinary aggregation](domains/query.md) — Diagnostic selection, retained ordering, coverage and ordinary aggregation.
- [Records and values](domains/records.md) — OpenTelemetry record representation and legacy query projection.
- [Remote sink delivery](domains/remote-sinks.md) — Define bounded asynchronous delivery, filtering, accounting and retry behavior.
- [Serverless edge](domains/serverless-edge.md) — Define the vela-wasm bridge shared with serverless runtimes.
- [Snapshots, stream pins and assertion joins](domains/snapshots.md) — Specify reproducible read frontiers, bounded stream pins and conflict-honest assertion joins.
- [Query sources](domains/sources.md) — Read-only source configuration, fallback and fan-out evidence semantics.
- [Service contracts](domains/spool-and-service.md) — Define the separated read-only query and MCP service.
- [Log, span and raw metric storage](domains/storage.md) — Single-owner log, span and raw metric storage, recovery, indexing and retention.
- [Trace retention and correlation](domains/traces.md) — Define collector span selection and offline trace timeline coverage.
- [Signed webhooks and evidence references](domains/webhooks.md) — Specify live OpenAPI webhook envelopes, signing and offline evidence selectors.

<!-- vasco:auto-index:end -->
