---
type: architecture
status: accepted
description: Vela collector, local stores, and independent diagnostics.
---

# System architecture

The optional [artifact store](../domains/artifacts.md) owns a separate lock, disk budget and listener. Applications send only opaque handles in telemetry.

The optional [assertion store](../domains/assertions.md) shares the canonical node identity with record reads. Its owner, byte budget and WAL are independent of telemetry retention.

[Snapshots and stream pins](../domains/snapshots.md) add no process, file or lock until used. Raw records leave the host only under [ADR 0009](../decisions/adr-0009-opt-in-l0-off-host-relay.md).

Vela ships one Rust binary for local OTLP/HTTP collection, optional
standalone journal and Prometheus acquisition and offline diagnostics.
The canonical HTTP contract is [OpenAPI](../../spec/openapi.yaml).

Record identity stays within local storage and authorized reads. The [process health registry](../domains/meta-observability.md) uses private per-role state outside business telemetry.

### req-6jx4ha: Native telemetry boundary

Applications use OpenTelemetry SDKs to export logs, metrics and traces over
OTLP/HTTP to `vela serve`. No Vela-specific client SDK or child-process
logging wrapper is needed. The collector decodes and routes signals into
local storage; it exposes health and statistics independently of query
execution.

- Verified-by: `test:rust/crates/vela-server/src/server.rs::otlp_http_ingests_protobuf_json_gzip_and_metrics_are_readable_offline`

### req-p1a5c7: Privilege-separated journal acquisition

Run standalone Linux `vela pull` only by explicit invocation under its
own UID with journal read, socket connect and private checkpoint access.
Use independent strict configuration without collector secrets. Grant
no Vela store writes, owner lock, webhook or sink credentials. Never
spawn pull from serve or require either process for offline queries.

Invoke `journalctl` with fixed argv without a shell or mandatory
`libsystemd`. Bound child lifetime, stdout/stderr, entry bytes, records,
batch bytes, retry rate and memory. Allow one outstanding group per
source. Pause on backpressure, reap stalled children and surface cap
failures without skipping entries. Forward an entry above the byte cap
as its trusted metadata with an explicit omission marker instead of its
message, so a client-controlled message cannot stop acquisition. Exclude pull and serve units by
trusted journal metadata before forwarding to prevent feedback loops.
Use a fixed service and one stream, with trusted `_SYSTEMD_UNIT` mapped
to indexed `systemd.unit`. Preserve event time and cursor identity.
POST standard OTLP/HTTP `/v1/logs` over the restricted Unix socket only.

Serialize checkpoint writers per source. Save source identity, last
contiguous cursor and `boot_id` together by syncing a private temporary
file, renaming and syncing the directory after all forwarded records in
the group have sync proof. Deliberately filtered entries may advance
with that prefix. Honor Retry-After with bounded backoff for retryable
failures. Stop and report ambiguous or rejected groups without advancing
or replaying a partial success wholesale. Restart may duplicate records.

Validate the saved entry and boot before resuming exclusively after it.
Allow a verified transition to a new boot. Detect vacuum, nearest-entry
fallback, cursor mismatch and damaged state. Stop with an observable
gap and require explicit rebase to resume. Persist gap evidence in the
stream via the same durable route before rebase. Offline scans overlapping
the gap report partial coverage and a reason, conservatively widening
unknown bounds. Never infer journal completeness from an empty read.

- Verified-by: manual:Exercise reboot, vacuum, crash before checkpoint, self-logs, hung child and socket outage with separate service identities.
- Verified-by: `test:rust/crates/vela-cli/tests/pull.rs::journal_reboot_vacuum_rebase_and_offline_coverage`
- Verified-by: `test:rust/crates/vela-cli/tests/pull.rs::bounded_filtered_prefix_and_pending_gap_need_durable_evidence`
- Verified-by: `test:rust/crates/vela-cli/tests/pull.rs::retry_then_wait_for_same_epoch_and_crash_before_checkpoint`
- Verified-by: `test:rust/crates/vela-cli/tests/pull.rs::outage_hung_child_caps_and_strict_config`
- Verified-by: `test:rust/crates/vela-cli/tests/pull.rs::oversized_entries_keep_metadata_and_do_not_stop_acquisition`

### req-r3m8vk: Local storage ownership

The server's stream manager controls per-service stores under the log and
trace roots, metric intervals and a separate raw sample store. `vela-fs` owns segmented
file I/O, rotation, compression, retention and read-side scans. A stream has
one writer at a time; explicit maintenance or ingestion must acquire
ownership too. Readers do not acquire the writer lock.
Apply reader-group and safe publication rules to raw evidence too.

- Verified-by: `test:rust/crates/vela-fs/src/tests.rs::second_owner_is_refused_and_maintain_reports_busy`
- Verified-by: `test:rust/crates/vela-fs/src/tests.rs::records_are_readable_before_and_after_compression_exactly_once`
- Verified-by: `test:rust/crates/vela-fs/src/raw/tests.rs::native_values_ties_schema_and_staleness_survive_restart`
- Verified-by: `test:rust/crates/vela-fs/src/raw/tests.rs::concurrent_readers_only_observe_committed_prefixes`

### req-4z8q2n: Independent diagnostics

`vela-query` owns the shared diagnostic query engine, target resolver,
deterministic federation merger, application status derivation, and incident
packet assembly used identically by `vela-observability`, `vela-mcp`, and the separated
read-only HTTP query/MCP surface in `vela-server`, while `vela-wasm` exposes
the canonical `vela-core` validation, hashing, status, and merge primitives
to serverless edge runtimes (`edge/cloudflare`) with identical semantics.
`vela-observability` reads local stores directly for query, trace, aggregation, metrics,
errors, status, slow-trace inspection, release comparison, tail, and statistics
without requiring a running collector, hub, relay, serverless worker, or remote
sink. Zero-daemon cross-machine diagnostics run over `vela exec` via SSH or
local Unix sockets without shell interpolation, while `targets.toml`
additionally supports authenticated `https://` (and loopback `http://`)
read-only query targets. Durable best-effort outbound spooling and paced
recovery drain live in `vela-spool` and standalone `vela ship` without
blocking local ingestion. Multi-source queries continue to support independent
backends via `vela-sources`; coverage, resolution, freshness, and source/target
attempts distinguish verified evidence from missing or unverifiable input.

- Verified-by: `test:rust/crates/vela-server/src/server.rs::otlp_http_ingests_protobuf_json_gzip_and_metrics_are_readable_offline`
- Verified-by: `test:rust/crates/vela-sources/src/lib.rs::fallback_chain_recovers_when_primary_source_is_unavailable`
- Verified-by: `test:rust/crates/vela-cli/tests/query_exec_mcp.rs::exec_hello_policy_and_offline_roundtrip`
- Verified-by: `test:rust/crates/vela-cli/tests/query_exec_mcp.rs::mcp_stdio_read_only_bounded_session`
- Verified-by: `test:rust/crates/vela-query/src/lib.rs::local_query_status_errors_slow_and_perf_compare_work_offline`

### req-h7c5r2: Isolation and cost boundaries

Local storage is the primary ingestion destination. Remote sinks are
disabled unless configured and use isolated bounded queues; remote network
or command execution must not block local writes or HTTP ingress. Local
admission and retention protect bounded resources; remote delivery is not a
condition of local acceptance.

- Verified-by: `test:rust/crates/vela-server/src/remote.rs::command_sink_returns_within_deadline_when_detached_descendant_holds_stderr`
- Verified-by: `test:rust/crates/vela-server/src/remote.rs::webhook_sink_signs_verifies_and_respects_budget_only_on_delivery`

### req-c7m2p4: Domain-neutral compute boundary and crate separation

Vela owns generic telemetry computation primitives only and must not introduce
product-specific rule types or business KPIs into its public schema. Execution
lives in `vela-compute` (pure deterministic kernel depending primarily on
`vela-core` with virtual-clock testability) and expression compilation lives in
`vela-cel` for row expressions and `vela-promql` for metrics, keeping parsing
dependencies isolated from runtime execution and preserving lock-free offline
diagnostics and isolated collector queues.

- Verified-by: `check:check-spec`
- Verified-by: `test:rust/crates/vela-cli/tests/compute.rs::published_examples_and_materialized_stale`
- Verified-by: `test:rust/crates/vela-promql/tests/operators.rs::strict_syntax_types_and_arity`

### req-p2a001: Bounded Prometheus acquisition

Run opt-in `prometheus` in standalone `vela pull` under a separate UID
with target access, private state and restricted Unix socket access only.
Deny store writes, owner lock and sink credentials. Keep journal grants
adapter-specific. Validate strict independent configuration, unique
target IDs, positive timeout below interval and finite limits on targets,
concurrency, wire and expanded bytes, samples, labels, label lengths,
series, pending bytes and retries. Apply one deadline through HTTP body
read. Stagger by stable target-ID jitter. Allow one outstanding run per
target. Count skipped ticks durably without catch-up bursts.

GET configured `/metrics` endpoints as Prometheus text or OpenMetrics.
POST standard OTLP/HTTP `/v1/metrics` to serve over the delegated socket
only. Split within ingress limits, including the 10,000-item ceiling.
Never retry partial or ambiguous batches wholesale. Persist bounded
pending gap evidence across outages and restarts for later delivery.
Defer pull `command`. Its only future role is bounded OpenMetrics stdout
transport through this parser. Read-only query sources remain independent.
- Verified-by: `test:rust/crates/vela-cli/tests/pull.rs::prometheus_preflight`
- Verified-by: `test:rust/crates/vela-cli/tests/pull.rs::scrape_caps_deadline_and_recovery`
- Verified-by: `test:rust/crates/vela-cli/tests/pull.rs::interrupted_split_and_socket_outage_persist_gaps_without_replay`
- Verified-by: `test:rust/crates/vela-cli/tests/pull.rs::hung_target_does_not_block_other_targets_or_journal`

## Crate boundaries

- `vela-core`: typed records, projection, filters, coverage and shared models.
- `vela-compute`: deterministic bounded compute kernel, projections, reductions,
  windows, bounded track automata, performance ceilings, and episode machine.
- `vela-cel`: bounded standard CEL (`cel-v1`) parser, type checker, and lowering
  frontend targeting `vela-compute`.
- `vela-promql`: strict metric expression frontend targeting `vela-compute`.
- `vela-otlp`: OTLP JSON and Protobuf codecs independent of HTTP serving.
- `vela-fs`: single-owner storage and lock-free readers.
- `vela-server`: configuration, HTTP handling, service routing, budgets and
  remote sink dispatch.
- `vela-sources`: read-only source adapters and source chains.
- `vela-query`: [query execution and federation](../domains/query-protocol.md).
- `vela-mcp`: [read-only MCP tools](../domains/mcp.md).
- `vela-observability`: command entry points and diagnostic output/exit status.

See [storage](../domains/storage.md), [OTLP](../domains/otlp.md),
[query](../domains/query.md), [compute](../domains/compute.md),
[records](../domains/records.md) and [native integration ADR](../decisions/adr-0002-otlp-native-integration.md).
