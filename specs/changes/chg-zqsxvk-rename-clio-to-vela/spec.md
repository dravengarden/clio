# Rename Clio to Vela (vela-observability packages, vela CLI/repo/SDK)

## Context

The project has outgrown its original `clio` name (which collides heavily in search with Clio legal SaaS and Renault Clio and suggests a narrow logs-only tool) into a single-binary, low-overhead, OTel-native local observability engine covering logs, raw Prometheus/OTLP metrics, traces, error diagnostics, assertions, artifact CAS, reproducible snapshots, durable spooling, Cloudflare Edge relay/hub, and read-only MCP.

Per owner decision (2026-12-16), the project is renamed to **Vela**:
- **Product / brand**: **Vela**
- **GitHub repository**: **`dravengarden/vela`**
- **CLI binary**: **`vela`**
- **SDK / Rust library & Python module identity**: **`vela`** (`vela_core`, `vela_fs`, ..., Python `import vela`)
- **Distribution packages (all 3 registries)**: **`vela-observability`** (crates.io CLI package `vela-observability` + 13 internal library crates `vela-observability-*`; PyPI `vela-observability`; npm `vela-observability` + unscoped platform packages `vela-observability-{linux-x64-musl,linux-arm64-musl,darwin-arm64}`)

## Options & Trade-offs

1. **Distribution package prefix (`vela-observability` vs `vela-otel` / `vela-obs` / `vela`)**:
   - `vela`, `vela-cli`, and `vela-wasm` are already occupied on crates.io (`vela-cli` by `vela-science`).
   - `vela-observability` is verified free (404) across crates.io, PyPI, and npm (including its 3 unscoped npm platform packages), avoids protocol lock-in (`-otel`) and OBS ambiguity (`-obs`), and keeps all 14 Cargo crates in a collision-free `vela-observability` / `vela-observability-*` namespace.
2. **Rust crate `package.name` vs `[lib] name`**:
   - Setting `[package] name = "vela-observability-<mod>"` with `[lib] name = "vela_<mod>"` (and `[package] name = "vela-observability"` with `[[bin]] name = "vela"` for `rust/crates/vela-cli`) gives crates.io zero-collision package names while preserving short `use vela_core::...` / `vela` SDK ergonomics and simple exact-version workspace dependencies without Cargo dependency renaming.
3. **Wire/storage compatibility vs hard break**:
   - **Adopted**: emit canonical `vela` names everywhere (`vela_*` MCP tools, `X-Vela-*` headers, `vela://` locators, `vela_def` record definitions, `vela.*` / `vela_*` attributes and metrics, `VELA_*` env vars, `vela.toml`), while keeping **strict backward-compatible readers** for pre-cutover on-disk LogFs segments (`clio_def`, `clio.*` attributes), config/env discovery (`CLIO_CONFIG`, `CLIO_SOURCES`, `/etc/clio/sources.json`), legacy `clio://` evidence locators, and legacy `X-Clio-*` ingress headers during transition.
   - MCP `tools/list` exposes strictly the 5 read-only `vela_*` tools (no duplicate tool bloat).

## Decision & Invariants

1. **Canonical naming matrix**:
   - Workspace crates (`rust/crates/vela-*`):
     - `rust/crates/vela-cli`: Cargo package `vela-observability`, binary `vela`.
     - 13 internal library crates `rust/crates/vela-{core,meta,compute,cel,promql,otlp,fs,sources,query,mcp,spool,wasm,server}`: Cargo packages `vela-observability-{core,meta,compute,cel,promql,otlp,fs,sources,query,mcp,spool,wasm,server}`, Rust library names `vela_{core,meta,compute,cel,promql,otlp,fs,sources,query,mcp,spool,wasm,server}`.
   - PyPI (`packaging/pypi/vela-observability/`): package `vela-observability`, Python import package `vela`, console script `vela = "vela:main"`.
   - npm (`packaging/npm/vela-observability/`): unscoped launcher `vela-observability` (`bin: { "vela": "bin/vela.js" }`) and platform packages `vela-observability-{linux-x64-musl,linux-arm64-musl,darwin-arm64}`.
   - GitHub Release archives: `vela-{version}-{triple}.tar.gz` containing `vela`, `LICENSE`, `README.md`.
   - Nix flake (`flake.nix`): primary package `.#vela` (and `default`, shipping `bin/vela` plus transition symlink `bin/clio -> vela`), `.#vela-static`, `.#vela-static-aarch64`, `.#release`, `.#release-aarch64`, plus transition compatibility alias `.#clio = vela`.
   - MCP tools: `vela_describe`, `vela_status`, `vela_query`, `vela_evidence`, `vela_job`.
   - HTTP headers: `X-Vela-Delivery-Id`, `X-Vela-Timestamp`, `X-Vela-Signature`, `X-Vela-Batch-Envelope`, `X-Vela-Content-Sha256`, `X-Vela-Cost-Warning`, `X-Vela-Lease-Ttl-Ms`.
   - WASM linear-memory ABI: `vela_alloc`, `vela_free`, `vela_*` entry points.
   - Skill: `skills/vela/` (`SKILL.md`, `agents/openai.yaml`, `references/output.md`).
2. **Preserved architectural invariants**:
   - 100% OTLP/HTTP compatibility; no proprietary client logging SDKs.
   - Single-owner write lock (`owner.lock`) with lock-free zero-SPOF reads.
   - Honest coverage, bounded outputs, fail-closed preflight, zero duplicate crate versions (`cargo deny`), zero private strings (`just release-tooling-check`).
   - All existing `specs/vasco-spec.ts` area mappings and living-spec `Verified-by:` anchors are updated to `rust/crates/vela-*` and verified via `just check-spec` (`vasco spec check-anchors --all`).

## Migration / Compatibility

1. **On-disk LogFs & metrics**: Existing `active-*.jsonl`, `seg-*.jsonl.zst`, `.idx.json`, `pruned.json`, and `raw-metrics-v1` CLB2 blocks written by Clio remain readable offline with zero data conversion. Readers accept both `vela_def` and legacy `clio_def` definition/epoch lines, and recognize both `vela.*` and legacy `clio.*` attributes (`episode_key`, `error.*`, `exception.frames`).
2. **Config & environment fallbacks**: `VELA_CONFIG` / `VELA_SOURCES` take precedence; if unset, fall back to `CLIO_CONFIG` / `CLIO_SOURCES`. Default sources discovery checks `/etc/vela/sources.json` first and falls back to `/etc/clio/sources.json`.
3. **Wire & locator compatibility**: Webhook receiver verification and Edge/Artifact HTTP ingress emit `X-Vela-*` and accept legacy `X-Clio-*` headers (rejecting conflicting dual headers). `EvidenceHint` accepts both `vela` (`vela://...`) and legacy `clio` (`clio://...`) locators.
4. **Nix compatibility**: `.#vela` includes `bin/clio -> vela` and `.#clio` aliases `.#vela` during transition so downstream Nix and host consumers experience zero downtime; standalone GitHub/Cargo/PyPI/npm release artifacts ship strictly `vela`.
5. **Immutable history**: `CHANGELOG.md` entries for historical `clio` releases and historical ADR rationale notes preserve past product names where historically accurate.

## Delta

### MODIFIED req-b20032 @ sha256:f84fc4ff2ad4: Release inventory

The release matrix (`packaging/release-matrix.json`, schema `vela-release-matrix`) enumerates three targets:
x86_64 and aarch64 Linux musl and aarch64 Apple Darwin. Publish three GitHub archives
(`vela-{version}-{triple}.tar.gz`), fourteen Cargo crates in dependency order
(`vela-observability-*` libraries and `vela-observability` CLI last), three unscoped npm
native platform packages (`vela-observability-{linux-x64-musl,linux-arm64-musl,darwin-arm64}`)
and one unscoped npm launcher (`vela-observability`, last), and three platform-specific
Python wheels (`vela-observability`). Each artifact has a SHA-256 sidecar. Full publication
requires exactly the matrix inventory and verified hashes; Linux-only builds are not
publishable. See the matrix contract test (`tests/release/matrix.sh`).

- Verified-by: `check:release-tooling-check`

### MODIFIED req-b20033 @ sha256:302c8ba1ed8e: Lockstep versions

The authoritative version is the Rust workspace package version; every workspace crate
inherits it and internal workspace dependencies use exact version pins. The thirteen
internal libraries are `vela-observability-core`, `vela-observability-meta`,
`vela-observability-compute`, `vela-observability-cel`, `vela-observability-promql`,
`vela-observability-otlp`, `vela-observability-fs`, `vela-observability-sources`,
`vela-observability-query`, `vela-observability-mcp`, `vela-observability-spool`,
`vela-observability-wasm`, and `vela-observability-server` (exposing `vela_*` Rust
library crates). Publish `vela-observability` (installing the `vela` CLI binary) last.
Generate artifact and wrapper metadata from that version. Cargo package manifests must
contain exact inter-crate versions without workspace path dependencies. See version
validation (`scripts/release-version`) and Cargo acceptance (`tests/cargo/run-acceptance.sh`).

- Verified-by: `check:release-tooling-check`

### MODIFIED req-m1p001 @ sha256:2bf4063b4c2d: Read-only 5-tool Vela MCP server

Provide `vela mcp --stdio` backed by the `vela-observability-mcp` (`vela_mcp`) crate calling
`vela_query` in-process (never spawning CLI subprocesses). Expose exactly five strictly
read-only MCP tools with zero mutating, administrative, or shell-execution capabilities:
1. `vela_describe`: progressive discovery returning a `<= 1 KiB` root catalog
   (available operations, authorized targets, defaults) or a `<= 1.5 KiB`
   compact TypeScript type stub plus limits/facets for a requested topic or
   operation. Invalid arguments on other tools return a concise error with the
   matching compact stub for one-turn self-correction.
2. `vela_status`: bounded entry-point health overview (`<= 4 KiB` default)
   returning per-service state, RED snapshot, open episodes, and freshness.
3. `vela_query`: canonical read-only execution of `QueryV1` across local or
   authorized remote targets with explicit opt-in `encoding: "rows"`.
4. `vela_evidence`: authorized drill-down by `EvidenceRef`, `episode_key`,
   `error_group`, `trace_id`, or policy-enabled `artifact_id` (requiring
   explicit `allow_artifact_evidence: true`, scoped strictly to server-bound
   `tenant_id`, enforcing `max_bytes` against final serialized response JSON
   with `offset`/`next_offset`; Edge MCP returns explicit `unsupported_on_edge`
   rather than falling back to logs) returning a deterministic bounded incident
   packet or bounded artifact preview (`<= 8–16 KiB` default, hard ceiling
   `64 KiB`, `summary` vs `diagnostic` views; `full` requires explicit policy
   opt-in).
5. `vela_job`: status retrieval or caller-owned cancellation for asynchronous
   or partial-continuation diagnostic handles.

Enforce Compact JSON (no indentation, semantic key order, preserving `false`
and `0`, explicit `"[redacted]"` for redacted projected fields, no duplicate
`structuredContent` + JSON `text` payloads, no TOON/TRON), escape control
characters and bound untrusted string fields, mark every telemetry response
with `telemetry_untrusted: true`, construct follow-up handles exclusively from
typed identifiers, and enforce effective permissions as
`caller ∩ coordinator ∩ target policy ∩ budget`.

- Verified-by: `test:rust/crates/vela-cli/tests/query_exec_mcp.rs::mcp_stdio_read_only_bounded_session`
- Verified-by: `test:rust/crates/vela-mcp/src/lib.rs::mcp_exposes_five_readonly_tools_and_enforces_discovery_size_caps`
- Verified-by: `test:rust/crates/vela-mcp/src/lib.rs::mcp_query_evidence_and_columnar_rows_scrub_and_bound_outputs`
- Verified-by: `test:rust/crates/vela-cli/tests/query_exec_mcp.rs::artifact_cli_and_final_rpc_preview_budget`
- Verified-by: `check:check-edge`

### MODIFIED req-b20026 @ sha256:51816b5430ad: Strict schema

Require a machine identifier and accept the server, storage, signals and remote tables
in `vela.toml`. Reject unknown fields throughout. Numeric capacities use integer fields;
byte sizes and durations use parsed strings. Preflight rejects invalid storage or signal
policies and unsupported outbound options.

Optional `storage.reader_group` names a local group. Default to private
0700 directories and 0600 files. Validate group resolution, ability to
assign the group and safe path ownership at preflight and startup.
When enabled, use that group and 0750 directories and 0640 evidence
files including sidecars across creation, rotation, replacement and
maintenance. Keep credentials and writer-only state private. Use
descriptor-relative no-follow checks before publication.

Avoid unconditional chmod on ACL-bearing paths. Check effective owning
group access, named entries, access and default ACL masks. Preserve
compatible ACLs without changing masks or expanding unrelated grants.
Fail closed on conflicting inheritance, unverifiable ACLs, unexpected
write access or unsafe existing paths. Never silently widen a mask.

- Verified-by: manual:Test restrictive umask, inherited ACLs, masked named writers, symlinks and reader access after rotation without write or lock privileges.
- Verified-by: `test:rust/crates/vela-server/src/config.rs::parses_byte_sizes_and_durations`
- Verified-by: `test:rust/crates/vela-server/src/config.rs::rejects_unknown_fields_and_missing_remote_allowlist`
- Verified-by: `test:rust/crates/vela-server/src/config.rs::rejects_invalid_log_policy_and_unsupported_remote_options`
- Verified-by: `test:rust/crates/vela-server/src/config.rs::reader_group_and_unix_socket_group_preflight_validation`
- Verified-by: `test:rust/crates/vela-fs/src/fs_security.rs::evidence_access_enforces_modes_symlinks_and_live_acls`
- Verified-by: `test:rust/crates/vela-fs/src/fs_security.rs::atomic_replace_preserves_compatible_per_file_acl_and_rejects_broadening`

### MODIFIED req-b20028 @ sha256:c793924a42c3: Storage and signals defaults

Default data directory is `/var/lib/vela`, global maximum 2 GiB and maximum
streams 64. Logs and metrics are enabled by default. Logs retain 72 hours with
512 MiB per-stream cap, 8 MiB segments and one-hour rotation. Metrics retain
seven days with 256 MiB cap. Traces default to `off`, with 1,000 ms slow
threshold, 24-hour age, 128 MiB per-stream cap, 16 KiB `Diagnostic` payload
cap, pending-ancestor LRU defaults of 64,000 entries and 60 s TTL (hard
resident ceiling ≤ 4 MiB), optional per-kind slow thresholds, optional additive
`keep_if`, and opt-in `red_metrics` (default `false`, flush interval `15 s`,
per-service series cap default `2,000` with minimum `32`, global RED series cap
`16,000`, global RED service cap `64`, and accumulator RAM ceiling ≤ 4 MiB).
Preflight must reject `red_metrics.enabled = true` when
`signals.metrics.enabled = false` or `signals.traces.mode = "off"`, and reject
per-service RED caps below the reserved overflow floor.

Include raw WAL, blocks, indexes, loss metadata and compaction headroom in
metric and global byte limits. Validate finite positive caps for active
series, unique labels, resident bytes, overlap chunks and late window plus a
block width of 1–2 hours. Reject inconsistent budgets. Require explicit sizing
for 30 days. Surface early eviction as a gap.

- Verified-by: `test:rust/crates/vela-server/src/config.rs::raw_budgets_and_retention_preflight`
- Verified-by: `test:rust/crates/vela-fs/src/raw/tests.rs::byte_eviction_preserves_proof_and_records_gap`
- Verified-by: `test:rust/crates/vela-server/src/config.rs::diagnostic_and_red_preflight`

### MODIFIED req-b20029 @ sha256:6eaba4fbedb5: Remote table defaults and validation

Remote sinks are opt-in arrays: remote.otlp, remote.webhook and remote.command. Names
must be unique across sink types. OTLP defaults to protobuf/gzip, 60-second flush, queue
capacity 256 and 10 MiB/hour; preflight rejects JSON encoding and trace forwarding.
Webhook defaults to fatal, `vela.episode_key` (with legacy `clio.episode_key` read
compatibility), 4 KiB payload, 30 events/hour, five-minute cooldown and queue capacity
128. Command defaults to fatal, 10-second timeout and queue capacity 128. Require valid
endpoints, explicit metric allowlists or log severity, signing secret files for webhooks
and nonempty command argv.

- Verified-by: `test:rust/crates/vela-server/src/config.rs::rejects_invalid_log_policy_and_unsupported_remote_options`
- Verified-by: `test:rust/crates/vela-server/src/config.rs::rejects_unknown_fields_and_missing_remote_allowlist`

### MODIFIED req-b20030 @ sha256:86d5a50feafe: Preflight and startup

`vela config check --file` validates TOML, listeners, writable storage and socket parents,
sizes, durations, remote settings and secret files (reading `VELA_CONFIG` with fallback to
`CLIO_CONFIG` when `--file` is omitted). JSON reports carry ok and diagnostics; warnings
do not by themselves fail preflight, errors exit 1. Startup uses the validated config and
secret contents from the same load. Diagnostics must not expose supplied secrets, invalid
endpoint credentials or raw invalid config values.

- Verified-by: `test:rust/crates/vela-server/src/config.rs::valid_config_with_secret_passes_preflight`
- Verified-by: `test:rust/crates/vela-server/src/config.rs::round16_config_errors_never_leak_values_or_listen_secrets`

### MODIFIED req-b20031 @ sha256:3f09672f93d9: Integration contract

Applications use official OpenTelemetry SDKs or standard OTLP/HTTP, not
proprietary Vela SDKs or ingest child processes. Use `OTEL_SERVICE_NAME`,
`OTEL_EXPORTER_OTLP_ENDPOINT`, and `OTEL_EXPORTER_OTLP_PROTOCOL` for SDK
integration. Maintain `examples/vela.toml`, language recipes (`examples/rust`,
`examples/go`, `examples/python`, `examples/typescript`), `examples/targets.toml`,
`examples/pull-probes.toml`, `examples/ship.toml`, `examples/burn-rate-rule.toml`,
reference workload profiles (`examples/profiles/infra-ops/`,
`examples/profiles/agent-dev/`, `examples/profiles/frontier-eval/`), and
`skills/vela/SKILL.md` against the shipped CLI, MCP surfaces
(`vela mcp --stdio` and optional `POST /v1/mcp`), and OpenAPI contract. The
skill directs callers to validate configuration, prefer bounded status/incident
workflows, use explicit diagnostic windows, and inspect coverage, resolution,
and freshness before drawing conclusions.

In standalone `pull.toml`, the pull namespace is implicit. Use up to 64
top-level `[[probe]]` entries with unique `id`, `kind`, `target`, optional
`service`, `interval_ms` (1,000 to 86,400,000) and shorter `timeout_ms` (100 to
30,000). Run at most eight at once. HTTP defaults to GET, expected status 200
and 65,536 response bytes. Allow HEAD, `expected_status` and a smaller
`max_body_bytes`. TCP and TLS use host:port, DNS uses a hostname and unit
checks use an optional absolute `systemctl` path. Send results only through
the configured socket.

Read `[[job]]` with `--jobs` on status or MCP, or `jobs` in an exec policy.
Match `id` and `service` to `job.id` and `service.name`. Use
`expected_interval_ms` for lag and `max_stale_ms` for stale success.
Measure `last_success_timestamp` in Unix seconds alongside
`completions_total` and `failures_total`. Missing success is unknown.
Enable `include_release` under `[signals.traces.red_metrics]` to add
`service.version` (up to 30 ASCII bytes, otherwise `unknown`).
Use `targets.toml` for named targets (`local`, `unix://`, `ssh://`, `https://`,
loopback `http://`) and groups, and `ship.toml` for standalone durable client
spooling and paced recovery drain (`vela ship check|status|run|drain`).

- Verified-by: `check:check-spec`
- Verified-by: `test:rust/crates/vela-cli/tests/pull.rs::probe_preflight_bounds_and_examples`
- Verified-by: `test:rust/crates/vela-cli/tests/query_exec_mcp.rs::status_targets_slow_and_release_comparison`
- Verified-by: `test:rust/crates/vela-cli/tests/query_exec_mcp.rs::mcp_stdio_read_only_bounded_session`
- Verified-by: `test:rust/crates/vela-cli/tests/profiles.rs::reference_profiles_pass_strict_preflight_and_schema_validation`

### MODIFIED req-b20023 @ sha256:f09115d49929: Signature and reception

Send `X-Vela-Delivery-Id`, `X-Vela-Timestamp`, and `X-Vela-Signature` (receivers accept
`X-Vela-*` primary and legacy `X-Clio-*` headers during transition, rejecting conflicting
values across both header sets). The signature is `sha256=` followed by 64 lowercase
hexadecimal characters encoding HMAC-SHA256 over the exact timestamp bytes, a dot, and the
raw body. Receivers check the raw body size before hashing, accept only 10–13 ASCII
decimal timestamp digits interpreted as Unix seconds within the configured skew window,
verify the MAC in constant time, validate the parsed event and require the delivery ID to
equal the authenticated event ID. Timestamp validation bounds replay age; it is not
delivery-ID deduplication.

- Verified-by: `test:rust/crates/vela-server/src/webhook.rs::matches_deterministic_openapi_signing_vector`
- Verified-by: `test:rust/crates/vela-server/src/webhook.rs::verify_webhook_rejects_oversized_body_before_hashing`
- Verified-by: `test:rust/crates/vela-server/src/webhook.rs::verify_webhook_enforces_exact_10_to_13_ascii_digit_timestamp`

### MODIFIED req-b20024 @ sha256:c77149249815: Live evidence reference

Require machine and service (1–128 bytes each), RFC3339 from/to with from no
later than to, optional 32-character lowercase hexadecimal trace ID, and 1–8
hints. Each hint has a kind (`log_fs`, `journald`, `victoria_logs`, `trace`,
`vela`, or legacy `clio`) and nonempty locator up to 512 bytes; `vela` locators
use the canonical `vela://<target>/<signal>/<stream>` selector form (with legacy
`clio://<target>/<signal>/<stream>` read compatibility) for multi-node evidence
resolution without exposing arbitrary filesystem paths or shell commands. Optional
`service_redacted` explicitly marks an opaque service selector rather than a
literal service name.

- Verified-by: `test:rust/crates/vela-core/src/webhook.rs::validates_openapi_webhook_vector`
- Verified-by: `test:rust/crates/vela-core/src/webhook.rs::additive_delivery_app_fields_and_vela_locator_validate_within_cap`

### MODIFIED req-4v7k8p @ sha256:2a403e4d8393: Standalone evidence reference contract

The standalone schema (`contracts/evidence-ref.json`) mirrors the OpenAPI
`EvidenceRef` (including `EvidenceHint` kinds) and OpenAPI (`spec/openapi.yaml`)
documents all active ingest endpoints (`/v1/logs`, `/v1/metrics`, `/v1/traces`)
alongside `/healthz`, `/stats`, and `webhooks.velaAlert`. Versioned
`contracts/query-v1.json` specifies the canonical `QueryV1` / `ResultV1` wire contract.
The OpenAPI and schema contract gate verifies schema parity and Rust serialization checks
required and optional fields against the standalone contracts.

- Verified-by: `test:rust/crates/vela-core/src/webhook.rs::evidence_ref_serialization_matches_standalone_contract`
- Verified-by: `check:check-spec`
- Verified-by: `test:rust/crates/vela-core/src/protocol.rs::query_v1_canonical_hash_and_half_open_bounds`

### MODIFIED req-p3e001 @ sha256:e34232d57c3f: Zero-dependency vela-wasm bridge over vela-core

Provide the `vela-observability-wasm` (`vela_wasm`) crate (`cdylib` targeting
`wasm32-unknown-unknown` plus native `rlib` for unit tests) depending strictly on existing
workspace crates (`vela-observability-core`, `serde`, `serde_json` — zero external JS/WASM
bindgen crates, passing `cargo deny check`). Expose a hardened linear-memory ABI
(`vela_alloc`, `vela_free`, and versioned UTF-8 JSON entry points) executing directly on
`vela_core`:
- `QueryV1` normalization, validation, and canonical RFC 8785 JCS `query_hash`.
- `BatchEnvelopeV1` structural validation, size-bound checking, and
  `PartitionIdentity` projection.
- Deterministic federation merges (`merge_log_suffix` with ADR-0004
  `discard_max_ts`, algebraic metric/aggregate + `ExpHistogram` merge validating
  `ExpHistogram::is_valid()` prior to any scale arithmetic, Top-K error-group
  merge with `[lo, hi]` bounds, and `PartitionIdentity` disjointness checks).
- Deterministic `ServiceStatusV1` derivation (`unknown != healthy`,
  measurement vs application health separation).

Enforce explicit allocation ownership, checked pointer/length bounds, input
byte caps, aggregate linear-memory limits, and output byte ceilings so
malformed or adversarial inputs fail closed with structured JSON errors without
trapping. Verify native-vs-WASM golden parity and adversarial ABI safety inside
`just check`.

- Verified-by: `check:check-edge`
- Verified-by: `test:rust/crates/vela-wasm/src/lib.rs::golden_parity`
- Verified-by: `test:rust/crates/vela-wasm/src/lib.rs::adversarial_abi`
- Verified-by: `test:rust/crates/vela-core/src/metrics.rs::reject_invalid_scales_before_merge`

### MODIFIED req-p3e002 @ sha256:03270298a6ff: Stateless Cloudflare Worker and R2 Forward Relay

Provide the zero-npm-dependency TypeScript Cloudflare Worker under
`edge/cloudflare/` implementing `/v1/relay/push`, `/v1/relay/lease`, and
`/v1/relay/ack` with strict `FWD-01`, `FWD-03`, `FWD-04`, `FWD-05`, and
`FWD-07` compliance:
- **Zero-Buffer Native R2 Pass-Through (`FWD-01`)**: accept raw binary
  streaming uploads (`application/octet-stream` or `application/zstd` +
  `X-Vela-Batch-Envelope` header, with legacy `X-Clio-Batch-Envelope` fallback
  and conflict rejection) requiring a known positive
  `Content-Length == envelope.encoded_bytes <= max_batch_bytes`, encoding
  consistency, streaming `request.body` natively to R2 with storage-engine
  `sha256` verification, and verifying returned `R2Object.size ==
  envelope.encoded_bytes` before D1 publication without buffering bulk bytes in
  Worker JS memory or crossing any Durable Object; also accept bounded Phase 2
  JSON `Batch` uploads for compatibility. Extend `vela_spool` with opt-in
  `stream_push` mode emitting the raw streaming format.
- **Atomic Quota Reservation & Unique Incarnations (`FWD-04`)**: enforce
  distinct producer vs drainer bearer tokens scoped to `(authenticated_tenant_id,
  authorized_node_ids)`. Before uploading to R2, atomically check existing
  `(tenant_id, node_id, batch_id)` (`200 deduplicated: true` on matching
  digest charged once, `409 Conflict` on mismatch) and atomically reserve
  tenant byte/batch quota with a durable `relay_pending_uploads` row carrying a
  fresh unique immutable `upload_id` and R2 key
  `relay/<tenant>/<node>/<batch_id>/<upload_id>`. Publication promotes that
  exact incarnation into `relay_batches`; conflicting or failed attempts retire
  only their own uncommitted key.
- **Lease-Fenced Deletion & Isolated Sweeper (`FWD-03`, `FWD-05`, `FWD-07`)**:
  draw monotonic lossless `u64` lease IDs from a dedicated durable sequence
  (`relay_lease_seq`, stored as SQL `TEXT`) never reset on row recreation.
  `ack` executes an atomic conditional D1 `DELETE` matching `(tenant_id,
  node_id, batch_id, lease_id, payload_sha256)` with `lease_expires_ms > now`
  (`409 Conflict` on stale/expired lease) and records ONLY that retired
  incarnation's `r2_key` in `relay_retire_queue` so a delayed ACK can never
  delete a newly committed retry. A bounded `scheduled()` sweeper with an
  isolated reconciliation budget conditionally claims expired
  `relay_pending_uploads` (releasing abandoned quota) and `relay_retire_queue`
  entries without reusing claimed keys, while preserving unknown future
  envelope versions (`v > 1`) untouched.

- Verified-by: `check:check-edge`
- Verified-by: `test:rust/crates/vela-spool/src/send.rs::stream_push_wire`

### MODIFIED req-p3e003 @ sha256:55afa49fddd6: Serverless Summary Hub and read-only WASM Query/MCP API

Provide an opt-in Summary Hub role inside `edge/cloudflare/` sharing the same
`vela_wasm` module (`I3`) and immutable server-bound `AuthContext` (`I6`):
- **Authenticated Atomic Summary Import (`POST /v1/import/batch`)**: require a
  dedicated `import` producer token binding `(authenticated_tenant_id,
  authorized_node_ids)`, refuse `raw_relay` (`403`, `I1`), enforce bounded
  tier-specific summary schemas and field allowlists, advertise
  `supported_import_encodings: ["json"]` in `GET /v1/capabilities` (rejecting
  `zstd_json` with `415 Unsupported Media Type` unless a verified bounded
  decoder is registered), and enforce per-contribution row size `<= 256 KiB`
  and bounded transaction statements/bindings well below D1's 2,000,000-byte
  row limit. Use a strict 3-field `hub_receipts` primary key `(tenant_id,
  node_id, batch_id)` with immutable `payload_sha256`, committing receipt +
  immutable `hub_contributions` rows (`(tenant_id, node_id, batch_id,
  bucket_5m)`) transactionally inside one `D1Database.batch` gated on receipt
  insertion (`200 deduplicated: true` without double-applying on matching
  digest, `409 Conflict` on mismatch). Preserve event-time bounds and fragment
  `batch_id` so multi-chunk shipper batches merge cleanly while enforcing
  `PartitionIdentity` disjointness against live Edge `L0` streams.
- **Read-Only Query & Streamable HTTP MCP**: expose `GET /v1/capabilities`,
  `POST /v1/query`, and opt-in `POST /v1/mcp` (exact 5 read-only tools:
  `vela_describe`, `vela_status`, `vela_query`, `vela_evidence`, `vela_job`)
  bound to an immutable server-side `AuthContext` overriding any client
  `tenant_id`. Validate `Origin` and `MCP-Protocol-Version` on `/v1/mcp`,
  return `202 Accepted` for notifications and `405 Method Not Allowed` for
  `GET /v1/mcp`, execute validation/hashing/status/merge through `vela_wasm`,
  and preserve Compact JSON, discovery size caps, redaction, and
  `telemetry_untrusted: true`.
- **Optional Federated Edge Drill-Down**: allow authorized targets configured
  with verified `https://` endpoints (rejecting plaintext `http://` and
  disabling redirects) to merge live edge `L0` results with non-overlapping Hub
  summaries via `vela_wasm`, reporting partial coverage on timeout or failure.

- Verified-by: `check:check-edge`

### MODIFIED req-3k7n5w @ sha256:f9a58c297e6c: Record and definition lines

A stored log record carries required local receive time
(`received_unix_nano`) and optional source/observed times, severity
number/text, body, attributes, dropped attribute count, flags, trace/span
IDs and event name. A `res` reference resolves against a preceding
file-local `{"vela_def":"res","id":...}` definition containing resource and
instrumentation scope (including schema URLs when present); readers MUST
also parse legacy `{"clio_def":"res","id":...}` definitions transparently so
pre-cutover segments remain readable offline. Definitions are re-emitted on
rotation; they are not query records.

- Verified-by: `test:rust/crates/vela-fs/src/tests.rs::files_hold_definition_lines_and_records`
- Verified-by: `test:rust/crates/vela-fs/src/tests.rs::definitions_are_reemitted_per_file_after_rotation_and_reuse`

### MODIFIED req-a1r001 @ sha256:51928fb3a628: On-disk epoch markers, immutable origin identity, and projected canonical `records` read path

Persist durable stream-owner epoch markers, assign an immutable domain-neutral
origin identity on append, and expose a bounded canonical `records` read path:
- On stream open, reopen, rotation, or rollback in `vela_fs`, persist a
  file-local epoch marker `{"vela_def":"epoch","epoch":"<32-hex>",
  "start_ordinal":<u64>}` (while readers also accept legacy `clio_def` epoch
  markers) before appending records so every appended record has a stable
  on-disk `(epoch, generation, ordinal)` that never changes across restarts or
  generation reopens. Form `OriginId { node_id, stream_id, epoch, generation,
  ordinal }` at local/federated read boundaries (Stage A scopes `OriginId`
  strictly to local storage and local/federated read paths — do not inject
  `origin` into `L1`/`L2`/`L3` summary items sent to Hub/Edge). Legacy records
  without a preceding `"epoch"` marker **always omit** `origin`. Treat producer
  `log.record.uid` strictly as a deduplication hint; identify spans by
  `(trace_id, span_id)` and surface duplicate span-ID collisions explicitly in
  conflicts rather than silently overwriting.
- Implement `OperationV1::Records` in `vela_core`, `vela_query`, `vela-cli`,
  and the existing 5-tool read-only `vela_mcp` (`vela_query` + `vela_describe`
  compact stub, keeping strictly 5 tools) to stream canonical stored records
  in deterministic total order `(effective_ts_ns, node_id, stream_id,
  generation, ordinal)` with resolved `Definition` (`resource`, `scope`, schema
  URLs), `OriginId`, typed structured `body`, typed `attributes`, bounded
  `redaction` provenance, always-decimal-string 64-bit fixed fields
  (`time_unix_nano`, `observed_unix_nano`, `received_unix_nano`,
  `origin.generation`, `origin.ordinal`), tagged big-integer values
  (`{"@t":"i64","v":"..."}` / `{"@t":"u64","v":"..."}`), optional bounded
  `--filter` predicates (`req-4c8n6p`, with exact `i128` integer comparisons on
  `origin.*`, `*_unix_nano`, and tagged integer paths, plus
  `redaction.redacted`), `ResultV1.next.cursor` pagination (bound to
  cursor-excluded `query_hash`, returning `cursor_expired` on pruned
  generations), strict `max_rows` / `max_bytes` ceilings, and
  `telemetry_untrusted: true`.
- Support unambiguous, token-saving projection on `OperationV1::Records`:
  - `select`: optional bounded allowlist of at most **32** projected paths
    (each at most **128 bytes**), supporting exact paths (`origin`,
    `time_unix_nano`, `observed_unix_nano`, `received_unix_nano`, `event_name`,
    `trace_id`, `span_id`, `severity`, `body`, `definition`, `redaction`,
    `attributes.<key>`, `resource.<key>`, `scope.<key>`) and single trailing
    prefix globs (`attributes.<prefix>.*`, `resource.<prefix>.*`,
    `scope.<prefix>.*`), rejecting arbitrary wildcards or dynamic expressions.
    Resolve dotted paths with **literal dotted key first** (e.g.
    `attributes["a.b"]`), falling back to nested map traversal only if absent.
  - `include_body` and `include_definition`: optional explicit booleans
    defaulting to `true` when `select` is omitted and `false` when `select` is
    provided unless selected; contradictory combinations (e.g., `"body"` in
    `select` with `include_body: false`, or `"definition"`/`"resource.*"`/
    `"scope.*"` in `select` with `include_definition: false`) MUST fail
    validation (`invalid_argument`).
  - Under `encoding: "objects"`, always retain non-empty `redaction` provenance
    even when narrowed by `select`.
  - Under `encoding: "rows"`, enforce matching column bounds (up to 32 columns,
    <= 128-byte column names, aligned across native `vela_core` and `vela_wasm`),
    map each trailing prefix glob to **one stable JSON-object column** named
    literally after the glob pattern, and **always include** the `redaction`
    column (`null` when unredacted) so columnar schemas stay identical across
    paginated pages.
- Preserve `req-v8d2j4` legacy `Row` projection unchanged for existing `logs`
  and `aggregate` paths.

- Verified-by: `test:rust/crates/vela-fs/src/tests.rs::committed_epoch_positions_survive_sealing_and_unknown_kinds`
- Verified-by: `test:rust/crates/vela-query/src/pages.rs::records_exact_projection_reopen_and_expiration`
- Verified-by: `test:rust/crates/vela-query/src/pages.rs::federated_pages_keep_global_order`
- Verified-by: `test:rust/crates/vela-core/src/protocol.rs::records_projection_validation`
- Verified-by: `test:rust/crates/vela-cli/tests/query_exec_mcp.rs::records_and_meta_report_preserve_stdout_and_private_state`
- Verified-by: `test:rust/crates/vela-mcp/src/lib.rs::mcp_exposes_five_readonly_tools_and_enforces_discovery_size_caps`
- Verified-by: `test:rust/crates/vela-mcp/src/lib.rs::mcp_query_evidence_and_columnar_rows_scrub_and_bound_outputs`
- Verified-by: `check:check-edge`

### MODIFIED req-e1d001 @ sha256:9110c5119679: Unified OTLP exception normalization, failure classification, and deterministic error grouping

Normalize exception evidence from both OTLP span `exception` events and OTLP
log records carrying `exception.*` attributes into `exception.type`, scrubbed
`exception.message`, bounded `exception.stacktrace`, optional versioned
`vela.exception.frames`, release metadata (`service.version`,
`vcs.ref.head.revision`, `deployment.environment.name`, `build.id`,
`debug.id`), `vela.error.is_failure`, `vela.error.group`,
`vela.error.group_version`, and `vela.error.group_confidence` (offline readers
recognize legacy `clio.*` equivalents on pre-cutover segments). Classify
`vela.error.is_failure` using the single authoritative precedence table:
for spans, `status == Error` → `true`, `status == Ok` → `false`,
`status == Unset` + non-empty `error.type` → `true`, `status == Unset` +
`exception` event only → `false`; for logs, `severity_number >= 17` → `true`,
`< 17` → `false`.

Compute `vela.error.group` (`v1:<16-lowercase-hex>`) using truncated `SHA-256`
over canonical NUL-delimited UTF-8 inputs verified by golden vectors in
`spec/vectors/error-grouping-v1.json`:
1. Explicit override (`confidence: "override"`): non-empty `error.fingerprint`,
   else non-empty `vela.episode_key` (falling back to legacy `clio.episode_key`,
   trimmed, ≤ 256 B);
2. Structured in-app frames (`confidence: "high"`): `service.name`,
   `exception.type`, and up to top 3 normalized in-app frames
   (`lowercase(normalized_module_or_path) + ":" + normalized_function`, without
   line/column numbers, addresses, or content hashes);
3. Fallback (`confidence: "low"`): `service.name`, `exception.type`,
   normalized operation/route, and normalized message template (UUIDs →
   `<uuid>`, hex → `<hex>`, quoted strings → `<str>`, numbers → `<num>`,
   collapsed ASCII whitespace, ≤ 256 B).
Never hash release or environment into the group key. Apply pre-persistence
PII/secret scrubbing to every persisted copy of exception messages, stack
paths, status messages, log bodies, attributes, and breadcrumbs before
serialization.

- Verified-by: `test:rust/crates/vela-core/src/diagnostics/mod.rs::failure_precedence_and_recursive_scrubbing`
- Verified-by: `test:rust/crates/vela-core/src/diagnostics/mod.rs::exception_log_limits_and_truncation_order`
- Verified-by: `test:rust/crates/vela-core/src/diagnostics/mod.rs::scrub_preserves_symbols_and_redacts_addresses_and_jwts`
- Verified-by: `test:rust/crates/vela-core/src/diagnostics/mod.rs::service_slugs_keep_legacy_redaction_rules`
- Verified-by: `test:rust/crates/vela-server/src/store_manager.rs::grouping_v1_golden_vectors`
- Verified-by: `test:rust/crates/vela-server/src/store_manager.rs::error_logs_keep_body_and_plain_attributes_on_disk`

### MODIFIED req-e1d002 @ sha256:75c31ca6f5ef: Pre-drop low-cardinality span RED metrics

When `signals.traces.red_metrics.enabled` is true, aggregate valid incoming
OTLP spans asynchronously before `errors_slow` policy drops into
`raw-metrics-v1` CLB2 metrics under canonical synthetic identity
`resource = { "service.name": <service> }` and
`scope = { "name": "vela.span_red", "version": "1" }`. Emit monotonic
`Cumulative` `Sum` (`i64`) `vela_span_calls_total` and `Cumulative` explicit
`Histogram` `vela_span_duration_seconds` with fixed bucket bounds
`[0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0]` seconds,
anchored to collector process start time and flushed on a monotonic bounded
interval (default `15 s`) and graceful shutdown. Restrict labels strictly to
`{service, span_name, kind, status}`; never admit `trace_id`,
`vela.error.group`, `user.id`, raw URLs, or `exception.message` as metric
labels. Count both metric identities (2 series per tuple), reserve overflow
capacity (`span_name = "__other__"` across bounded `(kind, status)` pairs)
before admitting ordinary tuples, enforce per-service (default `2,000`),
global series (`16,000`), global service (`64`, folding excess to
`service = "__other__"`), and accumulator RAM (≤ 4 MiB, including at most one
recent failing `[u8; 16]` `trace_id` exemplar per admitted failing tuple) caps
prior to allocation. Record overflow drops and flush failures in `/stats` and
the raw-metrics loss ledger without altering `/v1/traces` HTTP acknowledgment.

- Verified-by: `test:rust/crates/vela-server/src/red.rs::red_preserves_http_operations_and_folds_raw_urls`
- Verified-by: `test:rust/crates/vela-server/src/red.rs::red_storm_reserves_pairs_and_bounds_services_and_exemplars`
- Verified-by: `test:rust/crates/vela-server/src/red.rs::red_rate_and_histogram_quantile_across_reset`
- Verified-by: `test:rust/crates/vela-server/src/server.rs::red_timer_overflow_ack_and_shutdown_flush`
- Verified-by: `test:rust/crates/vela-server/src/store_manager.rs::red_pre_drop_raw_identity_monotonic_restart_and_fault`

### MODIFIED req-q1p003 @ sha256:b370b5b227b8: App health status, black-box probes, background-job freshness, and perf/release comparison

Provide `vela status` deriving a deterministic `ServiceStatusV1` view
(`healthy | degraded | unhealthy | unknown`) from local or federated signals,
active episodes, probes, and freshness watermarks without requiring a separate
status database. Explicitly distinguish `unknown` from `healthy` and separate
measurement/collector health from application health so a silent or broken
collector never asserts that an application is healthy or down without
evidence.

Extend standalone privilege-separated `vela pull` with bounded black-box
`[[pull.probe]]` targets (`http`, `tcp`, `tls_cert`, `dns`, and
`systemd_unit`) emitting `vela_probe_success`, `vela_probe_duration_seconds`,
and `vela_probe_cert_expiry_seconds` over the existing restricted Unix socket
with strict target, concurrency, timeout, and response-size caps and zero
privileged store access. Support a generic background-job freshness profile
(`last_success_timestamp`, completion/failure counters, schedule lag) for
non-HTTP workloads.

Provide `vela slow top`, `vela slow show <trace_id>`, and `vela compare
--service <svc> --release <A> --against <B>` combining opt-in bounded release
dimensions on pre-drop span RED metrics with error-group release counts.
Explicitly report `comparable: false` with concrete reasons whenever sample
counts, traffic populations, or histogram schemas are insufficient for valid
regression claims.

- Verified-by: `test:rust/crates/vela-cli/tests/query_exec_mcp.rs::status_targets_slow_and_release_comparison`
- Verified-by: `test:rust/crates/vela-cli/tests/query_exec_mcp.rs::raw_job_probe_and_release_populations`
- Verified-by: `test:rust/crates/vela-cli/tests/pull.rs::probe_preflight_bounds_and_examples`
- Verified-by: `test:rust/crates/vela-cli/tests/pull.rs::probes_emit_bounded_socket_gauges_and_timeout`
- Verified-by: `test:rust/crates/vela-cli/tests/pull.rs::failed_probe_reaches_offline_status`
- Verified-by: `test:rust/crates/vela-cli/src/pull/probe.rs::certificate_expiry_reads_utc_and_generalized_time`
- Verified-by: `test:rust/crates/vela-server/src/config.rs::red_release_is_opt_in`
- Verified-by: `test:rust/crates/vela-server/src/red.rs::red_release_is_bounded_and_folds_overflow`
- Verified-by: `test:rust/crates/vela-core/src/protocol.rs::service_status_distinguishes_unknown_from_healthy`

### MODIFIED req-p2s002 @ sha256:b868dce5bb52: Separated read-only Query API and Streamable HTTP MCP

Extend `vela serve` with an opt-in, disabled-by-default `[query_api]` surface
bound to an independent TCP or Unix listener isolated from OTLP ingress
(`:4318`) with separate connection, body-byte, concurrency, and deadline
semaphores so diagnostic bursts never contend with OTLP ingestion (`I5`).
Require explicit bearer-token authentication (`bearer_token_file` or named
`[[query_api.tokens]]` entries mapping each token to a server-bound `tenant_id`,
authorized target scope, and read-only policy bounds) for non-loopback binds
and fail closed on misconfiguration, missing secrets, or unauthorized requests.

Propagate one immutable server-bound authenticated execution context across all
query and MCP paths (including `vela_evidence`, `vela_job` ownership, and
federation target filtering), overriding any client-supplied `tenant_id`:
- `GET /v1/capabilities`: returns `ExecHelloV1` version, supported operations,
  node identity, and enforced budget ceilings.
- `POST /v1/query`: accepts canonical `QueryV1` JSON, enforces `QuotaPolicy`
  and read-only policy limits, and returns canonical `ResultV1` JSON.
- `POST /v1/mcp` (opt-in `enable_mcp`): exposes the strictly read-only 5-tool
  JSON-RPC 2.0 MCP surface (`vela_describe`, `vela_status`, `vela_query`,
  `vela_evidence`, `vela_job`) with identical Compact JSON, discovery byte
  caps, redaction, and `telemetry_untrusted: true` invariants, validating
  `Origin` (including loopback DNS-rebinding checks) and `MCP-Protocol-Version`,
  returning `202 Accepted` for JSON-RPC notifications and `405 Method Not
  Allowed` on `GET /v1/mcp`.

- Verified-by: `test:rust/crates/vela-cli/tests/query_service_hub_relay.rs::listener_preflight_fails_closed`
- Verified-by: `test:rust/crates/vela-cli/tests/query_service_hub_relay.rs::authenticated_http_requires_verified_origin`
- Verified-by: `test:rust/crates/vela-cli/tests/query_service_hub_relay.rs::isolated_query_mcp_hub_and_fenced_relay`

### MODIFIED req-b1c003 @ sha256:b158c3e7936b: Streaming separated `[artifacts_api]`, CLI `vela artifact`, and bounded `vela_evidence` inspection

Expose authenticated artifact operations without touching OTLP `:4318`,
without buffering 64 MiB blobs in RAM, and without expanding Vela's 5-tool MCP
surface:
- **Separated Streaming Authenticated HTTP Listener (`[artifacts_api]`, disabled
  by default)**:
  - Bind to an isolated TCP or Unix listener with independent connection,
    concurrency, `max_blob_bytes` (default `16 MiB`, ceiling `64 MiB`), and
    dedicated transfer `deadline_ms` (default `60_000 ms`, separate from the
    10s query deadline).
  - Require explicit bearer-token authentication for non-loopback binds (fail
    closed on missing secrets/misconfiguration), binding immutable server-side
    `security_domain` (defaulting to token `tenant_id`) and `role`
    (`"artifact_writer" | "artifact_reader" | "artifact_admin"`). Return
    identical `404 Not Found` for nonexistent and cross-domain IDs.
  - Endpoints:
    - `POST /v1/artifacts/blobs`: require positive `Content-Length <=
      max_blob_bytes`, `Content-Type`, and `X-Vela-Content-Sha256` (64-char
      lowercase hex; legacy `X-Clio-Content-Sha256` accepted on transition),
      plus optional `X-Vela-Lease-Ttl-Ms` (legacy `X-Clio-Lease-Ttl-Ms`);
      stream request body directly to a private temp file while computing
      SHA-256 (never buffering in `Full<Bytes>`), verify digest match before
      commit, and return `{ artifact_id, byte_len, media_type,
      lease_expires_ms, deduplicated }` (`409` on denylisted content).
    - `POST /v1/artifacts/manifests`: canonical `ArtifactManifestV1` commit
      (supporting optional `append_rollup: true` mode), returning
      `{ artifact_id, subtree_depth, base_chain_len, resolved_entries,
      lease_expires_ms, deduplicated }`.
    - `GET /v1/artifacts/{artifact_id}`: stream response bytes (never full-blob
      RAM copy) supporting a single bounded HTTP `Range: bytes=start-end`
      header (`206` or `200`; `410 Gone` if tombstoned in caller's domain).
    - `POST /v1/artifacts/{artifact_id}/redact` (`artifact_admin`): return
      `{ redacted: true, access_denied: true, physical_purge: "completed" |
      "pending" }`.
    - `POST /v1/artifacts/refs` and `DELETE /v1/artifacts/refs/{ref_id}`
      (`artifact_writer` / `artifact_admin`): durable ref-ledger root bindings.
    - `POST /v1/artifacts/gc` (`artifact_admin`): execute fail-closed GC and
      pack compaction, returning sweep/reclaim counters.
- **Local CLI (`vela artifact`)**:
  - Provide `vela artifact put`, `manifest`, `get`, `inspect`, `redact`,
    `ref`, and `gc` operating cleanly under `<data_dir>/artifacts-v1/owner.lock`.
- **Bounded `vela_evidence` Artifact Inspection (`vela_query` + `vela_mcp`)**:
  - Extend `vela_evidence` (4th of the strictly 5 read-only MCP tools) to
    accept `artifact_id` + optional `offset` and `max_bytes` (`<= 16 KiB`
    default, `<= 64 KiB` hard cap) strictly when `allow_artifact_evidence:
    true` on `AuthContext`/`ExecPolicy` (default `false`), scoped to
    server-bound `tenant_id == security_domain`. Enforce `max_bytes` against
    the **final serialized MCP response JSON** (accounting for base64/escaping
    overhead) and return deterministic `next_offset`, `byte_len`, `media_type`,
    `truncated`, `redacted`, and `telemetry_untrusted: true`.

- Verified-by: `test:rust/crates/vela-server/src/artifacts.rs::artifact_stream_auth_range_refs_and_redaction`
- Verified-by: `test:rust/crates/vela-cli/tests/query_exec_mcp.rs::artifact_cli_and_final_rpc_preview_budget`

## Verification

- Verified-by: `check:check`
- Verified-by: `check:release-tooling-check`
- Verified-by: `check:check-spec`
- Verified-by: `check:check-edge`
