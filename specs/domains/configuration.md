---
type: living
status: current
description: Describe strict TOML defaults, preflight and standard OpenTelemetry integration.
---

# Configuration and integration

### req-b20026: Strict schema

Require a machine identifier and accept the `server`, `storage`, `signals`,
`streams`, and `remote` tables in `vela.toml`. Reject unknown fields
throughout. Numeric capacities use integer fields; byte sizes and durations use
parsed strings. Preflight rejects invalid storage, signal, stream-override, or
outbound policies.

Optional `[[streams]]` entries override global defaults per canonical
`service.name` selector (exact service name or single trailing prefix glob such
as `"eval-*"` or `"agent-*"`), with optional `signal` (`"logs" | "traces" |
"metrics"`; omitted matches all signals). Any omitted policy field inherits the
global `[signals.<signal>]` default. Precedence is strictly deterministic:
exact match beats prefix glob, and among prefix globs the longest literal
prefix wins. Preflight rejects duplicate selectors, ambiguous equal-length
globs, malformed patterns, and invalid effective policies (including invalid
`traces.mode` / `red_metrics` combinations), and emits a warning when a
shortened `max_age` would make existing on-disk bytes immediately eligible for
reclamation.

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

### req-b20027: Listener defaults

Absent both listener settings, use loopback TCP at 127.0.0.1:4318. A Unix socket without
explicit TCP address disables the default TCP listener; an empty TCP address explicitly
disables TCP. Require at least one listener, a literal TCP socket address, and explicit
opt-in for a non-loopback bind (which produces a warning). Default request cap is 4 MiB.

Keep the private Unix socket default. For pull, explicitly delegate
socket access to a dedicated ingress group distinct from reader access.
Restrict parent traversal and socket connect to intended identities,
deny untrusted parent writes and verify ownership and modes before
accepting connections. Fail closed without falling back to TCP.

Optional `[server].query_socket` binds a separate local Unix stream socket for
read-only `QueryV1` execution (distinct from OTLP ingest `unix_socket`, and
never replacing the requirement for an ingest listener). Default to private
`0600` (same-UID peers only); optional `[server].query_socket_group` delegates
`0660` read access to a named local group using the same safe-parent,
no-follow staging, and ACL-preserving validation as `unix_socket`, failing
closed without TCP fallback. Optional `[server].query_policy` loads a
read-only `ExecPolicy` TOML validated at preflight (defaulting to a local
single-owner policy bound to `storage.data_dir` and `machine`); optional
`[server].query_max_concurrent` (default 4, range 1..=64) bounds concurrent
in-process query executions independently of OTLP ingest. Preflight rejects
`query_socket` colliding with `unix_socket`, `query_socket_group` set without
`query_socket`, and invalid `query_policy` or concurrency bounds.

- Verified-by: manual:Check pull can connect while a reader-only identity and unrelated peers cannot.
- Verified-by: `test:rust/crates/vela-server/src/config.rs::unix_socket_only_disables_default_tcp_listener`
- Verified-by: `test:rust/crates/vela-server/src/config.rs::non_loopback_http_listen_requires_explicit_opt_in`
- Verified-by: `test:rust/crates/vela-server/src/server.rs::delegated_unix_socket_fails_closed_without_tcp_fallback`
- Verified-by: `test:rust/crates/vela-server/src/server.rs::delegated_unix_socket_validates_acl_inheritance_and_never_widens_mask`
- Verified-by: `test:rust/crates/vela-server/src/server.rs::delegated_unix_socket_rejects_named_parent_traversal_and_stages_privately`

### req-b20028: Storage and signals defaults

Default data directory is `/var/lib/vela`, global maximum 2 GiB and maximum
streams 64. Logs and metrics are enabled by default. Logs retain 72 hours with
512 MiB per-stream cap, 8 MiB segments, one-hour rotation, 60-second idle seal
(`seal_idle = "60s"`, `"0s"` disables), and configurable grouped `sync_interval`
(default `"250ms"` on current LogFs; `"0s"` forces per-batch sync). Metrics
retain seven days with 256 MiB cap and configurable grouped `sync_interval`
(default `"1s"`, `"0s"` forces strict per-batch sync). Traces default to `off`,
with 1,000 ms slow threshold, 24-hour age, 128 MiB per-stream cap, 60-second
idle seal, 16 KiB `Diagnostic` payload cap, pending-ancestor LRU defaults of
64,000 entries and 60 s TTL (hard resident ceiling ≤ 4 MiB), optional per-kind
slow thresholds, optional additive `keep_if`, and opt-in `red_metrics` (default
`false`, flush interval `15 s`, per-service series cap default `2,000` with
minimum `32`, global RED series cap `16,000`, global RED service cap `64`, and
accumulator RAM ceiling ≤ 4 MiB). Preflight must reject `red_metrics.enabled =
true` when `signals.metrics.enabled = false` or when neither global
`signals.traces.mode` nor any `[[streams]]` override enables traces, and reject
per-service RED caps below the reserved overflow floor.

Each `[[streams]]` override may override `max_age` (including `"0"` for
age-unlimited retention bounded by byte caps), `max_bytes`, `sync_interval`,
`seal_idle`, `traces.mode` (`off | errors_slow | summary | full`), and
`traces.slow_threshold_ms` while inheriting every omitted field from global
defaults. Policy resolution happens per canonical `service.name` before trace
selection, RED processing, and stream opening.

Include raw WAL, blocks, indexes, loss metadata and compaction headroom in
metric and global byte limits. Validate finite positive caps for active
series, unique labels, resident bytes, overlap chunks and late window plus a
block width of 1–2 hours. Reject inconsistent budgets. Require explicit sizing
for 30 days. Surface early eviction as a gap.

- Verified-by: `test:rust/crates/vela-server/src/config.rs::raw_budgets_and_retention_preflight`
- Verified-by: `test:rust/crates/vela-fs/src/raw/tests.rs::byte_eviction_preserves_proof_and_records_gap`
- Verified-by: `test:rust/crates/vela-server/src/config.rs::diagnostic_and_red_preflight`

### req-b20029: Remote table defaults and validation

Remote sinks are opt-in via `[[remote.webhook]]` until Phase D moves
notification delivery to `vela uplink`. Names must be unique. Webhook defaults
to fatal, `vela.episode_key`, 4 KiB payload, 30 events/hour, five-minute
cooldown and queue capacity 128. Require valid endpoints, explicit severity
floor, and signing secret files. Reject removed `[[remote.otlp]]` and
`[[remote.command]]` sections via strict schema validation.

- Verified-by: `test:rust/crates/vela-server/src/config.rs::rejects_invalid_log_policy_and_unsupported_remote_options`
- Verified-by: `test:rust/crates/vela-server/src/config.rs::rejects_unknown_fields_and_missing_remote_allowlist`

### req-b20030: Preflight and startup

`vela config check --file` validates TOML, listeners, writable storage and
socket parents, sizes, durations, remote settings and secret files (reading
`VELA_CONFIG` when `--file` is omitted; `CLIO_CONFIG` is retired). JSON
reports carry ok and diagnostics; warnings do not by themselves fail preflight,
errors exit 1. Startup uses the validated config and secret contents from the
same load. Diagnostics must not expose supplied secrets, invalid endpoint
credentials or raw invalid config values.

- Verified-by: `test:rust/crates/vela-server/src/config.rs::valid_config_with_secret_passes_preflight`
- Verified-by: `test:rust/crates/vela-server/src/config.rs::round16_config_errors_never_leak_values_or_listen_secrets`

### req-b20031: Integration contract

Applications use official OpenTelemetry SDKs or standard OTLP/HTTP, not
proprietary Vela SDKs or ingest child processes (`vela ingest` is retired). Use
`OTEL_SERVICE_NAME`, `OTEL_EXPORTER_OTLP_ENDPOINT`, and
`OTEL_EXPORTER_OTLP_PROTOCOL` for SDK integration. Maintain `examples/vela.toml`,
language recipes (`examples/rust`, `examples/go`, `examples/python`,
`examples/typescript`), `examples/targets.toml`, `examples/pull-probes.toml`,
`examples/burn-rate-rule.toml`, and `skills/vela/SKILL.md` against the shipped
CLI, stdio MCP surface (`vela mcp --stdio`), and OpenAPI contract. The skill
directs callers to validate configuration, prefer bounded status/incident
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
Use `targets.toml` for named targets (`local`, `unix://`, `ssh://`) and groups.

- Verified-by: `check:check-spec`
- Verified-by: `test:rust/crates/vela-cli/tests/pull.rs::probe_preflight_bounds_and_examples`
- Verified-by: `test:rust/crates/vela-cli/tests/query_exec_mcp.rs::status_targets_slow_and_release_comparison`
- Verified-by: `test:rust/crates/vela-cli/tests/query_exec_mcp.rs::mcp_stdio_read_only_bounded_session`

### req-rm5h9d: Process resource limits

Accept an optional `[limits]` table with the fields `max_threads`,
`max_memory_bytes`, `max_connections`, `max_ingest_bytes_per_sec`,
`max_write_bytes_per_sec`, `background_bytes_per_sec` and
`background_cpu_ratio`. Keep the previous behavior for an absent field. Preflight
rejects a value that could never accept the largest allowed request.

Enforce a limit before doing the work. Refuse ingest with a retryable status and
`Retry-After`, never by accepting and dropping records. Decide for the whole
request before its first visible write, and never answer with a retryable status
after one. Reserve threads and memory for writers, sync and reclamation, so that
a request waiting for them cannot block them. Background work yields
before ingest is refused. Space reclamation is never delayed by these limits.

Count requests in flight, queued records, caches and resident indexes toward
`max_memory_bytes`, and state that it is not a process ceiling. Report every
limit, its current use and how often it was reached via `/stats` and
`vela exec --hello`.

- Verified-by: `test:rust/crates/vela-server/src/limits.rs::ingest_rate_refuses_whole_requests`
- Verified-by: `test:rust/crates/vela-server/src/limits.rs::write_rate_refuses_whole_requests`
- Verified-by: `test:rust/crates/vela-server/src/limits.rs::a_sender_gets_the_refusal_and_not_a_reset`
- Verified-by: `test:rust/crates/vela-server/src/limits.rs::memory_is_counted_and_refused`
- Verified-by: `test:rust/crates/vela-server/src/limits.rs::connections_over_the_limit_are_closed`
- Verified-by: `test:rust/crates/vela-server/src/limits.rs::one_thread_still_serves_everything`
- Verified-by: `test:rust/crates/vela-server/src/limits.rs::background_work_yields_before_ingest_is_refused`
- Verified-by: `test:rust/crates/vela-server/src/limits.rs::an_estimate_is_replaced_by_what_was_written`
- Verified-by: `test:rust/crates/vela-server/src/limits.rs::absent_fields_change_nothing_and_wrong_ones_are_named`
- Verified-by: `test:rust/crates/vela-fs/src/tests.rs::space_is_reclaimed_while_compression_waits`

### req-rq2j6k: Limits for every stored-data query

Every command that scans stored logs, spans or metrics (including `vela exec`
and `vela mcp --stdio`) accepts the same thread, CPU, read rate, memory and
time options as compute commands. Interactive commands default to at most 4
threads without a rate limit. Reaching the time limit returns `partial` with a
reason. The number of threads never changes a result.

- Verified-by: `test:rust/crates/vela-cli/tests/limits.rs::every_command_takes_limits_and_says_when_time_is_up`
- Verified-by: `test:rust/crates/vela-cli/tests/blocks.rs::answers_do_not_depend_on_the_block_index`
- Verified-by: `test:rust/crates/vela-fs/src/scan.rs::a_time_limit_is_a_gap_and_not_damage`
- Verified-by: `test:rust/crates/vela-fs/src/scan.rs::parts_of_an_active_file_add_up_to_it`
