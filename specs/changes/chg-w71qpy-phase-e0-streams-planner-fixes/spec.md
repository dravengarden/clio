# Phase E0: per-stream config overrides, metric planner & trace plan fixes, idle sealing, mimalloc, and bench-sota honesty

## Goal

Deliver the Phase E0 foundation on top of the simplified Phase C codebase
(`docs/design/sota-storage-query.md`):

1. **Global-default inheritance with per-stream configuration overrides
   (`[[streams]]`)**: allow individual services or service prefixes (e.g.
   `agent-*`, `eval-*`) to inherit global `[storage]` and
   `[signals.{logs,traces,metrics}]` defaults while overriding `max_age`
   (including `"0"` = age-unlimited up to byte cap), `max_bytes`,
   `sync_interval`, `seal_idle`, `traces.mode`, and `traces.slow_threshold_ms`,
   with deterministic selector precedence and strict `vela config check`
   preflight validation.
2. **Fix the 3 measured `just bench-sota` product defects**:
   - **Metric planner admission & WAL narrowing**: narrow WAL frames by time
     range and label selectors (`select_wal`) before checking
     `max_scanned_samples` / `max_decoded_bytes` (including `visit_diagnostic`),
     exclude out-of-range WAL frames from sample counts, and calibrate
     `vela-compute/src/metric/cost.rs` so single-series and aggregated 1-hour
     range queries over 7k series succeed cleanly under default limits.
   - **Full-signal `plan run --data-dir` & `schema --data-dir`**: scan
     `<data_dir>/traces/` alongside `<data_dir>/logs/` (respecting `--signal`
     when given) so trace plans see 100% of stored spans rather than skipping
     `traces/`.
   - **Live idle sealing in `vela serve`**: periodically seal idle open log and
     trace generations (`seal_idle_seconds`, default 60 s) inside
     `StreamManager`'s background maintenance loop without waiting for offline
     `vela maintain`.
3. **Production allocator & honest SOTA benchmark harness**:
   - Use `mimalloc` (MIT, zero proc-macro, `cargo deny` clean) as the global
     allocator on Linux/musl builds in `vela-cli` to eliminate multi-threaded
     musl malloc contention.
   - Harden `bench/sota`: validate every timed query answer outside the timed
     interval (requiring `coverage == complete` and failing on exit 3 or wrong
     answers), and report both steady-state (pre-`maintain`) and post-seal disk
     footprints.

## Delta

### MODIFIED req-b20026 @ sha256:7e51cc5937ab: Strict schema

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

### MODIFIED req-b20028 @ sha256:71de5d7adc60: Storage and signals defaults

Default data directory is `/var/lib/vela`, global maximum 2 GiB and maximum
streams 64. Logs and metrics are enabled by default. Logs retain 72 hours with
512 MiB per-stream cap, 8 MiB segments, one-hour rotation, 60-second idle seal
(`seal_idle = "60s"`, `"0s"` disables), and configurable grouped `sync_interval`
(default `"250ms"` on current LogFs; `"0s"` forces per-batch sync). Metrics
retain seven days with 256 MiB cap. Traces default to `off`, with 1,000 ms slow
threshold, 24-hour age, 128 MiB per-stream cap, 60-second idle seal, 16 KiB
`Diagnostic` payload cap, pending-ancestor LRU defaults of 64,000 entries and
60 s TTL (hard resident ceiling ≤ 4 MiB), optional per-kind slow thresholds,
optional additive `keep_if`, and opt-in `red_metrics` (default `false`, flush
interval `15 s`, per-service series cap default `2,000` with minimum `32`,
global RED series cap `16,000`, global RED service cap `64`, and accumulator
RAM ceiling ≤ 4 MiB). Preflight must reject `red_metrics.enabled = true` when
`signals.metrics.enabled = false` or when neither global `signals.traces.mode`
nor any `[[streams]]` override enables traces, and reject per-service RED caps
below the reserved overflow floor.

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

### MODIFIED req-b20010 @ sha256:37a9e7daf1d6: Trace retention modes

Trace collection defaults to `off` globally and may be overridden per stream
via `[[streams]]` (`traces.mode` and `traces.slow_threshold_ms`) resolved on
canonical `service.name` before trace selection and RED processing. In
`errors_slow`, a span independently qualifies when `status == Error`, it
carries an `exception` event or non-empty `error.type`, it matches an optional
additive CEL `keep_if` predicate, or its duration meets or exceeds the
effective slow threshold (default 1,000 ms with optional per-`SpanKind` or
per-stream overrides). Healthy, fast local-root spans are never retained
unconditionally; a non-qualifying ancestor or local root is retained only when
linked to a qualifying span in the same batch (up to four parent hops) or via a
bounded cross-batch pending-ancestor LRU keyed by `(trace_id, service_hash,
parent_span_id)` (default 64,000 entries, 60 s TTL, hard resident ceiling ≤ 4
MiB covering all cache structures). Honor OTLP `Span.flags` remote-parent bits
(`0x100` / `0x200`) to distinguish known-remote boundaries, known-local
parents, and unknown provenance. Existing `retain_if` narrows admitted spans
after qualification. This bounded selection does not buffer arbitrary full span
trees or retain unrelated siblings. `summary` retains all spans in summary
form; `full` retains all valid spans in full form, subject to storage admission
and retention limits. Cross-service traces traversing mixed trace modes report
partial/unverified `trace_completeness` honestly when any participating stream
uses selective or disabled retention.

- Verified-by: `test:rust/crates/vela-server/src/server.rs::otlp_http_ingests_protobuf_json_gzip_and_metrics_are_readable_offline`
- Verified-by: `test:rust/crates/vela-server/src/ancestors.rs::pending_capacity_expiry_refresh_and_eviction`
- Verified-by: `test:rust/crates/vela-server/src/store_manager.rs::errors_slow_exact_ancestors_boundaries_and_predicates`
- Verified-by: `test:rust/crates/vela-server/src/store_manager.rs::trace_http_retry_commits_ancestors_and_red_once`

### MODIFIED req-c7m9x7 @ sha256:b5ede9ef8916: Bounded memory admission and type-specific overflow policies

Live and offline compute enforce compile-time admission checks and runtime hard
caps on global memory, per-rule state, groups, buckets, key lengths, and
per-record evaluation work so cardinality spikes never exhaust host memory or
block local OTLP ingress:

- Row aggregate dimension overflow folds into an explicit overflow bucket with
  deterministic admission order across parallel scans. `plan run --data-dir`
  and `schema --data-dir` scan both `<data_dir>/logs/` and `<data_dir>/traces/`
  streams (honoring explicit signal filters when supplied) so trace plans cover
  all retained spans.
- `Track` correlation state must never merge distinct correlation keys into an
  overflow bucket; excess keys are rejected or evicted with explicit
  evidence-loss accounting.
- For metric plans narrow candidate WAL frames by time range and exact label
  selectors (`select_wal`) before charging `max_scanned_samples` and
  `max_decoded_bytes` (in both range/instant queries and `visit_diagnostic`),
  exclude out-of-range WAL frames from sample counts, and estimate candidate
  series × inclusive steps per node under `[compute.limits]` before sample
  reads. Include subquery expansion, join output, lookbehind, sample counts and
  working bytes calibrated to actual per-sample memory overhead so single-series
  and aggregated range queries over multi-thousand-series stores admit cleanly
  within default budgets while genuinely unbounded queries still fail closed.
  Reject unknown, overflowing or over-limit bounds with code, span, estimate,
  limit and repair (narrow selector, shorten window or increase step). Bound
  syntax bytes, depth, nodes, regex work, series, samples and steps. Enforce
  actual costs and existing pacing at runtime. Stop with partial coverage and
  `compute_budget_exceeded` on exhaustion. Never fold metric identities.
- Active firing episodes preserve admitted identities under pressure.

- Verified-by: `test:rust/crates/vela-cli/tests/compute.rs::deterministic_bounded_groups`
- Verified-by: `test:rust/crates/vela-cli/tests/compute.rs::shared_multiwindow_and_overflow_preserve_firing`
- Verified-by: `test:rust/crates/vela-cli/tests/compute.rs::track_patterns_virtual_clock_and_isolation`
- Verified-by: `test:rust/crates/vela-promql/tests/operators.rs::cost_dimensions_and_runtime_exhaustion`
- Verified-by: `test:rust/crates/vela-fs/src/raw/tests.rs::metric_admission_precedes_decode_while_owner_is_live`

### MODIFIED req-y4m7c2 @ sha256:6331b67d1bbc: Generation lifecycle

Each stream has `policy.json` and numbered `active-<n>.jsonl` raw
generations (zero-padded generation numbers), with committed-length
sidecars (`.len`). Rotation on size, age or idleness (no record for
`seal_idle_seconds`, default 60, `0` disables, in a generation of at least
64 KiB; only between batches) seals a generation and compression publishes
`seg-<n>.jsonl.zst` and its `.idx.json` sidecar before retiring raw input.
`vela serve`'s `StreamManager` periodically invokes idle sealing on open log
and trace streams in its background maintenance loop so idle active generations
compress without waiting for offline `vela maintain`. Generation identity comes
from filenames rather than trusting the index's file field. Readers select one
representation of a generation, not both. Older layouts remain readable.

- Verified-by: `test:rust/crates/vela-fs/src/tests.rs::records_are_readable_before_and_after_compression_exactly_once`
- Verified-by: `test:rust/crates/vela-fs/src/tests.rs::legacy_layout_stays_readable_and_sidecar_file_field_is_not_trusted`
- Verified-by: `test:rust/crates/vela-fs/src/tests.rs::idle_generations_are_sealed`

## Verification

- Verified-by: `check:check`
- Verified-by: `check:release-tooling-check`
- Verified-by: `manual:Run just bench-sota after Phase E0; confirm metrics range queries return correct answers, trace plan queries match ground truth, idle active JSONL seals before maintain, and timed query answers are verified.`
