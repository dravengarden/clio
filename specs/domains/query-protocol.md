---
type: living
status: current
description: Define bounded queries, federation, service health and release comparisons.
---

# Query protocol and remote execution

### req-q1p001: Canonical QueryV1 and ResultV1 contract

Define a versioned, domain-neutral `QueryV1` request and `ResultV1` response
model in `clio-core` (compiling to both native Rust and `wasm32`) and execute
it via `clio-query`. `QueryV1` uses a typed discriminated operation union
covering `status`, `logs`, `aggregate`, `metrics`, `trace`, `errors.top`,
`errors.show`, `errors.compare`, `slow.top`, `slow.show`, `perf.compare`, and
`episodes`, with explicit target selection, UTC half-open time range
`[from_ms, to_ms)` (explicitly adapting inclusive local `QuerySpec` bounds so
adjacent windows never double-count), explicit `budget` (`deadline_ms`,
`max_targets`, `max_rows`, `max_bytes`, `max_groups`), explicit opt-in
`encoding` (`objects` default, `rows` columnar opt-in — never auto-switched),
and deterministic `query_hash` (SHA-256 over canonical RFC 8785 JCS of the
normalized request).

`ResultV1` emits compact semantic-key-order JSON preserving `false` and `0`,
and carries five orthogonal honesty dimensions: `coverage`
(`complete | unverified | partial | unavailable`), `resolution`
(`l0 | l1 | l2 | mixed`), `as_of_ms` (freshness watermark), `population`, and
`truncated`, plus `scope` (`expected`, `answered`, `missing`, and per-target
`attempts`), `telemetry_untrusted: true`, optional `authority`
(`estimated | metered | authoritative`), and exact `i64` integer preservation
for counters and metering-compatible quantities without implicit float
coercion. Reserve a server-bound `tenant_id` / `QuotaPolicy` admission hook
boundary on the executor without implementing billing logic in Phase 1.

- Verified-by: manual:Verify canonical `QueryV1`/`ResultV1` schema parity, `query_hash` determinism, half-open window boundary adaptation, `i64` fidelity, and `wasm32` compilation in `clio-core` and `clio-query`.

### req-q1p002: Zero-daemon remote exec, target resolver, and deterministic federation merge

Provide `clio exec` speaking a length-delimited or line-framed versioned
`QueryV1` → `ResultV1` protocol over stdin/stdout, with `--hello` capability
negotiation (protocol versions, supported operations, limits, node identity)
and `--policy <file>` read-only enforcement (maximum window, maximum result
bytes, allowed operations, forced redaction, and disallowing untrusted
arbitrary paths or `command` sources) suitable for SSH `authorized_keys`
`ForceCommand` sandboxing.

Provide a declarative `targets.toml` resolver supporting `local`, `unix`, and
`ssh` transports and named target groups, usable via `--target` / `--at`. SSH
transport must always pass `BatchMode=yes`, invoke fixed `clio exec` argv
without ever interpolating user filters, paths, or CEL expressions into a
remote shell, and enforce bounded fan-out concurrency (default 8) and
per-target deadlines. When a target times out or fails, return available
results immediately with `coverage: "partial"`, explicit `missing` / `pending`
targets, and per-target attempt reasons.

Implement deterministic federation merge in `clio-core` (shared between native
and `wasm32`):
- **Logs**: generalize ADR-0004 `discard_max_ts` newest-retained-suffix merge
  ordered by `(timestamp, node_id, stream_id, local_record_id)`.
- **Metrics & Aggregates**: merge algebraic sums/counts/min/max and compatible
  OTel exponential histograms (coarsening to a common scale and reporting
  relative error); never average per-node percentiles or ratios.
- **Errors & Top-K**: merge by versioned `clio.error.group` identity and
  report `[lo, hi]` count bounds and `rank_certain` (or
  `unseen_count_upper_bound`) whenever any leaf omits lower-ranked groups.
- **Traces**: expand from seed target via bounded BFS using peer service hints
  (at most 3 hops and 16 targets), keeping `trace_completeness` orthogonal to
  scan `coverage`.
- **Partition Disjointness**: never sum overlapping populations (such as hub
  summaries and raw edge streams for the same node and window); combine
  coverage conservatively against `scope.expected`.

- Verified-by: manual:Run property-based equivalence tests verifying `merge(partition(data)) == query(data)` when `coverage == complete`, SSH `BatchMode=yes` / `ForceCommand` policy rejection tests, and partial-timeout coverage tests.

### req-q1p003: App health status, black-box probes, background-job freshness, and perf/release comparison

Provide `clio status` deriving a deterministic `ServiceStatusV1` view
(`healthy | degraded | unhealthy | unknown`) from local or federated signals,
active episodes, probes, and freshness watermarks without requiring a separate
status database. Explicitly distinguish `unknown` from `healthy` and separate
measurement/collector health from application health so a silent or broken
collector never asserts that an application is healthy or down without
evidence.

Extend standalone privilege-separated `clio pull` with bounded black-box
`[[pull.probe]]` targets (`http`, `tcp`, `tls_cert`, `dns`, and
`systemd_unit`) emitting `clio_probe_success`, `clio_probe_duration_seconds`,
and `clio_probe_cert_expiry_seconds` over the existing restricted Unix socket
with strict target, concurrency, timeout, and response-size caps and zero
privileged store access. Support a generic background-job freshness profile
(`last_success_timestamp`, completion/failure counters, schedule lag) for
non-HTTP workloads.

Provide `clio slow top`, `clio slow show <trace_id>`, and `clio compare
--service <svc> --release <A> --against <B>` combining opt-in bounded release
dimensions on pre-drop span RED metrics with error-group release counts.
Explicitly report `comparable: false` with concrete reasons whenever sample
counts, traffic populations, or histogram schemas are insufficient for valid
regression claims.

- Verified-by: manual:Verify `ServiceStatusV1` `unknown != healthy` derivation, `[[pull.probe]]` preflight/execution caps, `clio slow top|show`, and `clio compare` insufficient-sample guards.
