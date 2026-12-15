# Domain-isolated Artifact CAS, persistent tree manifests, pack storage, Assertion-aware GC, and optional R2 pass-through

## Context

Stages A (`chg-m6ea3g`) and B0 (`chg-v703tw`) established Clio's immutable
`OriginId` record identities, canonical projected `OperationV1::Records`,
running-span lifecycle states, privilege-separated `clio-meta`, and durable
bitemporal `assertions-v1/` storage (with `required_gc_features` and
`evidence_refs` slots prepared for future garbage collection roots).

Long-running multi-step workflows (such as iterative tool-calling sessions,
build/test transcripts, or multi-turn prompts) routinely emit megabytes of
largely overlapping structured payloads across consecutive turns. Storing full
payloads inline inside streaming `LogFs` records causes $O(N^2)$ disk and wire
amplification, blows query byte budgets, and conflicts with `LogFs`
pre-persistence scrubbing rules. Conversely, a naive global content-addressed
store (CAS) introduces three well-known hazards:

1. **Cross-tenant hash oracle, scrubbing conflict & offline digest guessing**:
   Global deduplication lets one tenant probe whether another tenant uploaded
   known content; running pre-persistence scrubbing on CAS blobs mutates their
   content digest; and storing or publishing unkeyed SHA-256 digests lets
   attackers guess low-entropy redacted content from logs or database backups.
2. **Flat manifest $O(N^2)$ metadata, manifest rewrite blowup & inode
   amplification**: Rewriting flat reference lists or rewriting the entire
   domain index on every upload produces $O(N^2)$ writes, while storing every
   small message as an individual file causes inode and `fsync` amplification.
3. **Unsafe garbage collection**: Sweeping unreferenced blobs without fencing
   against concurrent `assertions-v1/` commits, without preserving retained
   retracted assertions (still queryable via `as_of_recorded_ns`), or without
   verifying assertion block checksums risks permanently deleting referenced
   evidence.

Stage B1 introduces an opt-in, strictly domain-neutral, zero-overhead-when-off
`Artifact` CAS data plane tailored specifically for large immutable payloads:

- **Domain-Isolated CAS with Keyed `artifact_id` & Keyed Denylist
  (`clio-core::artifact`, `clio-fs::artifacts`)**: Partitions storage
  physically and logically per `security_domain` under
  `<data_dir>/artifacts-v1/domains/<domain_hash>/` with a persistent random
  256-bit `domain_key` (mode `0600`, fingerprint-checked on open; live key
  rotation explicitly out of scope for Stage B1). Public handles use
  `artifact_id = "art_" + hex(HMAC-SHA256(domain_key, kind ||
  content_sha256))`, and redaction denylists store ONLY keyed
  `deny_tag = hex(HMAC-SHA256(domain_key, "deny\0" || content_sha256))` while
  clearing raw `content_sha256` from redacted metadata.
- **WAL + Compacted Index Segments, Bounded Auto-Rollup Tree Manifests & Zstd
  Pack Files**: `CURRENT` points to a small manifest (`<= 4 MiB`), while
  index/lease/ref/tombstone updates append to a bounded WAL (`wal-<gen>.log`)
  and compact into immutable sorted zstd index segments (`idx-<gen>.zst`),
  preventing $O(N^2)$ manifest rewrites. `ArtifactManifestV1` separates
  `subtree_depth <= 8` from `base_chain_len <= 8` with a deterministic rollup
  algorithm that folds 8-link chains into balanced `subtree_ref` nodes (proven
  to 256+ consecutive turns), always validating `entry_count` from stored child
  metadata. Blobs `<= 1 MiB` pack into zstd pack files (`<= 64 MiB`), with
  reserved compaction headroom so physical redaction purges succeed even when
  normal admission is full.
- **Race-Free, Fail-Closed Root-Ledger + Assertion-Aware GC**: Freezes
  `gc_now` **before** opening `assertions-v1/`, checks leases strictly against
  `gc_now`, counts ALL retained `Set` rows (including retracted/forked rows),
  checksum-verifies every scanned assertion block, records `assertions_seen` in
  the domain manifest so a disappeared/unmounted `assertions-v1/` fails closed,
  and requires telemetry / cross-host callers to register `ref_ledger` entries.
- **Streaming `[artifacts_api]`, CLI `clio artifact`, Bounded `clio_evidence`,
  and Default-Off Cloudflare R2 Pass-Through**: Streams native uploads to a
  private temp file (hashing SHA-256 on the fly against required
  `X-Clio-Content-Sha256`) and streams downloads without RAM buffering; keeps
  MCP strictly at **5 read-only tools** (extending `clio_evidence` with
  default-closed `allow_artifact_evidence`, final-response `max_bytes`, and
  `next_offset`, while Edge MCP returns explicit `unsupported_on_edge`); and
  adds default-off Edge R2 pass-through (`0002_artifacts.sql`) with cumulative
  per-domain CAS quotas, transactional publish-time tombstone rechecks, zero
  changes to existing `cost_windows` columns, and pending/retire-only sweeper
  cleanup.

## Options & Trade-offs

### Option A: Store large payloads in `LogFs` or a global unkeyed SHA-256 CAS

- *Pros*: Simpler layout.
- *Cons*: `LogFs` suffers $O(N^2)$ context blowup and 72h retention mismatch;
  global unkeyed CAS creates cross-tenant hash oracles and leaks unkeyed
  digests of redacted low-entropy secrets.

### Option B: Add Content-Defined Chunking (CDC) and a dedicated 6th MCP tool

- *Pros*: Sub-message deduplication and dedicated MCP endpoint.
- *Cons*: CDC adds substantial framing and reassembly complexity when
  message-granularity manifests + zstd pack compression already capture the
  dominant deduplication ratio; adding a 6th MCP tool breaks Clio's strict
  5-tool read-only MCP contract (`req-m1p001`).

### Option C: Domain-isolated keyed CAS (WAL + compacted index) + deterministic rollup tree manifests + zstd packs + fail-closed Assertion-aware GC + optional R2 pass-through (Recommended)

- *Pros*: Selects the optimal storage strategy for large immutable payloads
  (orthogonal to `LogFs` and `assertions-v1/`); eliminates $O(N^2)$ manifest
  rewrites, $O(N^2)$ turn chains, and inode explosions; eliminates cross-tenant
  hash oracles and offline redacted-secret guessing; prevents GC races with
  concurrent assertion commits; preserves existing Edge `cost_windows` schema
  untouched; keeps Clio's 14-crate workspace and 5-tool read-only MCP intact;
  and incurs zero overhead and zero Cloudflare cost when disabled.
- *Cons*: Requires per-domain secret key persistence (`domain_key`), explicit
  `X-Clio-Content-Sha256` on blob uploads, and reserved compaction headroom for
  guaranteed physical redaction purges.

## Decision & Invariants

Stage B1 upholds all prior Clio invariants (`I1`–`I7`, `FWD-01`–`FWD-08`, and
Stage A/B0 invariants) and establishes the following Stage B1 contracts:

1. **Strict Opt-In & Independent Byte Budget with Compaction Headroom**: When
   `[artifacts_api]` and `artifacts-v1/` are disabled/absent, Clio allocates
   zero files, locks, RAM, sockets, or Cloudflare D1/R2/DO operations. When
   enabled, `artifacts.max_bytes` (defaults: `tiny` 256 MiB / `standard` 4 GiB
   / `generous` 32 GiB) is strictly independent of `LogFs`
   `storage.global_max_bytes` and `assertions.max_bytes`, and reserves
   dedicated compaction headroom (`>= max_pack_bytes`, default `64 MiB`,
   outside normal upload admission) so physical redaction purges never stall on
   a full store.
2. **Explicit Opaque Non-Scrubbed Boundary & Streaming Authenticated Ingress**:
   Artifact writes and reads NEVER occur on unauthenticated OTLP `:4318`. They
   require the isolated, authenticated `[artifacts_api]` listener (or local
   CLI) binding `security_domain` strictly from server-side token config.
   Native blob uploads stream chunk-by-chunk into private temp files verifying
   required `X-Clio-Content-Sha256` on the fly (never buffering full 64 MiB
   blobs in `Full<Bytes>`), and downloads stream with dedicated transfer
   deadlines. Stored blobs are explicitly **opaque and not scrubbed** by Clio.
3. **Zero Cross-Domain Hash Oracle, Keyed Denylist & Fail-Closed Key Integrity**:
   Each `security_domain` has its own physical directory and persistent 256-bit
   `domain_key` (mode `0600`) verified against `domain_key_fingerprint =
   HMAC-SHA256(domain_key, "key-fingerprint\0")` stored in the domain manifest
   (and in Edge D1 `artifact_domains`). Missing, corrupt, or mismatched keys
   fail closed (refusing store open / HTTP `503 artifact_key_mismatch`); live
   key rotation is explicitly unsupported in Stage B1. Both public
   `artifact_id` handles and redaction denylist entries (`deny_tag =
   HMAC-SHA256(domain_key, "deny\0" || content_sha256)`) are HMAC-keyed, and
   redaction removes raw `content_sha256` from index/pending/pack metadata.
   Unauthorized/cross-domain/missing lookups all return identical `404 Not
   Found`.
4. **Race-Free, Fail-Closed Root-Safe Garbage Collection**:
   - Callers referencing artifacts from `LogFs` records or cross-host
     assertions MUST register durable `ref_ledger` entries in the artifact's
     owning store with TTL >= caller retention (`LogFs` is never decompressed
     during GC).
   - Native GC freezes `gc_now` **before** opening `assertions-v1/`, evaluates
     all upload leases against `gc_now`, treats **all retained `Set` rows** in
     `assertions-v1/` (including retracted or forked rows) as roots, and
     checksum-verifies every scanned assertion block—aborting on any checksum
     or decode error.
   - Domain manifests record `required_gc_features`, `root_namespaces`
     (`["ref_ledger", "assertions"]`), and `assertions_seen: bool`. Unknown
     features/namespaces, unreadable `assertions-v1/`, or a disappeared
     `assertions-v1/` after `assertions_seen == true` MUST fail closed and
     refuse to sweep.
5. **Durable Physical Redaction & Transactional Edge Re-Check**:
   Redacting an artifact commits a durable tombstone, keyed `deny_tag`, and
   `purge_pending: true` flag (resumed automatically on startup/GC), clears raw
   `content_sha256` from redacted metadata, unlinks standalone objects
   immediately, rewrites affected pack files using reserved headroom, and
   returns `{ redacted: true, access_denied: true, physical_purge: "completed"
   | "pending" }`. On Edge, blob publication re-checks the keyed denylist
   inside the **same D1 transaction** that inserts `artifact_objects` (retiring
   any concurrently redacted R2 incarnation).
6. **Lightweight Telemetry Wire & Strictly 5-Tool MCP**: `QueryV1` records,
   traces, assertions, and `BatchEnvelopeV1` carry only lightweight
   `ArtifactRef` descriptors (`artifact_id`, `kind`, `media_type`, `byte_len`),
   never bulk blob bytes. Bounded AI-first inspection uses the existing 4th MCP
   tool `clio_evidence` (strictly 5 read-only MCP tools total), gated by
   default-closed `allow_artifact_evidence: false`, enforcing `max_bytes`
   against the **final serialized MCP response JSON** (`<= 64 KiB` ceiling) and
   returning `next_offset`. Edge MCP explicitly rejects `artifact_id` with
   `unsupported_on_edge` rather than falling back to logs.
7. **Zero-Schema-Break Edge R2 Pass-Through (`FWD-01`) & Cumulative Quotas**:
   Edge artifact storage is disabled by default (`ARTIFACTS_ENABLED=false`) and
   **never alters** existing `cost_windows` columns or `CostGuard` keys (reusing
   existing `r2_stored_bytes` / `r2_write_ops` / `d1_write_ops` for daily rate
   limits while enforcing cumulative per-domain `stored_bytes` & `object_count`
   via CAS in `0002_artifacts.sql` across pending, published, and retiring
   incarnations). Stage B1 Edge `scheduled()` sweeper cleans **only** expired
   `artifact_pending_uploads` and `artifact_retire_queue` (deferring Edge
   unreferenced-object GC so remote host assertions are never broken).

## Migration / Compatibility

- **Zero Impact on Existing Deployments**: Deployments not enabling
  `[artifacts_api]` or `ARTIFACTS_ENABLED=true` see zero new directories,
  listeners, `cost_windows` schema changes, D1 queries, or runtime overhead.
- **Additive D1 Migration (`edge/cloudflare/migrations/0002_artifacts.sql`)**:
  Introduces `artifact_domains`, `artifact_domain_quotas`, `artifact_objects`,
  `artifact_manifests`, `artifact_pending_uploads`, `artifact_refs`,
  `artifact_tombstones`, and `artifact_retire_queue` tables accessed strictly
  when `ARTIFACTS_ENABLED=true`.
- **Stage B0 `assertions-v1/` Interoperability**: Stage B1 GC reads existing
  Stage B0 `assertions-v1/` stores lock-free via `CURRENT` snapshots with full
  block checksum verification without migrating Stage B0 data.
- **MCP Policy Default-Closed**: `allow_artifact_evidence` defaults to `false`
  on `ExecPolicy` and `AuthContext`.

## Delta

### MODIFIED req-m1p001 @ sha256:a51abcbac683: Read-only 5-tool Clio MCP server

Provide `clio mcp --stdio` backed by the `clio-mcp` crate calling `clio-query`
in-process (never spawning CLI subprocesses). Expose exactly five strictly
read-only MCP tools with zero mutating, administrative, or shell-execution
capabilities:
1. `clio_describe`: progressive discovery returning a `<= 1 KiB` root catalog
   (available operations, authorized targets, defaults) or a `<= 1.5 KiB`
   compact TypeScript type stub plus limits/facets for a requested topic or
   operation. Invalid arguments on other tools return a concise error with the
   matching compact stub for one-turn self-correction.
2. `clio_status`: bounded entry-point health overview (`<= 4 KiB` default)
   returning per-service state, RED snapshot, open episodes, and freshness.
3. `clio_query`: canonical read-only execution of `QueryV1` across local or
   authorized remote targets with explicit opt-in `encoding: "rows"`.
4. `clio_evidence`: authorized drill-down by `EvidenceRef`, `episode_key`,
   `error_group`, `trace_id`, or policy-enabled `artifact_id` (requiring
   explicit `allow_artifact_evidence: true`, scoped strictly to server-bound
   `tenant_id`, enforcing `max_bytes` against final serialized response JSON
   with `offset`/`next_offset`; Edge MCP returns explicit `unsupported_on_edge`
   rather than falling back to logs) returning a deterministic bounded incident
   packet or bounded artifact preview (`<= 8–16 KiB` default, hard ceiling
   `64 KiB`, `summary` vs `diagnostic` views; `full` requires explicit policy
   opt-in).
5. `clio_job`: status retrieval or caller-owned cancellation for asynchronous
   or partial-continuation diagnostic handles.

Enforce Compact JSON (no indentation, semantic key order, preserving `false`
and `0`, explicit `"[redacted]"` for redacted projected fields, no duplicate
`structuredContent` + JSON `text` payloads, no TOON/TRON), escape control
characters and bound untrusted string fields, mark every telemetry response
with `telemetry_untrusted: true`, construct follow-up handles exclusively from
typed identifiers, and enforce effective permissions as
`caller ∩ coordinator ∩ target policy ∩ budget`.

- Verified-by: `test:rust/crates/clio-cli/tests/query_exec_mcp.rs::mcp_stdio_read_only_bounded_session`
- Verified-by: `test:rust/crates/clio-mcp/src/lib.rs::mcp_exposes_five_readonly_tools_and_enforces_discovery_size_caps`
- Verified-by: `test:rust/crates/clio-mcp/src/lib.rs::mcp_query_evidence_and_columnar_rows_scrub_and_bound_outputs`
- Verified-by: `manual:Automated clio_evidence policy-gated artifact_id bounded preview (final serialized byte cap + next_offset), Edge unsupported_on_edge rejection, tenant isolation, and 5-tool invariant tests to be anchored in clio-mcp, clio-cli, and edge/cloudflare during implementation.`

### ADDED req-b1c001: Domain-isolated Artifact CAS (WAL + compacted index), deterministic rollup tree manifests, pack storage, and keyed physical redaction

Define the domain-neutral `ArtifactRef` and `ArtifactManifestV1` models in
`clio-core` (native + `wasm32`, JSON Schema 2020-12 in
`contracts/artifact-v1.json`) and an opt-in single-owner store under
`<data_dir>/artifacts-v1/` in `clio-fs`:
- **Domain Isolation, Keyed `artifact_id` & Key Integrity**:
  - Guard the store root with one store-level `owner.lock` for independent
    `artifacts.max_bytes` accounting (separate from `LogFs` and
    `assertions-v1/`), reserving compaction headroom (`>= max_pack_bytes`,
    default `64 MiB`) outside normal admission.
  - Partition each `security_domain` into `domains/<sha256(security_domain)>/`
    with a persistent mode-`0600` random 32-byte `domain_key` and manifest
    `domain_key_fingerprint = hex(HMAC-SHA256(domain_key, "key-fingerprint\0"))`.
    If `CURRENT` exists and `domain_key` is missing, corrupt, or fails
    fingerprint verification, fail closed and refuse to open the store (Stage
    B1 explicitly does not support live key rotation).
  - Derive every public identifier deterministically within its domain as
    `artifact_id = "art_" + hex(HMAC-SHA256(domain_key, kind_tag ||
    content_sha256))` (64 hex chars after `art_`), eliminating cross-domain
    deduplication and existence oracles. Blobs are explicitly **opaque and
    non-scrubbed**.
- **Bounded WAL + Compacted Index Segments (No $O(N^2)$ Manifest Rewrites)**:
  - `CURRENT` authenticates one small immutable `manifest-<generation>`
    (`<= 4 MiB`) pointing to immutable compacted sorted zstd index segments
    (`idx-<gen>.zst`) plus a bounded active WAL (`wal-<gen>.log`, capped at
    `max_wal_bytes`, default `16 MiB`, auto-compacted when full) recording
    object index entries, lease extensions, ref-ledger updates, and tombstones.
    Enforce configurable per-domain `max_objects` ceiling (default `1_000_000`).
- **Deterministic Auto-Rollup Tree Manifest (`ArtifactManifestV1`)**:
  - Canonical RFC 8785 JCS JSON node carrying `v: 1`, `kind: "manifest"`,
    optional `base` (`artifact_id` of an existing same-domain manifest), and
    `entries` (`<= 64` entries per node: `blob_ref`, `subtree_ref`, or `inline`
    `<= 4 KiB` decoded).
  - Separate `subtree_depth <= 8` (max `subtree_ref` nesting) from
    `base_chain_len <= 8` (consecutive `base` links), and provide a
    deterministic balanced rollup/path-copy algorithm (`clio-core` helper +
    server `append_rollup` commit mode) that folds full 8-link chains into
    balanced `subtree_ref` nodes so sessions exceeding 256 consecutive turns
    maintain $O(1)$ amortized metadata writes and `resolved_entries <= 16,384`.
  - Verify on commit that every referenced ID exists in the same domain, is not
    tombstoned, and that every `subtree_ref.entry_count` matches the stored
    child manifest's authoritative `resolved_entries` (never trusting caller
    counts); acyclic by construction.
- **Pack Files & Large Object Storage**:
  - Store uploaded blobs `<= 1 MiB` inside append-only zstd-compressed pack
    files (`pack-<gen>.clio-pack`, rotating at `64 MiB`); store blobs `> 1 MiB`
    (up to configurable `max_blob_bytes`, default `16 MiB`, ceiling `64 MiB`)
    as standalone SHA-256-verified files. Require `X-Clio-Content-Sha256` on
    blob uploads, verify exact digest before commit, and commit durably
    (`data/pack -> fsync -> wal/manifest -> fsync -> CURRENT rename -> dir
    fsync`) before ack.
- **Keyed Denylist & Resumable Physical Redaction**:
  - Redacting `artifact_id` durably commits a tombstone, keyed
    `deny_tag = hex(HMAC-SHA256(domain_key, "deny\0" || content_sha256))`, and
    `purge_pending: true`, scrubs raw `content_sha256` from redacted index,
    pending, and pack metadata, unlinks standalone object files immediately,
    rewrites affected pack files using reserved compaction headroom (resuming
    any `purge_pending` entries on startup/GC), returns `410 Gone` to the
    owning domain (`404` to others), and rejects denylisted re-uploads with
    `409 artifact_redacted_denylisted`.

- Verified-by: `manual:Automated keyed artifact_id + key-fingerprint fail-closed, WAL + compacted index segments, 256-turn deterministic rollup manifest + server-verified entry_count, pack/large-object fsync-before-ack, and keyed deny_tag + resumable physical purge under full-store headroom tests to be anchored in clio-core and clio-fs during implementation.`

### ADDED req-b1c002: Race-free, fail-closed root-ledger and Assertion-aware Artifact GC

Implement conservative, fail-closed garbage collection and pack compaction in
`clio-fs::artifacts`:
- Persist `required_gc_features` (empty in Stage B1), `root_namespaces`
  (`["ref_ledger", "assertions"]`), and `assertions_seen: bool` in every domain
  manifest. Refuse to sweep (`refused_unknown_gc_feature`) if an unknown
  required feature or root namespace is encountered.
- Document and enforce that `LogFs` records and cross-host assertions are not
  GC roots; callers referencing artifacts from telemetry or remote hosts MUST
  register durable `ref_ledger` entries in the owning artifact store with
  `expires_ms` at least covering caller retention.
- Eliminate GC vs assertion commit races:
  1. Freeze `gc_now` **before** opening `<data_dir>/assertions-v1/`.
  2. Evaluate all upload leases (`default 300_000 ms`, clamped `[10_000 ms,
     86_400_000 ms]`, extended on duplicate upload) strictly against `gc_now`
     (`lease_expires_ms > gc_now`).
  3. Open `<data_dir>/assertions-v1/` lock-free via `CURRENT`: if
     `assertions_seen == true` and `<data_dir>/assertions-v1/` is missing or
     unmounted, fail closed and refuse to sweep. Otherwise, if present, mark
     `assertions_seen = true`, iterate and **checksum-verify every scanned
     assertion block and WAL frame** (aborting GC immediately on any checksum
     or decode error or unknown `required_gc_features`), and collect every
     valid `artifact_id` from `evidence_refs` across **all retained `Set`
     rows** (including retracted or forked rows) belonging to `tenant_id ==
     security_domain`.
  4. Union with active `ref_ledger` entries (`<= 100,000` active refs per
     domain) and compute transitive reachability across all reachable
     `ArtifactManifestV1` `base`, `blob_ref`, and `subtree_ref` children.
- Sweep only unreachable objects whose leases expired before `gc_now`; retain
  all tombstones and keyed `deny_tag` entries across GC; compact packs with
  `>= 25%` dead bytes or any `purge_pending` redacted entry using reserved
  compaction headroom and unlink retired packs only after `CURRENT` swap +
  `dir fsync`.

- Verified-by: `manual:Automated gc_now-before-snapshot race test, retained-retracted Set root preservation, full assertion block checksum verification, assertions_seen missing-dir fail-closed, unknown GC feature refusal, ref-ledger + transitive closure, and purge_pending pack compaction tests to be anchored in clio-fs during implementation.`

### ADDED req-b1c003: Streaming separated `[artifacts_api]`, CLI `clio artifact`, and bounded `clio_evidence` inspection

Expose authenticated artifact operations without touching OTLP `:4318`,
without buffering 64 MiB blobs in RAM, and without expanding Clio's 5-tool MCP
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
      max_blob_bytes`, `Content-Type`, and `X-Clio-Content-Sha256` (64-char
      lowercase hex), plus optional `X-Clio-Lease-Ttl-Ms`; stream request body
      directly to a private temp file while computing SHA-256 (never buffering
      in `Full<Bytes>`), verify digest match before commit, and return
      `{ artifact_id, byte_len, media_type, lease_expires_ms, deduplicated }`
      (`409` on denylisted content).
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
- **Local CLI (`clio artifact`)**:
  - Provide `clio artifact put`, `manifest`, `get`, `inspect`, `redact`,
    `ref`, and `gc` operating cleanly under `<data_dir>/artifacts-v1/owner.lock`.
- **Bounded `clio_evidence` Artifact Inspection (`clio-query` + `clio-mcp`)**:
  - Extend `clio_evidence` (4th of the strictly 5 read-only MCP tools) to
    accept `artifact_id` + optional `offset` and `max_bytes` (`<= 16 KiB`
    default, `<= 64 KiB` hard cap) strictly when `allow_artifact_evidence:
    true` on `AuthContext`/`ExecPolicy` (default `false`), scoped to
    server-bound `tenant_id == security_domain`. Enforce `max_bytes` against
    the **final serialized MCP response JSON** (accounting for base64/escaping
    overhead) and return deterministic `next_offset`, `byte_len`, `media_type`,
    `truncated`, `redacted`, and `telemetry_untrusted: true`.

- Verified-by: `manual:Automated streaming [artifacts_api] temp-file hash upload + streaming Range download, auth/uniform-404 isolation, redact physical_purge status, ref-ledger, GC endpoint, CLI clio artifact, and clio_evidence final-JSON byte-cap + next_offset tests to be anchored in clio-server, clio-query, clio-mcp, and clio-cli during implementation.`

### ADDED req-b1c004: Opt-in Cloudflare Edge R2 Artifact pass-through, cumulative quotas, and zero-break CostGuard

Provide an opt-in, default-off (`ARTIFACTS_ENABLED=false`) Cloudflare Worker
+ R2 + D1 artifact storage path inside `edge/cloudflare/` strictly preserving
`FWD-01` (zero Worker JS blob buffering), `FWD-08` (`CostGuard`), and zero
schema impact on existing deployments:
- When `ARTIFACTS_ENABLED` is unset or `false`, execute zero queries against
  `0002_artifacts.sql` tables, do **not** alter existing `cost_windows` columns
  or `CostGuard` keys (preserving existing `/v1/usage/reconcile` and all
  non-artifact routes intact), return `404` / `artifacts_v1: false` in
  `/v1/capabilities`, and reject `artifact_id` in Edge `clio_evidence` with
  explicit `unsupported_on_edge`.
- When enabled (`ARTIFACTS_ENABLED=true`, additive migration
  `edge/cloudflare/migrations/0002_artifacts.sql`, dedicated `artifact_writer`
  / `artifact_reader` / `artifact_admin` tokens, and `ARTIFACT_MASTER_KEY`
  deriving per-domain HMAC keys via WebCrypto with persisted fingerprint in
  `artifact_domains` failing closed with `503 artifact_key_mismatch` on key
  drift):
  - Reuse existing `CostGuard` daily metrics (`r2_stored_bytes`,
    `r2_write_ops`, `d1_write_ops`) without changing `cost_windows` columns,
    and enforce **cumulative per-domain storage and object quotas** in
    `artifact_domain_quotas` via version-CAS covering pending, published, and
    retiring incarnations (releasing quota only after confirmed R2 delete).
  - `POST /v1/artifacts/blobs`: require positive `Content-Length <=
    max_blob_bytes` and `X-Clio-Content-Sha256` (64-char lowercase hex),
    compute keyed `deny_tag`, reject denylisted digests (`409`), reserve
    cumulative domain quota + `CostGuard` + unique `upload_id` in
    `artifact_pending_uploads`, stream `request.body` natively to R2 key
    `artifacts/<domain_hash>/<upload_id>` with storage-engine `sha256` and
    exact length verification, and in one atomic D1 transaction re-check
    `artifact_tombstones` (failing `409` + enqueueing R2 retire if concurrently
    redacted) before publishing `artifact_objects` (never storing unkeyed
    `content_sha256` in tombstones or redacted rows, never storing blobs in
    D1).
  - Expose `POST /v1/artifacts/manifests`, `GET /v1/artifacts/{artifact_id}`
    (bounded R2 `range` pass-through, uniform `404` across domains, `410` on
    owning-domain tombstone), `POST /v1/artifacts/{artifact_id}/redact`
    (keyed `deny_tag` tombstone + enqueue R2 retire), and
    `POST /v1/artifacts/refs`.
  - Stage B1 Edge `scheduled()` sweeper cleans **only** expired
    `artifact_pending_uploads` and `artifact_retire_queue` (releasing quota on
    confirmed R2 delete), deferring automatic Edge unreferenced-object GC so
    remote host assertions are never broken.

- Verified-by: `check:check-edge`
- Verified-by: `manual:Automated Edge R2 zero-buffer pass-through with X-Clio-Content-Sha256, cumulative CAS domain quotas, unchanged cost_windows schema, transactional redact-vs-publish race, key-fingerprint 503, Edge MCP unsupported_on_edge, and default-off zero-ops tests to be anchored in edge/cloudflare/tests/ during implementation.`

## Verification

- Verified-by: `check:check`
- Verified-by: `check:release-tooling-check`
- Verified-by: `manual:Run vasco spec check-anchors --all and verify zero private strings, exact 14 Cargo crates, strictly 5 read-only MCP tools, zero extra CF ops or cost_windows schema changes when ARTIFACTS_ENABLED=false, and zero cross-domain hash oracle`
