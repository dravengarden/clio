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

1. **Cross-tenant hash oracle & scrubbing conflict**: Global deduplication lets
   one tenant probe whether another tenant uploaded known content; running
   pre-persistence scrubbing on CAS blobs mutates their content digest; and
   publishing raw unkeyed SHA-256 digests lets attackers guess low-entropy
   redacted content.
2. **Flat manifest $O(N^2)$ metadata & small-file inode blowup**: Rewriting a
   flat list of references on every turn produces $O(N^2)$ metadata writes,
   while storing every small message as an individual file causes inode and
   `fsync` amplification.
3. **Unsafe garbage collection**: Sweeping unreferenced blobs without
   recognizing `assertions-v1/` roots or in-flight upload leases risks
   permanently deleting referenced evidence, while decompressing all historical
   `LogFs` segments during every sweep violates Clio's low-overhead guarantees.

Stage B1 introduces an opt-in, strictly domain-neutral, zero-overhead-when-off
`Artifact` CAS data plane tailored specifically for large immutable payloads:

- **Domain-Isolated CAS with Keyed Opaque `artifact_id` (`clio-core::artifact`,
  `clio-fs::artifacts`)**: Partitions storage physically and logically per
  `security_domain` under `<data_dir>/artifacts-v1/domains/<domain_hash>/` with
  a per-domain random 256-bit secret key (`domain_key`, mode `0600`). Public
  handles use `artifact_id = "art_" + hex(HMAC-SHA256(domain_key, kind ||
  content_sha256))`, providing deterministic deduplication within one domain,
  zero cross-domain hash oracle, and zero exposure of unkeyed plaintext SHA-256
  digests. Blobs are explicitly opaque and non-scrubbed; redaction writes a
  durable tombstone + re-upload denylist and physically reclaims dead bytes via
  pack compaction.
- **Persistent Bounded Tree / `base + append` Manifests & Zstd Pack Files**:
  `ArtifactManifestV1` supports `base` chaining and fixed-fanout subtrees
  (`fanout <= 64`, `depth <= 8`, `resolved_entries <= 16,384`) for $O(1)$
  per-turn appends, inline storage for tiny payloads (`<= 4 KiB`), append-only
  zstd-compressed pack files (`<= 64 MiB` per pack) for ordinary blobs
  (`<= 1 MiB`), and standalone verified object files for large blobs
  (`<= 16 MiB` default, `<= 64 MiB` ceiling), governed by `CURRENT` →
  SHA-256-authenticated immutable manifests.
- **Generation-Fenced, Root-Ledger + Assertion-Aware GC**: Collects roots
  strictly from active upload leases, a durable per-domain `ref_ledger`, and
  live `assertions-v1/` snapshots (`evidence_refs`), failing closed on unknown
  `required_gc_features` or `root_namespaces` or unreadable assertion stores,
  never decompressing `LogFs` segments.
- **Separated `[artifacts_api]`, CLI `clio artifact`, Bounded `clio_evidence`,
  and Opt-In Cloudflare R2 Pass-Through**: Keeps OTLP `:4318` isolated, keeps
  MCP strictly at **5 read-only tools** (extending `clio_evidence` with
  opt-in bounded `artifact_id` inspection), keeps `QueryV1` / `BatchEnvelopeV1`
  lightweight (metadata `ArtifactRef` only, never bulk blob bytes), and adds a
  default-off R2 native streaming pass-through (`FWD-01`) under `CostGuard` in
  `edge/cloudflare` with zero extra D1/R2/DO ops when disabled.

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

### Option C: Domain-isolated keyed CAS + bounded tree manifests + zstd packs + Assertion-aware GC + optional R2 pass-through (Recommended)

- *Pros*: Selects the optimal storage strategy for large immutable payloads
  (orthogonal to `LogFs` and `assertions-v1/`); eliminates $O(N^2)$ metadata
  and inode explosion; eliminates cross-tenant hash oracles and post-redaction
  digest guessing; protects assertion roots and in-flight uploads from day one;
  keeps Clio's 14-crate workspace and 5-tool read-only MCP intact; incurs zero
  overhead and zero Cloudflare cost when disabled.
- *Cons*: Requires per-domain secret key management (`domain_key`) and pack
  compaction to physically purge redacted bytes.

## Decision & Invariants

Stage B1 upholds all prior Clio invariants (`I1`–`I7`, `FWD-01`–`FWD-08`, and
Stage A/B0 invariants) and establishes the following Stage B1 contracts:

1. **Strict Opt-In & Independent Byte Budget**: When `[artifacts_api]` and
   `artifacts-v1/` are disabled/absent, Clio allocates zero files, locks, RAM,
   sockets, or Cloudflare D1/R2/DO operations. When enabled, `artifacts.max_bytes`
   (defaults: `tiny` 256 MiB / `standard` 4 GiB / `generous` 32 GiB) is
   strictly independent of `LogFs` `storage.global_max_bytes` and
   `assertions.max_bytes`.
2. **Explicit Opaque Non-Scrubbed Boundary & Authenticated Ingress**:
   Artifact writes and reads NEVER occur on unauthenticated OTLP `:4318`. They
   require the isolated, authenticated `[artifacts_api]` listener (or local
   CLI) binding `security_domain` strictly from server-side token config.
   Stored blobs are explicitly **opaque and not scrubbed** by Clio; callers
   control content admission and use tombstone redaction when content must be
   removed.
3. **Zero Cross-Domain Hash Oracle**: Each `security_domain` has its own
   physical directory and random 256-bit `domain_key` (mode `0600`). Public
   `artifact_id` handles are HMAC-SHA256 keyed by `domain_key`. Deduplication
   never crosses domains, and unauthorized/cross-domain/missing lookups all
   return identical `404 Not Found`.
4. **Fail-Closed Root-Safe Garbage Collection**: GC sweeps read roots solely
   from active upload leases, the durable `ref_ledger`, live `assertions-v1/`
   snapshots, and transitive manifest closure—never decompressing `LogFs`
   segments. Every domain manifest records `required_gc_features` and
   `root_namespaces` (`["ref_ledger", "assertions"]`); encountering an unknown
   feature/namespace or an unreadable/corrupt `assertions-v1/` store MUST fail
   closed and refuse to sweep.
5. **Physical Redaction & Re-Upload Denylist**: Redacting an artifact persists
   a durable tombstone and `(security_domain, content_sha256)` re-upload
   denylist, immediately unlinks standalone object files, marks pack entries
   dead and compacts affected packs so redacted bytes are physically reclaimed
   on disk, returns `410 Gone` to the owning domain (`404` to others), and
   rejects matching re-uploads with `409 artifact_redacted_denylisted`.
6. **Lightweight Telemetry Wire & Strictly 5-Tool MCP**: `QueryV1` records,
   traces, assertions, and `BatchEnvelopeV1` carry only lightweight
   `ArtifactRef` descriptors (`artifact_id`, `kind`, `media_type`, `byte_len`),
   never bulk blob bytes. Bounded AI-first inspection uses the existing 4th MCP
   tool `clio_evidence` (strictly 5 read-only MCP tools total), gated by
   explicit `allow_artifact_evidence: true` policy opt-in (default `false`) and
   strict `<= 64 KiB` byte ceilings.
7. **Zero-Buffer Edge R2 Pass-Through (`FWD-01`) & `CostGuard` (`FWD-08`)**:
   Edge artifact storage is disabled by default (`ARTIFACTS_ENABLED=false`).
   When enabled, blob bytes stream natively through Workers into unique R2
   upload incarnations verified by storage-engine SHA-256 and exact
   `Content-Length`—never buffered in JS memory, never written into D1, and
   always gated by atomic `CostGuard` reservations.

## Migration / Compatibility

- **Zero Impact on Existing Deployments**: Deployments not enabling
  `[artifacts_api]` or `ARTIFACTS_ENABLED=true` see zero new directories,
  listeners, D1 tables used, or runtime overhead.
- **Additive D1 Migration (`edge/cloudflare/migrations/0002_artifacts.sql`)**:
  Introduces `artifact_objects`, `artifact_manifests`, `artifact_pending_uploads`,
  `artifact_refs`, `artifact_tombstones`, and `artifact_retire_queue` tables
  used exclusively when `ARTIFACTS_ENABLED=true`.
- **Stage B0 `assertions-v1/` Interoperability**: Stage B1 GC reads existing
  Stage B0 `assertions-v1/` stores lock-free via `CURRENT` snapshots without
  requiring any migration of existing Stage B0 data; assertions carrying
  `{"artifact_id": "art_..."}` inside `evidence_refs` are automatically
  recognized as GC roots.
- **MCP Policy Default-Closed**: `allow_artifact_evidence` defaults to `false`
  on `ExecPolicy` and `AuthContext` so existing MCP callers cannot read opaque
  non-scrubbed artifact bytes until an operator explicitly grants it.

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
   `tenant_id`, with bounded `offset` and `max_bytes`) returning a
   deterministic bounded incident packet or bounded artifact preview
   (`<= 8–16 KiB` default, hard ceiling `64 KiB`, `summary` vs `diagnostic`
   views; `full` requires explicit policy opt-in).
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
- Verified-by: `manual:Automated clio_evidence policy-gated artifact_id bounded preview, tenant isolation, and 5-tool invariant tests to be anchored in clio-mcp and clio-cli during implementation.`

### ADDED req-b1c001: Domain-isolated Artifact CAS, keyed `artifact_id`, bounded tree manifests, pack files, and tombstone redaction

Define the domain-neutral `ArtifactRef` and `ArtifactManifestV1` models in
`clio-core` (native + `wasm32`, JSON Schema 2020-12 in
`contracts/artifact-v1.json`) and an opt-in single-owner store under
`<data_dir>/artifacts-v1/` in `clio-fs`:
- **Domain Isolation & Keyed Opaque `artifact_id`**:
  - Guard the store root with one store-level `owner.lock` for global
    `artifacts.max_bytes` accounting, partitioning each `security_domain` into
    an isolated directory `domains/<sha256(security_domain)>/` holding its own
    mode-`0600` random 32-byte `domain_key`, `CURRENT` → SHA-256-authenticated
    immutable `manifest-<generation>`, pack files, standalone large objects,
    ref ledger, and tombstones/denylist.
  - Derive every public identifier deterministically within its domain as
    `artifact_id = "art_" + hex(HMAC-SHA256(domain_key, kind_tag ||
    content_sha256))` (64 hex chars after `art_`). Identical content within one
    domain deduplicates to the same `artifact_id`; across domains identical
    content produces distinct IDs with zero cross-domain sharing or existence
    oracle.
  - Explicitly store blob payloads as **opaque and non-scrubbed** bytes.
- **Canonical Bounded Tree / `base + append` Manifest (`ArtifactManifestV1`)**:
  - Canonical RFC 8785 JCS JSON node carrying `v: 1`, `kind: "manifest"`,
    optional `base` (`artifact_id` of an existing same-domain manifest), and
    `entries` (`<= 64` entries per node), where each entry is `blob_ref`
    (`artifact_id`, `byte_len`, `media_type`, optional `name <= 128`),
    `subtree_ref` (`artifact_id`, `entry_count`, optional `name <= 128`), or
    `inline` (`bytes_base64` decoded `<= 4 KiB`, `media_type`, optional `name`).
  - Enforce bounded graph invariants on commit: all referenced IDs MUST exist
    in the same `security_domain` and MUST NOT be tombstoned; `depth <= 8`
    (rejecting deeper chains with `manifest_depth_exceeded`); total
    `resolved_entries <= 16,384` verified in $O(1)$ from child node metadata;
    acyclic by construction.
- **Pack Files & Large Object Storage**:
  - Store uploaded blobs `<= 1 MiB` inside append-only zstd-compressed pack
    files (`pack-<gen>.clio-pack`, rotating at `64 MiB`) indexed by
    `(pack_gen, offset, compressed_len, uncompressed_len, content_sha256)` in
    the domain manifest; store blobs `> 1 MiB` (up to configurable
    `max_blob_bytes`, default `16 MiB`, hard ceiling `64 MiB`) as standalone
    SHA-256-verified files. Commit synchronously (`data/pack -> fsync ->
    manifest -> fsync -> CURRENT atomic rename -> dir fsync`) before ack.
- **Durable Tombstone Redaction & Physical Purge**:
  - Redacting `artifact_id` commits a durable tombstone and re-upload denylist
    keyed by `(security_domain, content_sha256)` and `artifact_id`, unlinks
    standalone object files immediately, marks pack entries dead and compacts
    affected packs into fresh pack files before unlinking old packs so redacted
    bytes are physically purged on disk, returns `410 Gone` to the owning
    domain (`404` to other domains), and rejects re-uploads matching the
    denylist with `409 artifact_redacted_denylisted`.

- Verified-by: `manual:Automated keyed artifact_id domain isolation, bounded tree/base+append manifest validation, pack-file & large-object fsync-before-ack, and physical tombstone redaction + denylist tests to be anchored in clio-core and clio-fs during implementation.`

### ADDED req-b1c002: Generation-fenced, root-ledger and Assertion-aware Artifact GC with upload leases

Implement conservative, fail-closed garbage collection and pack compaction in
`clio-fs::artifacts`:
- Persist `required_gc_features` (empty in Stage B1) and `root_namespaces`
  (`["ref_ledger", "assertions"]`) in every domain manifest; if a binary
  encounters an unknown required feature or unknown root namespace, GC MUST
  refuse to sweep (`refused_unknown_gc_feature`) without mutating state.
- Protect newly uploaded blobs and manifests with a durable per-object upload
  lease (`lease_expires_ms`, default `300_000 ms`, clamped `[10_000 ms,
  86_400_000 ms]`, extended on idempotent re-upload) so GC never deletes an
  in-flight artifact before its referencing telemetry or assertion lands.
- Collect sweep roots strictly without decompressing `LogFs` segments:
  1. Active upload leases (`lease_expires_ms > now_ms`).
  2. Durable per-domain `ref_ledger` entries (`<= 100,000` active refs per
     domain, optional expiry `expires_ms`, explicit add/remove).
  3. Live `<data_dir>/assertions-v1/` snapshot (`CURRENT`-authenticated
     lock-free read): extract all valid `artifact_id` references from
     `evidence_refs` of active (non-retracted, retained) assertions belonging to
     `tenant_id == security_domain`. If `<data_dir>/assertions-v1/` exists on
     disk and fails verification or reports unknown `required_gc_features`, GC
     MUST fail closed and refuse to sweep.
  4. Transitive reachability closure across all reachable `ArtifactManifestV1`
     `base`, `blob_ref`, and `subtree_ref` children.
- Sweep only unreachable objects with expired upload leases; preserve all
  tombstones and re-upload denylist entries across GC; rewrite pack files whose
  dead bytes reach `>= 25%` or contain any redacted entry and unlink retired
  packs after `CURRENT` swap + `dir fsync`.

- Verified-by: `manual:Automated fail-closed unknown GC feature/namespace refusal, corrupt assertions-v1 refusal, upload lease protection, ref-ledger + assertion evidence_refs transitive closure, and dead/redacted pack compaction tests to be anchored in clio-fs during implementation.`

### ADDED req-b1c003: Separated authenticated `[artifacts_api]`, local CLI `clio artifact`, and bounded `clio_evidence` inspection

Expose authenticated artifact operations without touching OTLP `:4318` and
without expanding Clio's 5-tool MCP surface:
- **Separated Authenticated HTTP Listener (`[artifacts_api]`, disabled by
  default)**:
  - Bind to an isolated TCP or Unix listener with independent connection,
    concurrency, body-byte (`<= max_blob_bytes`), and deadline semaphores.
  - Require explicit bearer-token authentication for non-loopback binds (fail
    closed on missing secrets/misconfiguration), binding immutable server-side
    `security_domain` (defaulting to token `tenant_id`) and `role`
    (`"artifact_writer" | "artifact_reader" | "artifact_admin"`). Return
    identical `404 Not Found` for nonexistent and cross-domain IDs.
  - Endpoints:
    - `POST /v1/artifacts/blobs`: binary upload requiring positive
      `Content-Length <= max_blob_bytes`, `Content-Type`, and optional
      `X-Clio-Lease-Ttl-Ms`, returning `{ artifact_id, byte_len, media_type,
      lease_expires_ms, deduplicated }` (`409` on denylisted redacted content).
    - `POST /v1/artifacts/manifests`: canonical `ArtifactManifestV1` commit,
      returning `{ artifact_id, depth, resolved_entries, lease_expires_ms,
      deduplicated }`.
    - `GET /v1/artifacts/{artifact_id}`: authorized download supporting a
      single bounded HTTP `Range: bytes=start-end` header (`206 Partial
      Content` or `200 OK`; `410 Gone` if tombstoned in caller's domain).
    - `POST /v1/artifacts/{artifact_id}/redact` (`artifact_admin`): durable
      tombstone, denylist, and physical purge/compaction.
    - `POST /v1/artifacts/refs` and `DELETE /v1/artifacts/refs/{ref_id}`
      (`artifact_writer` / `artifact_admin`): durable ref-ledger root bindings.
    - `POST /v1/artifacts/gc` (`artifact_admin`): run generation-fenced GC and
      pack compaction, returning structured sweep/reclaim counters.
- **Local CLI (`clio artifact`)**:
  - Provide `clio artifact put`, `manifest`, `get`, `inspect`, `redact`,
    `ref`, and `gc` operating cleanly under `<data_dir>/artifacts-v1/owner.lock`
    (reporting busy cleanly when `clio serve` owns the store).
- **Bounded `clio_evidence` Artifact Inspection (`clio-query` + `clio-mcp`)**:
  - Extend `clio_evidence` (4th of the strictly 5 read-only MCP tools) to
    accept `artifact_id` + optional `offset` and `max_bytes` (`<= 16 KiB`
    default, `<= 64 KiB` hard cap) strictly when `allow_artifact_evidence:
    true` on `AuthContext`/`ExecPolicy` (default `false`), scoped to
    server-bound `tenant_id == security_domain`, returning bounded UTF-8 or
    base64 slice (or manifest metadata/entries preview), `byte_len`,
    `media_type`, `truncated`, `redacted`, and `telemetry_untrusted: true`.

- Verified-by: `manual:Automated [artifacts_api] auth/domain isolation, uniform 404 cross-domain check, Range reads, redact 410 + denylist 409, ref-ledger, GC endpoint, CLI clio artifact, and default-closed clio_evidence preview tests to be anchored in clio-server, clio-query, clio-mcp, and clio-cli during implementation.`

### ADDED req-b1c004: Opt-in Cloudflare Edge R2 Artifact pass-through under `CostGuard`

Provide an opt-in, default-off (`ARTIFACTS_ENABLED=false`) Cloudflare Worker
+ R2 + D1 artifact storage path inside `edge/cloudflare/` strictly preserving
`FWD-01` (zero Worker JS blob buffering) and `FWD-08` (`CostGuard`):
- When `ARTIFACTS_ENABLED` is unset or `false`, emit zero D1/R2/DO queries and
  return `404` / `artifacts_v1: false` in `/v1/capabilities`.
- When enabled (`ARTIFACTS_ENABLED=true`, additive migration
  `edge/cloudflare/migrations/0002_artifacts.sql` + dedicated `artifact_writer`
  / `artifact_reader` / `artifact_admin` token roles + `ARTIFACT_MASTER_KEY`
  secret deriving per-domain HMAC keys via WebCrypto):
  - `POST /v1/artifacts/blobs`: require known positive `Content-Length <=
    max_blob_bytes`, reserve `CostGuard` budget (`artifact_bytes`, R2/D1 write
    ops) and a durable `artifact_pending_uploads` row with unique `upload_id`,
    stream `request.body` natively to R2 key
    `artifacts/<domain_hash>/<upload_id>` with storage-engine `sha256` and
    exact length verification (zero JS payload buffering, never storing blobs
    in D1), compute keyed `artifact_id`, reject denylisted digests (`409`), and
    commit idempotently into `artifact_objects` (retiring duplicate/failed
    incarnations via `artifact_retire_queue`).
  - `POST /v1/artifacts/manifests`, `GET /v1/artifacts/{artifact_id}` (with
    bounded R2 `range` pass-through and uniform `404` across domains),
    `POST /v1/artifacts/{artifact_id}/redact` (tombstone + denylist + enqueue
    R2 object deletion in `artifact_retire_queue`), and `POST /v1/artifacts/refs`.
  - Extend `scheduled()` sweeper with bounded reconciliation of expired
    `artifact_pending_uploads`, `artifact_retire_queue`, and unreferenced
    expired-lease objects under `CostGuard`.

- Verified-by: `check:check-edge`
- Verified-by: `manual:Automated Edge R2 zero-buffer artifact pass-through, keyed artifact_id domain isolation, tombstone/denylist/retire queue, CostGuard gating, and default-off zero-ops tests to be anchored in edge/cloudflare/tests/ during implementation.`

## Verification

- Verified-by: `check:check`
- Verified-by: `check:release-tooling-check`
- Verified-by: `manual:Run vasco spec check-anchors --all and verify zero private strings, exact 14 Cargo crates, strictly 5 read-only MCP tools, zero extra CF ops when ARTIFACTS_ENABLED=false, and zero cross-domain hash oracle`
