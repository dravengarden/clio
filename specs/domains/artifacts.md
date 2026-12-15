---
type: living
status: current
description: Specify isolated opaque payloads, tree manifests, retention and bounded inspection.
---

# Artifact storage and inspection

[Artifact v1](../../contracts/artifact-v1.json) separates immutable payloads from
ordinary telemetry. Scrub sensitive data before uploading. Keep the domain key
with the store when backing up or restoring. Use a durable ref with expiry
covering retention for telemetry and remote assertions. Commit local assertions
before the upload lease expires, extending the lease by uploading again if needed.

### req-b1c001: Domain-isolated Artifact CAS (WAL + compacted index), deterministic rollup tree manifests, pack storage, and keyed physical redaction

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

### req-b1c002: Race-free, fail-closed root-ledger and Assertion-aware Artifact GC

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

### req-b1c003: Streaming separated `[artifacts_api]`, CLI `clio artifact`, and bounded `clio_evidence` inspection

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

### req-b1c004: Opt-in Cloudflare Edge R2 Artifact pass-through, cumulative quotas, and zero-break CostGuard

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
