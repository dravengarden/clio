# Phase 1 log acquisition, durability and indexed search

## Context

Draft only. Operators need to capture the local journal without granting
journal access to the storage owner, grant diagnostic access without
granting writes, and search long retained windows cheaply. Today the
[append acknowledgment](../../decisions/adr-0003-ingest-acknowledgments.md)
can precede durable storage. A timestamp cannot prove that an out-of-order
batch survived a crash.

## Options & Trade-offs

Running acquisition inside the collector combines privileges. A second
file writer breaks ownership. Use the [separate pull unit](../../decisions/adr-0005-pull-acquisition-and-privilege-separation.md)
and existing OTLP route. Group sync amortizes I/O at the cost of checkpoint
lag and possible replay. A bounded Bloom filter can save decompression
and parsing but still pays for full payload integrity checks.

## Decision & Invariants

Limit Phase 1 to journal logs, reader access, sync evidence and LogFs
search. Add the pull role to the system overview and place req-p1a5c7
in system architecture. Existing requirements stay in their original
domains. Preserve lock-free offline reads, one owner, bounded ingress,
standard SDK interoperability and independent remote delivery. Leave
scraping, raw samples, metric plans and full export to later changes.

## Migration / Compatibility

- Keep private defaults. Document that group members can read unredacted
  evidence. Provision and audit existing trees offline before enabling
  access. On rollback revoke existing grants explicitly before restarting
  with private defaults. Remove new config keys before binary downgrade.
- Upgrade serve before pull. During implementation update the closed
  StorageStats schema, response headers and deterministic vectors in
  [OpenAPI](../../../spec/openapi.yaml). Older servers provide no sync
  proof. Keep v5 segments in place and write v6 only at new seals.
- Phase 1 cleanup for [product-contract](../../../docs/product-contract.md):
  mark the single normative 0.2 summary historical. Replace embedded SDK,
  queue-only loss, no listener, no sink retries and unconditional private
  mode claims with current collector, append/sync and opt-in policies.
  Distinguish result truncation from coverage gaps and recomputation
  from additive OTLP deltas.
- Phase 1 cleanup for [ROADMAP](../../../ROADMAP.md): retire proprietary
  SDK plans and reconcile deferred receiver, metric/trace import, full
  traces and export with shipped HTTP signals and selective sinks.
  Reconcile planned event indexes and aggregation overflow with v5 and
  bounded group omission. Scope the WAL non-goal to log storage. Keep
  acquisition distinct from read-only sources and future archive work.

## Delta

### ADDED req-p1a5c7: Privilege-separated journal acquisition

Run standalone Linux `clio pull` only by explicit invocation under its
own UID with journal read, socket connect and private checkpoint access.
Use independent strict configuration without collector secrets. Grant
no Clio store writes, owner lock, webhook or sink credentials. Never
spawn pull from serve or require either process for offline queries.

Invoke `journalctl` with fixed argv without a shell or mandatory
`libsystemd`. Bound child lifetime, stdout/stderr, entry bytes, records,
batch bytes, retry rate and memory. Allow one outstanding group per
source. Pause on backpressure, reap stalled children and surface cap
failures without skipping entries. Exclude pull and serve units by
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

### MODIFIED req-8n5r3x @ sha256:6dbd9c593078: Committed prefix and durability

Read only the committed active prefix where length metadata is available;
current length sidecars alternate checksummed slots.
A torn or ambiguous length must not silently authorize extra data. Appends
and their length updates are not fsynced per batch. Rotation syncs raw
data and length before compression; compressed payload and atomic metadata
publication use sync boundaries. Logical file-granularity consistency is
not transactional database durability: a sudden power loss can lose the
unsynced active tail, including acknowledged records.

For tracked log appends, order positions by generation and committed end
byte within a unique stream and writer epoch. Group pending syncs on a
bounded timer even when idle, and at rotation. Advance `synced_through`
only over a contiguous prefix after data, covering length metadata and
required directory entries are synced in that order. Preserve the proven
prefix through later length-slot reuse and generation replacement.
On any failed sync retain only proven progress and surface the error.
Never compare across epochs. Change epoch on restart, rollback or stream
recreation to prevent reused offsets from confirming lost writes.

- Verified-by: manual:Inject data, length and directory sync faults and crash across slot reuse, idle flush and rotation.
- Verified-by: `test:rust/crates/clio-fs/src/tests.rs::len_sidecar_bounds_committed_prefix_and_prevents_reopen`

### MODIFIED req-3h6v9k @ sha256:cb695597a47a: Version 6 segment indexes

New segment indexes use version 6. Metadata contains generation
filename, min/max effective timestamps, record/byte counts, severity counts,
services, ID/code presence and optional Bloom filters for trace IDs, span
IDs and code/event name. Integrity includes a metadata checksum and a
payload tag computed over the length and **entire compressed payload**.
Indexes may eliminate impossible matches only when trusted; invalid
Bloom data must not silently exclude matches. Integrity mismatches are
reported as unreadable even if some payload rows can be recovered.

Retain v5 decoding and integrity checks. Cover optional v6 per-token
Bloom data, tokenizer version and parameters with the metadata checksum.
Cap added filters at 64 KiB total per segment and bound decode allocations
before use. Index exact unit values and ASCII-folded searchable tokens
with all overlapping three-byte fragments within each token. Stream
construction with bounded scratch space. Omit unusable or incomplete
filters entirely. Never publish a truncated set as complete.

- Verified-by: manual:Mix v5 and v6, exceed the filter budget and corrupt metadata and payload independently.
- Verified-by: `test:rust/crates/clio-fs/src/tests.rs::round15_full_digest_len_zero_recovery_corrupt_pruned_reopen_and_stats`
- Verified-by: `test:rust/crates/clio-fs/src/tests.rs::round16_meta_integrity_mismatch_orphan_idx_and_duplicate_ledger_keys`

### MODIFIED req-b20026 @ sha256:69e04d2f47ce: Strict schema

Require a machine identifier and accept the server, storage, signals and remote tables
in clio.toml. Reject unknown fields throughout. Numeric capacities use integer fields;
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
- Verified-by: `test:rust/crates/clio-server/src/config.rs::parses_byte_sizes_and_durations`
- Verified-by: `test:rust/crates/clio-server/src/config.rs::rejects_unknown_fields_and_missing_remote_allowlist`
- Verified-by: `test:rust/crates/clio-server/src/config.rs::rejects_invalid_log_policy_and_unsupported_remote_options`

### MODIFIED req-b20027 @ sha256:fb5e06e5cecc: Listener defaults

Absent both listener settings, use loopback TCP at 127.0.0.1:4318. A Unix socket without
explicit TCP address disables the default TCP listener; an empty TCP address explicitly
disables TCP. Require at least one listener, a literal TCP socket address, and explicit
opt-in for a non-loopback bind (which produces a warning). Default request cap is 4 MiB.

Keep the private Unix socket default. For pull, explicitly delegate
socket access to a dedicated ingress group distinct from reader access.
Restrict parent traversal and socket connect to intended identities,
deny untrusted parent writes and verify ownership and modes before
accepting connections. Fail closed without falling back to TCP.

- Verified-by: manual:Check pull can connect while a reader-only identity and unrelated peers cannot.
- Verified-by: `test:rust/crates/clio-server/src/config.rs::unix_socket_only_disables_default_tcp_listener`
- Verified-by: `test:rust/crates/clio-server/src/config.rs::non_loopback_http_listen_requires_explicit_opt_in`

### MODIFIED req-7m3q6v @ sha256:7eeb13ae753d: Acknowledge local outcomes

Successful requests return HTTP 200 (empty Protobuf response or JSON
object). Intentional trace-policy drops are counted separately from
rejections. Partial success returns HTTP 200 with signal-specific rejected
counts and error message, including decode and ingest rejections; JSON
int64 counts are decimal strings. A partial success is not a request to
retry the batch. If a storage durability failure occurs after an update
has become visible, the explicit nonretryable storage failure path returns
500 INTERNAL rather than retryable 503, avoiding replay of committed metric
deltas. This is not an exactly-once guarantee or per-request fsync guarantee.

For a fully accepted single-stream log batch on the pull socket return
an additive `Clio-Log-Position` HTTP header carrying stream, epoch,
generation and exclusive end byte. Bind it to that append under writer
serialization. Preserve standard response bodies. Withhold receipts on
overflow routing, partial success, rejection or uncertain append.

Expose per-stream `synced_through` positions in GET `/stats` under
`storage`, bounded by stream admission and without journal contents.
A puller or fetcher may advance a checkpoint or retire an upstream
object only after full acceptance and a matching stream and epoch
watermark at or beyond every associated receipt. Missing, malformed,
stale or incomparable proof blocks retirement. Poll with bounded
backoff and deadline. Neither HTTP 200 alone nor remote delivery proves
sync. Retention can still expire previously durable data.

- Verified-by: manual:Interleave two producers, delay sync, restart the writer and verify that partial replies and unrelated positions never release upstream data.
- Verified-by: `test:rust/crates/clio-server/src/server.rs::round14_empty_logs_json_string_partial_success_and_decode_drop_stats`

### MODIFIED req-m5h8z2 @ sha256:84fada076d3b: Row predicates

Apply inclusive effective-time bounds, minimum severity, service (optional
systemd .service suffix is equivalent), exact code, case-insensitive ASCII
substring in message/code/string fields, and field equality (string value
or serialized JSON). Combine simple predicates and any Boolean filter
conjunctively.

For `--contains`, use only necessary fragments from ASCII alphanumeric
runs of at least three bytes in the folded needle. Index those same
runs over every decoded searchable value. A whole-token miss cannot
exclude an infix match. Skip only on a trusted negative for a required
fragment or exact unit equality. Scan candidates normally on positives,
short or unsupported needles, missing filters, v5 and raw generations.
Preserve corruption reporting, suffix order and coverage. Charge index
and payload reads to active compute limits where applicable.

- Verified-by: manual:Compare optimized and forced scans for infixes, punctuation, JSON escapes, mixed case, Unicode, unit filters and Bloom false positives.
- Verified-by: `test:rust/crates/clio-fs/src/tests.rs::service_filter_matches_the_same_records_before_and_after_compression`
- Verified-by: `test:rust/crates/clio-core/src/lib.rs::rfc3339_and_service_matching_work`

## Verification

Draft gates are `vasco spec status --json`, `just check-spec` and
`just release-tooling-check`. The manual scenarios above are acceptance
criteria for implementation. Add automated fault, permission, OTLP vector
and differential tests before closing the change.

Benchmark a reproducible 14-day journal fixture of at least two million
rows under `constrained` ceilings. Compare v5, v6 and forced scans on
rare, absent and common needles with cold and warm caches. Record index
size, peak memory, throttling, bytes read, segments decompressed and p95
latency. Require identical answers and coverage on completed scans and
fewer decompressions and lower warm p95 for selective searches than v5.
Exercise deadline exhaustion separately and require explicit partial
coverage for interrupted scans.
