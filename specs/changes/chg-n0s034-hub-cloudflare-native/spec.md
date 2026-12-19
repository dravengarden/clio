# Cloudflare-native event Hub; remove Relay and raw L0 off-host import

## Context

Vela runs one `vela serve` per host. Today there are several ways to get data
off a host:

- a self-hosted `[hub]` in `vela serve`, which imports batches;
- `[relay]` and the R2 Forward Relay, which store and forward batches;
- the Cloudflare summary Hub, which keeps D1 5-minute buckets and fans out
  queries to leaf servers over outbound HTTPS using static tokens;
- opt-in raw L0 export to the Hub (ADR-0009);
- edge artifact pass-through to R2 (req-b1c004).

This makes two Hub implementations, Rust and TypeScript, with different
storage, auth and delivery semantics. The Hub also needs inbound
reachability to leaves. None of these paths can alert reliably across hosts
or run a dead-man switch.

The operator needs one global service that:

- receives only *important events* (alert transitions and liveness);
- decides whether to notify, deduplicating reliably;
- detects silent hosts;
- acts as the single authenticated query gateway.

All raw data (logs, traces, metrics, artifacts) stays on the hosts.

## Options & Trade-offs

| Option | Pros | Cons |
|---|---|---|
| A. Keep both self-hosted Rust Hub and edge Hub | Flexible placement | Two implementations of every Hub feature; drift; doubled tests |
| B. Self-hosted Rust Hub only | Single language; no vendor | Needs an always-on host with inbound reachability; the Hub dies with its host, so the global monitor is not independent of the fleet |
| **C. Cloudflare-native Hub only (chosen)** | Global, independent of fleet hosts; hibernating Durable Objects cost ~0 when idle; servers dial out, so no inbound ports | Vendor dependency; TypeScript plus WASM for Hub logic; must respect Durable Object semantics (input gates, alarms, hibernation) |

Rejected sub-options:

- **Store fleet metrics on the Hub**, in DO SQLite or Analytics Engine.
  1-minute rows cost far more than the base plan in row writes (~108M
  inserts per month plus retention deletes for 5 hosts × 500 series).
  Analytics Engine samples and cannot hold histograms. Metrics stay on hosts
  and are read by drill-down.
- **A Sentry-style fleet Issues subsystem.** Alert state plus the existing
  `vela.error.group` fingerprint (req-e1d001) covers the need.
- **Cross-host alert group merging.** The same error on N hosts produces N
  notifications, rate-limited. This can be added later behind a FleetDO.

## Decision & Invariants

### Roles

| Role | Where | Responsibility |
|---|---|---|
| Application | host | Official OTel SDK over OTLP/HTTP to loopback `127.0.0.1:4318`. No Vela SDK. |
| `vela serve` | host | Ingest, storage, rules, error grouping, local query. Opens no non-loopback listener and holds no Hub credential. Owns the durable `(seq_epoch, seq)` transition counter and durable transition handoff. Exposes a dedicated Unix query socket for `vela uplink` that enforces a server-side `ExecPolicy` ceiling. |
| `vela uplink` | host, separate UID | Holds the per-host Ed25519 key. Keeps one outbound WebSocket to the Hub. Forwards transitions and snapshots. Executes Hub drill-down through the query socket. Owns the fallback webhook. Replaces `vela ship`. |
| Hub Worker | Cloudflare | Entry, caller auth, server handshake verification, routing, static dashboard assets. |
| `NodeDO` | Cloudflare, one per enrolled host | Holds that host's hibernating WebSocket, alert instance state, notify decision, webhook outbox, dead-man for that host, and drill-down proxy. |
| `FleetDO` | Cloudflare, one | Host registry (enroll, decommission, enrolled public keys), global silences, listing index, and never-connected detection. Cold; woken only by admin actions and a sparse alarm. |
| Auth DO | Cloudflare, optional | Durable single-use `jti` replay store, used only when the configured identity provider issues sender-constrained (proof-of-possession) tokens. |

The Hub stores **no** raw logs, traces, metrics or artifacts. It does not use
D1, Queues, Cron Triggers or R2.

### Invariants

1. **Authenticate before addressing (stateless challenge).**
   - The host first calls `POST /v1/host/challenge` and receives
     `nonce = ts ‖ rand ‖ HMAC(worker_secret, server_id ‖ ts ‖ rand)`.
   - The WebSocket upgrade request carries `server_id`, `nonce` and
     `sig = Ed25519(nonce ‖ server_id ‖ hub_origin ‖ "vela-hub-v1")`.
   - The Worker checks the MAC, freshness (≤ 60 s) and the signature
     against the enrolled key and `key_version` before it calls
     `idFromName(server_id)`. It fetches the key from FleetDO and caches it
     for at most a bounded TTL.
   - The NodeDO rejects any nonce whose `ts` is at or below
     `last_accepted_ts`.
   - `server_id` comes only from this handshake, never from a payload.
   - `connection_id` is assigned after acceptance and is monotonic. Frames
     or a close from a superseded connection never change state.
2. **Placement.**
   - Nothing addresses a NodeDO before its host's first successful connect
     (`first_connected_at`). This covers FleetDO silence pushes,
     decommission and dashboard reads.
   - The NodeDO is therefore created near its host.
3. **Single writer per host.**
   - All alert state for a host lives in that host's NodeDO.
   - A NodeDO commits the instance transition and its outbox row in one
     SQLite transaction before it acks the server.
4. **Idempotent transitions and epochs.**
   - Each transition is keyed `(seq_epoch, seq, payload_sha256)`.
   - `vela serve` persists a counter that is independent of rule config.
     Rule edits and checkpoint rebuilds never change the epoch.
   - `seq_epoch` is a persisted, strictly increasing value. It advances
     only when the counter itself is lost.
   - The NodeDO stores `current_epoch`:
     - frames from a lower epoch are acked and dropped;
     - a repeat with the same digest is acked;
     - a repeat with a different digest is a conflict.
   - Every Firing↔Resolved change is forwarded, regardless of the local
     sink cooldown.
5. **Reconnect reconciliation.**
   - On every connect the server sends an active-instance snapshot carrying
     `(seq_epoch, as_of_seq)` and a per-rule `warming` flag.
   - Instances absent from the snapshot resolve only for rules that are
     not warming.
   - Within the current epoch, transitions with `seq <= as_of_seq` are
     ignored.
   - A successful handshake resolves `host_silent`.
6. **Notify decision.**
   - **Firing** notifies only when all of these hold:
     - the instance state actually changed;
     - no matching silence;
     - within the per-host rate limit.

     Firings suppressed by the rate limit are coalesced into one digest
     notification when the window ends.
   - **Resolved** is always delivered when the corresponding Firing was
     delivered, regardless of silence or rate limit.
7. **Outbox (per-instance FIFO).**
   - Only the oldest undelivered row of an instance may be claimed, with a
     lease (`claimed_by`, `lease_until`) recorded in SQLite before
     `fetch()`.
   - Before each attempt, a row that already has a newer row for the same
     instance is dropped (superseded). Delivery order therefore always
     matches state order.
   - The body is immutable, with `delivery_id = event_id`, and carries
     `(seq_epoch, seq)` so receivers can order defensively.
   - The timestamp and HMAC signature are computed per attempt.
   - Silence is re-checked before sending a Firing.
8. **Single multiplexed alarm.**
   - Each Durable Object keeps a SQLite table `due(kind, key, due_at)` for
     dead-man deadlines, outbox retries, rate-limit windows and grace
     timers.
   - It always calls `setAlarm(min(due_at))`. The alarm handler processes
     every due entry, then re-arms.
   - Frames update `due` rows and do not call `setAlarm` unless the minimum
     changes.
9. **Dead-man.**
   - A connected NodeDO keeps a `deadman` due entry at
     `last_seen + dead_man_timeout`. Alarms survive hibernation and deploys.
   - When it fires, the NodeDO compares
     `max(last_frame, getWebSocketAutoResponseTimestamp)`. If that is stale,
     it closes the socket (1001) and fires `host_silent` through
     invariant 6.
   - Liveness uses `setWebSocketAutoResponse` ping/pong and never wakes the
     DO.
   - A post-deploy grace is keyed on the persisted Worker version id.
10. **FleetDO events and silences.**
    - FleetDO has its own minimal leased outbox and `due` table. Its sparse
      alarm raises `host_never_connected` for enrolled hosts past an
      enrollment grace; this event is delivered by FleetDO itself.
    - Silences carry a monotonic `silence_version`. FleetDO pushes changes
      to connected NodeDOs, with retries via its alarm.
    - A NodeDO pulls the current version on every connect, so a missed push
      self-heals at the next connect.
11. **Hibernation first.**
    - Durable Objects use `ctx.acceptWebSocket`, with no timers or
      intervals.
    - There are no periodic heartbeat frames. Host status rides on
      transitions or is read by drill-down.
12. **Drill-down.**
    - Requests are read-only and bounded. They go over the host's WebSocket
      as typed, prioritized, chunked and cancellable frames:
      transitions > control > drill-down chunks.
    - The query socket in `vela serve` enforces the hard `ExecPolicy`
      ceiling: forced redaction, allowed ops and streams, window, bytes,
      rows, deadline, concurrency and memory. `vela uplink` is not trusted
      to enforce it.
    - Query execution must not starve OTLP ingest.
    - Once the post-Phase E Local Blob Store is enabled, blobs are fetched only
      this way.
13. **Caller auth.**
    - **Humans:** OIDC Authorization Code with PKCE, with the Hub as RP and a
      cookie session protected by SameSite, Origin and CSRF checks.
    - **API and agents:** JWT validated via JWKS, or RFC 7662
      introspection, with audience and scopes `query:read`, `alert:read`
      and `alert:silence`.
    - **Sender-constrained tokens** follow RFC 9449 (DPoP):
      - verify the proof signature, `htm`, `htu`, the `iat` window and
        `ath`;
      - require `cnf.jkt` to match the proof key;
      - record the proof's `jti` as single-use in the auth DO, retained for
        the `iat` window. The access token itself is reusable.
    - Provider-specific adapters live outside this repository.
14. **Decommission.**
    - FleetDO marks the host decommissioned and bumps `key_version`.
    - If the host ever connected, its NodeDO runs these steps in order:
      1. emit `resolved(reason=decommissioned)` for every delivered firing
         instance;
      2. drain the outbox, handing any remainder to FleetDO's outbox;
      3. close its sockets (1008);
      4. delete alarms and storage;
      5. write a tombstone row (`decommissioned_at`, `key_version`).
    - A NodeDO with a tombstone rejects every connection with 1008 and
      never arms alarms.
    - A host that never connected is handled in FleetDO only.
15. **Fallback webhook (Hub liveness).** `vela uplink` posts `hub_unreachable`
    to a separately keyed local webhook when either of these persists for
    N minutes:
    - no handshake completes;
    - transitions stay unacked.

    Close codes other than 1000, 1001 and 1008 count as failures.
    401/403/1008 mean the host is decommissioned or revoked and never
    trigger it. Notices are rate-limited, and a recovery notice is sent
    only after a down notice was delivered.

### Cost model (to verify against current Cloudflare pricing during implementation)

Five hosts, idle fleet:

- About 8.6k dead-man alarm wakes per host per month.
- Transitions: tens per day.
- Drill-downs on demand.

All of this is within the Workers Paid included allowances for requests,
duration and SQLite rows. Hibernation is mandatory: a non-hibernating
WebSocket DO costs about 330k GB-s per host per month.

## Migration / Compatibility

- **Package scope.** This package records the architecture and adds
  `specs/domains/hub.md`. Removals and edits to existing requirements happen
  in the P1 change package. That package must carry MODIFIED or REMOVED
  deltas for at least the following:
  - **Remove** req-p2s003, req-c0r001, req-p3e002, req-p3e003, req-p3e004,
    req-b1c004, req-p2s001 and req-a0f002. `vela-spool`, `BatchEnvelopeV1`
    and `contracts/batch-envelope-v1.json` only served the removed Hub and
    Relay and are deleted; the P3 Hub defines its own frame contract.
  - **Modify** req-p2s002 (its Verified-by points at a relay test).
  - **Modify** req-b20031 (`configuration.md`) and req-a1m001
    (`meta-observability.md`), which reference `vela ship`.
  - **Modify** req-c0s001, req-c0j001 (`snapshots.md`), req-b0q001
    (`assertions.md`) and req-a0f003 (`query-protocol.md`), which reference
    the edge HTTPS leaf fan-out.
  - **Keep** local multi-node federation (req-q1p002). P1 moves
    `import::federation` and the `PartitionIdentity` disjointness checks
    into a retained federation module, and deletes only Hub storage and
    read paths and raw L0.
- **Release.** This is a semver-breaking v0.4.0 release. The published
  v0.3.0 config uses `deny_unknown_fields`, so removed sections fail
  `config check` with a migration message that names the replacement.
- **Removed from Rust (P1):**
  - the `[hub]` and `[relay]` sections, `hub_relay.rs` and their services
    wiring;
  - `/v1/import/batch` and `/v1/relay/*`;
  - raw L0 import and query;
  - `BatchTier::RawRelay` and `L0RecordV1`, plus `SourceRange` where it is
    only used by removed paths;
  - `contracts/l0-record-v1.json`, the relay and L0 vectors, and the
    corresponding OpenAPI paths and contract checks;
  - `vela ship`, replaced by `vela uplink`.
- **Removed from the edge (P1):**
  - relay, doorbell, D1 summary Hub, `/v1/usage*`, artifacts, and the D1
    migrations and Cron Triggers;
  - the HTTPS fan-out to leaf targets and static `AUTH` tokens.
- **Kept:**
  - `vela-wasm` (req-p3e001), which now carries the shared Hub logic;
- **Retired in Phase C (`chg-wxtb20`):**
  - the local HTTP `[query_api]`, `[artifacts_api]`, `[assertions_api]` and
    `[pins_api]` listeners (replaced by the P2 `SO_PEERCRED` Unix query socket
    for `vela uplink` and local `vela mcp --stdio` / CLI);
  - multi-tenant server-side artifacts (`req-b1c001..003`), to be replaced
    post-Phase E by a minimal single-owner Local Blob Store reachable through
    the same drill-down query socket.
- **ADR.** ADR-0009 is superseded by a new ADR, "Hub is Cloudflare-native;
  no raw off-host export", written in P1.
- **Phasing** (separate change packages, in order):
  1. P1: removal and requirement edits.
  2. P2: `vela serve` (transition sample, `trace_id` and fingerprint labels,
     dynamic-key idle clear, durable seq epoch, query socket and
     `ExecPolicy` extensions).
  3. P2: `vela uplink`.
  4. P3: Hub core.
  5. P4: drill-down and caller auth.
  6. P5: deployment and operator docs.

  P1 completes before P2 starts.
- **Upgrade.** On first start, `vela uplink` quarantines a v0.3 `vela ship`
  spool directory by renaming it with a `.v03-quarantine` suffix. It never
  reads that directory as a transition handoff.
- **Rollback.**
  - Before P1 merges, v0.3.x remains installable.
  - After that, rollback means pinning v0.3.x binaries and the previous
    Worker version. Operators keep the old D1 database, R2 bucket and
    bindings, without deleting them, until the rollback window closes.
  - The new Hub starts empty, so no Hub data needs migration.

## Delta

### ADDED req-h8b001: Cloudflare-native event Hub boundary

The Hub is one Cloudflare Worker with one `NodeDO` per enrolled host and one
`FleetDO`. It stores only alert instance state, silences, the host registry,
webhook outbox rows with one bounded redacted sample and `trace_id` per
transition, and audit entries. It never stores raw logs, traces, metrics or
artifacts and uses no D1, Queues, Cron Triggers or R2. `vela serve` opens no
non-loopback listener and holds no Hub credential; only `vela uplink`, under
its own UID, talks to the Hub over one outbound WebSocket.

- Verified-by: manual:Inspect Worker bindings and vela serve listeners; confirm no D1/R2/Queue bindings and no non-loopback socket.

### ADDED req-h8b002: Authenticated host handshake, addressing and placement

The host obtains a stateless Worker challenge
`ts ‖ rand ‖ HMAC(worker_secret, server_id ‖ ts ‖ rand)` and signs
`nonce ‖ server_id ‖ hub_origin ‖ "vela-hub-v1"` with its Ed25519 key in the
upgrade request. The Worker verifies MAC, freshness (≤ 60 s) and signature
against the enrolled key and `key_version` (bounded cache TTL) before calling
`idFromName(server_id)`; unenrolled identities never create a Durable Object.
The `NodeDO` rejects nonces with `ts` at or below `last_accepted_ts` and
rejects every connection when it holds a decommission tombstone. `server_id`
comes only from the handshake; `connection_id` is monotonic and frames or
closes from superseded connections never change state. No component addresses
a `NodeDO` before its host's first successful connect.

- Verified-by: manual:Worker tests for forged signature, expired or replayed nonce, unenrolled id, stale cached key after decommission, stale connection close after reconnect.

### ADDED req-h8b003: Idempotent transitions, epochs and reconnect reconciliation

`vela serve` persists a rule-config-independent `(seq_epoch, seq)` counter;
`seq_epoch` strictly increases and advances only when the counter is lost.
Every Firing/Resolved change is handed durably to `vela uplink`, independent of
local sink cooldowns. The `NodeDO` acks only after commit, acks-and-drops
frames from epochs below `current_epoch`, acks identical
`(seq_epoch, seq, payload_sha256)` again and treats a differing digest as a
conflict. Each connect sends an active-instance snapshot with
`(seq_epoch, as_of_seq)` and per-rule `warming`; absent instances resolve only
for non-warming rules, and same-epoch transitions at or below `as_of_seq` are
ignored.

- Verified-by: manual:Tests for retransmit, digest conflict, rule edit (same epoch), counter loss (new epoch) with stale backlog, cooldown-suppressed resolve, warming snapshot.

### ADDED req-h8b004: Notify decision and ordered leased outbox

A `NodeDO` commits the instance change and outbox row in one SQLite
transaction. A Firing notifies only on a real state change that is not
silenced and within the per-host rate limit; suppressed Firings coalesce into
one digest. A Resolved is always delivered when its Firing was delivered. The
outbox is FIFO per instance: only the oldest row may be claimed with a lease
before `fetch()`, rows superseded by a newer row for the same instance are
dropped before an attempt, bodies are immutable with `delivery_id = event_id`
and carry `(seq_epoch, seq)`, and signatures are computed per attempt. All
timers use one `due(kind, key, due_at)` table with
`setAlarm(min(due_at))`.

- Verified-by: manual:Tests for crash between commit and send, Firing retry racing a newer Resolved, Resolved under rate limit and new silence, dead-man and retry sharing the alarm.

### ADDED req-h8b005: Dead-man and fleet events without wake-ups

Durable Objects accept WebSockets with hibernation and run no timers.
Liveness uses `setWebSocketAutoResponse`. A connected `NodeDO` keeps a dead-man
due entry at `last_seen + dead_man_timeout`; on fire it compares
`max(last_frame, auto-response timestamp)` and, if stale, closes the socket and
raises `host_silent`, which resolves on the next successful handshake.
`FleetDO` raises and delivers `host_never_connected` through its own leased
outbox after an enrollment grace. Silences carry a monotonic version pushed by
`FleetDO` with alarm retries and pulled by each `NodeDO` on connect. A
post-deploy grace keyed on the persisted Worker version prevents false alerts
after deploys.

- Verified-by: manual:Tests for silent host (no FIN), Worker redeploy with host offline, never-connected host, missed silence push healed on reconnect.

### ADDED req-h8b006: Bounded drill-down through the host tunnel

Drill-down requests travel the host WebSocket as typed, prioritized, chunked,
cancellable frames (transitions before control before drill-down chunks).
`vela serve` exposes a dedicated Unix query socket for `vela uplink` and
enforces the hard `ExecPolicy` ceiling there (forced redaction, allowed ops and
streams, window, bytes, rows, deadline, concurrency, memory) so that a
compromised uplink or Hub cannot widen access or starve OTLP ingest. When
enabled, local blobs are reachable only this way.

- Verified-by: manual:Tests for policy ceiling enforcement on the serve side, oversized result chunking, cancellation, ingest under concurrent drill-down.

### ADDED req-h8b007: Standard caller authentication

Human access uses OIDC Authorization Code with PKCE (Hub as RP) and a cookie
session protected by SameSite, Origin and CSRF checks. API and agent access
uses JWT validation via JWKS or RFC 7662 introspection with audience and
scopes `query:read`, `alert:read`, `alert:silence`, mapped to a bounded
`ExecPolicy`. Sender-constrained tokens follow RFC 9449: the Hub verifies the
DPoP proof signature, `htm`, `htu`, `iat` window and `ath`, requires
`cnf.jkt` to match the proof key, and records the proof `jti` as single-use in
an auth Durable Object for the `iat` window. Provider-specific adapters live
outside this repository.

- Verified-by: manual:Tests for wrong audience, missing scope, replayed DPoP proof, mismatched cnf.jkt, reused access token with fresh proofs, CSRF/Origin rejection.

### ADDED req-h8b008: Decommission and Hub-unreachable fallback

Decommissioning marks the host in `FleetDO` and bumps its `key_version`. A
`NodeDO` that ever connected first emits `resolved(reason=decommissioned)` for
delivered firing instances, drains or hands its outbox to `FleetDO`, closes
sockets with 1008, deletes alarms and storage, and writes a tombstone; hosts
that never connected are handled in `FleetDO` only. `vela uplink` posts
`hub_unreachable` to a separately keyed local webhook when no handshake
completes or transitions stay unacked for N minutes (close codes other than
1000/1001/1008 count; 401/403/1008 never trigger), rate-limited, with a
recovery notice only after a delivered down notice.

- Verified-by: manual:Tests for decommission of a silent host with firing alerts, reconnect after decommission, Hub accepting upgrades but failing transitions, local internet outage.

## Verification

- Verified-by: manual:Design review of this architecture package before approval.
- Verified-by: check:check-spec
