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
| `vela uplink` | host, separate UID | Holds the per-host Ed25519 key. Keeps one outbound WebSocket to the Hub. Forwards transitions and snapshots. Executes Hub drill-down through the query socket. Owns the fallback webhook. Replaces `vela ship`; reuses `vela-spool` for the durable handoff. |
| Hub Worker | Cloudflare | Entry, caller auth, server handshake verification, routing, static dashboard assets. |
| `NodeDO` | Cloudflare, one per enrolled host | Holds that host's hibernating WebSocket, alert instance state, notify decision, webhook outbox, dead-man for that host, and drill-down proxy. |
| `FleetDO` | Cloudflare, one | Host registry (enroll, decommission, enrolled public keys), global silences, listing index, and never-connected detection. Cold; woken only by admin actions and a sparse alarm. |
| Auth DO | Cloudflare, optional | Durable single-use `jti` replay store, used only when the configured identity provider issues sender-constrained (proof-of-possession) tokens. |

The Hub stores **no** raw logs, traces, metrics or artifacts. It does not use
D1, Queues, Cron Triggers or R2.

### Invariants

1. **Authenticate before addressing.**
   - The Worker verifies the server handshake before it calls
     `idFromName(server_id)`. Enrolled public keys are cached from FleetDO.
     An unenrolled `server_id` never creates a Durable Object.
   - `server_id` comes only from the authenticated handshake, never from a
     payload.
   - `connection_id` is assigned only after verification and increases
     monotonically. A stale socket can never evict the live one.
2. **Placement.** Nothing addresses a NodeDO before its host's first
   successful connect (`first_connected_at`). The NodeDO is therefore created
   near its host.
3. **Single writer per host.** All alert state for a host lives in that
   host's NodeDO. A NodeDO commits an instance transition and its outbox row
   in one SQLite transaction before it acks the server.
4. **Idempotent transitions.**
   - Each transition is keyed `(seq_epoch, seq, payload_sha256)`. A repeat
     with the same digest is acked. A repeat with a different digest is a
     conflict.
   - `vela serve` persists the counter independently of rule config, so rule
     edits or a checkpoint loss cannot reset it. State loss starts a new
     `seq_epoch`.
   - Every Firing↔Resolved change is forwarded, regardless of the local
     sink cooldown.
5. **Reconnect reconciliation.**
   - On every connect the server sends an active-instance snapshot with
     `(seq_epoch, as_of_seq)` and a per-rule `warming` flag.
   - Instances absent from the snapshot resolve only for rules that are not
     warming.
   - Snapshot-implied changes are ordered against seq: transitions with
     `seq <= as_of_seq` in the same epoch are ignored.
6. **Notify decision.** The NodeDO notifies only when all of these hold:
   - the instance state actually changed;
   - no matching silence;
   - within the per-host rate limit.
7. **Outbox.**
   - Each row is claimed with a lease (`claimed_by`, `lease_until`) in SQLite
     before `fetch()`.
   - The stored body is immutable, with `delivery_id = event_id`. Timestamp
     and HMAC signature are computed per attempt.
   - A newer state supersedes only unclaimed rows of the same instance.
   - Silence is re-checked before each send.
   - Retries use the NodeDO alarm.
8. **Dead-man.**
   - Each connected NodeDO keeps one alarm armed at
     `last_seen + dead_man_timeout`. Alarms survive hibernation and deploys.
   - When the alarm fires, the NodeDO compares
     `max(last_frame, getWebSocketAutoResponseTimestamp)`. If that is stale,
     it closes the socket (1001) and fires a `host_silent` alert through
     invariant 6.
   - Liveness uses `setWebSocketAutoResponse` ping/pong and never wakes the
     DO.
   - FleetDO's sparse alarm fires `host_never_connected` for enrolled hosts
     past an enrollment grace.
   - A post-deploy grace applies, keyed on the persisted Worker version id.
9. **Hibernation first.**
   - Durable Objects use `ctx.acceptWebSocket`, with no timers or intervals.
   - There are no periodic heartbeat frames. Host status (spool backlog,
     drops) rides on transitions or is read by drill-down.
10. **Drill-down.**
    - Requests are read-only and bounded. They go over the host's WebSocket
      as typed, prioritized, chunked and cancellable frames:
      transitions > control > drill-down chunks.
    - The query socket in `vela serve` enforces the hard `ExecPolicy`
      ceiling: forced redaction, allowed ops and streams, window, bytes,
      rows, deadline, concurrency and memory. `vela uplink` is not trusted
      to enforce it.
    - Query execution must not starve OTLP ingest.
    - Artifacts are fetched only this way.
11. **Caller auth.** This uses standard protocols only:
    - humans: OIDC Authorization Code with PKCE, with the Hub as RP and a
      cookie session protected by SameSite, Origin and CSRF checks;
    - API and agents: JWT (JWKS) or RFC 7662 introspection;
    - scopes: `query:read`, `alert:read`, `alert:silence`.

    Sender-constrained tokens use the auth DO for `jti` replay. Any
    provider-specific adapter lives outside this repository.
12. **Decommission.** FleetDO marks the host decommissioned and revokes its
    key. The NodeDO closes all sockets (1008), runs `deleteAlarm()` and then
    `deleteAll()`.
13. **Fallback webhook (Hub liveness).** `vela uplink` posts `hub_unreachable`
    to a separately keyed local webhook:
    - only on transport errors, timeouts or 5xx, never on
      401/403/1008;
    - rate-limited;
    - with a recovery notice only after a successfully delivered down notice.

### Cost model (to verify against current Cloudflare pricing during implementation)

Five hosts, idle fleet:

- About 8.6k dead-man alarm wakes per host per month.
- Transitions: tens per day.
- Drill-downs on demand.

All of this is within the Workers Paid included allowances for requests,
duration and SQLite rows. Hibernation is mandatory: a non-hibernating
WebSocket DO costs about 330k GB-s per host per month.

## Migration / Compatibility

- **Release.** This is a semver-breaking v0.4.0 release. The published
  v0.3.0 config uses `deny_unknown_fields`, so removed sections fail
  config check with a migration message that names the replacement.
- **Removed from Rust:**
  - the `[hub]` and `[relay]` sections, `hub_relay.rs` and their services
    wiring;
  - `/v1/import/batch` and `/v1/relay/*`;
  - raw L0 import and query (`vela-query` `l0.rs` and `import.rs`);
  - `BatchTier::RawRelay`, `L0RecordV1` and `SourceRange` where they are
    only used by removed paths;
  - `contracts/l0-record-v1.json`, the relay and L0 vectors, and the
    corresponding OpenAPI paths and contract checks;
  - `vela ship`, replaced by `vela uplink`.
- **Removed from the edge:**
  - relay, doorbell, D1 summary Hub, usage and cost (`/v1/usage*`),
    artifacts, and the D1 migrations and Cron Triggers;
  - the HTTPS fan-out to leaf targets and static `AUTH` tokens.
- **Kept:**
  - `vela-wasm` (req-p3e001), which now carries the shared Hub logic;
  - the local `[query_api]`, `[artifacts_api]`, `[assertions_api]` and
    `[pins_api]` (req-p2s002 and others);
  - server-side artifacts (req-b1c001..003);
  - `vela-spool` and its cursors (req-p2s001, req-a0f002), repurposed for
    the transition handoff in a follow-up change.
- **Specs.**
  - ADR-0009 is superseded by a new ADR, "Hub is Cloudflare-native; no raw
    off-host export".
  - Spec files are not deleted wholesale. Retained requirements stay in
    place.
  - `serverless-edge.md` is rewritten around `vela-wasm` plus a pointer to
    `hub.md`.
- **Phasing** (separate change packages, in order):
  1. P1: removal (this package's REMOVED set plus code).
  2. P2: `vela serve` (transition sample, `trace_id` and fingerprint labels,
     dynamic-key idle clear, durable seq epoch, query socket and
     `ExecPolicy` extensions).
  3. P2: `vela uplink`.
  4. P3: Hub core (Worker, NodeDO, FleetDO, handshake, alert model, outbox,
     dead-man).
  5. P4: drill-down and caller auth.
  6. P5: deployment and operator docs.

  P1 completes before P2 starts.
- **Rollback.** Before P1 merges, v0.3.x remains installable. After that,
  rollback means pinning v0.3.x binaries and the old Worker version. No
  Hub data needs migration, because the new Hub starts empty.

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

The Worker verifies an Ed25519 signature over a Worker-issued nonce against the
enrolled public key before calling `idFromName(server_id)`; unenrolled or
decommissioned identities never create a Durable Object. `server_id` comes only
from the handshake. `connection_id` is assigned after verification and is
monotonic; a close or frame from a superseded connection never changes state.
No component addresses a `NodeDO` before its host's first successful connect.

- Verified-by: manual:Worker tests for forged signature, unenrolled id, replayed nonce, stale connection close after reconnect.

### ADDED req-h8b003: Idempotent transitions and reconnect reconciliation

`vela serve` persists a rule-config-independent `(seq_epoch, seq)` counter and
hands every Firing/Resolved change durably to `vela uplink`, independent of
local sink cooldowns. The `NodeDO` acks a transition only after committing it;
an identical `(seq_epoch, seq, payload_sha256)` is acked again, a differing
digest is a conflict. Each connect sends an active-instance snapshot with
`(seq_epoch, as_of_seq)` and per-rule `warming`; absent instances resolve only
for non-warming rules, and transitions at or below `as_of_seq` in the same
epoch are ignored.

- Verified-by: manual:Tests for retransmit, digest conflict, rule edit (new epoch), cooldown-suppressed resolve, warming snapshot.

### ADDED req-h8b004: Notify decision and leased webhook outbox

A `NodeDO` commits the instance change and outbox row in one SQLite
transaction and notifies only on a real state change that is not silenced and
within the per-host rate limit. Rows are claimed with a lease before `fetch()`,
keep an immutable body with `delivery_id = event_id`, are signed per attempt,
re-check silences before sending, are superseded only while unclaimed, and
retry via the Durable Object alarm.

- Verified-by: manual:Tests for crash between commit and send, concurrent alarm retry, silence added while queued, receiver downtime beyond signature skew.

### ADDED req-h8b005: Dead-man without wake-ups

Durable Objects accept WebSockets with hibernation and run no timers.
Liveness uses `setWebSocketAutoResponse`. Each connected `NodeDO` keeps one
alarm at `last_seen + dead_man_timeout`; on fire it compares
`max(last_frame, auto-response timestamp)` and, if stale, closes the socket
and raises `host_silent`. `FleetDO` raises `host_never_connected` after an
enrollment grace. A post-deploy grace keyed on the persisted Worker version
prevents false alerts after deploys.

- Verified-by: manual:Tests for silent host (no FIN), Worker redeploy with host offline, never-connected host, hibernation wake.

### ADDED req-h8b006: Bounded drill-down through the host tunnel

Drill-down requests travel the host WebSocket as typed, prioritized, chunked,
cancellable frames (transitions before control before drill-down chunks).
`vela serve` exposes a dedicated Unix query socket for `vela uplink` and
enforces the hard `ExecPolicy` ceiling there (forced redaction, allowed ops and
streams, window, bytes, rows, deadline, concurrency, memory) so that a
compromised uplink or Hub cannot widen access or starve OTLP ingest. Artifacts
are reachable only this way.

- Verified-by: manual:Tests for policy ceiling enforcement on the serve side, oversized result chunking, cancellation, ingest under concurrent drill-down.

### ADDED req-h8b007: Standard caller authentication

Human access uses OIDC Authorization Code with PKCE (Hub as RP) and a cookie
session protected by SameSite, Origin and CSRF checks. API and agent access
uses JWT validation via JWKS or RFC 7662 introspection with audience and
scopes `query:read`, `alert:read`, `alert:silence`, mapped to a bounded
`ExecPolicy`. Sender-constrained tokens record single-use `jti` in an auth
Durable Object. Provider-specific adapters live outside this repository.

- Verified-by: manual:Tests for wrong audience, missing scope, replayed jti, CSRF/Origin rejection.

### ADDED req-h8b008: Decommission and Hub-unreachable fallback

Decommissioning marks the host in `FleetDO`, revokes its key, closes its
sockets with 1008, deletes its alarm and then its storage. `vela uplink` posts
`hub_unreachable` to a separately keyed local webhook only on transport
errors, timeouts or 5xx (never 401/403/1008), rate-limited, and sends a
recovery notice only after a delivered down notice.

- Verified-by: manual:Tests for decommission with live socket and pending alarm, revoked key, local internet outage, Hub outage and recovery.

### REMOVED req-p2s003 @ sha256:6f5c9c2204f1: Atomic batch_id idempotent Hub import and self-hosted Forward Relay

### REMOVED req-c0r001 @ sha256:08aadf146572: Explicit opt-in L0 off-host shipping, Relay, and Native Hub import/query contract (ADR-0009, `raw_l0_import_v1`)

### REMOVED req-p3e002 @ sha256:6e4ca98339b3: Stateless Cloudflare Worker and R2 Forward Relay

### REMOVED req-p3e003 @ sha256:fde3cb898922: Serverless Summary Hub and read-only WASM Query/MCP API

### REMOVED req-p3e004 @ sha256:c9116c902d34: Opt-in Hibernating Doorbell DO and serverless cost guardrails

### REMOVED req-b1c004 @ sha256:144a10c5195f: Opt-in Cloudflare Edge R2 Artifact pass-through, cumulative quotas, and zero-break CostGuard


## Verification

- Verified-by: manual:Design review of this architecture package before approval.
- Verified-by: check:check-spec
