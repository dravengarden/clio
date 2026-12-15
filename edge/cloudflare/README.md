# Clio on Workers

Run `nix develop -c just check-edge` from the repository root. This builds the
release WASM module imported by `src/index.ts`, typechecks the Worker, then
runs Node 22 tests against that binary and the migration in SQLite. No npm
install is required. Copy `wrangler.toml.example` to a local Wrangler config,
supply R2 and D1 resources, apply `migrations/0001_initial.sql`, and configure
upstream request and body limits before enabling ingress.

## Authentication and delivery

Set the `AUTH` secret to a JSON array of records. Give each record its own
random `token`, a single `role`, `tenant_id` and `authorized_node_ids` array
(up to 16). Only an operator may have an empty list. Store secrets outside
source control. The operator has deployment-wide visibility.

| Role | Access |
| --- | --- |
| relay_producer | Push a JSON Batch or stream with the envelope header |
| relay_drainer | Lease and ACK a matching unexpired incarnation |
| hub_import | Submit JSON summaries when ENABLE_HUB is true |
| query_read | Capabilities, queries and opt-in MCP |
| doorbell | WebSocket upgrade for a listed tenant/node |
| operator_usage | Inspect and reconcile daily deployment costs |

Use [stream shipping](../../examples/ship-edge-stream.toml) for the relay.
A pending upload expires in 15 minutes. Published batches expire in one day,
with 60-second leases clipped to expiry. A failed delete remains queued for
cron. Keep polling even with Doorbell enabled. Set both ENABLE_DOORBELL and
DOORBELL_NODES and enable the binding and migration for wake hints.

## Summary scope

The Hub accepts the shipper's logs arrays, up to 8192 items in 16 five-minute
event buckets, each bucket at most 256 KiB. Use safe identifiers for service
names. The query surface covers one day and eight contribution rows per
query. Check coverage and reasons. Log results describe summaries, error
counts group by service, and status preserves measurement uncertainty.

For live logs or ungrouped counts, grant a query token `allowed_targets` and
configure the `TARGETS` secret as an object mapping each allowed ID to
`{url,token,node_id,tenant_id}`. Use verified HTTPS origins and authorized
nodes. Request `targets: {"mode":"ids","ids":["local","live"]}` to combine
Hub and live data for disjoint populations. Set `policy.max_bytes` per token
to limit output. MCP uses the same reader scope and protocol as native Clio.

## Costs

LIMITS sets per-UTC-day admission caps. Reserve headroom for 1024 D1 reads
and 128 writes per dispatch. The guard settles D1 statement metadata, R2
operations and uploaded bytes, and elapsed Doorbell call time. An interrupted
dispatch can leave its reservation charged until rollover. Cron has its own
budget. Only authorized producers with `allow_emergency_l3_alert` can use
EMERGENCY_LIMITS for verified JSON alerts up to 4096 bytes. Raw streams
never qualify.

The estimates exclude the guard's own bookkeeping and requests rejected
before dispatch. Use WAF admission for incoming requests. Reconcile using
operator-verified cumulative provider snapshots. Use UTC day boundaries
and decimal strings for large counters and revisions. Supply `reported_local`
to identify the cumulative local counters included in a snapshot. Otherwise
local deltas remain outstanding. Set `complete` only when all eight provider
counters have been verified. The Worker checks scope, shape, window,
completeness and revision and trusts the operator for provider provenance.
