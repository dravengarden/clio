---
type: adr
status: superseded
description: Permit raw L0 export only under explicit privacy, quota and recovery controls.
---

# ADR 0009 — Opt-in L0 off-host relay

## Status

Superseded by [ADR 0010](adr-0010-cloudflare-native-hub.md) in 0.4: raw export, the Relay and the Hub import were removed. Originally accepted. This supplies the privacy, quota and recovery contract that
[ADR 0008](adr-0008-export-delivery-tiers.md) requires before full export.

## Context

Raw records hold more sensitive detail than summaries and arrive in larger
bursts. Sharing a pool with alerts lets a burst starve them. A lossy row
cannot show which source records it covers, so a reader could count a
record twice or miss a gap.

## Decision

- **Privacy.** Raw export is off by default. The shipper needs
  `allow_raw_relay`, `raw_relay_ack_privacy` and an explicit
  `raw_relay_streams` list without wildcards. A Hub needs `allow_raw_l0` on
  both the listener and the token. A relay token can refuse raw batches.
  Records are scrubbed for credentials again before sealing. Scrubbing does
  not remove personal or business data.
- **Lossless payload.** Ship `l0_record_v1` items with the canonical origin,
  record and definition. Envelopes carry event-time bounds, the canonical
  node identity and a `source_range` with its epoch. Never strip that range.
- **Quota.** Raw batches have their own byte and batch pools on the Hub and,
  when configured, on the relay. They are evicted from the spool before any
  summary, episode or alert.
- **Recovery.** The Hub records expired event time and receipts durably in
  `l0-expiry.json` before unlinking a batch. Later queries report
  `l0_hub_retention_gap`. A late retry is acknowledged without restoring data.
- **Counting.** An aggregate uses one resolution per stream. Reads fail with
  `overlapping_partition` when raw ranges overlap or identity is unverifiable.
- **Edge.** The D1 summary Hub refuses raw batches with `403` and advertises
  `raw_l0_import_v1: false`. The R2 relay streams them without buffering.

## Edge tenant isolation

The R2 relay accounts every tier in one tenant quota because it never opens
a payload. Give raw traffic a dedicated tenant with its own producer and
drainer tokens, so a raw burst cannot consume alert capacity. Set
`allow_raw_l0` to `false` on tokens of the alert tenant. Run a separate
shipper with `raw_relay_only` for the raw tenant, with its own spool.

## Consequences

Enabling raw export stamps the canonical store identity on every shipped
tier. Add that identity to each relay and Hub token's
`authorized_node_ids` first, or alerts are refused and quarantined.

Hub answers are never complete proof of absence, since a Hub only knows what
arrived. Imported batches cannot be captured as a snapshot. A remote copy
doubles the retention surface, so deletion requests must cover the Hub and
the relay as well as the source.
