---
type: living
status: current
description: Define bounded asynchronous delivery, filtering, accounting and retry behavior.
---

# Remote sink delivery

### req-b20015: Local-first isolation

Remote delivery defaults to disabled. Until Phase D moves notification handoff
to `vela uplink`, the collector notifies configured webhook sinks for both
accepted logs matching the severity floor and live rule transitions (`Firing`
and `Resolved` across log, metric, and span rules, via `on_transition`). Sinks
use independent worker queues, sharing immutable references and using
nonblocking queue admission. A full or closed queue or exceeded 8 MiB per-sink
queued-byte budget drops the outbound job, not its local evidence.

- Verified-by: `test:rust/crates/vela-server/src/remote.rs::webhook_sink_signs_verifies_and_respects_budget_only_on_delivery`
- Verified-by: `manual:Verify log, metric, and span rule Firing/Resolved transitions continue to deliver through remote.webhook until Phase D uplink replaces it.`

### req-b20016: Explicit outbound selection

Webhook routes require an error/fatal severity floor (defaulting to fatal) for
direct log alerts, and deliver live rule transitions (`Firing`/`Resolved`).
Dynamic outbound attributes are allowlisted, with an empty list dropping
dynamic attributes by default. Sanitize outbound values and diagnostics; raw
local records are not wholesale alert payloads.

- Verified-by: `test:rust/crates/vela-server/src/remote.rs::text_only_severity_triggers_alert_and_redacts_nested_secrets`

### req-b20017: Transport and budgets

Signed webhooks use the capped event envelope, episode cooldown, and hourly
event budgets; webhook event budget is charged on successful delivery.

- Verified-by: `test:rust/crates/vela-server/src/remote.rs::webhook_sink_signs_verifies_and_respects_budget_only_on_delivery`

### req-b20018: Settlement and shutdown

Every admitted job has a settlement permit accounting for queued bytes, backlog and
outstanding work. Rejected admission is not abandoned work. Completion or abandonment
releases the permit; shutdown closes admission, waits for workers within a deadline,
requests cancellation if needed and reports abandoned plus still-unsettled jobs. Failed
or unjoined workers prevent a clean drain.


### req-b20020: Delivery observability

Expose per-sink sent, retried, dropped, rejected, backlog, last successful
delivery time and last error via stats. Redact diagnostics rather than expose
endpoint credentials or downstream response secrets. A successful local ingest
is not a guarantee of remote delivery.

- Verified-by: `test:rust/crates/vela-server/src/server.rs::stats_response_with_configured_sink_matches_openapi_schema`
