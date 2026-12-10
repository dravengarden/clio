---
type: living
status: current
description: Define bounded asynchronous delivery, filtering, accounting and retry behavior.
---

# Remote sink delivery

### req-b20015: Local-first isolation

Remote delivery defaults to disabled. The collector notifies observers for accepted logs
and metrics only, after local append or confirmed interval commit and reservation
settlement. Metric observer delivery is suppressed when the request has a retryable or non-retryable storage-failure flag. Sinks use independent worker queues, sharing immutable record references and
using nonblocking queue admission. A full or closed queue or exceeded 8 MiB per-sink
queued-byte budget drops the outbound job, not its local evidence.

### req-b20016: Explicit outbound selection

OTLP metric sinks require a nonempty metric-name allowlist and forward only matching
names. OTLP log, webhook and command routes require an error/fatal severity floor
(webhook and command default to fatal). Dynamic outbound attributes are allowlisted,
with an empty list dropping dynamic attributes by default. Sanitize outbound values and
diagnostics; raw local records are not wholesale alert payloads.

- Verified-by: `test:rust/crates/clio-server/src/remote.rs::sanitize_otlp_metric_enforces_allowlist_on_resource_and_scope_attrs`
- Verified-by: `test:rust/crates/clio-server/src/remote.rs::text_only_severity_triggers_alert_and_redacts_nested_secrets`

### req-b20017: Transport and budgets

OTLP delivery uses protobuf, optionally gzip, and a configurable flush interval and
hourly byte budget debited for each delivery attempt. Signed webhooks use the capped
event envelope and episode cooldown and hourly event budgets; webhook event budget is
charged on successful delivery. Command sinks invoke configured argv with a bounded
timeout rather than an implicit shell.

- Verified-by: `test:rust/crates/clio-server/src/remote.rs::command_sink_returns_within_deadline_when_detached_descendant_holds_stderr`

### req-b20018: Settlement and shutdown

Every admitted job has a settlement permit accounting for queued bytes, backlog and
outstanding work. Rejected admission is not abandoned work. Completion or abandonment
releases the permit; shutdown closes admission, waits for workers within a deadline,
requests cancellation if needed and reports abandoned plus still-unsettled jobs. Failed
or unjoined workers prevent a clean drain.

### req-b20019: OTLP acknowledgment and retry

Only HTTP 429, 502, 503 and 504 are retryable OTLP status codes. In particular HTTP 500
is permanent, because a receiver may have made deltas visible before reporting a
durability failure. A malformed or unreadable successful HTTP OTLP acknowledgment is
indeterminate and must not increment sent or be retried as a known rejection. Valid
partial success records downstream rejections without replaying the entire payload.
Retryable OTLP delivery uses at most three attempts, bounded backoff and considers
Retry-After. For metrics, a transport failure not classified as definitely before send
is indeterminate and is not retried; logs may retry transport failures.

- Verified-by: `test:rust/crates/clio-server/src/remote.rs::round8_diagnostic_text_scrubs_folded_credential_header_continuations`
- Verified-by: `test:rust/crates/clio-server/src/remote.rs::malformed_otlp_ack_is_indeterminate_and_does_not_increment_sent`
- Verified-by: `test:rust/crates/clio-server/src/remote.rs::retry_after_parses_all_rfc7231_dates_and_obeys_backoff_floor`

### req-b20020: Delivery observability

Expose per-sink sent, retried, dropped, rejected, backlog, last successful delivery time
and last error via stats. Redact diagnostics rather than expose endpoint credentials or
downstream response secrets. A successful local ingest is not a guarantee of remote
delivery.

- Verified-by: `test:rust/crates/clio-server/src/server.rs::stats_response_with_configured_sink_matches_openapi_schema`
- Verified-by: `test:rust/crates/clio-server/src/remote.rs::round15_multiline_secret_linear_redaction_and_protojson_partial_success`
