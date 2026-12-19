---
type: living
status: current
description: Specify live OpenAPI webhook envelopes, signing and offline evidence selectors.
---

# Signed webhooks and evidence references

### req-b20021: Wire event

The outbound Delivery App contract is [OpenAPI](../../spec/openapi.yaml) and
its deterministic [signed vector](../../spec/vectors/webhook-signed.json). An
event carries event ID, occurrence timestamp, kind (alert or test), state
(firing or resolved), error/fatal severity, machine, service, episode key,
summary, scalar attributes, and an evidence reference; event name is optional.
To support domain-neutral external delivery apps without coupling Vela to any
notification provider, an event may also carry optional additive `generation`
(positive integer recurrence counter separating new incidents from delivery
retries), `tier` (`l2` or `l3`), bounded `routing_hints` (such as generic
triage or meta-alert routing labels), and `suggested_queries` (bounded typed
query references derived solely from typed identifiers/hashes, never raw
telemetry text). Event IDs are 8–128 bytes, episode keys at most 256 bytes,
and summaries at most 512 bytes. Unknown fields are rejected. Validate the
event and its evidence reference before delivery while preserving full v1
vector compatibility when additive fields are absent.

- Verified-by: `test:rust/crates/vela-server/src/remote.rs::webhook_sink_signs_verifies_and_respects_budget_only_on_delivery`
- Verified-by: `test:rust/crates/vela-core/src/webhook.rs::validates_openapi_webhook_vector`
- Verified-by: `test:rust/crates/vela-core/src/webhook.rs::additive_delivery_app_fields_and_vela_locator_validate_within_cap`

### req-b20022: Bounded sanitized envelope

The serialized event is at most 4,096 bytes, or a lower configured cap. Redact sensitive
summary and attribute values, bound summary and episode key, and omit attributes that do
not fit. Reject an envelope that cannot fit rather than sending an invalid or oversized
event.

- Verified-by: `test:rust/crates/vela-core/src/webhook.rs::sanitized_enforces_redaction_and_strict_size_cap`

### req-b20023: Signature and reception

Send and accept `X-Vela-Delivery-Id`, `X-Vela-Timestamp`, and
`X-Vela-Signature` (legacy `X-Clio-*` headers are retired). The signature is
`sha256=` followed by 64 lowercase hexadecimal characters encoding HMAC-SHA256
over the exact timestamp bytes, a dot, and the raw body. Receivers check the
raw body size before hashing, accept only 10–13 ASCII decimal timestamp digits
interpreted as Unix seconds within the configured skew window, verify the MAC
in constant time, validate the parsed event and require the delivery ID to
equal the authenticated event ID. Timestamp validation bounds replay age; it is
not delivery-ID deduplication.

- Verified-by: `test:rust/crates/vela-server/src/webhook.rs::matches_deterministic_openapi_signing_vector`
- Verified-by: `test:rust/crates/vela-server/src/webhook.rs::verify_webhook_rejects_oversized_body_before_hashing`
- Verified-by: `test:rust/crates/vela-server/src/webhook.rs::verify_webhook_enforces_exact_10_to_13_ascii_digit_timestamp`

### req-b20024: Live evidence reference

Require machine and service (1–128 bytes each), RFC3339 from/to with from no
later than to, optional 32-character lowercase hexadecimal trace ID, and 1–8
hints. Each hint has a kind (`log_fs`, `journald`, `trace`, or `vela`;
`victoria_logs` and legacy `clio` are retired) and nonempty locator up to 512
bytes; `vela` locators use the canonical `vela://<target>/<signal>/<stream>`
selector form for multi-node evidence resolution without exposing arbitrary
filesystem paths or shell commands. Optional `service_redacted` explicitly marks
an opaque service selector rather than a literal service name.

- Verified-by: `test:rust/crates/vela-core/src/webhook.rs::validates_openapi_webhook_vector`
- Verified-by: `test:rust/crates/vela-core/src/webhook.rs::additive_delivery_app_fields_and_vela_locator_validate_within_cap`

### req-b20025: Evidence query selection

Use structured argv for diagnostics; shell-quote only for human display. Prefer the
first log_fs hint, requesting its directory and the recorded time window. For shared
overflow streams, use exact service equality for literal names and the writer-owned
service ID for redacted selectors; do not trust producer attributes as writer metadata.
A dedicated opaque service directory already isolates its service. Without a log_fs
hint, use trace ID if present, otherwise service query.

- Verified-by: `test:rust/crates/vela-core/src/webhook.rs::shell_quotes_untrusted_service_and_paths`
- Verified-by: `test:rust/crates/vela-core/src/webhook.rs::round8_evidence_ref_exact_other_filter_and_legacy_redacted_service_id`
- Verified-by: `test:rust/crates/vela-core/src/webhook.rs::literal_redacted_service_in_other_uses_service_flag_and_isolates_writer_selector`

### req-4v7k8p: Standalone evidence reference contract

The standalone schema (`contracts/evidence-ref.json`) mirrors the OpenAPI
`EvidenceRef` (with `EvidenceHint` kinds restricted to `log_fs`, `journald`,
`trace`, and `vela`) and OpenAPI (`spec/openapi.yaml`) documents only active
ingest and operational endpoints (`/v1/logs`, `/v1/metrics`, `/v1/traces`,
`/healthz`, `/stats`, and `webhooks.velaAlert`), removing `/v1/query`,
`/v1/mcp`, `/v1/capabilities`, `/v1/assertions*`, `/v1/artifacts*`, and
`/v1/pins*`. Versioned `contracts/query-v1.json` specifies the canonical
`QueryV1` / `ResultV1` wire contract without `assertions`, `compare`,
`tenant_id`, or `SnapshotFrontierV1`; deleted standalone schemas
(`assertion-v1.json`, `artifact-v1.json`, `snapshot-frontier-v1.json`) are
retired. The contract gate (`scripts/check-openapi-contract.py`) verifies
positive schema parity for `QueryV1`, `EvidenceRef`, and `WebhookEvent`
independently of removed HTTP routes and asserts that removed paths,
operations, and fields are absent.

- Verified-by: `test:rust/crates/vela-core/src/webhook.rs::evidence_ref_serialization_matches_standalone_contract`
- Verified-by: `check:check-spec`
- Verified-by: `test:rust/crates/vela-core/src/protocol.rs::query_v1_canonical_hash_and_half_open_bounds`
