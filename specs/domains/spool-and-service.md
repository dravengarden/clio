---
type: living
status: current
description: Define the separated read-only query and MCP service.
---

# Service contracts

Raw records never leave the host ([ADR 0010](../decisions/adr-0010-cloudflare-native-hub.md)). [Multi-window burn rates](burn-rates.md) are specified separately.

The [artifact listener](artifacts.md) authenticates opaque transfers independently.

The optional [assertion listener](assertions.md) binds its own socket and admission limits. Its writer and administrator tokens select a tenant independently of the query listener.


### req-p2s002: Separated read-only Query API and Streamable HTTP MCP

Extend `vela serve` with an opt-in, disabled-by-default `[query_api]` surface
bound to an independent TCP or Unix listener isolated from OTLP ingress
(`:4318`) with separate connection, body-byte, concurrency, and deadline
semaphores so diagnostic bursts never contend with OTLP ingestion (`I5`).
Require explicit bearer-token authentication (`bearer_token_file` or named
`[[query_api.tokens]]` entries mapping each token to a server-bound `tenant_id`,
authorized target scope, and read-only policy bounds) for non-loopback binds
and fail closed on misconfiguration, missing secrets, or unauthorized requests.

Propagate one immutable server-bound authenticated execution context across all
query and MCP paths (including `vela_evidence`, `vela_job` ownership, and
federation target filtering), overriding any client-supplied `tenant_id`:
- `GET /v1/capabilities`: returns `ExecHelloV1` version, supported operations,
  node identity, and enforced budget ceilings.
- `POST /v1/query`: accepts canonical `QueryV1` JSON, enforces `QuotaPolicy`
  and read-only policy limits, and returns canonical `ResultV1` JSON.
- `POST /v1/mcp` (opt-in `enable_mcp`): exposes the strictly read-only 5-tool
  JSON-RPC 2.0 MCP surface (`vela_describe`, `vela_status`, `vela_query`,
  `vela_evidence`, `vela_job`) with identical Compact JSON, discovery byte
  caps, redaction, and `telemetry_untrusted: true` invariants, validating
  `Origin` (including loopback DNS-rebinding checks) and `MCP-Protocol-Version`,
  returning `202 Accepted` for JSON-RPC notifications and `405 Method Not
  Allowed` on `GET /v1/mcp`.

- Verified-by: `test:rust/crates/vela-cli/tests/query_service.rs::listener_preflight_fails_closed`
- Verified-by: `test:rust/crates/vela-cli/tests/query_service.rs::authenticated_http_requires_verified_origin`
- Verified-by: `test:rust/crates/vela-cli/tests/query_service.rs::isolated_query_api_and_mcp`



