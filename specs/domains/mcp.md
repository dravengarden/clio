---
type: living
status: current
description: Specify five read-only tools, progressive discovery and bounded evidence.
---

# Read-only Vela MCP

Discover `assertions`, `plan` and `compare` through `vela_describe`. Send a complete QueryV1 to `vela_query` for explicit ranges and budgets. Assertion writes and pins are outside MCP.

Use topic `snapshot` to discover [capture and replay](snapshots.md), and topic `assertions` for semi and left joins. Both run through `vela_query`. Pin changes stay with the operator CLI and `[pins_api]`.

Use `vela_describe` with topic `records` to discover projection and pagination. Both records and trace continuations use `vela_query`. Reuse the same explicit time bounds and budget on every page.

### req-m1p001: Read-only 5-tool Vela MCP server

Provide `vela mcp --stdio` backed by the `vela-observability-mcp` (`vela_mcp`) crate calling
`vela_query` in-process (never spawning CLI subprocesses). Expose exactly five strictly
read-only MCP tools with zero mutating, administrative, or shell-execution capabilities:
1. `vela_describe`: progressive discovery returning a `<= 1 KiB` root catalog
   (available operations, authorized targets, defaults) or a `<= 1.5 KiB`
   compact TypeScript type stub plus limits/facets for a requested topic or
   operation. Invalid arguments on other tools return a concise error with the
   matching compact stub for one-turn self-correction.
2. `vela_status`: bounded entry-point health overview (`<= 4 KiB` default)
   returning per-service state, RED snapshot, open episodes, and freshness.
3. `vela_query`: canonical read-only execution of `QueryV1` across local or
   authorized remote targets with explicit opt-in `encoding: "rows"`.
4. `vela_evidence`: authorized drill-down by `EvidenceRef`, `episode_key`,
   `error_group`, `trace_id`, or policy-enabled `artifact_id` (requiring
   explicit `allow_artifact_evidence: true`, scoped strictly to server-bound
   `tenant_id`, enforcing `max_bytes` against final serialized response JSON
   with `offset`/`next_offset`; Edge MCP returns explicit `unsupported_on_edge`
   rather than falling back to logs) returning a deterministic bounded incident
   packet or bounded artifact preview (`<= 8–16 KiB` default, hard ceiling
   `64 KiB`, `summary` vs `diagnostic` views; `full` requires explicit policy
   opt-in).
5. `vela_job`: status retrieval or caller-owned cancellation for asynchronous
   or partial-continuation diagnostic handles.

Enforce Compact JSON (no indentation, semantic key order, preserving `false`
and `0`, explicit `"[redacted]"` for redacted projected fields, no duplicate
`structuredContent` + JSON `text` payloads, no TOON/TRON), escape control
characters and bound untrusted string fields, mark every telemetry response
with `telemetry_untrusted: true`, construct follow-up handles exclusively from
typed identifiers, and enforce effective permissions as
`caller ∩ coordinator ∩ target policy ∩ budget`.

- Verified-by: `test:rust/crates/vela-cli/tests/query_exec_mcp.rs::mcp_stdio_read_only_bounded_session`
- Verified-by: `test:rust/crates/vela-mcp/src/lib.rs::mcp_exposes_five_readonly_tools_and_enforces_discovery_size_caps`
- Verified-by: `test:rust/crates/vela-mcp/src/lib.rs::mcp_query_evidence_and_columnar_rows_scrub_and_bound_outputs`
- Verified-by: `test:rust/crates/vela-cli/tests/query_exec_mcp.rs::artifact_cli_and_final_rpc_preview_budget`
- Verified-by: `check:check-edge`
