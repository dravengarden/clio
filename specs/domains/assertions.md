---
type: living
status: current
description: Specify bounded read-only PlanV1 execution over QueryV1.
---

# Bounded query plans

### req-b0q002: Bounded read-only `OperationV1::Plan`

Expose bounded read-only `OperationV1::Plan` (capability `plan_v1`) via
`QueryV1`, `vela-query`, `vela exec`, CLI, and the 5-tool read-only `vela-mcp`
(`vela_query` + `vela_describe` stubs, strictly 5 tools), reusing Vela's
compute engine with zero new query DSL syntax:
- Represent the inline plan in `vela-core` as a bounded JSON `Value`
  (`<= 48 KiB` serialized so complete requests fit inside the 65,536-byte
  transport ceiling across `vela exec` and stdio MCP), decoded into
  `vela_compute::PlanV1` and compiled/executed via `vela-cel` (`cel-v1`) and
  `vela-compute` inside `vela-query` across both local log streams and
  full-mode trace streams (`resolve_log_dirs` + `resolve_trace_dirs`).
- Preserve checked `i128` accumulation in `vela-compute` integer `Sum`
  reduction (`reduce.rs`) and retained `vela_core::protocol::tag_integers`
  encoding so `OperationV1::Plan` emits exact decimal-string `sum_exact` and
  tagged `> 2^53` integers alongside `count`, `count_if`, `min`, `max`,
  `first`, `last`, `histogram`, and `Track` outputs without spurious `i64`
  overflow.
- Enforce strictly read-only execution: reject any plan declaring webhooks,
  remote sinks, durable decision writes, or external side effects before
  execution (`invalid_argument`). Reject `evaluation_ms` exceeding the
  authorized policy window; if any plan window extends outside
  `[query.range.from_ms, query.range.to_ms)`, mark affected window outputs
  `coverage: "partial"` with reason `window_exceeds_query_range`.
- Enforce effective limits via the retained single-owner `ReadAdmissionPolicy`
  (`caller QueryBudget ∩ ExecPolicy ∩ vela-compute` state/row/CPU ceilings).
  Across multi-target fan-out, return explicit per-target results
  (`merge_mode: "per_target"`).

- Verified-by: `test:rust/crates/vela-mcp/src/lib.rs::mcp_exposes_five_readonly_tools_and_enforces_discovery_size_caps`
- Verified-by: `test:rust/crates/vela-compute/src/reduce.rs::assertion_plan_sum_preserves_wide_integer`
- Verified-by: `manual:Standalone OperationV1::Plan tests verify log and full-trace scanning, >2^53 tagged integers, wide sums, window coverage degradation, and per-target fan-out after Compare removal.`
- Verified-by: `check:check`
