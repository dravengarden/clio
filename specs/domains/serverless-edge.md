---
type: living
status: current
description: Define the vela-wasm bridge shared with serverless runtimes.
---

# Serverless edge

`vela-wasm` exposes `vela-core` validation, hashing, status and merge primitives to
JavaScript runtimes with the same semantics as native code. The Cloudflare-native Hub
([ADR 0010](../decisions/adr-0010-cloudflare-native-hub.md)) will use it; no legacy edge
Worker remains.

### req-p3e001: Zero-dependency vela-wasm bridge over vela-core

Provide the `vela-observability-wasm` (`vela_wasm`) crate (`cdylib` targeting
`wasm32-unknown-unknown` plus native `rlib` for unit tests) depending strictly
on existing workspace crates (`vela-observability-core`, `serde`, `serde_json`
— zero external JS/WASM bindgen crates, passing `cargo deny check`). Retire
`SnapshotFrontierV1` exports from both `rust/crates/vela-wasm/src/lib.rs` and
`edge/cloudflare/src/wasm.ts` in lockstep. Expose a hardened linear-memory ABI
(`vela_alloc`, `vela_free`, and versioned UTF-8 JSON entry points) executing
directly on `vela_core`:
- `QueryV1` normalization, validation (rejecting removed operations/fields such
  as `assertions`, `compare`, `tenant_id`, `snapshot`, `capture_snapshot`), and
  canonical RFC 8785 JCS `query_hash` covering projected `records` and
  `sum_exact`.
- Deterministic federation merges (`merge_log_suffix` with ADR-0004
  `discard_max_ts`, algebraic metric/aggregate + `ExpHistogram` merge validating
  `ExpHistogram::is_valid()` prior to any scale arithmetic, Top-K error-group
  merge with `[lo, hi]` bounds, and `PartitionIdentity` disjointness checks).
- Deterministic `ServiceStatusV1` derivation (`unknown != healthy`,
  measurement vs application health separation).

Enforce explicit allocation ownership, checked pointer/length bounds, input
byte caps, aggregate linear-memory limits, and output byte ceilings so
malformed or adversarial inputs fail closed with structured JSON errors without
trapping. Verify native-vs-WASM golden parity and adversarial ABI safety inside
`just check`.

- Verified-by: `check:check-edge`
- Verified-by: `test:rust/crates/vela-wasm/src/lib.rs::golden_parity`
- Verified-by: `test:rust/crates/vela-wasm/src/lib.rs::adversarial_abi`
- Verified-by: `test:rust/crates/vela-core/src/metrics.rs::reject_invalid_scales_before_merge`
