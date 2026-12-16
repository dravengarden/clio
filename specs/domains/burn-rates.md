---
type: living
status: current
description: Define multi-window burn-rate alerting over verified populations.
---

# Multi-window burn rates

Burn-rate profiles extend the [bounded compute engine](compute.md) and deliver transitions through [signed webhooks](webhooks.md).

### req-p2s004: Generic multi-window BurnRate alerting profiles

Extend `clio-compute` with a domain-neutral, versioned multi-window SLO
`BurnRate` alerting profile (`BurnRateSpec`, usable in `RuleV1` / `PlanV1` and
validated by `clio rule check`, `clio plan check`, and `clio replay`) without
hardcoding product names or business semantics (`req-c7m2p4`, `I7`).

A `BurnRateSpec` declares an `slo_target` in `(0.0, 1.0)`, `min_events >= 1`,
and one or more ordered short+long window pairs (`short_window < long_window`,
such as `5m`/`1h` fast burn for high priority and `30m`/`6h` slow burn for
lower priority) with positive burn-rate thresholds. Evaluate burn rates using
checked wide-integer / rational cross-multiplication over matching verified
numerator/denominator populations, propagating `Coverage`, `population`, and
`reasons` faithfully (`req-c7m8w5`):
- A pair fires only when **both** short and long windows exceed the configured
  burn-rate threshold, meet `min_events`, and carry verified sufficient
  coverage.
- Partial/unverified coverage, mismatched populations, arithmetic overflow, or
  counts below `min_events` yield explicit `unknown` / non-firing state with
  concrete reasons and freeze pending/clearing timers (`req-p2e003`) without
  falsely triggering or silently clearing an active firing episode.
- When multiple pairs fire simultaneously, deterministic priority precedence
  selects the highest severity pair under one stable episode identity.
- Transitions emit standard `Episode` records and schema-valid `WebhookEvent`
  payloads (`tier: "l2" | "l3"`, priority in bounded `routing_hints`, valid
  typed `QueryV1` ops in `suggested_queries`, and `EvidenceRef`), verified for
  exact parity under virtual-clock replay.

- Verified-by: `test:rust/crates/clio-compute/src/burn.rs::burn_pairs_require_verified_matching_populations`
- Verified-by: `test:rust/crates/clio-compute/src/live.rs::burn_unknown_pauses_both_timers`
- Verified-by: `test:rust/crates/clio-server/src/remote.rs::burn_transition_preserves_webhook_contract`
- Verified-by: `test:rust/crates/clio-cli/tests/compute.rs::burn_rate_virtual_clock_matches_replay`
- Verified-by: `test:rust/crates/clio-cli/tests/compute.rs::burn_plan_requires_both_windows_and_exact_population`
