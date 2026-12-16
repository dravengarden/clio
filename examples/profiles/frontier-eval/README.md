# `frontier-eval` profile

Reproducible multi-grader evaluation datasets, durable snapshot pins, Assertion-aware Artifact GC, and optional cross-node raw L0 Hub replay.

## What this profile enables

- **Long-horizon storage + bounded pins**: 30d logs/traces (`16 GiB` global cap), `max_pin_ttl = "90d"`, `max_pinned_bytes = "4 GiB"`, plus host-operator `[pins_api]` (`:4324`) scoped to `logs/eval-runner` and `traces/eval-runner`.
- **Multi-lineage bitemporal assertions (`:4321`)**: `365d` / `2 GiB` retention with independent grader lineages (`grader-v1`, `grader-v2`, `human-review`), explicit fork preservation, and honest `semi_join` / `left_join` / `anti_join` queries.
- **Assertion-aware Artifact CAS (`:4322`)**: `4 GiB` domain-isolated blob/manifest store where every retained assertion `Set` row acts as a GC root.
- **Reproducible `SnapshotFrontier` & Cohort `Compare`**: pin-first `clio snapshot capture --pin`, offline `clio snapshot verify`, exact `sum_exact` `eval-plan.json`, and `cohort-compare.json`.
- **Optional triple-key raw L0 shipping (`ship-l0-opt-in.toml`, ADR-0009)**: off by default; additively ships explicit `<kind>/<stream>` streams in an isolated L0 pool without starving L2/L3 alerts.

## Quick start

```bash
clio config check --file examples/profiles/frontier-eval/clio.toml --json
clio ship check --config examples/profiles/frontier-eval/ship-l0-opt-in.toml --json

# 1. Pin and capture a reproducible evaluation frontier (pin-first, rollback on failure)
clio snapshot capture --data-dir /var/lib/clio --from 24h --pin --ttl 30d \
  --reason "eval-run-2026-12" --json > snapshot.json

# 2. Record multi-grader assertions against traces or records
clio assert put --data-dir /var/lib/clio --tenant evals --assertion-id grd-001 \
  --target-trace <32-hex-trace-id> --key task.passed --lineage grader-v1 \
  --revision 1 --value true --json

# 3. Execute reproducible Plan / Compare queries via `clio exec`
clio exec --data-dir /var/lib/clio < examples/profiles/frontier-eval/eval-plan.json
clio exec --data-dir /var/lib/clio < examples/profiles/frontier-eval/cohort-compare.json

# 4. Verify offline reproducibility at any later date (exit 0 reproducible, 3 expired)
clio snapshot verify --data-dir /var/lib/clio --snapshot snapshot.json --json
```
