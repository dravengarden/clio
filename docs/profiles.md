---
description: Composable workload configuration profiles (infra-ops, agent-dev, frontier-eval) over the domain-neutral Clio binary.
---

# Configuration profiles

Clio ships one domain-neutral Rust binary. Different workloads do not need
separate binaries, schemas, or client SDKs—they compose Clio's opt-in storage
planes, isolated listeners, retention budgets, and forwarding rules in plain
TOML.

Three ready-to-use profiles live outside the Core under
[`examples/profiles/`](../examples/profiles/infra-ops/README.md) and are
validated automatically by `just check` (`rust/crates/clio-cli/tests/profiles.rs`):

| Capability | [`infra-ops`](../examples/profiles/infra-ops/README.md) | [`agent-dev`](../examples/profiles/agent-dev/README.md) | [`frontier-eval`](../examples/profiles/frontier-eval/README.md) |
| :--- | :--- | :--- | :--- |
| **Target workload** | Production hosts, SRE triage, low-cost fleet monitoring | Long-running local agent tracing & MCP debugging | Reproducible multi-grader evaluations & cross-node replay |
| **Global disk budget** | `2 GiB` (`72h` logs, `24h` traces) | `8 GiB` (`7d` logs & traces) | `16 GiB` (`30d` logs & traces) |
| **Trace mode & RED** | `errors_slow` + release RED | `full` + release RED | `full` + release RED |
| **Assertions (`assertions-v1/`)** | Off (zero overhead) | On (`90d` / `512 MiB` + OTLP mapping) | On (`365d` / `2 GiB`, multi-lineage graders) |
| **Artifacts (`artifacts-v1/`)** | Off (zero overhead) | On (`2 GiB`, rollup tree manifests) | On (`4 GiB`, Assertion-aware GC) |
| **Stream pins & `[pins_api]`** | Off (`max_pinned_bytes = "0"`) | Local pins up to `14d` / `2 GiB` | Live `[pins_api]` (`90d` / `4 GiB`) |
| **MCP (`clio_evidence` artifacts)** | 5 tools (`allow_artifact_evidence = false`) | 5 tools (`allow_artifact_evidence = true`) | 5 tools (`allow_artifact_evidence = true`) |
| **Off-host shipping (`clio ship`)** | `L1`/`L2`/`L3` only (`allow_raw_relay = false`) | Local only by default | Optional triple-key `L0` (`ship-l0-opt-in.toml`, ADR-0009) |

## Choosing and customizing a profile

1. Copy the closest directory from `examples/profiles/<name>/` and replace
   placeholder secret paths (`/run/secrets/...`) with private mode-`0600` token
   files outside `storage.data_dir`.
2. Run strict preflight before starting or replacing `clio serve` or `clio ship`:
   ```bash
   clio config check --file clio.toml --json
   clio ship check --config ship.toml --json
   ```
3. Keep all listeners loopback-only unless you explicitly set
   `allow_non_loopback = true` with dedicated least-privilege bearer tokens.
4. Before enabling `allow_raw_relay = true` from `frontier-eval/ship-l0-opt-in.toml`,
   read [ADR 0009](../specs/decisions/adr-0009-opt-in-l0-off-host-relay.md) and
   add the store's canonical `node-id` (`<data_dir>/node-id`) to every Relay
   and Hub token's `authorized_node_ids`.
