# `infra-ops` profile

Low-cost production infrastructure and SRE observability on a single host or small fleet.

## What this profile enables

- **Local OTLP/HTTP collector (`:4318`)**: 72h logs, 7d metrics, selective `errors_slow` traces (1,000 ms threshold) with pre-drop release-aware RED metrics (`include_release = true`).
- **Zero extra storage planes**: assertions, artifacts, and stream pins stay off (`max_pinned_bytes = "0"`).
- **Read-only diagnostics & 5-tool MCP**: loopback `[query_api]` (`:4320`, `enable_mcp = true`, `allow_artifact_evidence = false`) plus an SSH `ForceCommand` `exec-policy.toml`.
- **Privacy-preserving shipping (`ship.toml`)**: exports only allowlisted `L1` summaries, `L2` episodes, and `L3` alerts (`allow_raw_relay = false`), evicting summaries ahead of alerts under backpressure.

## Quick start

```bash
vela config check --file examples/profiles/infra-ops/vela.toml --json
vela ship check --config examples/profiles/infra-ops/ship.toml --json

# Offline zero-SPOF incident triage (works even if vela serve is stopped)
vela status --data-dir /var/lib/vela --from 30m --json
vela errors top --data-dir /var/lib/vela --from 2h --json
vela slow top --data-dir /var/lib/vela --from 2h --json
vela compare --data-dir /var/lib/vela --service api --release 1.4.0 --against 1.3.0 --from 24h --json
```
