# `agent-dev` profile

High-fidelity local tracing, deduplicated payload storage, and bounded MCP debugging for long-running agents.

## What this profile enables

- **Full local traces & 7d lossless logs**: preserves canonical `OriginId`, nanosecond timestamps, running-span lifecycles (`span.started` / `heartbeat`), and exact `sum_exact` token/cost accounting without scrubbing `*.token_count.*` or `gen_ai.token.*`.
- **Domain-isolated Artifact CAS (`:4322`)**: stores large prompt, tool output, and context snapshots as opaque keyed blobs + auto-rollup tree manifests (`append_rollup: true`), preventing O(N^2) multi-turn storage inflation while keeping OTLP `:4318` lightweight (pass only `art_...` handles in telemetry).
- **Local Assertions (`:4321`) + OTLP mapping**: captures check outcomes and human review labels independently of log retention (`90d`), with explicit `allowed_lineages`.
- **Bounded 5-tool MCP (`:4320`, `allow_artifact_evidence = true`)**: lets diagnostic agents inspect `clio_evidence` artifact previews within a strict `64 KiB` serialized JSON cap.

## Quick start

```bash
clio config check --file examples/profiles/agent-dev/clio.toml --json

# Store a prompt/tool payload and append it to a turn manifest
clio artifact put --data-dir /var/lib/clio --domain agent-dev --media-type text/plain --file prompt.txt --json

# Inspect a long-running trace with cursor pagination and canonical records
clio trace <32-hex-trace-id> --data-dir /var/lib/clio --from 6h --json

# Run bounded read-only MCP over stdio with the agent-dev policy
clio mcp --stdio --policy examples/profiles/agent-dev/exec-policy.toml
```
