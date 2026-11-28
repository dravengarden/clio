# Low-Cost Cloudflare Observability Guide

1. **Never stream `L0` raw logs to Cloudflare Workers or D1.** Keep raw logs on the observing machine with strict age and byte rotation.
2. **Pre-compute metrics on the client/machine.** Only upload explicit allowlisted low-cardinality aggregates (`L1`). Compute metrics inside Cloudflare only when cross-node correlation is genuinely required.
3. **Store only transitions (`L2`/`L3`) in D1.** Collapse repeating alerts into episodes (`episode_key`) with a per-source daily write budget so fault storms cannot blow up D1 row writes.
4. **Rotate every growing D1 table on a daily Cron Trigger.** Never rely solely on write-triggered pruning (decommissioned nodes leave orphan rows forever). Use Clio's chunked `d1Rotate` helper (`DELETE ... LIMIT N`) and emit an `L3` health event if cleanup fails.
5. **Query full machine logs on demand.** Attach an `evidence_ref` to every `L2`/`L3` event so operators and AI agents pull bounded evidence directly from the machine when needed.
