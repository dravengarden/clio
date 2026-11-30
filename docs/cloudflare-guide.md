# Low-cost Cloudflare observability guide

A pattern for using Clio with Cloudflare Workers and D1 while keeping cloud
cost bounded. The same rules apply to any edge or hosted database. The tiers
(`L0`–`L3`) are described in [architecture.md](architecture.md#events-l0l3).

1. **Never stream `L0` raw logs to Workers or D1.** Keep raw logs in local
   Clio streams with age and byte retention (`clio maintain --retain ...
   --max-bytes ...`).
2. **Pre-compute metrics on the machine.** Use `clio agg --emit-metrics` to
   produce low-cardinality delta intervals (`--group-by` with an explicit,
   small set of dimensions and `--max-points` as a hard cap) and upload only
   those aggregates (`L1`). Compute metrics in the cloud only when cross-node
   correlation genuinely requires it.
3. **Store only transitions (`L2`/`L3`) in D1.** Collapse repeating alerts
   into episodes (`episode_key`) and guard writes with `EpisodeBudget` (a
   cooldown plus a per-window write cap), so a fault storm cannot multiply D1
   row writes.
4. **Rotate every growing D1 table on a Cron Trigger.** Do not rely on
   write-triggered pruning: decommissioned nodes leave orphan rows forever.
   Use the chunked `d1Rotate` helper from `@dravengarden/clio-core`
   (`DELETE ... LIMIT N` per statement) and emit an `L3` health event if
   cleanup fails.
5. **Send events through a Service Binding.** `ServiceBindingTransport`
   (TypeScript) sends sanitized `event-v1` payloads, capped at 4 KiB, to an
   explicit endpoint URL on another Worker without a public hop.
6. **Query full machine logs on demand.** Attach an `evidence_ref` to every
   `L2`/`L3` event so operators and agents pull bounded evidence from the
   machine with `clio query` when needed, and treat its `coverage` and exit
   code as part of the evidence.
