# RuleV1

Each `[[compute.rules]]` table in `clio.toml` has the shape in
[rule-v1.json](rule-v1.json). Time values are integer milliseconds. Omit
the tables to disable live compute. The default state budget is 32 MiB.

```toml
[compute]
max_memory_bytes = 33554432

[[compute.rules]]
version = 1
id = "volume"
input = "log"
service = "example"
fields = { n = { attr = "attributes.n", type = "int" } }
select = "n >= 0"
step_ms = 10000
lateness_ms = 2000
windows = { short = { width_ms = 10000 }, long = { width_ms = 60000 } }
reduce = { total = { op = "count" }, high = { op = "count_if", expr = "n > 10" } }
when = "short_high > 1 && long_high * 2 > long_total"
clear_when = "short_high == 0"
for = 20000
clear_for = 10000
cooldown = 60000
episode_key = "sample"
emit_metric = "short_high"
severity = "error"
actions = []
```

Run `clio rule check --config clio.toml --json` before starting the server.
Use [cel-v1](cel-v1.md) over typed fields in select and reducers. Use
`window_reducer` variables in decisions and metric output. The numeric
reducers accept count, count_if, sum, min, max, first and last. Set actions
to configured webhook or command names. Enabling a route preserves its
existing severity-based log forwarding and delivery budgets. Rule cooldown
only gates delivery. The episode identity combines rule id, episode_key
and a digest of the group, keeping raw keys out of notifications.

Every epoch-aligned step closes a half-open event-time window after
lateness_ms. Widths and offsets are multiples of step_ms. Equal width and
step give tumbling windows. Wider windows slide. Empty ordinary windows
freeze timers. To detect absence, bind a string field, set group_by to its
variable name, list expected_keys and set missing_for. Use `when = "missing"`
to fire even in total silence. Only expected keys participate in this mode.
Other grouped rules admit the first max_groups distinct keys and accumulate
excess records in an overflow bucket without creating episodes for them.

Metric rules select an OTLP metric_name and temporality (`delta` or
`gauge`) on whole-minute steps. Bind `attributes.metric.value` to the
stored numeric type. Use sum for deltas and last for gauges. The collector
reads closed minute snapshots at the smallest configured metric lateness.
A later correction marks an evidence gap. Numeric emit_metric expressions
write gauge snapshots named `clio.rule.<id>` into per-definition emitters.
A weaker recomputation preserves prior complete points as stale.

A separate predicate can restrict spans before summary projection.
The selected trace mode still applies. The pre-storage binding
`attributes.batch.span_count` exposes the decoded batch size. For example, use the following
configuration to retain only spans lasting at least ten milliseconds.

```toml
[signals.traces]
mode = "summary"
[signals.traces.retain_if]
fields = { elapsed = { attr = "attributes.otel.span.duration_ms", type = "double" } }
select = "elapsed >= 10.0"
```

Run `clio replay --config clio.toml --rule volume --since 1h --json` (pass
`--dir <stream-dir>` to replay directly against a standalone flat LogFs stream
directory; otherwise Clio discovers `data_dir/logs/<service>` subdirectories or
flat stream files directly under `data_dir/logs`). Rule `id` accepts ASCII slugs
(`[A-Za-z0-9][A-Za-z0-9._-]{0,63}`) and `episode_key` also allows `:` up to 128
characters.
The lower bound accepts an epoch millisecond, RFC 3339 time or duration
relative to now or `--until` (epoch milliseconds). Recompute uses retained
receive order, with event time as the fallback for legacy rows. It sends
no actions and writes no intervals. It cannot reconstruct discarded spans,
missing attributes, overwritten metric samples or original delivery and queue
loss. Narrow the time range if the bounded sort or output buffer fills.
A cold start, checkpoint mismatch or evidence gap requires a complete
window before duration timers can run. A compatible checkpoint preserves
active episodes through warm-up.

## Track and decision replay

Rules support the same [Track patterns and compute limits](cel-v1.md)
as plans. The worker advances deadlines at event time and closed watermarks.
Track discards pending correlations on an evidence gap or restart. Existing
episodes freeze during warm-up. The live wall limit applies to each worker
batch. Overruns enter the evidence gap path.

Enable the optional journal in the compute table.

```toml
[compute]
decision_journal = true
```

The worker writes a private, checksummed `compute.decisions` file in
the storage root under the global disk budget. Each batch records the
configuration digest, session, sequence number, logical clock, ordered
input digests with timestamps, loss markers and original decisions.
Raw input attributes are omitted. The journal rolls over at 8 MiB.
Oversized frames above 1 MiB or failed writes create evidence gaps.

`clio replay --config clio.toml --rule volume --since 1h --mode decision --json`
returns the recorded transitions and intervals by evaluation time in
`(since, until]`. It never delivers actions. Choose an end time covered by
a flushed tick. Missing, damaged or expired frames, configuration changes,
warm-up and recorded losses give partial coverage with explicit reasons.
The default `--mode recompute` remains independent of the journal.
