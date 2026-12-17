---
description: Provides operational procedures for streams, retention, metric intervals, and diagnostic failures.
---

# Runbook

Operating procedures for Vela streams, metric intervals, and queries. Paths
below are examples (`/var/lib/myapp/logs`); use your own. The normative
guarantees are in [Living Specs](../specs/README.md) and the file
layout in [storage.md](storage.md).

## Assertion writes and read-only analysis

Set the independent store limits in `vela.toml` and use a separate TCP
listener for durable writes. The listener and OTLP mapping queue are off by
default. Keep token files outside the data directory. Use an
`assertion_writer` token for normal ingestion and a separate
`assertion_admin` token for pin changes.

```toml
[assertions]
profile = "standard"
max_age = "365d"
max_bytes = "512MiB"

[assertions_api]
listen = "127.0.0.1:4321"
max_body_bytes = 1048576
max_connections = 16
concurrency = 2
deadline_ms = 5000

[[assertions_api.tokens]]
token_file = "/etc/vela/assertion-writer"
tenant_id = "default"
role = "assertion_writer"
```

Use `POST /v1/assertions` with a single object or up to 256 objects. Check
each item in the response. Retry ambiguous results with the same ID and
payload. A new revision needs a new ID. Two IDs at the same revision
produce a conflict until a higher revision supersedes them.

For offline work, stop the owner before running the following example.

```sh
vela assert put --data-dir ./data <<'JSON'
{"assertion_id":"check-1","target":{"type":"entity","kind":"batch","id":"42"},"key":"valid","lineage_id":"checks","revision":"1","op":{"type":"set","value":{"type":"bool","value":true}}}
JSON
vela inspect --data-dir ./data --operation '{"op":"assertions","mode":"latest","key":"valid"}'
```

`vela assert retract` accepts the same identifiers and an optional `reason`
on stdin. Use `vela assert pin --pin-id NAME` with a JSON object containing
`target`, `key` and `lineage_id`. Use `unpin --pin-id NAME` to remove it.
Supply `--data-dir` to all offline commands. For live pin changes, include
`pin_id` in a POST to `/v1/assertions/pins` or DELETE
`/v1/assertions/pins/{pin_id}`. Compaction retains or evicts a whole chain.

Each optional `[[signals.assertions.otlp_mappings]]` entry requires
`event_name`, `tenant_id` and a nonempty `allowed_lineages` list. Set
`service` for an exact service name match. The optional `prefix` applies
to each attribute name. Supply `assertion_id`, `target`, `key`, `lineage_id`,
decimal string `revision` and `op` (`set` or `retract`). Supply the typed
`value` and optional `rationale` for sets. Use the write listener when the
caller needs durable acknowledgement. OTLP mapping is asynchronous.

Send a [QueryV1](../contracts/query-v1.json) to `vela exec`, the query
listener or MCP. Use explicit bounds for pagination. A lookup cursor pins
the recorded cutoff. Check coverage before interpreting latest state or
absence. A missing store is unavailable. Compare reports reasons when a
comparison is unsafe. Plan results remain separate per target.

## Reproducible snapshots and stream pins

Capture what a query read, then replay it later. Add `capture_snapshot: true`
to a QueryV1 for `records`, `trace`, `logs`, `aggregate`, `assertions`, `plan`
or `compare`. Keep the returned `snapshot`. Send the same query with that
`snapshot` to read the same records. Pass `next.cursor` with it for page two.
Change the budget or encoding freely. Any other change reports
`semantic_hash_mismatch`.

Read `snapshot_status` before using a replay. `reproducible` means every
captured generation is present and intact. `snapshot_expired` lists reasons
in `snapshot_reasons` and lowers coverage. A frontier is at most 32 KiB. Narrow
the range or filter when a capture reports `snapshot_too_large`.

A snapshot protects nothing from retention. Add a pin for that.

```sh
vela snapshot capture --data-dir ./data --from 24h --pin --ttl 14d --reason "dataset 7" > frontier.json
vela snapshot verify --data-dir ./data frontier.json
vela pin list --data-dir ./data
vela pin release --data-dir ./data --kind logs --stream api PIN_ID
```

`verify` exits 0 when reproducible, 3 when expired and 1 on errors. Offline pin
changes need a stopped owner. For a running collector, configure `[pins_api]`
as in [vela.toml](../examples/vela.toml) and replace `--data-dir` with
`--api-url http://127.0.0.1:4324 --token-file /etc/vela/pin-admin`. Streams
belong to the host, so every pin token is an operator credential. Never issue
one to a tenant.

Every pin needs a TTL. `storage.max_pin_ttl` defaults to 30 days. Pins may hold
at most `storage.max_pinned_bytes`, a quarter of `global_max_bytes` by default,
and at least half of the reclaimable space stays free for new data. An active
file counts at its full segment size. A refused pin reports
`pin_budget_exceeded` or `pin_limit_exceeded`. Lowering the cap keeps existing
pins and refuses new ones. A damaged `pins.json` stops eviction for that stream
until it is repaired.

## Assertion joins

Use `semi_join` to keep left records or traces with a matching assertion. Use
`left_join` to attach the latest assertion of each chain to every left item.
Filter on an exact typed value, a chain state, or both.

```sh
vela inspect --data-dir ./data --from 24h --operation '{"op":"assertions","mode":"semi_join","left":"traces","key":"verdict","value_filter":{"eq":{"type":"string","value":"rejected"},"state":"active"}}'
```

A fork never counts as a match. Semi join lists it under `ambiguous`. An
incomplete assertion scan leaves `matched` empty and reports `unverified`.
Every federated target must advertise `assertion_joins_v1`.

## Raw L0 off the host

Summaries, episodes and alerts cover most fleets. Ship raw records only when a
Hub must replay them. Read
[ADR 0009](../specs/decisions/adr-0009-opt-in-l0-off-host-relay.md) first. Raw
records can hold personal or business data that credential scrubbing keeps.

1. Read the canonical node id from `<data_dir>/node-id`. Add it to
   `authorized_node_ids` for this host's token on each relay and Hub. Raw export
   stamps it on every tier, so alerts are refused without it.
2. On the Hub, set `allow_raw_l0` on `[hub]` and on the token, and set all four
   `raw_l0_*` caps. These pools are separate from the alert pools.
3. On the host, set the three keys shown in
   [ship.toml](../examples/ship.toml). Wildcards are refused.
4. Run `vela ship check`, then watch `vela ship status` for rejected batches.

On the Edge relay, use a dedicated tenant for raw traffic. Its quota covers all
tiers together. Set `"allow_raw_l0": false` on the tokens of the alert tenant.
The Edge summary Hub always refuses raw batches.

The Hub drops raw batches after `raw_l0_max_age`. Queries over that time report
`l0_hub_retention_gap`. Keep `l0-expiry.json` with the Hub data when moving it.
Raw imports stop with `503` when it is damaged. Other tiers continue. Treat Hub
answers as unverified because the Hub knows only what arrived.

## Journal acquisition on Linux

Upgrade `vela serve` first. Earlier collectors cannot prove sync. Keep
existing v5 segments in place. New seals use v6. Reserve a stream slot for
`journald`, enable logs, and configure the collector, for example with
these settings in the corresponding tables of `vela.toml`.

```toml
[server]
unix_socket = "/run/vela-ingress/otlp.sock"
unix_socket_group = "vela-ingress"

[storage]
data_dir = "/var/lib/vela"
# Optional, separate from ingress
# reader_group = "vela-readers"
```

With just the socket configured, the default TCP listener is disabled.
Specify `http_listen = "127.0.0.1:4318"` under `[server]` as well if
applications need it. Use a dedicated socket parent. Grant the collector
the ability to assign the ingress group. Restrict parent traversal (0750)
and socket connect (0660) to intended identities. Only the collector
should write the parent. Run `vela config check --file /etc/vela/vela.toml`
before starting serve.

Private storage uses 0700 directories and 0600 files. Reader group members
can read **unredacted** evidence. Before enabling the optional group, stop
writers, provision existing evidence offline with that group and 0750
directories and 0640 files, and audit ownership, symlinks, named ACLs,
inheritance and masks. Keep writer state, credentials and locks private.
Avoid recursive permission changes that widen ACL grants. On rollback,
stop both units, revoke existing group and ACL grants explicitly, restore
private modes and remove new settings before downgrading.

Run pull as its own UID with journal read access, ingress membership and
a private writable state directory. Keep storage, reader membership and
collector secrets out of that account. Use a separate file such as
`/etc/vela/pull.toml` with one source per state directory. Set both
unit names to their actual systemd names to prevent feedback.

```toml
source = "local"
socket = "/run/vela-ingress/otlp.sock"
state_dir = "/var/lib/vela-pull"
pull_unit = "vela-pull.service"
serve_unit = "vela.service"
# Optional absolute executable path, otherwise journalctl on PATH
# journalctl = "/usr/bin/journalctl"
child_timeout_ms = 5000
```

```bash
vela pull check --config /etc/vela/pull.toml
vela pull --config /etc/vela/pull.toml
```

Check validates configuration only. The second command runs continuously,
starting at the oldest available entry on first use. It excludes both
units using trusted `_SYSTEMD_UNIT`, preserves event time and cursor, and
maps the unit to `systemd.unit`. Query stored data with
`vela query --data-dir /var/lib/vela --service journald --json`.
The read-only journald query source has no checkpoint.

Each invocation of journalctl reads a prefix of up to 64 new entries
(128 KiB per line, 8 KiB stderr). One OTLP group up to 1 MiB is in
flight at a time. An entry above 128 KiB, such as a long core dump
backtrace, is stored with its time and unit, a placeholder body and
`journal.message_omitted = "oversized"`. While the host journal retains it,
read the original with
`journalctl --all --unit=<systemd.unit> --since=@<seconds>`. Pull honors Retry-After within a 15-second delivery
deadline. It advances only after full acceptance and a covering
`GET /stats` watermark on the same socket, or for excluded entries.

After a failure, pull rereads from the saved checkpoint, so it skips nothing.
The pause between attempts grows from 1 second to 5 minutes.

| Last failure | Meaning | Response |
| --- | --- | --- |
| `undelivered` | collector unavailable or journal read failed | retries until it succeeds |
| `uncertain` | stored or not is unknown, including HTTP 500 | retries 10 times, then stops |
| `refused` | collector rejected all or part of the group | stops at once |
| `gap` | saved entry is gone | stops until `rebase` |

Uncertain retries and restarts can duplicate records. Duplicates have the
same `journal.cursor`. A stopped journal worker does not stop Prometheus or
probe targets, so the unit can stay active. Check the journal itself:

```bash
vela pull status --config /etc/vela/pull.toml --max-behind 15m --json
```

`behind_ms` is the time since pull last reached the end of the journal with
everything before it stored. It also grows when pull is not running. The
command exits 1 when the worker is too far behind, stopped or in a gap, or
when its status is unreadable. Run it under the pull account from a timer and
alert on the failed unit:

```ini
# vela-pull-status.service, started by a 5-minute timer
[Service]
Type=oneshot
User=vela-pull
ExecStart=/usr/bin/vela pull status --config /etc/vela/pull.toml
```

When the worker has stopped, read its last error, fix the cause and restart
the pull unit. With only a journal source, a stopped worker exits with an
error. Limit automatic unit restarts there, since each one starts a new set
of retries.

If the saved entry or boot cannot be verified, pull records
`vela.pull.gap` and stops. Restore socket access if evidence is pending.
After investigating the missing interval, explicitly acknowledge the gap
and then restart acquisition.

```bash
vela pull rebase --config /etc/vela/pull.toml --source local
vela pull --config /etc/vela/pull.toml
```

Rebase requires synced gap evidence. It resets the starting point to the
oldest available entry and can replay retained records. The collector
keeps a `pull.gap` marker even after retention. Unknown time bounds make
all scans of this stream partial, including after rebase. An empty journal
read proves no completeness.

## Limit memory, CPU, disk and network

### The server

Every field of `[limits]` in `vela.toml` is optional. Without a field, the server
behaves as if the section did not exist.

```toml
[limits]
max_threads = 4
max_memory_bytes = "256 MiB"
max_connections = 64
max_ingest_bytes_per_sec = "8 MiB"
max_write_bytes_per_sec = "16 MiB"
background_bytes_per_sec = "8 MiB"
background_cpu_ratio = 0.5
```

| Field | Default | At the limit |
| --- | --- | --- |
| `max_threads` | all cores | Requests wait. At most this many requests are decoded at a time, at most this many remote queries run, and a quarter of it works in the background. |
| `max_memory_bytes` | none | `503` and `Retry-After` |
| `max_connections` | 128 | New OTLP connections are closed. The other listeners have their own `max_connections`. |
| `max_ingest_bytes_per_sec` | none | `429` and `Retry-After`. Counts request bodies as sent, so compressed ones count compressed. |
| `max_write_bytes_per_sec` | none | Compression waits, for at most a minute per file. If that is not enough, `429` and `Retry-After`. |
| `background_bytes_per_sec` | 32 MiB | Compression and verification pause. Applies to each stream. |
| `background_cpu_ratio` | 1.0 | Compression, verification and metric compaction pause. `0.25` means one second of CPU time and then three seconds of rest. |

The server admits or refuses a whole request before it stores any of it, so the
sender can repeat a refused one without duplicates. OTLP exporters do that on
their own. One request may exceed a rate, and the next ones then wait until that
is paid back.

Writers, sync and the removal of old data have their own threads and 32 MiB of
the memory, and no limit delays them. So `max_memory_bytes` has to be at least
32 MiB plus the caches plus the largest allowed request, which is 80 MiB with
the default `server.max_request_bytes`. `vela config check` reports the value it
needs. A lower `max_request_bytes` lowers it.

`max_memory_bytes` counts requests, queues, caches and indexes. It is not a
ceiling for the process, because the allocator and the thread stacks come on
top. For hard ceilings, add systemd settings above the limits of Vela, so that
Vela refuses a request before the kernel stops the process:

```ini
[Service]
MemoryMax=512M
CPUQuota=400%
IOReadBandwidthMax=/var/lib/vela 100M
IOWriteBandwidthMax=/var/lib/vela 50M
```

`GET /stats` shows every limit, its current use and how often it was reached.
`vela capabilities --config vela.toml` shows the same from the running server,
or only the configured values when no server answers.

### Queries

Every command that reads stored logs, spans or metrics accepts these options:

| Option | Meaning |
| --- | --- |
| `--profile` | `interactive`, `constrained`, `standard` or `performance` |
| `--max-threads` | Threads that read and parse |
| `--max-cpu-ratio` | Share of the CPU time of those threads |
| `--max-read-bytes-per-sec` | Rate of reading files |
| `--max-memory-bytes` | Memory for results of compute plans |
| `--max-wall-ms` | Stop after this time |

`query`, `agg`, `trace`, `errors`, `status`, `slow`, `compare`, `records`,
`stats` and `tail` default to `interactive`: at most 4 threads and no rate limit.
`plan`, `schema`, `metrics query` and `replay` default to `constrained`: one
thread, a quarter of its time and 32 MiB/s.

After `--max-wall-ms`, the answer has what was found until then, the coverage
`partial`, the reason `compute_budget_exceeded` and exit code 3. The number of
threads never changes an answer.

A server that answers remote queries uses `[compute.limits]` with the same names.
Without that section, each query uses one thread as fast as it can. Reading a
[snapshot](#reproducible-snapshots-and-stream-pins) always uses one thread
without a rate limit.

## Inspect a stream

```bash
vela stats --dir /var/lib/myapp/logs --json
vela tail  --dir /var/lib/myapp/logs -n 20
ls -l /var/lib/myapp/logs
```

`vela stats` reports the stored policy and `health`: `hot_bytes` (raw active
files), `cold_bytes` (segments), `segment_count`, `oldest_ts_ms`,
`newest_ts_ms`, and `actual_retention_seconds`, plus compression ratio and
level/service counts from segment indexes. Its `written_records` and
`dropped_records` are zero: those counters live in the writing process
(`WriterStats` via `Logger::stats()` in Rust, `stats()` / `Stats()` on the
Go, Node, and Python sinks).

A healthy stream contains `owner.lock`, `policy.json`, one or a few
`active-<n>.jsonl` files, and `seg-<n>.jsonl.zst` / `seg-<n>.idx.json` pairs, most with a `seg-<n>.blocks`.
Lingering `*.tmp` files or a segment without an index are cleaned up by the
next owner start.

## Who maintains a stream

Rotation, compression, and retention are done by the **owner**:

| Owner | Maintenance |
| --- | --- |
| Rust application with `AsyncLogWriter` | Background thread: compression after rotation, retention every minute |
| `vela ingest` (Go, Node, Python SDKs, OTLP import) | Every minute and at exit |
| Nobody (for example a stream written only by `vela emit --dir`) | Run `vela maintain` periodically |

`vela maintain` takes ownership for its run. If another process owns the
stream it prints `owner_busy: true`, changes nothing, and exits `0`; the
running owner does the work itself. Scheduling `vela maintain` against an
owned stream is therefore harmless but unnecessary.

Example systemd units for a stream without a long-running owner:

```ini
# /etc/systemd/system/myapp-logs-maintain.service
[Service]
Type=oneshot
User=myapp
ExecStart=/usr/local/bin/vela maintain --dir /var/lib/myapp/logs --json

# /etc/systemd/system/myapp-logs-maintain.timer
[Timer]
OnCalendar=*:0/10
Persistent=true

[Install]
WantedBy=timers.target
```

Run maintenance as the same user that owns the directory. Note that
`vela maintain` creates the directory (mode `0700`) if it does not exist.

## Change retention or rotation

```bash
vela maintain --dir /var/lib/myapp/logs --retain 7d --max-bytes 2147483648 --json
vela maintain --dir /var/lib/myapp/logs --rotate 30m --segment-bytes 16777216
```

The flags rewrite `policy.json` and apply it immediately. Durations accept
`ms`, `s`, `m`, `h`, `d`. Constraints: `retain` ≥ 60 s, `rotate` between 1 s
and `retain`, `segment-bytes` ≥ 4096, `max-bytes` ≥ 2 × `segment-bytes`.
The flags only take effect when `vela maintain` becomes the owner; with a
running owner, stop it, run `vela maintain` with the new flags, and restart
it (or pass a `Policy` when opening the Rust writer).

`--force-rotate` closes and compresses the current active file now, for
example before copying the stream elsewhere.

Retention removes whole segments by their newest effective time, so data can
stay up to one segment longer than `retain`. Queries reaching into removed
time are reported `partial` with a retention reason.

## Disk full

Symptoms: the writer's drop counters rise (`dropped_write_error` in Rust,
`dropped` / `batches_failed` in the sinks), and many `active-*.jsonl`
files accumulate because compression cannot complete.

1. The owner keeps running: each failed batch is dropped and counted, the
   active file is sealed, and the next batch starts a new file. No
   intervention is needed for correctness.
2. Free space or lower the budget: `vela maintain --dir DIR --max-bytes N`
   (as owner) applies retention **before** compression, and if compression
   fell behind it deletes the oldest finished raw files too, keeping only the
   newest active file.
3. Once space is available, the owner compresses the backlog in the
   background (at most 32 MiB/s).

Records dropped while the disk was full are lost by design.

## Owner busy

`stream is owned by another process` means another process holds
`owner.lock`.

- Find it: `fuser /var/lib/myapp/logs/owner.lock` or
  `lsof /var/lib/myapp/logs/owner.lock`.
- A stream has exactly one writer. Point additional producers at their own
  stream directories and query them together with a fan-out sources file.
- `vela emit --dir` and `vela ingest` are meant for directories they own; do
  not point them at an application's stream.
- The lock is released when the owner exits, including on a crash; there is
  no stale-lock cleanup to perform.

## Damaged segments

A segment that fails to decompress or fails its checksum is skipped, counted,
and makes queries over it `partial` (`source ... is missing input`). It is
not repaired. Retention deletes it in time; to remove it earlier, stop the
owner and delete `seg-<n>.jsonl.zst`, `seg-<n>.idx.json` and `seg-<n>.blocks`,
accepting the loss.

A query reports damage in what it reads. `vela serve` reads every segment once a
day, writes damaged ones to its log, and makes queries over them `partial`. To
check a stream that has no server:

```bash
vela maintain --dir /var/lib/myapp/logs --verify --json
```

`verified.damaged` lists the damaged file numbers, and the command exits with an
error if there are any. After you restore a file from a backup, run it again.

## Cut over from a legacy directory

Vela 0.2 reads legacy (0.1) directories but never writes or maintains them;
opening one as owner fails with "legacy (0.1) directory".

1. Stop the legacy writer and its maintenance timer (the old
   `vela maintain --dir OLD` would now fail).
2. Start `vela serve` on a new data directory and point official
   OpenTelemetry exporters at its OTLP/HTTP listener.
3. Query both directories during the transition with a fan-out sources file:

   ```json
   {
     "version": 1,
     "sources": [
       {"name": "current", "kind": "log_fs", "priority": 0, "path": "/var/lib/myapp/logs-new"},
       {"name": "legacy", "kind": "log_fs", "priority": 1, "path": "/var/lib/myapp/logs"}
     ]
   }
   ```

   ```bash
   vela query --sources /etc/myapp/vela-cutover.json --mode fanout --from 24h --json
   ```

4. Nothing prunes the legacy directory any more. Once its newest data is older
   than your retention window, delete it and drop it from the sources file.

## Metric intervals

### Emitting

```bash
vela agg --dir /var/lib/myapp/logs --emit-metrics \
  --out /var/lib/myapp/metrics --emitter api-logs \
  --interval 60s --group-by service,level --metric-field latency_ms
```

- Each run recomputes the closed intervals ending within the recent window
  (2 × 2 min lateness + one interval) and every stored interval that is not
  `complete`. Schedule it at least once per interval width; runs further
  apart than the window leave `missing` intervals.
- `--from`/`--to` backfill a range of closed intervals instead:
  `vela agg ... --emit-metrics --from 6h`.
- The emitter id is bound to its job (filters, grouping, metric field,
  prefix, width, `--max-points`) and its input streams. A changed job fails
  with "was created with a different job definition"; use a new `--emitter`.
- `--out` must not be inside a log stream. Concurrent emitters on the same
  `--out` fail with "stream is owned by another process"; serialize the runs
  or use separate directories.
- Interval files older than 30 days are deleted by the emitter.
- The command prints a report: `intervals_written`, `intervals_partial`,
  `intervals_stale`, `intervals_deleted`, `records_matched`.

### Reading

```bash
vela metrics --dir /var/lib/myapp/metrics --from 1h
vela metrics --dir /var/lib/myapp/metrics --emitter api-logs --name vela.logs.errors --from 24h --json
```

Exit `0` means every interval in the window is `complete`; exit `3` means at
least one is not, and `intervals_incomplete` lists each one with a status and
reason.

| Status | Cause | Action |
| --- | --- | --- |
| `missing` | No file for the interval, unknown emitter, or unreadable `job.json` | Check the emitter schedule; backfill with `--from`/`--to` while the input logs still exist |
| `partial` | The scan could not read some input files, or retention had already removed part of the interval | Recomputed automatically on the next run; persists if the input is gone |
| `stale` | A recomputation saw **less** input than the stored interval (retention or unreadable files), so the stored points were kept | Usually benign: the stored values are the better ones. It cannot become `complete` again once the input is gone |

The current, still-open interval is never emitted, and an interval that
closed after the last emitter run is `missing` until the next run. After the
first run only the recent window exists, so `vela metrics --from 1h` reports
older intervals as `missing` until you backfill them.

## Ingest

`vela ingest --stream DIR [--format ndjson|otlp-json] [FILE...]` reads files
or stdin and prints a summary on stderr when the input ends:

```json
{"committed":1200,"failed":0,"rejected":3,"unknown_fields":0,"oversized_lines":0,"input_errors":0}
```

- `rejected`: malformed lines or records (also unknown definition ids).
- `failed`: accepted records the store could not append (for example disk
  full).
- `unknown_fields`: OTLP fields ignored.

To import Collector output once:

```bash
vela ingest --stream /var/lib/otel/logs --format otlp-json /var/log/otel/logs.json
```

## Queries that do not exit 0

| Exit | Meaning | Next step |
| --- | --- | --- |
| `3` with `unverified` | Answer came from journald, VictoriaLogs, or a command | Usable; it cannot be proven complete |
| `3` with `partial` | Unreadable files, retention gap, row cap, or a failed fan-out member | Read `reasons`; narrow `--from` to inside the retention window |
| `1` with `unavailable` | No source answered | Inspect `sources_tried[].error`; check paths, `journalctl`, endpoints |
| `1` otherwise | Invalid filter or configuration | Fix the message shown; `vela validate --kind sources --file FILE` |
| `2` | Invalid command line | `vela <command> --help` |

## Prometheus acquisition and metric rules

Configure a Unix socket and dedicated socket group in serve. Run pull
under a separate UID with access to the target and socket and a private
state directory. Keep the store, owner lock and sink secrets inaccessible.
Only the journal adapter needs journal access. Validate both configurations
before starting acquisition.

```bash
vela pull check --config examples/pull-metrics.toml
vela rule check --config examples/metric-rule.toml
vela pull --config examples/pull-metrics.toml
```

The [pull example](../examples/pull-metrics.toml) expects a loopback
exporter and a configured serve socket. Use a stable, unique target ID.
Scrapes are staggered. Each target has one outstanding run at most.
Review `vela metrics targets` and `vela metrics gaps` after an outage.
Only a complete scrape establishes membership. Failed, skipped or
interrupted runs and stale markers alone cannot prove disappearance.

Merge the [example rule](../examples/metric-rule.toml) into the collector
configuration, adjusting the selector and thresholds to the metric's
units. A [RuleV1](../contracts/rule-v1.json) with `input = "metric"`
accepts either `metric_query` (PromQL subset) or `metric_plan` (structured
MetricPlanV1). Use a numeric instant result. Each label set has its own
episode. Optional `group_by` selects a unique output label. Aggregate in
the query first to avoid duplicate keys. Evaluate `when` and `clear_when`
over the double `value`. For absence use `expected_keys` with `group_by`,
positive `missing_for` and `when = "missing"`. Times are milliseconds.
Incomplete evidence breaks pending or clearing streaks and preserves firing.

```bash
vela replay --config examples/metric-rule.toml --rule cpu-pressure --since 5m --json
vela replay --config examples/metric-rule.toml --rule cpu-pressure --since 5m --mode decision --json
```

Recompute uses a pinned raw snapshot, event-time windows and observations
received through each aligned step plus lateness. It starts with fresh
episodes. Include enough history for lookback and timers. When enabled,
the private journal supplies restart times. Decision mode reads recorded
transitions only. Missing history yields incomplete coverage. Neither
mode delivers actions. The older `metric_name` and `temporality` rules
continue to use minute windows.

### Upgrade or roll back raw metric storage

Pause acquisition, drain and stop the owner, and save a consistent offline
snapshot. Upgrade offline readers first, then start the CLB2 writer.
Keep the existing block width and store epoch. Legacy v1 blocks and the
unchanged WAL remain readable, and routine compaction converts older
blocks. Verify coverage with `vela metrics gaps` after restart.

Older readers cannot interpret CLB2. For rollback, stop acquisition and
the owner, preserve later evidence separately, restore the whole snapshot
offline and account for intervening writes. See [raw metric storage](storage.md#raw-metric-samples)
for publication and retention details.

### Reproduce the Linux sizing run

Use a private temporary directory on local disk and a Linux host with
CPU PSI enabled. Run both stages from the repository root.

```bash
nix develop -c bash -c 'cd rust && cargo build --release -p vela-observability && python3 -u crates/vela-observability-fs/examples/metric_sizing.py target/release/vela'
```

The reference host used Linux x86-64, an Intel Core Ultra 7 270K Plus,
98,200,548 KiB RAM and NVMe storage. The harness sets two Tokio workers,
one glibc arena per process and 64 KiB trim and mmap thresholds. It uses
the default one-hour window, 128 GiB for metrics and 160 GiB globally.

#### Dense retention

Seed 731 generates 10,500 active series with six labels. Host and network
each have 2,000 series and cgroup has 500, all sampled every 15 seconds.
Unit, database and disk each have 2,000 sampled every 30 seconds. Ten
identities per pull target rotate each tick, emitting stale markers for
the previous identities.

The release helper streams series-ordered hourly backfills into the
production L0 seal encoder. It runs owner maintenance on independent UTC
days in parallel, checks contiguous sequence ranges, then publishes one
30-day inventory with 29 daily L2 blocks, 23 hourly L1 blocks, one live
L0 and a 500-point WAL tail. It serializes a second copy with maximum-width
generation and file numbers for the projection. The helper tracks
scratch writes, output writes, WAL and publication reservations at allocation. The peak
bounds sum each worker's high water plus final publication, crediting
released space at maintenance slice boundaries.

| 30-day measurement | Result | Gate |
| --- | ---: | ---: |
| Base observations | 1,296,000,000 | Exact |
| Additional stale markers | 6,047,950 | Exact |
| Retained sequences | 1,302,047,950 | No loss |
| Current frames including WAL | 54 | ≤ 64 |
| Projected manifest bytes | 20,650 | < 131,072 |
| Published manifest bytes | 18,624 | < 131,072 |
| Blocks with indexes, bytes | 250,151,983 | |
| WAL bytes | 4,574 | |
| Metadata bytes | 18,745 | |
| Live raw bytes | 250,175,302 | |
| Live bytes per retained sample | 0.19213985322122737 | ≤ 6 |
| Peak temporary bytes, upper bound | 647,541,817 | |
| Peak total bytes, upper bound | 939,212,052 | ≤ both caps |

These periodic synthetic series compress particularly well. The density
stage measures storage after sorted backfill. It bypasses HTTP and most
WAL traffic. Repeat with representative values, jitter and churn before
setting production retention.

#### Live ingestion and indexed reads

The second stage uses separate `vela serve` and `vela pull` processes,
loopback exporters with numeric CPU PSI captures and OTLP cgroup pushes.
It preloads 300,000 points in 30 sparse daily cohorts at 20,356.82803801664
points/s. During 92 seconds it recorded 22 scrapes (6 host,
6 network, 3 unit, 3 database and 4 disk), seven pushes
and 31 newly promoted frames still current at the end. Scheduled ticks
and admissions reconciled with zero misses or drops.

The live stage admitted 47,895 samples at 520.441799309542 samples/s. The
sparse store ended with 347,895 samples in 63 frames and 5,912,218
bytes (5,857,158 blocks and indexes, 33,634 WAL, 21,426
metadata, including a 21,306-byte manifest). Sampled peak disk use was 20,243,481 bytes. Use the dense
stage above for 30-day storage sizing.

RSS was sampled once per second in the final minute. The serve p95
limit is 40,960 KiB. Peak RSS includes preload.

| Process | Steady p95 RSS (KiB) | Peak RSS (KiB) |
| --- | ---: | ---: |
| serve | 19,876 | 21,376 |
| pull | 24,032 | 24,316 |

Every two seconds during the final minute, both profiles ran
`avg(cgroup_usage)` with `--lookback 1s --max-memory-bytes 32MiB`.
Each result had complete coverage and matched the expected 500-point
mean. Latency includes process startup. Percentiles use nearest rank.
Charged bytes are the admission estimate. Read bytes include repeated
positional reads of indexes and payloads.

| Profile | Queries | p95 ms | Peak charged bytes | p95 bytes read | Peak bytes read |
| --- | ---: | ---: | ---: | ---: | ---: |
| constrained | 30 | 3116.476809 | 30,715,420 | 8,086,262 | 8,086,262 |
| performance | 30 | 757.535299 | 30,715,420 | 8,086,262 | 8,086,262 |

## Optional opaque artifacts

Vela stores artifact bytes exactly as supplied. Remove secrets before upload.
Keep the private domain key and index together in backups. Losing or rotating
a key prevents reads and writes. Configure a separate listener behind TLS for
network use. This example grants write access to one domain.

```toml
[artifacts]
profile = "standard"
max_pack_bytes = "64MiB"
max_wal_bytes = "16MiB"
max_objects = 1000000

[artifacts_api]
listen = "127.0.0.1:4322"
max_blob_bytes = 16777216
deadline_ms = 60000
max_connections = 32
concurrency = 4

[[artifacts_api.tokens]]
tenant_id = "example"
role = "artifact_writer"
token_file = "/etc/vela/artifact-writer.token"
```

Use separate tokens for `artifact_reader` and `artifact_admin`. You can override
the default domain with `security_domain` on an artifact token. Query tokens
can enable `allow_artifact_evidence` for their own tenant. The local equivalent
is `vela mcp --stdio --data-dir DATA --tenant-id example --allow-artifact-evidence`.
Read `data_base64` and advance to `next_offset` while `truncated` is true.

For offline use, stop the artifact owner before running these commands.

```sh
vela artifact --data-dir DATA --domain example put payload.bin
vela artifact --data-dir DATA --domain example inspect "$artifact_id"
vela artifact --data-dir DATA --domain example ref report --artifact-id "$artifact_id" --expires-ms "$expires_ms"
vela artifact --data-dir DATA --domain example get "$artifact_id" > restored.bin
vela artifact --data-dir DATA --domain example gc
```

Register a ref before the upload lease expires for every log or remote host
reference. Set its expiry in epoch milliseconds to cover the full retention
period. Local assertion Set rows protect their references until pruned.
Redaction permanently denies the same content in that domain. If purge is
pending, retry GC or restart the owner. Backups require separate cleanup.

On Edge, apply `0002_artifacts.sql`, provision a stable random
`ARTIFACT_MASTER_KEY` secret of at least 32 bytes, add dedicated artifact roles
to `AUTH`, then set `ARTIFACTS_ENABLED=true`. Configure cumulative limits with
`ARTIFACT_MAX_BYTES` and `ARTIFACT_MAX_OBJECTS`. The scheduled worker cleans
expired reservations and retired uploads. It never sweeps published evidence.
