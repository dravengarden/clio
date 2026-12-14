---
description: Provides operational procedures for streams, retention, metric intervals, and diagnostic failures.
---

# Runbook

Operating procedures for Clio streams, metric intervals, and queries. Paths
below are examples (`/var/lib/myapp/logs`); use your own. The normative
guarantees are in [Living Specs](../specs/README.md) and the file
layout in [storage.md](storage.md).

## Journal acquisition on Linux

Upgrade `clio serve` first. Earlier collectors cannot prove sync. Keep
existing v5 segments in place. New seals use v6. Reserve a stream slot for
`journald`, enable logs, and configure the collector, for example with
these settings in the corresponding tables of `clio.toml`.

```toml
[server]
unix_socket = "/run/clio-ingress/otlp.sock"
unix_socket_group = "clio-ingress"

[storage]
data_dir = "/var/lib/clio"
# Optional, separate from ingress
# reader_group = "clio-readers"
```

With just the socket configured, the default TCP listener is disabled.
Specify `http_listen = "127.0.0.1:4318"` under `[server]` as well if
applications need it. Use a dedicated socket parent. Grant the collector
the ability to assign the ingress group. Restrict parent traversal (0750)
and socket connect (0660) to intended identities. Only the collector
should write the parent. Run `clio config check --file /etc/clio/clio.toml`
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
`/etc/clio/pull.toml` with one source per state directory. Set both
unit names to their actual systemd names to prevent feedback.

```toml
source = "local"
socket = "/run/clio-ingress/otlp.sock"
state_dir = "/var/lib/clio-pull"
pull_unit = "clio-pull.service"
serve_unit = "clio.service"
# Optional absolute executable path, otherwise journalctl on PATH
# journalctl = "/usr/bin/journalctl"
child_timeout_ms = 5000
```

```bash
clio pull check --config /etc/clio/pull.toml
clio pull --config /etc/clio/pull.toml
```

Check validates configuration only. The second command runs continuously,
starting at the oldest available entry on first use. It excludes both
units using trusted `_SYSTEMD_UNIT`, preserves event time and cursor, and
maps the unit to `systemd.unit`. Query stored data with
`clio query --data-dir /var/lib/clio --service journald --json`.
The read-only journald query source has no checkpoint.

Each invocation of journalctl reads a prefix of up to 64 new entries
(128 KiB per line, 8 KiB stderr). One OTLP group up to 1 MiB is in
flight at a time. Pull honors Retry-After within a 15-second delivery
deadline. It advances only after full acceptance and a covering
`GET /stats` watermark on the same socket, or for excluded entries.
On cap failure, ambiguous delivery, partial rejection or timeout, inspect
the error and collector state before restarting. Restart can duplicate
accepted records. Avoid automatic restart loops.

If the saved entry or boot cannot be verified, pull records
`clio.pull.gap` and stops. Restore socket access if evidence is pending.
After investigating the missing interval, explicitly acknowledge the gap
and then restart acquisition.

```bash
clio pull rebase --config /etc/clio/pull.toml --source local
clio pull --config /etc/clio/pull.toml
```

Rebase requires synced gap evidence. It resets the starting point to the
oldest available entry and can replay retained records. The collector
keeps a `pull.gap` marker even after retention. Unknown time bounds make
all scans of this stream partial, including after rebase. An empty journal
read proves no completeness.

## Inspect a stream

```bash
clio stats --dir /var/lib/myapp/logs --json
clio tail  --dir /var/lib/myapp/logs -n 20
ls -l /var/lib/myapp/logs
```

`clio stats` reports the stored policy and `health`: `hot_bytes` (raw active
files), `cold_bytes` (segments), `segment_count`, `oldest_ts_ms`,
`newest_ts_ms`, and `actual_retention_seconds`, plus compression ratio and
level/service counts from segment indexes. Its `written_records` and
`dropped_records` are zero: those counters live in the writing process
(`WriterStats` via `Logger::stats()` in Rust, `stats()` / `Stats()` on the
Go, Node, and Python sinks).

A healthy stream contains `owner.lock`, `policy.json`, one or a few
`active-<n>.jsonl` files, and `seg-<n>.jsonl.zst` / `seg-<n>.idx.json` pairs.
Lingering `*.tmp` files or a segment without an index are cleaned up by the
next owner start.

## Who maintains a stream

Rotation, compression, and retention are done by the **owner**:

| Owner | Maintenance |
| --- | --- |
| Rust application with `AsyncLogWriter` | Background thread: compression after rotation, retention every minute |
| `clio ingest` (Go, Node, Python SDKs, OTLP import) | Every minute and at exit |
| Nobody (for example a stream written only by `clio emit --dir`) | Run `clio maintain` periodically |

`clio maintain` takes ownership for its run. If another process owns the
stream it prints `owner_busy: true`, changes nothing, and exits `0`; the
running owner does the work itself. Scheduling `clio maintain` against an
owned stream is therefore harmless but unnecessary.

Example systemd units for a stream without a long-running owner:

```ini
# /etc/systemd/system/myapp-logs-maintain.service
[Service]
Type=oneshot
User=myapp
ExecStart=/usr/local/bin/clio maintain --dir /var/lib/myapp/logs --json

# /etc/systemd/system/myapp-logs-maintain.timer
[Timer]
OnCalendar=*:0/10
Persistent=true

[Install]
WantedBy=timers.target
```

Run maintenance as the same user that owns the directory. Note that
`clio maintain` creates the directory (mode `0700`) if it does not exist.

## Change retention or rotation

```bash
clio maintain --dir /var/lib/myapp/logs --retain 7d --max-bytes 2147483648 --json
clio maintain --dir /var/lib/myapp/logs --rotate 30m --segment-bytes 16777216
```

The flags rewrite `policy.json` and apply it immediately. Durations accept
`ms`, `s`, `m`, `h`, `d`. Constraints: `retain` ≥ 60 s, `rotate` between 1 s
and `retain`, `segment-bytes` ≥ 4096, `max-bytes` ≥ 2 × `segment-bytes`.
The flags only take effect when `clio maintain` becomes the owner; with a
running owner, stop it, run `clio maintain` with the new flags, and restart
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
2. Free space or lower the budget: `clio maintain --dir DIR --max-bytes N`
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
- `clio emit --dir` and `clio ingest` are meant for directories they own; do
  not point them at an application's stream.
- The lock is released when the owner exits, including on a crash; there is
  no stale-lock cleanup to perform.

## Damaged segments

A segment that fails to decompress or fails its checksum is skipped, counted,
and makes queries over it `partial` (`source ... is missing input`). It is
not repaired. Retention deletes it in time; to remove it earlier, stop the
owner and delete both `seg-<n>.jsonl.zst` and `seg-<n>.idx.json`, accepting
the loss.

## Cut over from a legacy directory

Clio 0.2 reads legacy (0.1) directories but never writes or maintains them;
opening one as owner fails with "legacy (0.1) directory".

1. Stop the legacy writer and its maintenance timer (the old
   `clio maintain --dir OLD` would now fail).
2. Start `clio serve` on a new data directory and point official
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
   clio query --sources /etc/myapp/clio-cutover.json --mode fanout --from 24h --json
   ```

4. Nothing prunes the legacy directory any more. Once its newest data is older
   than your retention window, delete it and drop it from the sources file.

## Metric intervals

### Emitting

```bash
clio agg --dir /var/lib/myapp/logs --emit-metrics \
  --out /var/lib/myapp/metrics --emitter api-logs \
  --interval 60s --group-by service,level --metric-field latency_ms
```

- Each run recomputes the closed intervals ending within the recent window
  (2 × 2 min lateness + one interval) and every stored interval that is not
  `complete`. Schedule it at least once per interval width; runs further
  apart than the window leave `missing` intervals.
- `--from`/`--to` backfill a range of closed intervals instead:
  `clio agg ... --emit-metrics --from 6h`.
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
clio metrics --dir /var/lib/myapp/metrics --from 1h
clio metrics --dir /var/lib/myapp/metrics --emitter api-logs --name clio.logs.errors --from 24h --json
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
first run only the recent window exists, so `clio metrics --from 1h` reports
older intervals as `missing` until you backfill them.

## Ingest

`clio ingest --stream DIR [--format ndjson|otlp-json] [FILE...]` reads files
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
clio ingest --stream /var/lib/otel/logs --format otlp-json /var/log/otel/logs.json
```

## Queries that do not exit 0

| Exit | Meaning | Next step |
| --- | --- | --- |
| `3` with `unverified` | Answer came from journald, VictoriaLogs, or a command | Usable; it cannot be proven complete |
| `3` with `partial` | Unreadable files, retention gap, row cap, or a failed fan-out member | Read `reasons`; narrow `--from` to inside the retention window |
| `1` with `unavailable` | No source answered | Inspect `sources_tried[].error`; check paths, `journalctl`, endpoints |
| `1` otherwise | Invalid filter or configuration | Fix the message shown; `clio validate --kind sources --file FILE` |
| `2` | Invalid command line | `clio <command> --help` |

## Prometheus acquisition and metric rules

Configure a Unix socket and dedicated socket group in serve. Run pull
under a separate UID with access to the target and socket and a private
state directory. Keep the store, owner lock and sink secrets inaccessible.
Only the journal adapter needs journal access. Validate both configurations
before starting acquisition.

```bash
clio pull check --config examples/pull-metrics.toml
clio rule check --config examples/metric-rule.toml
clio pull --config examples/pull-metrics.toml
```

The [pull example](../examples/pull-metrics.toml) expects a loopback
exporter and a configured serve socket. Use a stable, unique target ID.
Scrapes are staggered. Each target has one outstanding run at most.
Review `clio metrics targets` and `clio metrics gaps` after an outage.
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
clio replay --config examples/metric-rule.toml --rule cpu-pressure --since 5m --json
clio replay --config examples/metric-rule.toml --rule cpu-pressure --since 5m --mode decision --json
```

Recompute uses a pinned raw snapshot, event-time windows and observations
received through each aligned step plus lateness. It starts with fresh
episodes. Include enough history for lookback and timers. When enabled,
the private journal supplies restart times. Decision mode reads recorded
transitions only. Missing history yields incomplete coverage. Neither
mode delivers actions. The older `metric_name` and `temporality` rules
continue to use minute windows.

### Reproduce the Linux sizing run

From the repository root on a Linux host with CPU PSI enabled, run the
following in a private workspace with a temporary directory on local disk.

```bash
nix develop -c bash -c 'cd rust && cargo build --release -p clio-cli && python3 crates/clio-fs/examples/metric_sizing.py target/release/clio'
```

The harness runs separate serve and pull processes under the benchmark
account. It uses two Tokio workers, one glibc arena, 64 KiB trim and mmap
thresholds, default raw limits and 128 GiB metric and 160 GiB global caps.
Seed 731 generates 10,000 series with six labels including target ID, ten
rotating identities per target, numeric CPU PSI captures and 500 OTLP
cgroup series. Host, network and cgroup observations arrive every 15 s.
Unit, database and disk observations arrive every 30 s. Thirty daily
cohorts preload 300,000 points. During the 92 s live run, the last minute
samples steady RSS and times concurrent one-second-lookback
`avg(cgroup_usage)` queries including CLI startup. Both profiles use a
64 MiB memory ceiling because a 32 MiB ceiling rejected some frames.
Latency is the nearest-rank p95.

**Capacity limit.** Full cadence would require 1,296,000,000 points in
30 days before markers. The v1 manifest cannot represent that workload
even with the provisioned disk. The harness computes an optimistic lower
bound of 4,774,965 manifest bytes against a 4,194,304-byte ceiling from
the WAL seal threshold, bounded overlap workspace and minimum record
sizes. The sparse preload cannot establish full-density retention or
peak temporary space at that density. Do not size a 30-day deployment
from this measurement or extrapolate to one million series.

On a Linux x86-64 Intel Core Ultra 7 270K Plus host with 98,200,548 KiB
RAM and NVMe storage, the reference run recorded 21 scrapes, no missed
ticks and no drops. Preload including JSON generation and gzip ran at
19,113.9733 points/s. Live ingestion averaged 498.5025 points/s.
The store held 345,875 unique samples in 189 frames, using 14,308,811
bytes (41.36989 bytes/sample). Blocks including indexes took 14,209,188
bytes, WAL 40,572 and metadata 59,051. Sampled peak disk use was
14,308,811 bytes. Sampling can miss brief compaction peaks.

| Process | Steady p95 RSS (KiB) | Peak RSS (KiB) |
| --- | ---: | ---: |
| serve | 37,908 | 40,448 |
| pull | 23,812 | 23,812 |

Across 30 queries per profile, constrained p95 was 104.479638 ms and
performance p95 was 27.915037 ms. Repeat on representative hosts before
choosing limits.
