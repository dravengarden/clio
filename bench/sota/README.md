# SOTA comparison benchmark (`just bench-sota`)

The bar for Vela's storage and query engine: on the same data and the same
CPU and memory, Vela's on-disk size, ingest cost and query latency must be no
worse than the best state-of-the-art baseline. This directory loads identical
data into Vela and into each baseline, measures them the same way, checks
every query answer against ground truth, and gates on the ratio
`vela / best baseline` (lower is better; the limit is **1.10**).

It is heavy (about 25 MB of downloads, up to ~10 GB of scratch space and
15-30 minutes on 4 cores at the `default` scale) and is **not** part of
`just check`.

## Run

```bash
nix develop -c just bench-sota "$(mktemp -d -p "${TMPDIR:-/tmp}")" --cpus 4-7
# Re-evaluate an existing run against the allowlist (no baselines needed):
nix develop -c just bench-sota-compare /path/to/scratch/out/results.json
```

The recipe builds `vela` in release mode, enters the `bench` dev shell
(`nix develop .#bench`, which adds the pinned baselines) and runs
`bench/sota/sota.py run --scratch DIR`. Everything it downloads, generates or
stores goes under `DIR`; the results are `DIR/out/results.json` and
`DIR/out/summary.md`. Delete `DIR` afterwards.

Useful options (`python3 bench/sota/sota.py run --help`):

| Option | Default | Meaning |
|---|---|---|
| `--scale` | `default` | `smoke` is a 2-minute plumbing check; numbers are meaningless |
| `--datasets` | `struct,loghub,traces,metrics` | Subset of datasets |
| `--engines` | all | Subset of systems, e.g. `vela,clickhouse` |
| `--cpus` | `0-3` | CPU list every system is pinned to with `taskset` |
| `--memory` | `8G` | `MemoryMax` of every system's scope |
| `--query-runs` | 10 | Timed runs per query after one warm-up (fewer for queries slower than 3 s) |
| `--keep` | off | Keep data directories and encoded requests for inspection |
| `--strict-checksums` | off | Fail when a generated dataset differs from its pinned SHA-256 |

The exit status is non-zero when any gate row fails.

## Datasets

All datasets are pinned. Downloads are verified against the SHA-256 in
`datasets.json`, each lands in its own new directory under
`DIR/downloads/`, and only the log member of each archive is read as data.
Generated datasets are seeded; their SHA-256 for each scale is pinned in
`datasets.json` and checked on every run (a warning, or an error with
`--strict-checksums`).

| Id | Signal | Source | `default` scale |
|---|---|---|---|
| `struct` | structured logs | Port of VictoriaMetrics [`logs-benchmark`](https://github.com/VictoriaMetrics/logs-benchmark)'s synthetic generator (commit `7f1a692`): 125 hosts x 40 apps = 5,000 streams, 30-40 fields per line, about 970 B of JSON per line, level weights 10/80/7/3. gofakeit's word lists are replaced by small built-in lists, and error lines draw from 40 fixed messages so error groups exist. | 1,000,000 lines over 1 h |
| `loghub` | text logs | [Loghub-2.0](https://zenodo.org/records/8275861): OpenSSH, OpenStack, HealthApp, Hadoop, Zookeeper `*_full.log`. Body = the raw line, one stream per system, level parsed from the line when present, timestamps spread evenly over 1 h in file order. | all 1,313,239 lines |
| `traces` | spans | Generator modelled on the Jaeger ClickHouse benchmark: 10 services, 10 spans per trace, 11 attributes per span (semantic HTTP/RPC/DB attributes plus random keys from 97 keys x 1,000 values), log-normal durations, 2% errors. | 100,000 traces = 1,000,000 spans over 1 h |
| `metrics` | samples | node_exporter-like targets (CPU per core and mode, memory, load, disk, network, filesystem, softnet, processes; 289 series per target), 15 s scrape interval, counters with jitter and drifting gauges. | 25 targets x 4 h = 6.9 M samples |

The raw input (`DIR/datasets/<id>/`) is what the zstd reference points
compress: JSON lines for `struct` and `traces`, the original text for
`loghub`, and Prometheus text exposition with timestamps for `metrics`.
Timestamps are shifted at load time so the newest record lands about a minute
before the run.

## Systems and how data reaches them

| System | Version (nixpkgs 26.05) | Datasets | Ingest path | Settled size |
|---|---|---|---|---|
| Vela | this checkout, release build | all | OTLP/HTTP protobuf to `vela serve` | data directory after `vela serve` stops and `vela maintain --force-rotate` seals every stream, or `--force-compact` merges the metric blocks (its CPU is added to ingest) |
| VictoriaLogs | 1.54.0 | `struct`, `loghub` | OTLP/HTTP protobuf | data directory after `force_flush` + `force_merge` |
| VictoriaTraces | 0.12.0 | `traces` | OTLP/HTTP protobuf | same |
| ClickHouse | 26.5.1 | `struct`, `loghub`, `traces` | `INSERT ... FORMAT JSONEachRow`, 10,000 rows per insert, into the OpenTelemetry Collector ClickHouse exporter's default schema (`otel_logs`; `otel_traces` plus the `otel_traces_trace_id_ts` table and materialized view) | `sum(bytes_on_disk)` of active parts after `OPTIMIZE TABLE ... FINAL` |
| VictoriaMetrics | 1.156.0 | `metrics` | OTLP/HTTP protobuf | data directory after `force_flush` + `force_merge` |
| Prometheus | 3.12.0 | `metrics` | OTLP receiver (`translation_strategy: NoTranslation`) | a TSDB snapshot (head written as blocks); the live WAL is reported separately |
| `zstd -3`, `zstd -19` | 1.5.7 | all | the raw input | reference points only, not gated |

OTLP requests carry 1,000 records (logs, spans) grouped by resource, or one
target's 10 scrapes (metrics). Four keep-alive connections replay
pre-encoded requests as fast as each system accepts them; metric targets are
sharded across connections so each series arrives in order.

## Limits and measurements

Every server runs in its own transient scope,
`systemd-run --user --scope -p CPUQuota=<100 x cores>% -p MemoryMax=8G -p MemorySwapMax=0`,
and is pinned with `taskset -c <cpus>` to the same CPU set (default 4
cores). Go servers also get `GOMAXPROCS=<cores>` and ClickHouse
`max_threads=<cores>`. Vela's query CLI runs under the same `taskset` with
`--profile performance --max-threads <cores>`. Without `systemd-run` the
script falls back to `taskset` alone (`--no-scope`) and records that in
`results.json`.

- **Size:** both steady-state bytes per record (pre-`maintain` / pre-forced-merge,
  reported in `results.json` as `steady_state_bytes_per_record`) and post-seal
  bytes per record (`bytes_per_record` / `post_maintain_bytes`) after forced merges
  or `vela maintain --force-rotate` (`--force-compact` for metrics).
- **Ingest CPU:** the scope's `cpu.stat` `usage_usec` from the first request
  until the scope burns under 3% of a core for 5 s after forced merges,
  so background compaction is included. Reported per 1 M records and as
  records per CPU-second; wall-clock throughput is reported but not gated.
- **Peak RSS:** the largest resident set of the scope's processes, sampled
  every 250 ms and from `VmHWM` (cgroup `memory.peak`, which also counts page
  cache, is in `results.json` as `memory_peak_cgroup`).
- **Queries:** one warm-up run then up to 10 timed runs; p50 and p95 wall
  time, warm page cache, measured from the client (HTTP round trip for
  servers, process start to exit for the Vela CLI). Every warm-up and timed
  run answer is validated against ground truth outside the timed interval,
  requiring exit code `0` and `coverage == "complete"` for Vela (exit `3` or
  any partial/wrong answer fails the query). VictoriaMetrics runs with
  `-search.disableCache` so repeated queries are not served from its rollup
  cache.

### Query suite

Each query's expected answer is computed in Python from the raw data. A
system's latency counts only if its answer is correct.

| Dataset | Query | What it asks |
|---|---|---|
| logs | `window_service` | count of one service's records in a 10 min window |
| logs | `severity_error` | count of records with severity >= ERROR |
| `struct` | `attr_eq` / `attr_eq_absent` | count where `cache_status = bypass` / where `request_id` equals a value that never occurs |
| `struct` | `groupby_attr_topk` | top 10 `status` values by count |
| `struct` | `error_group_topk` | top 10 (service, message) pairs among ERROR records |
| `loghub` | `phrase` / `phrase_absent` | count of lines containing `Failed password` / an absent word |
| `loghub` | `groupby_service_topk` | lines per service |
| `traces` | `trace_by_id` | spans of one trace id (no time hint) |
| `traces` | `window_service`, `status_error` | as above, error = span status ERROR |
| `traces` | `attr_eq` / `attr_eq_absent` | `http.response.status_code = 503` / `http.route` = a missing route |
| `traces` | `groupby_name_topk`, `error_group_topk` | top 10 span names; top 10 (service, span name) among error spans |
| `metrics` | `series_range_1h` | `count_over_time` of one series over 1 h |
| `metrics` | `sum_by_rate_instant` / `sum_by_rate_range_1h` | `sum by (mode) (rate(node_cpu_seconds_total[5m]))` at one instant / over 1 h at a 1 min step (within 2% of a reference rate; extrapolation differs between engines) |

Per engine: Vela uses `vela plan run --data-dir` (with `--signal traces` for
span queries, plus `--service`, `--level`, `--from/--to` and `--contains`
prefilters), `vela trace` and `vela metrics query`; VictoriaLogs and
VictoriaTraces use LogsQL `stats`; ClickHouse uses SQL
over the exporter schema (trace lookup through `otel_traces_trace_id_ts`);
VictoriaMetrics and Prometheus use their PromQL HTTP API.

## Gate and allowlist

For every dataset the gate compares Vela with the best baseline that ran on
that dataset (zstd excluded) on: `bytes_per_record`, `ingest_cpu_s_per_1M`,
`peak_rss_bytes`, and each query's `p50_ms` and `p95_ms`. A row fails when
the ratio exceeds 1.10, when Vela's answer to a query is wrong
(`<dataset>.query.<id>.correct`), or when Vela did not run.

`allowlist.json` lists metrics Vela knowingly has not reached yet, so the gate
can be introduced now and tightened later:

```json
{"metrics": {"struct.query.attr_eq.p50_ms": {"max_ratio": 60, "reason": "row JSON scan; columnar parts planned"}}}
```

Keys are `fnmatch` patterns. With `max_ratio` the row still fails when it gets
worse than that cap; `null` accepts any ratio. A passing row that is still
allowlisted is flagged so the entry can be removed.

## Caveats

- Generated data is shaped like the public benchmarks it ports, not
  byte-identical to them, and synthetic attribute values compress differently
  from production data. Loghub timestamps are synthetic.
- ClickHouse is fed directly (no collector), so its ingest CPU excludes the
  OTLP decode that the other systems pay; the VictoriaMetrics blog's
  ClickStack numbers include the collector.
- All baselines run with their defaults except the flags listed above; none
  is tuned for this data.
- Vela's settled size depends on `vela maintain --force-rotate`; without it
  the newest data stays in raw active files (`stored.bytes_before_maintain` in
  `results.json`). Prometheus' gated size is its snapshot; its live directory
  is dominated by the WAL.
- Query latencies are warm-cache and include each client's overhead; the Vela
  CLI pays process start-up per query, which is part of its zero-SPOF design.
- Hosts are shared; pin `--cpus` to idle cores and repeat a run before acting on
  small differences. The numbers are comparable only within one run.
