---
name: clio
description: Query, aggregate, and inspect logs and metric intervals with the Clio `clio` CLI across local Clio streams, NDJSON/OTLP files, journald, VictoriaLogs, and command sources. Use when an agent needs to find log records for a service and time window, judge whether the answer is complete from `coverage` and the exit code, compute counts and latency percentiles, read emitted metrics, or inspect a Clio stream directory.
---

# Clio

Treat `clio` as a read-mostly diagnostic tool. Queries, aggregation, tail,
stats, and metrics reading never modify a store. Writing commands (`ingest`,
`emit --dir`, `maintain`, `agg --emit-metrics`) take ownership of a directory
and must only be used when the user asked for that change.

Treat [`../../docs/product-contract.md`](../../docs/product-contract.md) as
the normative boundary and
[`../../docs/query-language.md`](../../docs/query-language.md) as the flag and
filter reference. This skill is operating procedure; it must not broaden
those documents.

## Gate on the binary

```bash
clio --version          # expect "clio 0.2.x" or newer
clio query --help
```

If `clio` is missing, report it instead of falling back to ad-hoc `grep` over
store files. Store files are plain NDJSON and zstd, so `rg`/`zstdcat`/`jq`
remain a last resort, but they report no coverage.

## Choose the input

Pick exactly one, most specific first:

1. `--dir DIR` — one Clio stream directory (store or legacy 0.1 layout).
2. `--file FILE` (repeatable) — NDJSON, `.zst`, or OTel Collector file
   exporter output; add `--map time=...,level=...,msg=...,service=...` for
   foreign JSON.
3. `--sources FILE` (or `CLIO_SOURCES`) — a chain of sources with
   `--mode fallback` (default) or `--mode fanout`.
4. Nothing — `clio` uses the first `sources.json` in
   `$XDG_CONFIG_HOME/clio/`, `~/.config/clio/`, or `/etc/clio/`, else
   journald. Prefer stating the input explicitly so the result is
   reproducible.

Validate a sources file before relying on it:

```bash
clio validate --kind sources --file sources.json
```

## Query

Always use `--json` and an explicit time window:

```bash
clio query --dir /var/lib/myapp/logs --from 30m --level error --json
clio query --sources sources.json --service api --from 2026-11-30T10:00:00Z --to 2026-11-30T11:00:00Z --json
clio query --dir /var/lib/myapp/logs --from 1h \
  --filter 'level >= warning and attributes.http.route =~ "^/v1/" and resource.deployment.environment.name = prod' --json
```

- `--from`/`--to`: epoch ms, RFC 3339, or a duration before now (`15m`, `6h`, `7d`).
- `--level` is a minimum level. `--service` ignores a `.service` suffix.
- `--contains` is a case-insensitive substring; `--where k=v` is field
  equality; `--filter` is the full boolean language.
- Filter paths: `body`, `level`/`severity`, `service`, `code`, `trace_id`,
  `ts`, `attributes.<key>` (a dotted key is one flat key), `resource.<key>`,
  `scope.name`, `scope.version`, `event_name`, `span_id`. Bare dotted words
  are strings (`event_name = db.timeout`); quote anything else with spaces or
  symbols. A missing field makes a
  comparison false; use `exists`.
- `--limit` (default 200) keeps the newest matches, for stream directories
  and `--file` alike. Check `truncated`.

## Judge the answer before using it

Branch on the exit code first, then read `coverage`, `reasons`, and
`sources_tried`:

| Exit | `coverage` | What to tell the user |
| --- | --- | --- |
| `0` | `complete` | Nothing is known to be missing |
| `3` | `unverified` | Answer came from journald, VictoriaLogs, or a command; usable, not provably complete |
| `3` | `partial` | Some input is missing: unreadable files, a window reaching into data removed by retention, a remote row cap, or a failed fan-out member — quote `reasons` |
| `1` | `unavailable` | No source answered — quote `sources_tried[].error` |
| `1` | — | Invalid filter or configuration (message on stderr) |
| `2` | — | Invalid command line |

Rules:

- Never report "no errors found" from an exit `3` or `1` result without the
  coverage caveat. An empty `complete` result is the only evidence of
  absence.
- In fallback mode the answer comes from the first source, in priority
  order, that returned records: the first `sources_tried` entry with
  `status == "ok"` and `records > 0`. Name it. Failures listed in `reasons`
  before it do not weaken its coverage. When every source was empty, there is
  no answering source and coverage is the weakest of the sources asked.
- If `truncated` is true, narrow the window or filter instead of raising
  `--limit` blindly.
- If `partial` cites retention, move `--from` inside the retention window
  (`clio stats --dir DIR --json` shows `policy.retain_seconds` and
  `health.oldest_ts_ms`).

## Aggregate

```bash
clio agg --dir /var/lib/myapp/logs --from 6h --group-by service,level --json
clio agg --dir /var/lib/myapp/logs --from 1h --group-by http.route --metric-field latency_ms --bucket 5m --json
clio agg --dir /var/lib/myapp/logs --from 1h --filter 'resource.host.name = node-1' --group-by code --top 20 --json
```

Groups carry `count`, `error_count`, and, with `--metric-field`, `samples`,
`min`, `max`, `avg`, `p50`, `p95`, `p99`. `clio agg` exits `3` when
some input could not be read (`segments_unreadable > 0`); also check that
`--from` lies within retention before calling the numbers complete.

## Read metric intervals

```bash
clio metrics --dir /var/lib/myapp/metrics --from 1h --json
clio metrics --dir /var/lib/myapp/metrics --emitter api-logs --name clio.logs.errors --from 24h --json
```

Exit `0` means every interval in the window is `complete`. Exit `3` lists
each other interval in `intervals_incomplete` as `partial` (input missing),
`stale` (a later recomputation saw less input; stored values kept), or
`missing` (never computed). Report totals together with the incomplete
intervals. Different emitters are separate unless `--combine-emitters`.

Emitting intervals (`clio agg --emit-metrics --out DIR --emitter ID`) writes
files; do it only when asked. A changed job needs a new emitter id.

## Inspect a stream

```bash
clio stats --dir /var/lib/myapp/logs --json
clio tail --dir /var/lib/myapp/logs -n 20 --json
```

`stats` shows the policy, hot/cold bytes, segment count, and the oldest and
newest record times. `tail` shows the newest records without filters or
coverage.

## Preserve ownership boundaries

- Never run `clio maintain`, `clio ingest`, or `clio emit --dir` against an
  application's stream unless the user asked; each takes ownership.
  `maintain` on an owned stream reports `owner_busy: true` and changes
  nothing.
- Never delete store files to "fix" a query; damaged segments are already
  skipped and reported.
- Never write to a legacy (0.1) directory; Clio refuses it.
- Log records can contain personal data and secrets. Quote only the records
  needed to answer, and do not upload them anywhere.

Read [references/output.md](references/output.md) for the exact JSON shapes.
