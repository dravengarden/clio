---
description: Explains query inputs, filters, source selection, coverage, and diagnostic command output.
---

# Query language and query contract

This document specifies how `vela query`, Use `vela query --data-dir ./data --service api --json` to select a service
or omit `--service` for all services. A single `log_fs` path can point to
`./data`, `./data/logs` or one stream. Empty collections are complete.
Skipped symlinks and damaged streams produce partial coverage.

For full scans use `vela schema --data-dir ./data --json` or
`vela plan run --file plan.toml --data-dir ./data --json`. These share
compute limits across streams and avoid the source-chain sample cap.

`vela agg`, `vela tail`, and
`vela metrics` select records, which sources they read, and how they report
coverage and exit codes. `vela <command> --help` is the authoritative flag
list; this document must match it.

## Selecting the input

`vela query` reads exactly one of the following, in this order of
precedence:

| Input | Flag | Notes |
| --- | --- | --- |
| Files | `--file FILE` (repeatable) | Read-only; `.zst` decompressed on the fly; `--map` for foreign JSON |
| Sources config | `--sources FILE` or `VELA_SOURCES` | Chain of sources, see [Sources](#sources) |
| Server data directory | `--data-dir DIR` | Discover `logs/<service>/` across services. Overrides `VELA_SOURCES` and conflicts with explicit `--sources`, `--dir` or `--file` |
| Stream directory | `--dir DIR` | `log_fs` source; add `--journald-fallback` to fall back to journald |
| Discovered config | — | First of `$XDG_CONFIG_HOME/vela/sources.json`, `~/.config/vela/sources.json`, `/etc/vela/sources.json` |
| Default | — | journald (with `--service` as the unit) |

`vela agg`, `vela tail`, and `vela stats` read one stream directory
(`--dir`, store or legacy (0.1) layout) and refuse a directory that holds
several. `vela metrics` reads a metrics directory written
by `vela agg --emit-metrics`.

## Time bounds

`--from` and `--to` are inclusive and accept:

- epoch milliseconds: `1796028773002`
- RFC 3339: `2026-11-30T10:00:00Z`, `2026-11-30T10:00:00.123+08:00`
- a duration before now: `500ms`, `30s`, `15m`, `6h`, `7d`

Bounds compare against each record's effective time
([otel-mapping.md](otel-mapping.md#record-and-logrecord)).

## Simple filters

| Flag | Commands | Meaning |
| --- | --- | --- |
| `--level L` | query, agg | Minimum level: `trace`, `debug`, `info`, `warning`/`warn`, `error`/`err`, `critical`/`crit`/`fatal` |
| `--service S` | query, agg | Service equals `S`; a `.service` suffix is ignored on either side (`api` matches `api.service`) |
| `--code C` | query | `code` equals `C` (legacy row `code`, `legacy.code`, or `event_name`) |
| `--contains T` | query | Case-insensitive (ASCII) substring of the message, code, or any string field |
| `--where k=v` | query (repeatable) | Field `k` equals `v` (non-string values compare by their JSON text) |
| `--filter EXPR` | query, agg | Boolean expression, see below |

All given filters must match. Simple filters run before `--filter`.

## Filter expressions

```text
expr    := or
or      := and ( "or" and )*
and     := unary ( "and" unary )*
unary   := "not" unary | "(" expr ")" | "exists" path
         | path ["not"] "in" ( "(" literal ("," literal)* ")" | "[" literal ("," literal)* "]" )
         | path op literal
op      := "=" | "==" | "!=" | "<" | "<=" | ">" | ">=" | "=~" | "!~"
path    := body | msg | message
         | severity | level
         | service | code | id | trace_id | ts | time
         | attributes.<key> | attributes["<key>"]
         | fields.<key> | fields["<key>"]
         | resource.<key> | resource["<key>"]
         | scope.name | scope.version
         | <bare-name>
literal := "string" | 'string' | number | true | false | null | bare-word
```

Keywords (`and`, `or`, `not`, `exists`, `in`) are case-insensitive.

Equality and `in` predicates on `trace_id`, `span_id`, `code`/`event_name`,
`service`, and `level` lower bounds are eligible for pruning with
per-segment Bloom indexes (`seg-<n>.idx.json`) and raw-line byte prefiltering
on validated compressed segments.

New v6 segments can also rule out exact `systemd.unit` matches and
impossible `--contains` substrings. They check required three-byte
fragments within ASCII alphanumeric runs. A recorded journal gap has
unknown bounds and remains visible even if every segment is skipped.

Segments with a [block index](storage.md#block-index-seg-nblocks) are pruned in
blocks of about 256 KiB by all of these conditions and by time. A `--contains`
text narrows the search if it has at least three ASCII letters in a row.

### Paths

| Path | Value |
| --- | --- |
| `body`, `msg`, `message` | The message (string body, or the JSON text of a structured body) |
| `severity`, `level` | The level; compared by severity order |
| `service` | `service.name` of the record's resource |
| `code`, `id`, `trace_id` | As in [query projection](otel-mapping.md#query-projection) |
| `ts`, `time` | Effective time in epoch milliseconds |
| `attributes.<key>`, `fields.<key>` | One attribute. A dotted key is one flat key: `attributes.http.route` is the attribute `"http.route"` |
| `attributes["<key>"]` | Same, for keys with unusual characters |
| `resource.<key>` | A resource attribute other than `service.name`, e.g. `resource.host.name` |
| `scope.name`, `scope.version` | The instrumentation scope |
| `event_name`, `span_id`, any other bare name | The field of that name, e.g. `event_name = "db.timeout"` |

### Semantics

- A missing path makes every comparison and regex **false**; use `exists`
  or `not exists` to test presence.
- Numbers compare numerically, strings with strings (byte order), booleans
  with booleans, and `null` equals `null`. Comparing different kinds is
  false, except `!=`, which is true.
- `level`/`severity` compare against a level name: `level >= warning`.
- `=~` and `!~` take a string regex (Rust `regex` syntax, linear time,
  case-sensitive; use `(?i)` for case-insensitive). Non-string values are
  matched against their text form.
- Quoted literals are always strings. A bare word is a string unless it is
  `true`, `false`, `null`, or a number. A bare dotted word is one string
  (`event_name = db.timeout`).
- Limits: 4 KiB of expression text, 64 predicates, regexes up to 1 MiB
  compiled.

### Examples

```bash
vela query --dir ./logs/api --filter 'level >= warning and attributes.http.route =~ "^/v1/"'
vela query --dir ./logs/api --filter 'resource.deployment.environment.name = prod and not exists trace_id'
vela query --dir ./logs/api --filter 'event_name = "db.timeout" or (attributes.latency_ms > 500 and service = api)'
vela query --dir ./logs/api --filter 'scope.name = "api.http" and body =~ "(?i)timeout"'
vela agg   --dir ./logs/api --filter 'attributes["user.tier"] = premium' --group-by http.route
```

## Output limits

| Flag | Default | Effect |
| --- | --- | --- |
| `--limit N` | 200 | Keep the newest `N` matches |
| `--max-bytes N` | 262144 | Keep the newest matches whose serialized size fits |
| `--json` | off | Print the full result document |

Records are always returned oldest first. When a limit cuts the result,
`truncated` is `true`.

- Stream directories (`--dir`, `log_fs`) keep the **newest** matches; the
  scan visits files newest first and skips segments whose index shows they
  cannot hold a record newer than the oldest one already kept.
- Files (`--file`, `ndjson_file`) are read in order and reading **stops at
  the first** `--limit` matches. Narrow the window with `--from`/`--to` to
  reach later lines.
- When several sources answer (fan-out), the merged rows are cut to the
  newest `--limit`.

Without `--json`, records print one per line as
`<ts_ms> <level> <service> <code> <msg>` on stdout, and a summary line
`# coverage=<c> records=<n> truncated=<bool>` plus one `# <reason>` line per
reason on stderr.

## Foreign files and `--map`

`vela query --file` reads, line by line:

- Vela lines: legacy rows, `record`, and definition lines (so a store's
  `active-*.jsonl` or `seg-*.jsonl.zst` can be read directly);
- OTLP/JSON `ExportLogsServiceRequest` lines (Collector file exporter);
- any other JSON object, whose core fields are found by `--map` or by
  default keys:

| `--map` key | Default keys tried |
| --- | --- |
| `time` (or `ts`) | `ts_ms`, `time_unix_nano`, `observed_time_unix_nano`, `ts`, `time`, `timestamp`, `@timestamp`, `t` |
| `level` (or `severity`) | `level`, `severity_number`, `severity`, `lvl`, `severity_text` |
| `msg` (or `message`, `body`) | `msg`, `message`, `body`, `MESSAGE` |
| `service` | `service`, `service.name`, `app`, `logger`, `_SYSTEMD_UNIT` |
| `code` | `code`, `error_code`, `event_name` |

```bash
vela query --file app.ndjson --map time=ts,level=lvl,msg=message,service=app --level warning
vela query --file otel-export.json --filter 'resource.k8s.pod.name =~ "^api-"' --json
```

Lines longer than 16 MiB, lines that are not valid JSON, and OTLP records
the decoder rejects are skipped and make the result `partial`. OTLP records
without `timeUnixNano` or `observedTimeUnixNano` have time 0 here.

## Sources

A sources file selects and orders sources:

```json
{
  "version": 1,
  "sources": [
    {"name": "local", "kind": "log_fs", "priority": 0, "path": "/var/lib/myapp/logs"},
    {"name": "export", "kind": "ndjson_file", "priority": 5, "path": "/var/log/otel/logs.json", "map": {"time": "ts"}},
    {"name": "vlogs", "kind": "victoria_logs", "priority": 10, "endpoint": "https://logs.example.com"},
    {"name": "journal", "kind": "journald", "priority": 20, "unit": "myapp.service"},
    {"name": "remote", "kind": "command", "priority": 30, "command": ["ssh", "node-1.example.test", "vela", "query", "..."], "env": {}}
  ]
}
```

| Kind | Required | Coverage it can report |
| --- | --- | --- |
| `log_fs` | `path` (server data directory, logs root or stream) | `complete` or `partial` |
| `ndjson_file` | `path`; optional `map` | `complete` or `partial` |
| `victoria_logs` | `endpoint` | `unverified`, or `partial` when its row cap was hit |
| `journald` | optional `unit` (else `--service`) | `unverified`, or `partial` when its row cap was hit |
| `command` | `command` argv (no shell); optional `env` | `unverified`, or `partial` when it printed more than `--limit` matches |

Sources run in ascending `priority`. Unknown fields are rejected; validate a
file with `vela validate --kind sources --file sources.json`. A `command`
source must print legacy rows (`ts_ms`, `level`, `service`, `msg`, ...;
`contracts/legacy-row.json`).

`--mode fallback` (default) and `--mode fanout` are described in
[architecture.md](architecture.md#read-path-zero-spof). Fan-out does not
deduplicate rows returned by more than one source.

## Result document

```json
{
  "coverage": "complete",
  "truncated": false,
  "bytes": 251,
  "sources_tried": [
    {"name": "local-fs", "kind": "log_fs", "status": "ok", "records": 1}
  ],
  "records": [
    {"ts_ms": 1796051941199, "level": "error", "service": "api", "code": "db.timeout",
     "msg": "upstream timeout",
     "fields": {"event_name": "db.timeout", "http.route": "/v1/items", "latency_ms": 120,
                "resource.deployment.environment.name": "prod", "scope.name": "api.http"}}
  ]
}
```

- `reasons` is omitted when empty.
- `sources_tried[].status` is `ok`, `unavailable` (missing directory, binary,
  or configuration), or `error`; failed attempts carry `error`.
- `bytes` is the serialized size of `records`.

## Coverage and exit codes

| Coverage | When | Exit |
| --- | --- | --- |
| `complete` | Local sources read everything in the window | `0` |
| `unverified` | The answer came from journald, VictoriaLogs, or a command | `3` |
| `partial` | Unreadable files, a window reaching into pruned data, a remote row cap, or a failed source in fan-out | `3` |
| `unavailable` | No source answered | `1` |

Other errors (invalid filter, unreadable configuration) exit `1`; invalid
command-line usage exits `2`.

Rules:

- **Fallback:** sources are asked in priority order and the first answer
  with records is used, with its own coverage. Failures before it are listed
  in `reasons` but do not lower coverage. An empty answer never wins over
  records (sources often hold different data, for example a remote log
  service followed by unrelated local stores). When every source is empty,
  coverage is the weakest of the sources that answered.
- **Fan-out:** coverage is the weakest member's; any failed member makes the
  result at least `partial`.
- `truncated` by `--limit` or `--max-bytes` alone does not lower the coverage
  of a local source: the newest records are complete.

Scripts should branch on the exit code first and on `coverage` and `reasons`
second:

```bash
vela query --sources sources.json --level error --from 30m --json > out.json
case $? in
  0) echo "complete" ;;
  3) jq -r '.coverage, .reasons[]?' out.json ;;   # usable, but not proven complete
  *) echo "no answer" >&2 ;;
esac
```

## `vela agg`

```bash
vela agg --dir DIR [--group-by service,level] [--bucket 5m] [--metric-field F]
         [--from ...] [--to ...] [--level L] [--service S] [--filter EXPR] [--top 50] [--json]
```

- `--group-by` takes `level`, `service`, `code`, or any field name
  (`http.route`, `resource.host.name`, `field:<name>`); missing values are
  `-`.
- `--bucket` adds a time bucket to each group.
- `--metric-field` reports `samples`, `min`, `max`, `avg`, `p50`, `p95`, and
  `p99` of a numeric field.
- `--top` keeps the largest groups by count.
- Output reports `scanned_records`, `matched_records`, `segments_scanned`,
  `segments_pruned`, `segments_unreadable`, `coverage`, `reasons`,
  `truncated`, and `dropped_group_records`. At most 1,024 distinct groups
  are admitted in scan order; existing groups continue accumulating.
  Groups omitted by this cap, unreadable files, and retention gaps
  produce partial coverage (exit 3). A top-only limit truncates output
  without degrading coverage.

With `--emit-metrics --out DIR --emitter ID`, `agg` writes metric interval
files instead of printing groups; see
[runbook.md](runbook.md#metric-intervals) and
[otel-mapping.md](otel-mapping.md#metric-data-points).

| Flag | Default | Meaning |
| --- | --- | --- |
| `--out DIR` | — | Metrics directory (must not be inside a log stream) |
| `--emitter ID` | — | `[A-Za-z0-9._-]{1,64}`; bound to the job definition and inputs |
| `--interval` | `60s` | Interval width, at least `10s` |
| `--metric-prefix` | `vela.logs` | Metric name prefix |
| `--max-points` | 2000 | Series per metric and interval, including the overflow series |
| `--from` / `--to` | — | Backfill these closed intervals instead of the recent window |

## `vela metrics`

```bash
vela metrics --dir METRICS_DIR [--emitter ID] [--name METRIC]... [--from 1h] [--to ...] [--combine-emitters] [--json]
```

Reports, for every series, the summed value or merged histogram over the
window, plus `intervals_complete` and the list of `intervals_incomplete`
(`partial`, `stale`, or `missing` with a reason). `coverage` is `complete`
only when every interval of every selected emitter is complete; otherwise
`partial` and exit `3`.

## `vela tail`

`vela tail --dir DIR [-n 50] [--json]` prints the newest `n` records of one
stream, oldest first. It applies no filters and reports no coverage.

## Raw metric queries

Use the data root for raw queries. Omit `--from` for an instant result.
A range includes both endpoints when the final step lands on `--to`.
The five-minute default lookback can be shortened with `--lookback`.

```bash
vela metrics schema --dir /var/lib/vela --from 5m --json
vela metrics cardinality --dir /var/lib/vela --from 5m --limit 20 --json
vela metrics targets --dir /var/lib/vela --from 5m --json
vela metrics gaps --dir /var/lib/vela --from 5m --json
vela metrics query --expr 'sum by (target_id) (rate(requests_total[1m]))' --check
vela metrics query --dir /var/lib/vela --expr 'rate(requests_total[1m])' --from 5m --step 15s --explain
vela metrics query --dir /var/lib/vela --expr 'rate(requests_total[1m])' --from 5m --step 15s --json
```

Use `--file` for a JSON or TOML [MetricPlanV1](../contracts/metric-plan-v1.json).
`vela capabilities` lists supported functions and limits. The evaluator
uses the last write at a timestamp, left-open range windows and epoch-aligned
subqueries. For counters it includes a bounded predecessor, counts observed
increments across resets and divides by actual elapsed seconds for `rate`.
A move from 10 at second 9 to 16 at second 12 over (10,15] gives increase
6 and rate 2/s. There is no endpoint extrapolation. Check step coverage
and reasons, especially before interpreting `absent` or `unless`. Query
results include labels that diagnostics hide. Treat them as local evidence.
