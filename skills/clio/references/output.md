# Clio JSON output shapes

Shapes printed by `clio ... --json` in 0.2.0. Fields marked optional are
omitted when empty.

## `clio query --json`

```json
{
  "coverage": "partial",
  "reasons": ["source `local` is missing input"],
  "truncated": false,
  "bytes": 251,
  "sources_tried": [
    {"name": "local", "kind": "log_fs", "status": "ok", "records": 1},
    {"name": "journal", "kind": "journald", "status": "unavailable", "records": 0,
     "error": "unavailable: journalctl not installed"}
  ],
  "records": [
    {"ts_ms": 1796051941199, "level": "error", "service": "api", "code": "db.timeout",
     "trace_id": "5b8efff798038103d269b633813fc60c", "msg": "upstream timeout",
     "fields": {"event_name": "db.timeout", "http.route": "/v1/items", "latency_ms": 120,
                "resource.host.name": "node-1", "scope.name": "api.http", "span_id": "eee19b7ec3c1b174"}}
  ]
}
```

- `coverage`: `complete` | `unverified` | `partial` | `unavailable`; the
  exit code follows it (`0` complete, `3` unverified or partial, `1`
  unavailable). There is no format-version field; branch on `coverage` and
  the exit code.
- In fallback mode the records come from the first `sources_tried` entry
  (priority order) with `status` `ok` and `records > 0`.
- `reasons` (optional): why coverage is not complete, or which sources
  failed before a fallback answered.
- `sources_tried[].kind`: `log_fs` | `ndjson_file` | `journald` |
  `victoria_logs` | `command`. `status`: `ok` | `unavailable` | `error`;
  `error` is present when not `ok`.
- `records` are oldest first. Optional record fields: `id`, `code`,
  `trace_id`, `fields`. `level` is `trace` | `debug` | `info` | `warning` |
  `error` | `critical`.
- `fields` holds the OTel attributes plus `event_name`, `span_id`,
  `resource.<key>` (resource attributes other than `service.name`), and
  `scope.name` / `scope.version`.

## `clio agg --json`

```json
{
  "scanned_records": 1200,
  "matched_records": 37,
  "segments_scanned": 4,
  "segments_pruned": 11,
  "segments_unreadable": 0,
  "groups": [
    {"bucket_ms": 1796051700000,
     "key": {"service": "api", "level": "error"},
     "count": 37, "error_count": 37,
     "metric": {"samples": 37, "min": 12.0, "max": 950.0, "avg": 210.4, "p50": 140.0, "p95": 800.0, "p99": 930.0}}
  ]
}
```

`bucket_ms` appears only with `--bucket`; `metric` only with
`--metric-field` and at least one numeric value. Missing group values are
`"-"`.

## `clio agg --emit-metrics`

```json
{"emitter": "api-logs", "intervals_written": 5, "intervals_partial": 0,
 "intervals_stale": 0, "intervals_deleted": 0, "records_matched": 42}
```

## `clio metrics --json`

```json
{
  "coverage": "partial",
  "intervals_complete": 5,
  "intervals_incomplete": [
    {"emitter": "api-logs", "k": 29934190, "start_ms": 1796051400000, "end_ms": 1796051460000,
     "status": "missing"}
  ],
  "series": [
    {"emitter": "api-logs", "name": "clio.logs.errors",
     "attributes": {"level": "error", "service": "api"}, "kind": "sum", "value": 1},
    {"emitter": "api-logs", "name": "clio.logs.latency_ms",
     "attributes": {"level": "error", "service": "api"}, "kind": "exp_histogram",
     "histogram": {"count": 1, "sum": 120.5, "min": 120.5, "max": 120.5, "p50": 120.5,
                   "p95": 120.5, "p99": 120.5, "relative_error": 3.3e-7,
                   "zero_threshold": 0.0, "unmerged": 0}}
  ]
}
```

- `coverage`: `complete` or `partial` (any interval not complete).
- `intervals_incomplete[].status`: `partial` | `stale` | `missing`.
  `reason` is present for stale intervals, invalid files, and whole-emitter
  problems (`no such emitter`, `no emitters`, `unreadable job.json`).
- `series[].emitter` is omitted with `--combine-emitters`.
- `kind`: `sum` (`value` is the total), `gauge` (`value` is the newest), or
  `exp_histogram` (`histogram`).

## `clio stats --json`

```json
{
  "dir": "/var/lib/myapp/logs",
  "policy": {"retain_seconds": 259200, "rotate_seconds": 3600, "segment_bytes": 8388608,
             "max_bytes": 536870912, "zstd_level": 3},
  "health": {"written_records": 0, "dropped_records": 0, "store_errors": 0,
             "hot_bytes": 358, "cold_bytes": 0, "segment_count": 1,
             "oldest_ts_ms": 1796051941199, "newest_ts_ms": 1796051941199,
             "actual_retention_seconds": 0},
  "total_records_in_cold": 0,
  "total_raw_bytes_in_cold": 0,
  "compression_ratio": 1.0,
  "level_counts_in_cold": {},
  "services_in_cold": []
}
```

`written_records`/`dropped_records` are process-local counters and read as 0
from the CLI.

## `clio maintain --json`

```json
{"rotated": false, "pruned_by_age": 0, "pruned_by_bytes": 0, "owner_busy": false,
 "health": {"hot_bytes": 358, "cold_bytes": 0, "segment_count": 1, "...": "..."}}
```

`owner_busy: true` means another process owns the stream and nothing was
changed.

## `clio ingest` (stderr summary)

```json
{"committed": 1200, "failed": 0, "rejected": 3, "unknown_fields": 0, "oversized_lines": 0, "input_errors": 0}
```

With batch framing, each `{"batch":<seq>,"lines":<n>}` header is answered on
stdout with `{"batch":<seq>,"ok":true,"rejected":0}` or
`{"batch":<seq>,"ok":false,"error":"...","rejected":<n>}`.
