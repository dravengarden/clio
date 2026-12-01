# Clio architecture

Clio separates product-neutral primitives (record format, store, query,
contracts) from application policy (what to log, where events go, how long to
keep data). This document describes the 0.2.0 components and how data flows
between them. Guarantees are stated normatively in
[product-contract.md](product-contract.md); design rationale is in
[design/](design/overview.md).

## Components

```mermaid
flowchart LR
    subgraph Producers
      R[Rust app + clio-fs AsyncLogWriter / Logger]
      S[Go / Node / Python Sink / Logger]
      O[OTel Collector file exporter]
      N[Any NDJSON producer]
    end
    S -->|NDJSON batches over a pipe| I[clio ingest]
    O -->|OTLP/JSON| I
    N --> I
    R --> ST[(stream dir: active-n.jsonl, seg-n.jsonl.zst + idx)]
    I --> ST
    ST --> Q[clio query / tail / stats]
    ST --> A[clio agg]
    A -->|--emit-metrics| M[(metrics dir: metrics/emitter/k.json)]
    M --> MR[clio metrics]
    J[journald] --> Q
    V[VictoriaLogs] --> Q
    C[command source] --> Q
    F[NDJSON / OTLP files] --> Q
```

| Crate / package | Role |
| --- | --- |
| `clio-core` | `record`, definitions, typed attributes (`Attr`, `AttrValue`), `Resource`, `LogEvent`, `event`/`verdict`/`evidence-ref`, redaction, `EpisodeBudget`, D1 rotation SQL, filter language, exponential histograms, `QueryResult` and `Coverage`. Compiles to `wasm32`. |
| `clio-fs` | The stream owner: lock, writer thread and `Logger`, compression, recovery, retention; read-side scans for query, tail, stats, aggregation; metric interval files. |
| `clio-otlp` | Bounded decoder for OTLP/JSON `ExportLogsServiceRequest` documents. |
| `clio-sources` | `log_fs`, `ndjson_file`, `journald`, `victoria_logs`, and `command` sources plus the fallback / fan-out chain. |
| `clio-transport` | HTTP (bearer token optional) and Unix-socket `event` transports. |
| `clio-cli` | The `clio` binary. |
| Go / TS / Python SDKs | Contracts, redaction, budgets, transports, and the `Sink` / `Logger` logging API. |

## Write path

1. **Caller.** A `Logger` call (`info`, `error`, `event`, ...) checks the
   typed attributes, serializes one `record` line, and
   pushes it onto a bounded in-memory queue (32 MiB, records over 1 MiB are
   dropped). It never blocks; a full queue drops and counts the record.
2. **Writer thread.** About once per second it appends the queued lines to
   `active-<n>.jsonl` with a single write. Before the first record that
   references a resource/scope in a file, it writes that definition line, so
   every file is self-describing. No `fsync`.
3. **Rotation.** When the active file reaches `segment_bytes` (8 MiB) or
   `rotate_seconds` (1 h) it is `fsync`ed and closed, and
   `active-<n+1>.jsonl` starts. Nothing renames the finished file.
4. **Background thread.** Compresses finished files into
   `seg-<n>.jsonl.zst` and writes `seg-<n>.idx.json` (the index rename
   completes the segment), then deletes the raw file. It is rate limited
   (32 MiB/s of input), pauses while the write queue is more than half full,
   and runs retention after each compression and every minute.
5. **Shutdown.** Admission closes, everything queued is appended, the
   background job finishes, and only then is `owner.lock` released.

The Go, Node, and Python sinks mirror the caller side: a `Logger` call
enqueues into a bounded queue (8 MiB by default) and a background thread
writes framed batches to a `clio ingest` child, reads one reply per batch, and restarts the
child at most three times per minute. `clio ingest` is an ordinary stream
owner using the same store code.

See [storage.md](storage.md) for the file layout and recovery rules.

## Read path

1. **Listing.** A reader lists the directory: complete segments (index
   present), otherwise raw active files up to their last newline. Legacy (0.1)
   files in the same directory are recognized and read too.
2. **Pruning.** Segment indexes (time range, severity counts, services) let a
   query skip segments without decompressing them. Files are visited newest
   first; once `--limit` matches are held, segments that cannot contain a
   newer record are skipped.
3. **Decoding.** Each file is decoded in order. Definition lines populate a
   per-file table; each `record` line is projected into the query shape
   (time, level, service, code, message, fields). Resource attributes appear
   as `resource.<key>` fields and the scope as `scope.name`/`scope.version`.
4. **Predicates.** Simple flags (`--from`, `--to`, `--level`, `--service`,
   `--code`, `--contains`, `--where`) run first, then the `--filter`
   expression.
5. **Coverage.** Unreadable files and windows reaching into pruned data
   (`pruned.json`) make a `log_fs` result `partial`.

### Source chain

`clio query` builds a chain from `--file`, `--sources`, `--dir`
(`--journald-fallback` adds journald), or the first `sources.json` found in
`$XDG_CONFIG_HOME/clio/`, `~/.config/clio/`, or `/etc/clio/`; with none of
these it queries journald.

- **Fallback** tries sources in priority order and stops at the first
  answer with records; when every source is empty, coverage is the weakest
  of the sources asked.
  Failures before the answer are listed in `reasons` but do not lower its
  coverage.
- **Fan-out** queries every source, merges the rows by time, and reports the
  weakest coverage; any failed source makes the result at least `partial`.

Local sources (`log_fs`, `ndjson_file`) can be `complete`. journald,
VictoriaLogs, and command sources report `unverified`, or `partial` when they
stopped at their row cap. See [query-language.md](query-language.md).

## Aggregation and metrics

`clio agg` scans one stream with the same pruning and predicates, groups by
`level`, `service`, `code`, or any field (including `resource.<key>`), and
reports count, error count, and min/max/avg/p50/p95/p99 of `--metric-field`,
optionally per `--bucket`.

With `--emit-metrics`, the same scan computes OTel delta data points per
interval `(k·I, (k+1)·I]` and writes `<out>/metrics/<emitter>/<k>.json`
through a temporary file and an atomic rename. Each run recomputes the recent
window and any stored interval that was not complete; a recomputation that
sees less input than the stored interval marks it `stale` instead of
overwriting it. `clio metrics` reads the files back, adds sums and merges
histograms per series, and reports each incomplete interval. See
[otel-mapping.md](otel-mapping.md#metric-data-points).

## Events (L0–L3)

Clio's cost model keeps raw data local and sends only signal upstream:

| Tier | Content | Where it lives |
| --- | --- | --- |
| `L0` | Raw logs | Local stream directories only; queried on demand |
| `L1` | Low-cardinality metrics | Local metric intervals; optionally uploaded as bounded aggregates |
| `L2` | State transitions | Compact `event` (≤ 4 KiB) with an `evidence_ref` back to `L0` |
| `L3` | Critical faults | `event` routed to an alert path (`triage_policy` `ai_first` or `human_direct`) |

`event` transports sanitize and cap every payload; `EpisodeBudget`
deduplicates repeated alerts per episode and caps writes per window. An `L3`
event with `triage_policy: "ai_first"` carries an `evidence_ref` so an
automated agent can query the machine's logs and answer with a `verdict`
(`resolved_by_ai`, `suppress_noise`, `escalate_human`, or `needs_approval`).
Alert routers should escalate to a human when triage does not answer in time.
See [cloudflare-guide.md](cloudflare-guide.md) for an edge deployment
pattern.

## Failure behaviour

| Situation | Behaviour |
| --- | --- |
| Application crashes | At most the queued records (≈ 1 s) are lost; the next owner reuses or compresses the old active file |
| Power loss | The unsynced tail of the active file may be lost |
| Disk full while appending | Batch dropped and counted; active file sealed; next batch starts a new file |
| Disk full while compressing | Raw file stays and is retried; retention may delete raw backlog to meet `max_bytes` |
| Second writer | Fails with "stream is owned by another process"; `clio maintain` reports `owner_busy` |
| Damaged segment | Skipped; query `partial` with a reason |
| Source down | Fallback continues; listed in `reasons` and `sources_tried` |
| Ingest child dies | Client counts unknown batches, drops records meanwhile, restarts the child (≤ 3 per minute) |
