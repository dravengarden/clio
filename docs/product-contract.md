---
description: Summarizes the foundational 0.2 storage and diagnostic guarantees and their limits.
---

# Product contract

This is the single normative summary of what Clio 0.2.0 guarantees and what
it deliberately does not. Other documents explain implementation and
operation; they must not contradict this one.

## Purpose

Clio stores diagnostic logs on the machine that produced them, answers
queries over those logs and other log sources, and turns logs into small
metrics. It is a library plus a CLI. It is not a log shipping pipeline, a
central log database, or a network service.

## Principle

Logs must be reliable with very high probability, not absolutely. Losing a
few records in a rare failure is acceptable; slowing the application, or
adding complexity to prevent rare losses, is not.

## Guarantees

### Writing

1. **No application impact.** A `Logger` call (`info`, `error`, `event`, ...
   on the embedded Rust writer or on a Go, Node, or Python sink) only
   validates, serializes, and enqueues. They never block
   and never perform I/O. When the bounded queue is full the record is
   dropped and counted, and the call returns `false`. Attribute values are a
   closed set of types; a sink call with a value outside it (for example
   `null` or an object) is dropped and counted the same way.
2. **One writer per stream.** A stream directory has exactly one owner, the
   process holding `owner.lock`. A second writer fails with "stream is owned
   by another process". Readers take no locks.
3. **Crash consistency at file granularity.** A finished segment is visible
   only after its index file is renamed into place. A crash never leaves a
   half-written segment or index visible; startup deletes incomplete work.
4. **Bounded loss on crash.** A process crash loses at most the records still
   queued in memory (the embedded writer appends at least once per second).
   Data already appended survives a process crash.
5. **Write errors seal the file.** After a failed append (for example a full
   disk) the batch is dropped and counted and the active file is closed, so a
   partial line is never followed by more data.
6. **Retention never resurrects data.** Interrupted retention cannot bring
   expired records back.

### Reading

1. **Every query result states its coverage.** `clio query --json` returns
   a `coverage` value, `reasons` when coverage is not
   `complete`, `truncated`, and every source attempted in `sources_tried`.

   | Coverage | Meaning | Exit code |
   | --- | --- | --- |
   | `complete` | Nothing is known to be missing | `0` |
   | `unverified` | The answering source cannot prove completeness (journald, VictoriaLogs, command) | `3` |
   | `partial` | Some input is known to be missing (unreadable files, retention, row caps, failed fan-out members) | `3` |
   | `unavailable` | No source answered | `1` |

   Invalid arguments exit `2`; other errors exit `1`.
2. **Retention is visible.** A query whose window reaches into data already
   removed by retention is `partial`.
3. **Damaged files are skipped and reported**, never silently treated as
   empty: they make the result `partial`.
4. **Truncation is visible.** When `--limit` or `--max-bytes` cuts the
   result, `truncated` is `true` and the newest matching records are kept.
5. **Legacy compatibility.** Legacy directories written by Clio 0.1 remain
   readable by `query`, `agg`, `tail`, and `stats`. Clio 0.2 never writes to
   or maintains them.

### Metrics

1. **Idempotent intervals.** Each metric interval is one file per emitter,
   replaced atomically when recomputed. An interval can never be counted
   twice.
2. **Coverage per interval.** Every interval is `complete`, `partial`,
   `stale` (a later recomputation saw less input and kept the stored points),
   or `missing`. `clio metrics` is `complete` (exit `0`) only when every
   interval in the window is complete; otherwise it exits `3`.
3. **Emitter identity.** An emitter id is bound to its job definition and its
   input streams; reusing an id with a different job is refused.

### Ingest

1. `clio ingest` owns its stream and appends what it receives. With batch
   framing, it answers each batch with `ok` (appended) or an error reason.
2. OTLP/JSON logs are stored as received: all `LogRecord` fields, resource,
   and scope. Malformed records are rejected and counted; valid siblings
   continue.

### Privacy and safety

1. Clio opens no listening socket.
2. Stream and metric directories are created with mode `0700`.
3. Outbound `event` payloads are sanitized and capped at 4 KiB.

## Non-guarantees

These are deliberate. Do not build on them.

- **Not durable on power loss.** Records appended to the active file are not
  `fsync`ed until rotation; a power loss can drop the unsynced tail.
- **No exactly-once or at-least-once delivery.** Sinks do not retry.
  A batch without a reply when the child exits is counted as unknown;
  records logged while the child restarts are dropped.
- **Budgets are approximate.** `max_bytes` and the queue limit are enforced
  approximately; a full disk drops records.
- **No repair.** A damaged segment is skipped, not repaired.
- **Remote sources are not authoritative.** journald, VictoriaLogs, and
  command sources can never yield `complete`.
- **No deduplication** of records returned by different sources in fan-out
  mode.
- **Stored records are not redacted.** Redaction applies to outbound events,
  not to local logs.
- **Late records.** Metric emission recomputes recent intervals (two times a
  two-minute lateness allowance plus one interval) and any incomplete stored
  interval; records arriving later than that are not reflected.
- **`clio agg` reports partial coverage** (exit 3) for unreadable files,
  retention gaps or matching records omitted by the 1,024-group accumulation
  cap. A top-only output limit does not degrade coverage.

## Platforms

The CLI is supported on Linux x86_64 and aarch64 and on macOS on Apple
silicon. Windows and Intel macOS are not supported. The SDKs require
Rust 1.97+, Go 1.24+, Node 22+ (Workers and Bun for the core entry), or
Python 3.10+.
