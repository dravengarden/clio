# Limit the memory, CPU, disk and network use of every Vela process

## Goal

Let an operator state how much of the host Vela may use, in one place, and have
every Vela process keep to it.

## Problem

Only compute commands (`vela plan`, `vela metrics query`) have complete limits.

| Resource | Can be limited today | Cannot |
| --- | --- | --- |
| Disk space | total, per stream, age, pins, spool | |
| Memory | compute commands, request size, RED series | total of a server, queues, concurrent requests |
| CPU | compute commands | server threads, compression, other queries |
| Disk bandwidth | reads of compute commands | server writes, compression, other queries |
| Network out | spool rate, remote bytes per hour | |
| Network in | request size | request rate, connections |

The fixed values are 128 connections, up to 128 MiB of requests in flight, 32 MiB
of queue and 32 MiB/s of compression for each stream, and one server thread for
each core.

## Design

Add a `[limits]` table to `vela.toml`. Every field is optional, and the defaults
keep today's behavior.

| Field | Default | Effect at the limit |
| --- | --- | --- |
| `max_threads` | all cores | Fewer threads for requests and background work |
| `max_memory_bytes` | none | Refuse new requests with 503 and `Retry-After` |
| `max_connections` | 128 | Refuse new connections |
| `max_ingest_bytes_per_sec` | none | 429 and `Retry-After` |
| `max_write_bytes_per_sec` | none | Delay background writes first, then refuse requests |
| `background_bytes_per_sec` | 32 MiB for each stream | Delay compression and verification |
| `background_cpu_ratio` | 1.0 | Pause between batches of background work |

A request is admitted or refused as a whole, before its first write becomes
visible. A request may fill several streams, and a retry after a partial write
would store and count the first ones twice. Once a request has written anything,
today's partial success and non-retryable answers apply.

The writers, the sync and the reclamation of space keep their own threads and a
fixed share of the memory. A waiting request can then never hold what its writer
needs. Preflight adds up that share and the largest request.

`max_memory_bytes` covers what Vela can count: requests in flight, queues, caches
and indexes in memory. It is not a hard ceiling for the process, because the
allocator and thread stacks add to it. The documentation shows the matching
systemd `MemoryMax`, `CPUQuota` and `IOReadBandwidthMax` settings for a hard one.

Every command that scans stored data accepts the existing compute limit options.
Without them, `vela query`, `errors`, `agg`, `status`, `slow` and `trace` use up to
4 threads and no rate limit, because someone is waiting for the answer. A server
answering remote queries uses `[compute.limits]`.

`GET /stats` and `vela capabilities` show each limit, current use and how often it
was reached.

### Alternatives

- **Only document systemd limits:** they end or stall the process and lose data.
  Vela can refuse a request so that the sender tries again.
- **One profile name for everything:** hides which resource is scarce. Compute
  profiles remain for queries.

## Out of scope

- Limits for each service or tenant.
- Changing the conservative default of compute commands.

## Delta

### ADDED req-rm5h9d: Process resource limits

Accept an optional `[limits]` table with the fields `max_threads`,
`max_memory_bytes`, `max_connections`, `max_ingest_bytes_per_sec`,
`max_write_bytes_per_sec`, `background_bytes_per_sec` and
`background_cpu_ratio`. Keep the previous behavior for an absent field. Preflight
rejects a value that could never accept the largest allowed request.

Enforce a limit before doing the work. Refuse ingest with a retryable status and
`Retry-After`, never by accepting and dropping records. Decide for the whole
request before its first visible write, and never answer with a retryable status
after one. Reserve threads and memory for writers, sync and reclamation, so that
a request waiting for them cannot block them. Background work yields
before ingest is refused. Space reclamation is never delayed by these limits.

Count requests in flight, queued records, caches and resident indexes toward
`max_memory_bytes`, and state that it is not a process ceiling. Report every
limit, its current use and how often it was reached.

- Verified-by: manual:Run each limit at a low value under load, and compare accepted records with stored records.

### ADDED req-rq2j6k: Limits for every stored-data query

Every command that scans stored logs, spans or metrics accepts the same thread,
CPU, read rate, memory and time options as compute commands. Interactive
commands default to at most 4 threads without a rate limit. Reaching the time
limit returns `partial` with a reason. The number of threads never changes a
result.

- Verified-by: manual:Compare results with 1 and 4 threads over the same store.

## Verification

- Verified-by: manual:Measure memory, CPU, disk and network use of a server under each limit.
