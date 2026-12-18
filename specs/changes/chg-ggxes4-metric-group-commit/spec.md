# Group commit for concurrent raw metric ingest

## Goal

Let concurrent OTLP metric requests share one durable publication, so that
several collectors writing at once are not limited by one sequence of syncs
for each request. Keep the stored format, the admission of each sample and
the meaning of every HTTP answer.

## Problem

Every metric request takes the raw writer lock and runs a whole transaction:
mark `UNCERTAIN`, write and sync a WAL frame, write the manifest, replace
`CURRENT`, remove the marker. That is about 7 `fsync` calls per request,
about 2.2 ms at p50 on a local NVMe disk. Requests that arrive meanwhile wait on the lock
and then repeat the same sequence. Throughput with many concurrent writers
is therefore bounded by sync latency, not by CPU.

[req-7m3q6v](../../domains/otlp.md) already allows bounded group sync for raw
metrics; nothing implements it.

## Design

**Leader and followers.** A request that has decoded its points enqueues
them and waits. If no commit is running, the first waiter becomes the leader: it
takes up to 16 waiting requests in arrival order, commits them in one
transaction and gives each its own outcome. A request
that arrives during a commit waits for the next group, whose leader is the
first waiter. There is no timer and no wait for more requests: a lone
request commits at once, so single-connection latency does not change.

**One transaction, one frame per request.** Inside the transaction each
request is staged as today, with its own frame. Per-request limits (128
partitions, half a frame, the decode-loss ledger) apply to each request on
its own, not to the group. Limits that already add up across requests (WAL
workspace, resident bytes, series and labels, services, out-of-order
overlap) add up as if the requests had been committed one after another.

**Order within a group.** The members of a group are concurrent, so no
order among them is owed to any client. They are staged by their earliest
sample time, ties in arrival order. A producer such as the OpenTelemetry
Collector, which exports consecutive batches of the same series on several
connections at once, then stays in order per series. Staged in arrival
order, a group of 16 such requests reached the overlap limit and lost 46%
of the points in the benchmark below; sorted, it lost fewer than
sequential commits did. The frames
are appended to the WAL file, which is synced once; then the manifest and
`CURRENT` are published once. Each frame is read back and verified as today.

**Bounds.** A group holds at most 16 requests, at most the frames left
before the 64-frame seal threshold, and at most the WAL workspace reserved
for one transaction. Requests that do not fit wait for the next group.
WAL maintenance (sealing) runs once before the group, as it does today
before each request.

**Answers.**

| Group result | Answer for each member |
| --- | --- |
| Published | Its own accepted and rejected counts and reason; the group's committed position |
| Failed before anything became visible, one member | Retryable 503, as today |
| Failed before anything became visible, several members | Rolled back, then each member committed alone, as today, so one request cannot fail another |
| Publication uncertain | Non-retryable 500 for every member, as today for one request |

After its answer, each request does its own follow-up work (counters,
compute notification, observer) outside the lock, as today.

**Failure of the leader.** If the leader thread panics, every member without
an answer gets the non-retryable 500, because publication may have happened.
Followers never wait forever.

**Unchanged.** Stored format, readers, recovery, admission of each sample,
loss accounting, log and trace ingest, and the HTTP contract. No new
configuration.

## Delta

### ADDED req-g7c4m2: Group commit of concurrent metric requests

Commit concurrent raw metric requests as one transaction with a single WAL
sync and a single publication. Never delay a request to collect others; a
group holds only requests already waiting. Bound a group to 16 requests,
the frames remaining before the seal threshold and one transaction's WAL
workspace. Stage each request in its own frame with per-request limits, and
order members by their earliest sample time, ties in arrival order, so
that cumulative limits, including the out-of-order overlap limit, apply as
if they had been committed one by one in that order. Give each request its own accepted and
rejected counts and the group's committed position. On a failure before
visibility, roll back and commit the members one by one. On uncertain
publication or a leader panic, answer every unanswered member as
non-retryable.

- Verified-by: test:rust/crates/vela-fs/src/raw/tests.rs::group_commit_matches_sequential_commits
- Verified-by: test:rust/crates/vela-fs/src/raw/tests.rs::group_commit_isolates_retryable_failures
- Verified-by: test:rust/crates/vela-server/src/store_manager.rs::concurrent_metric_requests_share_publication
- Verified-by: test:rust/crates/vela-server/src/store_manager.rs::group_leader_panic_answers_followers
- Verified-by: test:rust/crates/vela-server/src/store_manager.rs::group_commit_orders_members_by_earliest_sample

## Verification

- **Equivalence**: the same requests committed as a group and one by one give
  the same samples, losses, rejections and query results.
- **Faults**: the existing restart-at-each-publication-operation tests also run
  with a group of 3 requests.
- **Benchmark** (release build, 300,800 points / 720 requests, as in the last
  round): 1, 4 and 16 concurrent connections, before and after. Expect 1
  connection unchanged within noise; more throughput and fewer `fsync` per
  request at 4 and 16 connections, and no more points lost to the overlap
  limit than sequential commits. Report CPU, p50/p99 latency, points/s and
  stored losses by cause.
- `nix develop -c just check` and `nix develop -c just release-tooling-check`.
