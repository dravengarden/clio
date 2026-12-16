# Recover journal acquisition automatically and report when it falls behind

## Goal

Keep journal acquisition running through temporary faults, and make it
visible when it is not.

## Problem

- Any error outside the delivery retry loop ends the journal worker for
  good. It has stopped for three different reasons within a few hours:
  a delivery deadline, a connection reset and an oversized entry. Each
  cause was fixed, but the next unexpected one would have the same effect.
- With Prometheus or probe adapters configured, the process does not exit,
  because it waits for their threads, which keep running. The service
  manager therefore sees a healthy unit and never restarts it.
- `/healthz` belongs to the collector and still reports `ok`. One stop went
  unnoticed for 36 hours.

## Design

Retry inside the journal worker, so the other adapters keep running. Every
retry rereads from the saved checkpoint, so no entry is skipped.

| Failure | Examples | Response |
| --- | --- | --- |
| Not delivered | socket refused, 429/502/503/504, `journalctl` timeout or malformed output | Retry until it succeeds |
| Delivery uncertain | connection lost after sending, 500, missing receipt, no sync proof in time, checkpoint write failed | Retry at most 10 times from the same checkpoint, then stop the journal worker |
| Refused | other 4xx, partial success | Stop the journal worker at once |
| Journal gap | vacuumed or mismatched saved entry | Unchanged: record evidence, stop, require `rebase` |

Backoff starts at 1 second, doubles to a 5-minute ceiling and resets when the
checkpoint advances. It applies on top of the existing 15-second delivery
deadline and its short retries.

The limit on uncertain deliveries bounds duplicates to 10 groups, or 640
records, per incident. Duplicates share `journal.cursor`, so a reader can
identify them.

Stopping the worker does not stop the other adapters. A journal-only process
still exits with an error. The worker writes its state to a private
status file, and the new `vela pull status` command reads it. A timer can run
that command and let the service manager report the failed unit. No new
network listener, credential or outbound alert path is added.

"Behind" means the time since the worker last reached the end of the journal
with everything before it durably forwarded. It stays near zero on a quiet
host, and keeps growing if the worker is slow, stopped or not running at all.

### Alternatives

- **Exit the process and let the service manager restart it:** every journal
  fault would interrupt metric scrapes and record gaps in them.
- **Retry everything without limit:** a collector that stores data but cannot
  prove it would cause endless duplicates.
- **Report lag as a metric through the collector:** it disappears in the same
  outage it should report.

## Out of scope

- Skipping an entry that can never be read or delivered. The worker keeps
  retrying or stops, and the status check reports it.
- Prometheus and probe recovery, which already continue after a failure.
- The checkpoint format, which is unchanged, so downgrading stays safe.

## Delta

### MODIFIED req-p1a5c7 @ sha256:fc34e0331ddb: Privilege-separated journal acquisition

Run standalone Linux `vela pull` only by explicit invocation under its
own UID with journal read, socket connect and private checkpoint access.
Use independent strict configuration without collector secrets. Grant
no Vela store writes, owner lock, webhook or sink credentials. Never
spawn pull from serve or require either process for offline queries.

Invoke `journalctl` with fixed argv without a shell or mandatory
`libsystemd`. Bound child lifetime, stdout/stderr, entry bytes, records,
batch bytes, retry rate and memory. Allow one outstanding group per
source. Pause on backpressure, reap stalled children and surface cap
failures without skipping entries. Forward an entry above the byte cap
as its trusted metadata with an explicit omission marker instead of its
message, so a client-controlled message cannot stop acquisition. Exclude pull and serve units by
trusted journal metadata before forwarding to prevent feedback loops.
Use a fixed service and one stream, with trusted `_SYSTEMD_UNIT` mapped
to indexed `systemd.unit`. Preserve event time and cursor identity.
POST standard OTLP/HTTP `/v1/logs` over the restricted Unix socket only.

Serialize checkpoint writers per source. Save source identity, last
contiguous cursor and `boot_id` together by syncing a private temporary
file, renaming and syncing the directory after all forwarded records in
the group have sync proof. Deliberately filtered entries may advance
with that prefix. Honor Retry-After with bounded backoff for retryable
failures. Recover from other failures under req-v7n3qk without advancing.
Never replay a partial success wholesale. Recovery and restart may
duplicate records.

Validate the saved entry and boot before resuming exclusively after it.
Allow a verified transition to a new boot. Detect vacuum, nearest-entry
fallback, cursor mismatch and damaged state. Stop with an observable
gap and require explicit rebase to resume. Persist gap evidence in the
stream via the same durable route before rebase. Offline scans overlapping
the gap report partial coverage and a reason, conservatively widening
unknown bounds. Never infer journal completeness from an empty read.

- Verified-by: manual:Exercise reboot, vacuum, crash before checkpoint, self-logs, hung child and socket outage with separate service identities.
- Verified-by: `test:rust/crates/vela-cli/tests/pull.rs::journal_reboot_vacuum_rebase_and_offline_coverage`
- Verified-by: `test:rust/crates/vela-cli/tests/pull.rs::bounded_filtered_prefix_and_pending_gap_need_durable_evidence`
- Verified-by: `test:rust/crates/vela-cli/tests/pull.rs::retry_then_wait_for_same_epoch_and_crash_before_checkpoint`
- Verified-by: `test:rust/crates/vela-cli/tests/pull.rs::outage_hung_child_caps_and_strict_config`
- Verified-by: `test:rust/crates/vela-cli/tests/pull.rs::oversized_entries_keep_metadata_and_do_not_stop_acquisition`

### ADDED req-v7n3qk: Automatic journal recovery

Keep the journal worker running after a failure by rereading from the saved
checkpoint. Never advance past an undelivered entry. Back off from 1 second,
doubling to at most 5 minutes, and reset when the checkpoint advances. Log
each failure with its class, without journal contents.

Retry without limit when the group was certainly not accepted, including an
unavailable collector and a failed journal read. When acceptance, sync proof
or the checkpoint write is uncertain, retry at most 10 consecutive times from
one checkpoint and then stop. Stop at once when the collector refuses the
group or accepts it only in part. A journal gap always follows the gap rules
in req-p1a5c7. Retry undelivered gap evidence under the same limits.

A stopped worker must not stop other adapters. Without other adapters, exit
with an error. Only an operator restart resumes a stopped worker.

- Verified-by: `test:rust/crates/vela-cli/tests/pull.rs::journal_recovers_after_outage_and_failed_reads_without_restart`
- Verified-by: `test:rust/crates/vela-cli/tests/pull.rs::uncertain_delivery_retries_are_bounded`
- Verified-by: `test:rust/crates/vela-cli/tests/pull.rs::refused_groups_stop_only_the_journal_worker`

### ADDED req-w4h8tz: Journal acquisition status

Persist a bounded private status file in the pull state directory on every
state change and at least every 30 seconds while the worker runs. Record the
worker state (`running`, `retrying`, `stopped` or `gap`), the class of the
last failure, consecutive failures and when the worker last reached the end
of the journal with all earlier entries durably forwarded or deliberately
excluded. Never include journal contents or cursors. Failure to write it must
not interrupt acquisition.

Provide `vela pull status --config <path> [--max-behind <duration>] [--json]`.
Compute time behind from the clock at query time, so a dead process also
falls behind. Default the limit to 15 minutes. Exit 0 only when the worker is
within the limit and neither stopped nor in a gap. Exit 1 otherwise,
including missing, damaged or future-dated status. Take no lock, connect to
nothing and write nothing.

- Verified-by: `test:rust/crates/vela-cli/tests/pull.rs::status_reports_lag_stopped_gap_and_dead_worker`

## Verification

- Existing pull tests that expect an immediate exit are updated to the
  matching response in the table above. The gap, lock and configuration tests
  keep their current expectations.
- Update `docs/runbook.md`, which currently says to avoid automatic restarts,
  with the recovery rules, the status command and a timer example.
- Run `just check` and `just release-tooling-check`.

## Rollout

1. Release and deploy the new version. The existing checkpoint is reused.
2. Run `vela pull status` from a 5-minute timer under the pull account. A
   failed check leaves a failed unit, which existing host monitoring reports.
3. Confirm recovery on a disposable instance by stopping its collector, then
   starting it again. The journal must catch up without a pull restart.

Rollback is a downgrade to the previous version and removal of the timer.
The old version ignores the status file.
