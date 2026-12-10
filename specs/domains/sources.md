---
type: domain
status: accepted
description: Read-only source configuration, fallback and fan-out evidence semantics.
---

# Query sources

### req-j6v2q8: Source configuration

The [source schema](../../contracts/sources.json) declares version 1 and
a sources array. Each entry names a source and kind, with optional priority
(default zero). Chain construction sorts by increasing priority, preserving
configuration order for ties. Unknown configuration fields and unsupported
source kinds are rejected.

### req-r8c3p5: Source adapters

Support these five read-only source kinds:

| Kind | Input | Coverage potential |
| --- | --- | --- |
| log_fs | Local Clio stream path | complete |
| ndjson_file | NDJSON path, optional field map | complete |
| victoria_logs | HTTP endpoint, LogsQL query | unverified |
| journald | Journal, optional unit | unverified |
| command | Program and argv, optional environment | unverified |

A command source reads JSON rows from stdout and reports execution failure;
the chain does not require a collector to perform diagnostics.

### req-3z7h9n: Foreign NDJSON

Read plain or zstd NDJSON, with a separate definition decoder per file.
Accept legacy rows, record/definition lines, OTLP JSON log requests, and
foreign JSON mapped into rows. Optional field mappings select time, level,
msg, service and code. Bad lines, unresolved definitions or failed input
paths cause incompleteness; if all configured paths fail to open/read, the
source is unavailable. Scan for newest matches irrespective of input order,
retain the newest timestamp suffix within count and byte limits, and
track the maximum timestamp discarded.

- Verified-by: `test:rust/crates/clio-sources/src/file.rs::reads_legacy_record_and_mapped_lines_and_counts_bad_ones`

### req-p2m6x8: Fallback

Try sources in chain order until one returns records; an empty successful
answer does not stop fallback. A complete fallback can remain complete
after an earlier unavailable/error source, but preserve the failed attempt
and reason. Earlier successful empty answers that were partial or
truncated degrade the selected answer to at least partial. If every
successful answer is empty, use the weakest coverage among those answers;
if none answers, report unavailable.

- Verified-by: `test:rust/crates/clio-sources/src/lib.rs::fallback_prefers_records_over_an_empty_complete_source`
- Verified-by: `test:rust/crates/clio-sources/src/lib.rs::fallback_chain_recovers_when_primary_source_is_unavailable`

### req-6w9t4k: Fan-out retained suffix

Query every source and merge successful answers. Coverage is the weakest
successful coverage, degraded to at least partial if another source fails
(and unavailable if none succeeds). Merge using timestamp, source order
and position in each source's returned rows; do not deduplicate rows solely
because they share timestamps. For sources that report a discarded maximum
timestamp, remove another source's rows at or below that discard boundary
under the ordered pair (timestamp, source index). Do not discard the
source's own retained ties. This preserves the newest retained suffix
across sources that provide discard information, including when the newest
row was too large to fit. Apply final count and serialized-byte budgets
to the merged suffix and report truncation.

- Verified-by: `test:rust/crates/clio-sources/src/lib.rs::fallback_preserves_primary_scan_cap_even_when_fallback_hits_limit`

## Known Implementation Deviations

- F45: The schema bounds source name length to 1–128 characters and
  priority to 0–1000. Rust deserialization/chain construction does not
  enforce the name bounds or the priority upper bound (priority is u32).
  This is schema/runtime drift, not a broader configuration contract.
- F46: `SourcesConfig::load` checks version 1 and query uses that path.
  The CLI `validate sources` command instead deserializes and calls
  `build_chain` directly, which does not validate version. Unsupported
  versions can therefore pass checking and fail at query time.
