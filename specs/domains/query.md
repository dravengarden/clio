---
type: domain
status: accepted
description: Diagnostic selection, retained ordering, coverage and ordinary aggregation.
---

# Query and ordinary aggregation

### req-m5h8z2: Row predicates

Apply inclusive effective-time bounds, minimum severity, service (optional
systemd .service suffix is equivalent), exact code, case-insensitive ASCII
substring in message/code/string fields, and field equality (string value
or serialized JSON). Combine simple predicates and any Boolean filter
conjunctively.

For `--contains`, both writer and reader use the unified `v2` ASCII-folded
alphanumeric (`[0-9a-z]`) tokenizer over every decoded searchable value,
probing only necessary overlapping 3-byte fragments and delimited whole
runs. On `VLC1` segments, trusted `BinaryFuse8` filters, column dicts, and
zone maps may exclude impossible blocks; for CLP template bodies, a literal
match in the template short-circuits positively, while templates with
variables are never skipped negatively unless the block's trusted `v2`
trigram filter excludes the needle (otherwise evaluating candidate rows on
ASCII-folded reconstructed text or an equivalent cross-boundary
literal+variable matcher with `memchr::memmem`). Prune on logical attribute
equality ONLY when the complete logical-path directory
(`!key_directory_overflow`, respecting resource/structural precedence)
proves absence, when `!over_budget` and the trusted filter excludes the
value, or via a physical column dict/zone-map ONLY when proven the sole
exhaustive reachable source of that logical path in the block (or when all
reachable sources are jointly checked); disable negative ID probes whenever
`has_noncanonical_id` or application `span_id` fallback applies. Scan candidates normally on
positives, short/unsupported needles, omitted/unknown filters, legacy
v5–v7, and raw generations, preserving corruption reporting, suffix order,
coverage, and compute-limit charges.

- Verified-by: manual:Compare optimized and forced scans across VLC1, v5-v7, and raw generations for mixed alphanumeric infixes, CLP variable matches, nested/logical paths, noncanonical/attribute IDs, JSON escapes, Unicode, and BinaryFuse8 false positives.
- Verified-by: `test:rust/crates/vela-fs/src/tests.rs::service_filter_matches_the_same_records_before_and_after_compression`
- Verified-by: `test:rust/crates/vela-core/src/lib.rs::rfc3339_and_service_matching_work`
- Verified-by: `test:rust/crates/vela-fs/src/tests.rs::v6_search_matches_full_scan_with_v5_missing_filters_and_raw`
- Verified-by: `test:rust/crates/vela-fs/src/tests.rs::v6_suffix_retains_conservative_truncation_and_equal_time_order`
- Verified-by: `test:rust/crates/vela-fs/src/tests.rs::attribute_equality_matches_full_scan_with_and_without_value_filters`
- Verified-by: `test:rust/crates/vela-cli/tests/blocks.rs::absent_attribute_values_prune_every_block`
- Verified-by: `test:rust/crates/vela-cli/tests/columns.rs::plans_on_columns_equal_plans_on_lines`

### req-4c8n6p: Boolean filter language

Support and/or/not, parentheses, existence, comparisons, regex and
membership tests on projected row paths, including resource/scope fields.
Missing fields do not satisfy comparisons. Expressions are bounded (4096
bytes, 64 predicates and 64 membership items); malformed filters are
rejected. Extract only necessary pruning constraints, not substitutes for
the final row predicate. Attribute equality and membership with only
string literals yield value constraints; other literals, negations and
disjunctions over different keys yield none.

- Verified-by: `test:rust/crates/vela-core/src/filter.rs::evaluates_paths_operators_and_logic`
- Verified-by: `test:rust/crates/vela-core/src/filter.rs::rejects_malformed_or_oversized_expressions`
- Verified-by: `test:rust/crates/vela-core/src/filter.rs::in_operator_and_index_hints_work`
- Verified-by: `test:rust/crates/vela-core/src/filter.rs::attribute_equality_hints_are_necessary_constraints`

### req-8d7k3m: Newest retained suffix

Return newest matching rows subject to count and serialized-byte budgets,
in ascending timestamp order. Zero limits select defaults (200 records,
256 KiB). Local scans rank ties by file and line order. Discard an older
row rather than fill the budget with it when a newer matching row cannot
fit; an oversized newest row can yield an empty truncated result.
Do not assume file arrival order is effective-time order.

For `query --data-dir`, use [log stream discovery](sources.md) and apply
the suffix budgets across all streams. Rank equal timestamps by stream
directory name before file and line order. Verified service metadata may
exclude segments. Always check rows when a stream may contain multiple
services. Explicit `--dir` and `--sources` conflict with `--data-dir`.

- Verified-by: `test:rust/crates/vela-cli/tests/compute.rs::data_dir_query_and_sources`
- Verified-by: `test:rust/crates/vela-cli/tests/compute.rs::data_dir_flat_precedence_and_conflicts`
- Verified-by: `test:rust/crates/vela-fs/src/tests.rs::query_limit_returns_the_newest_matches`
- Verified-by: `test:rust/crates/vela-fs/src/tests.rs::a_late_old_record_in_the_active_file_does_not_hide_newer_segments`
- Verified-by: `test:rust/crates/vela-fs/src/tests.rs::query_dir_report_enforces_max_bytes_on_first_row_and_legacy_overflow_migrates_service`

### req-y9r2f6: Coverage independent of result size

Report four coverage states:

| Coverage | Meaning | Exit code |
| --- | --- | --- |
| complete | Nothing is known missing from the selected source answer | 0 |
| unverified | Source cannot establish completeness | 3 |
| partial | Known missing input (e.g. retention, unreadable files, failed fan-out source) | 3 |
| unavailable | No source answered | 1 |

Usage errors use exit code 2. Query results expose coverage, reasons when
present, source attempts, records, byte count and truncation. Output
truncation alone does not imply missing input; a complete answer can
contain zero rows or be limited to the requested newest suffix.
Commands that read one stream refuse a directory of streams instead of
answering that it is empty.
Trace results also carry coverage, reasons and source attempts, with
trace-specific evidence gaps. See [sources](sources.md) for chain semantics.

- Verified-by: `test:rust/crates/vela-fs/src/tests.rs::query_reports_unreadable_and_retention_gaps_as_incomplete`
- Verified-by: `test:rust/crates/vela-cli/tests/validation.rs::single_stream_commands_refuse_a_collection`
- Verified-by: `test:rust/crates/vela-sources/src/lib.rs::fallback_prefers_records_over_an_empty_complete_source`

### req-a5t9v3: Ordinary aggregation

Scan all matching rows rather than the query's limited returned suffix.
Group by level, service, code or arbitrary field (missing value represented
by "-"), optionally floor timestamps into fixed millisecond buckets.
Report count, error count, and optional numeric field summary (samples,
min/max/avg and approximate p50/p95/p99 from a bounded per-group
sample reservoir). Report scan, match, pruned and unreadable
segment counts. Sort groups by descending count then bucket and apply
positive top limit to final groups (default 50; zero means no top limit).

- Verified-by: `test:rust/crates/vela-fs/src/tests.rs::rotates_compresses_prunes_and_aggregates_with_segment_skipping`

### req-7n4k2v: Bounded ordinary group admission

Admit at most 1,024 distinct bucket/key groups in scan order; keep counting
admitted groups and scanning matching rows even after the cap is reached.
Each group retains at most 4,096 numeric samples. Scan ties use file path
order; output ties use bucket then group key order. Report omitted matching
records, truncation, partial coverage and a reason when admission fails,
independent of the final top limit. Top-only truncation is not partial
coverage. Unreadable input and retention gaps also report partial coverage;
the CLI exits 3 for partial aggregates.

- Verified-by: `test:rust/crates/vela-fs/src/tests.rs::ordinary_aggregation_bounds_groups_and_reports_omitted_records`
- Verified-by: `test:rust/crates/vela-cli/tests/validation.rs::aggregate_group_limit_exits_partial`
