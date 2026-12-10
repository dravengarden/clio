---
type: living
status: current
description: Define collector span selection and offline trace timeline coverage.
---

# Trace retention and correlation

### req-b20010: Trace retention modes

Trace collection defaults to off. In `errors_slow`, retain error spans, spans at or
above the slow threshold and root spans matching a qualifying trace in the same ingest
batch. This is batch-local selection, not a whole distributed trace guarantee. `summary`
retains all spans in summary form; `full` retains all valid spans in full form, subject
to storage admission and retention limits.

- Verified-by: `test:rust/crates/clio-server/src/server.rs::otlp_http_ingests_protobuf_json_gzip_and_metrics_are_readable_offline`

### req-b20011: Span projection

Convert OTLP spans to log records with event name `otel.span`, span and trace IDs, and
canonical span metadata under `otel.span`: kind, status, start/end nanoseconds,
duration in milliseconds and optional parent ID and status message. Duration saturates
at zero for unordered timestamps. Summary projection retains at most 16 input attributes
and omits events and links. Full projection preserves available events, links, trace
state and drop counts subject to codec and record size limits.

- Verified-by: `test:rust/crates/clio-otlp/src/tests.rs::decodes_traces_json_preserving_events_links_in_full_mode`

### req-b20012: Offline correlation

Scan local trace and log stream directories, optional additional stream directories and
optional configured sources (fallback mode) for the trace ID before applying per-stream
row limits. Deduplicate local directory identities, correlate matching spans and logs,
and present the newest bounded timeline in chronological order, spans before logs at
equal timestamps. Read canonical span metadata and legacy parent fields where canonical
metadata is absent.

- Verified-by: `test:rust/crates/clio-cli/src/trace.rs::correlates_spans_and_logs_even_among_many_unrelated_rows`
- Verified-by: `test:rust/crates/clio-cli/src/trace.rs::trace_reads_canonical_otel_span_and_legacy_parent_id_rows`

### req-b20013: Honest trace coverage

A trace report must include coverage, reasons and sources tried. Incomplete or truncated
local reads and either partial or unverified configured-source results yield partial
coverage when some source succeeds. No attempted sources, or all failed sources, yield
unavailable. The CLI exits 0 for complete, 3 for partial and 1 for unavailable.
Completeness refers to the attempted scans rather than proof of all distributed spans.

- Verified-by: `test:rust/crates/clio-cli/src/trace.rs::correlates_spans_and_logs_even_among_many_unrelated_rows`

### req-b20014: Cross-machine hints

Report missing local parent span IDs, distinct linked trace IDs and redacted remote peer
hints where observed. A bounded additional local parent probe may resolve parents
outside the retained timeline. These are discovery hints, not proof that an upstream
service exists or is reachable.

- Verified-by: `test:rust/crates/clio-cli/src/trace.rs::trace_extracts_cross_machine_missing_parents_peers_and_linked_traces`
- Verified-by: `test:rust/crates/clio-cli/src/trace.rs::round15_trace_report_scrubs_protocol_relative_urls_and_resource_secrets`
