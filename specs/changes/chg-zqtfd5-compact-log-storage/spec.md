# Smaller log and trace storage

## Context

Disk use is one of the measures Vela is compared on. On the reference
benchmark (same machine, same data, settled stores):

| Store | Vela | VictoriaLogs / VictoriaTraces |
| --- | --- | --- |
| Logs, 2,000,000 records | 120 MB | 119 MB |
| Traces, 800,000 spans | 62 MB | 50 MB |

Where Vela's bytes go:

| Part | Logs | Traces |
| --- | --- | --- |
| Sealed segments (`seg-<n>.jsonl.zst`) | 98.5 MB (82%) | 43.2 MB (69%) |
| Uncompressed active generations (`active-<n>.jsonl`) | 11.2 MB (9%) | 14.0 MB (22%) |
| Segment indexes (`.idx.json`) | 6.6 MB (5%) | 4.1 MB (7%) |
| Block indexes (`.blocks`) | 3.7 MB (3%) | 2.6 MB (4%) |

Measured on stored segments of the benchmark, with the store's own block
size (256 KiB) and compression settings:

1. **Fields that other fields or defaults determine.** Every span line
   repeats `start_unix_nano` (equal to `time_unix_nano`),
   `observed_time_unix_nano` (equal to `end_unix_nano`), `duration_ms`
   (computed from both ends), `event_name: "otel.span"`, the span defaults
   `attrs_truncated: false`, `dropped_count: 0`, `projection: "full"`,
   `stack_truncated: false`, and the canonical `severity_text` of its
   `severity_number`. Log lines repeat `observed_time_unix_nano` when it
   equals `time_unix_nano`, the canonical `severity_text` and a default
   redaction provenance. Leaving these out when they are implied makes sealed
   segments 22.9% smaller for traces and 9.8% for logs.
2. **Active generations stay uncompressed** until 8 MiB or one hour. A
   stream that becomes quiet keeps up to 8 MiB of raw JSON indefinitely.
Out of scope: segment indexes are JSON and zstd would make them 40–44%
smaller, but block and catalog pruning read their plain tail directly, so
compressing them needs its own change. Larger compression blocks or higher
levels save another 5–10% but cost ingest CPU or random-access reads.

## Options & Trade-offs

- **Implied fields: compact encoding (chosen)** versus a columnar format.
  A columnar layout estimates about 30% smaller span segments, but its
  largest columns are random trace, span and parent IDs that do not
  compress, and it would replace the reader, prefilters, block index and
  repair tools. The compact encoding keeps one JSON line per record and
  every existing reader path; it gets most of the gain.
- **Quiet active generations: seal after idle (chosen)** versus compressing
  the active file in place. In-place compression would change the byte
  offsets that log sync receipts and `synced_through` refer to. Sealing a
  generation that has received nothing for a while uses the existing
  rotation and compression path. Busy streams keep at most
  `segment_bytes` raw, as today.
- **Marking compact lines: in each line (chosen)** versus a file-local
  definition. Block reads, parallel scans and reverse reads start in the
  middle of a file and reuse decoders across blocks; a per-line marker needs
  no state carried from earlier lines.

## Decision & Invariants

1. **Compact record lines.** A compact line replaces the top-level
   `received_unix_nano` with `"vela_c":[<received_unix_nano>,<mask>]`, with
   the rewrite count of an omitted redaction as a third element. Each
   bit of `mask` names one field that the writer omitted; a field absent
   from the record is simply absent and its bit is clear, so omission and
   absence are never confused. The writer may omit a field only when its
   value equals the value derived from the rest of the line:

   | Bit | Omitted field | Restored as | Only when |
   | --- | --- | --- | --- |
   | 0 | `otel.span.start_unix_nano` | `time_unix_nano` as a decimal string | `time_unix_nano` is present |
   | 1 | `observed_time_unix_nano` | `otel.span.end_unix_nano` (span) or `time_unix_nano` (log) | `time_unix_nano` is present and not zero |
   | 2 | `otel.span.duration_ms` | `(end − start)` ns as f64 ÷ 1,000,000, the ingest computation | both ends are present |
   | 3 | `event_name` | `"otel.span"` | `otel.span` is present |
   | 4–7 | `otel.span` `attrs_truncated`, `stack_truncated`, `dropped_count`, `projection` | `false`, `false`, `0`, `"full"` | `otel.span` is present |
   | 8 | `severity_text` | the OpenTelemetry short name of `severity_number` | `severity_number` is 1–24 |
   | 9 | `redaction` with default provenance | the default provenance with the rewrite count from `vela_c` | – |

   Before writing a compact line the writer restores it, decodes both, and
   keeps the full line if the restored `LogRecord` differs from the original
   in any field. Readers restore a compact line wherever they parse one,
   before any filter, projection, export, receipt or repair.
2. **Byte-level readers.** Every path that reads stored bytes without full
   parsing understands compact lines: record classification, borrowed row
   views, the active timestamp scanner (which takes the receive time from
   `vela_c`), and prefilters. A prefilter skips a compact line only when its
   needle cannot occur in a field the mask restores. Block and segment
   filters are built from restored records.
3. **Old readers refuse, never misread.** Without `received_unix_nano` and
   without the legacy row fields, an older Vela classifies a compact line as
   unreadable and reports partial coverage instead of returning altered
   records.
4. **Idle sealing.** An active generation of at least 64 KiB that has
   received no record for `seal_idle_seconds` (default 60, `0` disables) is
   rotated and sealed like one that reached its size or age. A smaller one
   waits for its size or age: sealed alone, its segment and index would take
   more than its raw lines, and a stream that writes now and then would make
   a segment of each record. Idle rotation happens only between
   batches. Rotation within a batch on definition exhaustion keeps its
   current behaviour and partial-commit receipt semantics.

## Migration / Compatibility

- Existing segments, active files and indexes are read unchanged; nothing is
  rewritten. Full and compact lines may share a file, so an upgraded binary
  can continue an active file.
- Older binaries, including an older offline `vela` CLI next to a newer
  server, report compact lines as unreadable (exit 3, partial coverage).
  Mixed-version readers and downgrade after writing compact lines are
  unsupported; the release notes say so.
- Receipts, `synced_through` and end-byte positions keep their meaning: they
  refer to stored bytes, which are now fewer.

## Expected result

On the benchmark: traces about 62 → 42 MB (below VictoriaTraces' 50 MB),
logs about 120 → 100 MB (below VictoriaLogs' 119 MB). Ingest CPU must not
rise by more than 5%; query latency must not change by more than noise.

## Delta

### ADDED req-c7m2e4: Compact record encoding

A stored record line may be compact: it replaces `received_unix_nano` with
`"vela_c":[<received_unix_nano>,<mask>]`, whose bits name the fields the
writer omitted, plus the rewrite count of an omitted redaction. Omit only a field whose value equals its derivation from
the rest of the line: a span's `start_unix_nano` (from `time_unix_nano`),
`observed_time_unix_nano` (from the span end or, for logs,
`time_unix_nano`, only when `time_unix_nano` is present and not zero), `duration_ms`
(from both ends), `event_name` `otel.span`, the span defaults
`attrs_truncated`, `stack_truncated`, `dropped_count` and `projection`, a
canonical `severity_text`, and default redaction provenance. Keep the full
line unless the restored record equals the original in every field.
Restore compact lines before any filter, projection, export, receipt or
repair, including in byte-level classification, row views, timestamp
scanning and prefilters; a prefilter skips a compact line only when its
needle cannot occur in a restored field. Full and compact lines may share a
file. Older readers must find compact lines unreadable rather than parse
them.

- Verified-by: test:rust/crates/vela-fs/src/tests.rs::compact_records_read_as_full_records
- Verified-by: test:rust/crates/vela-fs/src/tests.rs::compact_and_full_lines_share_a_file
- Verified-by: test:rust/crates/vela-fs/src/tests.rs::absent_fields_stay_absent_in_compact_lines
- Verified-by: test:rust/crates/vela-fs/src/tests.rs::block_and_reverse_reads_restore_compact_lines
- Verified-by: test:rust/crates/vela-fs/src/prefilter.rs::needles_in_restored_fields_are_not_skipped



### MODIFIED req-y4m7c2 @ sha256:11db57d593ab: Generation lifecycle

Each stream has `policy.json` and numbered `active-<n>.jsonl` raw
generations (zero-padded generation numbers), with committed-length
sidecars (`.len`). Rotation on size, age or idleness (no record for
`seal_idle_seconds`, default 60, `0` disables, in a generation of at least
64 KiB; only between batches) seals a generation and compression publishes `seg-<n>.jsonl.zst` and its
`.idx.json` sidecar before retiring raw input. Generation identity comes
from filenames rather than trusting the index's file field. Readers select
one representation of a generation, not both. Older layouts remain
readable.

- Verified-by: `test:rust/crates/vela-fs/src/tests.rs::records_are_readable_before_and_after_compression_exactly_once`
- Verified-by: `test:rust/crates/vela-fs/src/tests.rs::legacy_layout_stays_readable_and_sidecar_file_field_is_not_trusted`
- Verified-by: test:rust/crates/vela-fs/src/tests.rs::idle_generations_are_sealed

## Verification

- **Equivalence**: ingest the log and trace benchmark corpora with the full
  and the compact encoding; every query of the benchmark suite (`query`,
  `trace`, `slow`, `errors`, `agg`, needle and rare-word search) returns
  byte-identical output.
- **Compatibility**: a store written by the current release, continued by
  the new binary across restart and rotation, reads completely; the current
  release reports the compact lines as unreadable, not as altered records.
- **Benchmark**: 3 rounds, disk after settling, ingest CPU and query
  latency against the numbers in Context.
- `nix develop -c just check` and `nix develop -c just release-tooling-check`.
