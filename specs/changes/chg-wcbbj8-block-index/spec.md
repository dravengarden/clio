# Add a block index to sealed segments

## Context

Vela stores logs and spans as JSON lines in zstd segments. Measured against the
best tools in each field (4 cores, 2 million log records, 800,000 spans), it
uses far less memory and similar disk space, but answers slowly:

| Query | Vela | VictoriaLogs / VictoriaTraces |
| --- | --- | --- |
| Records of one trace id | 101 ms | 1.3 ms |
| Newest 100 errors of a service | 92 ms | 7 ms |
| Rare phrase | 476 ms | 40 ms |
| Count errors by service | 376 ms | 5.8 ms |
| 20 slowest spans | 286 ms | 14 ms |
| Spans of one trace | 84 ms | 2.3 ms |

Three causes, all in the index:

- The whole compressed payload is hashed before a segment may be skipped. This
  is half the time of a trace id lookup.
- A segment of about 8 MiB is the smallest unit that can be read.
- The index does not hold the counts that common aggregations ask for.

JSON lines are not the problem. Decompressing the whole log corpus takes
0.25 to 0.4 seconds on one core.

## Options & Trade-offs

- **Add a block index beside the version 6 index (chosen).** The payload stays
  `zstdcat`-readable JSON lines, and older binaries keep reading new data. It
  costs a second, small file for each segment.
- **Replace the version 6 index:** slightly less disk, but an older binary
  reports every new segment as damaged. Downgrading would lose coverage.
- **Columnar payload:** faster for arbitrary aggregation, but it ends direct
  inspection with standard tools, which ADR-0001 promises.
- **Keep hashing, on several threads:** less waiting for the same CPU time, and
  lookups would still take tens of milliseconds.

## Decision & Invariants

**Payload.** Compression starts a new zstd frame about every 256 KiB of raw
text, at a line boundary. Concatenated frames are still one valid `.zst` file.
Independent frames of this size were no larger than whole segments (98 MB
against 102 MB). Every frame carries the zstd content checksum. The decompressed
bytes are exactly those of the raw generation, as today.

**Index.** `seg-<n>.blocks` is a binary file, published before
`seg-<n>.idx.json`. That file stays the commit marker and keeps its version 6
content. For each block it holds:

- position, length, frame checksum, first record ordinal and record count;
- oldest and newest effective time;
- record counts by service and level;
- filters over trace ids, span ids and codes;
- for text search, filters over runs of letters and over the three-letter
  fragments of those runs, from every value that the search reads;
- the longest span duration.

It also holds the resource definitions of the segment once, so that a block can
be decoded without the ones before it.

Any match of a search text contains the letter runs of that text, so every
fragment of them must be in the block. A run counts as a whole word only when
the search text itself has another character on both sides of it: `error` also
matches `error42` and `myerror`. Text without three letters in a row reads every
block.

**Reading.** A reader uses the index only if its own checksum is right, it
records the payload hash of the current version 6 index, and the payload has the
recorded length. A leftover file from a reused number can therefore not match.
Snapshot replay and verification keep reading whole generations, because they
need every definition and epoch up to the captured record. It reads and
verifies only the blocks that can match. It answers a count by service and level
from the index, for each block that lies wholly inside the time range.

**What changes for damaged data.** Today every query rereads every segment, so
damage anywhere shows up in any query. With this change, a query reports damage
in the blocks it reads. `vela serve` rereads each sealed segment once a day at a
bounded rate and marks a damaged one. Queries whose time range covers a marked
segment report `partial`.

A reader trusts skipped blocks only for 3 days after the segment was sealed or
last checked. After that it hashes the whole payload, as today. Damage in a
skipped block can therefore go unreported for at most 3 days, also when the check
is late, limited to a low rate, or never runs. A store that only the CLI writes
to keeps today's speed for older segments until `vela maintain --verify` runs.

**Order of work.** Each step ships on its own: writer and reader for blocks;
daily check with id, time and level lookups; text search; counts; span
durations. No release skips blocks without the 3-day rule.

## Targets

Same corpus, machine and 4 cores. These are goals for the final report, not
gates: the report states whatever was measured.

| Measure | Now | Goal |
| --- | --- | --- |
| Records of one trace id | 101 ms | 5 ms |
| Newest 100 errors of a service | 92 ms | 10 ms |
| Rare phrase | 476 ms | 40 ms |
| Count errors by service | 376 ms | 6 ms |
| 20 slowest spans | 286 ms | 15 ms |
| Spans of one trace | 84 ms | 5 ms |
| Index size | 6% of payload | at most 10% in total |
| Ingest CPU time | 12.8 s | no increase |

## Migration / Compatibility

- No stored data is rewritten. Segments without a block index are read as today.
- An older binary ignores the new file and reads the payload and the version 6
  index as before. Retention by an older binary can leave a `.blocks` file
  behind; the next owner removes it.
- Retention, pins, snapshots and recovery treat the file as part of its
  generation. Deleting every `.blocks` file only makes queries slower.
- The file counts toward the space reserved before compression, the settled size
  and the charge of a pin. Without room for it, the segment is sealed without one.
- The file and the record of checks use the same owner, group, mode and ACL checks
  as other evidence, because they hold resource definitions and decide coverage.

## Delta

### ADDED req-bk7x2m: Block index for sealed segments

Compress a sealed generation as independent zstd frames, each with a content
checksum, cut at line boundaries near 256 KiB of raw text and at most one record
larger. The concatenation remains a valid `.zst` file that decompresses to the
exact bytes of the raw generation. With the definitions in the block index, a
block decodes without any other block.

Publish `seg-<n>.blocks` before the version 6 index, which remains complete and
remains the commit marker. Bind the file to its payload by the payload hash and
length of that index. A missing, damaged, unknown or mismatched block index
never hides a record: read the segment through the version 6 index instead.
Reserve and charge its size as part of the generation, publish it with evidence
access, and omit it when there is no room.
Bound every allocation made while reading the file before trusting its lengths.

Filters may have false positives and never false negatives. Omit a filter that
would be incomplete. Build text filters from every maximal run of ASCII letters
in every value that text search reads, and prune only on fragments that any match
must contain, or on a run that is delimited on both sides in the search text.

- Verified-by: manual:Read new segments with the previous release and with zstdcat, and compare every record.

### ADDED req-bq4n8t: Block selection and answers from counts

Skip a block only when the trusted block index proves that none of its records
match. Verify the frame checksum of each block that is read, and report a
mismatch as unreadable while returning records from the other blocks. Results,
order, truncation and coverage equal those of a full scan, except that damage in
a skipped block is reported under req-bv6c3w.

Answer counts by service and level, with an optional time range, from the index
for blocks that lie wholly inside the range. Decode the others. Never mix the two
for the same block. Replay and verification of a snapshot read whole generations.

- Verified-by: manual:Compare every query over a large corpus with the block index present, deleted and damaged.

### ADDED req-bv6c3w: Periodic verification of sealed segments

`vela serve` rereads every sealed segment once a day within the background read
limit, also after a restart, and checks it against the index. `vela maintain
--verify` does the same on demand. Record the time of each check durably, and a
damaged generation before reporting it.

Skip blocks only within 3 days of the seal or the last recorded check. Verify the
whole payload otherwise, and when the record is missing, unreadable or in the
future. If the record of damage cannot be read, report `partial`. A query whose range can include a recorded generation
reports `partial` with a reason, even when no block of it was read. Remove the
record when the generation is reclaimed.

- Verified-by: manual:Damage one skipped block, run the check, and confirm partial coverage from a query that does not read it. Age the record and confirm a full check.

## Verification

- Verified-by: manual:Repeat the comparison with VictoriaLogs and VictoriaTraces and compare answers and timings.
