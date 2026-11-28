# Clio Segmented Log Format (`LogFs`)

Designed for minimal write amplification (~1.0x), minimal memory footprint, zero daemon dependency, and high compression on SSD/NVMe and small VPS disks.

## On-Disk Layout

```text
<logs-dir>/
  policy.json                                 # Atomic retention & rotation policy
  active.jsonl                                # Append-only hot NDJSON segment
  seg-<min_ts>-<max_ts>-<seq>.jsonl.zst       # Immutable zstd-compressed cold segment
  seg-<min_ts>-<max_ts>-<seq>.meta.json       # Tiny sidecar metadata for zero-decompression pruning
```

## Why This Format

- **Append-only hot file**: No WAL page rewrites or B-tree write amplification; survives sudden process crashes and remains readable via `clio`, `rg`, or `jq` with zero running daemon.
- **Cold zstd compression**: Rotating `active.jsonl` compresses repetitive JSON logs 8x–15x while streaming decompression runs at >1 GB/s.
- **Zero-decompression segment pruning**: Each cold segment's `.meta.json` records `min_ts_ms`, `max_ts_ms`, `record_count`, `level_counts`, and distinct `services`. `clio query`, `clio agg`, and `clio stats` skip non-matching segments without decompressing them.
- **O(1) retention pruning**: Expiring old data by age (`retain_seconds`) or disk budget (`max_bytes`) unlinks the oldest segment pair immediately — no `VACUUM` I/O spikes.
