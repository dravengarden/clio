# clio-fs

The [Clio](https://github.com/dravengarden/clio) segmented local log store:
append-only hot NDJSON segments, zstd-compressed cold segments with metadata
sidecars, O(1) rotation and age/byte pruning, and single-pass streaming
aggregation. Its only non-Clio runtime dependency is `zstd`.

```toml
[dependencies]
clio-fs = "0.2"
```

Building requires a C compiler for the bundled zstd library.

## Project

Clio keeps raw logs on the machine, computes low-cardinality metrics at the
edge, and sends only compact, redacted events to the cloud. Every Clio package
(crates.io, npm, PyPI, and the Go module) is released in lockstep with one
version.

- Documentation: <https://dravengarden.github.io/clio/>
- Source and issues: <https://github.com/dravengarden/clio>
- License: MIT
