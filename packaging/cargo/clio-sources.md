# clio-sources

Zero-single-point-of-failure log query chain for
[Clio](https://github.com/dravengarden/clio). A query runs against an ordered
set of sources (on-disk Clio LogFs, VictoriaLogs, journald, NDJSON files, and
read-only external commands) in fallback or fan-out mode and always reports
which sources were tried and the coverage obtained.

```toml
[dependencies]
clio-sources = "0.2"
```

## Project

Clio keeps raw logs on the machine, computes low-cardinality metrics at the
edge, and sends only compact, redacted events to the cloud. Every Clio package
(crates.io, npm, PyPI, and the Go module) is released in lockstep with one
version.

- Documentation: <https://dravengarden.github.io/clio/>
- Source and issues: <https://github.com/dravengarden/clio>
- License: MIT
