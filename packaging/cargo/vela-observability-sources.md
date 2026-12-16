# vela-observability-sources

Zero-single-point-of-failure log query chain for
[Vela](https://github.com/dravengarden/vela). A query runs against an ordered
set of sources (on-disk Vela LogFs, VictoriaLogs, journald, NDJSON files, and
read-only external commands) in fallback or fan-out mode and always reports
which sources were tried and the coverage obtained.

```toml
[dependencies]
vela-observability-sources = "0.2"
```

## Project

Vela keeps raw logs on the machine, computes low-cardinality metrics at the
edge, and sends only compact, redacted events to the cloud. Every Vela package
(crates.io, npm, PyPI, and the Go module) is released in lockstep with one
version.

- Documentation: <https://dravengarden.github.io/vela/>
- Source and issues: <https://github.com/dravengarden/vela>
- License: MIT
