# clio-otlp

Decodes OTLP/JSON log export requests into
[Clio](https://github.com/dravengarden/clio) `record-v2` records and resource
definitions. Pure Rust, no I/O.

```toml
[dependencies]
clio-otlp = "0.2"
```

## Project

Clio keeps raw logs on the machine, computes low-cardinality metrics at the
edge, and sends only compact, redacted events to the cloud. Every Clio package
(crates.io, npm, PyPI, and the Go module) is released in lockstep with one
version.

- Documentation: <https://dravengarden.github.io/clio/>
- Source and issues: <https://github.com/dravengarden/clio>
- License: MIT
