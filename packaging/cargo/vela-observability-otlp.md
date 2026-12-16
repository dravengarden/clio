# vela-observability-otlp

Decodes OTLP/JSON log export requests into
[Vela](https://github.com/dravengarden/vela) `record` records and resource
definitions. Pure Rust, no I/O.

```toml
[dependencies]
vela-observability-otlp = "0.2"
```

## Project

Vela keeps raw logs on the machine, computes low-cardinality metrics at the
edge, and sends only compact, redacted events to the cloud. Every Vela package
(crates.io, npm, PyPI, and the Go module) is released in lockstep with one
version.

- Documentation: <https://dravengarden.github.io/vela/>
- Source and issues: <https://github.com/dravengarden/vela>
- License: MIT
