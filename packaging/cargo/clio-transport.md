# clio-transport

HTTP and Unix domain socket transports that deliver redacted
[Clio](https://github.com/dravengarden/clio) `event-v1` envelopes. Every
network transport requires an explicit endpoint; there is no default
destination.

```toml
[dependencies]
clio-transport = "0.2"
```

## Project

Clio keeps raw logs on the machine, computes low-cardinality metrics at the
edge, and sends only compact, redacted events to the cloud. Every Clio package
(crates.io, npm, PyPI, and the Go module) is released in lockstep with one
version.

- Documentation: <https://dravengarden.github.io/clio/>
- Source and issues: <https://github.com/dravengarden/clio>
- License: MIT
