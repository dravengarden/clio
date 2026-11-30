# clio-core

Zero-I/O, WASM-ready core of [Clio](https://github.com/dravengarden/clio):
versioned contract types and validators (`record-v2`, `metric-v1`,
`span-summary-v1`, `event-v1`, `verdict-v1`, `evidence-ref-v1`), the value
codec, redaction and `sanitize_event`, the `EpisodeBudget` storm guard, query
filters, and the extension traits implemented by the other Clio crates.

```toml
[dependencies]
clio-core = "0.2"
```

The crate performs no I/O and compiles for `wasm32-unknown-unknown`.

## Project

Clio keeps raw logs on the machine, computes low-cardinality metrics at the
edge, and sends only compact, redacted events to the cloud. Every Clio package
(crates.io, npm, PyPI, and the Go module) is released in lockstep with one
version.

- Documentation: <https://dravengarden.github.io/clio/>
- Source and issues: <https://github.com/dravengarden/clio>
- License: MIT
