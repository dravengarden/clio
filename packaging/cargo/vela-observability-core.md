# vela-observability-core

Zero-I/O, WASM-ready core of [Vela](https://github.com/dravengarden/vela):
contract types and validators (`record`, `metric`, `span summary`,
`event`, `verdict`, `evidence-ref`), the typed logging vocabulary (`Attr`,
`AttrValue`, `Resource`, `LogEvent`), the value codec, redaction and `sanitize_event`, the `EpisodeBudget` storm guard, query
filters, and the extension traits implemented by the other Vela crates.

```toml
[dependencies]
vela-observability-core = "0.2"
```

The crate performs no I/O and compiles for `wasm32-unknown-unknown`.

## Project

Vela keeps raw logs on the machine, computes low-cardinality metrics at the
edge, and sends only compact, redacted events to the cloud. Every Vela package
(crates.io, npm, PyPI, and the Go module) is released in lockstep with one
version.

- Documentation: <https://dravengarden.github.io/vela/>
- Source and issues: <https://github.com/dravengarden/vela>
- License: MIT
