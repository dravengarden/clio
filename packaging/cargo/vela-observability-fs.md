# vela-observability-fs

The [Vela](https://github.com/dravengarden/vela) local log store: one owner
per stream directory, append-only NDJSON active files, immutable
zstd-compressed segments with indexes, rotation, background compression,
retention by age and bytes, streaming aggregation, and the non-blocking
`AsyncLogWriter` with its typed `Logger`. Its only non-Vela runtime
dependency is `zstd`.

```toml
[dependencies]
vela-observability-core = "0.2"
vela-observability-fs = "0.2"
```

```rust
use vela_core::{Attr, Resource};
use vela_fs::{AsyncLogWriter, WriterOptions};

let writer = AsyncLogWriter::open("/var/lib/myapp/logs", None, &WriterOptions::default())?;
let log = writer.logger(Resource::service("api").attr("host.name", "node-1"));
let accepted = log.error("upstream timeout", &[Attr::str("http.route", "/v1"), Attr::int("latency_ms", 120)]);
// `false`: the record was dropped and counted in `log.stats()`.
drop(writer); // appends everything queued, then releases ownership
```

Building requires a C compiler for the bundled zstd library.

## Project

Vela keeps raw logs on the machine, computes low-cardinality metrics at the
edge, and sends only compact, redacted events to the cloud. Every Vela package
(crates.io, npm, PyPI, and the Go module) is released in lockstep with one
version.

- Documentation: <https://dravengarden.github.io/vela/>
- Source and issues: <https://github.com/dravengarden/vela>
- License: MIT
