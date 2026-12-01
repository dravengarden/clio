# clio-fs

The [Clio](https://github.com/dravengarden/clio) local log store: one owner
per stream directory, append-only NDJSON active files, immutable
zstd-compressed segments with indexes, rotation, background compression,
retention by age and bytes, streaming aggregation, and the non-blocking
`AsyncLogWriter` with its typed `Logger`. Its only non-Clio runtime
dependency is `zstd`.

```toml
[dependencies]
clio-core = "0.2"
clio-fs = "0.2"
```

```rust
use clio_core::{Attr, Resource};
use clio_fs::{AsyncLogWriter, WriterOptions};

let writer = AsyncLogWriter::open("/var/lib/myapp/logs", None, &WriterOptions::default())?;
let log = writer.logger(Resource::service("api").attr("host.name", "node-1"));
let accepted = log.error("upstream timeout", &[Attr::str("http.route", "/v1"), Attr::int("latency_ms", 120)]);
// `false`: the record was dropped and counted in `log.stats()`.
drop(writer); // appends everything queued, then releases ownership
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
