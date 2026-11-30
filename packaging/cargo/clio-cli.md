# clio-cli

Installs the `clio` command-line tool from source:

```bash
cargo install clio-cli --locked
clio --version
```

`clio` queries segmented local logs and multiple log sources with explicit
coverage, aggregates in one streaming pass, rotates and prunes stores, ingests
records into a stream directory, and emits and validates Clio events.

```bash
clio stats --dir /var/lib/myapp/logs --json
clio agg --dir /var/lib/myapp/logs --group-by service,level --from 6h
clio query --sources ./sources.json --mode fallback --level error --from 30m --json
clio maintain --dir /var/lib/myapp/logs --retain 72h --rotate 6h
```

Building requires Rust 1.97 or newer and a C compiler for the bundled zstd
library. Prebuilt static binaries for Linux (x86_64, aarch64) and macOS (Apple
silicon) are attached to every
[GitHub Release](https://github.com/dravengarden/clio/releases) and are also
distributed through npm (`@dravengarden/clio`) and PyPI (`clio-cli`).

## Project

Clio keeps raw logs on the machine, computes low-cardinality metrics at the
edge, and sends only compact, redacted events to the cloud. Every Clio package
(crates.io, npm, PyPI, and the Go module) is released in lockstep with one
version.

- Documentation: <https://dravengarden.github.io/clio/>
- Source and issues: <https://github.com/dravengarden/clio>
- License: MIT
