# clio-logs

The PyPI distribution of the `clio` CLI: segmented local logs, zero-SPOF
multi-source queries with explicit coverage, single-pass streaming
aggregation, and tiered, redacted events.

## Install

```bash
# uv (recommended)
uv tool install clio-logs

# pipx
pipx install clio-logs

# pip inside a virtual environment
python -m pip install clio-logs
```

Run once without installing:

```bash
uvx --from clio-logs clio --version
```

Each wheel contains one static native binary, selected by the installer from
the wheel platform tag: Linux x86_64 and aarch64 (`manylinux`/`musllinux`,
running on glibc and musl distributions) and macOS 11+ on Apple silicon. The
binary is byte-identical to the one in the matching GitHub Release archive.
Wheels have no install hooks and download nothing during installation.

Verify the installed command:

```bash
clio --version
```

## Quick start

```bash
clio stats --dir /var/lib/myapp/logs --json
clio agg --dir /var/lib/myapp/logs --group-by service,level --from 6h
clio query --sources ./sources.json --mode fallback --level error --from 30m --json
```

## Application integration

Clio ships no proprietary Python SDK. Instrument Python services with the
official OpenTelemetry SDK (`opentelemetry-distro` +
`opentelemetry-exporter-otlp`) pointed at `http://127.0.0.1:4318` served by
`clio serve`. See
[`docs/integration.md`](https://github.com/dravengarden/clio/blob/main/docs/integration.md).

## Links

- Documentation: <https://dravengarden.github.io/clio/>
- Source and issues: <https://github.com/dravengarden/clio>
- Other installation methods: <https://github.com/dravengarden/clio/blob/main/docs/install.md>
- License: MIT
