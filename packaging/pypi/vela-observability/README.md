# vela-observability

The PyPI distribution of the `vela` CLI: segmented local logs, zero-SPOF
multi-source queries with explicit coverage, single-pass streaming
aggregation, and tiered, redacted events.

## Install

```bash
# uv (recommended)
uv tool install vela-observability

# pipx
pipx install vela-observability

# pip inside a virtual environment
python -m pip install vela-observability
```

Run once without installing:

```bash
uvx --from vela-observability vela --version
```

Each wheel contains one static native binary, selected by the installer from
the wheel platform tag: Linux x86_64 and aarch64 (`manylinux`/`musllinux`,
running on glibc and musl distributions) and macOS 11+ on Apple silicon. The
binary is byte-identical to the one in the matching GitHub Release archive.
Wheels have no install hooks and download nothing during installation.

Verify the installed command:

```bash
vela --version
```

## Quick start

```bash
vela stats --dir /var/lib/myapp/logs --json
vela agg --dir /var/lib/myapp/logs --group-by service,level --from 6h
vela query --sources ./sources.json --mode fallback --level error --from 30m --json
```

## Application integration

Vela ships no proprietary Python SDK. Instrument Python services with the
official OpenTelemetry SDK (`opentelemetry-distro` +
`opentelemetry-exporter-otlp`) pointed at `http://127.0.0.1:4318` served by
`vela serve`. See
[`docs/integration.md`](https://github.com/dravengarden/vela/blob/main/docs/integration.md).

## Links

- Documentation: <https://dravengarden.github.io/vela/>
- Source and issues: <https://github.com/dravengarden/vela>
- Other installation methods: <https://github.com/dravengarden/vela/blob/main/docs/install.md>
- License: MIT
