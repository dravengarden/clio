# vela-observability

The npm distribution of the `vela` CLI: segmented local logs, zero-SPOF
multi-source queries with explicit coverage, single-pass streaming
aggregation, and tiered, redacted events.

## Install

The package contains a small Node.js launcher. The native static binary comes
from one optional platform package (`vela-observability-linux-x64-musl`,
`vela-observability-linux-arm64-musl`, or `vela-observability-darwin-arm64`)
that npm selects by operating system and CPU. Nothing is downloaded by an
install script.

```bash
# npm
npm install --global vela-observability

# pnpm
pnpm add --global vela-observability

# Bun
bun add --global vela-observability

# Yarn Classic 1.x
yarn global add vela-observability
```

Verify the installed command:

```bash
vela --version
```

Run without installing:

```bash
npx --yes --package=vela-observability -- vela --version
```

Supported platforms: Linux x86_64 and aarch64 (static musl binaries that run
on any glibc or musl distribution) and macOS on Apple silicon. On other
platforms, or when optional dependencies were omitted, the launcher exits with
instructions instead of running anything.

## Quick start

```bash
vela stats --dir /var/lib/myapp/logs --json
vela agg --dir /var/lib/myapp/logs --group-by service,level --from 6h
vela query --sources ./sources.json --mode fallback --level error --from 30m --json
```

## Application integration

Vela ships no proprietary client SDK. Instrument Node.js, TypeScript, Go,
Python, or Rust applications with official OpenTelemetry SDKs exporting
OTLP/HTTP to a local `vela serve` instance (`http://127.0.0.1:4318`). See
[`docs/integration.md`](https://github.com/dravengarden/vela/blob/main/docs/integration.md).

## Links

- Documentation: <https://dravengarden.github.io/vela/>
- Source and issues: <https://github.com/dravengarden/vela>
- Other installation methods: <https://github.com/dravengarden/vela/blob/main/docs/install.md>
- License: MIT
