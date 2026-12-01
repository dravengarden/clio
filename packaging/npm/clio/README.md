# @dravengarden/clio

The npm distribution of the `clio` CLI: segmented local logs, zero-SPOF
multi-source queries with explicit coverage, single-pass streaming
aggregation, and tiered, redacted events.

## Install

The package contains a small Node.js launcher. The native static binary comes
from one optional platform package (`@dravengarden/clio-linux-x64-musl`,
`@dravengarden/clio-linux-arm64-musl`, or `@dravengarden/clio-darwin-arm64`)
that npm selects by operating system and CPU. Nothing is downloaded by an
install script.

```bash
# npm
npm install --global @dravengarden/clio

# pnpm
pnpm add --global @dravengarden/clio

# Bun
bun add --global @dravengarden/clio

# Yarn Classic 1.x
yarn global add @dravengarden/clio
```

Verify the installed command:

```bash
clio --version
```

Run without installing:

```bash
npx --yes --package=@dravengarden/clio -- clio --version
```

Supported platforms: Linux x86_64 and aarch64 (static musl binaries that run
on any glibc or musl distribution) and macOS on Apple silicon. On other
platforms, or when optional dependencies were omitted, the launcher exits with
instructions instead of running anything.

## Quick start

```bash
clio stats --dir /var/lib/myapp/logs --json
clio agg --dir /var/lib/myapp/logs --group-by service,level --from 6h
clio query --sources ./sources.json --mode fallback --level error --from 30m --json
```

## Application integration

Clio ships no proprietary client SDK. Instrument Node.js, TypeScript, Go,
Python, or Rust applications with official OpenTelemetry SDKs exporting
OTLP/HTTP to a local `clio serve` instance (`http://127.0.0.1:4318`). See
[`docs/integration.md`](https://github.com/dravengarden/clio/blob/main/docs/integration.md).

## Links

- Documentation: <https://dravengarden.github.io/clio/>
- Source and issues: <https://github.com/dravengarden/clio>
- Other installation methods: <https://github.com/dravengarden/clio/blob/main/docs/install.md>
- License: MIT
