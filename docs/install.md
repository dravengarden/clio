---
description: Explains how to install and upgrade the Vela CLI through supported distribution channels.
---

# Install

Vela ships one static command-line executable (`vela`), which runs both the
local OTLP/HTTP telemetry blackbox (`vela serve`) and the offline diagnostic
CLI (`vela query`, `vela trace`, `vela agg`, `vela metrics`, `vela stats`,
`vela config check`, `vela webhook test`). Distribution uses the Nix flake and
GitHub Release binary archives only.

| Channel | Artifact |
|---|---|
| GitHub Release | `vela-VERSION-TRIPLE.tar.gz` + `.sha256` sidecar |
| Nix flake | `github:dravengarden/vela` (default package `vela`) |
| Source build | `cargo install --locked --git https://github.com/dravengarden/vela vela-observability` |

## Supported CLI platforms

| Target | Binary |
|---|---|
| `x86_64-unknown-linux-musl` | static Linux ELF, no dynamic libc |
| `aarch64-unknown-linux-musl` | static Linux ELF, no dynamic libc |
| `aarch64-apple-darwin` | macOS 11+, Apple silicon |

The Linux binaries run on any glibc or musl distribution. Other platforms can
build from source with Cargo.

## CLI from a GitHub Release archive

Download the archive for your target and its `.sha256` sidecar from
<https://github.com/dravengarden/vela/releases>, then verify and install:

```bash
version=0.4.0
target=x86_64-unknown-linux-musl   # or aarch64-unknown-linux-musl, aarch64-apple-darwin
sha256sum -c "vela-$version-$target.tar.gz.sha256"   # macOS: shasum -a 256 -c
tar -xzf "vela-$version-$target.tar.gz"
install -m 0755 "vela-$version-$target/vela" ~/.local/bin/vela
vela --version
```

Each archive contains exactly `vela`, `LICENSE`, and `README.md` in one
top-level `vela-VERSION-TARGET/` directory. With the GitHub CLI you can fetch
both files in one step:

```bash
gh release download "v$version" --repo dravengarden/vela \
  --pattern "vela-$version-$target.tar.gz*"
```

## CLI via Nix flake

```bash
nix profile install github:dravengarden/vela
vela --version
```

Or run once without installing:

```bash
nix run github:dravengarden/vela -- --version
```

## CLI from source

Building requires Rust 1.97 or newer and a C compiler (for the bundled zstd
library).

```bash
cargo install --locked --git https://github.com/dravengarden/vela vela-observability
vela --version
```

## Application integration

Vela ships **no proprietary language SDKs**. Applications use official
OpenTelemetry SDKs (or native `tracing` / `slog` / `logging` bridges) exporting
standard OTLP/HTTP to a local `vela serve` process (`http://127.0.0.1:4318`).

See [docs/integration.md](integration.md) for Rust, Go, TypeScript, Python,
and signed webhook receiver examples.

## Upgrade and uninstall

Install the new version through the same channel; every channel replaces the
previous `vela` in place.

| Channel | Uninstall |
|---|---|
| Archive | delete the installed `vela` file |
| Nix profile | `nix profile remove vela` |
| Source build | `cargo uninstall vela-observability` |

Vela's stores and configuration (`sources.json`, stream directories) are
owned by your applications and are never removed by an uninstall.

## Verifying what you installed

Every GitHub Release binary archive carries a matching `<file>.sha256`
sidecar. Linux binaries are built in pinned Nix environments and checked for
static ELF hygiene; macOS Apple silicon binaries are built natively, signed,
and checked for Mach-O hygiene. Every archive is scanned for build and private
paths before publication.
