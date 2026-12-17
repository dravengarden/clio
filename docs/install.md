---
description: Explains how to install and upgrade the Vela CLI through supported distribution channels.
---

# Install

Vela ships one static command-line executable (`vela`), which runs both the
local OTLP/HTTP telemetry blackbox (`vela serve`) and the offline diagnostic
CLI (`vela query`, `vela trace`, `vela agg`, `vela metrics`, `vela stats`,
`vela config check`, `vela webhook test`). Every distribution channel carries
the same lockstep version.

| What | crates.io | npm | PyPI | GitHub Release |
|---|---|---|---|---|
| CLI | `vela-observability` (source build) | `vela-observability` | `vela-observability` | `vela-VERSION-TRIPLE.tar.gz` |
| Rust workspace crates | `vela-observability-core`, `vela-observability-otlp`, `vela-observability-fs`, `vela-observability-sources`, `vela-observability-server` | — | — | — |

> **Current availability.** The crates.io, npm and PyPI packages are not
> published yet, and release 0.3.0 predates the rename from Clio: its archives
> are named `clio-*` and contain a `clio` command. Until the next release, build
> from the repository. The other sections describe the channels from that
> release on.
>
> ```bash
> cargo install --locked --git https://github.com/dravengarden/vela vela-observability
> ```

## Supported CLI platforms

| Target | Binary | Channels |
|---|---|---|
| `x86_64-unknown-linux-musl` | static, no dynamic libc | archive, npm, PyPI |
| `aarch64-unknown-linux-musl` | static, no dynamic libc | archive, npm, PyPI |
| `aarch64-apple-darwin` | macOS 11+, Apple silicon | archive, npm, PyPI |

The Linux binaries run on any glibc or musl distribution. Every channel
carries byte-identical binaries: the npm platform packages and PyPI wheels
are built from the release archives, and package acceptance compares them.
Other platforms can build from source with Cargo.

## CLI through npm

```bash
npm install --global vela-observability
vela --version
```

`vela-observability` is a small Node.js (18+) launcher. npm installs exactly
one optional platform package (`vela-observability-linux-x64-musl`,
`vela-observability-linux-arm64-musl`, or `vela-observability-darwin-arm64`)
by operating system and CPU; no install script runs and nothing is downloaded
at install time. If optional dependencies were omitted
(`--omit=optional`) or the platform is unsupported, `vela` exits with
installation instructions instead of running.

pnpm, Bun, and Yarn Classic work the same way (`pnpm add --global`,
`bun add --global`, `yarn global add`). To run once:

```bash
npx --yes --package=vela-observability -- vela --version
```

## CLI through PyPI

```bash
uv tool install vela-observability
# or: pipx install vela-observability
# or inside a virtual environment: python -m pip install vela-observability
vela --version
```

Each `vela-observability` wheel (Python 3.9+) contains one static binary and is tagged
`manylinux_2_17`/`musllinux_1_2` (x86_64, aarch64) or `macosx_11_0_arm64`.
There is no source distribution of the CLI wheel: it would have to rebuild the
binary. Run once with `uvx --from vela-observability vela --version`.

## CLI from a GitHub Release archive

Download the archive for your target and its `.sha256` file from
<https://github.com/dravengarden/vela/releases>, then verify and install:

```bash
version=0.3.0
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

## CLI from source (crates.io)

```bash
cargo install vela-observability --locked
vela --version
```

Building requires Rust 1.97 or newer and a C compiler (for the bundled zstd
library). The crate installs a single executable, `vela`.

## Application integration

Vela ships **no proprietary language SDKs**. Applications use official
OpenTelemetry SDKs (or native `tracing` / `slog` / `logging` bridges) exporting
standard OTLP/HTTP to a local `vela serve` process (`http://127.0.0.1:4318`).
Rust applications that wish to embed Vela's local storage or OTLP codec
directly can add the workspace crates:

```bash
cargo add vela-observability-core vela-observability-fs   # plus vela-observability-otlp, vela-observability-sources, vela-observability-server as needed
```

See [docs/integration.md](integration.md) for Rust, Go, TypeScript, Python,
and signed webhook receiver examples.

## Upgrade and uninstall

Install the new version through the same channel; every channel replaces the
previous `vela` in place. All channels install the same `vela` binary.

| Channel | Uninstall |
|---|---|
| npm | `npm uninstall --global vela-observability` |
| PyPI | `uv tool uninstall vela-observability` (or `pipx uninstall vela-observability`) |
| Cargo | `cargo uninstall vela-observability` |
| Archive | delete the installed `vela` file |

Vela's stores and configuration (`sources.json`, stream directories) are
owned by your applications and are never removed by an uninstall.

## Verifying what you installed

All release files have a SHA-256 file on the GitHub Release. Registry
packages are published from those exact files by GitHub Actions trusted
publishing: crates.io re-creates every `.crate` from the release tag and
publishes only byte-identical crates, and npm packages carry provenance
attestations.
