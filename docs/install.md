# Install

Clio ships one command-line executable, `clio`, and SDKs for Rust,
TypeScript, Go, and Python. Every package of a release carries the same
version.

| What | crates.io | npm | PyPI | Go | GitHub Release |
|---|---|---|---|---|---|
| CLI | `clio-cli` (source build) | `@dravengarden/clio` | `clio-logs` | — | `clio-VERSION-TRIPLE.tar.gz` |
| SDK | `clio-core`, `clio-otlp`, `clio-fs`, `clio-sources`, `clio-transport` | `@dravengarden/clio-core` | `clio-sdk` | `github.com/dravengarden/clio/go` | — |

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
npm install --global @dravengarden/clio
clio --version
```

`@dravengarden/clio` is a small Node.js (18+) launcher. npm installs exactly
one optional platform package (`@dravengarden/clio-linux-x64-musl`,
`@dravengarden/clio-linux-arm64-musl`, or `@dravengarden/clio-darwin-arm64`)
by operating system and CPU; no install script runs and nothing is downloaded
at install time. If optional dependencies were omitted
(`--omit=optional`) or the platform is unsupported, `clio` exits with
installation instructions instead of running.

pnpm, Bun, and Yarn Classic work the same way (`pnpm add --global`,
`bun add --global`, `yarn global add`). To run once:

```bash
npx --yes --package=@dravengarden/clio -- clio --version
```

## CLI through PyPI

```bash
uv tool install clio-logs
# or: pipx install clio-logs
# or inside a virtual environment: python -m pip install clio-logs
clio --version
```

Each `clio-logs` wheel (Python 3.9+) contains one static binary and is tagged
`manylinux_2_17`/`musllinux_1_2` (x86_64, aarch64) or `macosx_11_0_arm64`.
There is no source distribution of the CLI wheel: it would have to rebuild the
binary. Run once with `uvx --from clio-logs clio --version`.

## CLI from a GitHub Release archive

Download the archive for your target and its `.sha256` file from
<https://github.com/dravengarden/clio/releases>, then verify and install:

```bash
version=0.2.0
target=x86_64-unknown-linux-musl   # or aarch64-unknown-linux-musl, aarch64-apple-darwin
sha256sum -c "clio-$version-$target.tar.gz.sha256"   # macOS: shasum -a 256 -c
tar -xzf "clio-$version-$target.tar.gz"
install -m 0755 "clio-$version-$target/clio" ~/.local/bin/clio
clio --version
```

Each archive contains exactly `clio`, `LICENSE`, and `README.md` in one
top-level `clio-VERSION-TARGET/` directory. With the GitHub CLI you can fetch
both files in one step:

```bash
gh release download "v$version" --repo dravengarden/clio \
  --pattern "clio-$version-$target.tar.gz*"
```

## CLI from source (crates.io)

```bash
cargo install clio-cli --locked
clio --version
```

Building requires Rust 1.97 or newer and a C compiler (for the bundled zstd
library). The crate installs a single executable, `clio`.

## SDKs

```bash
# Rust
cargo add clio-core clio-fs          # plus clio-otlp, clio-sources, clio-transport as needed

# TypeScript / JavaScript (Cloudflare Workers, Node 22+, Bun)
npm install @dravengarden/clio-core  # entry "." everywhere, "./node" for the Sink

# Python 3.10+
python -m pip install clio-sdk

# Go
go get github.com/dravengarden/clio/go@v0.2.0   # import "github.com/dravengarden/clio/go/clio"
```

The Go module lives in the `go/` subdirectory, so its versions are tagged
`go/vX.Y.Z` on the same commit as the repository tag `vX.Y.Z`.

The Go, Python, and Node sinks drive a local `clio ingest` process; install
the CLI through any channel above and keep its version equal to the SDK
version (a sink refuses to open when the CLI is older than 0.2.0).

## Upgrade and uninstall

Install the new version through the same channel; every channel replaces the
previous `clio` in place. Keep the CLI and SDK versions in lockstep.

| Channel | Uninstall |
|---|---|
| npm | `npm uninstall --global @dravengarden/clio` |
| PyPI | `uv tool uninstall clio-logs` (or `pipx uninstall clio-logs`) |
| Cargo | `cargo uninstall clio-cli` |
| Archive | delete the installed `clio` file |

Clio's stores and configuration (`sources.json`, stream directories) are
owned by your applications and are never removed by an uninstall.

## Verifying what you installed

All release files have a SHA-256 file on the GitHub Release. Registry
packages are published from those exact files by GitHub Actions trusted
publishing: crates.io re-creates every `.crate` from the release tag and
publishes only byte-identical crates, and npm packages carry provenance
attestations.
