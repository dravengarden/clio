---
type: living
status: current
description: Specify release artifact inventory, native executable hygiene and publishing gates.
---

# Distribution and release contracts

### req-b20032: Release inventory

The release matrix (`packaging/release-matrix.json`, schema `vela-release-matrix`) enumerates three targets:
x86_64 and aarch64 Linux musl and aarch64 Apple Darwin. Publish three GitHub archives
(`vela-{version}-{triple}.tar.gz`), fourteen Cargo crates in dependency order
(`vela-observability-*` libraries and `vela-observability` CLI last), three unscoped npm
native platform packages (`vela-observability-{linux-x64-musl,linux-arm64-musl,darwin-arm64}`)
and one unscoped npm launcher (`vela-observability`, last), and three platform-specific
Python wheels (`vela-observability`). Each artifact has a SHA-256 sidecar. Full publication
requires exactly the matrix inventory and verified hashes; Linux-only builds are not
publishable. See the matrix contract test (`tests/release/matrix.sh`).

- Verified-by: `check:release-tooling-check`

### req-b20033: Lockstep versions

The authoritative version is the Rust workspace package version; every workspace crate
inherits it and internal workspace dependencies use exact version pins. The thirteen
internal libraries are `vela-observability-core`, `vela-observability-meta`,
`vela-observability-compute`, `vela-observability-cel`, `vela-observability-promql`,
`vela-observability-otlp`, `vela-observability-fs`, `vela-observability-sources`,
`vela-observability-query`, `vela-observability-mcp`, `vela-observability-spool`,
`vela-observability-wasm`, and `vela-observability-server` (exposing `vela_*` Rust
library crates). Publish `vela-observability` (installing the `vela` CLI binary) last.
Generate artifact and wrapper metadata from that version. Cargo package manifests must
contain exact inter-crate versions without workspace path dependencies. See version
validation (`scripts/release-version`) and Cargo acceptance (`tests/cargo/run-acceptance.sh`).

- Verified-by: `check:release-tooling-check`

### req-b20034: Native executable distinction

Linux release archives and native wrapper packages contain stripped static musl ELF
executables without dynamic interpreter or needed libraries. Apple silicon releases
contain an arm64 Mach-O executable targeting macOS 11.0, with system-library
dependencies only, no DWARF segment or LC_RPATH. Cargo distributes source crates and
builds the CLI for the installing toolchain; it is not a promise of a static musl
executable on every install. See
[native hygiene checks](../../tests/package/check-artifact-hygiene.sh).

### req-b20035: Reproducibility and acceptance

Build and verify matrix sidecars, archive layout and native binary hygiene. Cargo
acceptance must run locked workspace packaging with verification, compare each
reproduced .crate byte for byte against release artifacts, and install the packaged CLI
using packaged library sources. The publish-crates script also reproduces the package
bytes before publication (without the verification build). The macOS archive builder
also normalizes archive metadata; the [archive test](../../tests/release/archive.sh)
verifies byte stability when input mtimes change. Do not generalize these proofs to
native executables or all registry wrappers.

### req-b20036: Public artifact hygiene

Scan the repository and release packages for private strings. Native artifact hygiene
rejects build and personal paths and debug sections. Registry launchers must install and
execute the matching native CLI, not a proprietary client SDK; acceptance tests check
installation and the shipped version. See
[private-string scan](../../tests/package/scan-private-strings.py),
[npm acceptance](../../tests/npm/run-acceptance.sh) and
[Python acceptance](../../tests/pypi/run-acceptance.sh).

### req-b20037: CI and publication

CI runs just check and just release-tooling-check. Workflows pin actions by full commit
SHA, disable checkout credential persistence and deploy site/ for documentation.
Registry publication workflows run only on published non-prerelease tags, download
matrix assets and verify sidecars; use trusted publishing in the release environment,
not long-lived registry tokens. Crates publication is gated on trusted publishing being
configured. Publish scripts check existing registry state for idempotent publication;
post-publish smoke tests install exact released versions. See the
[workflow contract](../../tests/release/workflows.sh) and
[smoke test](../../tests/smoke/post-publish.sh).

### req-5k8v3n: Dependency release gates

The release tooling gate checks dependency advisories, licenses, source
registries and forbids duplicate crate versions. Do not waive known
security advisories; update affected lockfile dependencies and verify the
core crate still builds for wasm32-unknown-unknown.

- Verified-by: `check:release-tooling-check`
- Verified-by: `check:check-rust`

## Non-normative notes

The top-level README describes one static CLI binary across Linux and macOS.
This is release-description drift: the Mach-O acceptance rules allow system
libraries, and Cargo builds from source. The executable distinction above is
the verified release contract.
