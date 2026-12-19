---
type: living
status: current
description: Specify release artifact inventory, native executable hygiene and publishing gates.
---

# Distribution and release contracts

### req-b20032: Release inventory

Distribution uses the Nix flake and GitHub Release binary archives only;
publication to npm, PyPI, and crates.io is retired (`publish = false` on
workspace crates). The release matrix (`packaging/release-matrix.json`, schema
`vela-release-matrix`) enumerates three targets: `x86_64-unknown-linux-musl`,
`aarch64-unknown-linux-musl`, and `aarch64-apple-darwin`, producing three
GitHub archives (`vela-{version}-{triple}.tar.gz`) with SHA-256 sidecars.
Migrate `justfile`, `scripts/release-matrix`, `scripts/release-version`,
`tests/release/matrix.sh`, and release rehearsal/smoke scripts to this reduced
three-archive inventory.

- Verified-by: `check:release-tooling-check`

### req-b20033: Lockstep versions

The authoritative version is the Rust workspace package version; every
workspace crate inherits it and sets `publish = false`. Generate release
archive metadata from that version. See `scripts/release-version`.

- Verified-by: `check:release-tooling-check`

### req-b20034: Native executable distinction

Linux release archives contain stripped static musl ELF executables without a
dynamic interpreter or needed libraries. Apple silicon releases contain an
arm64 Mach-O executable targeting macOS 11.0, with system-library dependencies
only, no DWARF segment or `LC_RPATH`. See
`tests/package/check-artifact-hygiene.sh`.

- Verified-by: `check:release-tooling-check`

### req-b20035: Reproducibility and acceptance

Build and verify matrix sidecars, archive layout and native binary hygiene. The
archive builder normalizes archive metadata; `tests/release/archive.sh`
verifies byte stability when input mtimes change. Do not generalize these
proofs to native executables.

- Verified-by: `check:release-tooling-check`

### req-b20036: Public artifact hygiene

Scan the repository and release archives for private strings. Native artifact
hygiene rejects build and personal paths and debug sections. See
`tests/package/scan-private-strings.py`.

- Verified-by: `check:release-tooling-check`

### req-b20037: CI and publication

CI runs `just check` and `just release-tooling-check`. Workflows pin actions by
full commit SHA, disable checkout credential persistence, and deploy `site/`
for documentation. `scripts/build-site` renders the Markdown documents into the
static site and fails on a link to a missing file or heading. The site loads no
third-party resources. Release workflows run on published tags to verify and
attach GitHub Release binary archives and sidecars; npm, PyPI, and crates.io
publish workflows and acceptance suites are removed. See
`tests/release/workflows.sh`.

- Verified-by: `check:release-tooling-check`

### req-5k8v3n: Dependency release gates

The release tooling gate checks dependency advisories, licenses, source
registries and forbids duplicate crate versions. Do not waive known
security advisories; update affected lockfile dependencies and verify the
core crate still builds for wasm32-unknown-unknown.

- Verified-by: `check:release-tooling-check`
- Verified-by: `check:check-rust`
