# Releasing Clio

Clio releases follow one rule: **local build and verification are
authoritative**. Every artifact is built and installed by an acceptance test
on the release hosts before anything is tagged; GitHub stores the tags, the
release notes, and the exact verified files; registry workflows only re-check
and upload those files. Nothing is compiled in GitHub Actions for a release.

Normative design: [design/v2-release.md](design/v2-release.md) §1, §3, §5.

## Version and artifacts

- One lockstep version. `rust/Cargo.toml` `[workspace.package].version` is
  authoritative; `ts/package.json`, `python/pyproject.toml`, and every
  internal crate dependency (`version = "=X.Y.Z"` next to `path`) must match.
  `scripts/release-version` prints the version and fails on any drift.
- [`packaging/release-matrix.json`](../packaging/release-matrix.json) lists
  every artifact of a release, in publication order per registry. Each
  artifact has a `<file>.sha256`. `scripts/release-matrix check VERSION DIR`
  fails on a missing, extra, or mismatching file; the release transaction
  refuses to publish otherwise.

| Registry | Artifacts (publication order) |
|---|---|
| GitHub Release | `clio-VERSION-{x86_64-unknown-linux-musl,aarch64-unknown-linux-musl,aarch64-apple-darwin}.tar.gz` |
| crates.io | `clio-core`, `clio-otlp`, `clio-fs`, `clio-transport`, `clio-sources`, `clio-cli` (dependency order) |
| npm | `@dravengarden/clio-core`, the three `@dravengarden/clio-<platform>` packages, then the `@dravengarden/clio` launcher |
| PyPI | `clio-sdk` wheel + sdist, three `clio-logs` platform wheels |
| Go | tag `go/vVERSION` on the release commit |

## Build hosts

- **Linux artifacts** are built in pinned Nix: `nix build .#release` and
  `.#release-aarch64` produce static musl archives (aarch64 is
  cross-compiled) with byte-stable tar metadata and a checksum.
  `nix build .#checks.x86_64-linux.release{,-aarch64}` runs the archive
  acceptance (aarch64 under `qemu-aarch64`).
- **The macOS artifact** is built natively on the Apple-silicon release Mac by
  `scripts/build-macos-release-assets`, normally driven over SSH by
  `scripts/build-macos-release-assets-remote` with
  `CLIO_MACOS_BUILD_HOST=<ssh-alias>`. Only `git archive HEAD` goes to the Mac,
  and only the archive and checksum come back. The Mac needs `rustup` with the
  toolchain from `rust-toolchain.toml` (plus the `aarch64-apple-darwin`
  target), Python 3, and the Xcode command-line tools.
- npm, PyPI, and crates.io assets are derived on the Linux host from those
  archives and from the repository (`scripts/build-{npm,pypi,cargo}-release-assets`).

### macOS signing

The default is Developer ID: Hardened Runtime, a secure timestamp,
notarization with a warning-free log, and a Gatekeeper assessment. Configure
once on the Mac:

```bash
xcrun notarytool store-credentials clio-notary
```

The profile stays in the Mac keychain; nothing secret crosses SSH or enters
GitHub. With more than one Developer ID Application identity, set
`CLIO_MACOS_SIGNING_IDENTITY_SHA1`. Set `CLIO_MACOS_SIGNING=adhoc` to build
an ad hoc signed archive instead. Gatekeeper does not quarantine binaries
installed through npm, pip, or Cargo, but a browser-downloaded ad hoc archive
needs `xattr -d com.apple.quarantine clio`; state that in the release notes if
you choose it. If the release Mac is reached differently, build the archive on
the Mac with `scripts/build-macos-release-assets OUT` and point
`CLIO_MACOS_ARCHIVE_DIR=OUT` at the copied files.

## Changelog

Before releasing `VERSION`, `CHANGELOG.md` must contain a dated
`## [VERSION] - YYYY-MM-DD` section with `### Highlights` and
`### Known limitations` (use `- None known.` when empty) plus the applicable
`Added`/`Changed`/`Fixed`/`Removed`/`Security` sections. Describe behavior and
compatibility, not commit subjects or private environment details.
`scripts/render-release-notes VERSION REPOSITORY_URL` renders the release
body (changes, install commands, the artifact list from the release matrix,
the verification statement, and the compare link) and rejects a missing
section or heading. Preview it:

```bash
scripts/render-release-notes "$(scripts/release-version)" https://github.com/dravengarden/clio
```

## Gates

All commands run in the pinned dev shell (`nix develop -c ...`).

| Command | What it proves |
|---|---|
| `just check` | Rust (fmt, clippy, tests, wasm32 build), TypeScript, Go, Python gates |
| `just release-tooling-check` | `cargo deny`, `shellcheck`, `actionlint`, private-string tree scan, workflow/matrix/notes/archive contracts (CI runs this) |
| `just release-check-linux` | Linux-only partial build plus every Linux acceptance test (local rehearsal; never publishable) |
| `just release-verify DIST` | every acceptance test against an already built directory |

Acceptance tests install the final files, not the sources:

- `tests/package/run-acceptance.sh` — archive layout, checksum, static ELF
  hygiene (no interpreter, `NEEDED`, debug sections, build or personal
  paths), ELF machine, `clio --version` (native or under qemu);
  `tests/package/run-macos-acceptance.sh` does the Mach-O equivalent plus
  signature checks on the Mac.
- `tests/npm/run-acceptance.sh` — inventories, no install scripts, os/cpu
  fields, offline install of launcher + host platform package + SDK into a
  clean project, `clio --version`, the missing-platform help path, SDK
  imports, and byte equality of every bundled binary with its archive.
- `tests/pypi/run-acceptance.sh` — `twine check --strict`, wheel inventories,
  tags, and executable bits, offline install into a clean venv, `clio
  --version` and `python -m clio_logs`, SDK import, sdist rebuild.
- `tests/cargo/run-acceptance.sh` — crate manifests (exact internal version
  pins, no paths, metadata), a verifying `cargo package --workspace` whose
  `.crate` bytes must equal the release files, and `cargo install` of the
  packaged CLI.
- `tests/go/run-acceptance.sh` — module path, no `replace`, and a clean
  consumer module that imports and runs `…/go/clio`.
- `tests/package/scan-private-strings.py` — rejects personal paths, internal
  hostnames, overlay addresses, and build/store paths in every artifact
  (member by member) and in the tree. Owner-specific names are stored only as
  SHA-256 token digests; add local-only patterns with
  `CLIO_PRIVATE_STRINGS_FILE=<file outside the repo>`.

Set `CLIO_RELEASE_ALLOW_DIRTY=1` only for local rehearsals from a dirty tree
(it lets `cargo package` run); the release transaction requires a clean tree.

## Publication transaction

From a clean `main` checkout that exactly matches `origin/main`:

```bash
export CLIO_MACOS_BUILD_HOST=<ssh-alias>
nix develop -c just release-github
```

`scripts/publish-github-release` renders the notes first, runs `just check`
and `just release-tooling-check`, builds the full artifact set
(`scripts/build-release-assets`), runs `just release-verify` on it, enforces
the release matrix with no exclusions, then creates and pushes the annotated
tags `vVERSION` and `go/vVERSION` on `HEAD`, and creates the GitHub Release
with every artifact and checksum. An existing Release or a tag pointing
elsewhere is a hard failure. Never move a published tag; repair a bad release
with a new version.

## Registry workflows

Publishing the GitHub Release triggers `publish-cargo.yml`, `publish-npm.yml`,
and `publish-pypi.yml`. Each runs in the `release` environment with
`id-token: write`, checks out the release tag, downloads exactly the release
matrix files for its registry, verifies their checksums, and delegates to a
checked-in script:

- `scripts/publish-crates` re-creates every `.crate` with
  `cargo package --workspace --locked --no-verify` and requires byte equality,
  then publishes in dependency order with a short-lived token from
  `rust-lang/crates-io-auth-action`, waiting for each crate to reach the
  sparse index before its dependents.
- `scripts/publish-npm` publishes the SDK, the platform packages, and the
  launcher last, through npm trusted publishing (provenance is automatic).
- `scripts/publish-pypi` uploads with `uv publish --trusted-publishing always`.

All three are idempotent: `scripts/registry-state` compares each local file
with the registry. A version already published with identical bytes is
skipped; one published with different bytes fails the job. A partially failed
job can therefore simply be re-run.

`post-publish-smoke.yml` runs after each publish workflow (and on demand) on
Linux x86_64, Linux arm64, and macOS arm64: `tests/smoke/post-publish.sh
VERSION [github|npm|pypi|cargo|go|all]` installs each package by exact
version in a clean environment and runs `clio --version`, imports the SDKs,
builds a clean Go module against `go/vVERSION`, and compares the GitHub
Release asset list with the release matrix. Run it locally with
`just release-smoke VERSION all`.

## One-time registry setup

Do this once, before the first release, with the owner's accounts.

1. **GitHub**: create the environment `release` (optionally with required
   reviewers) and enable GitHub Pages with "GitHub Actions" as the source
   (`docs-pages.yml` deploys `site/`).
2. **npm**: create or confirm the `@dravengarden` scope. npm trusted
   publishing can only be configured for an existing package, so publish the
   first release's tarballs manually from the verified release directory
   (`npm login`, then `scripts/publish-npm DIST VERSION`; the script skips
   anything already identical). Then, for each of the five packages, add a
   trusted publisher: owner `dravengarden`, repository `clio`, workflow
   `publish-npm.yml`, environment `release`.
3. **crates.io**: a new crate must be published once with an API token before
   trusted publishing can be configured. Keep the repository variable
   `CARGO_TRUSTED_PUBLISHING_ENABLED` unset, `cargo login`, run
   `scripts/publish-crates DIST VERSION` from the verified release directory,
   then `cargo logout`. Configure trusted publishing for each of the six
   crates (owner `dravengarden`, repository `clio`, workflow
   `publish-cargo.yml`, environment `release`) and set
   `CARGO_TRUSTED_PUBLISHING_ENABLED=true`.
4. **PyPI**: register a pending publisher for each project (`clio-sdk` and
   the CLI wheel project) with owner `dravengarden`, repository `clio`,
   workflow `publish-pypi.yml`, environment `release`. The first OIDC upload
   creates the project.
5. **Go**: nothing to claim; the module proxy fetches `go/vVERSION` on first
   use.

## After publication

Check the release page, run `just release-smoke VERSION all` (or watch the
smoke workflow), and confirm `cargo info clio-cli@VERSION`,
`npm view @dravengarden/clio@VERSION`, and the PyPI project pages show the
expected version. Registry versions are immutable: never unpublish to repair
content; release a new version.
