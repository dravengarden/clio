---
description: Describes the release workflow, artifact matrix, and verification procedure.
---

# Releasing Vela

Vela releases follow one rule: **local build and verification are
authoritative**. Every binary archive is built and installed by an acceptance
test on the release hosts before anything is tagged; GitHub stores the tags,
the release notes, and the exact verified archives and SHA-256 sidecars.
Nothing is compiled in GitHub Actions for a release.

Distribution uses the Nix flake and GitHub Release binary archives only.
Workspace crates set `publish = false`.

## Version and artifacts

- One lockstep version. `rust/Cargo.toml` `[workspace.package].version` is
  authoritative; every internal crate dependency (`version = "=X.Y.Z"` next to
  `path`) must match, and every workspace crate must set `publish = false`.
  `scripts/release-version` prints the version and fails on any drift.
- [`packaging/release-matrix.json`](../packaging/release-matrix.json) lists
  every artifact of a release. Each archive has a `<file>.sha256` sidecar.
  `scripts/release-matrix check VERSION DIR` fails on a missing, extra, or
  mismatching file; the release transaction refuses to publish otherwise.

| Channel | Artifacts |
|---|---|
| GitHub Release | `vela-VERSION-x86_64-unknown-linux-musl.tar.gz`, `vela-VERSION-aarch64-unknown-linux-musl.tar.gz`, `vela-VERSION-aarch64-apple-darwin.tar.gz` (plus `.sha256` sidecar each) |
| Nix flake | `github:dravengarden/vela/vVERSION` |

## Build hosts

- **Linux artifacts** are built in pinned Nix: `nix build .#release` and
  `.#release-aarch64` produce static musl archives (aarch64 is
  cross-compiled) with byte-stable tar metadata and a checksum.
  `nix build .#checks.x86_64-linux.release{,-aarch64}` runs the archive
  acceptance (aarch64 under `qemu-aarch64`).
- **The macOS artifact** is built natively on the Apple-silicon release Mac by
  `scripts/build-macos-release-assets`, normally driven over SSH by
  `scripts/build-macos-release-assets-remote` with
  `VELA_MACOS_BUILD_HOST=<ssh-alias>`. Only `git archive HEAD` goes to the Mac,
  and only the archive and checksum come back. The Mac needs `rustup` with the
  toolchain from `rust-toolchain.toml` (plus the `aarch64-apple-darwin`
  target), Python 3, and the Xcode command-line tools.

### macOS signing

The default is Developer ID: Hardened Runtime, a secure timestamp,
notarization with a warning-free log, and a Gatekeeper assessment. Configure
once on the Mac:

```bash
xcrun notarytool store-credentials vela-notary
```

The profile stays in the Mac keychain; nothing secret crosses SSH or enters
GitHub. With more than one Developer ID Application identity, set
`VELA_MACOS_SIGNING_IDENTITY_SHA1`. Set `VELA_MACOS_SIGNING=adhoc` to build
an ad hoc signed archive instead; a browser-downloaded ad hoc archive needs
`xattr -d com.apple.quarantine vela` — state that in the release notes if you
choose it. The macOS archive is always built from the release commit on the
release Mac, where its native acceptance test runs; prebuilt archives are not
accepted.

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
scripts/render-release-notes "$(scripts/release-version)" https://github.com/dravengarden/vela
```

## Gates

All commands run in the pinned dev shell (`nix develop -c ...`).

| Command | What it proves |
|---|---|
| `just check` | Rust (fmt, clippy, workspace tests, wasm32 build), Cloudflare edge WASM parity, OpenAPI contract and Vasco spec checks |
| `just release-tooling-check` | `cargo deny`, `shellcheck`, `actionlint`, private-string tree scan, workflow/matrix/notes/archive contracts, and documentation site link checks (CI runs this) |
| `just release-check-linux` | Linux-only partial build plus every Linux archive acceptance test (local rehearsal; never publishable) |
| `just release-verify DIST` | every archive acceptance test against an already built directory |

Acceptance tests install the final files, not the sources:

- `tests/package/run-acceptance.sh` — archive layout, checksum, static ELF
  hygiene (no interpreter, `NEEDED`, debug sections, build or personal
  paths), ELF machine, `vela --version` (native or under qemu);
  `tests/package/run-macos-acceptance.sh` does the Mach-O equivalent plus
  signature checks on the Mac.
- `tests/package/scan-private-strings.py` — rejects personal paths, internal
  hostnames, overlay addresses, and build/store paths in every artifact
  (member by member) and in the tree. Owner-specific names are stored only as
  SHA-256 token digests; add local-only patterns with
  `VELA_PRIVATE_STRINGS_FILE=<file outside the repo>`.

## Publication transaction

From a clean `main` checkout that exactly matches `origin/main`:

```bash
export VELA_MACOS_BUILD_HOST=<ssh-alias>
nix develop -c just release-github
```

`scripts/publish-github-release` renders the notes first, runs `just check`
and `just release-tooling-check`, builds the full artifact set
(`scripts/build-release-assets`), runs `just release-verify` on it, enforces
the release matrix with no exclusions, then creates and pushes the annotated
tag `vVERSION` on `HEAD`, and creates the GitHub Release with every binary
archive and `.sha256` sidecar. An existing Release or a tag pointing
elsewhere is a hard failure. Never move a published tag; repair a bad release
with a new version.

## Post-publish verification

Publishing the GitHub Release triggers `.github/workflows/post-publish-smoke.yml`
on Linux x86_64, Linux arm64, and macOS arm64. It runs
`tests/smoke/post-publish.sh VERSION`, which downloads the host archive and
sidecar, verifies the SHA-256 digest, runs `vela --version`, and confirms that
the published GitHub Release asset list equals `packaging/release-matrix.json`.
Run it locally with `just release-smoke VERSION`.

## One-time GitHub setup

Enable GitHub Pages with "GitHub Actions" as the source (`docs-pages.yml`
builds `site/` and the documents with `scripts/build-site`).
