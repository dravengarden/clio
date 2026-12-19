---
description: Records the historical distribution, packaging, and release design.
---

# Vela packaging, repository standard, and release

Status: **Historical design record (updated for Phase C simplification)**.
Part of the [design](overview.md). See [docs/releasing.md](../releasing.md)
and [docs/install.md](../install.md) for the current release and install
procedures.

## 1. Distribution

Vela distributes one lockstep static binary (`vela`) through two channels:

| Channel | Artifacts |
|---|---|
| GitHub Release | `vela-VERSION-x86_64-unknown-linux-musl.tar.gz`, `vela-VERSION-aarch64-unknown-linux-musl.tar.gz`, `vela-VERSION-aarch64-apple-darwin.tar.gz` (each with a `.sha256` sidecar) |
| Nix flake | `github:dravengarden/vela` (default package `vela`, static Linux musl release bundles) |

- CLI targets: `x86_64-unknown-linux-musl`, `aarch64-unknown-linux-musl`,
  `aarch64-apple-darwin`.
- Workspace crates inherit the single workspace version and set
  `publish = false`. Earlier 0.2/0.3 packaging channels for external package
  registries and proprietary client SDKs have been retired in favor of
  official OpenTelemetry SDKs over OTLP/HTTP plus GitHub Release binary
  archives and the Nix flake.

## 2. Repository standard

`README.md`, `AGENTS.md`, `CHANGELOG.md` (curated, with Highlights and Known
limitations), `CONTRIBUTING.md`, `SECURITY.md`, `ROADMAP.md`, `LICENSE` (MIT);
`docs/` with `INDEX.md`, `product-contract.md`, `architecture.md`,
`storage.md`, `otel-mapping.md`, `query-language.md`, `install.md`,
`releasing.md`, `runbook.md`, `design/`; `skills/vela/`; `.github/` with
templates, Dependabot, `ci.yml` (`just check`, `just release-tooling-check`,
Linux archive acceptance), `docs-pages.yml`, and `post-publish-smoke.yml`
with actions pinned by full commit SHA; `packaging/release-matrix.json` and
`tests/` acceptance scripts that verify every archive and scan the tree and
archives for private strings.

## 3. Website

Static `site/` on GitHub Pages (`https://dravengarden.github.io/vela/`),
rendered from `site/` and `docs/` by `scripts/build-site` with zero
third-party resources and strict link/heading checks.

## 4. Release pipeline

1. Curated `CHANGELOG.md` section; `scripts/render-release-notes` builds the
   release body.
2. Local build and verification are authoritative: all gates pass; Linux
   archives are built in pinned Nix environments, the macOS archive natively
   on Apple silicon; each archive is installed by its acceptance test and
   checked for version, target, binary hygiene, and private strings; each gets
   a `.sha256` sidecar.
3. `packaging/release-matrix.json` lists the three expected archives; the
   release script refuses to publish if the built set differs.
4. Tag `vX.Y.Z` on `HEAD`; publish the GitHub Release with the three binary
   archives and checksum sidecars.
5. Post-publish smoke tests (`post-publish-smoke.yml`) download the host
   archive from the published GitHub Release, verify the checksum and full
   asset matrix, and run `vela --version`.
