# Clio v2 SDKs, packaging, repository standard, and release

Status: **Draft, revision 2** (after release review round 1). Part of the
[v2 design](v2-overview.md). The pipeline reuses the heimdall repository's
scheme, with the additions marked below.

## 1. Packages

One lockstep version for every package.

| Ecosystem | SDK | CLI distribution |
|---|---|---|
| crates.io | `clio-core`, `clio-otlp`, `clio-fs`, `clio-sources`, `clio-transport` | `clio-cli` (`cargo install clio-cli`, binary `clio`) |
| npm | `@dravengarden/clio-core`: entry `.` (portable: Workers, Node 22+, Bun) and entry `./node` (Node-only ingest client) | `@dravengarden/clio` (launcher) + `@dravengarden/clio-linux-x64`, `@dravengarden/clio-linux-arm64`, `@dravengarden/clio-darwin-arm64` |
| PyPI | `clio-sdk` (import `clio_sdk`, pure-Python `py3-none-any` wheel, Python ≥ 3.10, zero deps) | `clio-cli` (platform wheels, section 1.2) |
| Go | module `github.com/dravengarden/clio/go`, package `…/go/clio` (stdlib only) | GitHub Release archives |

CLI targets: `x86_64-unknown-linux-musl`, `aarch64-unknown-linux-musl`,
`aarch64-apple-darwin`. The native CLI is always a separate package.

### 1.1 npm

- TypeScript is emitted with a pinned `tsc` into `dist/`; `package.json`
  `exports` maps `.` → `dist/index.js` + `dist/index.d.ts` and `./node` →
  `dist/node.js` + `dist/node.d.ts`. The portable entry must not import any
  `node:` module (checked by bundling it for Workers in CI). A `files`
  allowlist limits the tarball to `dist/`, `README.md`, `LICENSE`.
- `@dravengarden/clio` lists each platform package as an
  `optionalDependencies` entry pinned to the exact version; each platform
  package declares matching `os` and `cpu`. The launcher `bin/clio.js`
  resolves the platform package's binary and exits with
  `clio_binary_unavailable` (and the install hint) when absent.
- Acceptance installs both packages from the packed tarballs in clean
  directories: fresh install, lockfile install, and
  `--omit=optional`; imports both entries on Node and Bun; bundles `.` for
  Workers.

### 1.2 PyPI

`clio-cli` ships the same static musl binary in wheels tagged
`manylinux_2_17_x86_64` + `musllinux_1_2_x86_64`,
`manylinux_2_17_aarch64` + `musllinux_1_2_aarch64`, and
`macosx_11_0_arm64`, all `py3-none`; there is no `any` wheel and no sdist.
A console-script launcher execs the packaged binary. Acceptance installs
`clio-sdk` and `clio-cli` with pip in clean glibc, musl, and macOS
environments and runs `clio --version` from the installed path.

## 2. SDK surface

All languages unless noted:

- Types and validators for `record-v2`, `metric-v1`, `span-summary-v1`,
  `event-v1`, `verdict-v1`, `evidence-ref-v1`; the typed value codec and
  lossless line parser (data model §3). String length limits use the JSON
  Schema definition (Unicode code points) in every language.
- Redaction, `sanitize_event`, `EpisodeBudget`, the 4 KiB payload guard.
  **`sanitize_event` redacts recursively and key-aware** (the
  `token|secret|password|passwd|api_?key|authorization` key pattern at any
  depth replaces the value; every string passes `redact_str`) across
  `title`, `body`, `labels`, `attrs`, `actions`, and `evidence_ref`
  (`locator`/`query` included), before the size guard. Shared tests check
  each transport's final serialized bytes.
- Event transports: HTTP (all), Unix socket (Rust/Go/Python), Service Binding
  (TS). Every network transport requires an explicit endpoint; the current TS
  default pointing at an internal URL is removed. The Service Binding
  transport takes the binding plus an explicit receiver path (default
  `/api/events`) and builds the request URL on the reserved host
  `https://clio.invalid`, sent only through the binding; release notes
  describe the constructor change.
- D1 rotate helper (TS).
- Storage writer: Rust only (`clio-fs`). Go, Python, and Node use the
  **ingest client** (storage §9). **Version check:** before 1.0 the client
  requires the child's version to equal its own release version exactly;
  any mismatch fails before the first batch (`ingest_version_mismatch`).
- **Metric instruments are best-effort in every SDK, including Rust**:
  measurements live in memory until their interval commits, so a crash can
  lose them (counted as gaps on restart). Exactly-once applies only to
  `clio agg --emit-metrics` (data model §6.2).
- Span helper: accepts levels `off` (default; spans are counted, no summary is
  written) and `summary`; `sampled`/`full` are rejected at configuration
  load. Both accepted levels are tested.

### 2.1 Retiring the Go `AppendWriter`

`OpenAppendWriter` writes the v1 shared `active.jsonl` without locks and is
removed in 0.2.0 (pre-1.0 breaking change, called out in Highlights).
Upgrade path, documented in `docs/install.md` and the release notes:

1. stop the application (and any v1 `clio maintain` timer);
2. run `clio migrate <legacy-dir> --to <store>/<stream>` and verify with
   `clio stats`/`clio query` that the copied data is present;
3. switch the application to the Go ingest client targeting the new stream
   and restart;
4. after verification, `clio migrate --finalize`.

The 0.1 module keeps working for applications that do not upgrade; nothing
reads both layouts at once (storage §10).

## 3. Parity and conformance

Fixture families are assigned by capability, so no SDK duplicates engine
logic or silently skips vectors:

| Family | Run by |
|---|---|
| Common: contract validation (including Unicode length boundaries, additional properties, lossless 64-bit numbers), typed values, v1→v2 mapping, event projection, redaction, payload guard on serialized bytes | every SDK |
| Ingest protocol: handshake, batches, acks, version mismatch | Go, Python, Node clients against the real CLI |
| Engine: storage, OTLP logs decoding, histogram merge/quantile bounds, interval boundaries, query/filter, aggregation | Rust crates and CLI |

Conformance runs from the repository harness (`just conformance`) against
the canonical `contracts/fixtures/`; published crates and module zips do not
ship tests that read files outside their archive roots (crate `include`
lists exclude them; Go tests that need shared fixtures move to the harness).
Python joins `just check`.

## 4. Repository standard

Modelled on heimdall:

- Root: `README.md`, `AGENTS.md`, `CHANGELOG.md` (curated; mandatory
  Highlights and Known limitations), `CONTRIBUTING.md`, `SECURITY.md`,
  `ROADMAP.md`, `LICENSE` (MIT).
- `docs/`: `INDEX.md`, `product-contract.md` (normative), `architecture.md`,
  `storage.md`, `otel-mapping.md`, `query-language.md`, `install.md`,
  `releasing.md`, `runbook.md`, `cloudflare-guide.md`, and `design/`.
- `skills/clio/`: canonical agent skill.
- `.github/`: issue/PR templates, Dependabot, `ci.yml` (all language gates,
  `cargo deny`, `actionlint`, `shellcheck`), `docs-pages.yml`,
  `publish-{cargo,npm,pypi}.yml`; actions pinned by SHA.
- **Hygiene** checks run on the tagged source tree, the staged Pages site, and
  every final artifact: no private hostnames, internal URLs, build paths, or
  credentials. Tests and examples use reserved example hosts (the current
  internal URL in `ts/test/core.test.ts` is replaced).

## 5. Website

Static `site/` on GitHub Pages (`https://dravengarden.github.io/clio/`), no
build step, structured like heimdall's: hero, L0–L3 cost tiers, per-ecosystem
quick start tabs, CLI showcase, zero-SPOF source diagram, capability matrix,
docs, schemas.

- All links are project-relative (no leading `/`), so they work under the
  `/clio/` prefix.
- The Pages workflow stages `site/` plus the canonical docs and
  `contracts/*.json` **from the tag of the latest verified release** into
  `_site/schemas/`. Schema `$id`s stay frozen; a published
  `schemas/catalog.json` maps each `$id` to its Pages URL, and CI resolves
  every `$ref` from the deployed base path.
- A new Clio mark is offered to the owner as several HTML-rendered options
  before adoption.

## 6. Release pipeline

1. **Changelog and notes.** A dated `CHANGELOG.md` section with Highlights,
   change sections, and Known limitations; `scripts/render-release-notes`
   renders the GitHub Release body and fails on missing headings.
2. **Builders.** Linux artifacts are built in pinned Nix environments
   (x86_64 native; aarch64 via the Nix cross toolchain, with the Rust
   toolchain file listing both musl targets). The macOS artifact is built on
   the release Mac over SSH from `git archive`, as heimdall does. Every binary
   must pass a launch-and-ingest smoke test **on a matching host** (native
   x86_64, native or VM aarch64 Linux, the release Mac) before acceptance.
3. **Local verification** is authoritative: all gates, every artifact
   installed by its acceptance test, hygiene checks.
4. **Cargo staging.** `cargo package --workspace --locked` with the pinned
   toolchain packages all crates against a local overlay of the unpublished
   workspace crates (internal dependencies declare
   `version = "=X.Y.Z"` alongside `path`); the packaged crates are then built
   and tested from an extracted copy using that overlay.
5. **Digest record bound to the tag.** After artifacts are accepted, a
   release-preparation commit adds `packaging/releases/X.Y.Z.json`: for every
   artifact its registry, normalized package name, version, filename,
   platform, and SHA-256 (npm: the tarball's `integrity`; Cargo: the `.crate`
   SHA-256 that the index `cksum` will show). The only difference between
   that commit and the built commit is this file (checked). The immutable
   `vX.Y.Z` tag points at it. A repository ruleset restricts `v*` tags to
   commits on `main` and forbids tag deletion or move; GitHub immutable
   releases are enabled. Publish jobs read expected digests **only from the
   tag's tree**, never from release-asset sidecars, so replacing an asset and
   its `.sha256` together fails verification.
6. **GitHub Release** from the tag with the artifacts (checksum sidecars are
   for humans only).
7. **Publish workflows** (OIDC trusted publishing; environment `release` with
   required reviewers), triggered by the published release. Each job checks
   out the tag, downloads only its registry's artifacts, verifies every digest
   against `packaging/releases/X.Y.Z.json`, and:
   - **Cargo:** re-runs `cargo package --workspace --locked --no-verify` at
     the tag and requires byte equality (`cmp`) with the released `.crate`
     files — determinism of the pinned toolchain is an explicit gate,
     exercised in CI by packaging twice. Then `cargo publish --workspace
     --locked --no-verify`, which publishes in dependency order and waits for
     each crate to appear in the index. Afterwards each index `cksum` must
     equal the recorded digest. (A residual risk remains that publish
     repackages; the determinism gate and the `cksum` check bound it.)
   - **npm:** pinned OIDC-capable npm CLI; platform packages first, then
     `@dravengarden/clio` and `@dravengarden/clio-core`, all with
     `--provenance` and `repository` metadata matching the GitHub repo,
     published under dist-tag `next`.
   - **PyPI:** `uv publish --trusted-publishing always` of the recorded wheels.
8. **Per-file idempotence and set equality.** Each job enumerates the
   registry's **actual** files for the version independently (crates.io index
   entries and `cksum`; npm `dist.integrity` for each package version; PyPI
   JSON API file list with digests), uploads only missing recorded files,
   fails loudly on a digest mismatch or **any** unexpected extra file, and
   polls until the actual set equals the recorded set. Retries always use the
   same tag and assets.
9. **Go.** The release script creates `vX.Y.Z` and `go/vX.Y.Z` on the tag
   commit and verifies both resolve to it. For major `N ≥ 2` the module path
   becomes `github.com/dravengarden/clio/go/vN`, imports
   `…/go/vN/clio`, and tags remain `go/vN.X.Y`. A clean consumer module
   fetches the exact version through the Go proxy and imports the package.
10. **Release-wide completion gate.** A final job (or the local release
    script) runs exact-version smoke tests from empty directories using the
    installed executable paths (never a `clio` already on `PATH`): `cargo
    install clio-cli --version X.Y.Z`, `npm install
    @dravengarden/clio@X.Y.Z`, `pip install clio-cli==X.Y.Z clio-sdk==X.Y.Z`,
    and the Go fetch. Only when every registry and Go pass does it promote npm
    `next` → `latest`, mark the release verified in its notes, and let the
    Pages workflow advance the website's current release.

### 6.1 First publication

Trusted publishing on crates.io and npm requires an existing package, so the
first version is bootstrapped explicitly, once, by the owner:

- **crates.io:** publish each new crate once from the release host with a
  short-lived, crate-scoped API token in dependency order, then configure the
  trusted publisher (repository, `publish-cargo.yml`, environment `release`)
  and revoke the token. Subsequent jobs use `rust-lang/crates-io-auth-action`
  to exchange the OIDC token for a short-lived publish token passed to Cargo
  as `CARGO_REGISTRY_TOKEN`.
- **npm:** publish each new package (including every platform package) once
  manually with 2FA under the `@dravengarden` scope, then configure its
  trusted publisher.
- **PyPI:** register pending publishers for `clio-sdk` and `clio-cli` before
  the first release; the first workflow run creates the projects.

Before any of this, confirm ownership of every normalized name and record
owners and procedures in `docs/releasing.md`.

## 7. Capability matrix

Release notes and the website state supported contract versions, trace
levels, metric types, platforms, and SDK features per version. 0.2.0:
record-v2, metric-v1 (generated delta sum/gauge/exp_histogram),
span-summary-v1, trace levels `off`/`summary`, OTLP logs ingest, best-effort
SDK meters, exactly-once `agg --emit-metrics`.
