# Clio v2 SDKs, packaging, repository standard, and release

Status: **Draft, revision 4** (after release review rounds 1–3). Part of the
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
- Acceptance stages **all** packed tarballs (launcher, platform packages,
  `clio-core`) in a temporary local registry (Verdaccio, offline), then in
  clean directories: fresh install on each target, install from a lockfile
  created on a different target, and `--omit=optional` (which must produce
  the `clio_binary_unavailable` error); runs the installed launcher on each
  target; imports both entries on Node and Bun; bundles `.` for Workers.

### 1.2 PyPI

`clio-cli` ships the same static musl binary in wheels tagged
`manylinux_2_17_x86_64` + `musllinux_1_2_x86_64`,
`manylinux_2_17_aarch64` + `musllinux_1_2_aarch64`, and
`macosx_11_0_arm64`, all `py3-none`; there is no `any` wheel and no sdist.
A console-script launcher execs the packaged binary. Acceptance installs
`clio-sdk` and `clio-cli` with pip in clean glibc, musl, and macOS
environments and runs `clio --version` from the installed path, then an
ingest → seal → reopen → query cycle in the oldest supported environment of
each target. Storage requires `renameat2(RENAME_NOREPLACE)`, `flock`, and
directory `fsync` on an allowlisted filesystem (Linux ≥ 4.19); every owner
probes these on open and refuses with `unsupported_platform` instead of
failing later at seal time.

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
  (`locator`/`query` included), before the size guard.
  **Every outbound URL** (`target_url`, `actions[].url`, URLs inside
  `evidence_ref` and attributes) passes one shared URL policy: userinfo is
  replaced, values of query parameters whose names match the secret-key
  pattern are replaced with `[REDACTED]` — and, because signed-link
  parameter names are open-ended, **all other query values are also replaced
  unless their name is on `url_query_allowlist`** (default empty) — and the
  fragment is removed. Shared tests check each transport's final serialized
  bytes with credentials in userinfo, query, and fragment.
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
  `clio agg --emit-metrics` (data model §6.2). An SDK meter sends each closed
  interval as **one** ingest batch marked
  `{"metric_interval":{"emitter":…,"interval_id":k}}` in its header; the
  owner writes the points followed by the commit line in that single batch,
  so an accepted interval is visible to `clio metrics` exactly when it is
  committed. The client-to-CLI-to-query round trip, including owner crash
  and recovery, is an acceptance test.
- Span helper: accepts levels `off` (default; spans are counted, no summary is
  written) and `summary`; `sampled`/`full` are rejected at configuration
  load. Both accepted levels are tested.

### 2.1 Retiring the Go `AppendWriter`

`OpenAppendWriter` writes the v1 shared `active.jsonl` without locks and is
removed in 0.2.0 (pre-1.0 breaking change, called out in Highlights).
Upgrade path, documented in `docs/install.md` and the release notes:

1. stop the application gracefully so `AppendWriter.Close` flushes its
   buffer (a killed process can lose its unflushed buffer, exactly as in
   0.1), and stop any v1 `clio maintain` timer;
2. switch the application to the Go ingest client targeting a **new** v2
   stream directory and restart;
3. configure the old directory as a `log_fs_legacy` source until its data
   expires, then delete it (storage §11).

The 0.1 module keeps working for applications that do not upgrade.

## 3. Parity and conformance

Fixture families are assigned by capability, so no SDK duplicates engine
logic or silently skips vectors:

| Family | Run by |
|---|---|
| Common: contract validation (including Unicode length boundaries, additional properties, lossless 64-bit numbers), typed values, v1→v2 mapping, event projection, redaction, payload guard on serialized bytes | every SDK |
| Ingest protocol: handshake, batches, acks, version mismatch | Go, Python, Node clients against the real CLI |
| Engine: storage, OTLP logs decoding, histogram merge/quantile bounds, interval boundaries, query/filter, aggregation | Rust crates and CLI |

**Validation authority.** The JSON Schemas define *wire validity*; every SDK
returns the same accept/reject result for the shared fixtures. Checks beyond
the schema (HTTP(S)-only `target_url` and action URLs, `window_ms` start ≤
end) are named **transport checks**, applied only before sending, and have
their own fixtures. Where current SDK validators reject schema-valid input,
the reject moves to the transport check.

Conformance runs from the repository harness (`just conformance`) against
the canonical `contracts/fixtures/`. Tests that read shared fixtures —
including inline `#[cfg(test)]` modules — compile only with the non-default
Cargo feature `repo-fixtures`, which the harness enables, so a packaged
crate's default test build never references files outside its archive. Go
tests that need shared fixtures live in the harness module, not in the
published module. Python joins `just check`.

Integers in JSON Schemas (`minimum`, `maxLength`, `window_ms`, …) are
validated with exact arbitrary-precision comparison in every SDK, never via
binary doubles.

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
  every `$ref` from the deployed base path. Self-contained bundles
  (`schemas/bundle/<name>.json`, all `$ref`s inlined into `$defs`) are
  published for consumers who load schemas by URL, with a tested
  consumer example in `docs/install.md`.
- A new Clio mark is offered to the owner as several HTML-rendered options
  before adoption.

## 6. Release pipeline

### 6.1 Trust anchors

- **Release matrix** `packaging/release-matrix.json` (checked in, reviewed
  like code): every expected artifact by registry, normalized package name,
  platform, and filename pattern, plus the GitHub-only archives and their
  checksum sidecars. It is independent of build output, so a missing ARM
  wheel cannot shrink the expected set.
- **Release record** `packaging/releases/X.Y.Z.json`, committed to protected
  `main` through a reviewed pull request **after** the artifacts are
  accepted: the build commit `C`, and for every artifact its registry,
  package, version, filename, platform, SHA-256 (npm `integrity`; Cargo
  `.crate` SHA-256; Go module `h1:` hash computed locally over the canonical
  module zip produced by `golang.org/x/mod/zip.CreateFromVCS` at `C`, the
  same zip the Go proxy serves). Publishers read it at the commit `M` pinned
  by the tag (below) and require `record.commit == tag commit`.
- **Tags** `vX.Y.Z` and `go/vX.Y.Z` both point at the build commit `C` itself
  (so `.cargo_vcs_info.json` is identical everywhere). They are created only
  by the `release-tag.yml` workflow (`workflow_dispatch` on `main`,
  environment `release` with required reviewers), which checks that `C` is
  an ancestor of `main`, that the release record for `X.Y.Z` exists on `main`
  at commit `M` and names `C`, and that the record's file set equals the
  matrix at `M`. It creates **annotated** tags whose message records `M` and
  the BLAKE3 of the record and matrix files at `M`.
- **Exclusive tag identity.** The workflow authenticates as a dedicated
  GitHub App (`clio-release-tagger`) whose private key exists only as a secret
  of the `release` environment. Repository rulesets for `v*` and `go/v*`
  restrict creation to that App (sole bypass actor) and forbid updates and
  deletions for everyone. Maintainers' own tokens cannot create these tags.
- **Publishers pin `M`.** Every publish job reads `M` from the annotated tag,
  verifies `M` is an ancestor of `main`, loads the record and matrix from `M`
  (never from the moving `main` head), and checks their hashes against the
  tag message.

### 6.2 Steps

1. **Changelog and notes.** A dated `CHANGELOG.md` section with Highlights,
   change sections, and Known limitations; `scripts/render-release-notes`
   renders the GitHub Release body and fails on missing headings.
2. **Builders** at commit `C`. Linux artifacts in pinned Nix environments
   (x86_64 native; aarch64 via the Nix cross toolchain, the Rust toolchain
   file listing both musl targets); the macOS artifact on the release Mac over
   SSH from `git archive C`, as heimdall does. Every binary passes a
   launch-and-ingest smoke test on a matching host, and `clio version --json`
   must report the expected version and target triple.
3. **Local verification** (authoritative): all gates, every artifact
   installed by its acceptance test, hygiene checks.
4. **Cargo staging.** `cargo package --workspace --locked` at a clean
   checkout of `C` with the pinned toolchain, against the local overlay of
   unpublished workspace crates (internal dependencies declare
   `version = "=X.Y.Z"` alongside `path`); packaged crates are built and
   tested from an extracted copy.
5. **Release record PR** to `main` (6.1); review checks the record against
   the matrix.
6. **Tagging** by `release-tag.yml` (6.1).
7. **Draft GitHub Release** from `vX.Y.Z`; the release script uploads the
   artifacts and checksum sidecars, then compares the **complete** draft
   asset set with the matrix and record before publishing the release.
   GitHub immutable releases are enabled.
8. **Publish workflows** (OIDC; environment `release` with required
   reviewers), triggered by the published release. Each job checks out `C`,
   reads the record and matrix at the tag-pinned `M`, downloads only its
   artifacts, verifies their
   digests against the record, reproduces what is reproducible, and
   publishes:
   - **Cargo:** `cargo package --workspace --locked --no-verify` at `C` must
     be byte-identical to the recorded `.crate` files (packaging determinism
     is also a CI gate). Then `cargo publish --workspace --locked
     --no-verify` (dependency order, waits for the index), and every index
     `cksum` must equal the record. A residual risk remains because publish
     repackages; the determinism gate and the `cksum` check bound it.
   - **npm:** `clio-core` and the launcher package are pure JavaScript and are
     rebuilt (`tsc`, `npm pack` with pinned npm) and compared with the
     record. Platform packages carry the native binary accepted from the
     verified local build; the job checks that each tarball's binary digest
     equals the corresponding recorded Linux/macOS archive binary. Pinned
     OIDC-capable npm; platform packages first; all with `--provenance`,
     matching `repository` metadata, and dist-tag `next`.
   - **PyPI:** `clio-sdk` is rebuilt with `SOURCE_DATE_EPOCH` and compared;
     `clio-cli` wheels are checked to contain the recorded binary digests;
     `uv publish --trusted-publishing always`.
9. **Per-file idempotence and set equality.** Each job enumerates the
   registry's actual files for the version independently (crates.io index
   `cksum`; npm `dist.integrity` per package version; PyPI JSON API file list
   with digests), uploads only missing recorded files, fails loudly on a
   digest mismatch or any unexpected extra file, and polls until the actual
   set equals the recorded set. **npm provenance** is verified separately
   (`npm audit signatures` and the registry attestation endpoint) for every
   package version; integrity equality alone never counts as success.
10. **Go.** After tagging, a clean consumer module fetches
    `github.com/dravengarden/clio/go@vX.Y.Z` through the Go proxy; the
    `go mod download -json` `Sum` must equal the recorded `h1:` hash, and the
    package imports. For major `N ≥ 2` the module path becomes
    `…/go/vN` (imports `…/go/vN/clio`) and tags remain `go/vN.X.Y`.
11. **Release-wide completion gate** (`release-complete.yml`, environment
    `release` with required reviewers). It first queries the GitHub API for
    the publish workflow runs of this release and requires each to have
    `conclusion: success` (including the Go checksum check); it then
    re-enumerates every registry against the record (step 9). Only then does
    it run exact-version smoke tests from empty directories using installed
    executable paths (never a `clio` already on `PATH`): `cargo install
    clio-cli --version X.Y.Z`, `npm install @dravengarden/clio@X.Y.Z`,
    `pip install clio-cli==X.Y.Z clio-sdk==X.Y.Z`, and the Go fetch. When all
    pass it promotes npm `next` → `latest` — only if `X.Y.Z` is greater
    (semver) than the current `latest` — marks the release verified in its
    notes, and lets Pages advance the website's current release. Retries
    always use the same tag, record, and assets.

### 6.3 First publication

Trusted publishing on crates.io and npm requires an existing package, so the
first version is bootstrapped once:

- **crates.io:** the owner publishes each new crate once from the release
  host at `C`, in dependency order, with a short-lived crate-scoped API token
  (crates.io has no provenance requirement), verifies index `cksum` against
  the record, configures the trusted publisher (repository,
  `publish-cargo.yml`, environment `release`), and revokes the token. Later
  jobs exchange OIDC for a short-lived token via
  `rust-lang/crates-io-auth-action`.
- **npm:** the first publish runs in the protected `publish-npm.yml` job,
  with a short-lived granular automation token stored only in the `release`
  environment, using the same verified tarballs, `--provenance`,
  `--access public`, and `--tag next`, so even the first version carries
  GitHub Actions provenance. Trusted publishers are then configured for each
  package and the token is revoked.
- **PyPI:** pending publishers for `clio-sdk` and `clio-cli` are registered
  before the first release; the first workflow run creates the projects.

**Name claims.** New names cannot be owned before their first upload, so
immediately before bootstrapping each one the owner checks that it is either
unregistered or already owned by the project account; the bootstrap upload
is the claim, and the resulting owner is recorded with these procedures in
`docs/releasing.md`. If a name was taken in the meantime, the release stops
before any other registry is touched.

## 7. Capability matrix

Release notes and the website state supported contract versions, trace
levels, metric types, platforms, and SDK features per version. 0.2.0:
record-v2, metric-v1 (generated delta sum/gauge/exp_histogram),
span-summary-v1, trace levels `off`/`summary`, OTLP logs ingest, best-effort
SDK meters, exactly-once `agg --emit-metrics`.
