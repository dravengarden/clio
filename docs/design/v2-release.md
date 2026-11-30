# Clio v2 SDKs, packaging, repository standard, and release

Status: **Draft, revision 7** (after release review rounds 1–6). Part of the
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
`clio-fs` depends on `rusqlite` with the bundled SQLite amalgamation (pinned,
statically linked, also under musl); `clio-core` and the other SDKs keep zero
runtime dependencies. Because Cargo allows only one `libsqlite3-sys` per
build, the `clio-fs` docs state the supported `rusqlite`/`libsqlite3-sys`
line, a `system-sqlite` feature disables bundling, and CI builds an external
crate that embeds `clio-fs` together with an application `rusqlite`
dependency on the same line.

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
each target. Wheel compatibility (glibc/musl tags) is not the write-support
floor: **writing** stores requires Linux ≥ 4.19 or macOS ≥ 11 on an
allowlisted filesystem (storage §2.1); **reading** uses only `openat`
component walks and works on any supported POSIX kernel (tested separately on
the oldest manylinux target). Both floors are published, and every owner probes on open and
refuses with `unsupported_platform` instead of failing later.

## 2. SDK surface

All languages unless noted:

- Types and validators for `record-v2`, `metric-v1`, `span-summary-v1`,
  `event-v1`, `verdict-v1`, `evidence-ref-v1`; the typed value codec and
  lossless line parser (data model §3). String length limits use the JSON
  Schema definition (Unicode code points) in every language.
- Redaction, `sanitize_event`, `EpisodeBudget`, the 4 KiB payload guard.
  **`sanitize_event`** covers **every user-controlled field**: `id`,
  `episode_key`, `source`, `machine`, `title`, `body`, `labels`, `attrs`,
  `actions`, `target_url`, and `evidence_ref` (all members). Values under a
  key matching `token|secret|password|passwd|api_?key|authorization` at any
  depth are replaced; every string passes `redact_str`. **Identifiers are
  never redacted**: if `id` or `episode_key` would be changed by redaction,
  the event is rejected (`unsafe_identifier`), so two events can never
  collapse onto one idempotency key. The sanitized event is the only input to
  serialization, the idempotency header, and local projection. Input is
  bounded **before** any processing: depth ≤ 16, ≤ 4 096 nodes, each string
  ≤ 64 KiB and all strings together ≤ 256 KiB, each number token ≤ 40
  significant digits with |exponent| ≤ 400, compared without expansion
  (cycles rejected where the language allows them); exceeding a bound fails
  with `event_too_large` (distinct from schema invalidity) without copying or
  parsing the excess. After sanitization the event is
  **re-validated**: an optional field (for example an evidence `locator`)
  that no longer fits its limit is dropped; a required field that cannot be
  kept valid fails with `sanitization_invalidated`.
- **Lossless outbound encoding.** Every transport and the size guard use a
  JSON encoder that writes lossless integers as JSON number literals (the TS
  SDK's own encoder, never `JSON.stringify` on `bigint`; decimal-backed
  integers in Rust/Go are written as numbers, not strings). Fixtures above
  `u64` round-trip through the actual serialized event bytes.
  **Every outbound URL** (`target_url`, `actions[].url`, URLs inside
  `evidence_ref` and attributes) is parsed with Clio's own **small URL
  grammar**, implemented identically (hand-written, no dependencies) in every
  SDK because Go's `net/url` and Python's `urllib.parse` differ from WHATWG:
  `http`/`https` scheme, ASCII host (letters, digits, `-`, `.`, or a bracketed
  IPv6 literal) without percent-escapes or backslashes, optional port, then
  path/query/fragment; anything else is not a URL and the field is dropped.
  A URL is reduced to **scheme and host** by default: userinfo, path, query, and
  fragment are removed. A path is kept only if it matches a configured public
  template in `url_path_templates` (e.g. `/runs/{int}`), and a query pair
  only if its name is on `url_query_allowlist` **and** does not match the
  secret-key pattern (denial wins). An unparsable value in a URL field drops
  the field. URLs embedded in free text are found by `redact_str` and
  reduced the same way. Shared tests check each transport's final serialized
  bytes with credentials in userinfo, short and long path segments, query
  names and values, fragments, and embedded text.
- Event transports: HTTP (all), Unix socket (Rust/Go/Python), Service Binding
  (TS). Every network transport requires an explicit endpoint; the current TS
  default pointing at an internal URL is removed. The Service Binding
  transport takes the binding plus an explicit receiver path (default
  `/api/events`) and builds the request URL on the reserved host
  `https://clio.invalid`, sent only through the binding; release notes
  describe the constructor change.
- D1 rotate helper (TS).
- Storage writer: Rust only (`clio-fs`). Go, Python, and Node use the
  **ingest client** (storage §10; best-effort delivery). **Version check:** before 1.0 the client
  requires the child's version to equal its own release version exactly;
  any mismatch fails before the first batch (`ingest_version_mismatch`).
- **Metric instruments are best-effort in every SDK** (data model §6.2):
  measurements live in memory until their interval frame commits; a crash
  loses them and the loss is reported as `unknown` coverage. Sinks: the Rust
  meter writes interval frames through the embedded owner of its own emitter
  stream; Go, Python, and Node meters send one ingest batch per interval
  marked `metric_interval`; the portable TypeScript entry (Workers) has no
  meter. Round trips (meter → owner → `clio metrics`), including owner crash
  and recovery, are acceptance tests.
- Span helper: accepts levels `off` (default; spans are counted, no summary is
  written) and `summary`; `sampled`/`full` are rejected at configuration
  load. Both accepted levels are tested.

### 2.1 Retiring the Go `AppendWriter`

`OpenAppendWriter` writes the v1 shared `active.jsonl` without locks and is
removed in 0.2.0 (pre-1.0 breaking change, called out in Highlights).
Upgrade path, documented in `docs/install.md` and the release notes:

1. disable every v1 `clio maintain` timer and wait for running maintenance
   jobs to finish (so no rotation can rename the file under the writer);
   then stop the application gracefully. The 0.1.x patch release that ships
   alongside 0.2.0 makes `AppendWriter.Close` return flush errors and verify
   that its open file is still the directory's `active.jsonl` (same inode);
   the operator proceeds only after a clean close. Existing `.rotating-*`
   files are left in place and remain visible as `partial` coverage through
   the legacy source;
2. switch the application to the Go ingest client targeting a **new** v2
   stream directory and restart;
3. configure the old directory and the new stream as one composite source
   (storage §11) until the old data expires, then delete the old
   directory.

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
validated on the **raw JSON token** with exact arbitrary-precision
comparison in every SDK, before binding to typed fields; integral exponent
forms such as `1e2` are accepted where the schema type is `integer`. Public
SDK types for such fields are lossless (Rust/Go: a decimal-string-backed
integer type; TypeScript: `bigint`). Shared fixtures cover values above
`u64`, `2^53 ± 1`, and exponent forms.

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

### 6.0 Threat model

Clio is maintained by a single owner. The pipeline defends against:
accidental mistakes (wrong commit, missing platform, partial publication,
nondeterministic packaging), corruption or substitution of release **assets
and registry contents** by parties without repository admin rights, and
registry-side inconsistencies (yanked files, missing provenance). The owner's
GitHub account, the repository's protected `main`, and GitHub Actions are
trusted. A malicious repository administrator is **out of scope**; nobody
else has write access to releases, tags, or environments. Accounts are
protected by hardware-key 2FA.

### 6.1 Trust anchors

- **Release matrix** `packaging/release-matrix.json` (checked in, reviewed
  like code): every expected artifact by registry, normalized package name,
  platform, filename pattern, and for native packages the member path of the
  `clio` binary inside it; plus the GitHub-only archives and their checksum
  sidecars.
- **Release record** `packaging/releases/X.Y.Z.json`, committed to protected
  `main` (commit `M`) after artifacts are accepted. It names the build commit
  `C` and lists every artifact with **typed digests**: `sha256` for files
  (crate, wheel, archive, npm tarball), `sri_sha512` for npm `integrity`,
  `go_h1` and `go_mod_h1` for the Go module (from the canonical module zip of
  `golang.org/x/mod/zip.CreateFromVCS` at `C` and from `go.mod`), a single
  accepted `binary_sha256` **per target triple**, and for each native
  artifact the member path that must contain exactly that binary. Native
  acceptance also hashes the binary actually executed by each installed
  launcher.
- **Approval.** A single maintainer cannot approve their own pull request, so
  the release script triggers `release-record.yml`, which commits the record
  (naming `C` and its tree hash) on a new branch and opens the pull request
  **as `github-actions[bot]`**. The owner reviews and approves it; branch
  protection requires one approval of the **current head SHA** (stale
  approvals dismissed). `M` is the first-parent merge commit of that pull
  request on `main`. The release script verifies through the API that the
  approved head SHA's tree is the one merged, and that the record's tree hash
  equals `C`'s tree; the pull request description is display text only.
- **Tags.** The release script, run by the owner, creates annotated tags
  `vX.Y.Z` and `go/vX.Y.Z` at `C`, both carrying the same `C`, `M`, and the
  SHA-256 of the record and matrix at `M`. It refuses unless the approval
  checks pass, the record names `C`, and the record's file set equals the
  matrix. One ruleset restricts creation of `v*` and `go/v*` to the
  owner; a second ruleset, with no bypass actors, forbids updates and
  deletions of both patterns.
- Every publish job reads `C` and `M` from the tag, requires both tags'
  **peeled targets** to equal `C` and their messages to carry identical
  values, loads record and matrix **at `M`** and checks their
  hashes against the tag message.

### 6.2 Steps

1. **Changelog and notes.** A dated `CHANGELOG.md` section with Highlights,
   change sections, and Known limitations; `scripts/render-release-notes`
   renders the GitHub Release body and fails on missing headings.
2. **Name check before anything public:** every normalized name in the matrix
   is either owned by the project account or unregistered (section 6.3);
   otherwise the release stops.
3. **Builders** at commit `C`. Linux artifacts in pinned Nix environments
   (x86_64 native; aarch64 via the Nix cross toolchain); the macOS artifact on
   the release Mac over SSH from `git archive C`. Every binary passes a
   launch-and-ingest smoke test on a matching host (Linux ≥ 4.19, macOS ≥ 11,
   allowlisted filesystem), and `clio version --json` must report the
   expected version and target triple.
4. **Local verification** (authoritative): all gates, every artifact
   installed by its acceptance test, hygiene checks, packaging determinism
   (Cargo, npm, Python SDK packaged twice and compared).
5. **Cargo staging.** Every internal dependency declares `path` **and** an
   exact lockstep `version = "=X.Y.Z"` (checked by CI). `cargo package
   --workspace --locked` at a clean checkout of `C` with the pinned
   toolchain packages against the local overlay of unpublished workspace
   crates; the extracted packages are built and tested outside the checkout,
   and their normalized manifests must resolve internal crates by version
   only.
6. **Release record** committed to `main` (6.1); **tags** created (6.1).
7. **GitHub Release**: the release script uploads artifacts and sidecars to a
   draft, **downloads and verifies every draft asset's bytes and the exact
   asset set** against the record and matrix, and only then publishes it
   (GitHub immutable releases enabled). Each publish job first re-verifies
   the complete immutable asset set **before** requesting any registry
   credential.
8. **Publish workflows** `publish-cargo.yml`, `publish-npm.yml`,
   `publish-pypi.yml`, and `verify-go.yml` (OIDC where applicable;
   environment `release` with required reviewers; one concurrency group per
   registry), triggered by the published release. Each job checks out `C`,
   pins record and matrix as above, downloads only its artifacts, verifies
   their typed digests, and:
   - **Cargo:** uploads the **verified `.crate` bytes themselves**, in
     dependency order, through the crates.io publish API (the same
     `PUT /api/v1/crates/new` request Cargo sends, with metadata generated
     from the verified archive's `Cargo.toml`), using the short-lived token
     from `rust-lang/crates-io-auth-action`; waits for each crate in the index
     and compares its `cksum` with the record. `cargo publish` is not used, so
     nothing is repackaged.
   - **npm:** `clio-core` and the launcher are rebuilt and compared with the
     record; each platform tarball must contain the recorded
     target `binary_sha256`. Pinned OIDC-capable npm; platform packages first; all
     with `--provenance`, matching `repository` metadata, and dist-tag
     `next`.
   - **PyPI:** `clio-sdk` is rebuilt with `SOURCE_DATE_EPOCH` and compared;
     each `clio-cli` wheel must contain the recorded target `binary_sha256`;
     `uv publish --trusted-publishing always`.
   - **Go:** with an empty module cache and `GOPROXY=https://proxy.golang.org`
     (no `direct` fallback), `go mod download -json
     github.com/dravengarden/clio/go@vX.Y.Z` must return `Sum == go_h1` and
     `GoModSum == go_mod_h1`; a clean consumer module imports
     `…/go/clio`. For major `N ≥ 2` the module path is `…/go/vN`, imports
     `…/go/vN/clio`, tags `go/vN.X.Y`.
9. **Per-file idempotence and set equality.** Each registry job enumerates the
   registry's actual files for the version independently (crates.io index
   `cksum` and yank state; npm `dist.integrity` per package version; PyPI JSON
   API file list with digests and `yanked`), uploads only missing recorded
   files, fails on a digest mismatch, any unexpected extra file, or any yanked
   file, and polls until the actual set equals the recorded set.
   **npm provenance** is verified per exact package version: the attestation
   subject digest must equal the recorded tarball digest and the signer claims
   must name this repository, `publish-npm.yml`, the tag `vX.Y.Z`, and commit
   `C`.
10. **Retries** re-run the same workflow for the same release; a later
    successful attempt of a workflow supersedes its earlier failed attempts.
11. **Completion gate** `release-complete.yml` (environment `release`, global
    concurrency group `release-complete` so promotions are serialized):
    - each of the four required workflows ends with `actions/attest`
      producing a **result attestation** whose **subject is the record
      digest** and whose predicate names the release ID, both tag object ids,
      `C`, `M`, its run id and attempt. For each workflow identity the gate
      selects the **latest attempt** of the run triggered by this release,
      requires the Actions API to report that attempt `completed` with
      `conclusion: success`, and requires a verified attestation from exactly
      that run id and attempt (signer claims: this repository, that workflow
      file, the tag ref). An attestation alone never counts as success;
    - every asset of the published immutable GitHub Release and every
      registry's file set are re-verified against the record (steps 7, 9);
    - exact-version smoke tests from empty directories on every supported
      platform, using installed executable paths (never a `clio` already on
      `PATH`): `cargo install`, `npm install @dravengarden/clio@X.Y.Z`,
      `pip install clio-cli==X.Y.Z clio-sdk==X.Y.Z`, and the Go import;
    - then npm promotion with a package-scoped granular token stored only in
      the `release` environment (exercised during bootstrap): under the
      concurrency lock it re-reads `latest`; it sets `latest` to the verified
      `package@X.Y.Z` (not to whatever `next` points at) only if `latest` is
      missing or semver-lower; it is idempotent for partial promotions;
    - finally it publishes a **completion attestation** (same mechanism,
      signer `release-complete.yml`) naming the release ID, tag objects, and
      `M`. The Pages workflow advances the website's current release only
      after verifying that attestation's signer and subject; release notes
      merely display the result.

### 6.3 First publication

Trusted publishing on crates.io and npm requires an existing package, so the
first version is bootstrapped once, after the name check (6.2 step 2) and
before tagging finishes publication elsewhere:

- **crates.io:** the first upload of each new crate runs in the protected
  `publish-cargo.yml` job, after the same tag, record, and immutable-asset
  verification as every release, with a short-lived token (scoped to
  publishing new crates) stored only in the `release` environment; it uploads
  the verified `.crate` bytes in dependency order, verifies the index `cksum`,
  then the owner configures the trusted publisher and revokes the token.
- **npm:** the first publish runs in the protected `publish-npm.yml` job with
  a short-lived granular token stored only in the `release` environment,
  using the verified tarballs, `--provenance`, `--access public`, and
  `--tag next`; trusted publishers are then configured, and the separate
  promotion token (6.2 step 11) is created and tested once.
- **PyPI:** pending publishers for `clio-sdk` and `clio-cli` are registered
  before the first release.

The bootstrap upload is the claim of a new name. If any upload finds the name
taken despite the check, every registry job stops, and the runbook's
partial-release procedure applies: no promotion, no verification check run,
the GitHub Release is marked as failed in its notes, and the next release uses
a new version after renaming the affected package.

## 7. Capability matrix

Release notes and the website state supported contract versions, trace
levels, metric types, platforms, and SDK features per version. 0.2.0:
record-v2, metric-v1 (generated delta sum/gauge/exp_histogram),
span-summary-v1, trace levels `off`/`summary`, OTLP logs ingest, best-effort
SDK meters, idempotent (replace-on-recompute) `agg --emit-metrics`,
best-effort ingest delivery.
