# Clio v2 SDKs, packaging, repository standard, and release

Status: **Draft, revision 9** (after release review rounds 1–8). Part of the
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
build and features are additive, bundling is an **opt-in** feature
`bundled-sqlite` (off by default in `clio-fs` and `clio-sources`, enabled only
by the `clio-cli` release build); the docs state the supported
`rusqlite`/`libsqlite3-sys` line, and CI builds an external crate that embeds
`clio-fs` with its own `rusqlite` on that line, with and without bundling.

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
allowlisted filesystem; **reading a live stream** requires the same host as
the owner, the store uid, and an allowlisted local filesystem; reading
**exported** streams and legacy v1 directories works on any supported POSIX
kernel (storage §2.1). These are published as three separate requirements
and tested separately on the oldest manylinux target. Both floors are published, and every owner probes on open and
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
  depth are replaced; every string passes `redact_str`. `id` must match
  `^[A-Za-z0-9._:-]{8,128}$` (header-safe, so the `Idempotency-Key` is an
  injective copy of it); `episode_key` must be printable ASCII without
  control characters (≤ 256), so the shared fixture
  `monitor:node-a:disk-used:/var/lib/data` stays valid. Others are rejected
  (`unsafe_identifier`). **Identifiers are never redacted**: if `id` or `episode_key` would be changed by redaction,
  the event is rejected (`unsafe_identifier`), so two events can never
  collapse onto one idempotency key. The sanitized event is the only input to
  serialization, the idempotency header, and local projection. Input is
  bounded **before** any processing: raw serialized input ≤ 1 MiB, each number
  token ≤ 64 bytes, depth ≤ 16, ≤ 4 096 nodes, each string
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
  template in `url_path_templates` (e.g. `/runs/{int}`); **query pairs are
  always removed** (no allowlist in v2.0). An unparsable value in a URL field
  drops the field. In free text, **every occurrence** of `scheme://` — at any
  position, including inside Markdown links, parentheses, quotes, and
  `key=value` pairs — starts a URL run that extends to the next whitespace or
  one of `)]>"'`; the run is reduced the same way or, if it does not parse
  (including any userinfo `@` form), replaced entirely by `[URL]`. Fixtures
  cover Markdown links and `url=https://…?code=…`. Shared tests check each transport's final serialized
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
  marked `metric_interval` (≤ 9 000 points per interval, within the ingest
  frame limit; larger intervals must use `clio agg --emit-metrics`, which
  writes in-process). A meter registers its session with the owner
  (`meter_start`, committed) before its first interval, so a crash before any
  interval is reported as `unknown` for that session. The portable TypeScript
  entry (Workers) has no meter. Round trips (meter → owner → `clio metrics`), including owner crash
  and recovery, are acceptance tests.
- Span helper: accepts levels `off` (default; spans are counted, no summary is
  written) and `summary`; `sampled`/`full` are rejected at configuration
  load. Both accepted levels are tested.

### 2.1 Retiring the Go `AppendWriter`

`OpenAppendWriter` writes the v1 shared `active.jsonl` without locks and is
removed in 0.2.0 (pre-1.0 breaking change, called out in Highlights).
Upgrade path, documented in `docs/install.md` and the release notes:

1. disable every v1 `clio maintain` timer and wait for running maintenance
   jobs to finish (so no rotation can rename the file under the writer).
   For a writer still running the **0.1** binary, first run
   `clio legacy check --live <pid>`: on Linux it compares the writer's open
   `active.jsonl` descriptor (`/proc/<pid>/fd`) with the directory entry and,
   if the open inode was already unlinked by an earlier rotation, copies its
   contents from `/proc/<pid>/fd/<n>` into the directory as a recoverable
   staging file before the process is stopped. Then stop the application
   gracefully. The 0.1.x patch release that ships
   alongside 0.2.0 makes `AppendWriter.Close` return flush errors and verify
   that its open file is still the directory's `active.jsonl` (same inode);
   the operator proceeds only after a clean close. Existing `.rotating-*`
   files are left in place and remain visible as `partial` coverage through
   the legacy source;
2. switch the application to the Go ingest client targeting a **new** v2
   stream directory and restart;
3. configure the old directory and the new stream as one composite source
   (storage §11, query §6); after the old data expires, delete the old
   directory only when `clio legacy check` reports nothing unresolved (or
   after `clio legacy export`/acknowledgement of each reported entry).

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
  approved head SHA's tree is the one merged, that the record's tree hash
  equals `C`'s tree, that `packaging/release-matrix.json` at `M` is
  **byte-identical** to the matrix at `C` (the matrix is reviewed with the
  source, never changed by a record PR), and that **`C` is on `main`'s
  first-parent history**
  (so `C` itself passed protected-branch review). The pull request
  description is display text only.
- **Bot pull request setup.** The repository enables "Allow GitHub Actions
  to create and approve pull requests" (approval stays with the owner by
  branch protection), and `release-record.yml` dispatches the required check
  workflows on the bot's branch itself (`workflow_dispatch` with the head
  SHA), because events from `GITHUB_TOKEN` do not trigger them.
- **Tags.** The release script, run by the owner, creates the annotated tag
  `vX.Y.Z` at `C`, carrying `C`, `M`, and the SHA-256 of the record and
  matrix at `M`; it refuses unless the approval checks pass, the record names
  `C`, and the record's file set equals the matrix. The completion reconciler
  later creates `go/vX.Y.Z` at `C` with the same message (step 11). Rulesets
  authorize actors, not workflow files, so workflows that create tags,
  publish the Release, or dispatch other workflows authenticate as the
  dedicated GitHub App `clio-release` (private key only in the `release`
  environment). One ruleset restricts creation of `v*` and `go/v*` to the
  owner and that App; a second ruleset, with no bypass actors, forbids
  updates and deletions of both patterns.
- Every job reads `C` and `M` from the tag, requires the **peeled target** to
  equal `C` (and, once it exists, `go/vX.Y.Z` to carry identical values),
  loads record and matrix **at `M`**, and checks their hashes against the tag
  message.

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
6. **Release record** committed to `main` (6.1). Before approval, the script
   checks every artifact's **embedded identity** against the record: npm
   `package.json` name/version and `repository` (must name this repository,
   as npm provenance requires), wheel `METADATA` name/version and tags,
   `.crate` `Cargo.toml` name/version and normalized dependency/feature
   tables, archive and binary `clio version --json`. **Tag** `vX.Y.Z` is
   created (6.1); `go/vX.Y.Z` is created only at step 11.
7. **Draft GitHub Release**: the release script uploads artifacts and
   sidecars to a **draft**, downloads and verifies every draft asset's bytes
   and the exact asset set against the record and matrix, and leaves it a
   draft. Because an immutable release cannot change its prerelease/latest
   state after publication, the release is **published only once, at the end
   of step 11**, directly as latest.
   **Pre-publication smoke tests** run before any registry write: the exact
   verified files are installed from a local registry/index (Verdaccio, a
   local PyPI index, an extracted crate source) on every supported platform.
8. **Publish workflows** `publish-cargo.yml`, `publish-npm.yml`,
   `publish-pypi.yml` (started by the release script via `workflow_dispatch`
   with the draft release id, as the `clio-release` App; environment
   `release` with required reviewers; one concurrency group per registry,
   never cancelling in-progress runs). Each workflow has **separate jobs** so
   credentials never coexist with untrusted execution:
   - `verify` (no `id-token`, no secrets): checks out `C`, pins record and
     matrix, downloads only its artifacts from the draft, re-verifies the
     asset set and typed digests, re-checks embedded identities, reproduces what is
     reproducible (Cargo `cargo package`, pure-JS npm packages, the Python
     SDK), and checks each native member against the target
     `binary_sha256`; uploads the verified files as a job artifact with
     their digests.
   - `publish` (`id-token: write` or the environment token; runs **no**
     project code and installs nothing): **independently** loads the record
     from `M` (never from `verify`'s output) and requires every file received
     from `verify` to hash to the recorded digest, then confirms **ownership** of each name through the registry API
     (crates.io owners, npm maintainers, PyPI roles must be the project
     account; a name owned by anyone else stops the workflow even if the
     bytes match), then uploads only missing files — Cargo through the
     crates.io publish API in dependency order (its separately sent
     dependency/feature metadata is generated from the verified `.crate` and
     compared with the index entry afterwards), npm with `--provenance` and
     dist-tag `next`, PyPI with `uv publish --trusted-publishing always`.
     After step 9's set equality holds, the job's final step emits the
     **result attestation** (`actions/attest`; subject = record digest;
     predicate names the draft release id, tag object, `C`, `M`, run id and
     attempt).
   - Smoke tests that install and run published code run in a separate job
     without any credentials (step 11).
9. **Per-file idempotence and set equality.** Each `publish` job enumerates
   the registry's actual files for the version (crates.io index `cksum`,
   dependency/feature metadata, and yank state; npm `dist.integrity` per
   package version; PyPI file list with digests and `yanked`), uploads only
   missing recorded files, fails on any digest or metadata mismatch, any
   unexpected extra file, or any yanked file, and polls until the actual set
   equals the record. **Downloaded bytes are hashed too**: the job fetches
   each file from the registry's public download endpoint and compares its
   SHA-256 with the record, so metadata cannot mask different content. npm
   provenance is verified per exact package version (subject digest equals
   the recorded tarball; signer claims name this repository,
   `publish-npm.yml`, the tag, and `C`).
10. **Retries** re-run the same workflow for the same release; a later
    successful attempt of a workflow supersedes earlier failed attempts.
11. **Completion** `release-complete.yml` is an idempotent **reconciler**
    triggered by `workflow_run` of each publish workflow and by a schedule
    (every 15 minutes until the release is complete or marked failed);
    concurrency group `release-complete` without cancellation. Under that
    lock it:
    - selects, per required workflow, the latest attempt of the run triggered
      by this release, requires the Actions API to report it `completed`
      with `conclusion: success`, and requires a verified result attestation
      (subject = record digest; predicate names the release ID, tag object,
      `C`, `M`, run id and attempt) from exactly that run and attempt;
    - re-verifies the draft's assets and every registry's downloaded bytes
      and **yank state** against the record;
    - runs exact-version smoke tests from empty directories on every
      supported platform in **credential-less jobs**: for npm and PyPI the
      executable actually invoked must hash to the target `binary_sha256`;
      `cargo install clio-cli --version X.Y.Z` builds from source for the
      host, so it is checked by successful build, `clio version --json`
      (version and source commit `C`), and an ingest/query smoke run — not by
      binary digest;
    - creates `go/vX.Y.Z` at `C` and verifies the Go proxy `Sum`/`GoModSum`
      (empty cache, no `direct` fallback) and a clean import — Go becomes
      discoverable only after every other registry is verified;
    - **re-checks** the selected run ids, attempts, conclusions, and yank
      states, then, in a separate job holding only the npm promotion token
      and running no project code, sets `latest` to the verified
      `package@X.Y.Z` only if `latest` is missing or semver-lower
      (idempotent);
    - publishes the draft GitHub Release (as the `clio-release` App) as
      latest, publishes a completion attestation (subject = record digest,
      signer `release-complete.yml`), and dispatches the Pages workflow.
    **Failure after registry writes** (a later name conflict or smoke
    failure): the reconciler stops; the runbook's rollback yanks the version
    on crates.io and PyPI, deprecates it on npm (never promoted from `next`),
    leaves the GitHub Release a draft annotated as failed, and the next
    release uses a new version.
12. **Pages** (dispatched by step 11, and on a daily schedule as a safety
    net) deploys in a concurrency group without cancellation; inside it,
    it resolves the **highest** release version with a verified completion
    attestation and deploys that version's docs and schemas, so an older run
    can never overwrite a newer site.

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
