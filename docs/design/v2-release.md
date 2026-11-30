# Clio v2 SDKs, packaging, repository standard, and release

Status: **Draft**. Part of the [v2 design](v2-overview.md). The release
pipeline deliberately reuses the heimdall repository's proven scheme.

## 1. Packages

One lockstep version for every package.

| Ecosystem | SDK | CLI distribution |
|---|---|---|
| crates.io | `clio-core`, `clio-otlp`, `clio-fs`, `clio-sources`, `clio-transport` | `clio-cli` (`cargo install clio-cli`, binary `clio`) |
| npm | `@dravengarden/clio-core` (built ESM + `.d.ts`, zero deps; Workers, Node 22+, Bun) and subpath `@dravengarden/clio-core/node` (Node-only ingest client) | `@dravengarden/clio` (native binary through per-platform optional dependencies) |
| PyPI | `clio-sdk` (import `clio_sdk`, pure Python ≥ 3.10, zero deps) | `clio-cli` (platform wheels carrying the binary) |
| Go | module `github.com/dravengarden/clio/go`, package `github.com/dravengarden/clio/go/clio` (stdlib only) | GitHub Release archives |

The native CLI is always a separate package; SDK installs stay portable.
CLI targets: `x86_64-unknown-linux-musl`, `aarch64-unknown-linux-musl`,
`aarch64-apple-darwin`. On other platforms the ingest client fails with a
clear `clio_binary_unavailable` error.

## 2. SDK surface

All languages unless noted:

- Types and validators for `record-v2`, `metric-v1`, `span-summary-v1`,
  `event-v1`, `verdict-v1`, `evidence-ref-v1`; the typed value codec and
  lossless line parser (data model §3).
- Redaction, `sanitize_event`, `EpisodeBudget`, the 4 KiB payload guard.
- Event transports: HTTP (all), Unix socket (Rust/Go/Python), Service
  Binding (TS). **Every network transport requires an explicit endpoint**;
  the current TS default pointing at an internal URL is removed. The Service
  Binding adapter accepts only a binding object.
- D1 rotate helper (TS).
- Storage writer: Rust only (`clio-fs`, storage doc). Go, Python, and Node
  use the **ingest client** (storage §9): spawn `clio ingest`, handshake,
  self-describing batches, `best_effort`/`at_least_once` delivery.
- Metric instruments (counter, up-down counter, gauge, exponential
  histogram): exactly-once in Rust when the program owns an emitter stream;
  best-effort in other SDKs (data model §6.2).
- Span helper producing `span-summary-v1` when the level is `summary`;
  other levels are rejected at configuration load.

## 3. Parity and conformance

`contracts/fixtures/` holds valid and invalid documents for every contract,
v1→v2 mappings, typed-value edge cases, the event projection, OTLP/JSON logs
wire vectors (generated from pinned upstream protos by an independent
implementation), exponential-histogram vectors (zero and negative buckets,
absent `sum`/`min`/`max`, downscaling, merge, quantile bounds), and interval
boundary vectors. Every SDK's test suite runs all of them.

## 4. Repository standard

Modelled on heimdall:

- Root: `README.md`, `AGENTS.md`, `CHANGELOG.md` (curated; mandatory
  Highlights and Known limitations), `CONTRIBUTING.md`, `SECURITY.md`,
  `ROADMAP.md`, `LICENSE` (MIT).
- `docs/`: `INDEX.md`, `product-contract.md` (normative), `architecture.md`,
  `storage.md`, `otel-mapping.md`, `query-language.md`, `install.md`,
  `releasing.md`, `runbook.md`, `cloudflare-guide.md`, and `design/`.
- `skills/clio/`: the canonical agent skill.
- `.github/`: issue/PR templates, Dependabot, `ci.yml` (all language gates,
  `cargo deny`, `actionlint`, `shellcheck`), `docs-pages.yml`,
  `publish-{cargo,npm,pypi}.yml`; actions pinned by SHA.
- `packaging/` and `tests/{package,npm,pypi,cargo,go,site}/`: acceptance
  scripts that install each final artifact (including built JS and `.d.ts`
  from the npm tarball) and scan it for private strings and build paths.

## 5. Website

Static `site/` on GitHub Pages (`https://dravengarden.github.io/clio/`), no
build step, structured like heimdall's: hero ("OTel-native, local-first
logs, metrics, and traces"), the L0–L3 cost tiers as the central visual,
per-ecosystem quick start tabs, CLI showcase, zero-SPOF source diagram, the
release capability matrix, docs pages, and JSON Schemas under `/schemas/`. A
new Clio mark is offered to the owner as several HTML-rendered options before
adoption.

## 6. Release pipeline (heimdall scheme)

1. **Changelog and notes.** `CHANGELOG.md` gets a dated section with
   Highlights, change sections, and Known limitations;
   `scripts/render-release-notes` renders the GitHub Release body and fails
   on missing headings.
2. **Local build and verification** is authoritative: all gates, every
   artifact built and installed by its acceptance test, artifact hygiene
   checks. Each artifact gets a `.sha256`.
3. **Expected artifact list.** `packaging/expected-artifacts.txt` (in the
   tagged commit) lists every file per registry and platform. The release
   script refuses to publish a release whose assets differ from the list.
4. **GitHub Release** from an immutable `vX.Y.Z` tag with the artifacts and
   checksums.
5. **Publish workflows** (trusted publishing / OIDC, environment `release`
   with required reviewers), triggered by the published release. Each job
   checks out the tag, downloads only its registry's artifacts, verifies
   checksums, and **reproduces** what it can before publishing:
   - Cargo: `cargo package --locked --no-verify` at the tag must be
     byte-identical (`cmp`) to the released `.crate`; then
     `cargo publish --locked --no-verify`, in dependency order
     (`clio-core` → `clio-otlp` → `clio-fs` → `clio-sources` →
     `clio-transport` → `clio-cli`). Internal dependencies declare
     `version = "=X.Y.Z"` alongside `path`.
   - npm: platform packages first, then `@dravengarden/clio` and
     `@dravengarden/clio-core`, each with provenance.
   - PyPI: wheels via `uv publish --trusted-publishing always`.
6. **Per-file idempotence.** Before uploading, each job lists what the
   registry already has for the version and compares the **complete** file
   set with the expected list: missing files are uploaded; a file with a
   different digest, or any unexpected extra file, fails the job loudly.
   Success requires the registry's full set to equal the expected set.
7. **Go.** The release script creates `vX.Y.Z` and `go/vX.Y.Z` on the same
   commit; a clean consumer module runs
   `go get github.com/dravengarden/clio/go@vX.Y.Z` and imports
   `github.com/dravengarden/clio/go/clio`. Major versions ≥ 2 move the module
   path to `…/go/v2`.
8. **Post-publish checks:** `cargo install clio-cli --version X.Y.Z`, `npm
   install`, and `pip install` from an empty directory, then `clio --version`
   and an SDK import.

Before the first release: confirm ownership (or claim) every normalized
name — crates `clio-core`, `clio-otlp`, `clio-fs`, `clio-sources`,
`clio-transport`, `clio-cli`; npm scope `@dravengarden` and its packages;
PyPI `clio-sdk`, `clio-cli` — and configure each registry's trusted
publisher, recording the owner and first-publish procedure in
`docs/releasing.md`. Signed release manifests are deferred (overview).

## 7. Capability matrix

Release notes and the website state the supported contract versions, trace
levels, metric types, platforms, and SDK features for each version. 0.2.0:
record-v2, metric-v1 (generated delta sum/gauge/exp_histogram),
span-summary-v1, trace levels `off`/`summary`, OTLP logs ingest.
