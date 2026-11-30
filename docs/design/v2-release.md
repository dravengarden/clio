# Clio v2 SDKs, packaging, repository standard, and release

Status: **Draft, revision 10** (simplified: the heimdall release scheme plus
a few Clio-specific checks). Part of the [v2 design](v2-overview.md).

## 1. Packages

One lockstep version for every package.

| Ecosystem | SDK | CLI |
|---|---|---|
| crates.io | `clio-core`, `clio-otlp`, `clio-fs`, `clio-sources`, `clio-transport` | `clio-cli` (`cargo install clio-cli`) |
| npm | `@dravengarden/clio-core` (entry `.` for Workers/Node/Bun; entry `./node` with the ingest client) | `@dravengarden/clio` launcher + per-platform packages |
| PyPI | `clio-sdk` (pure Python ≥ 3.10) | `clio-cli` (platform wheels with the binary) |
| Go | `github.com/dravengarden/clio/go`, package `…/go/clio` | GitHub Release archives |

- CLI targets: `x86_64-unknown-linux-musl`, `aarch64-unknown-linux-musl`,
  `aarch64-apple-darwin`.
- `clio-fs` uses `rusqlite`; bundling SQLite is the opt-in feature
  `bundled-sqlite`, enabled by the CLI build. Other SDKs have no runtime
  dependencies.
- npm: TypeScript is compiled to `dist/` with `.d.ts`; the launcher finds the
  platform binary or prints how to install it. PyPI CLI wheels are tagged
  `manylinux`/`musllinux`/`macosx` and contain the same static binary.

## 2. SDK surface

- Types and validators for `record-v2`, `metric-v1`, `span-summary-v1`,
  `event-v1`, `verdict-v1`, `evidence-ref-v1`; the value codec of data model
  §3.
- Redaction and `sanitize_event`: values under secret-looking keys
  (`token|secret|password|passwd|api_?key|authorization`) are replaced at any
  depth; strings pass `redact_str`; URLs keep only scheme and host (userinfo,
  path, query, and fragment are dropped unless a path matches a configured
  template); the final payload is capped at 4 KiB. Input size and depth are
  bounded.
- `EpisodeBudget`; event transports (HTTP for all, Unix socket for
  Rust/Go/Python, Service Binding for TS) — every network transport requires
  an explicit endpoint (the current TS default pointing at an internal URL is
  removed).
- Storage: Rust embeds `clio-fs`; Go, Python, and Node use the ingest client
  (storage §8), which checks the CLI version before starting.
- Best-effort metric instruments and a span helper (`off`/`summary`).
- Shared fixtures in `contracts/fixtures/` run in every SDK's tests; engine
  fixtures (storage, OTLP decoding, query) run against the Rust crates and
  the CLI. Python joins `just check`.

### 2.1 Go `AppendWriter`

`OpenAppendWriter` (v1 shared `active.jsonl`) is removed in 0.2.0, called out
in the release notes. Upgrade: stop the v1 maintenance timer, stop the
application, switch it to the Go ingest client with a new v2 stream, and keep
the old directory as a read-only source until its data expires.

## 3. Repository standard

Modelled on heimdall: `README.md`, `AGENTS.md`, `CHANGELOG.md` (curated, with
Highlights and Known limitations), `CONTRIBUTING.md`, `SECURITY.md`,
`ROADMAP.md`, `LICENSE` (MIT); `docs/` with `INDEX.md`,
`product-contract.md`, `architecture.md`, `storage.md`, `otel-mapping.md`,
`query-language.md`, `install.md`, `releasing.md`, `runbook.md`,
`cloudflare-guide.md`, `design/`; `skills/clio/`; `.github/` with templates,
Dependabot, `ci.yml` (all language gates, `cargo deny`, `actionlint`,
`shellcheck`), `docs-pages.yml`, and `publish-{cargo,npm,pypi}.yml` with
actions pinned by SHA; `packaging/` and `tests/` acceptance scripts that
install every final artifact and scan the tree and artifacts for private
strings (the internal URL in `ts/test/core.test.ts` is replaced).

## 4. Website

Static `site/` on GitHub Pages (`https://dravengarden.github.io/clio/`), no
build step, structured like heimdall's: hero, L0–L3 cost tiers, quick start
per ecosystem, CLI showcase, zero-SPOF source diagram, capability matrix,
docs, and schemas (project-relative links). A new Clio mark is offered to the
owner as several HTML-rendered options before adoption.

## 5. Release pipeline (heimdall scheme)

1. Curated `CHANGELOG.md` section; `scripts/render-release-notes` builds the
   release body.
2. Local build and verification are authoritative: all gates pass; Linux
   artifacts are built in pinned Nix environments, the macOS artifact on the
   release Mac; each artifact is installed by its acceptance test and checked
   for version, target, and private strings; each gets a `.sha256`.
3. `packaging/release-matrix.json` lists every expected artifact; the release
   script refuses to publish if the built set differs.
4. Tag `vX.Y.Z` and `go/vX.Y.Z` on the same commit; publish the GitHub Release
   with artifacts and checksums.
5. Publish workflows (trusted publishing/OIDC, environment `release`) check
   out the tag, download their artifacts, verify the checksums, reproduce the
   `.crate` with `cargo package` and compare it, then publish:
   crates in dependency order (internal dependencies declare `path` and an
   exact `version`), npm platform packages before the launcher, PyPI wheels
   with `uv publish`. A job that finds the version already published with the
   same files succeeds; with different files it fails.
6. Post-publish smoke tests install each package by exact version in a clean
   environment and run `clio --version`; a clean Go module imports the
   package.
7. Before the first release, the owner claims every package name with a
   first manual upload where the registry requires it (crates.io, npm) and
   registers PyPI pending publishers, then configures trusted publishing.

## 6. Capability matrix (0.2.0)

record-v2, metric-v1 (computed delta sum/gauge/exp_histogram, idempotent),
span-summary-v1, trace levels `off`/`summary`, OTLP logs ingest, best-effort
ingest and SDK meters; Linux and macOS (Apple silicon) for the CLI.
