---
description: Records the historical distribution, packaging, and release design.
---

# Vela SDKs, packaging, repository standard, and release

Status: **Draft, revision 10** (simplified: the heimdall release scheme plus
a few Vela-specific checks). Part of the [design](overview.md).

## 1. Packages

One lockstep version for every package.

| Ecosystem | SDK | CLI |
|---|---|---|
| crates.io | `vela-observability-core`, `vela-observability-otlp`, `vela-observability-fs`, `vela-observability-sources`, `vela-transport` | `vela-observability` (`cargo install vela-observability`) |
| npm | `vela-observability-core` (entry `.` for Workers/Node/Bun; entry `./node` with the `Sink`) | `vela-observability` launcher + per-platform packages |
| PyPI | `vela-sdk` (pure Python ≥ 3.10) | `vela-observability` (platform wheels with the binary; `vela-observability` is taken on PyPI) |
| Go | `github.com/dravengarden/vela/go`, package `…/go/vela` | GitHub Release archives |

- CLI targets: `x86_64-unknown-linux-musl`, `aarch64-unknown-linux-musl`,
  `aarch64-apple-darwin`.
- `vela-observability-fs` depends only on `zstd` (as 0.1 does); the other SDKs have no
  runtime dependencies.
- npm: TypeScript is compiled to `dist/` with `.d.ts`; the launcher finds the
  platform binary or prints how to install it. PyPI CLI wheels are tagged
  `manylinux`/`musllinux`/`macosx` and contain the same static binary.

## 2. SDK surface

- **Logging (AI-first).** One explicit, typed shape in every language, with
  no global logger and no alternative styles:

  | | Open | Logger | Attributes | Typed event |
  |---|---|---|---|---|
  | Rust | `AsyncLogWriter::open(dir, None, &WriterOptions::default())?` | `writer.logger(Resource::service("api").attr("host.name", "node-1"))` | `&[Attr::str(..), Attr::int(..)]` (`AttrValue` enum) | `impl vela_core::LogEvent` (`NAME`, `SEVERITY`, `attrs()`); `log.event(&e)` |
  | Go | `vela.Open(vela.SinkOptions{Stream: dir})` | `sink.Logger(vela.Resource{Service: "api", Attributes: ...})` | `vela.String(..)`, `vela.Int(..)`, ... (variadic) | `vela.LogEvent` (`EventName`, `EventSeverity`, `EventAttrs`); `log.Event(e)` |
  | TypeScript | `new Sink({ stream: dir })` (`./node`) | `sink.logger({ service: "api", attributes: {...} })` | `{ key: AttrValue }` | `defineEvent<A>(name, severity)`; `log.event(Type, attrs)` |
  | Python | `Sink(dir)` (context manager) | `sink.logger(Resource("api", {...}))` | `{key: value}` | frozen dataclass subclassing `LogEvent`; `log.event(e)` |

  Every `Logger` has `trace`, `debug`, `info`, `warn`, `error`, `fatal`,
  `log` (explicit severity), `event`, and `scope(name)`; every call is
  non-blocking and returns `false` when the record was dropped (counted).
  The async writer has no other public write path; importers use the
  synchronous `LogFsStore::write` and `write_legacy_row`.
- Types and validators for `record`, `metric`, `span summary`,
  `event`, `verdict`, `evidence-ref`; the value codec of data model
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
- Storage: Rust embeds `vela-observability-fs`; Go, Python, and Node use a `Sink`
  (storage §9), which checks the CLI version before starting.
- Best-effort metric instruments and a span helper (`off`/`summary`).
- Shared fixtures in `contracts/fixtures/` run in every SDK's tests; engine
  fixtures (storage, OTLP decoding, query) run against the Rust crates and
  the CLI. Python joins `just check`.

### 2.1 Go `AppendWriter`

`OpenAppendWriter` (legacy shared `active.jsonl`) is removed in 0.2.0, called
out in the release notes. Upgrade: stop the legacy maintenance timer, stop the
application, switch it to `vela.Open` and `sink.Logger` with a new stream, and keep
the old directory as a read-only source until its data expires.

## 3. Repository standard

Modelled on heimdall: `README.md`, `AGENTS.md`, `CHANGELOG.md` (curated, with
Highlights and Known limitations), `CONTRIBUTING.md`, `SECURITY.md`,
`ROADMAP.md`, `LICENSE` (MIT); `docs/` with `INDEX.md`,
`product-contract.md`, `architecture.md`, `storage.md`, `otel-mapping.md`,
`query-language.md`, `install.md`, `releasing.md`, `runbook.md`,
`cloudflare-guide.md`, `design/`; `skills/vela/`; `.github/` with templates,
Dependabot, `ci.yml` (all language gates, `cargo deny`, `actionlint`,
`shellcheck`), `docs-pages.yml`, and `publish-{cargo,npm,pypi}.yml` with
actions pinned by SHA; `packaging/` and `tests/` acceptance scripts that
install every final artifact and scan the tree and artifacts for private
strings (the internal URL in `ts/test/core.test.ts` is replaced).

## 4. Website

Static `site/` on GitHub Pages (`https://dravengarden.github.io/vela/`), no
build step, structured like heimdall's: hero, L0–L3 cost tiers, quick start
per ecosystem, CLI showcase, zero-SPOF source diagram, capability matrix,
docs, and schemas (project-relative links). A new Vela mark is offered to the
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
   environment and run `vela --version`; a clean Go module imports the
   package.
7. Before the first release, the owner claims every package name with a
   first manual upload where the registry requires it (crates.io, npm) and
   registers PyPI pending publishers, then configures trusted publishing.

## 6. Capability matrix (0.2.0)

record, metric (computed delta sum/gauge/exp_histogram, idempotent),
span summary, trace levels `off`/`summary`, OTLP logs ingest, best-effort
ingest and SDK meters; Linux and macOS (Apple silicon) for the CLI.
