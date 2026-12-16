# Contributing to Vela

Thanks for considering a contribution. Vela is small on purpose: the bar for
new mechanisms is high, and a change that makes rare failures lossless at the
cost of application impact or complexity will be declined (see the design
principle in [README.md](README.md#design-principles)).

## Before you write code

- **Open an issue first** for anything larger than a typo or a one-line fix.
- Check [ROADMAP.md](ROADMAP.md) to see whether the idea is planned, deferred,
  or a non-goal.
- Read [docs/product-contract.md](docs/product-contract.md) and
  [docs/architecture.md](docs/architecture.md) to see which guarantee and
  which component your change touches. The design rationale lives in
  [docs/design/](docs/design/overview.md).
- Contract changes (`record`, the `vela query --json` output, exit codes,
  `contracts/` schemas, the ingest batch protocol, the `Logger` API) must update every SDK, the docs, and the
  bundled [skill](skills/vela/SKILL.md) together.

## Development environment

The repository pins Rust, Node, Go, and Python through Nix:

```bash
nix develop
```

Run every quality gate before opening a change:

```bash
nix develop -c just check
```

`just check` runs `cargo fmt --check`, `cargo clippy -D warnings`, and the
Rust tests (plus a `wasm32` build of `vela-observability-core`), the TypeScript typecheck,
tests, and build, `go vet` and `go test -race`, and the Python unit tests.
The Go, TypeScript, and Python ingest tests run against a debug build of the
CLI. Individual gates: `just check-rust`, `just check-ts`, `just check-go`,
`just check-python`.

## Repository layout

```text
rust/      Cargo workspace: vela-observability-core, vela-observability-fs, vela-observability-otlp, vela-observability-sources, vela-transport, vela-observability
go/        Go module github.com/dravengarden/vela/go (package vela)
ts/        vela-observability-core (entry "." and "./node")
python/    vela-sdk (src/vela_sdk)
contracts/ JSON Schemas and shared fixtures used by every SDK
docs/      Product documentation; docs/design/ holds the design records
skills/    Agent skill for the vela CLI
```

## Code style

- Rust 2024 edition; `cargo fmt` and `cargo clippy --all-targets` clean.
- Keep changes minimal and focused. Comments explain *why*, not *what*.
- SDKs have no runtime dependencies beyond the language standard library
  (`vela-observability-fs` depends on `zstd`).
- Never put private hostnames, internal domains, personal paths, or
  credentials in code, comments, fixtures, docs, or commit messages. Use
  `example.com` / `example.test` and generic paths such as
  `/var/lib/myapp/logs`.
- English only.

## Commit messages

Use [Conventional Commits](https://www.conventionalcommits.org/) in English:

```text
<type>(<scope>): <imperative summary, at most 72 characters>
```

Types: `feat`, `fix`, `docs`, `refactor`, `perf`, `test`, `build`, `ci`,
`chore`. Scopes are a crate, SDK, or area, for example `fs`, `query`,
`otlp`, `sources`, `cli`, `go`, `ts`, `python`, `docs`. The body explains why
the change is needed and any non-obvious trade-off. Reference issues with
`Fixes #N` or `Refs #N`.

## Pull request checklist

- [ ] `nix develop -c just check` passes
- [ ] User-visible changes are listed in `CHANGELOG.md` under `## [Unreleased]`
- [ ] Docs, SDKs, and `skills/vela/` are updated together for contract changes
- [ ] `README.md` or `ROADMAP.md` is updated when a capability boundary changes
- [ ] No private hostnames, paths, or credentials were added

## Reporting bugs

Open a GitHub issue with the `vela --version` output, the operating system,
the exact command, and its JSON output (`--json`) or `vela stats --dir DIR
--json`. Report security problems privately as described in
[SECURITY.md](SECURITY.md).

## License

By submitting a contribution you agree that it is licensed under the
[MIT License](LICENSE).
