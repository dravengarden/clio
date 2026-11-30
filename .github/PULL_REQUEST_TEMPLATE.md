## Summary

<!-- Explain the user-visible change and why it belongs in Clio. -->

## Scope

- [ ] Rust crates or CLI
- [ ] TypeScript SDK
- [ ] Go SDK
- [ ] Python SDK
- [ ] Contracts (`contracts/`) or shared fixtures
- [ ] Packaging, release tooling, or workflows
- [ ] Documentation or skill

## Evidence

<!-- Include the repository-owned commands and the relevant output. -->

- [ ] `nix develop -c just check`
- [ ] `nix develop -c just release-tooling-check` (when scripts, packaging, workflows, or manifests changed)

## Contract and documentation review

- [ ] User-visible changes are recorded in `CHANGELOG.md`.
- [ ] Contract changes have an intentional version decision and fixtures for every SDK.
- [ ] Every package version stays in lockstep (`scripts/release-version`).
- [ ] No credentials, private hostnames, internal addresses, or personal paths are included.
