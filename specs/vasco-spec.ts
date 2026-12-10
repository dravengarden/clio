import { defineSpecConfig } from "vasco/dsl";

export default defineSpecConfig({
  version: 1,
  visibility: "public",
  areas: {
    core: {
      paths: ["rust/crates/clio-core/**"],
      specs: [],
      requireSpec: false,
    },
    codec: {
      paths: ["rust/crates/clio-otlp/**"],
      specs: [],
      requireSpec: false,
    },
    storage: {
      paths: ["rust/crates/clio-fs/**"],
      specs: [],
      requireSpec: false,
    },
    sources: {
      paths: ["rust/crates/clio-sources/**"],
      specs: [],
      requireSpec: false,
    },
    collector: {
      paths: ["rust/crates/clio-server/**"],
      specs: [],
      requireSpec: false,
    },
    cli: {
      paths: ["rust/crates/clio-cli/**"],
      specs: [],
      requireSpec: false,
    },
    contracts: {
      paths: ["contracts/**", "spec/**"],
      specs: [],
      requireSpec: false,
    },
    integration: {
      paths: ["examples/**", "skills/**"],
      specs: [],
      requireSpec: false,
    },
    release: {
      paths: ["packaging/**", ".github/**", "scripts/**", "tests/**", "site/**"],
      specs: [],
      requireSpec: false,
    },
    tooling: {
      paths: ["rust/Cargo.toml", "rust/Cargo.lock", "flake.nix", "flake.lock", "justfile", "deny.toml", "rust-toolchain.toml", ".gitignore"],
      specs: [],
      requireSpec: false,
    },
    documentation: {
      paths: ["docs/**", "AGENTS.md", "README.md", "CHANGELOG.md", "CONTRIBUTING.md", "ROADMAP.md", "SECURITY.md", "LICENSE", "specs/**"],
      specs: [],
      requireSpec: false,
    },
  },
});
