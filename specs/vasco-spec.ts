import { defineSpecConfig } from "vasco/dsl";

export default defineSpecConfig({
  version: 1,
  visibility: "public",
  areas: {
    compute: {
      paths: ["rust/crates/clio-compute/**", "rust/crates/clio-promql/**"],
      specs: [
        "specs/architecture/system.md",
        "specs/domains/compute.md",
        "specs/domains/spool-and-service.md",
      ],
      requireSpec: true,
    },
    cel: {
      paths: ["rust/crates/clio-cel/**"],
      specs: ["specs/architecture/system.md", "specs/domains/compute.md"],
      requireSpec: true,
    },
    core: {
      paths: ["rust/crates/clio-core/**"],
      specs: [
        "specs/architecture/system.md",
        "specs/domains/records.md",
        "specs/domains/metrics.md",
        "specs/domains/webhooks.md",
        "specs/domains/query-protocol.md",
        "specs/domains/spool-and-service.md",
        "specs/domains/serverless-edge.md",
      ],
      requireSpec: true,
    },
    meta: {
      paths: ["rust/crates/clio-meta/**"],
      specs: [
        "specs/architecture/system.md",
        "specs/domains/meta-observability.md",
      ],
      requireSpec: true,
    },
    edge: {
      paths: ["edge/**", "rust/crates/clio-wasm/**"],
      specs: [
        "specs/architecture/system.md",
        "specs/domains/serverless-edge.md",
        "specs/domains/spool-and-service.md",
      ],
      requireSpec: true,
    },
    spool: {
      paths: ["rust/crates/clio-spool/**"],
      specs: [
        "specs/architecture/system.md",
        "specs/domains/spool-and-service.md",
        "specs/domains/serverless-edge.md",
        "specs/domains/remote-sinks.md",
        "specs/domains/meta-observability.md",
      ],
      requireSpec: true,
    },
    query: {
      paths: ["rust/crates/clio-query/**"],
      specs: [
        "specs/architecture/system.md",
        "specs/domains/query-protocol.md",
        "specs/domains/query.md",
        "specs/domains/traces.md",
        "specs/domains/spool-and-service.md",
      ],
      requireSpec: true,
    },
    mcp: {
      paths: ["rust/crates/clio-mcp/**"],
      specs: [
        "specs/architecture/system.md",
        "specs/domains/mcp.md",
        "specs/domains/query-protocol.md",
        "specs/domains/spool-and-service.md",
      ],
      requireSpec: true,
    },
    codec: {
      paths: ["rust/crates/clio-otlp/**"],
      specs: [
        "specs/domains/otlp.md",
        "specs/domains/traces.md",
      ],
      requireSpec: true,
    },
    storage: {
      paths: ["rust/crates/clio-fs/**"],
      specs: [
        "specs/domains/storage.md",
        "specs/domains/query.md",
        "specs/domains/metrics.md",
        "specs/domains/compute.md",
      ],
      requireSpec: true,
    },
    sources: {
      paths: ["rust/crates/clio-sources/**"],
      specs: ["specs/domains/sources.md", "specs/domains/compute.md"],
      requireSpec: true,
    },
    collector: {
      paths: ["rust/crates/clio-server/**"],
      specs: [
        "specs/architecture/system.md",
        "specs/domains/otlp.md",
        "specs/domains/remote-sinks.md",
        "specs/domains/configuration.md",
        "specs/domains/metrics.md",
        "specs/domains/traces.md",
        "specs/domains/compute.md",
        "specs/domains/spool-and-service.md",
        "specs/domains/meta-observability.md",
      ],
      requireSpec: true,
    },
    cli: {
      paths: ["rust/crates/clio-cli/**"],
      specs: [
        "specs/domains/query.md",
        "specs/domains/query-protocol.md",
        "specs/domains/mcp.md",
        "specs/domains/traces.md",
        "specs/domains/configuration.md",
        "specs/domains/compute.md",
        "specs/domains/spool-and-service.md",
        "specs/domains/meta-observability.md",
      ],
      requireSpec: true,
    },
    contracts: {
      paths: ["contracts/**", "spec/**"],
      specs: [
        "specs/domains/records.md",
        "specs/domains/sources.md",
        "specs/domains/webhooks.md",
        "specs/domains/compute.md",
        "specs/domains/query-protocol.md",
        "specs/domains/mcp.md",
        "specs/domains/spool-and-service.md",
        "specs/domains/serverless-edge.md",
        "specs/domains/meta-observability.md",
      ],
      requireSpec: true,
    },
    integration: {
      paths: ["examples/**", "skills/**"],
      specs: [
        "specs/domains/configuration.md",
        "specs/domains/spool-and-service.md",
        "specs/domains/serverless-edge.md",
        "specs/domains/meta-observability.md",
      ],
      requireSpec: true,
    },
    release: {
      paths: ["packaging/**", ".github/**", "scripts/**", "tests/**", "site/**"],
      specs: ["specs/domains/distribution.md"],
      requireSpec: true,
    },
    tooling: {
      paths: [
        "rust/Cargo.toml",
        "rust/Cargo.lock",
        "flake.nix",
        "flake.lock",
        "justfile",
        "deny.toml",
        "rust-toolchain.toml",
        ".gitignore",
      ],
      specs: ["specs/domains/distribution.md"],
      requireSpec: false,
    },
    documentation: {
      paths: [
        "docs/**",
        "AGENTS.md",
        "README.md",
        "CHANGELOG.md",
        "CONTRIBUTING.md",
        "ROADMAP.md",
        "SECURITY.md",
        "LICENSE",
        "specs/**",
      ],
      specs: ["specs/architecture/system.md"],
      requireSpec: false,
    },
  },
  bloatLimits: {
    maxLines: 300,
    maxReqs: 25,
  },
});
