import { defineSpecChange } from "vasco/dsl";

export default defineSpecChange({
  version: 1,
  id: "chg-ba8bx5",
  title: "Canonical query protocol, zero-daemon remote exec, app health/probes, and read-only Clio MCP",
  kind: "architecture",
  areas: ["core", "query", "mcp", "cli", "collector", "sources", "contracts", "integration"],
  targets: [
    "specs/architecture/system.md",
    "specs/domains/query-protocol.md",
    "specs/domains/mcp.md",
    "specs/domains/webhooks.md",
    "specs/domains/configuration.md",
  ],
  created: "2026-12-15T01:31:28.325Z",
  approved: {
    digest: "sha256:b6d5e7cda32562fb46ff331cf4be2189cecfef33c1ce60ed6137a64115f0f81f",
    blob: "73716b7ae29506743abdb7da5e6f624c34100ef7",
    at: "2026-12-15T01:36:15.213Z",
    by: "maintainer",
  },
});
