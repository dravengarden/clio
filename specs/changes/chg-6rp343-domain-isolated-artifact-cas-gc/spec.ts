import { defineSpecChange } from "vasco/dsl";

export default defineSpecChange({
  version: 1,
  id: "chg-6rp343",
  title: "Domain-isolated Artifact CAS, persistent tree manifests, pack storage, Assertion-aware GC, and optional R2 pass-through",
  kind: "architecture",
  areas: [
    "core",
    "storage",
    "query",
    "mcp",
    "collector",
    "edge",
    "cli",
    "contracts",
    "integration",
  ],
  targets: [
    "specs/architecture/system.md",
    "specs/domains/artifacts.md",
    "specs/domains/assertions.md",
    "specs/domains/mcp.md",
    "specs/domains/spool-and-service.md",
    "specs/domains/serverless-edge.md",
  ],
  created: "2026-12-15T07:29:58.805Z",
});
