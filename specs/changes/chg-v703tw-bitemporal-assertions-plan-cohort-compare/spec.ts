import { defineSpecChange } from "vasco/dsl";

export default defineSpecChange({
  version: 1,
  id: "chg-v703tw",
  title: "Bitemporal multi-lineage assertions, honest assertion joins, bounded PlanV1 over QueryV1, and generalized cohort comparison",
  kind: "architecture",
  areas: [
    "core",
    "storage",
    "compute",
    "cel",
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
    "specs/domains/assertions.md",
    "specs/domains/query-protocol.md",
    "specs/domains/mcp.md",
    "specs/domains/spool-and-service.md",
    "specs/domains/serverless-edge.md",
  ],
  created: "2026-12-15T06:41:52.708Z",
});
