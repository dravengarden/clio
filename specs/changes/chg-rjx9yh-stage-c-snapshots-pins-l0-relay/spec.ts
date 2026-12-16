import { defineSpecChange } from "vasco/dsl";

export default defineSpecChange({
  version: 1,
  id: "chg-rjx9yh",
  title: "Honest SnapshotFrontier, durable LogFs retention pins, bounded semi/left assertion joins, and explicit opt-in L0 off-host Hub/Relay",
  kind: "architecture",
  areas: [
    "core",
    "storage",
    "query",
    "mcp",
    "spool",
    "collector",
    "edge",
    "cli",
    "contracts",
    "integration",
  ],
  targets: [
    "specs/architecture/system.md",
    "specs/domains/snapshots.md",
    "specs/decisions/adr-0009-opt-in-l0-off-host-relay.md",
    "specs/domains/spool-and-service.md",
    "specs/domains/mcp.md",
    "specs/domains/serverless-edge.md",
  ],
  created: "2026-12-16T00:27:33.842Z",
});
