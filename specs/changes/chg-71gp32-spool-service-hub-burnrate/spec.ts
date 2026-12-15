import { defineSpecChange } from "vasco/dsl";

export default defineSpecChange({
  version: 1,
  id: "chg-71gp32",
  title: "Durable client spool, separated query/MCP HTTP API, atomic hub/relay import, and BurnRate profiles",
  kind: "architecture",
  areas: [
    "core",
    "spool",
    "query",
    "mcp",
    "collector",
    "cli",
    "compute",
    "contracts",
    "integration",
  ],
  targets: [
    "specs/architecture/system.md",
    "specs/domains/spool-and-service.md",
    "specs/domains/query-protocol.md",
    "specs/domains/configuration.md",
  ],
  created: "2026-12-15T02:48:48.785Z",
  approved: {
    digest: "sha256:4bcec5aa0b12d5daa2e3004cc02180780280275be7e781ff8ded6d118fbe7bc1",
    blob: "c828b736300cc28d51e737b155bed0fcdc7d10e2",
    at: "2026-12-15T02:55:34.837Z",
    by: "maintainer",
  },
});
