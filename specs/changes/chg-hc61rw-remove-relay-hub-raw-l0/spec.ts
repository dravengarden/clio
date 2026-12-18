import { defineSpecChange } from "vasco/dsl";

export default defineSpecChange({
  version: 1,
  id: "chg-hc61rw",
  title: "Remove Relay, self-hosted Hub, raw L0 export, vela ship and legacy edge Worker",
  kind: "feature",
  areas: ["edge", "spool", "core", "query", "compute"],
  targets: [
    "specs/domains/spool-and-service.md",
    "specs/domains/serverless-edge.md",
    "specs/domains/artifacts.md",
    "specs/domains/configuration.md",
    "specs/domains/meta-observability.md",
    "specs/domains/snapshots.md",
    "specs/domains/assertions.md",
    "specs/domains/query-protocol.md",
  ],
  created: "2026-12-18T13:30:17.929Z",
  refs: ["chg-n0s034"],
});
