import { defineSpecChange } from "vasco/dsl";

export default defineSpecChange({
  version: 1,
  id: "chg-n0s034",
  title: "Cloudflare-native event Hub; remove Relay and raw L0 off-host import",
  kind: "architecture",
  areas: ["edge", "spool", "core", "compute", "query"],
  targets: [
    "specs/domains/hub.md",
    "specs/architecture/system.md",
    "specs/domains/spool-and-service.md",
    "specs/domains/serverless-edge.md",
    "specs/domains/artifacts.md",
  ],
  created: "2026-12-18T13:08:34.900Z",
  refs: ["adr-0009"],
});
