import { defineSpecChange } from "vasco/dsl";

export default defineSpecChange({
  version: 1,
  id: "chg-0apqwp",
  title: "Phase 1 log acquisition, durability and indexed search",
  kind: "architecture",
  areas: ["storage", "collector", "cli", "contracts"],
  targets: [
    "specs/architecture/system.md",
    "specs/domains/storage.md",
    "specs/domains/configuration.md",
    "specs/domains/otlp.md",
    "specs/domains/query.md",
  ],
  created: "2026-12-14T04:50:57.131Z",
});
