import { defineSpecChange } from "vasco/dsl";

export default defineSpecChange({
  version: 1,
  id: "chg-crfy8d",
  title: "Phase A quick wins: exact-value block filters, seal binding instead of payload tags, metric admission, legacy ingest removal",
  kind: "feature",
  areas: ["storage", "core", "cli", "compute", "collector"],
  targets: ["specs/domains/storage.md", "specs/domains/query.md", "specs/domains/compute.md"],
  created: "2026-12-18T14:36:59.122Z",
  refs: ["adr-0001", "adr-0004"],
});
