import { defineSpecChange } from "vasco/dsl";

export default defineSpecChange({
  version: 1,
  id: "chg-w71qpy",
  title: "Phase E0: per-stream config overrides, metric planner & trace plan fixes, idle sealing, mimalloc, and bench-sota honesty",
  kind: "feature",
  areas: ["collector", "storage", "compute", "cli", "tooling"],
  targets: [
    "specs/domains/configuration.md",
    "specs/domains/traces.md",
    "specs/domains/compute.md",
    "specs/domains/storage.md",
  ],
  created: "2026-12-19T02:39:57.310Z",
  refs: ["adr-0001", "adr-0006"],
});
