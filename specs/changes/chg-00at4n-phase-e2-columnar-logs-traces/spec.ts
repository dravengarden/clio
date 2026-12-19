import { defineSpecChange } from "vasco/dsl";

export default defineSpecChange({
  version: 1,
  id: "chg-00at4n",
  title:
    "Phase E2: Columnar logs and traces (VLC1), Binary Fuse indexing, vectorized execution, and metrics range-rate fusion",
  kind: "architecture",
  areas: ["storage", "query", "compute", "codec", "collector", "cli", "tooling"],
  targets: [
    "specs/domains/storage.md",
    "specs/domains/query.md",
    "specs/domains/compute.md",
  ],
  created: "2026-12-19T09:08:49.722Z",
});
