import { defineSpecChange } from "vasco/dsl";

export default defineSpecChange({
  version: 1,
  id: "chg-00at4n",
  title: "Phase E2: Columnar logs and traces (VLC1), Binary Fuse indexing, vectorized execution, and metrics range-rate fusion",
  kind: "architecture",
  areas: ["storage", "query", "compute", "codec", "collector", "cli", "tooling"],
  targets: ["specs/domains/storage.md", "specs/domains/query.md", "specs/domains/compute.md"],
  created: "2026-12-19T09:08:49.722Z",
  approved: {
    digest: "sha256:4ae2d76f46888fbf573d30094a806a77a0e6e8f912284c34c635076094fb2386",
    blob: "3f6d9d49882d066e5285df3d043733dc001aa8e0",
    at: "2026-12-19T09:33:57.244Z",
    by: "draven",
  },
});
