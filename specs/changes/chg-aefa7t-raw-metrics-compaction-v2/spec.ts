import { defineSpecChange } from "vasco/dsl";

export default defineSpecChange({
  version: 1,
  id: "chg-aefa7t",
  title: "Raw metrics compact binary blocks (CLB2), time-window compaction and indexed selective pread",
  kind: "architecture",
  areas: ["storage", "compute", "collector", "cli", "documentation"],
  targets: ["specs/domains/metrics.md", "specs/domains/storage.md"],
  created: "2026-12-14T08:54:56.028Z",
  approved: {
    digest: "sha256:812bd3a2513e6c84fcc887209ae0b84d9314729459f7c19529d11adaf9a9f382",
    blob: "bb7281095d78db2aa1982dcbb377c793838bafe5",
    at: "2026-12-14T09:05:59.541Z",
    by: "draven",
  },
});
