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
  approved: {
    digest: "sha256:6dc18f4b5f5a1575887e80eaa424cf11840078adcc76c8dbf8302d50265035e1",
    blob: "1537cdff66e581a4dcf3caa007ab6c83a1480eca",
    at: "2026-12-14T04:58:07.270Z",
    by: "draven <dravengarden@gmail.com>",
  },
});
