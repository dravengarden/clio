import { defineSpecChange } from "vasco/dsl";

export default defineSpecChange({
  version: 1,
  id: "chg-21pwgy",
  title: "Phase E1: Metrics binary WAL v2, configurable grouped sync, CLB3 shared-batch columnar encoding, and fast series interning",
  kind: "feature",
  areas: ["storage", "collector", "codec", "compute", "tooling"],
  targets: [
    "specs/domains/metrics.md",
    "specs/domains/storage.md",
    "specs/domains/configuration.md",
    "specs/domains/otlp.md",
  ],
  created: "2026-12-19T04:56:46.143Z",
  approved: {
    digest: "sha256:cead7b6c42138d17d0d7229882383261b60b8fd6a9ea1031dd4282cdaec57e37",
    blob: "178fec5ade939e92d0d1ed2289c6aaf9f037a221",
    at: "2026-12-19T04:59:31.991Z",
    by: "draven <dravengarden@gmail.com>",
  },
});
