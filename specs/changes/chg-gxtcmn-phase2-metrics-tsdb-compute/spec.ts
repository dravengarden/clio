import { defineSpecChange } from "vasco/dsl";

export default defineSpecChange({
  version: 1,
  id: "chg-gxtcmn",
  title: "Phase 2 raw metrics, Prometheus acquisition and metric computation",
  kind: "architecture",
  areas: [
    "storage",
    "compute",
    "core",
    "codec",
    "collector",
    "cli",
    "contracts",
    "integration",
    "tooling",
  ],
  targets: [
    "specs/architecture/system.md",
    "specs/domains/metrics.md",
    "specs/domains/otlp.md",
    "specs/domains/configuration.md",
    "specs/domains/compute.md",
  ],
  created: "2026-12-14T06:50:39.985Z",
  approved: {
    digest: "sha256:fba1b699ea7dbc7b903399c2453facc1f03c2b441ddcded1c9c58933ba14d95c",
    blob: "58eab417c95c36163bea2adf51104897aa3bf5f6",
    at: "2026-12-14T06:57:54.451Z",
    by: "draven <dravengarden@gmail.com>",
  },
});
