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
});
