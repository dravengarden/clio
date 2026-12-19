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
});
