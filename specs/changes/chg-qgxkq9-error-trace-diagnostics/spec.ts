import { defineSpecChange } from "vasco/dsl";

export default defineSpecChange({
  version: 1,
  id: "chg-qgxkq9",
  title: "Clio OTel-native error and trace diagnostics",
  kind: "architecture",
  areas: ["codec", "collector", "cli", "core", "contracts", "integration"],
  targets: ["specs/domains/traces.md", "specs/domains/otlp.md", "specs/domains/configuration.md"],
  created: "2026-12-14T13:35:45.691Z",
  approved: {
    digest: "sha256:016c7f4ace6677d71f805d3edd5a56010bb666d7171cf9ef48c03b8a3a3c7414",
    blob: "2153c1516da9b2451efda3f6ec7c65611a25e0e9",
    at: "2026-12-14T13:51:43.502Z",
    by: "maintainer",
  },
});
