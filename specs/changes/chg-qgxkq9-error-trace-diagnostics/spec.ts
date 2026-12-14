import { defineSpecChange } from "vasco/dsl";

export default defineSpecChange({
  version: 1,
  id: "chg-qgxkq9",
  title: "Clio OTel-native error and trace diagnostics",
  kind: "architecture",
  areas: ["codec", "collector", "cli", "core", "contracts", "integration"],
  targets: ["specs/domains/traces.md", "specs/domains/otlp.md", "specs/domains/configuration.md"],
  created: "2026-12-14T13:35:45.691Z",
});
