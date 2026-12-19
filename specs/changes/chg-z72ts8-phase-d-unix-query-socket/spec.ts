import { defineSpecChange } from "vasco/dsl";

export default defineSpecChange({
  version: 1,
  id: "chg-z72ts8",
  title: "Phase D: resident Unix query socket with peer credentials, persistent framing, and in-process Plan/PromQL execution",
  kind: "feature",
  areas: ["collector", "query", "cli", "core", "contracts", "tooling"],
  targets: ["specs/domains/configuration.md", "specs/domains/query-protocol.md"],
  created: "2026-12-19T03:50:21.322Z",
  approved: {
    digest: "sha256:fd2e1db582255d15cffc7659a79259e7ac1b38088a4e7f329e58ba7e49098e2f",
    blob: "5b965a0a5cc76b30677ddde5929ac38f53958064",
    at: "2026-12-19T03:53:10.758Z",
    by: "draven <dravengarden@gmail.com>",
  },
});
