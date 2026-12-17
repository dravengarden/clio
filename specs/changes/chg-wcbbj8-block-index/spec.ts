import { defineSpecChange } from "vasco/dsl";

export default defineSpecChange({
  version: 1,
  id: "chg-wcbbj8",
  title: "Add a block index to sealed segments",
  kind: "architecture",
  areas: ["storage", "query", "cli", "collector"],
  targets: ["specs/domains/storage.md"],
  created: "2026-12-17T05:52:40.225Z",
  approved: {
    digest: "sha256:15b228c1aa4c1c019eeb55f549f37512b391cc1c6adf41a8dd31a48a47fb53d9",
    blob: "ef9dfae15b76029d6f2edb182c5078f797c0e004",
    at: "2026-12-17T06:43:00.056Z",
    by: "draven <dravengarden@gmail.com>",
  },
});
