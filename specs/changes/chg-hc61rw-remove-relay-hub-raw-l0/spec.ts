import { defineSpecChange } from "vasco/dsl";

export default defineSpecChange({
  version: 1,
  id: "chg-hc61rw",
  title: "Remove Relay, self-hosted Hub, raw L0 export, vela ship and legacy edge Worker",
  kind: "feature",
  areas: ["edge", "spool", "core", "query", "compute"],
  targets: [
    "specs/domains/spool-and-service.md",
    "specs/domains/serverless-edge.md",
    "specs/domains/artifacts.md",
    "specs/domains/configuration.md",
    "specs/domains/meta-observability.md",
    "specs/domains/snapshots.md",
    "specs/domains/assertions.md",
    "specs/domains/query-protocol.md",
  ],
  created: "2026-12-18T13:30:17.929Z",
  refs: ["chg-n0s034"],
  approved: {
    digest: "sha256:fea109f1fe931003f8944483eaab0e2cfe81112893f88c395f2df18006be22ca",
    blob: "5cbb1d5d2c4a9785a7bfc66b5dfa7ce5f6f2978d",
    at: "2026-12-18T14:21:59.006Z",
    by: "draven <dravengarden@gmail.com>",
  },
  amendments: [
    {
      reason: "Fix two federation test anchor identities (drop the tests:: segment)",
      at: "2026-12-18T14:18:19.179Z",
      priorDigest: "sha256:630750c5d93dd2e94bd1dfea695f3e4ee271e007357c151150643ff1548a4a5d",
    },
  ],
});
