import { defineSpecChange } from "vasco/dsl";

export default defineSpecChange({
  version: 1,
  id: "chg-n0s034",
  title: "Cloudflare-native event Hub; remove Relay and raw L0 off-host import",
  kind: "architecture",
  areas: ["edge", "spool", "core", "compute", "query"],
  targets: ["specs/domains/hub.md", "specs/architecture/system.md"],
  created: "2026-12-18T13:08:34.900Z",
  refs: ["adr-0009"],
  approved: {
    digest: "sha256:758fe6a59dd9cd58c0310109c9674e9cf8a08d4eaf75b3ceb6a80948b4e90665",
    blob: "1eadf39008cb7b3ebe818add3df74629d45f3cba",
    at: "2026-12-18T13:26:22.802Z",
    by: "draven <dravengarden@gmail.com>",
  },
  amendments: [
    {
      reason: "vela-spool and BatchEnvelopeV1 only served the removed Hub/Relay; delete them in P1 instead of repurposing",
      at: "2026-12-18T13:31:50.935Z",
      priorDigest: "sha256:758fe6a59dd9cd58c0310109c9674e9cf8a08d4eaf75b3ceb6a80948b4e90665",
    },
  ],
});
