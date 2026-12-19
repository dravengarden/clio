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
    digest: "sha256:3c2eca397a0024cf77e46bc495aac5dd8f33f054c54efad08786692d10627721",
    blob: "7656557c9801203fda05c5c5f4b8e946fbde494d",
    at: "2026-12-18T14:17:32.088Z",
    by: "draven <dravengarden@gmail.com>",
  },
  amendments: [
    {
      reason: "vela-spool and BatchEnvelopeV1 only served the removed Hub/Relay; delete them in P1 instead of repurposing",
      at: "2026-12-18T13:31:50.935Z",
      priorDigest: "sha256:758fe6a59dd9cd58c0310109c9674e9cf8a08d4eaf75b3ceb6a80948b4e90665",
    },
    {
      reason: "Retire local HTTP query/artifact/assertion/pin APIs and multi-tenant server artifacts in Phase C (chg-wxtb20); defer blobs to post-Phase E minimal Local Blob Store over P2 Unix query socket",
      at: "2026-12-19T01:14:45.455Z",
      priorDigest: "sha256:3c2eca397a0024cf77e46bc495aac5dd8f33f054c54efad08786692d10627721",
    },
  ],
});
