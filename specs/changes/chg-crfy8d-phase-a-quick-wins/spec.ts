import { defineSpecChange } from "vasco/dsl";

export default defineSpecChange({
  version: 1,
  id: "chg-crfy8d",
  title: "Phase A quick wins: exact-value block filters, seal binding instead of payload tags, metric admission, legacy ingest removal",
  kind: "feature",
  areas: ["storage", "core", "cli", "compute", "collector"],
  targets: ["specs/domains/storage.md", "specs/domains/query.md", "specs/domains/compute.md"],
  created: "2026-12-18T14:36:59.122Z",
  refs: ["adr-0001", "adr-0004"],
  approved: {
    digest: "sha256:5bb757d680d4ba1dc07c66af0e179d87672352030d072e4a2d0d1bddfbe706dd",
    blob: "1a28841362acca031e2a78f6c02eeb2f280c1787",
    at: "2026-12-19T01:17:14.257Z",
    by: "draven <dravengarden@gmail.com>",
  },
  amendments: [
    {
      reason: "Defer the planner item: reproduction shows the cost model constants, not WAL series counting, cause the refusal; anchor implemented tests",
      at: "2026-12-18T16:11:19.759Z",
      priorDigest: "sha256:91859bf712b339b48646b6de31bad9de800f6a9267bd8457b79626ac954e1730",
    },
  ],
});
