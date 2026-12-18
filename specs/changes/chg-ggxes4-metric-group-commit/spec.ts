import { defineSpecChange } from "vasco/dsl";

export default defineSpecChange({
  version: 1,
  id: "chg-ggxes4",
  title: "Group commit for concurrent raw metric ingest",
  kind: "feature",
  areas: ["metrics"],
  targets: ["specs/domains/metrics.md"],
  created: "2026-12-18T00:16:24.495Z",
  approved: {
    digest: "sha256:ffdda3fa7a717e26e03abc341d4557a33432577eee0471748fbc78634509fdae",
    blob: "d39758b9116f72fdf91ed1062e86bf501994cd2b",
    at: "2026-12-18T00:50:03.507Z",
    by: "draven <dravengarden@gmail.com>",
  },
  amendments: [
    {
      reason: "Stage group members by earliest sample instead of arrival order; arrival order lost up to 46% of points to the overlap limit under 16 concurrent connections",
      at: "2026-12-18T00:43:04.482Z",
      priorDigest: "sha256:7683981ffad5eed5c7310cce99f7fc6352b3db53a2798451b119598e101a3b16",
    },
  ],
});
