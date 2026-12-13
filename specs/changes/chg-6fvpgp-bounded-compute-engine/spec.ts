import { defineSpecChange } from "vasco/dsl";

export default defineSpecChange({
  version: 1,
  id: "chg-6fvpgp",
  title: "Bounded Non-Turing Compute Layer (PlanV1 + CEL Profile)",
  kind: "architecture",
  areas: ["core", "storage", "collector", "cli", "contracts"],
  targets: ["specs/architecture/system.md", "specs/domains/compute.md"],
  created: "2026-12-13T05:49:41.608Z",
  approved: {
    digest: "sha256:34b8d9c380288e068d10f00108b201a42aa4acfcba35860ad1ba79714be8d9cc",
    blob: "e030c4003c87409f109521c2e240c3046cc56ce7",
    at: "2026-12-13T06:33:34.215Z",
    by: "maintainer",
  },
  amendments: [
    {
      reason: "Add configurable default performance ceilings with coarse-boundary pacing (req-c7n4k6)",
      at: "2026-12-13T06:32:26.274Z",
      priorDigest: "sha256:ea3505e7ff014bdd4596ac044acb6a653e2c0bd10bf3aa94c8c54bda7ad98b5f",
    },
  ],
});
