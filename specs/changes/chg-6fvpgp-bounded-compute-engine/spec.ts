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
    digest: "sha256:ea3505e7ff014bdd4596ac044acb6a653e2c0bd10bf3aa94c8c54bda7ad98b5f",
    blob: "69759a9648d1c0bf11cec680b66400b4919c6652",
    at: "2026-12-13T05:53:45.245Z",
    by: "maintainer",
  },
});
