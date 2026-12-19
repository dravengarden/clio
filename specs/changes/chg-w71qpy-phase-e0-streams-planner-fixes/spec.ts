import { defineSpecChange } from "vasco/dsl";

export default defineSpecChange({
  version: 1,
  id: "chg-w71qpy",
  title: "Phase E0: per-stream config overrides, metric planner & trace plan fixes, idle sealing, mimalloc, and bench-sota honesty",
  kind: "feature",
  areas: ["collector", "storage", "compute", "cli", "tooling"],
  targets: [
    "specs/domains/configuration.md",
    "specs/domains/traces.md",
    "specs/domains/compute.md",
    "specs/domains/storage.md",
  ],
  created: "2026-12-19T02:39:57.310Z",
  refs: ["adr-0001", "adr-0006"],
  approved: {
    digest: "sha256:9861dc2fa44d17f7ad9968aa8cdd32525fe1960085cbb5109368fa9d94355352",
    blob: "5b0a14179aebd08ebd99200dfe24e5014a87ed16",
    at: "2026-12-19T03:01:36.593Z",
    by: "draven <dravengarden@gmail.com>",
  },
});
