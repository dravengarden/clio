import { defineSpecChange } from "vasco/dsl";

export default defineSpecChange({
  version: 1,
  id: "chg-x57x3a",
  title: "Serverless edge Forward Relay, WASM Summary Hub, opt-in Doorbell DO, and cost guardrails",
  kind: "architecture",
  areas: ["core", "edge", "spool", "contracts", "integration", "release"],
  targets: [
    "specs/architecture/system.md",
    "specs/domains/serverless-edge.md",
    "specs/domains/distribution.md",
  ],
  created: "2026-12-15T03:42:00.139Z",
  approved: {
    digest: "sha256:8b8c4aa7aee8cd1ca3ac97eda107b51a37e942fc1b168d49ff2320230261f29a",
    blob: "2a4c6a42a49953b62da876852798165434bd7ca8",
    at: "2026-12-15T03:50:43.956Z",
    by: "maintainer",
  },
});
