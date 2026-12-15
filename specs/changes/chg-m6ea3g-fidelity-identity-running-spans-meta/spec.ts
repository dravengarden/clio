import { defineSpecChange } from "vasco/dsl";

export default defineSpecChange({
  version: 1,
  id: "chg-m6ea3g",
  title: "Telemetry fidelity fixes, immutable record identity, canonical records read path, running-span conventions, and privilege-separated clio-meta",
  kind: "architecture",
  areas: [
    "core",
    "meta",
    "storage",
    "spool",
    "query",
    "mcp",
    "codec",
    "collector",
    "edge",
    "cli",
    "contracts",
    "integration",
    "release",
  ],
  targets: [
    "specs/architecture/system.md",
    "specs/domains/records.md",
    "specs/domains/storage.md",
    "specs/domains/traces.md",
    "specs/domains/query-protocol.md",
    "specs/domains/mcp.md",
    "specs/domains/spool-and-service.md",
    "specs/domains/serverless-edge.md",
    "specs/domains/meta-observability.md",
    "specs/domains/distribution.md",
  ],
  created: "2026-12-15T05:32:05.147Z",
  approved: {
    digest: "sha256:f572ff38a245c8db0db1ac64055cc6907683f3657c9db8e8b5700a40e7a8cf41",
    blob: "173efb2291803f8f7916c213671694ad95a89b65",
    at: "2026-12-15T05:38:21.838Z",
    by: "maintainer",
  },
  amendments: [
    {
      reason: "Add optional field projection (select, include_body, include_definition) to OperationV1::Records",
      at: "2026-12-15T05:45:31.207Z",
      priorDigest: "sha256:f572ff38a245c8db0db1ac64055cc6907683f3657c9db8e8b5700a40e7a8cf41",
    },
  ],
});
