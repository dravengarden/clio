import { defineSpecChange } from "vasco/dsl";

export default defineSpecChange({
  version: 1,
  id: "chg-ggg1f9",
  title: "Limit the memory, CPU, disk and network use of every Vela process",
  kind: "feature",
  areas: ["collector", "cli", "storage", "query"],
  targets: ["specs/domains/configuration.md"],
  created: "2026-12-17T05:52:40.339Z",
  approved: {
    digest: "sha256:6f19e0d5889dc82aefb303084691dd127ffa6a0c5da91b35264841fb1ba9d601",
    blob: "d145a8258aa4e1571d5078b5eb41abbc42446c2c",
    at: "2026-12-17T06:43:00.157Z",
    by: "draven <dravengarden@gmail.com>",
  },
});
