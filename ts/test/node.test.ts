import { test } from "node:test";
import assert from "node:assert/strict";
import { execFileSync } from "node:child_process";
import { mkdtempSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { newRecord, serviceDefinition, toJson } from "../src/index.ts";
import { IngestClient, versionLess } from "../src/node.ts";

test("toJson writes bigints exactly", () => {
  assert.equal(toJson({ t: 1796028773002000001n, s: "x" }), '{"t":1796028773002000001,"s":"x"}');
  assert.ok(versionLess("0.1.9", "0.2.0") && !versionLess("0.2.0", "0.2.0"));
});

test("ingest client round trip through the clio CLI", { skip: !process.env.CLIO_BIN }, async () => {
  const bin = process.env.CLIO_BIN!;
  const stream = join(mkdtempSync(join(tmpdir(), "clio-ts-")), "stream");
  const client = new IngestClient({ stream, binary: bin, flushIntervalMs: 50 });
  const api = serviceDefinition("api", { "host.name": "node-1" });
  for (let i = 0; i < 10; i++) assert.ok(client.log(api, newRecord("error", "upstream timeout", { i })));
  await client.close();
  const stats = client.stats();
  assert.equal(stats.enqueued, 10);
  assert.ok(stats.batches_ok >= 1, JSON.stringify(stats));
  assert.equal(stats.batches_failed + stats.batches_unknown, 0);
  const out = JSON.parse(
    execFileSync(bin, ["query", "--dir", stream, "--filter", "resource.host.name = 'node-1'", "--json"], {
      encoding: "utf8",
    }),
  );
  assert.equal(out.coverage, "complete");
  assert.equal(out.records.length, 10);
  assert.equal(out.records[0].service, "api");
});
