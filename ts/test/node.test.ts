import { test } from "node:test";
import assert from "node:assert/strict";
import { execFileSync } from "node:child_process";
import { mkdtempSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { defineEvent, encodeAttributes, encodeResource } from "../src/index.ts";
import { Sink, versionLess } from "../src/node.ts";

const UpstreamTimeout = defineEvent<{ "http.route": string; latency_ms: number }>("http.upstream_timeout", "error");

test("attribute values encode per the data model", () => {
  assert.equal(
    encodeAttributes({ s: "x", i: 7, f: 1.5, nan: NaN, b: true, big: 1796028773002000001n, raw: new Uint8Array([0, 1, 2, 3]), list: [1, 2] }),
    '{"s":"x","i":7,"f":1.5,"nan":{"@t":"f64","v":"NaN"},"b":true,"big":1796028773002000001,"raw":{"@t":"bytes","v":"AAECAw=="},"list":[1,2]}',
  );
  assert.equal(encodeAttributes({ bad: null as unknown as string }), undefined);
  assert.equal(encodeAttributes({ bad: { nested: 1 } as unknown as string }), undefined);
  assert.ok(versionLess("0.1.9", "0.2.0") && !versionLess("0.2.0", "0.2.0"));
});

test("logger round trip through the clio CLI", { skip: !process.env.CLIO_BIN }, async () => {
  const bin = process.env.CLIO_BIN!;
  const stream = join(mkdtempSync(join(tmpdir(), "clio-ts-")), "stream");
  const sink = new Sink({ stream, binary: bin, flushIntervalMs: 50 });
  const api = sink.logger({ service: "api", attributes: { "host.name": "node-1" } });
  for (let i = 0; i < 10; i++) assert.ok(api.error("upstream timeout", { i }));
  assert.ok(api.event(UpstreamTimeout, { "http.route": "/v1", latency_ms: 900 }));
  assert.ok(api.scope("http").info("scoped"));
  assert.equal(api.info("bad", { x: undefined as unknown as string }), false);
  // A copied descriptor is not a declared event; Map attributes are invalid.
  assert.equal(api.event({ ...UpstreamTimeout, name: "forged" } as typeof UpstreamTimeout, { "http.route": "/x", latency_ms: 1 }), false);
  assert.equal(
    sink.logger({ service: "x", attributes: new Map([["a", 1]]) as unknown as Record<string, number> }).info("m"),
    false,
  );
  await sink.close();
  const stats = sink.stats();
  assert.equal(stats.enqueued, 12);
  assert.equal(stats.dropped, 3);
  assert.ok(stats.batches_ok >= 1, JSON.stringify(stats));
  assert.equal(stats.batches_failed + stats.batches_unknown, 0);
  const out = JSON.parse(
    execFileSync(bin, ["query", "--dir", stream, "--filter", "resource.host.name = 'node-1'", "--json"], {
      encoding: "utf8",
    }),
  );
  assert.equal(out.coverage, "complete");
  assert.equal(out.records.length, 12);
  assert.equal(out.records[10].code, "http.upstream_timeout");
  assert.equal(out.records[11].fields["scope.name"], "http");
});

test("invalid input is rejected, not loosely serialized", () => {
  let deep: unknown = 1;
  for (let i = 0; i < 9; i++) deep = [deep];
  assert.equal(encodeAttributes({ deep: deep as number }), undefined);
  assert.equal(encodeAttributes({ big: 2 ** 60 }), undefined);
  assert.equal(encodeAttributes({ big: 2n ** 63n }), undefined);
  assert.equal(encodeAttributes({ s: "\ud800" }), undefined);
  assert.equal(encodeAttributes(new Date() as unknown as Record<string, number>), undefined);
  assert.equal(
    encodeResource({ service: "api", attributes: { "service.name": 7 } }),
    '{"resource":{"attributes":{"service.name":"api"}}}',
  );
  assert.equal(encodeResource({ service: "" }), undefined);
  assert.throws(() => defineEvent("", "error"));
});
