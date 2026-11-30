import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import test from "node:test";
import {
  EpisodeBudget,
  ServiceBindingTransport,
  d1Rotate,
  redactString,
  validateEvent,
  validateVerdict,
  type Event,
} from "../src/index.ts";

const loadFixture = (name: string): unknown =>
  JSON.parse(readFileSync(new URL(`../../contracts/fixtures/${name}`, import.meta.url), "utf8"));

test("validates shared cross-language fixtures", () => {
  assert.equal(validateEvent(loadFixture("valid-event-critical.json")), null);
  assert.equal(validateEvent(loadFixture("invalid-event-empty-title.json")), "invalid title");
  assert.equal(validateVerdict(loadFixture("valid-verdict.json")), null);
});

test("redacts tokens and URL userinfo", () => {
  const out = redactString("Bearer abcdefghijk12345 api_key=sk-1234567890abcdef https://user:pass@host.test/x");
  assert(!out.includes("abcdefghijk12345"));
  assert(!out.includes("sk-1234567890abcdef"));
  assert(!out.includes("pass@"));
  assert(out.includes("https://[REDACTED]@host.test/x"));
});

test("EpisodeBudget deduplicates and enforces quota", () => {
  const b = new EpisodeBudget(60_000, 3_600_000, 2);
  assert.equal(b.admit("a", 1000), "allow");
  assert.equal(b.admit("a", 5000), "deduplicated");
  assert.equal(b.admit("b", 6000), "allow");
  assert.equal(b.admit("c", 7000), "quota_exceeded");
});

test("ServiceBindingTransport sends sanitized event", async () => {
  let received: Request | null = null;
  const tx = new ServiceBindingTransport(
    {
      async fetch(req: Request) {
        received = req;
        return new Response(JSON.stringify({ accepted: true }), { status: 202 });
      },
    },
    "https://receiver.example.test/api/events",
    "secret-tok",
  );
  const ev = loadFixture("valid-event-critical.json") as Event;
  await tx.send(ev);
  assert(received);
  assert.equal((received as Request).headers.get("authorization"), "Bearer secret-tok");
  assert.equal((received as Request).headers.get("idempotency-key"), ev.id);
});

test("d1Rotate runs bounded chunks and stops early when drained", async () => {
  const counts = [500, 500, 120];
  let idx = 0;
  const fakeDb = {
    prepare(sql: string) {
      assert.match(sql, /DELETE FROM provider_calls/);
      return {
        bind() {
          return {
            async run() {
              return { meta: { changes: counts[idx++] ?? 0 } };
            },
          };
        },
      };
    },
  };
  const report = await d1Rotate(fakeDb, { table: "provider_calls", tsColumn: "created_at_ms", cutoff: 1000, batchSize: 500, maxBatches: 10 });
  assert.deepEqual(report, { table: "provider_calls", deletedRows: 1120, batchesRun: 3, hasMore: false });
});
