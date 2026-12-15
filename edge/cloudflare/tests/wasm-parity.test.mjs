import test from "node:test";
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { module, wasm, query, hash } from "./runtime.mjs";

test("native normalized query and RFC 8785 hash, envelope projection", () => {
  const { query: q, query_hash } = wasm.query(query);
  assert.equal(q.depth, "summary");
  const canonical = JSON.stringify(q, [
    "budget",
    "deadline_ms",
    "depth",
    "encoding",
    "from_ms",
    "max_bytes",
    "max_groups",
    "max_rows",
    "max_targets",
    "mode",
    "op",
    "operation",
    "range",
    "targets",
    "to_ms",
    "v",
  ]);
  assert.equal(query_hash, "sha256:" + hash(canonical));
  assert.throws(() => wasm.query({ ...query, v: 2 }));
  const envelope = JSON.parse(
    readFileSync(new URL("../../../contracts/batch-envelope-v1.json", import.meta.url)),
  ).examples[0];
  assert.deepEqual(wasm.batch(envelope, 2).partition, {
    node: "edge",
    resolution: "l1",
    range: query.range,
    signal: "logs",
  });
  assert.throws(() => wasm.batch(envelope, 1));
});
test("suffix watermarks, histogram guard, count intervals and measurement health", () => {
  const rows = [1, 2, 3].map((ts_ms) => ({ ts_ms, service: "api", level: "info", msg: "x" }));
  const logs = wasm.logs([{ node_id: "a", stream_id: "s", rows, discard_max_ts: 1 }], 1, 1024);
  assert.deepEqual(logs.rows, [rows[2]]);
  assert.equal(logs.discard_max_ts, 2);
  const p = {
    count: 1,
    failures: 0,
    min: 0,
    max: 0,
    sum: 0,
    histogram: { count: 1, zero_count: 1, max: 0, min: 0, sum: 0, scale: 2 },
  };
  const result = wasm.aggregate([p, p]);
  assert.equal(result.histogram.count, 2);
  assert.equal(result.count, 2);
  p.histogram.scale = -2147483648;
  assert.throws(() => wasm.aggregate([p]));
  const top = wasm.errors(
    [
      { node_id: "a", counts: { error: 5 }, omitted_upper_bound: 0 },
      { node_id: "b", counts: {}, omitted_upper_bound: 2 },
    ],
    1,
  );
  assert.deepEqual(top.items, [{ group: "error", count_lo: 5, count_hi: 7, rank_certain: false }]);
  const input = {
    coverage: "complete",
    freshness_ms: 0,
    max_stale_ms: 1,
    probe_failed: false,
    critical_episode_open: false,
    warning_episode_open: false,
    observed_requests: 0,
  };
  assert.deepEqual(wasm.status(input), {
    state: "unknown",
    measurement_health: "healthy",
    reasons: ["no_recent_observations"],
  });
  assert.equal(wasm.status({ ...input, coverage: "partial", probe_failed: true }).state, "unhealthy");
});
test("fragment identity permits same-ms chunks and rejects duplicates and L0 overlap", () => {
  const partition = { node: "edge", signal: "logs", resolution: "l1", range: query.range };
  const a = { partition, batch_id: "a" };
  assert.ok(wasm.disjoint([a, { partition, batch_id: "b" }]));
  assert.throws(() => wasm.disjoint([a, a]));
  assert.throws(() => wasm.disjoint([a, { partition: { ...partition, resolution: "l0" } }]));
});
test("ABI rejects stale, interior, out-of-range and malformed input and bounds live memory", async () => {
  const a = (await WebAssembly.instantiate(module)).exports;
  const bad = (p, n) => {
    const out = a.clio_validate_query_v1(p, n);
    const len = new DataView(a.memory.buffer).getUint32(out, true);
    const result = JSON.parse(new TextDecoder().decode(new Uint8Array(a.memory.buffer, out + 4, len)));
    assert.equal(a.clio_free(out, len + 4), 1);
    return result.error;
  };
  const p = a.clio_alloc(8);
  assert.equal(bad(p, 8), "invalid_json");
  for (const [ptr, len] of [
    [p + 1, 1],
    [p, 9],
    [0, 1],
    [-1, -1],
  ])
    assert.equal(bad(ptr, len), "invalid_buffer");
  assert.equal(a.clio_free(p, 1), 0);
  assert.equal(a.clio_free(p, 8), 1);
  assert.equal(a.clio_free(p, 8), 0);
  assert.equal(bad(p, 1), "invalid_buffer");
  assert.equal(a.clio_alloc(1048577), 0);
  const ptrs = Array.from({ length: 8 }, () => a.clio_alloc(1048576));
  assert.ok(ptrs.every(Boolean));
  assert.equal(a.clio_alloc(1), 0);
  for (const ptr of ptrs) assert.ok(a.clio_free(ptr, 1048576));
});

test("normalization expansion is capped and bridge buffers are reclaimed on error", async () => {
  const a = (await WebAssembly.instantiate(module)).exports;
  const prefix = '{"v":1,"operation":{"op":"logs","contains":"';
  const suffix = '"},"range":{"from_ms":1,"to_ms":2}}';
  const raw = new TextEncoder().encode(
    prefix + "x".repeat(1048576 - prefix.length - suffix.length) + suffix,
  );
  const p = a.clio_alloc(raw.length);
  new Uint8Array(a.memory.buffer, p, raw.length).set(raw);
  const out = a.clio_validate_query_v1(p, raw.length);
  const len = new DataView(a.memory.buffer).getUint32(out, true);
  assert.equal(
    JSON.parse(new TextDecoder().decode(new Uint8Array(a.memory.buffer, out + 4, len))).error,
    "output_limit",
  );
  assert.equal(a.clio_free(p, raw.length), 1);
  assert.equal(a.clio_free(out, len + 4), 1);
  for (let i = 0; i < 1100; i++) assert.throws(() => wasm.query({ v: 2 }));
  assert.ok(wasm.query(query).query_hash);
});

test("exact aggregate identity and bounded record columns", () => {
  const exact = { count: 1, failures: 0, samples: 1, sum: 9007199254740992, sum_exact: "9007199254740993" };
  const empty = { count: 0, failures: 0, samples: 0, sum: 0 };
  assert.equal(wasm.aggregate([empty, exact, exact]).sum_exact, "18014398509481986");
  assert.equal(wasm.aggregate([exact, { ...exact, sum_exact: undefined }]).sum_exact, undefined);
  const cols = Array.from({ length: 32 }, (_, i) => String(i).padStart(128, "a"));
  assert.deepEqual(wasm.columns(cols, []).cols, cols);
  assert.throws(() => wasm.columns([...cols, "extra"], []));
});
