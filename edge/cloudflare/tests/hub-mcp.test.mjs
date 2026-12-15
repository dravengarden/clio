import test from "node:test";
import assert from "node:assert/strict";
import { runtime, batch, item, query, wasm } from "./runtime.mjs";

test("Hub dedicated producer scope, encoding negotiation, strict tier schemas and row caps", async () => {
  const { db, call, store } = runtime();
  assert.equal((await call("import/batch", "relay_producer", batch())).status, 403);
  assert.equal((await call("import/batch", "invalid", batch())).status, 401);
  assert.equal((await store(batch({ node_id: "spoof" }))).status, 403);
  assert.equal((await store(batch({ tier: "raw_relay" }))).status, 403);
  assert.equal((await store(batch({ payload_encoding: "zstd_json" }))).status, 415);
  assert.equal(
    (await store(batch({ tier: "l3_alert" }, [{ ...item, severity: "error", msg: "raw" }]))).status,
    422,
  );
  assert.equal((await store(batch({ tier: "l3_alert" }))).status, 422);
  assert.equal((await store(batch({}, Array(5000).fill(item)))).status, 413);
  assert.equal(db.prepare("select count(*) n from hub_receipts").get().n, 0);
  const caps = await (await call("capabilities", "query_read")).json();
  assert.deepEqual(caps.supported_import_encodings, ["json"]);
  assert.equal(caps.node, "summary");
});
test("atomic receipt gating, same-ms fragments, immutable query tenant and isolation", async () => {
  const rt = runtime();
  const receipts = await Promise.all([1, 2].map(async () => (await rt.store(batch())).json()));
  assert.deepEqual(receipts.map((r) => r.deduplicated).sort(), [false, true]);
  assert.equal((await rt.store(batch({}, [{ ...item, count: 4 }]))).status, 409);
  assert.equal((await rt.store(batch({ batch_id: "b" }, [{ ...item, count: 3 }]))).status, 200);
  assert.equal((await rt.store(batch({ batch_id: "c" }, [{ ...item, ts_ms: 4 }]))).status, 200);
  const result = await (await rt.query({ ...query, tenant_id: "another" })).json();
  assert.equal(result.query_hash, wasm.query({ ...query, tenant_id: "example" }).query_hash);
  assert.equal(result.data.groups[0].count, 5);
  assert.equal(result.telemetry_untrusted, true);
  assert.equal((await (await rt.call("query", "different", query)).json()).data.groups[0].count, 0);
  const status = await (await rt.query({ ...query, operation: { op: "status" } })).json();
  assert.equal(status.data.services[0].state, "unknown");
  const logs = await (await rt.query({ ...query, operation: { op: "logs" } })).json();
  assert.equal(logs.data.rows.length, 2);
  const columnar = await (
    await rt.query({ ...query, encoding: "rows", operation: { op: "logs" } })
  ).json();
  assert.equal(columnar.data.cols[0], "ts_ms");
  assert.equal(columnar.data.rows[0][0], 1);
  const errors = await (await rt.query({ ...query, operation: { op: "errors.top" } })).json();
  assert.equal(errors.data.ranking_exact, true);
});
test("receipt rollback on failed contribution and no duplicate additions across buckets", async () => {
  const { store, db } = runtime();
  db.exec(
    "CREATE TRIGGER stop BEFORE INSERT ON hub_contributions BEGIN SELECT RAISE(ABORT,'stop'); END",
  );
  const b = batch({}, [item, { ...item, ts_ms: 300001 }]);
  assert.equal((await store(b)).status, 503);
  assert.equal(db.prepare("select count(*) n from hub_receipts").get().n, 0);
  db.exec("DROP TRIGGER stop");
  await store(b);
  await store(b);
  assert.equal(db.prepare("select count(*) n from hub_contributions").get().n, 2);
});
test("opt-in MCP transport and compact read-only tools", async () => {
  const { call, env } = runtime({ ENABLE_MCP: false });
  const send = (msg, headers) => call("mcp", "query_read", { jsonrpc: "2.0", ...msg }, headers);
  const list = { method: "tools/list", id: 1 };
  assert.equal((await send(list)).status, 404);
  env.ENABLE_MCP = true;
  assert.equal((await call("mcp", "query_read")).status, 405);
  assert.equal((await send(list, { Origin: "https://cross.example.org" })).status, 403);
  assert.equal((await send(list, { "MCP-Protocol-Version": "bad" })).status, 400);
  assert.equal((await send({ method: "notifications/initialized" })).status, 202);
  const { result } = await (
    await send(list, { "MCP-Protocol-Version": "2024-11-05", Origin: "https://example.org" })
  ).json();
  assert.deepEqual(
    result.tools.map((t) => t.name),
    ["clio_describe", "clio_status", "clio_query", "clio_evidence", "clio_job"],
  );
  for (const tool of result.tools) {
    const msg = { method: "tools/call", id: 2, params: { name: tool.name, arguments: query } };
    const payload = (await (await send(msg)).json()).result.content;
    assert.equal(payload.length, 1);
    assert.equal(JSON.parse(payload[0].text).telemetry_untrusted, true);
    if (tool.name === "clio_describe") assert.ok(Buffer.byteLength(payload[0].text) <= 1024);
  }
});
test("federation enforces HTTPS without redirects and rejects Hub/L0 overlap", async (t) => {
  const rt = runtime();
  await rt.store(batch());
  const q = { ...query, targets: { mode: "ids", ids: ["local", "live"] } };
  const target = { node_id: "other", tenant_id: "example", url: "http://example.org", token: "example" };
  const run = () => {
    rt.env.TARGETS = JSON.stringify({ live: target });
    return rt.query(q);
  };
  assert.equal((await run()).status, 403);
  target.url = "https://example.org";
  let redirect = true;
  const mock = t.mock.method(globalThis, "fetch", async (url, init) => {
    if (redirect) throw TypeError("redirect");
    return Response.json({
      v: 1,
      op: "aggregate",
      resolution: "l0",
      coverage: "complete",
      data: { groups: [{ count: 3, failures: 0 }] },
    });
  });
  assert.equal((await (await run()).json()).coverage, "partial");
  assert.equal(mock.mock.calls[0].arguments[1].redirect, "error");
  redirect = false;
  assert.equal((await (await run()).json()).data.groups[0].count, 5);
  target.node_id = "edge";
  assert.equal((await run()).status, 422);
});

test("live L0 exact sums require capability and summary targets reject raw fields", async (t) => {
  const rt = runtime();
  rt.env.TARGETS = JSON.stringify({
    live: { node_id: "other", tenant_id: "example", url: "https://example.org", token: "example" },
  });
  const q = { ...query, operation: { op: "aggregate", metric_field: "bytes" } };
  assert.equal((await rt.query(q)).status, 422);
  let features = ["sum_exact_v1"];
  t.mock.method(globalThis, "fetch", async (url) =>
    url.pathname === "/v1/capabilities"
      ? Response.json({ features })
      : Response.json({
          v: 1,
          op: "aggregate",
          resolution: "l0",
          coverage: "complete",
          data: { groups: [{ count: 1, failures: 0, samples: 1, sum: 9007199254740992, sum_exact: "9007199254740993" }] },
        }),
  );
  const run = async () => (await rt.query({ ...q, targets: { mode: "ids", ids: ["live"] } })).json();
  assert.equal((await run()).data.groups[0].sum_exact, "9007199254740993");
  features = [];
  assert.equal((await run()).data.groups[0].sum_exact, undefined);
});

test("assertions require explicit live capability before HTTPS forwarding", async (t) => {
  const rt = runtime();
  const caps = await (await rt.call("capabilities", "query_read")).json();
  assert.equal(caps.assertions_v1, false);
  const operation = { op: "assertions", mode: "latest" };
  assert.equal((await rt.query({ ...query, operation })).status, 422);
  rt.env.TARGETS = JSON.stringify({ live: { node_id: "other", tenant_id: "example", url: "https://example.org", token: "example" } });
  let ready = false;
  let calls = 0;
  t.mock.method(globalThis, "fetch", async (url, init) => {
    assert.equal(init.redirect, "error");
    if (url.pathname === "/v1/capabilities") return Response.json({ features: ready ? ["assertions_v1"] : [] });
    calls++;
    return Response.json({ v: 1, op: "assertions", resolution: "l0", coverage: "complete", data: { assertions: [] } });
  });
  const input = { ...query, operation, targets: { mode: "ids", ids: ["live"] } };
  assert.equal((await rt.query(input)).status, 422);
  assert.equal(calls, 0);
  ready = true;
  assert.equal((await rt.query(input)).status, 200);
  assert.equal(calls, 1);
});
