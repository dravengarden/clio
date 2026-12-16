import test from "node:test";
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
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
    ["vela_describe", "vela_status", "vela_query", "vela_evidence", "vela_job"],
  );
  for (const tool of result.tools) {
    const msg = { method: "tools/call", id: 2, params: { name: tool.name, arguments: query } };
    const payload = (await (await send(msg)).json()).result.content;
    assert.equal(payload.length, 1);
    assert.equal(JSON.parse(payload[0].text).telemetry_untrusted, true);
    if (tool.name === "vela_describe") assert.ok(Buffer.byteLength(payload[0].text) <= 1024);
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

const live = { live: { node_id: "other", tenant_id: "example", url: "https://example.org", token: "example" } };
const frontier = JSON.parse(
  readFileSync(new URL("../../../contracts/snapshot-frontier-v1.json", import.meta.url)),
).examples[0];
test("snapshots never run on local summaries and cost no extra D1, R2 or DO operation", async (t) => {
  const rt = runtime();
  const caps = await (await rt.call("capabilities", "query_read")).json();
  for (const f of ["snapshot_v1", "assertion_joins_v1", "raw_l0_import_v1"]) assert.equal(caps[f], false);
  const fetched = t.mock.method(globalThis, "fetch", async () => assert.fail("no remote call"));
  const statements = [];
  rt.env.DB.hook = (when, list) => when === "before" && statements.push(...list.map((s) => s.query));
  for (const extra of [{ capture_snapshot: true }, { snapshot: frontier }])
    for (const targets of [undefined, { mode: "local" }, { mode: "ids", ids: ["local", "live"] }])
      assert.equal((await rt.query({ ...query, ...extra, targets })).status, 422);
  assert.equal(fetched.mock.callCount(), 0);
  assert.equal(statements.filter((q) => /hub_|relay_|artifact/.test(q)).length, 0);
  assert.equal(rt.bucket.data.size, 0);
  const tampered = { ...frontier, as_of_ms: frontier.as_of_ms + 1 };
  const ids = { mode: "ids", ids: ["live"] };
  assert.equal((await rt.query({ ...query, snapshot: tampered, targets: ids })).status, 422);
});

test("snapshot capture and replay reach only a live HTTPS leaf advertising snapshot_v1", async (t) => {
  const rt = runtime();
  rt.env.TARGETS = JSON.stringify(live);
  let features = ["sum_exact_v1"],
    answer = {},
    sent = [];
  t.mock.method(globalThis, "fetch", async (url, init) => {
    assert.equal(url.protocol, "https:");
    assert.equal(init.redirect, "error");
    if (url.pathname === "/v1/capabilities") return Response.json({ features });
    sent.push(JSON.parse(init.body));
    return Response.json({
      v: 1, op: "records", resolution: "l0", coverage: "complete", reasons: [], data: { rows: [] }, ...answer,
    });
  });
  const ask = { ...query, operation: { op: "records" }, targets: { mode: "ids", ids: ["live"] } };
  const capture = { ...ask, capture_snapshot: true };
  assert.equal((await rt.query(capture)).status, 422);
  assert.equal(sent.length, 0);

  features = ["snapshot_v1"];
  assert.equal((await rt.query(capture)).status, 422, "a leaf must report its snapshot status");
  answer = { snapshot_status: "reproducible", snapshot: frontier, next: { cursor: "page" } };
  const first = await (await rt.query(capture)).json();
  assert.equal(first.snapshot_status, "reproducible");
  assert.equal(first.coverage, "complete");
  assert.equal(first.next.cursor, "page");
  assert.equal(first.snapshot.targets[0].target_id, "live");
  assert.equal(first.snapshot.targets[0].node_id, frontier.targets[0].node_id);
  assert.equal(first.snapshot.semantic_hash, first.semantic_hash);
  assert.equal(first.query_hash, wasm.query({ ...capture, tenant_id: "example" }).query_hash);
  assert.equal(sent.at(-1).capture_snapshot, true);

  answer = { snapshot_status: "reproducible" };
  const replay = { ...ask, snapshot: first.snapshot, budget: { max_rows: 7 } };
  const again = await (await rt.query(replay)).json();
  assert.equal(again.snapshot_status, "reproducible");
  assert.equal(again.semantic_hash, first.semantic_hash);
  const slice = sent.at(-1).snapshot;
  assert.equal(slice.semantic_hash, undefined);
  assert.deepEqual(slice, frontier);
  // The leaf bound its cursor to its own stamped frontier; the slice still matches it.
  const { tenant_id: _t, ...base } = wasm.query(sent.at(-1)).query;
  const own = wasm.lift(frontier, "local", "sha256:" + "0".repeat(64));
  assert.equal(
    wasm.query({ ...base, snapshot: own }).query_hash,
    wasm.query({ ...base, snapshot: slice }).query_hash,
  );

  answer = { snapshot_status: "snapshot_expired", snapshot_reasons: ["generation_missing"] };
  const expired = await (await rt.query(replay)).json();
  assert.equal(expired.coverage, "partial");
  assert.deepEqual(expired.snapshot_reasons, ["live:generation_missing"]);
  assert.ok(expired.reasons.includes("snapshot_expired"));

  const calls = sent.length;
  const other = await (await rt.query({ ...replay, operation: { op: "records", filter: "severity >= 17" } })).json();
  assert.equal(other.coverage, "unavailable");
  assert.deepEqual(other.snapshot_reasons, ["semantic_hash_mismatch"]);
  assert.equal(sent.length, calls);
  const denied = { ...capture, targets: { mode: "ids", ids: ["unknown"] } };
  assert.equal((await rt.query(denied)).status, 403);
});

test("assertion joins require assertion_joins_v1 before HTTPS forwarding", async (t) => {
  const rt = runtime();
  rt.env.TARGETS = JSON.stringify(live);
  let features = ["assertions_v1"],
    calls = 0;
  t.mock.method(globalThis, "fetch", async (url) => {
    if (url.pathname === "/v1/capabilities") return Response.json({ features });
    calls++;
    return Response.json({ v: 1, op: "assertions", resolution: "l0", coverage: "complete", data: {} });
  });
  const ask = (operation, ids = ["live"]) =>
    rt.query({ ...query, operation: { op: "assertions", key: "review", ...operation }, targets: { mode: "ids", ids } });
  const value_filter = { state: "active" };
  const joins = [
    { mode: "semi_join", left: "records", value_filter },
    { mode: "left_join", left: "traces" },
  ];
  for (const join of joins) assert.equal((await ask(join)).status, 422);
  assert.equal(calls, 0);
  assert.equal((await ask({ mode: "latest" })).status, 200);
  features.push("assertion_joins_v1");
  for (const join of joins) assert.equal((await ask(join)).status, 200);
  assert.equal(calls, 3);
  assert.equal((await ask(joins[0], ["local"])).status, 422);
});
