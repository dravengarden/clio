import test from "node:test";
import assert from "node:assert/strict";
import { runtime, batch, item, tokens } from "./runtime.mjs";
import { ClioDoorbellDO } from "../../../rust/target/edge/doorbell.js";
import { uint } from "../../../rust/target/edge/cost.js";

class Socket {
  frames = [];
  serializeAttachment(v) {
    this.state = structuredClone(v);
  }
  deserializeAttachment() {
    return structuredClone(this.state);
  }
  send(frame) {
    this.frames.push(JSON.parse(frame));
  }
  close(code) {
    this.code = code;
  }
}
function setup() {
  const rt = runtime();
  const sockets = [],
    storage = new Map();
  const ctx = {
    getWebSockets: () => sockets,
    acceptWebSocket: (ws) => sockets.push(ws),
    storage: { get: (k) => storage.get(k), put: (k, v) => storage.set(k, v) },
    blockConcurrencyWhile: (f) => f(),
    setWebSocketAutoResponse: (pair) => {
      ctx.auto = pair;
    },
  };
  globalThis.WebSocketPair = class {
    0 = new Socket();
    1 = new Socket();
  };
  globalThis.WebSocketRequestResponsePair = class {
    constructor(a, b) {
      this.request = a;
      this.response = b;
    }
  };
  const Native = globalThis.Response;
  globalThis.Response = class extends Native {
    static [Symbol.hasInstance](object) {
      return object instanceof Native;
    }
    constructor(body, init) {
      if (init?.status === 101) return { status: 101, webSocket: init.webSocket };
      super(body, init);
    }
  };
  const fresh = () => new ClioDoorbellDO(ctx, rt.env);
  rt.env.DOORBELL = { idFromName: (x) => x, get: () => fresh() };
  rt.env.DOORBELL_NODES = ["example/edge"];
  const upgrade = (node = "edge", role = "doorbell") =>
    rt.call("doorbell?node_id=" + node, role, undefined, { Upgrade: "websocket" });
  return {
    ...rt,
    sockets,
    fresh,
    upgrade,
    ctx,
    restore: () => {
      globalThis.Response = Native;
    },
  };
}
test("default-off scoped hibernation, coalescing, auto-response and frame rejection", async (t) => {
  const { ctx, env, upgrade, sockets, call, fresh, restore } = setup();
  t.after(restore);
  assert.equal((await upgrade()).status, 404);
  env.ENABLE_DOORBELL = true;
  assert.equal((await upgrade("bad")).status, 403);
  assert.equal((await upgrade("other")).status, 404);
  assert.equal((await upgrade("edge", "relay_drainer")).status, 403);
  assert.equal((await upgrade()).status, 101);
  assert.equal(ctx.auto.request, "ping");
  assert.equal(ctx.auto.response, "pong");
  const [ws] = sockets;
  assert.equal(ws.state.tenant_id, "example");
  assert.equal(ws.state.rate.count, 1);
  for (const batch_id of ["a", "b"]) await call("relay/push", "relay_producer", batch({ batch_id }));
  assert.deepEqual(ws.frames, [
    { type: "wake", tenant_id: "example", node_id: "edge", reason: "pending", seq: 1 },
  ]);
  fresh().webSocketMessage(ws, "unexpected");
  assert.equal(ws.code, 1008);
});
test("active and upgrade caps survive object recreation and disconnects", async (t) => {
  const { env, upgrade, sockets, restore } = setup();
  t.after(restore);
  env.ENABLE_DOORBELL = true;
  for (let i = 0; i < 4; i++) assert.equal((await upgrade()).status, 101);
  assert.equal((await upgrade()).status, 429);
  for (let i = 0; i < 12; i++) {
    sockets.length = 0;
    assert.equal((await upgrade()).status, 101);
  }
  sockets.length = 0;
  assert.equal((await upgrade()).status, 429);
});
test("atomic cost breaker and actual settlement preserve lossless counters", async () => {
  const { env, db, call, send, push } = runtime({ LIMITS: '{"r2_class_a_ops":"1"}' });
  const results = await Promise.all(["a", "b"].map((batch_id) => send(push(batch({ batch_id })))));
  assert.deepEqual(results.map((r) => r.status).sort(), [200, 429]);
  const denied = results.find((r) => r.status === 429);
  assert.ok(denied.headers.get("Retry-After"));
  assert.ok(results.find((r) => r.ok).headers.get("X-Clio-Cost-Warning"));
  env.LIMITS = '{"r2_class_a_ops":"2"}';
  await send(push(batch()));
  const row = db.prepare("select * from cost_windows").get();
  assert.equal(row.r2_class_a_ops, "1");
  assert.equal(row.r2_stored_bytes, String(batch().envelope.encoded_bytes));
  assert.ok(BigInt(row.d1_rows_written) < 128n);
  db.exec("update cost_windows set worker_requests='9007199254740992'");
  const usage = await (await call("usage", "operator_usage")).json();
  assert.equal(usage.counters.worker_requests, "9007199254740993");
  assert.equal(usage.authority, "estimated");
  assert.throws(() => uint(9007199254740992));
  assert.throws(() => uint("18446744073709551616"));
  assert.throws(() => uint("-1"));
});
test("only explicit schema-verified JSON alerts use a separately capped lane", async () => {
  const { env, store, call, send, push } = runtime({
    LIMITS: '{"worker_requests":"0"}',
    EMERGENCY_LIMITS: '{"worker_requests":"1"}',
  });
  const alert = batch({ tier: "l3_alert" }, [{ ...item, severity: "error" }]);
  assert.equal((await store(alert)).status, 429);
  env.AUTH = JSON.stringify(tokens.map((t) => ({ ...t, allow_emergency_l3_alert: true })));
  assert.equal((await store(batch())).status, 429);
  assert.equal((await send(push(alert))).status, 429);
  assert.equal((await call("relay/push", "relay_producer", batch({ tier: "l3_alert" }))).status, 422);
  assert.equal((await store(alert)).status, 200);
  assert.equal((await store(alert)).status, 429);
});
test("operator reconciliation, complete counter set, stale/conflicting snapshots and preserved deltas", async () => {
  const { call } = runtime();
  const { counters, window_start_ms, window_end_ms } = await (
    await call("usage", "operator_usage")
  ).json();
  const input = {
    provider: "example",
    account_id: "account",
    resource_id: "resource",
    window_start_ms,
    window_end_ms,
    snapshot_id: "first",
    revision: "9007199254740993",
    complete: true,
    counters,
    reported_local: { worker_requests: 1 },
  };
  const reconcile = (override = {}, role = "operator_usage") =>
    call("usage/reconcile", role, { ...input, ...override });
  assert.equal((await reconcile({}, "query_read")).status, 403);
  assert.equal((await reconcile({ counters: { worker_requests: "8" } })).status, 400);
  const result = await (await reconcile()).json();
  assert.equal(result.authority, "authoritative");
  assert.equal(result.deduplicated, false);
  assert.ok(BigInt(result.unreported.worker_requests) > 0n);
  assert.equal((await (await reconcile()).json()).deduplicated, true);
  assert.equal((await reconcile({ complete: false })).status, 409);
  assert.equal((await reconcile({ snapshot_id: "second", revision: 1 })).status, 409);
  const next = await (
    await reconcile({ snapshot_id: "second", revision: "9007199254740994", complete: false })
  ).json();
  assert.equal(next.authority, "metered");
});

test("provider offsets cannot absorb in-flight refundable reservations", async () => {
  const { bucket, call, send, push } = runtime();
  let during;
  bucket.before = async () => {
    during = await (await call("usage", "operator_usage")).json();
  };
  assert.equal((await send(push(batch()))).status, 200);
  assert.equal(during.counters.r2_stored_bytes, "0");
  assert.equal(
    JSON.parse(during.windows[0].reserved).r2_stored_bytes,
    String(batch().envelope.encoded_bytes),
  );
  const after = await (await call("usage", "operator_usage")).json();
  assert.equal(after.counters.r2_stored_bytes, String(batch().envelope.encoded_bytes));
  assert.equal(JSON.parse(after.windows[0].reserved).r2_stored_bytes, "0");
});
