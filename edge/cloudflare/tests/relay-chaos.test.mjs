import test from "node:test";
import assert from "node:assert/strict";
import { runtime, batch, hash, item, tokens } from "./runtime.mjs";

test("native ingress identity, digest, MIME and length binding, JSON compatibility", async () => {
  const { call, push, send, bucket, db, sweep } = runtime();
  const b = batch();
  for (const headers of [
    { "Content-Length": "1" },
    { "Content-Type": "application/zstd" },
    { "X-Clio-Batch-Envelope": "{" },
  ])
    assert.ok([400, 422].includes((await send(push(b, headers))).status));
  const missing = push(b);
  missing.headers.delete("Content-Length");
  assert.equal((await send(missing)).status, 422);
  assert.equal((await send(push(batch({ payload_sha256: "0".repeat(64) })))).status, 422);
  bucket.size = 42;
  assert.equal((await send(push(b))).status, 422);
  assert.equal(db.prepare("select slots from tenant_quotas").get().slots, "0");
  await sweep();
  assert.equal(bucket.data.size, 0);
  delete bucket.size;
  const req = push(b);
  assert.equal((await send(req)).status, 200);
  assert.equal(bucket.stream, req.body);
  assert.equal((await (await call("relay/push", "relay_producer", b)).json()).deduplicated, true);
  assert.equal((await send(push(batch({}, [{ ...item, count: 3 }])))).status, 409);
  assert.equal((await call("relay/push", "relay_drainer", b)).status, 403);
  assert.equal((await send(push(batch({ batch_id: "b", payload_encoding: "zstd_json" })))).status, 200);
  assert.equal(bucket.data.size, 2);
});
test("concurrent reservations never over-admit tenant slots or bytes", async () => {
  for (const limits of [
    { TENANT_SLOTS: "1" },
    { TENANT_BYTES: String(batch().envelope.encoded_bytes) },
  ]) {
    const { send, push, bucket } = runtime(limits);
    const result = await Promise.all(["a", "b", "c"].map((batch_id) => send(push(batch({ batch_id })))));
    assert.deepEqual(result.map((r) => r.status).sort(), [200, 429, 429]);
    assert.equal(bucket.data.size, 1);
  }
});
test("simultaneous same identity retires only losing uploads", async () => {
  const { send, push, db, bucket, sweep } = runtime();
  const result = await Promise.all([1, 2].map(() => send(push(batch()))));
  assert.deepEqual(
    await Promise.all(result.map(async (r) => (await r.json()).deduplicated)).then((a) => a.sort()),
    [false, true],
  );
  await sweep();
  assert.equal(bucket.data.size, 1);
  assert.equal(db.prepare("select slots from tenant_quotas").get().slots, "1");
});
test("expired lease, delayed ACK and durable generations survive row recreation", async () => {
  const { send, push, db, bucket, ack, lease } = runtime();
  db.exec("update relay_lease_seq set generation='9007199254740992'");
  await send(push(batch()));
  const original = await lease();
  assert.equal(original.lease_id, "9007199254740993");
  assert.equal(await lease(), null);
  assert.equal((await ack({ ...original, payload_sha256: "a" })).status, 409);
  db.exec("update relay_batches set lease_expires_ms=0");
  assert.equal((await ack(original)).status, 409);
  const current = await lease();
  assert.equal(current.lease_id, "9007199254740994");
  assert.equal((await ack(original)).status, 409);
  let retired;
  bucket.ondelete = async (key) => {
    retired = key;
    assert.equal((await send(push(batch()))).status, 200);
  };
  assert.equal((await ack(current)).status, 200);
  assert.equal(bucket.data.size, 1);
  assert.ok(!bucket.data.has(retired));
  const retry = await lease();
  assert.equal(retry.lease_id, "9007199254740995");
  assert.equal((await ack(current)).status, 409);
  assert.equal(retry.payload_b64, batch().payload_b64);
});
test("sweep skips in-flight pushes, retires expired ones and preserves future versions", async () => {
  const { send, push, db, bucket, sweep, lease } = runtime();
  bucket.before = async () => {
    await sweep();
    assert.equal(db.prepare("select count(*) n from relay_pending_uploads").get().n, 1);
  };
  await send(push(batch()));
  db.exec("update relay_batches set expires_ms=0,envelope_version=2");
  await sweep();
  assert.equal(await lease(), null);
  assert.equal(bucket.data.size, 1);
  db.exec("update relay_batches set envelope_version=1");
  await sweep();
  assert.equal(bucket.data.size, 0);
  bucket.before = async () => {
    db.exec("update relay_pending_uploads set expires_ms=0");
    await sweep();
  };
  assert.equal((await send(push(batch()))).status, 409);
  await sweep();
  assert.equal(bucket.data.size, 0);
});
test("failure before/after every push DB transaction and R2 PUT converges", async () => {
  for (const phase of ["before", "after"])
    for (let i = 0; i < 5; i++) {
      const { env, send, push, bucket, db, sweep } = runtime();
      let step = 0,
        hit = false;
      const interrupt = () => {
        if (step++ === i) {
          hit = true;
          throw Error("interrupted");
        }
      };
      env.DB.hook = (when, stmts) => {
        if (when === phase && !stmts[0].query.includes("cost_windows")) interrupt();
      };
      bucket[phase] = interrupt;
      assert.equal((await send(push(batch()))).status, 503);
      assert.ok(hit);
      delete env.DB.hook;
      db.exec("update relay_pending_uploads set expires_ms=0");
      await sweep();
      const live = db.prepare("select r2_key from relay_batches").all();
      assert.deepEqual(
        [...bucket.data.keys()],
        live.map((r) => r.r2_key),
      );
      assert.equal(
        db.prepare("select slots from tenant_quotas").get()?.slots ?? "0",
        String(live.length),
      );
    }
});
test("lost ACK response and interrupted retirement leave durable retry work", async () => {
  for (const phase of ["commit", "delete", "cleanup"]) {
    const { env, send, push, ack, lease, bucket, db, sweep } = runtime();
    await send(push(batch()));
    const current = await lease();
    env.DB.hook = (when, s) => {
      if (
        (phase === "commit" &&
          when === "after" &&
          s.some((x) => x.query.includes("DELETE FROM relay_batches"))) ||
        (phase === "cleanup" &&
          when === "before" &&
          s[0].query.includes("DELETE FROM relay_retire_queue"))
      )
        throw Error("interrupted");
    };
    if (phase === "delete")
      bucket.ondelete = () => {
        throw Error("interrupted");
      };
    await ack(current);
    delete env.DB.hook;
    delete bucket.ondelete;
    db.exec("update relay_retire_queue set claim_expires_ms=0");
    await sweep();
    assert.equal(bucket.data.size, 0);
    assert.equal(db.prepare("select count(*) n from relay_retire_queue").get().n, 0);
  }
});

test("lease sequence and tenant quota reject overflow without wrapping", async () => {
  const { db, send, push, call } = runtime();
  await send(push(batch()));
  db.exec("update relay_lease_seq set generation='18446744073709551615'");
  assert.equal((await call("relay/lease", "relay_drainer", {})).status, 400);
  assert.equal(db.prepare("select lease_id from relay_batches").get().lease_id, null);
  db.exec("update tenant_quotas set bytes='18446744073709551615'");
  assert.equal((await send(push(batch({ batch_id: "b" })))).status, 429);
});

test("raw L0 relays with its provenance intact, honours per-token refusal and never imports", async () => {
  const rt = runtime({ ENABLE_HUB: false });
  const source_range = {
    stream_id: hash("logs/api"),
    epoch: "0".repeat(32),
    start_generation: 1,
    start_byte: 0,
    end_generation: 1,
    end_byte: 64,
  };
  const raw = batch({ tier: "raw_relay", source_range });
  const touched = [];
  rt.env.DB.hook = (_when, list) => touched.push(...list);
  for (const role of ["relay_producer", "relay_drainer"]) {
    const caps = await (await rt.call("capabilities", role)).json();
    assert.deepEqual(caps.features, ["source_range_v1"]);
    assert.equal(caps.raw_l0_import_v1, false);
  }
  assert.equal(touched.length, 0, "negotiation is free of D1 operations");
  assert.equal((await rt.call("capabilities", "query_read")).status, 404);
  assert.equal((await rt.call("capabilities", "doorbell")).status, 403);
  const req = rt.push(raw);
  assert.equal((await rt.send(req)).status, 200);
  assert.equal(rt.bucket.stream, req.body, "the body streams through unbuffered");
  assert.deepEqual((await rt.lease()).envelope.source_range, source_range);

  const refused = tokens.map((t) => ({ ...t, allow_raw_l0: false }));
  const strict = runtime({ AUTH: JSON.stringify(refused) });
  assert.equal((await strict.send(strict.push(raw))).status, 403);
  assert.equal((await strict.call("relay/push", "relay_producer", raw)).status, 403);
  assert.equal(strict.bucket.data.size, 0);
  assert.equal((await strict.send(strict.push(batch()))).status, 200);

  const hub = runtime();
  assert.equal((await hub.store(raw)).status, 403);
  const caps = await (await hub.call("capabilities", "hub_import")).json();
  assert.deepEqual([caps.features, caps.raw_l0_import_v1], [[], false]);
  assert.equal(hub.db.prepare("select count(*) n from hub_receipts").get().n, 0);

  // Lease lookup preserves the lease_lookup index with no TEMP B-TREE sort.
  const plan = rt.db
    .prepare(
      `EXPLAIN QUERY PLAN SELECT upload_id FROM relay_batches
       WHERE tenant_id=? AND node_id IN (?)
       AND envelope_version=1 AND lease_expires_ms<=? AND expires_ms>?
       ORDER BY lease_expires_ms,received_ms LIMIT 1`,
    )
    .all("t", "n", 1000, 1000)
    .map((r) => r.detail)
    .join(" | ");
  assert.match(plan, /USING INDEX lease_lookup/);
  assert.doesNotMatch(plan, /TEMP B-TREE/);
  // exclude_raw skips raw_relay batches without stalling non-raw leases.
  const excl = runtime({ ENABLE_HUB: false });
  assert.equal((await excl.send(excl.push(raw))).status, 200);
  const alert = batch({ batch_id: "alert-1", tier: "l3_alert" });
  assert.equal((await excl.send(excl.push(alert))).status, 200);
  const leased = await (
    await excl.call("relay/lease", "relay_drainer", { exclude_raw: true })
  ).json();
  assert.equal(leased.envelope.tier, "l3_alert");
});
