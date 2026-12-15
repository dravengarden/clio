import test from "node:test";
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { runtime, tokens, hash } from "./runtime.mjs";

function fixture() {
  const roles = ["artifact_admin", "artifact_writer", "artifact_reader"];
  const r = runtime({
    ARTIFACTS_ENABLED: true,
    ARTIFACT_MASTER_KEY: "a".repeat(32),
    AUTH: JSON.stringify([
      ...tokens,
      ...roles.map((role) => ({ token: role, tenant_id: "example", role })),
      { token: "second", role: "artifact_reader", tenant_id: "other" },
    ]),
  });
  r.db.exec(
    readFileSync(
      new URL("../migrations/0002_artifacts.sql", import.meta.url),
      "utf8",
    ),
  );
  return r;
}
const data = Buffer.from("opaque");
const headers = {
  "Content-Length": String(data.length),
  "X-Clio-Content-Sha256": hash(data),
};
const put = (r) => r.call("artifacts/blobs", "artifact_writer", data, headers);
test("disabled artifacts have no migration dependency and evidence never falls back", async () => {
  const r = runtime();
  r.env.DB.hook = (_, stmts) =>
    assert.ok(!stmts.some((s) => s.query.includes("artifact_")));
  assert.equal((await put(r)).status, 404);
  assert.equal(
    (await (await r.call("capabilities", "query_read")).json()).artifacts_v1,
    false,
  );
  const response = await r.call("mcp", "query_read", {
    jsonrpc: "2.0",
    id: 1,
    method: "tools/call",
    params: { name: "clio_evidence", arguments: { artifact_id: "art_x" } },
  });
  assert.match(await response.text(), /unsupported_on_edge/);
});
test("domain quota covers concurrent redaction, lost publish and failed delete", async () => {
  const r = fixture(),
    quota = () => r.db.prepare("SELECT * FROM artifact_domain_quotas").get();
  const first = await put(r);
  assert.equal(first.status, 200);
  assert.ok(r.bucket.stream instanceof ReadableStream);
  const { artifact_id: a } = await first.json();
  const path = "artifacts/" + a;
  assert.equal((await r.call(path, "second")).status, 404);
  assert.equal(
    await (
      await r.call(path, "artifact_reader", undefined, { Range: "bytes=1-3" })
    ).text(),
    "paq",
  );
  r.env.ARTIFACT_MAX_OBJECTS = "1";
  assert.equal((await put(r)).status, 429);
  r.env.ARTIFACT_MAX_OBJECTS = "2";
  r.bucket.after = async () =>
    assert.equal(
      (await r.call(path + "/redact", "artifact_admin", {})).status,
      200,
    );
  assert.equal((await put(r)).status, 409);
  assert.equal((await r.call(path, "artifact_reader")).status, 410);
  assert.equal((await put(r)).status, 409);
  assert.equal(quota().object_count, 2);
  assert.ok(
    !JSON.stringify(
      r.db.prepare("SELECT * FROM artifact_tombstones").get(),
    ).includes(hash(data)),
  );
  r.bucket.ondelete = () => {
    throw Error("offline");
  };
  await assert.rejects(r.sweep());
  assert.equal(quota().stored_bytes, 12);
  r.bucket.ondelete = null;
  await r.sweep();
  assert.equal(quota().stored_bytes, 0);
  assert.equal(r.bucket.data.size, 0);
  r.env.ARTIFACT_MASTER_KEY = "b".repeat(32);
  assert.equal((await put(r)).status, 503);
});
test("manifest checks authoritative children and sweep preserves published objects", async () => {
  const r = fixture();
  const { artifact_id } = await (await put(r)).json();
  const manifest = (entries) =>
    r.call("artifacts/manifests", "artifact_writer", {
      kind: "manifest",
      v: 1,
      entries,
    });
  const res = await manifest([{ kind: "blob_ref", artifact_id }]);
  assert.equal(res.status, 200);
  const node = await res.json();
  assert.equal(
    (
      await manifest([
        { kind: "subtree_ref", artifact_id: node.artifact_id, entry_count: 9 },
      ])
    ).status,
    400,
  );
  assert.equal(
    (
      await r.call("artifacts/refs", "artifact_writer", {
        ref_id: "pin",
        artifact_id,
        expires_ms: Date.now() + 10000,
      })
    ).status,
    200,
  );
  await r.sweep();
  assert.equal(r.bucket.data.size, 2);
});

test("integrity failures remain charged until expired pending uploads are deleted", async () => {
  const r = fixture();
  r.bucket.size = 1;
  assert.equal((await put(r)).status, 400);
  assert.equal(
    r.db.prepare("SELECT count(*) n FROM artifact_objects").get().n,
    0,
  );
  await r.sweep();
  assert.equal(r.bucket.data.size, 1);
  r.db.exec("UPDATE artifact_pending_uploads SET expires_ms=0");
  await r.sweep();
  assert.equal(r.bucket.data.size, 0);
  assert.equal(
    r.db.prepare("SELECT object_count FROM artifact_domain_quotas").get()
      .object_count,
    0,
  );
});
