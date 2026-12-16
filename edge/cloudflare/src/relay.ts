import { authorize, type AuthContext } from "./auth.js";
import { receipt, type Upload } from "./batch.js";
import { check, fail, id, rows, sql, type Env } from "./common.js";
import { uint } from "./cost.js";

const identity = "tenant_id=? AND node_id=? AND batch_id=?";
const pending = "relay_pending_uploads",
  published = "relay_batches";
const uuid = () => crypto.randomUUID();
async function quota(db: D1Database, tenant: string) {
  const [row] = await rows(db, "SELECT * FROM tenant_quotas WHERE tenant_id=?", tenant);
  return { version: row.version, bytes: uint(row.bytes), slots: uint(row.slots) };
}

// A quota version fences each transaction, including the DELETE that fires the
// retirement trigger. Empty batches and pending reservations use the same CAS.
async function retire(
  db: D1Database,
  table: typeof pending | typeof published,
  row: Row,
  condition: string,
  args: (number | string)[],
  liveLease = false,
) {
  for (let i = 0; i < 5; i++) {
    const q = await quota(db, String(row.tenant_id));
    const version = uuid();
    const where = "upload_id=? AND envelope_version=1 AND " + condition;
    const values = [row.upload_id, ...args];
    // Check the database clock once at the quota CAS. Re-reading it in
    // the same transaction could split the release from the DELETE.
    const fence = liveLease ? " AND lease_expires_ms>round((julianday('now')-2440587.5)*86400000)" : "";
    const [update, del] = await db.batch([
      sql(
        db,
        `UPDATE tenant_quotas SET bytes=?,slots=?,version=? WHERE tenant_id=? AND version=?
        AND EXISTS(SELECT 1 FROM ${table} WHERE ${where}${fence})`,
        String(q.bytes - uint(row.encoded_bytes)),
        String(q.slots - 1n),
        version,
        row.tenant_id,
        q.version,
        ...values,
      ),
      sql(
        db,
        `DELETE FROM ${table} WHERE ${where} AND EXISTS(
        SELECT 1 FROM tenant_quotas WHERE tenant_id=? AND version=?) RETURNING r2_key`,
        ...values,
        row.tenant_id,
        version,
      ),
    ]);
    if (update.meta.changes) return del.results[0]?.r2_key;
    if (!(await rows(db, `SELECT 1 FROM ${table} WHERE ${where}${fence}`, ...values)).length) return;
  }
  fail(503, "quota contention");
}
async function reserve(env: Env, ctx: AuthContext, { envelope: e }: Upload) {
  const db = env.DB,
    tenant = ctx.tenant_id;
  const key = [tenant, e.node_id, e.batch_id];
  const upload = uuid(),
    r2 = "relay/" + [...key, upload].join("/");
  await rows(db, "INSERT OR IGNORE INTO tenant_quotas(tenant_id) VALUES(?)", tenant);
  for (let i = 0; i < 5; i++) {
    const q = await quota(db, tenant);
    const bytes = q.bytes + BigInt(e.encoded_bytes);
    const fits =
      bytes <= uint(env.TENANT_BYTES ?? "1073741824") && q.slots < uint(env.TENANT_SLOTS ?? "4096");
    const now = Date.now();
    const [existing, update, insert] = await db.batch([
      sql(db, `SELECT payload_sha256 FROM relay_batches WHERE ${identity}`, ...key),
      sql(
        db,
        `UPDATE tenant_quotas SET bytes=?,slots=?,version=? WHERE tenant_id=? AND version=? AND ?
        AND NOT EXISTS(SELECT 1 FROM relay_batches WHERE ${identity})`,
        String(bytes),
        String(q.slots + 1n),
        upload,
        tenant,
        q.version,
        Number(fits),
        ...key,
      ),
      sql(
        db,
        `INSERT INTO relay_pending_uploads(upload_id,tenant_id,node_id,batch_id,r2_key,
        encoded_bytes,payload_sha256,created_ms,expires_ms)
        SELECT ?,?,?,?,?,?,?,?,? FROM tenant_quotas WHERE tenant_id=? AND version=? RETURNING *`,
        upload,
        ...key,
        r2,
        String(e.encoded_bytes),
        e.payload_sha256,
        now,
        now + 900000,
        tenant,
        upload,
      ),
    ]);
    if (existing.results.length) return receipt(ctx, e, existing.results[0], true);
    check(fits, 429, "tenant quota");
    if (update.meta.changes) return insert.results[0];
  }
  fail(503, "quota contention");
}

export async function push(env: Env, ctx: AuthContext, input: Upload) {
  const row = await reserve(env, ctx, input);
  if (row instanceof Response) return row;
  const { envelope: e, data } = input,
    db = env.DB,
    key = String(row.r2_key);
  try {
    const result = await env.PAYLOADS.put(key, data, { sha256: e.payload_sha256 }).catch(
      (err: unknown) => {
        if (/checksum|digest|sha-?256/i.test(String(err))) fail(422, "digest mismatch");
        throw err;
      },
    );
    check(result?.size === e.encoded_bytes, 422, "size mismatch");
    const now = Date.now();
    const [, , found] = await db.batch([
      sql(
        db,
        `INSERT OR IGNORE INTO relay_batches(tenant_id,node_id,batch_id,upload_id,r2_key,payload_sha256,
        envelope_version,envelope_json,encoded_bytes,received_ms,expires_ms)
        SELECT tenant_id,node_id,batch_id,upload_id,r2_key,payload_sha256,1,?,encoded_bytes,?,?
        FROM relay_pending_uploads WHERE upload_id=? AND envelope_version=1 AND claim_id IS NULL AND expires_ms>?`,
        JSON.stringify(e),
        now,
        now + 86400000,
        row.upload_id,
        now,
      ),
      sql(
        db,
        `DELETE FROM relay_pending_uploads WHERE upload_id=? AND
        EXISTS(SELECT 1 FROM relay_batches WHERE upload_id=?)`,
        row.upload_id,
        row.upload_id,
      ),
      sql(
        db,
        `SELECT upload_id,payload_sha256 FROM relay_batches WHERE ${identity}`,
        ctx.tenant_id,
        e.node_id,
        e.batch_id,
      ),
    ]);
    const winner = found.results[0];
    if (winner?.upload_id === row.upload_id) return receipt(ctx, e, winner, false);
    check(winner, 409, "expired upload");
    const response = receipt(ctx, e, winner, true);
    await abandon(db, row);
    return response;
  } catch (err) {
    // A lost D1 response may hide a successful promotion. Never delete blindly.
    await abandon(db, row);
    throw err;
  }
}
async function abandon(db: D1Database, row: Row) {
  if (!(await retire(db, pending, row, "claim_id IS NULL", []))) {
    // A PUT could finish after an expiry claim and R2 cleanup.
    await rows(
      db,
      `INSERT OR IGNORE INTO relay_retire_queue(r2_key,created_ms)
      SELECT ?,? WHERE NOT EXISTS(SELECT 1 FROM relay_batches WHERE upload_id=?)
      AND NOT EXISTS(SELECT 1 FROM relay_pending_uploads WHERE upload_id=?)`,
      row.r2_key,
      Date.now(),
      row.upload_id,
      row.upload_id,
    );
  }
}
export async function lease(env: Env, ctx: AuthContext, excludeRaw = false) {
  const db = env.DB;
  for (let i = 0; i < 5; i++) {
    const now = Date.now();
    const [seq] = await rows(db, `SELECT generation FROM relay_lease_seq WHERE id=1`);
    const tierFilter = excludeRaw ? " AND json_extract(envelope_json,'$.tier')!='raw_relay'" : "";
    const [candidate] = await rows(
      db,
      `SELECT upload_id FROM relay_batches
      WHERE tenant_id=? AND node_id IN (${ctx.authorized_node_ids.map(() => "?")})
      AND envelope_version=1 AND lease_expires_ms<=? AND expires_ms>?${tierFilter}
      ORDER BY CASE WHEN json_extract(envelope_json,'$.tier')='raw_relay' THEN 1 ELSE 0 END, lease_expires_ms,received_ms LIMIT 1`,
      ctx.tenant_id,
      ...ctx.authorized_node_ids,
      now,
      now,
    );
    if (!candidate) return Response.json(null);
    const generation = uint(uint(seq.generation) + 1n);
    const claimId = uuid();
    const [advance, claim] = await db.batch([
      sql(
        db,
        "UPDATE relay_lease_seq SET generation=?,claim_id=? WHERE id=1 AND generation=?",
        String(generation),
        claimId,
        seq.generation,
      ),
      sql(
        db,
        `UPDATE relay_batches SET lease_id=?,lease_expires_ms=min(expires_ms,?)
        WHERE upload_id=? AND envelope_version=1 AND lease_expires_ms<=? AND expires_ms>?
        AND EXISTS(SELECT 1 FROM relay_lease_seq WHERE id=1 AND claim_id=?) RETURNING *`,
        String(generation),
        now + 60000,
        candidate.upload_id,
        now,
        now,
        claimId,
      ),
    ]);
    if (!advance.meta.changes) continue;
    const r = claim.results[0];
    if (!r) continue;
    const payload = await env.PAYLOADS.get(String(r.r2_key));
    check(payload, 503, "missing payload");
    const data = new Uint8Array(await payload.arrayBuffer());
    let raw = "";
    for (let j = 0; j < data.length; j += 8192)
      raw += String.fromCharCode(...data.subarray(j, j + 8192));
    return Response.json({
      batch_id: r.batch_id,
      node_id: r.node_id,
      lease_id: generation <= Number.MAX_SAFE_INTEGER ? Number(generation) : String(generation),
      lease_expires_ms: r.lease_expires_ms,
      payload_sha256: r.payload_sha256,
      envelope: JSON.parse(String(r.envelope_json)),
      payload_b64: btoa(raw),
    });
  }
  fail(503, "lease contention");
}
async function drain(env: Env, key: string) {
  const claim = uuid(),
    now = Date.now();
  const result = await rows(
    env.DB,
    `UPDATE relay_retire_queue SET claim_id=?,claim_expires_ms=?
    WHERE r2_key=? AND claim_expires_ms<=? RETURNING r2_key`,
    claim,
    now + 60000,
    key,
    now,
  );
  if (result.length) {
    await env.PAYLOADS.delete(key);
    await rows(env.DB, "DELETE FROM relay_retire_queue WHERE r2_key=? AND claim_id=?", key, claim);
  }
}
export async function ack(env: Env, ctx: AuthContext, body: Record<string, unknown>) {
  authorize(ctx, body.node_id);
  check(id(body.batch_id) && typeof body.payload_sha256 === "string");
  const args = [
    ctx.tenant_id,
    body.node_id,
    body.batch_id,
    String(uint(body.lease_id)),
    body.payload_sha256,
  ];
  const where = identity + " AND lease_id=? AND payload_sha256=? AND lease_expires_ms>?";
  const [row] = await rows(
    env.DB,
    `SELECT * FROM relay_batches WHERE envelope_version=1 AND ${where}`,
    ...args,
    Date.now(),
  );
  check(row, 409, "stale lease");
  const key = await retire(env.DB, published, row, where, [...args, Date.now()], true);
  check(key, 409, "stale lease");
  await drain(env, String(key)).catch(() => undefined);
  return Response.json({ accepted: true });
}

export async function sweepRelay(env: Env) {
  const db = env.DB,
    now = Date.now();
  for (const table of [pending, published] as const) {
    const list = await rows(
      db,
      `SELECT * FROM ${table} WHERE envelope_version=1 AND expires_ms<=?
      ORDER BY expires_ms LIMIT 4`,
      now,
    );
    for (const r of list) {
      // The conditional delete claims and retires atomically with quota release.
      await retire(
        db,
        table,
        r,
        table === pending
          ? "expires_ms<=? AND (claim_id IS NULL OR claim_expires_ms<=?)"
          : "expires_ms<=?",
        table === pending ? [now, now] : [now],
      );
    }
  }
  for (const r of await rows(
    db,
    "SELECT r2_key FROM relay_retire_queue WHERE claim_expires_ms<=? ORDER BY claim_expires_ms LIMIT 8",
    now,
  )) {
    await drain(env, String(r.r2_key)).catch(() => undefined);
  }
}
