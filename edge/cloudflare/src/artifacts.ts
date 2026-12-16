import { authenticate } from "./auth.js";
import {
  check,
  id,
  object,
  read,
  rows,
  sql,
  utf8,
  type Env,
} from "./common.js";
import { guarded } from "./cost.js";

const hex = (v: ArrayBuffer) =>
  Array.from(new Uint8Array(v), (b) => b.toString(16).padStart(2, "0")).join(
    "",
  );
async function mac(secret: BufferSource, tag: string, digest = "") {
  const key = await crypto.subtle.importKey(
    "raw",
    secret,
    { name: "HMAC", hash: "SHA-256" },
    false,
    ["sign"],
  );
  const bytes = new Uint8Array([
    ...utf8.encode(tag),
    ...(digest.match(/../g) ?? []).map((b) => parseInt(b, 16)),
  ]);
  return crypto.subtle.sign("HMAC", key, bytes);
}
const storage = (domain: string, upload: string | number) =>
  "artifacts/" + domain + "/" + upload;
const denied = "artifact_redacted_denylisted";
type Shape = {
  resolved_entries: number;
  base_chain_len: number;
  subtree_depth: number;
};
async function manifest(req: Request, db: D1Database, d: string) {
  const n = await read(req, 512 << 10);
  check(
    n.kind === "manifest" &&
      n.v === 1 &&
      Array.isArray(n.entries) &&
      n.entries.length <= 64,
  );
  const shape: Shape = {
    resolved_entries: 0,
    base_chain_len: 0,
    subtree_depth: 0,
  };
  const children: string[] = [];
  async function lookup(a: unknown, kind: string) {
    check(id(a));
    const [o] = await rows(
      db,
      `SELECT kind,resolved_entries,base_chain_len,subtree_depth FROM artifact_objects
      LEFT JOIN artifact_manifests USING(domain,artifact_id) WHERE domain=? AND artifact_id=?`,
      d,
      a,
    );
    check(o?.kind === kind, 404);
    children.push(a);
    return o as Shape;
  }
  const base = n.base;
  if (base !== undefined) {
    const b = await lookup(base, "manifest");
    shape.resolved_entries = b.resolved_entries;
    shape.subtree_depth = b.subtree_depth;
    shape.base_chain_len = b.base_chain_len + 1;
  }
  const entries = [];
  for (const e of n.entries) {
    check(object(e));
    const { kind, artifact_id, entry_count, data } = e;
    if (kind === "inline") {
      check(
        typeof data === "string" &&
          data.length <= 5464 &&
          /^[A-Za-z0-9+/]*={0,2}$/.test(data) &&
          data.length % 4 === 0 &&
          atob(data).length <= 4096,
      );
      entries.push({ data, kind });
      shape.resolved_entries++;
    } else if (kind === "blob_ref") {
      await lookup(artifact_id, "blob");
      entries.push({ artifact_id, kind });
      shape.resolved_entries++;
    } else {
      check(kind === "subtree_ref");
      const b = await lookup(artifact_id, "manifest");
      check(entry_count === b.resolved_entries);
      shape.resolved_entries += b.resolved_entries;
      shape.subtree_depth = Math.max(shape.subtree_depth, b.subtree_depth + 1);
      entries.push({ artifact_id, entry_count, kind });
    }
  }
  check(
    shape.resolved_entries <= 16384 &&
      shape.subtree_depth <= 8 &&
      shape.base_chain_len <= 8,
  );
  const data = utf8.encode(
    JSON.stringify({ base, entries, kind: "manifest", v: 1 }),
  );
  return { data, shape, children };
}

async function reserve(env: Env, d: string, u: string, len: number) {
  const db = env.DB,
    bytes = Number(env.ARTIFACT_MAX_BYTES ?? 4294967296),
    count = Number(env.ARTIFACT_MAX_OBJECTS ?? 1000000);
  check(Number.isSafeInteger(bytes) && Number.isSafeInteger(count), 503);
  await rows(
    db,
    "INSERT OR IGNORE INTO artifact_domain_quotas(domain) VALUES(?)",
    d,
  );
  for (let i = 0; i < 4; i++) {
    const [q] = await rows(
      db,
      "SELECT * FROM artifact_domain_quotas WHERE domain=?",
      d,
    );
    check(
      Number(q.stored_bytes) + len <= bytes && Number(q.object_count) < count,
      429,
      "artifact_quota",
    );
    const [r] = await db.batch([
      sql(
        db,
        `UPDATE artifact_domain_quotas SET version=version+1,stored_bytes=stored_bytes+?,object_count=object_count+1
        WHERE domain=? AND version=? AND stored_bytes+?<=? AND object_count<?`,
        len,
        d,
        q.version,
        len,
        bytes,
        count,
      ),
      sql(
        db,
        "INSERT INTO artifact_pending_uploads SELECT ?,?,?,? WHERE changes()=1",
        d,
        u,
        len,
        Date.now() + 86400000,
      ),
    ]);
    if (r.meta.changes) return;
  }
  check(false, 429, "artifact_quota");
}

export async function artifacts(req: Request, env: Env, path: string) {
  const ctx = authenticate(req, env, "artifact");
  const post = req.method === "POST",
    get = req.method === "GET",
    put = post && (path === "blobs" || path === "manifests");
  check(
    ctx.role === "artifact_admin" ||
      (get && ctx.role === "artifact_reader") ||
      ((put || path === "refs") && ctx.role === "artifact_writer"),
    404,
  );
  const master = env.ARTIFACT_MASTER_KEY;
  check(
    master && utf8.encode(master).length >= 32,
    503,
    "artifact_key_mismatch",
  );
  const d = hex(
    await crypto.subtle.digest("SHA-256", utf8.encode(ctx.tenant_id)),
  );
  const key = await mac(utf8.encode(master), "domain\0" + ctx.tenant_id);
  const fp = hex(await mac(key, "key-fingerprint\0"));
  const blob = path === "blobs",
    length = Number(req.headers.get("Content-Length"));
  const max = Number(env.ARTIFACT_MAX_BLOB_BYTES ?? 16777216);
  if (put && blob)
    check(
      Number.isSafeInteger(length) &&
        length > 0 &&
        length <= max &&
        max <= 67108864,
      413,
    );
  return guarded(
    env,
    {
      path: put ? "artifact_put" : get ? "artifact_get" : "artifact",
      bytes: put ? (blob ? length : 524288) : 0,
    },
    async (services) => {
      const db = services.DB,
        bucket = services.PAYLOADS;
      if (put)
        await rows(
          db,
          "INSERT OR IGNORE INTO artifact_domains VALUES(?,?)",
          d,
          fp,
        );
      const [domain] = await rows(
        db,
        "SELECT * FROM artifact_domains WHERE domain=?",
        d,
      );
      check(domain, 404);
      check(domain.domain_key_fingerprint === fp, 503, "artifact_key_mismatch");
      if (put) {
        const node = blob ? null : await manifest(req, db, d);
        const data = node?.data ?? req.body,
          len = node?.data.length ?? length;
        const media = node
          ? "application/json"
          : req.headers.get("Content-Type");
        const primaryDigest = req.headers.get("X-Vela-Content-Sha256");
        const legacyDigest = req.headers.get("X-Clio-Content-Sha256");
        check(
          !(primaryDigest && legacyDigest && primaryDigest !== legacyDigest),
          400,
          "conflicting content sha256 headers",
        );
        const digest = node
          ? hex(await crypto.subtle.digest("SHA-256", node.data))
          : primaryDigest ?? legacyDigest;
        check(
          data &&
            media &&
            media.length <= 256 &&
            digest &&
            /^[a-f0-9]{64}$/.test(digest),
        );
        const kind = blob ? "blob" : "manifest",
          a = "art_" + hex(await mac(key, kind, digest)),
          tag = hex(await mac(key, "deny\0", digest));
        const tomb = () =>
          rows(
            db,
            "SELECT 1 FROM artifact_tombstones WHERE domain=? AND deny_tag=?",
            d,
            tag,
          );
        check(!(await tomb()).length, 409, denied);
        const u = crypto.randomUUID();
        await reserve(services, d, u, len);
        const stored = await bucket
          .put(storage(d, u), data, { sha256: digest })
          .catch(() => null);
        check(stored?.size === len, 400, "artifact_integrity");
        // A loser (duplicate or tombstone) is retired in the publication batch.
        const shape = node?.shape;
        const [result] = await db.batch([
          sql(
            db,
            `INSERT OR IGNORE INTO artifact_objects SELECT domain,?,upload_id,byte_len,?,?,?
          FROM artifact_pending_uploads WHERE upload_id=? AND domain=? AND expires_ms>?
          AND NOT EXISTS(SELECT 1 FROM artifact_tombstones WHERE domain=? AND deny_tag=?)
          AND NOT EXISTS(SELECT 1 FROM json_each(?) j WHERE NOT EXISTS
          (SELECT 1 FROM artifact_objects o WHERE o.domain=? AND o.artifact_id=j.value))`,
            a,
            media,
            tag,
            kind,
            u,
            d,
            Date.now(),
            d,
            tag,
            JSON.stringify(node?.children ?? []),
            d,
          ),
          ...(shape
            ? [
                sql(
                  db,
                  `INSERT INTO artifact_manifests SELECT ?,?,?,?,? WHERE changes()=1`,
                  d,
                  a,
                  shape.resolved_entries,
                  shape.subtree_depth,
                  shape.base_chain_len,
                ),
              ]
            : []),
          sql(
            db,
            `INSERT OR IGNORE INTO artifact_retire_queue SELECT domain,upload_id,byte_len FROM artifact_pending_uploads
          WHERE upload_id=? AND NOT EXISTS(SELECT 1 FROM artifact_objects WHERE upload_id=?)`,
            u,
            u,
          ),
          sql(db, "DELETE FROM artifact_pending_uploads WHERE upload_id=?", u),
        ]);
        if (!result.meta.changes) {
          check(!(await tomb()).length, 409, denied);
          check(
            (
              await rows(
                db,
                "SELECT 1 FROM artifact_objects WHERE domain=? AND artifact_id=?",
                d,
                a,
              )
            ).length,
            404,
          );
        }
        return Response.json({
          artifact_id: a,
          byte_len: len,
          media_type: media,
          deduplicated: !result.meta.changes,
          ...shape,
        });
      }
      if (post && path === "refs") {
        const r = await read(req);
        check(
          id(r.ref_id) &&
            id(r.artifact_id) &&
            typeof r.expires_ms === "number" &&
            Number.isSafeInteger(r.expires_ms) &&
            r.expires_ms > Date.now(),
        );
        const [res] = await db.batch([
          sql(
            db,
            `INSERT OR REPLACE INTO artifact_refs SELECT ?,?,?,?
        WHERE EXISTS(SELECT 1 FROM artifact_objects WHERE domain=? AND artifact_id=?)`,
            d,
            r.ref_id,
            r.artifact_id,
            r.expires_ms,
            d,
            r.artifact_id,
          ),
        ]);
        check(res.meta.changes, 404);
        return Response.json({ bound: true });
      }
      if (post && path.endsWith("/redact")) {
        const a = path.slice(0, -7);
        const [result] = await db.batch([
          sql(
            db,
            "INSERT OR IGNORE INTO artifact_tombstones SELECT domain,artifact_id,deny_tag FROM artifact_objects WHERE domain=? AND artifact_id=?",
            d,
            a,
          ),
          sql(
            db,
            "INSERT INTO artifact_retire_queue SELECT domain,upload_id,byte_len FROM artifact_objects WHERE domain=? AND artifact_id=?",
            d,
            a,
          ),
          sql(
            db,
            "DELETE FROM artifact_manifests WHERE domain=? AND artifact_id=?",
            d,
            a,
          ),
          sql(
            db,
            "DELETE FROM artifact_objects WHERE domain=? AND artifact_id=?",
            d,
            a,
          ),
        ]);
        check(result.meta.changes, 404);
        return Response.json({
          redacted: true,
          access_denied: true,
          physical_purge: "pending",
        });
      }
      check(get, 404);
      const [o] = await rows(
        db,
        "SELECT * FROM artifact_objects WHERE domain=? AND artifact_id=?",
        d,
        path,
      );
      if (!o)
        check(
          !(
            await rows(
              db,
              "SELECT 1 FROM artifact_tombstones WHERE domain=? AND artifact_id=?",
              d,
              path,
            )
          ).length,
          410,
        );
      check(o, 404);
      const headers = new Headers({
        "Content-Type": String(o.media_type),
        "Cache-Control": "no-store",
        "Accept-Ranges": "bytes",
        "X-Content-Type-Options": "nosniff",
      });
      const range = req.headers.get("Range");
      let options;
      if (range !== null) {
        const m = /^bytes=(\d+)-(\d+)$/.exec(range);
        check(m, 416);
        const start = Number(m[1]),
          end = Number(m[2]);
        check(start <= end && end < Number(o.byte_len), 416);
        options = { range: { offset: start, length: end - start + 1 } };
        headers.set("Content-Range", `bytes ${start}-${end}/${o.byte_len}`);
      }
      const obj = await bucket.get(storage(d, o.upload_id), options);
      check(obj, 503);
      headers.set(
        "Content-Length",
        String(options?.range.length ?? o.byte_len),
      );
      return new Response(obj.body, { headers, status: options ? 206 : 200 });
    },
  );
}

export async function sweepArtifacts(env: Env) {
  const db = env.DB,
    now = Date.now();
  await db.batch([
    sql(
      db,
      "INSERT OR IGNORE INTO artifact_retire_queue SELECT domain,upload_id,byte_len FROM artifact_pending_uploads WHERE expires_ms<=? ORDER BY expires_ms,upload_id LIMIT 8",
      now,
    ),
    sql(
      db,
      "DELETE FROM artifact_pending_uploads WHERE upload_id IN (SELECT upload_id FROM artifact_pending_uploads WHERE expires_ms<=? ORDER BY expires_ms,upload_id LIMIT 8)",
      now,
    ),
  ]);
  for (const r of await rows(
    db,
    "SELECT * FROM artifact_retire_queue LIMIT 8",
  )) {
    await env.PAYLOADS.delete(storage(String(r.domain), r.upload_id));
    await db.batch([
      sql(
        db,
        "DELETE FROM artifact_retire_queue WHERE upload_id=?",
        r.upload_id,
      ),
      sql(
        db,
        "UPDATE artifact_domain_quotas SET version=version+1,stored_bytes=stored_bytes-?,object_count=object_count-1 WHERE domain=? AND changes()=1",
        r.byte_len,
        r.domain,
      ),
    ]);
  }
}
