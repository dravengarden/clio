import { authorize, type AuthContext } from "./auth.js";
import { check, maxBatch, parse, read, type Env } from "./common.js";
import type { Bridge, Envelope } from "./wasm.js";
export interface Upload {
  envelope: Envelope;
  data: Uint8Array | ReadableStream;
}
export async function upload(
  req: Request,
  env: Env,
  ctx: AuthContext,
  wasm: Bridge,
  hub: boolean,
): Promise<Upload> {
  const mime = req.headers.get("Content-Type")?.split(";")[0].trim();
  const cap = maxBatch(env);
  if (mime === "application/json") {
    const body = await read(req, Math.ceil(cap / 3) * 4 + 4096);
    const { envelope: e } = wasm.batch(body.envelope, cap);
    authorize(ctx, e.node_id);
    check(e.tier !== "raw_relay" || ctx.allow_raw_l0, 403);
    if (hub) {
      check(e.tier !== "raw_relay", 403);
      check(e.payload_encoding === "json", 415, 'supported_import_encodings: ["json"]');
    }
    check(typeof body.payload_b64 === "string" && Object.keys(body).length === 2);
    let raw: string;
    try {
      raw = atob(body.payload_b64);
    } catch {
      throw Response.json({ error: "invalid base64" }, { status: 400 });
    }
    check(raw.length === e.encoded_bytes && btoa(raw) === body.payload_b64, 422);
    const data = Uint8Array.from(raw, (c) => c.charCodeAt(0));
    const hash = new Uint8Array(await crypto.subtle.digest("SHA-256", data));
    check(Array.from(hash, (c) => c.toString(16).padStart(2, "0")).join("") === e.payload_sha256, 422);
    return { envelope: e, data };
  }
  check(!hub && (mime === "application/octet-stream" || mime === "application/zstd"), 415);
  const primary = req.headers.get("X-Vela-Batch-Envelope");
  const legacy = req.headers.get("X-Clio-Batch-Envelope");
  check(!(primary && legacy && primary !== legacy), 400, "conflicting batch envelope headers");
  const header = primary ?? legacy;
  check(header && header.length <= 4096 && req.body);
  const { envelope: e } = wasm.batch(parse(header), cap);
  authorize(ctx, e.node_id);
  check(e.tier !== "raw_relay" || ctx.allow_raw_l0, 403);
  check(
    req.headers.get("Content-Length") === String(e.encoded_bytes) &&
      (mime === "application/zstd") === (e.payload_encoding === "zstd_json"),
    422,
  );
  return { envelope: e, data: req.body };
}
export function receipt(ctx: AuthContext, e: Envelope, row: Row, deduplicated: boolean) {
  check(row.payload_sha256 === e.payload_sha256, 409, "batch conflict");
  return Response.json({
    accepted: true,
    deduplicated,
    batch_id: e.batch_id,
    node_id: e.node_id,
    payload_sha256: e.payload_sha256,
    tenant_id: ctx.tenant_id,
  });
}
