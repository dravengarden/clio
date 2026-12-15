export interface Env {
  ARTIFACTS_ENABLED?: boolean;
  ARTIFACT_MASTER_KEY?: string;
  ARTIFACT_MAX_BYTES?: string;
  ARTIFACT_MAX_OBJECTS?: string;
  ARTIFACT_MAX_BLOB_BYTES?: string;
  DB: D1Database;
  PAYLOADS: R2Bucket;
  AUTH: string;
  NODE_ID: string;
  MAX_BATCH_BYTES?: string;
  TENANT_BYTES?: string;
  TENANT_SLOTS?: string;
  LIMITS?: string;
  EMERGENCY_LIMITS?: string;
  ENABLE_HUB?: boolean;
  ENABLE_MCP?: boolean;
  ENABLE_DOORBELL?: boolean;
  DOORBELL_NODES?: string[];
  DOORBELL?: DurableObjectNamespace;
  TARGETS?: string;
}
export const utf8 = new TextEncoder();
export const size = (s: string) => utf8.encode(s).length;
export function fail(status: number, error: string): never {
  throw Response.json({ error }, { status, headers: status === 429 ? { "Retry-After": "60" } : {} });
}
export function check(ok: unknown, status = 400, error = "invalid request"): asserts ok {
  if (!ok) fail(status, error);
}
export function object(value: unknown): value is Record<string, unknown> {
  return !!value && typeof value === "object" && !Array.isArray(value);
}
export function id(v: unknown): v is string {
  return typeof v === "string" && /^[a-zA-Z0-9_-][a-zA-Z0-9_.-]{0,95}$/.test(v);
}
export function parse(text: string): unknown {
  try {
    return JSON.parse(text);
  } catch {
    fail(400, "invalid JSON");
  }
}
export function decode(bytes: Uint8Array): unknown {
  try {
    return parse(new TextDecoder("utf-8", { fatal: true }).decode(bytes));
  } catch {
    fail(400, "invalid JSON");
  }
}
export async function read(body: Request | Response, cap = 65536) {
  const reader = body.body?.getReader();
  check(reader);
  const data = new Uint8Array(cap);
  let used = 0;
  for (;;) {
    const { value, done } = await reader.read();
    if (done) break;
    if (used + value.length > cap) {
      void reader.cancel();
      fail(413, "body limit");
    }
    data.set(value, used);
    used += value.length;
  }
  const result = decode(data.subarray(0, used));
  check(object(result));
  return result;
}
export function sql(db: D1Database, query: string, ...args: (string | number | null)[]) {
  const stmt = db.prepare(query);
  return args.length ? stmt.bind(...args) : stmt;
}
export async function rows(db: D1Database, query: string, ...args: (string | number | null)[]) {
  return (await db.batch([sql(db, query, ...args)]))[0].results;
}
export function maxBatch(env: Env) {
  const cap = Number(env.MAX_BATCH_BYTES ?? 1048576);
  check(Number.isSafeInteger(cap) && cap > 0 && cap <= 16 * 1048576, 503);
  return cap;
}
