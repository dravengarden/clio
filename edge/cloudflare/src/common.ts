export const utf8 = new TextEncoder();
export function fail(status: number, error: string): never {
  throw Response.json({ error }, { status });
}
export function check(ok: unknown, status = 400, error = "invalid request"): asserts ok {
  if (!ok) fail(status, error);
}
export function object(value: unknown): value is Record<string, unknown> {
  return !!value && typeof value === "object" && !Array.isArray(value);
}
