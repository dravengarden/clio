import { check, id, object, parse, type Env } from "./common.js";

export type Role =
  | "artifact_reader" | "artifact_writer" | "artifact_admin"
  | "relay_producer"
  | "relay_drainer"
  | "hub_import"
  | "query_read"
  | "doorbell"
  | "operator_usage";
export interface AuthContext {
  readonly role: Role;
  readonly tenant_id: string;
  readonly authorized_node_ids: readonly string[];
  readonly allowed_targets: readonly string[];
  readonly allow_emergency_l3_alert: boolean;
  readonly policy: Readonly<{ max_bytes: number }>;
}
function matches(a: string, b: string) {
  let diff = a.length ^ b.length;
  for (let i = 0; i < 256; i++) diff |= a.charCodeAt(i) ^ b.charCodeAt(i);
  return diff === 0;
}
function ids(a: unknown) {
  check(Array.isArray(a) && a.length <= 16 && a.every(id), 403);
  return Object.freeze([...a] as string[]);
}
export function authenticate(req: Request, env: Env, role: Role | "artifact"): AuthContext {
  const token = req.headers.get("Authorization")?.match(/^Bearer ([!-~]{1,256})$/i)?.[1];
  check(token && env.AUTH, 401);
  const entries = parse(env.AUTH);
  check(Array.isArray(entries), 403);
  const found = entries.filter(
    (e) => object(e) && typeof e.token === "string" && matches(token, e.token),
  );
  check(found.length === 1, 401);
  const e = found[0];
  check(object(e) && (role === "artifact" ? ["artifact_reader","artifact_writer","artifact_admin"].includes(String(e.role)) : e.role === role) && id(e.tenant_id), 403);
  const nodes = ids(role === "artifact" ? [] : e.authorized_node_ids);
  check(nodes.length || role === "artifact" || role === "operator_usage", 403);
  const max = object(e.policy) ? (e.policy.max_bytes ?? 65536) : 65536;
  check(typeof max === "number" && Number.isSafeInteger(max) && max >= 1024 && max <= 262144, 403);
  return Object.freeze({
    role: e.role as Role,
    tenant_id: e.tenant_id,
    authorized_node_ids: nodes,
    allowed_targets: ids(e.allowed_targets ?? []),
    allow_emergency_l3_alert: e.allow_emergency_l3_alert === true,
    policy: Object.freeze({ max_bytes: max }),
  });
}
export function authorize(ctx: AuthContext, node: unknown): asserts node is string {
  check(id(node) && ctx.authorized_node_ids.includes(node), 403);
}
