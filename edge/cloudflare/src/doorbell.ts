import { authenticate, authorize, type AuthContext } from "./auth.js";
import { check, id, object, type Env } from "./common.js";

export function enabled(env: Env, tenant: string, node: string) {
  return (
    env.ENABLE_DOORBELL === true &&
    !!env.DOORBELL &&
    env.DOORBELL_NODES?.includes(tenant + "/" + node) === true
  );
}
export function socketNode(req: Request, env: Env, ctx: AuthContext) {
  const url = new URL(req.url),
    node = url.searchParams.get("node_id");
  authorize(ctx, node);
  check(!url.searchParams.has("tenant_id") || url.searchParams.get("tenant_id") === ctx.tenant_id, 403);
  check(enabled(env, ctx.tenant_id, node), 404);
  check(req.headers.get("Upgrade")?.toLowerCase() === "websocket", 426);
  return node;
}
export function doorbell(env: Env, tenant: string, node: string) {
  const ns = env.DOORBELL;
  check(ns && enabled(env, tenant, node), 404);
  return ns.get(ns.idFromName(tenant + "/" + node));
}
export async function wake(env: Env, tenant: string, node: string) {
  if (enabled(env, tenant, node)) {
    const url = new URL("https://doorbell.invalid/wake");
    url.searchParams.set("tenant_id", tenant);
    url.searchParams.set("node_id", node);
    await doorbell(env, tenant, node).fetch(new Request(url, { method: "POST" }));
  }
}

interface Rate {
  start: number;
  count: number;
}
export class ClioDoorbellDO {
  constructor(
    private ctx: DurableObjectState,
    private env: Env,
  ) {
    ctx.setWebSocketAutoResponse(new WebSocketRequestResponsePair("ping", "pong"));
  }
  async fetch(req: Request) {
    try {
      const url = new URL(req.url);
      if (req.method === "POST" && url.pathname === "/wake") {
        const tenant = url.searchParams.get("tenant_id"),
          node = url.searchParams.get("node_id");
        check(id(tenant) && id(node) && enabled(this.env, tenant, node), 403);
        const now = Date.now();
        for (const ws of this.ctx.getWebSockets()) {
          const a = ws.deserializeAttachment();
          if (
            !object(a) ||
            a.tenant_id !== tenant ||
            a.node_id !== node ||
            now - Number(a.last_ms) < 1000
          )
            continue;
          const seq = Number(a.seq) + 1;
          ws.serializeAttachment({ ...a, last_ms: now, seq });
          ws.send(
            JSON.stringify({ type: "wake", tenant_id: tenant, node_id: node, reason: "pending", seq }),
          );
        }
        return new Response(null, { status: 204 });
      }
      check(req.method === "GET" && url.pathname === "/v1/doorbell", 405);
      const auth = authenticate(req, this.env, "doorbell");
      const node = socketNode(req, this.env, auth);
      return await this.ctx.blockConcurrencyWhile(async () => {
        const now = Date.now();
        let rate = await this.ctx.storage.get<Rate>("rate");
        if (!rate || now - rate.start >= 60000) rate = { start: now, count: 0 };
        if (rate.count >= 16 || this.ctx.getWebSockets().length >= 4)
          return new Response(null, { status: 429, headers: { "Retry-After": "60" } });
        rate.count++;
        await this.ctx.storage.put("rate", rate);
        const pair = new WebSocketPair();
        this.ctx.acceptWebSocket(pair[1]);
        pair[1].serializeAttachment({
          tenant_id: auth.tenant_id,
          node_id: node,
          rate,
          seq: 0,
          last_ms: 0,
        });
        return new Response(null, { status: 101, webSocket: pair[0] });
      });
    } catch (err) {
      if (err instanceof Response) return err;
      throw err;
    }
  }
  webSocketMessage(ws: WebSocket) {
    ws.close(1008, "Policy Violation");
  }
}
