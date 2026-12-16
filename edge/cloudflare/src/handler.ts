import { artifacts, sweepArtifacts } from "./artifacts.js";
import { authenticate, type Role } from "./auth.js";
import { upload } from "./batch.js";
import { check, read, type Env } from "./common.js";
import { guarded, reconcile, usage } from "./cost.js";
import { doorbell, enabled, socketNode, wake } from "./doorbell.js";
import { capabilities, store, summaries, transport } from "./hub.js";
import { mcp } from "./mcp.js";
import { execute } from "./query.js";
import { ack, lease, push, sweepRelay } from "./relay.js";
import { Bridge } from "./wasm.js";

const routes: Record<string, Role> = {
  "relay/push": "relay_producer",
  "relay/lease": "relay_drainer",
  "relay/ack": "relay_drainer",
  "import/batch": "hub_import",
  capabilities: "query_read",
  query: "query_read",
  mcp: "query_read",
  usage: "operator_usage",
  "usage/reconcile": "operator_usage",
  doorbell: "doorbell",
};
async function handle(req: Request, env: Env, wasm: Bridge) {
  const url = new URL(req.url),
    path = url.pathname.slice(4);
  if (url.pathname.startsWith("/v1/artifacts/")) {
    check(env.ARTIFACTS_ENABLED === true,404);
    return artifacts(req,env,path.slice(10));
  }
  check(url.pathname.startsWith("/v1/") && Object.hasOwn(routes, path), 404);
  check(req.method === (["capabilities", "usage", "doorbell"].includes(path) ? "GET" : "POST"), 405);
  const role = routes[path];
  if (path === "capabilities") {
    const ctx = authenticate(req, env, ["query_read", "hub_import", "relay_producer", "relay_drainer"]);
    check(ctx.role.startsWith("relay_") || env.ENABLE_HUB === true, 404);
    if (ctx.role !== "query_read") return Response.json(transport(env, ctx));
  }
  if (role === "query_read" || role === "hub_import") check(env.ENABLE_HUB === true, 404);
  if (path === "mcp") check(env.ENABLE_MCP === true, 404);
  if (path === "doorbell") check(env.ENABLE_DOORBELL === true, 404);
  const ctx = authenticate(req, env, role);
  if (path === "relay/push" || path === "import/batch") {
    const hub = path === "import/batch";
    const input = await upload(req, env, ctx, wasm, hub);
    const e = input.envelope;
    const parts = hub ? summaries(input) : undefined;
    const emergency =
      ctx.allow_emergency_l3_alert &&
      e.tier === "l3_alert" &&
      input.data instanceof Uint8Array &&
      e.payload_encoding === "json" &&
      e.encoded_bytes <= 4096;
    if (emergency && !parts) summaries(input);
    const bell = !hub && enabled(env, ctx.tenant_id, e.node_id);
    return guarded(env, { path, bytes: e.encoded_bytes, emergency, bell }, async (services) => {
      if (parts) return store(services.DB, ctx, e, parts);
      const result = await push(services, ctx, input);
      if (bell) await wake(services, ctx.tenant_id, e.node_id).catch(() => undefined);
      return result;
    });
  }
  return guarded(env, { path, bell: path === "doorbell" }, async (services) => {
    switch (path) {
      case "relay/lease": {
        const text = await req.text();
        let excludeRaw = false;
        if (text.trim()) {
          const parsed = JSON.parse(text);
          excludeRaw = Boolean(parsed && typeof parsed === "object" && parsed.exclude_raw === true);
        }
        return lease(services, ctx, excludeRaw);
      }
      case "relay/ack":
        return ack(services, ctx, await read(req));
      case "usage":
        return usage(
          services.DB,
          url.searchParams.has("window_start_ms")
            ? Number(url.searchParams.get("window_start_ms"))
            : undefined,
        );
      case "usage/reconcile":
        return reconcile(services.DB, await read(req));
      case "capabilities":
        return Response.json(capabilities(services, ctx));
      case "query":
        return Response.json(await execute(services, ctx, wasm, await read(req)));
      case "mcp":
        return mcp(req, services, ctx, wasm);
      case "doorbell":
        return doorbell(services, ctx.tenant_id, socketNode(req, services, ctx)).fetch(req);
      default:
        throw new Response(null, { status: 404 });
    }
  });
}
export function worker(module: WebAssembly.Module) {
  let bridge: Promise<Bridge> | undefined;
  return {
    async fetch(req: Request, env: Env) {
      try {
        return await handle(req, env, await (bridge ??= Bridge.load(module)));
      } catch (err) {
        if (err instanceof Response) return err;
        return Response.json({ error: "service unavailable" }, { status: 503 });
      }
    },
    async scheduled(_event: ScheduledController, env: Env) {
      if (env.ARTIFACTS_ENABLED === true) await guarded(env, {path:"sweep"}, async services => {
        await sweepArtifacts(services);
        return new Response(null,{status:204});
      });
      await guarded(env, { path: "sweep" }, async (services) => {
        await sweepRelay(services);
        return new Response(null, { status: 204 });
      });
    },
  };
}
