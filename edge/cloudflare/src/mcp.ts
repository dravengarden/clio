import type { AuthContext } from "./auth.js";
import { check, object, read, size, type Env } from "./common.js";
import { capabilities } from "./hub.js";
import { execute } from "./query.js";
import type { Bridge } from "./wasm.js";

const tools = ["vela_describe", "vela_status", "vela_query", "vela_evidence", "vela_job"];
const version = "2024-11-05";
export async function mcp(req: Request, env: Env, ctx: AuthContext, wasm: Bridge) {
  const origin = req.headers.get("Origin"),
    protocol = req.headers.get("MCP-Protocol-Version");
  check(origin === null || origin === new URL(req.url).origin, 403);
  check(protocol === null || protocol === version);
  const message = await read(req);
  check(message.jsonrpc === "2.0" && typeof message.method === "string");
  if (message.id === undefined) return new Response(null, { status: 202 });
  check(typeof message.id === "number" || (typeof message.id === "string" && size(message.id) <= 128));
  const base = { jsonrpc: "2.0", id: message.id };
  const reply = (result: unknown) => Response.json({ ...base, result });
  switch (message.method) {
    case "initialize":
      return reply({
        protocolVersion: version,
        capabilities: { tools: {} },
        serverInfo: { name: "vela", version: "1" },
      });
    case "ping":
      return reply({});
    case "tools/list":
      return reply({
        tools: tools.map((name) => ({
          name,
          inputSchema: { type: "object" },
          annotations: { readOnlyHint: true },
        })),
      });
    case "tools/call":
      break;
    default:
      return Response.json({ ...base, error: { code: -32601, message: "unknown method" } });
  }
  const params = message.params;
  check(object(params) && typeof params.name === "string" && tools.includes(params.name));
  const args = params.arguments ?? {};
  check(object(args));
  let payload: unknown,
    isError = false,
    cap = ctx.policy.max_bytes;
  if (params.name === "vela_evidence" && Object.hasOwn(args, "artifact_id")) {
    payload = { error: "unsupported_on_edge", telemetry_untrusted: true };
    isError = true;
  } else if (params.name === "vela_describe") {
    const root = !args.topic || args.topic === "root";
    cap = root ? 1024 : 1536;
    payload = {
      telemetry_untrusted: true,
      ...(root
        ? { tools, ops: capabilities(env, ctx).ops }
        : args.topic === "targets"
          ? { targets: ctx.allowed_targets }
          : capabilities(env, ctx)),
    };
  } else if (params.name === "vela_job") {
    payload = { coverage: "unavailable", reasons: ["job_not_found"], telemetry_untrusted: true };
  } else {
    const now = Date.now();
    const op =
      params.name === "vela_status" ? "status" : params.name === "vela_evidence" ? "logs" : args.op;
    const request =
      params.name === "vela_query" && args.v !== undefined
        ? args
        : {
            v: 1,
            operation: { op, service: args.service },
            range: args.range ?? { from_ms: now - 300000, to_ms: now },
            targets: args.target ? { mode: "ids", ids: [args.target] } : undefined,
            budget: { max_bytes: args.max_bytes },
            capture_snapshot: args.capture_snapshot,
            snapshot: args.snapshot,
          };
    try {
      payload = await execute(env, ctx, wasm, request);
    } catch (err) {
      if (!(err instanceof Response)) throw err;
      payload = { error: "query rejected", telemetry_untrusted: true };
      isError = true;
    }
  }
  const text = JSON.stringify(payload);
  return reply({
    content: [
      { type: "text", text: size(text) <= cap ? text : '{"truncated":true,"telemetry_untrusted":true}' },
    ],
    isError,
  });
}
