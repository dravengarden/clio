import { DatabaseSync } from "node:sqlite";
import { readFileSync } from "node:fs";
import { createHash } from "node:crypto";
import { worker } from "../../../rust/target/edge/handler.js";
import { Bridge } from "../../../rust/target/edge/wasm.js";
export const module = new WebAssembly.Module(
  readFileSync(
    new URL("../../../rust/target/wasm32-unknown-unknown/release/vela_wasm.wasm", import.meta.url),
  ),
);
export const wasm = await Bridge.load(module);
export const hash = (data) => createHash("sha256").update(data).digest("hex");
const migration = readFileSync(new URL("../migrations/0001_initial.sql", import.meta.url), "utf8");
class Database {
  db = new DatabaseSync(":memory:");
  constructor() {
    this.db.exec(migration);
  }
  prepare(query) {
    return { query, args: [], bind: (...args) => ({ query, args }) };
  }
  async batch(statements) {
    this.hook?.("before", statements);
    this.db.exec("BEGIN IMMEDIATE");
    let results;
    try {
      results = statements.map(({ query, args }) => {
        const stmt = this.db.prepare(query);
        const results = stmt.all(...args);
        const changes = /^\s*SELECT/i.test(query) ? 0 : this.db.prepare("SELECT changes() n").get().n;
        return { results, meta: { changes, rows_read: results.length, rows_written: changes } };
      });
      this.db.exec("COMMIT");
    } catch (e) {
      this.db.exec("ROLLBACK");
      throw e;
    }
    this.hook?.("after", statements);
    return results;
  }
}
class Bucket {
  data = new Map();
  async put(key, stream, { sha256 }) {
    this.stream = stream;
    const data = new Uint8Array(await new Response(stream).arrayBuffer());
    if (hash(data) !== sha256) throw Error("checksum mismatch");
    await this.before?.(key);
    this.data.set(key, data);
    await this.after?.(key);
    return { size: this.size ?? data.length };
  }
  async get(key, options) {
    const data = this.data.get(key);
    if (data) return new Response(options ? data.slice(options.range.offset, options.range.offset + options.range.length) : data);
  }
  async delete(key) {
    await this.ondelete?.(key);
    this.data.delete(key);
  }
}
export const roles = [
  "relay_producer",
  "relay_drainer",
  "hub_import",
  "query_read",
  "doorbell",
  "operator_usage",
];
export const tokens = roles.map((role) => ({
  role,
  token: role,
  tenant_id: "example",
  authorized_node_ids: ["edge", "other"],
  allowed_targets: ["live"],
}));
tokens.push({ ...tokens[3], token: "different", tenant_id: "another" });
export function runtime(overrides = {}) {
  const env = {
    DB: new Database(),
    PAYLOADS: new Bucket(),
    NODE_ID: "summary",
    AUTH: JSON.stringify(tokens),
    ENABLE_HUB: true,
    ENABLE_MCP: true,
    ...overrides,
  };
  const service = worker(module);
  function request(path, token, body, extra = {}, method = body === undefined ? "GET" : "POST") {
    const headers = { Authorization: "Bearer " + token, "Content-Type": "application/json", ...extra };
    return new Request("https://example.org/v1/" + path, {
      headers,
      method,
      body: body instanceof Uint8Array ? body : JSON.stringify(body),
    });
  }
  const send = (req) => service.fetch(req, env);
  const call = (...args) => send(request(...args));
  const push = (b, headers = {}) =>
    request("relay/push", "relay_producer", Buffer.from(b.payload_b64, "base64"), {
      "Content-Type":
        b.envelope.payload_encoding === "json" ? "application/octet-stream" : "application/zstd",
      "X-Vela-Batch-Envelope": JSON.stringify(b.envelope),
      "Content-Length": String(b.envelope.encoded_bytes),
      ...headers,
    });
  return {
    env,
    db: env.DB.db,
    bucket: env.PAYLOADS,
    send,
    call,
    push,
    sweep: () => service.scheduled({}, env),
    lease: () => call("relay/lease", "relay_drainer", {}).then((r) => r.json()),
    ack: (item) => call("relay/ack", "relay_drainer", item),
    store: (b) => call("import/batch", "hub_import", b),
    query: (q) => call("query", "query_read", q),
  };
}
export const item = { service: "api", severity: "info", count: 2, ts_ms: 1 };
export function batch(overrides = {}, items = [item]) {
  const data = Buffer.from(JSON.stringify(items));
  return {
    envelope: {
      v: 1,
      node_id: "edge",
      batch_id: "a",
      tier: "l1_summary",
      signal: "logs",
      from_ms: 1,
      to_ms: 2,
      created_ms: 2,
      item_count: items.length,
      payload_encoding: "json",
      encoded_bytes: data.length,
      decoded_bytes: data.length,
      payload_sha256: hash(data),
      ...overrides,
    },
    payload_b64: data.toString("base64"),
  };
}
export const query = { v: 1, operation: { op: "aggregate" }, range: { from_ms: 1, to_ms: 2 } };
