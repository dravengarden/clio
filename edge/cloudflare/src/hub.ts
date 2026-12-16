import type { AuthContext } from "./auth.js";
import { receipt, type Upload } from "./batch.js";
import { check, decode, id, maxBatch, object, size, sql, type Env } from "./common.js";
import type { Envelope } from "./wasm.js";

const ops = ["aggregate", "errors.top", "logs", "status"];
const interval = 300000;
interface Item {
  service: string;
  ts_ms: number;
  count?: number;
  severity?: string;
  episode_key?: string;
  state?: string;
}
export interface Contribution {
  bucket: number;
  from: number;
  to: number;
  json: string;
}
function validate(item: unknown, e: Envelope): asserts item is Item {
  check(
    object(item) &&
      id(item.service) &&
      typeof item.ts_ms === "number" &&
      Number.isSafeInteger(item.ts_ms) &&
      item.ts_ms >= 0 &&
      item.ts_ms < Number.MAX_SAFE_INTEGER,
    422,
  );
  const allowed = e.tier === "l2_episode" ? ["episode_key", "state"] : ["severity", "count"];
  check(
    Object.keys(item).every((k) => ["service", "ts_ms", ...allowed].includes(k)),
    422,
  );
  if (e.tier === "l2_episode") {
    check(
      typeof item.episode_key === "string" &&
        item.episode_key.length > 0 &&
        size(item.episode_key) <= 256 &&
        (item.state == null || id(item.state)),
      422,
    );
  } else {
    const levels =
      e.tier === "l3_alert"
        ? ["error", "critical", "fatal"]
        : ["trace", "debug", "info", "warning", "error", "critical", "fatal"];
    check(
      typeof item.severity === "string" &&
        levels.includes(item.severity) &&
        typeof item.count === "number" &&
        Number.isSafeInteger(item.count) &&
        item.count > 0 &&
        item.count <= 1000000000,
      422,
    );
  }
}

// Shippers can chunk one receipt millisecond across several batches. Bucket
// by event time within each immutable receipt, retaining the original bounds.
export function summaries(input: Upload) {
  const { envelope: e, data } = input;
  check(data instanceof Uint8Array && e.tier !== "raw_relay" && e.signal === "logs", 422);
  const items = decode(data);
  check(Array.isArray(items) && items.length === e.item_count, 422);
  check(items.length <= 8192, 413);
  const groups = new Map<number, Item[]>();
  for (const item of items) {
    validate(item, e);
    const bucket = Math.floor(item.ts_ms / interval) * interval;
    const list = groups.get(bucket) ?? [];
    list.push(item);
    groups.set(bucket, list);
    check(groups.size <= 16, 413);
  }
  return Array.from(groups, ([bucket, list]) => {
    const json = JSON.stringify(list),
      times = list.map((i) => i.ts_ms);
    check(size(json) <= 262144, 413);
    return { bucket, json, from: Math.min(...times), to: Math.max(...times) + 1 };
  });
}
export async function store(db: D1Database, ctx: AuthContext, e: Envelope, parts: Contribution[]) {
  const owner = crypto.randomUUID(),
    key = [ctx.tenant_id, e.node_id, e.batch_id];
  const where = "tenant_id=? AND node_id=? AND batch_id=?";
  const results = await db.batch([
    sql(
      db,
      `INSERT OR IGNORE INTO hub_receipts(tenant_id,node_id,batch_id,payload_sha256,tier,signal,
      from_ms,to_ms,received_ms,owner) VALUES(?,?,?,?,?,?,?,?,?,?)`,
      ...key,
      e.payload_sha256,
      e.tier,
      e.signal,
      e.from_ms,
      e.to_ms,
      Date.now(),
      owner,
    ),
    ...parts.map((p) =>
      sql(
        db,
        `INSERT INTO hub_contributions(tenant_id,node_id,batch_id,bucket_5m,tier,signal,
      from_ms,to_ms,resolution,payload_sha256,contribution_json)
      SELECT tenant_id,node_id,batch_id,?,tier,signal,?,?,?,payload_sha256,?
      FROM hub_receipts WHERE ${where} AND owner=?`,
        p.bucket,
        p.from,
        p.to,
        e.tier === "l1_summary" ? "l1" : "l2",
        p.json,
        ...key,
        owner,
      ),
    ),
    sql(db, `SELECT payload_sha256,owner FROM hub_receipts WHERE ${where}`, ...key),
  ]);
  const found = results[results.length - 1].results[0];
  return receipt(ctx, e, found, found.owner !== owner);
}
export function capabilities(env: Env, ctx: AuthContext) {
  return {
    node: env.NODE_ID,
    proto: [1],
    assertions_v1: false,
    artifacts_v1: env.ARTIFACTS_ENABLED === true,
    plan_v1: false,
    compare_v1: false,
    assertion_joins_v1: false,
    snapshot_v1: false,
    raw_l0_import_v1: false,
    version: "1",
    ops,
    supported_import_encodings: ["json"],
    limits: {
      max_bytes: ctx.policy.max_bytes,
      max_batch_bytes: maxBatch(env),
      max_window_ms: 86400000,
      max_rows: 256,
      max_groups: 128,
    },
  };
}
/** What a shipper or drainer negotiates. Reads no D1, R2 or Durable Object. */
export function transport(env: Env, ctx: AuthContext) {
  return {
    node: env.NODE_ID,
    proto: [1],
    version: "1",
    // Summaries carry no L0 source ranges; only the relay keeps envelopes whole.
    features: ctx.role === "hub_import" ? [] : ["source_range_v1"],
    raw_l0_import_v1: false,
    supported_import_encodings: ["json"],
    limits: { max_batch_bytes: maxBatch(env) },
  };
}
export async function scan(db: D1Database, ctx: AuthContext, from: number, to: number) {
  const result: Row[] = [];
  for (const node of ctx.authorized_node_ids) {
    const [page] = await db.batch([
      sql(
        db,
        `SELECT * FROM hub_contributions
      WHERE tenant_id=? AND node_id=? AND bucket_5m>=? AND bucket_5m<?
      ORDER BY bucket_5m DESC LIMIT ?`,
        ctx.tenant_id,
        node,
        Math.floor(from / interval) * interval,
        to,
        9 - result.length,
      ),
    ]);
    result.push(...page.results);
    if (result.length === 9) break;
  }
  return { rows: result.slice(0, 8), truncated: result.length > 8 };
}

export function select(row: Row, from: number, to: number, service?: string): Item[] {
  const items: Item[] = JSON.parse(String(row.contribution_json));
  return items.filter((i) => i.ts_ms >= from && i.ts_ms < to && (!service || service === i.service));
}
