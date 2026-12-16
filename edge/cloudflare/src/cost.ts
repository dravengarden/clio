import { check, fail, id, object, parse, rows, type Env } from "./common.js";

const DAY = 86400000;
const max = (1n << 63n) - 1n;
export function uint(value: unknown, limit = (1n << 64n) - 1n) {
  check(
    typeof value === "bigint" ||
      (typeof value === "number" && Number.isSafeInteger(value)) ||
      (typeof value === "string" && /^(0|[1-9][0-9]{0,19})$/.test(value)),
    400,
    "expected decimal integer",
  );
  const n = BigInt(value);
  check(n >= 0n && n <= limit, 400, "counter overflow");
  return n;
}
const keys = [
  "worker_requests",
  "r2_class_a_ops",
  "r2_class_b_ops",
  "r2_stored_bytes",
  "d1_rows_read",
  "d1_rows_written",
  "do_requests",
  "do_active_ms",
  "l3_alert_bytes",
] as const;
type Metric = (typeof keys)[number];
type Counts = Record<Metric, bigint>;
type Lane = "normal" | "l3_alert" | "sweep";
const counts = (f: (k: Metric) => bigint) => Object.fromEntries(keys.map((k) => [k, f(k)])) as Counts;
const decimal = (c: Counts) => Object.fromEntries(keys.map((k) => [k, String(c[k])]));
const day = () => Math.floor(Date.now() / DAY) * DAY;
function limits(env: Env, lane: Lane) {
  const raw = lane === "normal" ? env.LIMITS : lane === "l3_alert" ? env.EMERGENCY_LIMITS : undefined;
  const cfg = parse(raw ?? "{}");
  check(object(cfg) && Object.keys(cfg).every((k) => keys.some((m) => k === m)), 503);
  const defaults: Partial<Counts> =
    lane === "normal"
      ? {}
      : lane === "sweep"
        ? {
            worker_requests: 1440n,
            r2_class_a_ops: 11520n,
            d1_rows_read: 3000000n,
            d1_rows_written: 600000n,
          }
        : {
            worker_requests: 32n,
            l3_alert_bytes: 65536n,
            r2_stored_bytes: 65536n,
            r2_class_a_ops: 32n,
            d1_rows_read: 32768n,
            d1_rows_written: 4096n,
            do_requests: 32n,
            do_active_ms: 32000n,
          };
  return counts((k) => uint(cfg[k] ?? defaults[k] ?? (lane === "normal" ? max : 0n), max));
}

// Read, compute losslessly, then compare-and-swap the entire window. Never
// perform integer addition in SQLite (which promotes overflow to REAL).
async function adjust(
  db: D1Database,
  start: number,
  lane: Lane,
  reservation: Counts,
  cap?: Counts,
  actual?: Counts,
) {
  for (let i = 0; i < 10; i++) {
    const [old] = await rows(
      db,
      "SELECT * FROM cost_windows WHERE window_start_ms=? AND lane=?",
      start,
      lane,
    );
    // Only settled expenditure can be reconciled. Requests and alert bytes
    // are irrevocably consumed on admission, even if dispatch fails.
    const held = JSON.parse(String(old?.reserved ?? "{}"));
    const upfront = (k: Metric) => k === "worker_requests" || k === "l3_alert_bytes";
    const reserved = counts((k) =>
      uint(uint(held[k] ?? 0, max) + (upfront(k) ? 0n : actual ? -reservation[k] : reservation[k]), max),
    );
    const spent = counts(
      (k) =>
        uint(old?.[k] ?? 0, max) + (upfront(k) ? (actual ? 0n : reservation[k]) : (actual?.[k] ?? 0n)),
    );
    const next = counts((k) => spent[k] + reserved[k]);
    if (cap && keys.some((k) => next[k] > cap[k])) return null;
    const values = [JSON.stringify(decimal(reserved)), ...keys.map((k) => String(uint(spent[k], max)))];
    const version = crypto.randomUUID();
    const changed = old
      ? await rows(
          db,
          `UPDATE cost_windows SET version=?,reserved=?,${keys.map((k) => k + "=?")}
        WHERE window_start_ms=? AND lane=? AND version=? RETURNING version`,
          version,
          ...values,
          start,
          lane,
          old.version,
        )
      : await rows(
          db,
          `INSERT OR IGNORE INTO cost_windows(window_start_ms,window_end_ms,lane,version,reserved,${keys})
        VALUES(?,?,?,?,?,${keys.map(() => "?")}) RETURNING version`,
          start,
          start + DAY,
          lane,
          version,
          ...values,
        );
    if (changed.length) return cap && keys.some((k) => next[k] > 0n && next[k] * 10n >= cap[k] * 8n);
  }
  fail(503, "cost contention");
}

export interface Plan {
  path: string;
  bytes?: number;
  emergency?: boolean;
  bell?: boolean;
}
export async function guarded(env: Env, plan: Plan, dispatch: (env: Env) => Promise<Response>) {
  const start = day(),
    sweep = plan.path === "sweep",
    bytes = BigInt(plan.bytes ?? 0);
  const reserved = counts(() => 0n);
  reserved.worker_requests = 1n;
  reserved.d1_rows_read = sweep ? 2048n : 1024n;
  reserved.d1_rows_written = sweep ? 384n : 128n;
  if (plan.path === "relay/push" || plan.path === "artifact_put") {
    reserved.r2_class_a_ops = 1n;
    reserved.r2_stored_bytes = bytes;
  }
  if (plan.path === "relay/ack" || sweep) reserved.r2_class_a_ops = sweep ? 8n : 1n;
  if (plan.path === "relay/lease" || plan.path === "artifact_get") reserved.r2_class_b_ops = 1n;
  if (plan.bell) {
    reserved.do_requests = 1n;
    reserved.do_active_ms = 1000n;
  }
  let lane: Lane = sweep ? "sweep" : "normal";
  let warning = await adjust(env.DB, start, lane, reserved, limits(env, lane));
  if (warning === null && plan.emergency) {
    lane = "l3_alert";
    reserved.l3_alert_bytes = bytes;
    warning = await adjust(env.DB, start, lane, reserved, limits(env, lane));
  }
  check(warning !== null, 429, "cost limit");
  const actual = counts(() => 0n);
  actual.worker_requests = 1n;
  actual.l3_alert_bytes = reserved.l3_alert_bytes;
  const bucket = env.PAYLOADS;
  const metered: Env = {
    ...env,
    DB: {
      prepare: (q) => env.DB.prepare(q),
      async batch(stmts) {
        const results = await env.DB.batch(stmts);
        for (const { meta } of results) {
          actual.d1_rows_read += uint(meta.rows_read);
          actual.d1_rows_written += uint(meta.rows_written);
        }
        return results;
      },
    },
    PAYLOADS: {
      async put(key, data, options) {
        actual.r2_class_a_ops++;
        const result = await bucket.put(key, data, options);
        if (result) actual.r2_stored_bytes += uint(result.size);
        return result;
      },
      get(key, options) {
        actual.r2_class_b_ops++;
        return bucket.get(key, options);
      },
      delete(key) {
        actual.r2_class_a_ops++;
        return bucket.delete(key);
      },
    },
  };
  const bell = env.DOORBELL;
  if (bell)
    metered.DOORBELL = {
      idFromName: (name) => bell.idFromName(name),
      get: (id) => ({
        async fetch(req) {
          const t = Date.now();
          actual.do_requests++;
          try {
            return await bell.get(id).fetch(req);
          } finally {
            actual.do_active_ms += BigInt(Math.max(1, Date.now() - t));
          }
        },
      }),
    };
  try {
    const response = await dispatch(metered);
    if (warning && response.status !== 101) response.headers.set("X-Vela-Cost-Warning", "80%");
    return response;
  } finally {
    await adjust(env.DB, start, lane, reserved, undefined, actual);
  }
}

function report(snapshot: Row, local: Counts) {
  const baseline = JSON.parse(String(snapshot.baseline)),
    counters = JSON.parse(String(snapshot.counters));
  const delta = counts((k) => uint(local[k] - uint(baseline[k], max), max));
  return {
    ...snapshot,
    authority: snapshot.complete === 1 ? "authoritative" : "metered",
    counters,
    baseline,
    unreported: decimal(delta),
    effective: decimal(counts((k) => uint(uint(counters[k], max) + delta[k], max))),
  };
}
async function totals(db: D1Database, start: number) {
  const windows = await rows(db, "SELECT * FROM cost_windows WHERE window_start_ms=?", start);
  return {
    windows,
    local: counts((k) =>
      uint(
        windows.reduce((s, w) => s + uint(w[k], max), 0n),
        max,
      ),
    ),
  };
}
export async function usage(db: D1Database, start = day()) {
  check(Number.isSafeInteger(start) && start >= 0 && start % DAY === 0);
  const { windows, local } = await totals(db, start);
  const snapshots = await rows(
    db,
    `SELECT * FROM provider_reconciliations WHERE window_start_ms=?
    ORDER BY length(revision) DESC,revision DESC LIMIT 16`,
    start,
  );
  return Response.json({
    authority: "estimated",
    window_start_ms: start,
    window_end_ms: start + DAY,
    counters: decimal(local),
    windows,
    snapshots: snapshots.map((s) => report(s, local)),
  });
}
export async function reconcile(db: D1Database, input: Record<string, unknown>) {
  const {
    provider,
    account_id,
    resource_id,
    window_start_ms: start,
    window_end_ms: end,
    snapshot_id,
    complete,
    counters,
    reported_local: baseline,
  } = input;
  check(
    id(provider) &&
      id(account_id) &&
      id(resource_id) &&
      id(snapshot_id) &&
      typeof complete === "boolean",
  );
  check(
    typeof start === "number" &&
      Number.isSafeInteger(start) &&
      start >= 0 &&
      start % DAY === 0 &&
      end === start + DAY &&
      Number.isSafeInteger(end),
  );
  check(
    object(counters) &&
      Object.keys(counters).every((k) => keys.some((m) => m === k)) &&
      Object.keys(counters).length,
  );
  const revision = String(uint(input.revision));
  const { local } = await totals(db, start);
  const values = counts((k) => {
    if (complete && k !== "l3_alert_bytes")
      check(Object.hasOwn(counters, k), 400, "incomplete provider report");
    return uint(counters[k] ?? 0, max);
  });
  // Only explicitly attested local offsets are covered by this snapshot.
  check(baseline === undefined || object(baseline));
  check(!baseline || Object.keys(baseline).every((k) => Object.hasOwn(counters, k)));
  const offsets = counts((k) => uint(baseline?.[k] ?? 0n, local[k]));
  const identity = [provider, account_id, resource_id, start, end];
  const where =
    "provider=? AND account_id=? AND resource_id=? AND window_start_ms=? AND window_end_ms=?";
  const payload = [
    revision,
    Number(complete),
    JSON.stringify(decimal(values)),
    JSON.stringify(decimal(offsets)),
  ];
  for (const k of keys) uint(values[k] + local[k] - offsets[k], max);
  const inserted = await rows(
    db,
    `INSERT OR IGNORE INTO provider_reconciliations
    (provider,account_id,resource_id,window_start_ms,window_end_ms,snapshot_id,revision,complete,counters,baseline)
    SELECT ?,?,?,?,?,?,?,?,?,? WHERE NOT EXISTS(SELECT 1 FROM provider_reconciliations
      WHERE ${where} AND (length(revision),revision)>=(length(?),?)) RETURNING *`,
    ...identity,
    snapshot_id,
    ...payload,
    ...identity,
    revision,
    revision,
  );
  const row =
    inserted[0] ??
    (
      await rows(
        db,
        `SELECT * FROM provider_reconciliations WHERE ${where} AND snapshot_id=?`,
        ...identity,
        snapshot_id,
      )
    )[0];
  check(
    row && ["revision", "complete", "counters", "baseline"].every((k, i) => row[k] === payload[i]),
    409,
    "stale or conflicting snapshot",
  );
  return Response.json({ ...report(row, local), deduplicated: !inserted.length });
}
