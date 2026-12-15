import { authorize, type AuthContext } from "./auth.js";
import { check, id, object, parse, read, size, type Env } from "./common.js";
import { capabilities, scan, select } from "./hub.js";
import type { Bridge, Partition, PartialAggregate } from "./wasm.js";

async function remote(
  env: Env,
  ctx: AuthContext,
  target: string,
  query: ReturnType<Bridge["query"]>["query"],
) {
  check(ctx.allowed_targets.includes(target), 403);
  const targets = parse(env.TARGETS ?? "{}");
  check(object(targets) && Object.hasOwn(targets, target), 403);
  const cfg = targets[target];
  check(
    object(cfg) &&
      typeof cfg.url === "string" &&
      typeof cfg.token === "string" &&
      cfg.tenant_id === ctx.tenant_id,
    403,
  );
  authorize(ctx, cfg.node_id);
  check(/^https:\/\//i.test(cfg.url) && URL.canParse(cfg.url), 403);
  const url = new URL(cfg.url);
  check(!url.username && !url.password && url.protocol === "https:", 403);
  const partition = { node: cfg.node_id, signal: "logs", resolution: "l0", range: query.range };
  const started = Date.now();
  try {
    let exact = false;
    const advanced = ["assertions", "plan", "compare"].includes(query.operation.op);
    if (advanced || query.operation.metric_field) {
      const hello = await fetch(new URL("/v1/capabilities", url), {
        redirect: "error",
        signal: AbortSignal.timeout(Math.min(query.budget.deadline_ms, 3000)),
        headers: { Authorization: "Bearer " + cfg.token },
      });
      check(hello.ok && !hello.redirected || !advanced, 422);
      if (hello.ok) {
        const caps = await read(hello, 65536);
        if (advanced) check(Array.isArray(caps.features) && caps.features.includes(query.operation.op + "_v1"), 422);
        exact = Array.isArray(caps.features) && caps.features.includes("sum_exact_v1");
      }
    }
    const response = await fetch(new URL("/v1/query", url), {
      method: "POST",
      redirect: "error",
      signal: AbortSignal.timeout(Math.min(query.budget.deadline_ms, 3000)),
      headers: { Authorization: "Bearer " + cfg.token, "Content-Type": "application/json" },
      body: JSON.stringify({ ...query, encoding: "objects", targets: { mode: "local" } }),
    });
    check(response.ok && !response.redirected);
    const body = await read(response, ctx.policy.max_bytes);
    check(
      body.v === 1 && body.op === query.operation.op && body.resolution === "l0" && object(body.data),
    );
    const complete = body.coverage === "complete" && !body.truncated;
    return { partition, exact, body, data: body.data, complete, latency: Date.now() - started };
  } catch {
    return { partition, complete: false, latency: Date.now() - started };
  }
}

export async function execute(env: Env, ctx: AuthContext, wasm: Bridge, input: Record<string, unknown>) {
  const { query, query_hash } = wasm.query({ ...input, tenant_id: ctx.tenant_id });
  const { operation, range, targets, budget } = query,
    { op, service } = operation;
  const { from_ms: from, to_ms: to } = range;
  const advanced = ["assertions", "plan", "compare"].includes(op);
  check(
    Number.isSafeInteger(from) &&
      Number.isSafeInteger(to) &&
      to - from <= 86400000 &&
      (advanced || capabilities(env, ctx).ops.includes(op)),
    422,
  );
  check(
    advanced || Object.keys(operation).every((k) => ["op", "service", "limit", "include_handled", "metric_field"].includes(k)),
    422,
    "unsupported filter",
  );
  check(!service || id(service), 422);
  const cap = Math.min(budget.max_bytes, ctx.policy.max_bytes);
  check(cap >= 1024 && budget.max_rows && budget.max_groups && budget.deadline_ms, 422);
  check(targets.mode !== "group", 403);
  const ids = targets.ids ?? ["local"];
  check(ids.length <= Math.min(8, budget.max_targets) && new Set(ids).size === ids.length, 422);
  const local = ids.includes("local") || ids.includes(env.NODE_ID);
  if (advanced) {
    check(!local && ids.length === 1, 422, "select one live target");
    const leaf = await remote(env, ctx, ids[0], { ...query, budget: { ...budget, max_bytes: cap } });
    check(leaf.body && size(JSON.stringify(leaf.body)) <= cap, 422, "unsupported or unavailable target");
    return { ...leaf.body, query_hash, telemetry_untrusted: true };
  }
  if (operation.metric_field !== undefined) {
    check(op === "aggregate" && !local && !!operation.metric_field, 422, "metric_field requires live L0 targets");
  }
  const others = ids.filter((t) => t !== "local" && t !== env.NODE_ID);
  check(!others.length || op === "aggregate" || op === "logs", 422, "unsupported remote operation");
  const now = Date.now(),
    reasons: string[] = [],
    missing: string[] = [];
  const attempts: Record<string, unknown>[] = [];
  const fragments: { partition: Partition; batch_id?: string }[] = [];
  const aggregates: PartialAggregate[] = [],
    logs: unknown[] = [],
    errors: unknown[] = [];
  const observations = new Map<
    string,
    {
      node: string;
      service: string;
      latest: number;
      warning: boolean;
      critical: boolean;
      count: number;
      failures: number;
    }
  >();
  let truncated = false;
  const maxRows = Math.min(256, budget.max_rows);
  if (local) {
    const page = await scan(env.DB, ctx, from, to);
    truncated = page.truncated;
    if (truncated) reasons.push("contribution_limit");
    const batches = new Map<string, Partition>();
    for (const r of page.rows) {
      const items = select(r, from, to, service);
      if (!items.length) continue;
      const node = String(r.node_id),
        batch_id = String(r.batch_id),
        key = node + "/" + batch_id;
      const bounds = {
        from_ms: Math.max(from, Number(r.from_ms)),
        to_ms: Math.min(to, Number(r.to_ms)),
      };
      const existing = batches.get(key);
      if (existing) {
        existing.range.from_ms = Math.min(existing.range.from_ms, bounds.from_ms);
        existing.range.to_ms = Math.max(existing.range.to_ms, bounds.to_ms);
      } else {
        const partition = {
          node,
          signal: String(r.signal),
          range: bounds,
          resolution: String(r.resolution),
        };
        batches.set(key, partition);
        fragments.push({ partition, batch_id });
      }
      let count = 0,
        failures = 0;
      const counts: Record<string, number> = Object.create(null);
      const rows = [];
      for (const item of items) {
        const failure = ["error", "critical", "fatal"].includes(item.severity ?? "");
        if (op === "status") {
          const key = node + "/" + item.service;
          const status = observations.get(key) ?? {
            node,
            service: item.service,
            latest: 0,
            warning: false,
            critical: false,
            count: 0,
            failures: 0,
          };
          status.latest = Math.max(status.latest, item.ts_ms);
          status.critical ||= item.state === "critical";
          status.warning ||= item.state === "warning";
          status.count += item.count ?? 0;
          if (failure) status.failures += item.count ?? 0;
          observations.set(key, status);
        }
        count += item.count ?? 0;
        if (failure) {
          failures += item.count ?? 0;
          counts[item.service] = (counts[item.service] ?? 0) + (item.count ?? 0);
        }
        if (op === "logs")
          rows.push({
            ts_ms: item.ts_ms,
            level: item.severity === "fatal" ? "critical" : (item.severity ?? "info"),
            service: item.service,
            msg: String(r.tier),
            fields: { count: item.count ?? 0 },
          });
      }
      if (rows.length) {
        rows.sort((a, b) => a.ts_ms - b.ts_ms);
        logs.push({
          node_id: node,
          stream_id: batch_id,
          rows: rows.slice(-maxRows),
          discard_max_ts: rows.at(-maxRows - 1)?.ts_ms,
        });
      }
      aggregates.push({ count, failures, sum: 0 });
      errors.push({ node_id: node, counts, omitted_upper_bound: 0 });
    }
    attempts.push({
      target: env.NODE_ID,
      via: "hub",
      coverage: truncated ? "partial" : "unverified",
      resolution: "mixed",
      as_of_ms: now,
      latency_ms: Date.now() - now,
    });
    reasons.push("summary_coverage_unverified");
  }
  const replies = await Promise.all(others.map((t) => remote(env, ctx, t, query)));
  for (const [i, { partition, exact, data, complete, latency }] of replies.entries()) {
    const target = others[i];
    attempts.push({
      target,
      via: "https",
      coverage: data ? (complete ? "complete" : "partial") : "unavailable",
      resolution: "l0",
      as_of_ms: now,
      latency_ms: latency,
    });
    if (!complete) reasons.push("edge_incomplete");
    if (!data) {
      missing.push(target);
      continue;
    }
    fragments.push({ partition });
    if (op === "logs") {
      check(Array.isArray(data.rows), 422);
      logs.push({
        node_id: partition.node,
        stream_id: target,
        rows: data.rows,
        discard_max_ts: data.discard_max_ts,
      });
    } else {
      const groups = data.groups ?? [data];
      check(Array.isArray(groups) && groups.length <= 128, 422);
      for (const g of groups) {
        check(
          object(g) &&
            typeof g.count === "number" &&
            Number.isSafeInteger(g.count) &&
            g.count >= 0 &&
            typeof g.failures === "number" &&
            Number.isSafeInteger(g.failures) &&
            g.failures >= 0 &&
            g.failures <= g.count,
          422,
        );
        if (operation.metric_field) check(typeof g.sum === "number" && Number.isFinite(g.sum), 422);
        aggregates.push({
          samples: typeof g.samples === "number" ? g.samples : undefined,
          sum_exact: exact && typeof g.sum_exact === "string" ? g.sum_exact : undefined,
          count: g.count,
          failures: g.failures,
          sum: Number(g.sum ?? 0),
          histogram: g.histogram,
        });
      }
    }
  }
  wasm.disjoint(fragments);
  const resolutions = new Set(fragments.map((f) => f.partition.resolution));
  const resolution = resolutions.size === 1 ? [...resolutions][0] : "mixed";
  const total = wasm.aggregate(aggregates);
  check(Number.isSafeInteger(total.count) && Number.isSafeInteger(total.failures), 422);
  let data: unknown;
  if (op === "aggregate") data = { groups: [{ key: {}, ...total }] };
  if (op === "errors.top")
    data = wasm.errors(errors, Math.min(operation.limit ?? 10, 128, budget.max_groups));
  if (op === "logs") {
    data = wasm.logs(logs, maxRows, Math.floor(cap / 2));
    truncated ||= object(data) && data.truncated === true;
    if (query.encoding === "rows" && object(data) && Array.isArray(data.rows)) {
      data = {
        ...wasm.columns(["ts_ms", "level", "service", "trace_id", "msg"], data.rows),
        discard_max_ts: data.discard_max_ts,
      };
    }
  }
  if (op === "status" && observations.size > maxRows) {
    truncated = true;
    reasons.push("service_limit");
  }
  const coverage =
    truncated || reasons.includes("edge_incomplete") ? "partial" : local ? "unverified" : "complete";
  if (op === "status") {
    const services = Array.from(observations.values())
      .slice(0, maxRows)
      .map((o) => {
        const freshness_ms = Math.max(0, now - o.latest);
        return {
          service: o.service,
          node: o.node,
          since_ms: from,
          freshness_ms,
          coverage,
          ...wasm.status({
            coverage,
            freshness_ms,
            max_stale_ms: 300000,
            probe_failed: false,
            critical_episode_open: o.critical,
            warning_episode_open: o.warning,
            error_ratio: o.count ? o.failures / o.count : null,
            observed_requests: o.count,
          }),
        };
      });
    data =
      query.encoding === "rows"
        ? wasm.columns(
            ["node", "service", "state", "measurement_health", "coverage", "freshness_ms"],
            services,
          )
        : { services };
  }
  const result = {
    v: 1,
    op,
    query_hash,
    coverage,
    resolution,
    as_of_ms: now,
    population: "logs",
    truncated,
    telemetry_untrusted: true,
    scope: {
      basis: "explicit",
      expected: attempts.length,
      answered: attempts.length - missing.length,
      missing,
      targets: attempts,
    },
    reasons,
    data: wasm.redact(data),
  };
  if (size(JSON.stringify(result)) > cap) {
    result.data = null;
    result.truncated = true;
    result.coverage = "partial";
    reasons.push("byte_budget");
  }
  check(size(JSON.stringify(result)) <= cap, 413);
  return result;
}
