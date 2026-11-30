/**
 * Clio TypeScript core (zero runtime dependencies; runs in Cloudflare Workers, Node 22+, and Bun).
 */

export const CONTRACT_VERSION = 1 as const;

export type Tier = "L0" | "L1" | "L2" | "L3";
export type Kind = "alert" | "incident" | "change" | "deployment" | "digest" | "health";
export type Severity = "trace" | "debug" | "info" | "warning" | "error" | "critical";
export type TriagePolicy = "none" | "ai_first" | "human_direct";
export type VerdictKind = "resolved_by_ai" | "suppress_noise" | "escalate_human" | "needs_approval";

export interface Action {
  label: string;
  url: string;
}

export interface EvidenceHint {
  kind: string;
  locator?: string | null;
  query?: string | null;
}

export interface EvidenceRef {
  machine: string;
  service?: string | null;
  unit?: string | null;
  evidence_id?: string | null;
  scope?: string | null;
  window_ms: [number, number];
  hints?: EvidenceHint[];
}

export interface Event {
  version: 1;
  id: string;
  episode_key?: string | null;
  source: string;
  machine?: string | null;
  tier: Tier;
  kind: Kind;
  severity: Severity;
  triage_policy?: TriagePolicy;
  title: string;
  body: string;
  target_url?: string | null;
  labels?: Record<string, string>;
  actions?: Action[];
  evidence_ref?: EvidenceRef;
  attrs?: Record<string, unknown>;
  created_at: string;
}

export interface Verdict {
  version: 1;
  episode_id: string;
  dispatch_id?: string | null;
  verdict: VerdictKind;
  summary: string;
  actions_taken?: string[];
  recommended_next_step?: string | null;
  session_url?: string | null;
  sources_checked?: string[];
  created_at: string;
}

export interface RecordLine {
  ts_ms: number;
  id?: string | null;
  level: Severity;
  service: string;
  code?: string | null;
  trace_id?: string | null;
  msg: string;
  fields?: Record<string, unknown>;
}

const TIERS = new Set<string>(["L0", "L1", "L2", "L3"]);
const KINDS = new Set<string>(["alert", "incident", "change", "deployment", "digest", "health"]);
const SEVERITIES = new Set<string>(["trace", "debug", "info", "warning", "error", "critical"]);
const POLICIES = new Set<string>(["none", "ai_first", "human_direct"]);
const VERDICTS = new Set<string>(["resolved_by_ai", "suppress_noise", "escalate_human", "needs_approval"]);

function isNonEmpty(v: unknown, maxLen: number): v is string {
  return typeof v === "string" && v.trim().length > 0 && v.length <= maxLen;
}

function isHttpUrl(v: unknown): v is string {
  return typeof v === "string" && (v.startsWith("https://") || v.startsWith("http://")) && v.length <= 1024;
}

export function validateEvidenceRef(value: unknown): string | null {
  if (typeof value !== "object" || value === null || Array.isArray(value)) return "evidence_ref must be an object";
  const ev = value as Partial<EvidenceRef>;
  if (!isNonEmpty(ev.machine, 128)) return "evidence_ref.machine must be non-empty";
  if (!Array.isArray(ev.window_ms) || ev.window_ms.length !== 2) return "evidence_ref.window_ms must have 2 timestamps";
  const [start, end] = ev.window_ms;
  if (!Number.isFinite(start) || !Number.isFinite(end) || start < 0 || start > end) return "evidence_ref.window_ms invalid";
  if (ev.hints !== undefined) {
    if (!Array.isArray(ev.hints) || ev.hints.length > 16) return "evidence_ref.hints invalid";
    for (const h of ev.hints) {
      if (!isNonEmpty(h?.kind, 64)) return "evidence_ref.hints[].kind must be non-empty";
    }
  }
  return null;
}

export function validateEvent(value: unknown): string | null {
  if (typeof value !== "object" || value === null || Array.isArray(value)) return "event must be an object";
  const e = value as Partial<Event>;
  if (e.version !== CONTRACT_VERSION) return "unsupported version";
  if (!isNonEmpty(e.id, 128) || e.id.length < 8) return "invalid id";
  if (!isNonEmpty(e.source, 128)) return "invalid source";
  if (!TIERS.has(String(e.tier))) return "invalid tier";
  if (!KINDS.has(String(e.kind))) return "invalid kind";
  if (!SEVERITIES.has(String(e.severity))) return "invalid severity";
  if (e.triage_policy !== undefined && !POLICIES.has(e.triage_policy)) return "invalid triage_policy";
  if (!isNonEmpty(e.title, 256)) return "invalid title";
  if (!isNonEmpty(e.body, 4096)) return "invalid body";
  if (!isNonEmpty(e.created_at, 64)) return "invalid created_at";
  if (e.target_url !== undefined && e.target_url !== null && !isHttpUrl(e.target_url)) return "invalid target_url";
  if (e.actions !== undefined) {
    if (!Array.isArray(e.actions) || e.actions.length > 8) return "invalid actions";
    for (const a of e.actions) {
      if (!isNonEmpty(a?.label, 64) || !isHttpUrl(a?.url)) return "invalid action entry";
    }
  }
  if (e.evidence_ref !== undefined && e.evidence_ref !== null) {
    const err = validateEvidenceRef(e.evidence_ref);
    if (err) return err;
  }
  return null;
}

export function validateVerdict(value: unknown): string | null {
  if (typeof value !== "object" || value === null || Array.isArray(value)) return "verdict must be an object";
  const v = value as Partial<Verdict>;
  if (v.version !== CONTRACT_VERSION) return "unsupported version";
  if (!isNonEmpty(v.episode_id, 128)) return "invalid episode_id";
  if (!VERDICTS.has(String(v.verdict))) return "invalid verdict kind";
  if (!isNonEmpty(v.summary, 2048)) return "invalid summary";
  if (!isNonEmpty(v.created_at, 64)) return "invalid created_at";
  if (v.session_url !== undefined && v.session_url !== null && !isHttpUrl(v.session_url)) return "invalid session_url";
  return null;
}

export function stripUrlUserinfo(url: string): string {
  return url.replace(/^(https?:\/\/)[^/@\s]+@/i, "$1[REDACTED]@");
}

export function redactString(input: string): string {
  return input
    .replace(/\b(Bearer)\s+[A-Za-z0-9._~+/-]{10,}/gi, "$1 [REDACTED]")
    .replace(/\b(?:sk-|gh[pous]_|github_pat_|xox[bp]-|AKIA)[A-Za-z0-9_-]{12,}/g, "[REDACTED]")
    .replace(/\b([A-Za-z0-9_.-]*(?:token|secret|password|passwd|api_?key|authorization)[A-Za-z0-9_.-]*)\s*([=:])\s*["']?[^\s"',;]{6,}["']?/gi, "$1$2[REDACTED]")
    .replace(/(https?:\/\/)[^/@\s]+@/gi, "$1[REDACTED]@");
}

export function sanitizeEvent(event: Event, maxBodyChars = 4096): Event {
  const body = redactString(event.body);
  const title = redactString(event.title);
  return {
    ...event,
    title: title.length > 256 ? `${title.slice(0, 253)}...` : title,
    body: body.length > maxBodyChars ? `${body.slice(0, Math.max(0, maxBodyChars - 3))}...` : body,
    target_url: event.target_url ? stripUrlUserinfo(event.target_url) : event.target_url,
    actions: event.actions?.map((a) => ({ label: a.label, url: stripUrlUserinfo(a.url) })),
  };
}

export type BudgetDecision = "allow" | "deduplicated" | "quota_exceeded";

export class EpisodeBudget {
  private readonly cooldownMs: number;
  private readonly windowMs: number;
  private readonly maxWrites: number;
  private windowStart = 0;
  private writes = 0;
  private readonly seen = new Map<string, number>();

  constructor(cooldownMs: number, windowMs: number, maxWritesPerWindow: number) {
    this.cooldownMs = cooldownMs;
    this.windowMs = Math.max(1, windowMs);
    this.maxWrites = maxWritesPerWindow;
  }

  admit(episodeKey: string, nowMs: number): BudgetDecision {
    if (nowMs - this.windowStart >= this.windowMs) {
      this.windowStart = nowMs;
      this.writes = 0;
      for (const [k, ts] of this.seen) {
        if (nowMs - ts >= this.cooldownMs) this.seen.delete(k);
      }
    }
    const prev = this.seen.get(episodeKey);
    if (prev !== undefined && nowMs - prev < this.cooldownMs) return "deduplicated";
    if (this.writes >= this.maxWrites) return "quota_exceeded";
    this.writes += 1;
    this.seen.set(episodeKey, nowMs);
    return "allow";
  }
}

export interface EventTransport {
  send(event: Event): Promise<void>;
}

export interface FetcherLike {
  fetch(request: Request): Promise<Response>;
}

/** Outbound event-v1 transport for Cloudflare Worker Service Bindings (e.g. Hermes) or standard fetch. */
export class ServiceBindingTransport implements EventTransport {
  private readonly fetcher: FetcherLike;
  private readonly endpointUrl: string;
  private readonly bearerToken?: string;

  /** `endpointUrl` is required: there is no default receiver. */
  constructor(fetcher: FetcherLike, endpointUrl: string, bearerToken?: string) {
    if (!/^https?:\/\//.test(endpointUrl)) throw new Error("ServiceBindingTransport needs an http(s) endpoint URL");
    this.fetcher = fetcher;
    this.endpointUrl = endpointUrl;
    this.bearerToken = bearerToken;
  }

  async send(event: Event): Promise<void> {
    const clean = sanitizeEvent(event);
    const err = validateEvent(clean);
    if (err) throw new Error(`Invalid Clio event: ${err}`);
    const headers: Record<string, string> = {
      "content-type": "application/json",
      "idempotency-key": clean.id,
    };
    if (this.bearerToken) headers.authorization = `Bearer ${this.bearerToken}`;
    const res = await this.fetcher.fetch(
      new Request(this.endpointUrl, { method: "POST", headers, body: JSON.stringify(clean) }),
    );
    if (!res.ok) throw new Error(`Event receiver rejected event: HTTP ${res.status}`);
  }
}

export interface D1PreparedLike {
  bind(...values: unknown[]): { run(): Promise<{ meta?: { changes?: number } }> };
}

export interface D1DatabaseLike {
  prepare(sql: string): D1PreparedLike;
}

export interface D1RotatePlan {
  table: string;
  tsColumn: string;
  cutoff: number | string;
  batchSize?: number;
  maxBatches?: number;
}

export interface D1RotateReport {
  table: string;
  deletedRows: number;
  batchesRun: number;
  hasMore: boolean;
}

const IDENT_RE = /^[A-Za-z_][A-Za-z0-9_]{0,63}$/;

/** Safe, chunked Cloudflare D1 retention cleanup that avoids row/CPU timeout spikes. */
export async function d1Rotate(db: D1DatabaseLike, plan: D1RotatePlan): Promise<D1RotateReport> {
  if (!IDENT_RE.test(plan.table)) throw new Error(`Invalid table identifier: ${plan.table}`);
  if (!IDENT_RE.test(plan.tsColumn)) throw new Error(`Invalid column identifier: ${plan.tsColumn}`);
  const batchSize = Math.max(1, plan.batchSize ?? 500);
  const maxBatches = Math.max(1, plan.maxBatches ?? 10);
  const sql = `DELETE FROM ${plan.table} WHERE rowid IN (SELECT rowid FROM ${plan.table} WHERE ${plan.tsColumn} < ?1 ORDER BY ${plan.tsColumn} ASC LIMIT ?2)`;

  let deletedRows = 0;
  let batchesRun = 0;
  let lastChanges = 0;
  for (let i = 0; i < maxBatches; i++) {
    const result = await db.prepare(sql).bind(plan.cutoff, batchSize).run();
    lastChanges = result.meta?.changes ?? 0;
    deletedRows += lastChanges;
    batchesRun += 1;
    if (lastChanges < batchSize) break;
  }
  return {
    table: plan.table,
    deletedRows,
    batchesRun,
    hasMore: batchesRun === maxBatches && lastChanges >= batchSize,
  };
}

/** Resource/scope definition shared by many records (data model §5). */
export interface Definition {
  resource?: { attributes?: Record<string, unknown>; dropped_attributes_count?: number };
  resource_schema_url?: string;
  scope?: { name?: string; version?: string; attributes?: Record<string, unknown> };
  scope_schema_url?: string;
}

/** A definition with `service.name` and optional extra resource attributes. */
export function serviceDefinition(service: string, attributes: Record<string, unknown> = {}): Definition {
  return { resource: { attributes: { "service.name": service, ...attributes } } };
}

/** One log record in the OTel log data model (data model §4). */
export interface RecordV2 {
  time_unix_nano?: number | bigint;
  observed_time_unix_nano?: number | bigint;
  received_unix_nano?: number | bigint;
  severity_number?: number;
  severity_text?: string;
  body?: unknown;
  attributes?: Record<string, unknown>;
  trace_id?: string;
  span_id?: string;
  flags?: number;
  event_name?: string;
}

const SEVERITY_NUMBERS: Record<Severity, number> = {
  trace: 1,
  debug: 5,
  info: 9,
  warning: 13,
  error: 17,
  critical: 21,
};

/** Canonical OTel severity number of a Clio severity. */
export function severityNumber(severity: Severity): number {
  return SEVERITY_NUMBERS[severity];
}

/** Current time in Unix nanoseconds (millisecond precision). */
export function nowUnixNano(): bigint {
  return BigInt(Date.now()) * 1_000_000n;
}

/** A record with the current time, a severity, a body, and attributes. */
export function newRecord(severity: Severity, body: string, attributes?: Record<string, unknown>): RecordV2 {
  return {
    time_unix_nano: nowUnixNano(),
    severity_number: severityNumber(severity),
    severity_text: severity.toUpperCase(),
    body,
    ...(attributes ? { attributes } : {}),
  };
}

/** JSON text of a value; `bigint`s are written as exact integers. */
export function toJson(value: unknown): string {
  const marks: string[] = [];
  const text = JSON.stringify(value, (_k, v) => {
    if (typeof v === "bigint") {
      marks.push(v.toString());
      return `\u0000bigint${marks.length - 1}\u0000`;
    }
    return v;
  });
  return text.replace(/"\\u0000bigint(\d+)\\u0000"/g, (_m, i: string) => marks[Number(i)]);
}
