/**
 * Node.js Sink and Logger: send records to a `clio ingest` child process
 * (storage §9). A `Logger` call never blocks and never performs I/O; batches are
 * written by a timer, replies are counted. Delivery is best effort.
 */
import { spawn, execFileSync, type ChildProcessByStdio } from "node:child_process";
import type { Readable, Writable } from "node:stream";

type Child = ChildProcessByStdio<Writable, Readable, null>;
import { createInterface } from "node:readline";
import {
  type Attributes,
  type EventType,
  type Resource,
  type Severity,
  encodeRecord,
  encodeResourcePart,
  isEventType,
  withScope,
} from "./index.ts";

export const MIN_CLI_VERSION = "0.2.0";

export interface SinkOptions {
  /** Directory `clio ingest` owns (required). */
  stream: string;
  /** The clio CLI (default `clio` on PATH). */
  binary?: string;
  /** Memory bound for records not yet sent (default 8 MiB). */
  maxQueuedBytes?: number;
  /** Larger records are dropped (default 256 KiB). */
  maxRecordBytes?: number;
  /** Longest a record waits before being sent (default 1000 ms). */
  flushIntervalMs?: number;
  /** Records per batch (default 1000). */
  maxBatchLines?: number;
  /** How long `close` waits for replies (default 2000 ms). */
  closeTimeoutMs?: number;
}

export interface SinkStats {
  enqueued: number;
  dropped: number;
  batches_ok: number;
  batches_failed: number;
  batches_unknown: number;
  restarts: number;
}

/** @internal How a logger submits to its sink. */
interface SinkPort {
  submit(def: string | undefined, line: string | undefined): boolean;
  accepting(): boolean;
}

interface Queued {
  /** Encoded resource definition (shared per logger). */
  def: string;
  line: string;
}

export function versionLess(a: string, b: string): boolean {
  const pa = a.split("-")[0].split(".").map(Number);
  const pb = b.split(".").map(Number);
  for (let i = 0; i < 3; i++) {
    const x = pa[i] || 0;
    const y = pb[i] || 0;
    if (x !== y) return x < y;
  }
  return false;
}

export class Sink {
  private readonly opts: Required<SinkOptions>;
  private queue: Queued[] = [];
  private queuedBytes = 0;
  private closed = false;
  private flushScheduled = false;
  private started = false;
  private seq = 0;
  private child?: Child;
  private pending = new Set<number>();
  private starts: number[] = [];
  private readonly timer: ReturnType<typeof setInterval>;
  private readonly counts: SinkStats = {
    enqueued: 0,
    dropped: 0,
    batches_ok: 0,
    batches_failed: 0,
    batches_unknown: 0,
    restarts: 0,
  };

  /** Checks the CLI version; throws when it is missing or too old. */
  constructor(options: SinkOptions) {
    if (!options.stream) throw new Error("SinkOptions.stream is required");
    this.opts = {
      binary: "clio",
      maxQueuedBytes: 8 << 20,
      maxRecordBytes: 256 << 10,
      flushIntervalMs: 1000,
      maxBatchLines: 1000,
      closeTimeoutMs: 2000,
      ...options,
    };
    // An explicit `undefined` (or a bad value) must not override a default.
    const positive = (v: number | undefined, d: number) => (Number.isFinite(v) && (v as number) > 0 ? (v as number) : d);
    this.opts.binary ||= "clio";
    this.opts.maxQueuedBytes = positive(options.maxQueuedBytes, 8 << 20);
    this.opts.maxRecordBytes = positive(options.maxRecordBytes, 256 << 10);
    this.opts.flushIntervalMs = positive(options.flushIntervalMs, 1000);
    this.opts.maxBatchLines = Math.floor(positive(options.maxBatchLines, 1000));
    this.opts.closeTimeoutMs = positive(options.closeTimeoutMs, 2000);
    const out = execFileSync(this.opts.binary, ["--version"], { encoding: "utf8" }).trim().split(/\s+/);
    const version = out[out.length - 1];
    if (versionLess(version, MIN_CLI_VERSION)) {
      throw new Error(`clio CLI ${version} is older than ${MIN_CLI_VERSION}`);
    }
    this.timer = setInterval(() => this.flush(), this.opts.flushIntervalMs);
    this.timer.unref?.();
  }

  /** Register a resource once and get a logger for it. */
  logger(resource: Resource): Logger {
    // Loggers get a private submission port; the queue itself is runtime-private.
    const port: SinkPort = {
      submit: (def, line) => this.#enqueue(def, line),
      accepting: () => this.#accepting(),
    };
    return new Logger(port, resource);
  }

  #enqueue(def: string | undefined, line: string | undefined): boolean {
    if (def === undefined || line === undefined) return this.drop(1);
    if (this.closed || this.queuedBytes >= this.opts.maxQueuedBytes) return this.drop(1);
    // Limits are in UTF-8 bytes, as the receiver counts them.
    const size = Buffer.byteLength(line);
    if (size > this.opts.maxRecordBytes || this.queuedBytes + size > this.opts.maxQueuedBytes) {
      return this.drop(1);
    }
    this.queue.push({ def, line });
    this.queuedBytes += size;
    this.counts.enqueued++;
    // Never do subprocess I/O inside a log call: send on the next tick.
    if (this.queue.length >= this.opts.maxBatchLines && !this.flushScheduled) {
      this.flushScheduled = true;
      setImmediate(() => {
        this.flushScheduled = false;
        this.flush();
      });
    }
    return true;
  }

  #accepting(): boolean {
    return !this.closed && this.queuedBytes < this.opts.maxQueuedBytes;
  }

  stats(): SinkStats {
    return { ...this.counts };
  }

  /** Stop accepting records, send what is queued, and wait for replies. */
  async close(): Promise<void> {
    if (this.closed) return;
    this.closed = true;
    clearInterval(this.timer);
    this.flush();
    const child = this.child;
    if (!child) return;
    child.stdin.end();
    await new Promise<void>((resolve) => {
      const t = setTimeout(() => {
        child.kill();
        // Outstanding batches will never be answered.
        this.counts.batches_unknown += this.pending.size;
        this.pending.clear();
        resolve();
      }, this.opts.closeTimeoutMs);
      child.once("close", () => {
        clearTimeout(t);
        resolve();
      });
    });
  }

  private drop(n: number): false {
    this.counts.dropped += n;
    return false;
  }

  /** The running child, restarted at most 3 times per minute. */
  private ensureChild(): Child | undefined {
    if (this.child && this.child.exitCode === null && !this.child.killed) return this.child;
    const now = Date.now();
    this.starts = this.starts.filter((t) => now - t < 60_000);
    if (this.starts.length >= 3) return undefined;
    if (this.started) this.counts.restarts++;
    this.started = true;
    this.starts.push(now);
    const child = spawn(this.opts.binary, ["ingest", "--stream", this.opts.stream, "--format", "ndjson"], {
      stdio: ["pipe", "pipe", "ignore"],
    });
    const pending = new Set<number>();
    this.pending = pending;
    child.on("error", () => {});
    child.stdin.on("error", () => {});
    createInterface({ input: child.stdout }).on("line", (line) => {
      try {
        const reply = JSON.parse(line) as { batch?: number; ok?: boolean };
        if (typeof reply.batch !== "number" || !pending.delete(reply.batch)) return;
        if (reply.ok) this.counts.batches_ok++;
        else this.counts.batches_failed++;
      } catch {
        // not a reply
      }
    });
    child.once("close", () => {
      this.counts.batches_unknown += pending.size;
      pending.clear();
      // A child that exited (also on a signal) is replaced on the next flush.
      if (this.child === child) this.child = undefined;
    });
    this.child = child;
    return child;
  }

  private flush(): void {
    const all = this.queue;
    this.queue = [];
    this.queuedBytes = 0;
    // Bounded batches keep each one within the receiver's 4096-definition cap.
    const size = Math.max(1, Math.min(this.opts.maxBatchLines, 4000));
    for (let i = 0; i < all.length; i += size) this.sendBatch(all.slice(i, i + size));
  }

  private sendBatch(records: Queued[]): void {
    const child = this.ensureChild();
    // Do not let a stuck child grow the pipe buffer without bound.
    if (!child || child.stdin.writableLength > this.opts.maxQueuedBytes) {
      this.drop(records.length);
      return;
    }
    // Batch-local definition ids (definitions are encoded once per logger).
    const ids = new Map<string, number>();
    const defs: string[] = [];
    for (const r of records) {
      if (!ids.has(r.def)) {
        defs.push(r.def);
        ids.set(r.def, defs.length);
      }
    }
    const kept = records;
    const seq = ++this.seq;
    const out: string[] = [`{"batch":${seq},"lines":${defs.length + kept.length}}`];
    defs.forEach((body, i) => {
      out.push(`{"clio_def":"res","id":${i + 1}${body.length > 2 ? "," + body.slice(1, -1) : ""}}`);
    });
    for (const r of kept) {
      const id = r.def ? ids.get(r.def) : undefined;
      out.push(id === undefined ? r.line : `${r.line.slice(0, -1)},"res":${id}}`);
    }
    this.pending.add(seq);
    child.stdin.write(out.join("\n") + "\n");
  }
}

/**
 * Logs on behalf of one registered resource. Create it with `sink.logger()`.
 * Every call is non-blocking and returns `false` when the record was dropped
 * (an invalid attribute value, a full queue, or a closed sink; counted in
 * `sink.stats()`).
 */
export class Logger {
  readonly #def: string | undefined;
  readonly #port: SinkPort;
  /** Encoded resource without scope; scopes derive from it, never from caller values. */
  readonly #resourcePart: string | undefined;

  /** @internal Use `sink.logger(resource)`. */
  constructor(port: SinkPort, resource: Resource | { resourcePart: string | undefined; scope?: string }) {
    this.#port = port;
    // The resource is validated and encoded once, from the caller's original
    // values; nothing caller-owned is kept.
    this.#resourcePart =
      "resourcePart" in resource
        ? resource.resourcePart
        : typeof resource === "object" && resource !== null
          ? encodeResourcePart(resource)
          : undefined;
    const scope = "resourcePart" in resource ? resource.scope : (resource as Resource).scope;
    this.#def = this.#resourcePart === undefined ? undefined : withScope(this.#resourcePart, scope);
  }

  /** A logger for the same resource with an instrumentation scope. */
  scope(name: string): Logger {
    return new Logger(this.#port, { resourcePart: this.#resourcePart, scope: name });
  }

  log(severity: Severity, body: string, attributes?: Attributes): boolean {
    if (!this.#port.accepting()) return this.#port.submit(undefined, undefined);
    return this.#port.submit(this.#def, encodeRecord(severity, body, attributes));
  }
  trace(body: string, attributes?: Attributes): boolean {
    return this.log("trace", body, attributes);
  }
  debug(body: string, attributes?: Attributes): boolean {
    return this.log("debug", body, attributes);
  }
  info(body: string, attributes?: Attributes): boolean {
    return this.log("info", body, attributes);
  }
  warn(body: string, attributes?: Attributes): boolean {
    return this.log("warning", body, attributes);
  }
  error(body: string, attributes?: Attributes): boolean {
    return this.log("error", body, attributes);
  }
  fatal(body: string, attributes?: Attributes): boolean {
    return this.log("critical", body, attributes);
  }

  /** Log a typed event declared with `defineEvent`. */
  event<A extends Attributes>(type: EventType<A>, attributes: A): boolean {
    if (!this.#port.accepting() || !isEventType(type)) return this.#port.submit(undefined, undefined);
    return this.#port.submit(this.#def, encodeRecord(type.severity, undefined, attributes, type.name));
  }
}
