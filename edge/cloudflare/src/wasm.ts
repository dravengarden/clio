import { check, object, utf8 } from "./common.js";

export interface Envelope {
  v: 1;
  node_id: string;
  batch_id: string;
  signal: string;
  tier: "raw_relay" | "l1_summary" | "l2_episode" | "l3_alert";
  encoded_bytes: number;
  decoded_bytes: number;
  item_count: number;
  from_ms: number;
  to_ms: number;
  created_ms: number;
  payload_sha256: string;
  payload_encoding: "json" | "zstd_json";
}
export interface Partition {
  node: string;
  signal: string;
  resolution: string;
  range: { from_ms: number; to_ms: number };
}
export interface PartialAggregate {
  count: number;
  failures: number;
  sum: number;
  samples?: number;
  sum_exact?: string;
  min?: number;
  max?: number;
  histogram?: unknown;
}
interface Query {
  encoding: "rows" | "objects";
  operation: {
    op: string;
    mode?: string;
    service?: string;
    metric_field?: string;
    limit?: number;
    value_filter?: unknown;
  };
  capture_snapshot?: boolean;
  snapshot?: unknown;
  range: Partition["range"];
  targets: { mode: string; ids?: string[] };
  budget: {
    deadline_ms: number;
    max_bytes: number;
    max_groups: number;
    max_rows: number;
    max_targets: number;
  };
}
type Abi = {
  memory: WebAssembly.Memory;
  clio_alloc(n: number): number;
  clio_free(ptr: number, len: number): number;
} & Record<string, (p: number, n: number) => number>;
export class Bridge {
  private constructor(private abi: Abi) {}
  static async load(module: WebAssembly.Module) {
    const instance = await WebAssembly.instantiate(module);
    return new Bridge(instance.exports as unknown as Abi);
  }
  private call<T>(name: string, value: unknown): T {
    const a = this.abi,
      bytes = utf8.encode(JSON.stringify(value));
    const ptr = a.clio_alloc(bytes.length);
    check(ptr, 413, "ABI input limit");
    try {
      new Uint8Array(a.memory.buffer, ptr, bytes.length).set(bytes);
      const out = a["clio_" + name](ptr, bytes.length);
      check(out, 503, "ABI memory limit");
      const n = new DataView(a.memory.buffer).getUint32(out, true);
      try {
        const result = JSON.parse(new TextDecoder().decode(new Uint8Array(a.memory.buffer, out + 4, n)));
        check(!object(result) || !result.error, 422, "invalid " + name);
        return result as T;
      } finally {
        a.clio_free(out, n + 4);
      }
    } finally {
      a.clio_free(ptr, bytes.length);
    }
  }
  batch(value: unknown, max: number) {
    check(object(value));
    check(Number(value.encoded_bytes) <= max, 413);
    const partition = this.call<Partition>("validate_batch_v1", value);
    check(Object.values(value).every((x) => typeof x !== "number" || Number.isSafeInteger(x)));
    return { envelope: value as unknown as Envelope, partition };
  }
  query(value: unknown) {
    return this.call<{ query: Query; query_hash: string }>("validate_query_v1", value);
  }
  slice(query: unknown, target: string) {
    return this.call<{ matches: boolean; semantic_hash: string; snapshot: unknown; unselected: string[] }>(
      "snapshot_slice_v1",
      { query, target },
    );
  }
  lift(snapshot: unknown, target: string, semantic_hash: string) {
    return this.call<unknown>("snapshot_lift_v1", { snapshot, target, semantic_hash });
  }
  disjoint(parts: { partition: Partition; batch_id?: string }[]) {
    return this.call<boolean>("check_disjointness", parts);
  }
  aggregate(parts: PartialAggregate[]) {
    return this.call<PartialAggregate>("merge_aggregates", parts);
  }
  columns(cols: string[], rows: unknown[]) {
    return this.call<Record<string, unknown>>("columns", { cols, rows });
  }
  redact(input: unknown) {
    return this.call<unknown>("redact", input);
  }
  logs(parts: unknown[], limit: number, max_bytes: number) {
    return this.call<unknown>("merge_logs", { parts, limit, max_bytes });
  }
  errors(parts: unknown[], k: number) {
    return this.call<unknown>("merge_errors_top", { parts, k });
  }
  status(input: unknown) {
    return this.call<Record<string, unknown>>("derive_service_status", input);
  }
}
