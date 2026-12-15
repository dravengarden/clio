declare module "*.wasm" {
  const module: WebAssembly.Module;
  export default module;
}
type Row = Record<string, string | number>;
interface D1Result {
  results: Row[];
  meta: { changes: number; rows_read: number; rows_written: number };
}
interface D1PreparedStatement {
  bind(...values: (string | number | null)[]): D1PreparedStatement;
}
interface D1Database {
  prepare(sql: string): D1PreparedStatement;
  batch(statements: D1PreparedStatement[]): Promise<D1Result[]>;
}
interface R2Bucket {
  put(
    key: string,
    data: ReadableStream | Uint8Array,
    opts: { sha256: string },
  ): Promise<{ size: number } | null>;
  get(key: string, options?: {range:{offset:number,length:number}}): Promise<{ body:ReadableStream; arrayBuffer(): Promise<ArrayBuffer> } | null>;
  delete(key: string): Promise<void>;
}
interface WebSocket {
  serializeAttachment(data: unknown): void;
  deserializeAttachment(): unknown;
}
declare class WebSocketRequestResponsePair {
  constructor(request: string, response: string);
}
declare class WebSocketPair {
  0: WebSocket;
  1: WebSocket;
}
interface ResponseInit {
  webSocket?: WebSocket;
}
interface DurableObjectState {
  acceptWebSocket(ws: WebSocket): void;
  getWebSockets(): WebSocket[];
  setWebSocketAutoResponse(pair: WebSocketRequestResponsePair): void;
  storage: {
    get<T>(key: string): Promise<T | undefined>;
    put(key: string, value: unknown): Promise<void>;
  };
  blockConcurrencyWhile<T>(callback: () => Promise<T>): Promise<T>;
}
interface DurableObjectNamespace {
  idFromName(name: string): unknown;
  get(id: unknown): { fetch(request: Request): Promise<Response> };
}
interface ScheduledController {
  scheduledTime: number;
}
