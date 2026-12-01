# @dravengarden/clio-core

Zero-dependency TypeScript SDK for [Clio](https://dravengarden.github.io/clio/).

- Entry `.` (Cloudflare Workers, Node 22+, Bun): `record` and `event`
  types and validators, typed attributes (`AttrValue`) and events
  (`defineEvent`), the record encoders (`encodeRecord`, `encodeAttributes`,
  `encodeResource`), secret redaction, episode storm budgets, a Service
  Binding / fetch event transport (explicit endpoint required), and chunked
  D1 rotation.
- Entry `./node`: `Sink` and `Logger`, a best-effort sink that feeds records
  to `clio ingest` (CLI ≥ 0.2.0 on `PATH`).

There is one way to log: open a `Sink`, get a `Logger` for a resource, and
log a message with typed attributes or a typed event. Attribute values are
`string | number | bigint | boolean | Uint8Array` or arrays of these; the type
checker rejects anything else. Every call is non-blocking and returns `false`
when the record was dropped (counted in `sink.stats()`).

```ts
import { defineEvent } from "@dravengarden/clio-core";
import { Sink } from "@dravengarden/clio-core/node";

const UpstreamTimeout = defineEvent<{ "http.route": string; latency_ms: number }>("http.upstream_timeout", "error");

const sink = new Sink({ stream: "/var/lib/myapp/logs" });
const log = sink.logger({ service: "api", attributes: { "host.name": "node-1" } });
log.error("upstream timeout", { "http.route": "/v1", latency_ms: 120 });
log.event(UpstreamTimeout, { "http.route": "/v1", latency_ms: 900 });
log.scope("http").info("request served");
await sink.close();
```

MIT licensed.
