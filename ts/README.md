# @dravengarden/clio-core

Zero-dependency TypeScript SDK for [Clio](https://dravengarden.github.io/clio/).

- Entry `.` (Cloudflare Workers, Node 22+, Bun): `record-v2` and `event-v1`
  types and validators, secret redaction, episode storm budgets, a Service
  Binding / fetch event transport (explicit endpoint required), and chunked
  D1 rotation.
- Entry `./node`: `IngestClient`, a best-effort client that feeds records to
  `clio ingest` (CLI ≥ 0.2.0 on `PATH`).

```ts
import { newRecord, serviceDefinition } from "@dravengarden/clio-core";
import { IngestClient } from "@dravengarden/clio-core/node";

const client = new IngestClient({ stream: "/var/lib/myapp/logs" });
const api = serviceDefinition("api", { "host.name": "node-1" });
client.log(api, newRecord("error", "upstream timeout", { "http.route": "/v1" }));
await client.close();
```

MIT licensed.
