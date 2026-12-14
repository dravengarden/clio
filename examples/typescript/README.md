# TypeScript / Node / Edge Integration Recipe

## 1. Node.js (Official OTel Auto-Instrumentation)

```bash
npm install @opentelemetry/auto-instrumentations-node @opentelemetry/exporter-logs-otlp-proto

OTEL_SERVICE_NAME=my-api \
OTEL_EXPORTER_OTLP_ENDPOINT=http://127.0.0.1:4318 \
  node --require @opentelemetry/auto-instrumentations-node/register dist/server.js
```

## 2. Edge Workers / Browser (Zero-Dependency OTLP/HTTP JSON)

Use a trusted application relay with authentication and rate limits. Keep Clio local.
Where the full Node SDK is unavailable, send a standard OTLP/HTTP JSON
`ExportLogsServiceRequest` directly via `fetch`:

```ts
export async function emitOtlpLog(
  endpoint: string,
  service: string,
  body: string,
  severityNumber = 17, // ERROR (21 = FATAL)
): Promise<void> {
  const nowNs = `${BigInt(Date.now()) * 1_000_000n}`;
  if (service.length > 128 || new TextEncoder().encode(body).length > 2048) return;
  await fetch(`${endpoint}/v1/logs`, {
    method: "POST",
    signal: AbortSignal.timeout(1500),
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({
      resourceLogs: [
        {
          resource: {
            attributes: [{ key: "service.name", value: { stringValue: service } }],
          },
          scopeLogs: [
            {
              logRecords: [
                { timeUnixNano: nowNs, severityNumber, body: { stringValue: body } },
              ],
            },
          ],
        },
      ],
    }),
  });
}
```

## 3. Verifying Outbound Clio Alert Webhooks (`spec/openapi.yaml`)

```ts
import { createHmac, timingSafeEqual } from "node:crypto";

export interface ClioWebhookEvent {
  event_id: string;
  kind: "alert" | "test";
  severity: "error" | "fatal";
  episode_key: string;
  summary: string;
}

const HEX64 = /^[0-9a-f]{64}$/;
const DIGITS = /^[0-9]{10,13}$/;

export function verifyAndParseClioWebhook(
  secret: string,
  deliveryIdHeader: string,
  timestamp: string,
  signatureHeader: string,
  rawBody: Buffer,
  maxSkewSeconds = 300,
): ClioWebhookEvent | null {
  if (rawBody.length > 4096) return null;
  if (!DIGITS.test(timestamp)) return null;
  const ts = Number(timestamp);
  if (!Number.isSafeInteger(ts) || Math.abs(Math.floor(Date.now() / 1000) - ts) > maxSkewSeconds) {
    return null;
  }
  if (!signatureHeader.startsWith("sha256=")) return null;
  const sigHex = signatureHeader.slice(7);
  if (!HEX64.test(sigHex)) return null;

  const mac = createHmac("sha256", secret);
  mac.update(timestamp, "ascii");
  mac.update(".");
  mac.update(rawBody);
  const expected = Buffer.from(mac.digest("hex"), "ascii");
  const actual = Buffer.from(sigHex, "ascii");
  if (expected.length !== actual.length || !timingSafeEqual(expected, actual)) {
    return null;
  }

  let parsed: unknown;
  try {
    parsed = JSON.parse(rawBody.toString("utf8"));
  } catch {
    return null;
  }
  if (typeof parsed !== "object" || parsed === null || Array.isArray(parsed)) {
    return null;
  }
  const obj = parsed as Record<string, unknown>;
  if (
    typeof obj.event_id !== "string" ||
    deliveryIdHeader !== obj.event_id ||
    (obj.kind !== "alert" && obj.kind !== "test") ||
    (obj.severity !== "error" && obj.severity !== "fatal") ||
    typeof obj.episode_key !== "string" ||
    typeof obj.summary !== "string"
  ) {
    return null;
  }
  // Deduplicate retries using the authenticated `event_id`.
  return {
    event_id: obj.event_id,
    kind: obj.kind,
    severity: obj.severity,
    episode_key: obj.episode_key,
    summary: obj.summary,
  };
}
```

Verify your implementation against `spec/vectors/webhook-signed.json`.


## Correlate a failure

Check zero-code coverage before adding a hook. In an async request
handler, call `span.recordException(error)` and
`span.setStatus({ code: SpanStatusCode.ERROR })` for a failed operation,
then rethrow. In Node, `uncaughtExceptionMonitor` can observe crashes
without changing the default exit behavior.

Set `service.version` on the resource. Use the OpenTelemetry W3C
propagator for `traceparent`. A server can return
`Server-Timing: traceparent;desc="00-..."` using its active span context.
Keep OTLP/HTTP export bounded with a finite queue, small batches and a
short timeout. Omit secrets, locals and request bodies. For unsampled
traces, log `exception.type` and `exception.message` with the trace ID.

Run `clio errors top --from 1h --json`, then `clio errors show <group> --json`.
Use `clio errors compare --release 1.4.0 --against 1.3.0 --json` for
release counts. See [trace settings and diagnostics](../../docs/integration.md).
