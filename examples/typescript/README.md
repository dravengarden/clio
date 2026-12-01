# TypeScript / Node / Edge Integration Recipe

## 1. Node.js (Official OTel Auto-Instrumentation)

```bash
npm install @opentelemetry/auto-instrumentations-node @opentelemetry/exporter-logs-otlp-proto

OTEL_SERVICE_NAME=my-api \
OTEL_EXPORTER_OTLP_ENDPOINT=http://127.0.0.1:4318 \
  node --require @opentelemetry/auto-instrumentations-node/register dist/server.js
```

## 2. Edge Workers / Browser (Zero-Dependency OTLP/HTTP JSON)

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
  await fetch(`${endpoint}/v1/logs`, {
    method: "POST",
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

export function verifyAndParseClioWebhook(
  secret: string,
  deliveryIdHeader: string,
  timestamp: string,
  signatureHeader: string,
  rawBody: Buffer,
  maxSkewSeconds = 300,
): ClioWebhookEvent | null {
  if (rawBody.length > 4096) return null;
  const ts = Number(timestamp);
  if (!Number.isInteger(ts) || Math.abs(Math.floor(Date.now() / 1000) - ts) > maxSkewSeconds) {
    return null;
  }
  const mac = createHmac("sha256", secret);
  mac.update(timestamp, "utf8");
  mac.update(".");
  mac.update(rawBody);
  const expected = Buffer.from(`sha256=${mac.digest("hex")}`, "utf8");
  const actual = Buffer.from(signatureHeader, "utf8");
  if (expected.length !== actual.length || !timingSafeEqual(expected, actual)) {
    return null;
  }
  const event = JSON.parse(rawBody.toString("utf8")) as ClioWebhookEvent;
  if (typeof event.event_id !== "string" || deliveryIdHeader !== event.event_id) {
    return null;
  }
  // Deduplicate retries using the authenticated `event.event_id`.
  return event;
}
```

Verify your implementation against `spec/vectors/webhook-signed.json`.
