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
