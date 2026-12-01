# Python Integration Recipe (Official OpenTelemetry SDK + `logging`)

## Zero-Code Auto-Instrumentation (Recommended)

```bash
pip install opentelemetry-distro opentelemetry-exporter-otlp

OTEL_SERVICE_NAME=my-worker \
OTEL_EXPORTER_OTLP_ENDPOINT=http://127.0.0.1:4318 \
OTEL_EXPORTER_OTLP_PROTOCOL=http/protobuf \
  opentelemetry-instrument python app.py
```

Your application uses Python's standard `logging` module with zero OTel setup
code:

```python
import logging

logging.error("upstream timeout", extra={"http.route": "/v1", "latency_ms": 120})
```

## Verifying Outbound Clio Alert Webhooks (`spec/openapi.yaml`)

```python
import hashlib, hmac, json, time

def verify_and_parse_clio_webhook(
    secret: str,
    delivery_id_header: str,
    timestamp: str,
    signature: str,
    raw_body: bytes,
    max_skew: int = 300,
) -> dict | None:
    if len(raw_body) > 4096:
        return None
    if abs(int(time.time()) - int(timestamp)) > max_skew:
        return None
    digest = hmac.new(secret.encode(), timestamp.encode() + b"." + raw_body, hashlib.sha256).hexdigest()
    if not hmac.compare_digest(f"sha256={digest}", signature):
        return None
    event = json.loads(raw_body.decode("utf-8"))
    if not isinstance(event, dict) or delivery_id_header != event.get("event_id"):
        return None
    # Deduplicate retries using the authenticated event["event_id"].
    return event
```
