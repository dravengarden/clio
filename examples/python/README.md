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
import hashlib, hmac, time

def verify_clio_webhook(secret: str, timestamp: str, signature: str, raw_body: bytes, max_skew: int = 300) -> bool:
    if abs(int(time.time()) - int(timestamp)) > max_skew:
        return False
    digest = hmac.new(secret.encode(), timestamp.encode() + b"." + raw_body, hashlib.sha256).hexdigest()
    return hmac.compare_digest(f"sha256={digest}", signature)
```
