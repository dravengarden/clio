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
import hashlib
import hmac
import json
import re
import time

_HEX64 = re.compile(r"^[0-9a-f]{64}$")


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
    if (
        not isinstance(timestamp, str)
        or not (10 <= len(timestamp) <= 13)
        or not timestamp.isascii()
        or not timestamp.isdigit()
    ):
        return None
    ts = int(timestamp)
    if abs(int(time.time()) - ts) > max_skew:
        return None
    if not isinstance(signature, str) or not signature.isascii() or not signature.startswith("sha256="):
        return None
    sig_hex = signature[7:]
    if not _HEX64.match(sig_hex):
        return None
    digest = hmac.new(
        secret.encode("utf-8"),
        timestamp.encode("ascii") + b"." + raw_body,
        hashlib.sha256,
    ).hexdigest()
    if not hmac.compare_digest(digest, sig_hex):
        return None
    try:
        event = json.loads(raw_body.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError):
        return None
    if not isinstance(event, dict):
        return None
    event_id = event.get("event_id")
    if not isinstance(event_id, str) or delivery_id_header != event_id:
        return None
    if event.get("kind") not in ("alert", "test"):
        return None
    if event.get("severity") not in ("error", "fatal"):
        return None
    if not isinstance(event.get("episode_key"), str) or not isinstance(event.get("summary"), str):
        return None
    # Deduplicate retries using the authenticated event["event_id"].
    return event
```

Verify your implementation against `spec/vectors/webhook-signed.json`.
