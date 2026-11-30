"""event-v1 transports. Every network transport needs an explicit endpoint."""

from __future__ import annotations

import json
import socket
import urllib.request
from typing import Any, Optional

from .contracts import validate_event
from .redact import sanitize_event


class TransportError(Exception):
    pass


def _prepare(event: dict[str, Any]) -> dict[str, Any]:
    clean = sanitize_event(event)
    err = validate_event(clean)
    if err:
        raise TransportError(f"invalid Clio event: {err}")
    return clean


class HttpTransport:
    def __init__(self, endpoint_url: str, bearer_token: Optional[str] = None, timeout_s: float = 5.0) -> None:
        if not endpoint_url.startswith(("https://", "http://")):
            raise ValueError("HttpTransport needs an http(s) endpoint URL")
        self.endpoint_url = endpoint_url
        self.bearer_token = bearer_token
        self.timeout_s = timeout_s

    def send_event(self, event: dict[str, Any]) -> None:
        clean = _prepare(event)
        headers = {"content-type": "application/json", "idempotency-key": clean["id"]}
        if self.bearer_token:
            headers["authorization"] = f"Bearer {self.bearer_token}"
        req = urllib.request.Request(
            self.endpoint_url, data=json.dumps(clean).encode(), headers=headers, method="POST"
        )
        try:
            with urllib.request.urlopen(req, timeout=self.timeout_s) as resp:
                if resp.status >= 300:
                    raise TransportError(f"receiver rejected event: HTTP {resp.status}")
        except OSError as exc:
            raise TransportError(str(exc)) from exc


class UnixSocketTransport:
    """Sends one NDJSON event per connection and expects `{"accepted": true}`."""

    def __init__(self, path: str, timeout_s: float = 5.0) -> None:
        self.path = path
        self.timeout_s = timeout_s

    def send_event(self, event: dict[str, Any]) -> None:
        clean = _prepare(event)
        with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as s:
            s.settimeout(self.timeout_s)
            s.connect(self.path)
            s.sendall(json.dumps(clean).encode() + b"\n")
            data = b""
            while not data.endswith(b"\n"):
                chunk = s.recv(4096)
                if not chunk:
                    break
                data += chunk
        try:
            ack = json.loads(data or b"{}")
        except ValueError as exc:
            raise TransportError("invalid receiver reply") from exc
        if not ack.get("accepted"):
            raise TransportError(f"receiver rejected event: {data.decode(errors='replace').strip()}")
