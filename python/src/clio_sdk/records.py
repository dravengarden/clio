"""record-v2 helpers (data model §4–5). Records and definitions are plain dicts."""

from __future__ import annotations

import time
from typing import Any, Optional

_SEVERITY_NUMBERS = {"trace": 1, "debug": 5, "info": 9, "warning": 13, "error": 17, "critical": 21}


def severity_number(severity: str) -> int:
    """Canonical OTel severity number of a Clio severity."""
    return _SEVERITY_NUMBERS[severity]


def service_definition(service: str, attributes: Optional[dict[str, Any]] = None) -> dict[str, Any]:
    """A resource definition with `service.name` and optional extra attributes."""
    return {"resource": {"attributes": {"service.name": service, **(attributes or {})}}}


def new_record(severity: str, body: Any, attributes: Optional[dict[str, Any]] = None) -> dict[str, Any]:
    """A record with the current time, a severity, a body, and attributes."""
    rec: dict[str, Any] = {
        "time_unix_nano": time.time_ns(),
        "severity_number": severity_number(severity),
        "severity_text": severity.upper(),
        "body": body,
    }
    if attributes:
        rec["attributes"] = attributes
    return rec
