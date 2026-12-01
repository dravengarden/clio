"""Typed attributes, resources, events, and record encoding (data model §3–5)."""

from __future__ import annotations

import base64
import dataclasses
import json
import math
import time
from collections.abc import Mapping, Sequence
from typing import ClassVar, Optional, Union

#: A typed attribute value. ``None``, dicts, and other objects are rejected.
AttrValue = Union[str, int, float, bool, bytes, Sequence["AttrValue"]]
#: Attributes of one record or resource.
Attributes = Mapping[str, AttrValue]

SEVERITIES = ("trace", "debug", "info", "warning", "error", "critical")
_SEVERITY_NUMBERS = {"trace": 1, "debug": 5, "info": 9, "warning": 13, "error": 17, "critical": 21}


def severity_number(severity: str) -> int:
    """Canonical OTel severity number of a Clio severity."""
    return _SEVERITY_NUMBERS[severity]


def encode_value(v: object) -> Optional[str]:
    """JSON of one attribute value per data model §3, or None if invalid."""
    if isinstance(v, bool):
        return "true" if v else "false"
    if isinstance(v, int):
        return str(v)
    if isinstance(v, float):
        if math.isnan(v):
            return '{"@t":"f64","v":"NaN"}'
        if math.isinf(v):
            return '{"@t":"f64","v":"%s"}' % ("Infinity" if v > 0 else "-Infinity")
        return json.dumps(v)
    if isinstance(v, str):
        return json.dumps(v)
    if isinstance(v, (bytes, bytearray)):
        return '{"@t":"bytes","v":"%s"}' % base64.b64encode(bytes(v)).decode()
    if isinstance(v, (list, tuple)):
        parts = [encode_value(e) for e in v]
        if any(p is None for p in parts):
            return None
        return "[" + ",".join(parts) + "]"  # type: ignore[arg-type]
    return None


def encode_attributes(attrs: Attributes) -> Optional[str]:
    """JSON object of attributes, or None if any key or value is invalid."""
    parts = []
    for k, v in attrs.items():
        enc = encode_value(v)
        if enc is None or not isinstance(k, str):
            return None
        parts.append(json.dumps(k) + ":" + enc)
    return "{" + ",".join(parts) + "}"


@dataclasses.dataclass(frozen=True)
class Resource:
    """Who is logging: the service (OTel ``service.name``), other resource
    attributes, and an optional instrumentation scope. Registered once per
    logger and written once per file, not per record."""

    service: str
    attributes: Attributes = dataclasses.field(default_factory=dict)
    scope: Optional[str] = None

    def encode(self) -> Optional[str]:
        """The stored definition body, or None if invalid."""
        if not isinstance(self.service, str) or not self.service:
            return None
        attrs = encode_attributes({"service.name": self.service, **dict(self.attributes)})
        if attrs is None:
            return None
        scope = ',"scope":{"name":%s}' % json.dumps(self.scope) if self.scope else ""
        return '{"resource":{"attributes":%s}%s}' % (attrs, scope)


class LogEvent:
    """Base for typed events. Subclass as a frozen dataclass and set ``name``
    and ``severity``; the dataclass fields become the attributes (override
    ``attributes()`` to use dotted keys)::

        @dataclass(frozen=True)
        class UpstreamTimeout(LogEvent):
            name: ClassVar[str] = "http.upstream_timeout"
            severity: ClassVar[str] = "error"
            route: str
            latency_ms: int

            def attributes(self) -> Attributes:
                return {"http.route": self.route, "latency_ms": self.latency_ms}
    """

    name: ClassVar[str]
    severity: ClassVar[str]

    def attributes(self) -> Attributes:
        return {f.name: getattr(self, f.name) for f in dataclasses.fields(self)}  # type: ignore[arg-type]


def encode_record(
    severity: str, body: Optional[str], attrs: Optional[Attributes], event_name: Optional[str] = None
) -> Optional[str]:
    """One record line (without ``res``), or None if invalid."""
    if severity not in _SEVERITY_NUMBERS or (body is not None and not isinstance(body, str)):
        return None
    now = time.time_ns()
    line = '{"time_unix_nano":%d,"received_unix_nano":%d,"severity_number":%d' % (
        now,
        now,
        _SEVERITY_NUMBERS[severity],
    )
    if body:
        line += ',"body":' + json.dumps(body)
    if attrs:
        enc = encode_attributes(attrs)
        if enc is None:
            return None
        line += ',"attributes":' + enc
    if event_name:
        line += ',"event_name":' + json.dumps(event_name)
    return line + "}"
