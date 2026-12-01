"""Typed attributes, resources, events, and record encoding (data model §3–5)."""

from __future__ import annotations

import base64
import dataclasses
import json
import math
import time
from collections.abc import Mapping, Sequence
from typing import ClassVar, Literal, Optional, Union

#: A typed attribute value. ``None``, dicts, and other objects are rejected.
#: Integers must fit in a signed 64-bit value.
AttrValue = Union[str, int, float, bool, bytes, Sequence["AttrValue"]]
#: A Clio severity.
Severity = Literal["trace", "debug", "info", "warning", "error", "critical"]
#: Deepest array nesting accepted (the same in every SDK).
MAX_ATTR_DEPTH = 8
_I64_MIN, _I64_MAX = -(2**63), 2**63 - 1
#: Attributes of one record or resource.
Attributes = Mapping[str, AttrValue]

SEVERITIES = ("trace", "debug", "info", "warning", "error", "critical")
_SEVERITY_NUMBERS = {"trace": 1, "debug": 5, "info": 9, "warning": 13, "error": 17, "critical": 21}


def severity_number(severity: str) -> int:
    """Canonical OTel severity number of a Clio severity."""
    return _SEVERITY_NUMBERS[severity]


def _well_formed(s: str) -> bool:
    try:
        s.encode("utf-8")
    except UnicodeEncodeError:  # lone surrogates cannot be UTF-8
        return False
    return True


def encode_value(v: object, depth: int = 0) -> Optional[str]:
    """JSON of one attribute value per data model §3, or None if invalid."""
    if isinstance(v, bool):
        return "true" if v else "false"
    if isinstance(v, int):
        return str(v) if _I64_MIN <= v <= _I64_MAX else None
    if isinstance(v, float):
        if math.isnan(v):
            return '{"@t":"f64","v":"NaN"}'
        if math.isinf(v):
            return '{"@t":"f64","v":"%s"}' % ("Infinity" if v > 0 else "-Infinity")
        return json.dumps(v)
    if isinstance(v, str):
        return json.dumps(v) if _well_formed(v) else None
    if isinstance(v, (bytes, bytearray)):
        return '{"@t":"bytes","v":"%s"}' % base64.b64encode(bytes(v)).decode()
    if isinstance(v, Sequence):  # str and bytes were handled above
        if depth >= MAX_ATTR_DEPTH:
            return None
        parts = [encode_value(e, depth + 1) for e in v]
        if any(p is None for p in parts):
            return None
        return "[" + ",".join(parts) + "]"  # type: ignore[arg-type]
    return None


def encode_attributes(attrs: Attributes) -> Optional[str]:
    """JSON object of attributes, or None if the container, a key, or a value is invalid."""
    if not isinstance(attrs, Mapping):
        return None
    parts = []
    for k, v in attrs.items():
        enc = encode_value(v)
        if enc is None or not isinstance(k, str) or not _well_formed(k):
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
        if not isinstance(self.service, str) or not self.service or not _well_formed(self.service):
            return None
        if not isinstance(self.attributes, Mapping):
            return None
        if self.scope is not None and (not isinstance(self.scope, str) or not _well_formed(self.scope)):
            return None
        # service.name always comes from `service`; an attribute cannot change it.
        attrs = encode_attributes({**dict(self.attributes), "service.name": self.service})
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
            severity: ClassVar[Severity] = "error"
            route: str
            latency_ms: int

            def attributes(self) -> Attributes:
                return {"http.route": self.route, "latency_ms": self.latency_ms}
    """

    name: ClassVar[str]
    severity: ClassVar[Severity]

    def attributes(self) -> Attributes:
        return {f.name: getattr(self, f.name) for f in dataclasses.fields(self)}  # type: ignore[arg-type]


def encode_record(
    severity: str, body: Optional[str], attrs: Optional[Attributes], event_name: Optional[str] = None
) -> Optional[str]:
    """One record line (without ``res``), or None if invalid."""
    if not isinstance(severity, str) or severity not in _SEVERITY_NUMBERS:
        return None
    if body is not None and (not isinstance(body, str) or not _well_formed(body)):
        return None
    if event_name is not None and (not isinstance(event_name, str) or not event_name or not _well_formed(event_name)):
        return None
    if attrs is not None and not isinstance(attrs, Mapping):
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
