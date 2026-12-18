"""Minimal OTLP v1 protobuf encoder (stdlib only).

Only the fields the benchmark generators emit are supported. Field numbers
follow opentelemetry-proto v1 (logs, trace, metrics, common, resource).
"""

from __future__ import annotations

import struct

_VARINT_CACHE = [bytes([i]) for i in range(128)]


def varint(n: int) -> bytes:
    if n < 128:
        return _VARINT_CACHE[n]
    out = bytearray()
    while True:
        b = n & 0x7F
        n >>= 7
        if n:
            out.append(b | 0x80)
        else:
            out.append(b)
            return bytes(out)


def _tag(field: int, wire: int) -> bytes:
    return varint((field << 3) | wire)


def ld(field: int, payload: bytes) -> bytes:
    """Length-delimited field."""
    return _tag(field, 2) + varint(len(payload)) + payload


def s(field: int, text: str) -> bytes:
    return ld(field, text.encode())


def fixed64(field: int, n: int) -> bytes:
    return _tag(field, 1) + struct.pack("<Q", n)


def sfixed64(field: int, n: int) -> bytes:
    return _tag(field, 1) + struct.pack("<q", n)


def double(field: int, x: float) -> bytes:
    return _tag(field, 1) + struct.pack("<d", x)


def vint(field: int, n: int) -> bytes:
    if n < 0:
        n += 1 << 64
    return _tag(field, 0) + varint(n)


def any_value(v) -> bytes:
    if isinstance(v, bool):
        return vint(2, int(v))
    if isinstance(v, int):
        return vint(3, v)
    if isinstance(v, float):
        return double(4, v)
    return s(1, str(v))


def kv(key: str, value) -> bytes:
    return s(1, key) + ld(2, any_value(value))


def kvs(field: int, attrs) -> bytes:
    return b"".join(ld(field, kv(k, v)) for k, v in attrs)


def resource(attrs) -> bytes:
    return kvs(1, attrs)


SCOPE = s(1, "vela-bench-sota") + s(2, "1")

SEVERITY = {"trace": 1, "debug": 5, "info": 9, "warn": 13, "warning": 13, "error": 17, "fatal": 21}


def log_record(ts_ns: int, level: str, body: str, attrs, trace_id: bytes = b"", span_id: bytes = b"") -> bytes:
    out = fixed64(1, ts_ns) + vint(2, SEVERITY.get(level, 9)) + s(3, level.upper())
    out += ld(5, s(1, body)) + kvs(6, attrs)
    if trace_id:
        out += ld(9, trace_id)
    if span_id:
        out += ld(10, span_id)
    out += fixed64(11, ts_ns)
    return out


def logs_request(groups) -> bytes:
    """groups: iterable of (resource_attrs, [encoded LogRecord bytes])."""
    out = bytearray()
    for res, recs in groups:
        scope_logs = ld(1, SCOPE) + b"".join(ld(2, r) for r in recs)
        out += ld(1, ld(1, resource(res)) + ld(2, scope_logs))
    return bytes(out)


def span(trace_id: bytes, span_id: bytes, parent: bytes, name: str, kind: int, start_ns: int,
         end_ns: int, attrs, status_code: int = 0, status_msg: str = "") -> bytes:
    out = ld(1, trace_id) + ld(2, span_id)
    if parent:
        out += ld(4, parent)
    out += s(5, name) + vint(6, kind) + fixed64(7, start_ns) + fixed64(8, end_ns) + kvs(9, attrs)
    if status_code:
        st = (s(2, status_msg) if status_msg else b"") + vint(3, status_code)
        out += ld(15, st)
    return out


def traces_request(groups) -> bytes:
    out = bytearray()
    for res, spans in groups:
        scope_spans = ld(1, SCOPE) + b"".join(ld(2, sp) for sp in spans)
        out += ld(1, ld(1, resource(res)) + ld(2, scope_spans))
    return bytes(out)


def number_point(ts_ns: int, start_ns: int, value: float, attrs) -> bytes:
    out = fixed64(2, start_ns) + fixed64(3, ts_ns)
    out += double(4, float(value))
    out += kvs(7, attrs)
    return out


def metric(name: str, unit: str, points: list[bytes], monotonic: bool) -> bytes:
    body = b"".join(ld(1, p) for p in points)
    out = s(1, name) + (s(3, unit) if unit else b"")
    if monotonic:
        out += ld(7, body + vint(2, 2) + vint(3, 1))  # Sum, cumulative, monotonic
    else:
        out += ld(5, body)  # Gauge
    return out


def metrics_request(groups) -> bytes:
    out = bytearray()
    for res, metrics in groups:
        scope_metrics = ld(1, SCOPE) + b"".join(ld(2, m) for m in metrics)
        out += ld(1, ld(1, resource(res)) + ld(2, scope_metrics))
    return bytes(out)
