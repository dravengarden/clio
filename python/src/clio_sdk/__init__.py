"""Clio Python SDK (zero runtime dependencies)."""

from .budget import EpisodeBudget
from .contracts import (
    CONTRACT_VERSION,
    validate_event,
    validate_evidence_ref,
    validate_verdict,
)
from .ingest import Logger, Sink, SinkStats
from .records import Attributes, AttrValue, LogEvent, Resource, severity_number
from .redact import redact_str, sanitize_event, strip_url_userinfo
from .transport import HttpTransport, TransportError, UnixSocketTransport

__version__ = "0.2.0"

__all__ = [
    "CONTRACT_VERSION",
    "EpisodeBudget",
    "HttpTransport",
    "Attributes",
    "AttrValue",
    "LogEvent",
    "Logger",
    "Resource",
    "Sink",
    "SinkStats",
    "TransportError",
    "UnixSocketTransport",
    "redact_str",
    "sanitize_event",
    "severity_number",
    "strip_url_userinfo",
    "validate_event",
    "validate_evidence_ref",
    "validate_verdict",
]
