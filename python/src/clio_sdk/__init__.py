"""Clio Python SDK (zero runtime dependencies)."""

from .budget import EpisodeBudget
from .contracts import (
    CONTRACT_VERSION,
    validate_event,
    validate_evidence_ref,
    validate_verdict,
)
from .ingest import IngestClient, IngestStats
from .records import new_record, service_definition, severity_number
from .redact import redact_str, sanitize_event, strip_url_userinfo
from .transport import HttpTransport, TransportError, UnixSocketTransport

__version__ = "0.2.0"

__all__ = [
    "CONTRACT_VERSION",
    "EpisodeBudget",
    "HttpTransport",
    "IngestClient",
    "IngestStats",
    "TransportError",
    "UnixSocketTransport",
    "new_record",
    "redact_str",
    "sanitize_event",
    "service_definition",
    "severity_number",
    "strip_url_userinfo",
    "validate_event",
    "validate_evidence_ref",
    "validate_verdict",
]
