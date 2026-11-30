"""Secret redaction (same patterns as the other SDKs)."""

from __future__ import annotations

import re
from typing import Any

_BEARER = re.compile(r"\b(Bearer)\s+[A-Za-z0-9._~+/-]{10,}", re.IGNORECASE)
_TOKENS = re.compile(r"\b(?:sk-|gh[pous]_|github_pat_|xox[bp]-|AKIA)[A-Za-z0-9_-]{12,}")
_KEYVAL = re.compile(
    r"\b([A-Za-z0-9_.-]*(?:token|secret|password|passwd|api_?key|authorization)[A-Za-z0-9_.-]*)"
    r"\s*([=:])\s*[\"']?[^\s\"',;]{6,}[\"']?",
    re.IGNORECASE,
)
_USERINFO = re.compile(r"(https?://)[^/@\s]+@", re.IGNORECASE)
_USERINFO_PREFIX = re.compile(r"^(https?://)[^/@\s]+@", re.IGNORECASE)


def strip_url_userinfo(url: str) -> str:
    return _USERINFO_PREFIX.sub(r"\1[REDACTED]@", url)


def redact_str(text: str) -> str:
    text = _BEARER.sub(r"\1 [REDACTED]", text)
    text = _TOKENS.sub("[REDACTED]", text)
    text = _KEYVAL.sub(r"\1\2[REDACTED]", text)
    return _USERINFO.sub(r"\1[REDACTED]@", text)


def sanitize_event(event: dict[str, Any], max_body_chars: int = 4096) -> dict[str, Any]:
    """A copy of an event-v1 with secrets redacted and title/body truncated."""
    out = dict(event)
    title = redact_str(str(event.get("title", "")))
    body = redact_str(str(event.get("body", "")))
    out["title"] = title if len(title) <= 256 else title[:253] + "..."
    out["body"] = body if len(body) <= max_body_chars else body[: max(0, max_body_chars - 3)] + "..."
    if event.get("target_url"):
        out["target_url"] = strip_url_userinfo(event["target_url"])
    if event.get("actions") is not None:
        out["actions"] = [
            {"label": a.get("label"), "url": strip_url_userinfo(str(a.get("url", "")))}
            for a in event["actions"]
        ]
    return out
