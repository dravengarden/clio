"""Validators for event-v1, verdict-v1, and evidence-ref-v1 (same rules as Rust/Go/TS)."""

from __future__ import annotations

import math
from typing import Any, Optional

CONTRACT_VERSION = 1

TIERS = {"L0", "L1", "L2", "L3"}
KINDS = {"alert", "incident", "change", "deployment", "digest", "health"}
SEVERITIES = {"trace", "debug", "info", "warning", "error", "critical"}
POLICIES = {"none", "ai_first", "human_direct"}
VERDICTS = {"resolved_by_ai", "suppress_noise", "escalate_human", "needs_approval"}


def _non_empty(v: Any, max_len: int) -> bool:
    return isinstance(v, str) and v.strip() != "" and len(v) <= max_len


def _http_url(v: Any) -> bool:
    return isinstance(v, str) and v.startswith(("https://", "http://")) and len(v) <= 1024


def _number(v: Any) -> bool:
    return isinstance(v, (int, float)) and not isinstance(v, bool) and math.isfinite(v)


def validate_evidence_ref(value: Any) -> Optional[str]:
    """Return an error message, or None when valid."""
    if not isinstance(value, dict):
        return "evidence_ref must be an object"
    if not _non_empty(value.get("machine"), 128):
        return "evidence_ref.machine must be non-empty"
    window = value.get("window_ms")
    if not isinstance(window, list) or len(window) != 2:
        return "evidence_ref.window_ms must have 2 timestamps"
    start, end = window
    if not _number(start) or not _number(end) or start < 0 or start > end:
        return "evidence_ref.window_ms invalid"
    hints = value.get("hints")
    if hints is not None:
        if not isinstance(hints, list) or len(hints) > 16:
            return "evidence_ref.hints invalid"
        for h in hints:
            if not isinstance(h, dict) or not _non_empty(h.get("kind"), 64):
                return "evidence_ref.hints[].kind must be non-empty"
    return None


def validate_event(value: Any) -> Optional[str]:
    """Return an error message, or None when valid."""
    if not isinstance(value, dict):
        return "event must be an object"
    e = value
    if e.get("version") != CONTRACT_VERSION:
        return "unsupported version"
    if not _non_empty(e.get("id"), 128) or len(e["id"]) < 8:
        return "invalid id"
    if not _non_empty(e.get("source"), 128):
        return "invalid source"
    if e.get("tier") not in TIERS:
        return "invalid tier"
    if e.get("kind") not in KINDS:
        return "invalid kind"
    if e.get("severity") not in SEVERITIES:
        return "invalid severity"
    if "triage_policy" in e and e["triage_policy"] not in POLICIES:
        return "invalid triage_policy"
    if not _non_empty(e.get("title"), 256):
        return "invalid title"
    if not _non_empty(e.get("body"), 4096):
        return "invalid body"
    if not _non_empty(e.get("created_at"), 64):
        return "invalid created_at"
    if e.get("target_url") is not None and not _http_url(e["target_url"]):
        return "invalid target_url"
    actions = e.get("actions")
    if actions is not None:
        if not isinstance(actions, list) or len(actions) > 8:
            return "invalid actions"
        for a in actions:
            if not isinstance(a, dict) or not _non_empty(a.get("label"), 64) or not _http_url(a.get("url")):
                return "invalid action entry"
    if e.get("evidence_ref") is not None:
        return validate_evidence_ref(e["evidence_ref"])
    return None


def validate_verdict(value: Any) -> Optional[str]:
    """Return an error message, or None when valid."""
    if not isinstance(value, dict):
        return "verdict must be an object"
    v = value
    if v.get("version") != CONTRACT_VERSION:
        return "unsupported version"
    if not _non_empty(v.get("episode_id"), 128):
        return "invalid episode_id"
    if v.get("verdict") not in VERDICTS:
        return "invalid verdict kind"
    if not _non_empty(v.get("summary"), 2048):
        return "invalid summary"
    if not _non_empty(v.get("created_at"), 64):
        return "invalid created_at"
    if v.get("session_url") is not None and not _http_url(v["session_url"]):
        return "invalid session_url"
    return None
