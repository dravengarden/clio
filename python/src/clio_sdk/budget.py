"""Episode storm budget: dedupe within a cooldown and cap writes per window."""

from __future__ import annotations


class EpisodeBudget:
    def __init__(self, cooldown_ms: int, window_ms: int, max_writes_per_window: int) -> None:
        self._cooldown = cooldown_ms
        self._window = max(1, window_ms)
        self._max = max_writes_per_window
        self._window_start = 0
        self._writes = 0
        self._seen: dict[str, int] = {}

    def admit(self, episode_key: str, now_ms: int) -> str:
        """Return "allow", "deduplicated", or "quota_exceeded"."""
        if now_ms - self._window_start >= self._window:
            self._window_start = now_ms
            self._writes = 0
            self._seen = {k: t for k, t in self._seen.items() if now_ms - t < self._cooldown}
        prev = self._seen.get(episode_key)
        if prev is not None and now_ms - prev < self._cooldown:
            return "deduplicated"
        if self._writes >= self._max:
            return "quota_exceeded"
        self._writes += 1
        self._seen[episode_key] = now_ms
        return "allow"
