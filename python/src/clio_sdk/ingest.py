"""Sink and Logger: feed typed records to a `clio ingest` child process.

A `Logger` call never blocks on I/O: records go to a bounded in-memory queue, and a
background thread writes batches (header, batch-local definitions, records)
and reads replies. Records are dropped and counted when the queue is full or
the child is unavailable; a child that dies is restarted at most three times
per minute.
"""

from __future__ import annotations

import dataclasses
import json
import subprocess
import threading
import time
from collections import deque
from dataclasses import asdict, dataclass
from typing import Optional


from .records import Attributes, LogEvent, Resource, Severity, encode_record

MIN_CLI_VERSION = "0.2.0"


@dataclass
class SinkStats:
    enqueued: int = 0
    dropped: int = 0
    batches_ok: int = 0
    batches_failed: int = 0
    batches_unknown: int = 0
    restarts: int = 0

    def as_dict(self) -> dict[str, int]:
        return asdict(self)


def version_less(a: str, b: str) -> bool:
    def parts(v: str) -> list[int]:
        out = []
        for p in v.split("-")[0].split(".")[:3]:
            try:
                out.append(int(p))
            except ValueError:
                out.append(0)
        return out + [0] * (3 - len(out))

    return parts(a) < parts(b)


class _Child:
    def __init__(self, client: "Sink") -> None:
        self.proc = subprocess.Popen(
            [client.binary, "ingest", "--stream", client.stream, "--format", "ndjson"],
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.DEVNULL,
        )
        self.pending: set[int] = set()
        self.lock = threading.Lock()
        self.reader = threading.Thread(target=self._read, args=(client,), daemon=True)
        self.reader.start()

    def _read(self, client: "Sink") -> None:
        assert self.proc.stdout is not None
        for raw in self.proc.stdout:
            try:
                reply = json.loads(raw)
            except ValueError:
                continue
            seq = reply.get("batch") if isinstance(reply, dict) else None
            with self.lock:
                if seq not in self.pending:
                    continue
                self.pending.discard(seq)
            with client._lock:
                if reply.get("ok"):
                    client._stats.batches_ok += 1
                else:
                    client._stats.batches_failed += 1
        self.proc.stdout.close()
        self.proc.wait()
        with self.lock:
            lost = len(self.pending)
            self.pending.clear()
        with client._lock:
            client._stats.batches_unknown += lost

    def alive(self) -> bool:
        return self.proc.poll() is None


class Sink:
    def __init__(
        self,
        stream: str,
        binary: str = "clio",
        max_queued_bytes: int = 8 << 20,
        max_record_bytes: int = 256 << 10,
        flush_interval_s: float = 1.0,
        max_batch_lines: int = 1000,
        close_timeout_s: float = 2.0,
    ) -> None:
        if not stream:
            raise ValueError("stream is required")
        self.stream = stream
        self.binary = binary
        self.max_queued_bytes = max_queued_bytes
        self.max_record_bytes = max_record_bytes
        self.flush_interval_s = flush_interval_s
        self.max_batch_lines = max_batch_lines if max_batch_lines > 0 else 1000
        self.close_timeout_s = close_timeout_s
        out = subprocess.run([binary, "--version"], capture_output=True, text=True, check=True).stdout.split()
        if not out or version_less(out[-1], MIN_CLI_VERSION):
            raise RuntimeError(f"clio CLI {out[-1] if out else '?'} is older than {MIN_CLI_VERSION}")
        self._lock = threading.Lock()
        self._stats = SinkStats()
        self._queue: deque[tuple[str, str]] = deque()
        self._queued_bytes = 0
        self._closed = False
        self._wake = threading.Event()
        self._child: Optional[_Child] = None
        self._starts: list[float] = []
        self._expired = False
        self._seq = 0
        self._thread = threading.Thread(target=self._run, name="clio-ingest", daemon=True)
        self._thread.start()

    def logger(self, resource: Resource) -> "Logger":
        """Register a resource once and get a logger for it."""
        return Logger(self, resource)

    def _accepting(self) -> bool:
        return not self._closed and self._queued_bytes < self.max_queued_bytes

    def _enqueue(self, definition: Optional[str], line: Optional[str]) -> bool:
        """Queue one encoded record line; False when it was dropped."""
        if definition is None or line is None:
            return self._drop(1)
        n = len(line)
        with self._lock:
            # Checked here, at the final step: close() may have drained.
            if self._closed or n > self.max_record_bytes or self._queued_bytes + n > self.max_queued_bytes:
                self._stats.dropped += 1
                return False
            self._queue.append((definition, line))
            self._queued_bytes += n
            self._stats.enqueued += 1
            full = len(self._queue) >= self.max_batch_lines
        if full:
            self._wake.set()
        return True

    def stats(self) -> SinkStats:
        with self._lock:
            return SinkStats(**self._stats.as_dict())

    def close(self) -> None:
        """Stop accepting records, send what is queued, and wait for replies."""
        if self._closed:
            return
        self._closed = True
        self._wake.set()
        self._thread.join(self.close_timeout_s)
        if self._thread.is_alive():
            # The child stopped reading: kill it so the sender unblocks, and
            # start no replacement; what remains is dropped.
            self._expired = True
            child = self._child
            if child is not None:
                child.proc.kill()
            self._thread.join(self.close_timeout_s)

    def __enter__(self) -> "Sink":
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()

    def _drop(self, n: int) -> bool:
        with self._lock:
            self._stats.dropped += n
        return False

    def _ensure_child(self) -> Optional[_Child]:
        if self._child is not None and self._child.alive():
            return self._child
        if self._expired:
            return None
        now = time.monotonic()
        self._starts = [t for t in self._starts if now - t < 60]
        if len(self._starts) >= 3:
            return None
        if self._child is not None:
            with self._lock:
                self._stats.restarts += 1
        self._starts.append(now)
        try:
            self._child = _Child(self)
        except OSError:
            self._child = None
        # close() may have expired while the child was starting.
        if self._child is not None and self._expired:
            self._child.proc.kill()
            return None
        return self._child

    def _send(self) -> None:
        # Detach the queue in O(1) so producers never wait on a copy.
        with self._lock:
            queue, self._queue = self._queue, deque()
            self._queued_bytes = 0
        # Bounded batches keep each one within the receiver's limits.
        while queue:
            n = min(len(queue), self.max_batch_lines, 4000)
            self._send_batch([queue.popleft() for _ in range(n)])

    def _send_batch(self, records: list[tuple[str, str]]) -> None:
        child = self._ensure_child()
        if child is None:
            self._drop(len(records))
            return
        # Batch-local definition ids (definitions are encoded once per logger).
        ids: dict[str, int] = {}
        bodies: list[str] = []
        for d, _ in records:
            if d not in ids:
                bodies.append(d)
                ids[d] = len(bodies)
        self._seq += 1
        seq = self._seq
        out = [json.dumps({"batch": seq, "lines": len(bodies) + len(records)})]
        for i, body in enumerate(bodies, 1):
            out.append('{"clio_def":"res","id":%d%s}' % (i, "," + body[1:-1] if len(body) > 2 else ""))
        for d, line in records:
            out.append('%s,"res":%d}' % (line[:-1], ids[d]))
        with child.lock:
            child.pending.add(seq)
        try:
            assert child.proc.stdin is not None
            child.proc.stdin.write(("\n".join(out) + "\n").encode())
            child.proc.stdin.flush()
        except (OSError, ValueError):
            with child.lock:
                lost = seq in child.pending
                child.pending.discard(seq)
            if lost:
                with self._lock:
                    self._stats.batches_unknown += 1

    def _run(self) -> None:
        while not self._closed:
            self._wake.wait(self.flush_interval_s)
            self._wake.clear()
            self._send()
        self._send()
        child = self._child
        if child is None:
            return
        try:
            assert child.proc.stdin is not None
            child.proc.stdin.close()
        except OSError:
            pass
        try:
            child.proc.wait(self.close_timeout_s)
        except subprocess.TimeoutExpired:
            child.proc.kill()
        child.reader.join(self.close_timeout_s)


def _with_scope(resource_part: Optional[str], scope: Optional[str]) -> Optional[str]:
    """A definition from an encoded resource part and an optional scope."""
    if resource_part is None:
        return None
    if not scope:
        return resource_part
    if not isinstance(scope, str):
        return None
    try:
        scope.encode("utf-8")
    except UnicodeEncodeError:
        return None
    return '%s,"scope":{"name":%s}}' % (resource_part[:-1], json.dumps(scope))


class Logger:
    """Logs on behalf of one registered resource. Create it with
    ``sink.logger(Resource(...))``. Every call is non-blocking and returns
    False when the record was dropped (an invalid attribute value, a full
    queue, or a closed sink; counted in ``sink.stats()``)."""

    def __init__(self, sink: Sink, resource: Resource) -> None:
        self._sink = sink
        # The resource is validated and encoded once from the caller's values;
        # scopes derive from the encoded form, so nothing caller-owned is kept.
        try:
            part = dataclasses.replace(resource, scope=None).encode() if isinstance(resource, Resource) else None
        except Exception:  # untyped input must not escape logger creation
            part = None
        self._resource_part: Optional[str] = part
        self._definition = _with_scope(part, resource.scope if isinstance(resource, Resource) else None)

    def scope(self, name: str) -> "Logger":
        """A logger for the same resource with an instrumentation scope."""
        child = Logger.__new__(Logger)
        child._sink = self._sink
        child._resource_part = self._resource_part
        child._definition = _with_scope(self._resource_part, name)
        return child

    def log(self, severity: Severity, body: str, attributes: Optional[Attributes] = None) -> bool:
        if not self._sink._accepting():
            return self._sink._drop(1)
        try:
            line = encode_record(severity, body, attributes)
        except Exception:  # untyped input must not escape a log call
            return self._sink._drop(1)
        return self._sink._enqueue(self._definition, line)

    def trace(self, body: str, attributes: Optional[Attributes] = None) -> bool:
        return self.log("trace", body, attributes)

    def debug(self, body: str, attributes: Optional[Attributes] = None) -> bool:
        return self.log("debug", body, attributes)

    def info(self, body: str, attributes: Optional[Attributes] = None) -> bool:
        return self.log("info", body, attributes)

    def warn(self, body: str, attributes: Optional[Attributes] = None) -> bool:
        return self.log("warning", body, attributes)

    def error(self, body: str, attributes: Optional[Attributes] = None) -> bool:
        return self.log("error", body, attributes)

    def fatal(self, body: str, attributes: Optional[Attributes] = None) -> bool:
        return self.log("critical", body, attributes)

    def event(self, event: LogEvent) -> bool:
        """Log a typed event (a ``LogEvent`` dataclass)."""
        if not self._sink._accepting() or not isinstance(event, LogEvent):
            return self._sink._drop(1)
        cls = type(event)
        name = getattr(cls, "name", None)
        if not isinstance(name, str) or not name:
            return self._sink._drop(1)
        try:
            line = encode_record(getattr(cls, "severity", ""), None, event.attributes(), name)
        except Exception:  # a broken attributes() must not escape a log call
            return self._sink._drop(1)
        return self._sink._enqueue(self._definition, line)
