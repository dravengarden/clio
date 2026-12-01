# clio-sdk

Zero-dependency Python SDK for [Clio](https://dravengarden.github.io/clio/):
`record` and `event` contracts and validators, secret redaction,
episode storm budgets, HTTP and Unix-socket event transports, and a
best-effort `Sink` that feeds records to `clio ingest`.

There is one way to log: open a `Sink`, get a `Logger` for a `Resource`, and
log a message with attributes or a typed event. Attribute values are `str`,
`int`, `float`, `bool`, `bytes`, or lists and tuples of these; anything else
drops the record. Every call is non-blocking and returns `False` when the
record was dropped (counted in `sink.stats()`).

```python
from dataclasses import dataclass
from typing import ClassVar

from clio_sdk import Attributes, LogEvent, Resource, Severity, Sink


@dataclass(frozen=True)
class UpstreamTimeout(LogEvent):
    name: ClassVar[str] = "http.upstream_timeout"
    severity: ClassVar[Severity] = "error"
    route: str
    latency_ms: int

    def attributes(self) -> Attributes:
        return {"http.route": self.route, "latency_ms": self.latency_ms}


with Sink("/var/lib/myapp/logs") as sink:
    log = sink.logger(Resource("api", {"host.name": "node-1"}))
    log.error("upstream timeout", {"http.route": "/v1", "latency_ms": 120})
    log.event(UpstreamTimeout(route="/v1", latency_ms=900))
    log.scope("http").info("request served")
```

The CLI (`clio`, ≥ 0.2.0) must be on `PATH`; install it with
`pip install clio-logs`, `cargo install clio-cli`, or `npm i -g @dravengarden/clio`.
