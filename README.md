<p align="center"><img src="site/assets/clio-mark.svg" width="96" height="96" alt="Clio"></p>

<h1 align="center">Clio</h1>

<p align="center">
  A low-cost, OpenTelemetry-native logs and metrics core: an embedded
  plain-file store, zero-SPOF multi-source queries, and SDKs for Rust, Go,
  TypeScript, and Python.
</p>

<p align="center">
  <a href="LICENSE"><img src="https://img.shields.io/badge/license-MIT-132A62.svg" alt="MIT license"></a>
  <img src="https://img.shields.io/badge/engine-Rust-132A62.svg" alt="Rust engine">
  <img src="https://img.shields.io/badge/data_model-OpenTelemetry-3476E8.svg" alt="OpenTelemetry data model">
  <img src="https://img.shields.io/badge/platform-Linux%20%7C%20macOS-20B779.svg" alt="Linux and macOS">
  <a href="ROADMAP.md"><img src="https://img.shields.io/badge/status-0.2.0-E6B52A.svg" alt="Version 0.2.0 and roadmap"></a>
</p>

Clio keeps diagnostic logs on the machine that produced them, in plain NDJSON
and zstd files you can read with `rg`, `jq`, and `zstdcat`. One `clio` binary
queries those files, journald, VictoriaLogs, or any command that prints
records, aggregates them into metrics, and ingests OpenTelemetry logs. Raw
logs stay local; only small aggregates and alerts need to leave the host.

Website: <https://dravengarden.github.io/clio/>

> [!NOTE]
> Clio is pre-1.0, so names carry no version suffixes. The `record` format,
> the `clio query --json` output, and the exit codes below are the 0.2.0
> contract; read the [changelog](CHANGELOG.md) before upgrading from 0.1.

## Design principle

Logs need **very-high-probability** reliability, not absolute reliability.
Losing the last second of records on a crash, or a damaged file on bad
hardware, is acceptable. Slowing the application, or adding machinery to
prevent rare losses, is not.

- **Minimal application impact.** A logging call validates, serializes, and
  enqueues. It never blocks and never does I/O; a background thread appends
  about once per second and calls `fsync` only when a file is rotated.
- **Simple guarantees.** A finished segment is either fully present or absent;
  a recomputed metric interval atomically replaces the old one. There is no
  write-ahead log, no exactly-once delivery, and no repair tool.
- **No single point of failure for diagnosis.** A query can fall back from one
  source to another and always says which sources answered and how complete
  the answer is.

## AI-first API

Code that uses Clio is expected to be written mostly by AI, so the API favours
correctness and efficiency for an AI author over human convenience: one
explicit, typed way to log in every language, no global logger, and mistakes
(a wrong attribute type, a misspelled typed event) rejected by the compiler or
type checker rather than at run time. A process opens a writer or sink, gets a
`Logger` for a resource (service, resource attributes, optional scope), and
logs a message with typed attributes or a typed event.

## What is in 0.2.0

| Area | What you get |
| --- | --- |
| Embedded store (`clio-fs`) | One owner per stream directory, append-only `active-<n>.jsonl`, immutable `seg-<n>.jsonl.zst` + index, rotation, background compression, retention by age and size |
| Data model | `record`: a flattened OTel `LogRecord` with resource and scope written once per file |
| Query | `clio query` over a store, NDJSON files, journald, VictoriaLogs, or a command; boolean `--filter` expressions; fallback and fan-out; explicit coverage and exit codes |
| Aggregation and metrics | `clio agg` groups and computes count, errors, and p50/p95/p99; `--emit-metrics` writes idempotent OTel delta intervals read back by `clio metrics` |
| OTLP ingest | `clio ingest --format otlp-json` stores Collector file-exporter output as received |
| SDKs | One explicit typed `Logger` in every language (typed attributes and typed events); Rust embeds the store; Go, TypeScript (Node), and Python send records through a best-effort `clio ingest` child process |
| Events | `event`, `verdict`, and `evidence-ref` contracts with redaction, storm budgets, HTTP, Unix socket, and Cloudflare Service Binding transports |

See [docs/product-contract.md](docs/product-contract.md) for exactly what is
and is not guaranteed, and [ROADMAP.md](ROADMAP.md) for deferred work.

## Install

The CLI is one static binary for Linux (x86_64, aarch64) and macOS (Apple
silicon). See [docs/install.md](docs/install.md) for archives, checksums, and
upgrades.

```bash
cargo install clio-cli --locked        # crates.io
npm install --global @dravengarden/clio
uv tool install clio-logs              # or: pip install clio-logs
clio --version
```

SDK packages share the CLI version:

| Language | Package | Install |
| --- | --- | --- |
| Rust | `clio-core`, `clio-fs` (also `clio-otlp`, `clio-sources`, `clio-transport`) | `cargo add clio-core clio-fs` |
| TypeScript | `@dravengarden/clio-core` (Workers, Node 22+, Bun; `Sink` at `@dravengarden/clio-core/node`) | `npm install @dravengarden/clio-core` |
| Python | `clio-sdk` (Python 3.10+, no dependencies) | `pip install clio-sdk` |
| Go | module `github.com/dravengarden/clio/go`, package `.../go/clio` (stdlib only) | `go get github.com/dravengarden/clio/go@latest` |

The Go, Python, and Node sinks need `clio` 0.2.0 or newer on `PATH`.

## Quick start

Write a few OTel-shaped records into a stream, then query and aggregate them:

```bash
NOW=$(date +%s%N)
cat <<EOF | clio ingest --stream ./logs/api
{"clio_def":"res","id":1,"resource":{"attributes":{"service.name":"api","deployment.environment.name":"prod"}},"scope":{"name":"api.http"}}
{"time_unix_nano":$NOW,"received_unix_nano":$NOW,"severity_number":17,"body":"upstream timeout","attributes":{"http.route":"/v1/items","latency_ms":120},"res":1}
EOF

clio query --dir ./logs/api --from 1h --level warning
clio query --dir ./logs/api --filter 'resource.deployment.environment.name = prod and attributes.latency_ms > 100' --json
clio agg --dir ./logs/api --group-by service,http.route --metric-field latency_ms --from 1h
```

`clio ingest` prints a JSON summary on stderr
(`{"committed":1,"failed":0,"rejected":0,...}`).

Query several sources with fallback:

```bash
clio query --sources ./sources.json --mode fallback --level error --from 30m --json
echo "exit=$?"   # 0 complete, 3 partial or unverified, 1 no source answered
```

## Command overview

```text
clio query     --dir DIR | --file FILE... | --sources FILE   filters, --filter EXPR, --json
clio agg       --dir DIR [--group-by ...] [--bucket 5m] [--metric-field F] [--emit-metrics --out DIR --emitter ID]
clio metrics   --dir METRICS_DIR [--emitter ID] [--name NAME] [--from 1h] [--combine-emitters]
clio tail      --dir DIR [-n 50]
clio stats     --dir DIR
clio maintain  --dir DIR [--retain 72h] [--rotate 1h] [--segment-bytes N] [--max-bytes N] [--force-rotate]
clio ingest    --stream DIR [--format ndjson|otlp-json] [FILE...]
clio emit      [--dir DIR] [--http-url URL | --unix-socket PATH] [--file EVENT.json] [--msg TEXT]
clio validate  --kind event|verdict|legacy-row|sources [--file FILE]
```

Every command accepts `--help`. The filter language, flags, coverage, and exit
codes are specified in [docs/query-language.md](docs/query-language.md).
The bundled agent skill lives in [skills/clio/](skills/clio/).

## SDK snippets

The same shape in every language: open a writer or sink, get a `Logger` for a
resource, log a message with typed attributes or a typed event. Every call is
non-blocking and returns `false` when the record was dropped (and counted).

Rust (embedded owner):

```rust
use clio_core::{Attr, LogEvent, Resource, Severity};
use clio_fs::{AsyncLogWriter, WriterOptions};

struct UpstreamTimeout { route: &'static str, latency_ms: i64 }

impl LogEvent for UpstreamTimeout {
    const NAME: &'static str = "http.upstream_timeout";
    const SEVERITY: Severity = Severity::Error;
    fn attrs(&self) -> Vec<Attr> {
        vec![Attr::str("http.route", self.route), Attr::int("latency_ms", self.latency_ms)]
    }
}

let writer = AsyncLogWriter::open("/var/lib/myapp/logs", None, &WriterOptions::default())?;
let log = writer.logger(Resource::service("api").attr("host.name", "node-1"));
let accepted = log.error("upstream timeout", &[Attr::str("http.route", "/v1"), Attr::int("latency_ms", 120)]);
let _ = log.event(&UpstreamTimeout { route: "/v1", latency_ms: 900 });
let _ = log.scope("http").info("request served", &[]);
drop(writer); // appends everything queued, then releases ownership
```

Go:

```go
type UpstreamTimeout struct {
	Route     string
	LatencyMs int64
}

func (UpstreamTimeout) EventName() string            { return "http.upstream_timeout" }
func (UpstreamTimeout) EventSeverity() clio.Severity { return clio.SeverityError }
func (e UpstreamTimeout) EventAttrs() []clio.Attr {
	return []clio.Attr{clio.String("http.route", e.Route), clio.Int64("latency_ms", e.LatencyMs)}
}

sink, err := clio.Open(clio.SinkOptions{Stream: "/var/lib/myapp/logs"})
if err != nil {
	return err
}
defer sink.Close(context.Background())
log := sink.Logger(clio.Resource{Service: "api", Attributes: []clio.Attr{clio.String("host.name", "node-1")}})
log.Error("upstream timeout", clio.String("http.route", "/v1"), clio.Int("latency_ms", 120))
log.Event(UpstreamTimeout{Route: "/v1", LatencyMs: 900})
log.Scope("http").Info("request served")
```

TypeScript (Node):

```ts
import { defineEvent } from "@dravengarden/clio-core";
import { Sink } from "@dravengarden/clio-core/node";

const UpstreamTimeout = defineEvent<{ "http.route": string; latency_ms: number }>("http.upstream_timeout", "error");

const sink = new Sink({ stream: "/var/lib/myapp/logs" });
const log = sink.logger({ service: "api", attributes: { "host.name": "node-1" } });
log.error("upstream timeout", { "http.route": "/v1", latency_ms: 120 });
log.event(UpstreamTimeout, { "http.route": "/v1", latency_ms: 900 });
log.scope("http").info("request served");
await sink.close();
```

Python:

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

The Go, TypeScript, and Python sinks are best effort: records are dropped and
counted when the queue is full, an attribute value is invalid, or the
`clio ingest` child process is unavailable; `stats()` (`Stats()` in Go)
reports the counters.

## Documentation

| Document | Purpose |
| --- | --- |
| [docs/INDEX.md](docs/INDEX.md) | Index of every Markdown document |
| [docs/product-contract.md](docs/product-contract.md) | Guarantees and non-guarantees |
| [docs/architecture.md](docs/architecture.md) | Components, data flow, and failure behaviour |
| [docs/storage.md](docs/storage.md) | On-disk layout (current and read-only legacy 0.1) |
| [docs/otel-mapping.md](docs/otel-mapping.md) | `record` and metric points versus OpenTelemetry |
| [docs/query-language.md](docs/query-language.md) | Filters, sources, coverage, and exit codes |
| [docs/runbook.md](docs/runbook.md) | Operating a stream |
| [docs/install.md](docs/install.md) | Installation and upgrades |
| [docs/releasing.md](docs/releasing.md) | Release process |
| [docs/cloudflare-guide.md](docs/cloudflare-guide.md) | Low-cost edge pattern |

## Development

Read [CONTRIBUTING.md](CONTRIBUTING.md). The pinned toolchain comes from Nix:

```bash
nix develop -c just check
```

## Security

Read [SECURITY.md](SECURITY.md) for the threat model and how to report a
vulnerability.

## License

[MIT](LICENSE).
