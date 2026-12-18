# Vela

<p><a href="https://dravengarden.github.io/vela/"><img src="site/assets/vela-sky.jpg" width="100%" alt="Vela. Observability that tells you what it can't see. The constellation Vela in the night sky."></a></p>

Vela keeps OpenTelemetry logs, metrics and traces on the machine that produced
them. One binary collects them and answers questions about them. Every answer
says which sources replied and whether evidence is missing, so "no errors
found" is never confused with "could not look".

[Website](https://dravengarden.github.io/vela/) ·
[Get started](https://dravengarden.github.io/vela/docs/getting-started/) ·
[Documentation](https://dravengarden.github.io/vela/docs/) ·
[Changelog](CHANGELOG.md)

## Answers that admit what is missing

In this example, release 1.4.0 looks far slower than 1.3.0. Part of the traffic
was never recorded, so Vela reports the numbers but refuses to call them a
comparison, and exits 3:

```console
$ vela compare --service checkout --release 1.4.0 --against 1.3.0 --from 1h --json
"p95_ms": [5588.2, 235.9],
"errors": [68, 0],
"samples": [600, 600],
"comparable": false,
"incomparable_reasons": ["incomplete_population"]
```

Queries report coverage the same way, so a script or an agent can act on the
exit code alone:

| What happened to the evidence | `coverage` | Exit code |
| --- | --- | --- |
| Every source needed for the answer was read in full | `complete` | 0 |
| A file was damaged, or a source in a combined query did not reply | `partial` | 3 |
| Another system answered and cannot prove that it sent everything | `unverified` | 3 |
| No source could be read | `unavailable` | 1 |

A result cut short by a limit also exits 3. The output above is shortened.

## What you can ask

These commands read files directly. They take no locks and work when the
collector is stopped.

| Question | Command |
| --- | --- |
| Is the service healthy, and is its telemetry arriving? | `vela status` |
| Which errors are most common, and which are new in this release? | `vela errors top`, `vela errors compare` |
| Did latency or the error rate change between releases? | `vela compare` |
| Which operations are slow? | `vela slow top` |
| What happened to this request? | `vela trace <trace_id>` |
| Which records match this filter? | `vela query`, `vela agg`, `vela metrics` |
| When would this alert have fired? | `vela replay` |
| Can I get the same answer again later? | `vela snapshot`, `vela pin` |

`vela query` can also read journald, VictoriaLogs, NDJSON files or the output
of a command, either as fallbacks or combined. See the
[query language](docs/query-language.md).

## Install

Vela is not on crates.io, npm or PyPI yet, and release 0.3.0 predates the
rename from Clio: its command is called `clio`. For now, build from source with
Rust 1.97 or newer and a C compiler:

```bash
cargo install --locked --git https://github.com/dravengarden/vela vela-observability
```

Vela runs on Linux (x86_64, aarch64) and macOS (Apple silicon). Collecting from
journald needs Linux. See [docs/install.md](docs/install.md).

## Quick start

Start the collector from a checkout of this repository:

```bash
vela config check --file examples/vela.toml
vela serve --config examples/vela.toml
```

Run an application that uses an official OpenTelemetry SDK, then ask about it:

```bash
OTEL_SERVICE_NAME=api OTEL_EXPORTER_OTLP_PROTOCOL=http/protobuf \
  OTEL_EXPORTER_OTLP_ENDPOINT=http://127.0.0.1:4318 ./my-app

vela status --data-dir /tmp/vela-example --service api --from 30m --json
vela query --data-dir /tmp/vela-example --service api --from 30m --level error --json
```

The example configuration leaves traces off. Set `mode = "errors_slow"` or
`"full"` under `[signals.traces]` to use `vela trace` and `vela slow`.

There is no Vela SDK. To move to another backend, change the endpoint. The
[integration guide](docs/integration.md) has examples for Rust, Go, TypeScript
and Python.

## How it works

1. **Collect.** `vela serve` receives OTLP/HTTP. `vela pull` is an optional
   separate process for the systemd journal, Prometheus endpoints and probes.
2. **Store.** Logs and traces are NDJSON files, compressed with zstd, which
   `rg`, `jq` and `zstdcat` can read. Limits on age and size bound the disk use.
3. **Ask.** The commands above, or `vela mcp` for an agent. It exposes five
   read-only tools, and `vela exec` offers the same bounded queries over SSH.
4. **Alert.** Rules use a bounded expression language, a strict PromQL subset or
   SLO burn rates. Alerts go to a signed webhook.

Nothing leaves the machine by default. Webhooks and metric export each need
their own configuration. A Cloudflare-native event Hub for alerts, liveness and
remote queries is being rebuilt; it keeps raw data on the hosts.

[`examples/profiles/`](examples/profiles/) has starting configurations for
production hosts, agent development and repeatable evaluations.

## Limits

- There is no dashboard.
- A crash can lose about the last second of acknowledged logs. Vela does not
  sync every record to disk, so that it does not slow the application down.
- Delivery is not exactly once. A retry can store a record twice.
- Stored evidence is not redacted. Protect the data directory like the
  application itself.
- Vela is before 1.0, and formats can change between releases.

## Documentation

| Document | Use it to |
| --- | --- |
| [Get started](docs/getting-started.md) | Store a first record and read an answer |
| [Integration](docs/integration.md) | Connect an application and verify webhooks |
| [Runbook](docs/runbook.md) | Operate Vela as a service |
| [Profiles](docs/profiles.md) | Choose a starting configuration |
| [Query language](docs/query-language.md) | Write filters and read results |
| [Architecture](docs/architecture.md) and [storage](docs/storage.md) | Understand the components and file formats |
| [Living specs](specs/README.md) | Check what Vela guarantees |
| [OpenAPI](spec/openapi.yaml) | Use the HTTP API and webhook contract |
| [Agent skill](skills/vela/SKILL.md) | Teach a coding agent to use Vela |

## Development

```bash
nix develop -c just check
nix develop -c just release-tooling-check
```

See [CONTRIBUTING.md](CONTRIBUTING.md). Report vulnerabilities as described in
[SECURITY.md](SECURITY.md).

[MIT](LICENSE)
