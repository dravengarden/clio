---
description: Install Vela, store a first record, and read an answer together with its evidence coverage.
---

# Get started

This guide takes one log record from an HTTP request to an answer. You need
Rust 1.97 or newer, a C compiler and `curl`.

## Install the command

Install via the Nix flake, download a verified binary archive from GitHub
Releases, or build from source:

```bash
nix profile install github:dravengarden/vela
vela --version
```

See [Install](install.md) for supported platforms, checksum verification, and
source builds.

## Start the collector

Save this as `vela.toml`:

```toml
machine = "dev"

[storage]
data_dir = "/tmp/vela-data"

[signals.traces]
mode = "errors_slow"
```

Check the file, then start the collector. It listens on `127.0.0.1:4318`, the
standard port for OpenTelemetry over HTTP.

```bash
vela config check --file vela.toml
vela serve --config vela.toml
```

## Send a record

In a second terminal, send one error in the standard OTLP format:

```bash
curl -sS http://127.0.0.1:4318/v1/logs \
  -H 'content-type: application/json' \
  -d '{"resourceLogs":[{
    "resource":{"attributes":[
      {"key":"service.name","value":{"stringValue":"checkout"}}]},
    "scopeLogs":[{"logRecords":[{
      "timeUnixNano":"'"$(date +%s)"'000000000",
      "severityNumber":17,
      "severityText":"ERROR",
      "body":{"stringValue":"payment timed out"}}]}]}]}'
```

The collector replies `{}`. An application with an official OpenTelemetry SDK
sends the same thing once you point it at this address. See
[Integrating with Vela](integration.md).

## Ask a question

```bash
vela query --data-dir /tmp/vela-data --service checkout --level error
```

```text
1797468854000 error    checkout - payment timed out
# coverage=complete records=1 truncated=false
```

Now stop the collector and run the query again. The answer is the same, because
the command reads the files directly.

## Read the coverage

The last line tells you how far to trust the answer. With `--json` it becomes
the `coverage` and `sources_tried` fields.

| Coverage | Meaning | Exit code |
| --- | --- | --- |
| `complete` | Every source needed for the answer was read in full | 0 |
| `partial` | Some evidence could not be read | 3 |
| `unverified` | A source answered but cannot prove that it sent everything | 3 |
| `unavailable` | No source could be read | 1 |

An empty result with `complete` means Vela looked and found nothing. An empty
result with any other value does not. A result cut short by a limit also exits 3.
See [Coverage and exit codes](query-language.md#coverage-and-exit-codes).

## Next steps

- [Connect your application](integration.md).
- [Learn the query language](query-language.md).
- [Run Vela as a service](runbook.md).
