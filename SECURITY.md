# Security policy

Clio reads and writes diagnostic logs, which often contain sensitive data,
and can send compact events to HTTP endpoints or Unix sockets. Bugs can leak
log contents, expose credentials in outbound events, or let a crafted input
exhaust memory or disk.

## Reporting a vulnerability

**Do not** open a public GitHub issue for security problems.

File a [private vulnerability
report](https://github.com/dravengarden/clio/security/advisories/new) through
GitHub Security Advisories. Include:

- `clio --version` or the commit hash, and the SDK package and version
- Operating system and architecture
- A minimal reproduction (command, input file, `sources.json`)
- The impact you observed or expect
- Whether and how you would like to be credited

We aim to acknowledge reports within 3 working days and to ship a fix or a
coordinated disclosure within 30 days for high-severity issues.

## Scope

In scope:

- The `clio` CLI and the Rust crates (`clio-core`, `clio-fs`, `clio-otlp`,
  `clio-sources`, `clio-transport`)
- Parsing of untrusted input: OTLP/JSON, NDJSON, `--filter` expressions,
  `sources.json`, store files, and metric interval files
- Redaction and event sanitization in every SDK
- The Go, TypeScript, and Python SDKs and their ingest clients

Out of scope:

- Vulnerabilities in upstream dependencies that do not manifest through
  Clio; report those upstream.
- Behaviour of remote sources (journald, VictoriaLogs, user-configured
  commands) themselves.
- Denial of service caused by an operator-chosen configuration, such as a
  very large `--limit` or retention budget.

## Threat model snapshot

- **No network listener.** Clio never opens a listening socket. The CLI and
  SDKs make outbound connections only when explicitly configured: an event
  transport URL or socket, or a `victoria_logs` source endpoint.
- **Local files are private to the owner.** Stream and metrics directories
  are created with mode `0700`; files inside inherit the process umask, so
  the directory mode is the access boundary. Run the owner under a dedicated
  user and keep the store on a local filesystem.
- **One writer per stream.** Only the process holding `owner.lock` creates,
  renames, or deletes files. Readers take no locks and never modify a store.
- **Stored logs are not redacted.** Records are written as the application
  provides them. Keep secrets out of log bodies and attributes, or redact
  them before logging (the SDKs export `redact_str` / `redactString` /
  `Redact`).
- **Outbound events are sanitized.** HTTP and Unix-socket transports send a
  sanitized copy of `event-v1`: token-like strings (`Bearer ...`, common API
  key prefixes, `token=`/`password=`/`api_key=`-style pairs) are replaced
  with `[REDACTED]`, URL userinfo is stripped, and the body is capped at
  4 KiB. Redaction is pattern based; it is a safety net, not a guarantee.
- **Bounded parsing.** OTLP and `--file` lines are limited to 16 MiB, value
  nesting to 32 levels, `--filter` expressions to 4 KiB and 64 predicates,
  and regexes use a linear-time engine with a compiled-size limit.
- **Commands are explicit.** A `command` source runs exactly the configured
  argv; nothing is passed through a shell. Treat `sources.json` as code and
  keep it writable only by its owner.
- **Bearer tokens come from the environment.** `clio emit --token-env NAME`
  reads the token from an environment variable instead of the command line.

## Hardening recommendations

- Keep store directories on local disks owned by the writing service user;
  do not loosen the `0700` directory mode.
- Set retention (`--retain`, `--max-bytes`) to the shortest window that still
  serves diagnosis.
- Use HTTPS endpoints for event transports and keep the bearer token in an
  environment variable or credential store.
- Review `sources.json` `command` entries like any other executable
  configuration.
