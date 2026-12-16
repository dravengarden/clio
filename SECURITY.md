# Security policy

Vela runs a local OTLP/HTTP telemetry receiver (`vela serve`) and an offline
diagnostic CLI (`vela query`, `vela trace`, `vela agg`, `vela metrics`,
`vela tail`, `vela stats`, `vela config check`, `vela webhook test`). It can
also forward allowlisted subsets of telemetry and signed compact alerts over
HTTP (`otlp_http`, `webhook`) or local commands (`command`). Bugs can leak
log contents, expose credentials in outbound events, or let crafted input
exhaust memory or disk.

## Reporting a vulnerability

**Do not** open a public GitHub issue for security problems.

File a [private vulnerability
report](https://github.com/dravengarden/vela/security/advisories/new) through
GitHub Security Advisories. Include:

- `vela --version` or the commit hash
- Operating system and architecture
- A minimal reproduction (command, `vela.toml`, input file, or OTLP request)
- The impact you observed or expect
- Whether and how you would like to be credited

We aim to acknowledge reports within 3 working days and to ship a fix or a
coordinated disclosure within 30 days for high-severity issues.

## Scope

In scope:

- The `vela` CLI binary and Rust workspace crates (`vela-observability-core`, `vela-observability-fs`,
  `vela-observability-otlp`, `vela-observability-sources`, `vela-observability-server`, `vela-observability`)
- The `vela serve` OTLP/HTTP and management listener (`/v1/logs`,
  `/v1/metrics`, `/v1/traces`, `/healthz`, `/stats`), request bounds,
  compression limits, and Unix socket lifecycle
- Parsing of untrusted input: OTLP/Protobuf, OTLP/JSON, NDJSON, `--filter`
  expressions, `vela.toml`, `sources.json`, store files, and metric interval
  files
- Outbound redaction, allowlists, HMAC-SHA256 webhook signing/verification,
  and command-sink supervision
- The npm (`vela-observability`) and PyPI (`vela-observability`) CLI wrapper packages

Out of scope:

- Vulnerabilities in upstream OpenTelemetry SDKs or other dependencies that do
  not manifest through Vela; report those upstream.
- Behaviour of remote sources (`journald`, `victoria_logs`, user-configured
  commands) or downstream webhook/OTLP receivers themselves.
- Denial of service caused by an operator-chosen configuration, such as a
  very large `--limit`, high retention budget, or opting into an unauthenticated
  non-loopback bind on an untrusted network.

## Threat model snapshot

- **Local ingress listener defaults and authentication boundary.**
  `vela serve` listens on loopback TCP `127.0.0.1:4318` by default (or a Unix
  domain socket with mode `0660` when `unix_socket` is configured). The OTLP
  ingestion endpoints (`/v1/logs`, `/v1/metrics`, `/v1/traces`) and local
  management endpoints (`/healthz`, `/stats`) are **unauthenticated**: host
  loopback isolation or Unix socket permissions are the trust boundary.
  Binding `http_listen` to a non-loopback address requires an explicit opt-in
  (`allow_non_loopback = true`) and should only be used behind a private
  overlay network or authenticated reverse proxy.
- **Local files are private to the owner.** Storage directories (`data_dir`,
  `logs/`, `traces/`, `metrics/`) are verified as real non-symlink
  directories owned by the daemon UID with mode `0700`. Files written by the
  daemon and `vela-observability-fs` (`owner.lock`, active files, segments, `policy.json`,
  `pruned.json`, `job.json`, metric intervals) are opened with `O_NOFOLLOW`
  and mode `0600`.
- **One writer per stream.** Only the process holding `owner.lock` creates,
  renames, or deletes files. Readers take no locks and never modify a store.
  The `otlp-*` metric emitter namespace is reserved for `vela serve`.
- **Stored logs are not redacted.** Records are written locally as emitted by
  the application. Keep secrets out of log bodies and attributes, or redact
  them at the source before exporting OTLP.
- **Outbound uploads are opt-in and sanitized.** Remote sinks are disabled by
  default. When enabled, outbound `otlp_http`, `webhook`, and `command`
  payloads enforce attribute allowlists, strip sensitive keys and nested OTLP
  `kvlist` secrets, replace token-like strings (`Bearer ...`, common API key
  prefixes, `token=`/`password=`/`api_key=` pairs) with `[REDACTED]`, strip
  URL userinfo, cap webhooks at 4 KiB, and sign webhook deliveries with
  HMAC-SHA256 (`X-Vela-Timestamp`, `X-Vela-Signature`, `X-Vela-Delivery-Id`).
  Redaction is a defense-in-depth safety net, not a substitute for keeping
  secrets out of telemetry.
- **Bounded ingress and parsing.** HTTP request bodies, gzip expansion,
  simultaneously live decode memory, JSON tree size/depth, Protobuf nested
  allocations, `--filter` expressions (4 KiB / 64 predicates), and linear-time
  regexes are all bounded before allocation.
- **Commands are explicit.** `remote.command` and `sources.json` `command`
  entries execute the configured `argv` directly without a shell and run
  under process-group timeout supervision. Treat `vela.toml` and
  `sources.json` as code and keep them writable only by their owner.
- **Secrets stay in files, not CLI arguments.** Remote bearer tokens and
  webhook signing secrets are read from `0600` files (`bearer_token_file`,
  `signing_secret_file`) rather than command-line flags or inline TOML.

## Hardening recommendations

- Keep `server.http_listen` on loopback (`127.0.0.1:4318`) or use
  `server.unix_socket` with dedicated OS user/group permissions.
- Keep `storage.data_dir` on a local disk owned by the daemon user (`0700`)
  and set `storage.global_max_bytes` and per-signal retention caps.
- Store `bearer_token_file` and `signing_secret_file` with mode `0600` and
  use HTTPS endpoints for all `remote.otlp` and `remote.webhook` sinks.
- Verify inbound Vela webhooks using the raw-body `<= 4096` byte check,
  timestamp replay window, constant-time HMAC-SHA256 check, and
  `X-Vela-Delivery-Id == event.event_id` validation (`spec/openapi.yaml`).
