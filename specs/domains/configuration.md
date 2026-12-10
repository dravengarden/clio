---
type: living
status: current
description: Describe strict TOML defaults, preflight and standard OpenTelemetry integration.
---

# Configuration and integration

### req-b20026: Strict schema

Require a machine identifier and accept the server, storage, signals and remote tables
in clio.toml. Reject unknown fields throughout. Numeric capacities use integer fields;
byte sizes and durations use parsed strings. Preflight rejects invalid storage or signal
policies and unsupported outbound options.

- Verified-by: `test:rust/crates/clio-server/src/config.rs::parses_byte_sizes_and_durations`
- Verified-by: `test:rust/crates/clio-server/src/config.rs::rejects_unknown_fields_and_missing_remote_allowlist`
- Verified-by: `test:rust/crates/clio-server/src/config.rs::rejects_invalid_log_policy_and_unsupported_remote_options`

### req-b20027: Listener defaults

Absent both listener settings, use loopback TCP at 127.0.0.1:4318. A Unix socket without
explicit TCP address disables the default TCP listener; an empty TCP address explicitly
disables TCP. Require at least one listener, a literal TCP socket address, and explicit
opt-in for a non-loopback bind (which produces a warning). Default request cap is 4 MiB.

- Verified-by: `test:rust/crates/clio-server/src/config.rs::unix_socket_only_disables_default_tcp_listener`
- Verified-by: `test:rust/crates/clio-server/src/config.rs::non_loopback_http_listen_requires_explicit_opt_in`

### req-b20028: Storage and signals defaults

Default data directory is /var/lib/clio, global maximum 2 GiB and maximum streams 64.
Logs and metrics are enabled by default. Logs retain 72 hours with 512 MiB per-stream
cap, 8 MiB segments and one-hour rotation. Metrics retain seven days with 256 MiB cap.
Traces default to off, with 1,000 ms slow threshold, 24-hour age and 128 MiB per-stream
cap.

### req-b20029: Remote table defaults and validation

Remote sinks are opt-in arrays: remote.otlp, remote.webhook and remote.command. Names
must be unique across sink types. OTLP defaults to protobuf/gzip, 60-second flush, queue
capacity 256 and 10 MiB/hour; preflight rejects JSON encoding and trace forwarding.
Webhook defaults to fatal, clio.episode_key, 4 KiB payload, 30 events/hour, five-minute
cooldown and queue capacity 128. Command defaults to fatal, 10-second timeout and queue
capacity 128. Require valid endpoints, explicit metric allowlists or log severity,
signing secret files for webhooks and nonempty command argv.

- Verified-by: `test:rust/crates/clio-server/src/config.rs::rejects_invalid_log_policy_and_unsupported_remote_options`
- Verified-by: `test:rust/crates/clio-server/src/config.rs::rejects_unknown_fields_and_missing_remote_allowlist`

### req-b20030: Preflight and startup

clio config check --file validates TOML, listeners, writable storage and socket parents,
sizes, durations, remote settings and secret files. JSON reports carry ok and
diagnostics; warnings do not by themselves fail preflight, errors exit 1. Startup uses
the validated config and secret contents from the same load. Diagnostics must not expose
supplied secrets, invalid endpoint credentials or raw invalid config values.

- Verified-by: `test:rust/crates/clio-server/src/config.rs::valid_config_with_secret_passes_preflight`
- Verified-by: `test:rust/crates/clio-server/src/config.rs::round16_config_errors_never_leak_values_or_listen_secrets`

### req-b20031: Integration contract

Applications use official OpenTelemetry SDKs or standard OTLP/HTTP, not proprietary Clio
SDKs or ingest child processes. Use OTEL_SERVICE_NAME, OTEL_EXPORTER_OTLP_ENDPOINT and
OTEL_EXPORTER_OTLP_PROTOCOL for SDK integration. Maintain the
[example config](../../examples/clio.toml), language recipes
([Rust](../../examples/rust/README.md), [Go](../../examples/go/README.md),
[Python](../../examples/python/README.md),
[TypeScript](../../examples/typescript/README.md)) and
[agent skill](../../skills/clio/SKILL.md) against the shipped CLI and OpenAPI. The skill
directs callers to validate configuration, use explicit diagnostic windows and inspect
coverage before drawing conclusions.
