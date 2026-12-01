//! Strict `clio.toml` configuration model and `clio config check` preflight validator.

use clio_core::{AlertSeverity, MAX_WEBHOOK_PAYLOAD_BYTES};
use serde::{Deserialize, Serialize};
use std::collections::HashSet;
use std::path::{Path, PathBuf};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ClioConfig {
    pub machine: String,
    #[serde(default)]
    pub server: ServerConfig,
    #[serde(default)]
    pub storage: StorageConfig,
    #[serde(default)]
    pub signals: SignalsConfig,
    #[serde(default)]
    pub remote: RemoteConfig,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ServerConfig {
    #[serde(default = "default_http_listen")]
    pub http_listen: Option<String>,
    #[serde(default)]
    pub unix_socket: Option<PathBuf>,
    #[serde(default = "default_max_request_bytes")]
    pub max_request_bytes: String,
}

impl Default for ServerConfig {
    fn default() -> Self {
        Self {
            http_listen: default_http_listen(),
            unix_socket: None,
            max_request_bytes: default_max_request_bytes(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StorageConfig {
    #[serde(default = "default_data_dir")]
    pub data_dir: PathBuf,
    #[serde(default = "default_global_max_bytes")]
    pub global_max_bytes: String,
    #[serde(default = "default_max_streams")]
    pub max_streams: usize,
}

impl Default for StorageConfig {
    fn default() -> Self {
        Self {
            data_dir: default_data_dir(),
            global_max_bytes: default_global_max_bytes(),
            max_streams: default_max_streams(),
        }
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SignalsConfig {
    #[serde(default)]
    pub logs: LogsSignalConfig,
    #[serde(default)]
    pub metrics: MetricsSignalConfig,
    #[serde(default)]
    pub traces: TracesSignalConfig,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LogsSignalConfig {
    #[serde(default = "default_true")]
    pub enabled: bool,
    #[serde(default = "default_logs_max_age")]
    pub max_age: String,
    #[serde(default = "default_logs_max_bytes")]
    pub max_bytes_per_stream: String,
    #[serde(default = "default_segment_bytes")]
    pub segment_bytes: String,
    #[serde(default = "default_rotate_interval")]
    pub rotate_interval: String,
}

impl Default for LogsSignalConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            max_age: default_logs_max_age(),
            max_bytes_per_stream: default_logs_max_bytes(),
            segment_bytes: default_segment_bytes(),
            rotate_interval: default_rotate_interval(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MetricsSignalConfig {
    #[serde(default = "default_true")]
    pub enabled: bool,
    #[serde(default = "default_metrics_max_age")]
    pub max_age: String,
    #[serde(default = "default_metrics_max_bytes")]
    pub max_bytes: String,
}

impl Default for MetricsSignalConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            max_age: default_metrics_max_age(),
            max_bytes: default_metrics_max_bytes(),
        }
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TraceMode {
    #[default]
    Off,
    ErrorsSlow,
    Summary,
    Full,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TracesSignalConfig {
    #[serde(default)]
    pub mode: TraceMode,
    #[serde(default = "default_slow_threshold_ms")]
    pub slow_threshold_ms: u64,
    #[serde(default = "default_traces_max_age")]
    pub max_age: String,
    #[serde(default = "default_traces_max_bytes")]
    pub max_bytes_per_stream: String,
}

impl Default for TracesSignalConfig {
    fn default() -> Self {
        Self {
            mode: TraceMode::Off,
            slow_threshold_ms: default_slow_threshold_ms(),
            max_age: default_traces_max_age(),
            max_bytes_per_stream: default_traces_max_bytes(),
        }
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RemoteConfig {
    #[serde(default)]
    pub otlp: Vec<OtlpRemoteConfig>,
    #[serde(default)]
    pub webhook: Vec<WebhookRemoteConfig>,
    #[serde(default)]
    pub command: Vec<CommandRemoteConfig>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RemoteSignal {
    Logs,
    Metrics,
    Traces,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OtlpEncoding {
    #[default]
    Protobuf,
    Json,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CompressionKind {
    #[default]
    Gzip,
    None,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OtlpRemoteConfig {
    pub name: String,
    pub endpoint: String,
    pub signal: RemoteSignal,
    #[serde(default)]
    pub encoding: OtlpEncoding,
    #[serde(default)]
    pub compression: CompressionKind,
    #[serde(default)]
    pub bearer_token_file: Option<PathBuf>,
    #[serde(default)]
    pub allow_metrics: Vec<String>,
    #[serde(default)]
    pub min_severity: Option<AlertSeverity>,
    #[serde(default = "default_flush_interval")]
    pub flush_interval: String,
    #[serde(default = "default_queue_capacity")]
    pub queue_capacity: usize,
    #[serde(default = "default_max_bytes_per_hour")]
    pub max_bytes_per_hour: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WebhookRemoteConfig {
    pub name: String,
    pub url: String,
    pub signing_secret_file: PathBuf,
    #[serde(default = "default_webhook_severity")]
    pub min_severity: AlertSeverity,
    #[serde(default = "default_episode_key_attr")]
    pub episode_key_attr: String,
    #[serde(default = "default_webhook_payload_bytes")]
    pub max_payload_bytes: usize,
    #[serde(default = "default_max_events_per_hour")]
    pub max_events_per_hour: u32,
    #[serde(default = "default_cooldown")]
    pub cooldown: String,
    #[serde(default = "default_webhook_queue")]
    pub queue_capacity: usize,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CommandRemoteConfig {
    pub name: String,
    pub argv: Vec<String>,
    #[serde(default = "default_webhook_severity")]
    pub min_severity: AlertSeverity,
    #[serde(default = "default_command_timeout")]
    pub timeout: String,
    #[serde(default = "default_webhook_queue")]
    pub queue_capacity: usize,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CheckSeverity {
    Error,
    Warning,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CheckDiagnostic {
    pub severity: CheckSeverity,
    pub field: String,
    pub code: String,
    pub message: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub hint: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ConfigCheckReport {
    pub ok: bool,
    pub path: String,
    pub diagnostics: Vec<CheckDiagnostic>,
}

impl ConfigCheckReport {
    fn error(
        &mut self,
        field: impl Into<String>,
        code: impl Into<String>,
        message: impl Into<String>,
        hint: Option<&str>,
    ) {
        self.ok = false;
        self.diagnostics.push(CheckDiagnostic {
            severity: CheckSeverity::Error,
            field: field.into(),
            code: code.into(),
            message: message.into(),
            hint: hint.map(ToOwned::to_owned),
        });
    }

    fn warning(
        &mut self,
        field: impl Into<String>,
        code: impl Into<String>,
        message: impl Into<String>,
        hint: Option<&str>,
    ) {
        self.diagnostics.push(CheckDiagnostic {
            severity: CheckSeverity::Warning,
            field: field.into(),
            code: code.into(),
            message: message.into(),
            hint: hint.map(ToOwned::to_owned),
        });
    }
}

/// Parse a human-readable byte budget such as `"4 MiB"`, `"512 KiB"`, `"2 GiB"`, or `"8192"`.
pub fn parse_byte_size(raw: &str) -> Result<u64, String> {
    let s = raw.trim();
    if s.is_empty() {
        return Err("byte size must not be empty".into());
    }
    let split = s.find(|c: char| !c.is_ascii_digit()).unwrap_or(s.len());
    if split == 0 {
        return Err(format!(
            "invalid byte size `{raw}`: missing leading integer"
        ));
    }
    let value: u64 = s[..split]
        .parse()
        .map_err(|_| format!("invalid byte size integer in `{raw}`"))?;
    let unit = s[split..].trim().to_ascii_lowercase();
    let mul: u64 = match unit.as_str() {
        "" | "b" => 1,
        "k" | "kb" => 1_000,
        "kib" => 1024,
        "m" | "mb" => 1_000_000,
        "mib" => 1024 * 1024,
        "g" | "gb" => 1_000_000_000,
        "gib" => 1024 * 1024 * 1024,
        "t" | "tb" => 1_000_000_000_000,
        "tib" => 1024 * 1024 * 1024 * 1024,
        _ => {
            return Err(format!(
                "unknown byte size unit `{unit}` in `{raw}` (use B, KiB, MiB, GiB, KB, MB, GB)"
            ));
        }
    };
    value
        .checked_mul(mul)
        .ok_or_else(|| format!("byte size `{raw}` overflows u64"))
}

/// Parse a positive duration such as `"500ms"`, `"60s"`, `"5m"`, `"72h"`, or `"7d"`.
pub fn parse_duration_ms(raw: &str) -> Result<u64, String> {
    let s = raw.trim();
    if s.is_empty() {
        return Err("duration must not be empty".into());
    }
    let split = s.find(|c: char| !c.is_ascii_digit()).unwrap_or(s.len());
    if split == 0 {
        return Err(format!("invalid duration `{raw}`: missing leading integer"));
    }
    let value: u64 = s[..split]
        .parse()
        .map_err(|_| format!("invalid duration integer in `{raw}`"))?;
    let unit = s[split..].trim().to_ascii_lowercase();
    let mul: u64 = match unit.as_str() {
        "ms" => 1,
        "s" => 1_000,
        "m" => 60_000,
        "h" => 3_600_000,
        "d" => 86_400_000,
        _ => {
            return Err(format!(
                "unknown duration unit `{unit}` in `{raw}` (use ms, s, m, h, d)"
            ));
        }
    };
    value
        .checked_mul(mul)
        .ok_or_else(|| format!("duration `{raw}` overflows u64"))
}

/// Read, parse, and strictly validate a candidate `clio.toml` file.
#[must_use]
pub fn check_config_file(path: &Path) -> ConfigCheckReport {
    let mut report = ConfigCheckReport {
        ok: true,
        path: path.display().to_string(),
        diagnostics: Vec::new(),
    };
    let raw = match std::fs::read_to_string(path) {
        Ok(content) => content,
        Err(err) => {
            report.error(
                "<file>",
                "config_unreadable",
                format!("cannot read config file: {err}"),
                Some("verify the path exists and is readable by the clio service user"),
            );
            return report;
        }
    };
    let cfg: ClioConfig = match toml::from_str(&raw) {
        Ok(parsed) => parsed,
        Err(err) => {
            report.error(
                "<toml>",
                "invalid_toml",
                err.to_string(),
                Some("check TOML syntax and ensure there are no unknown or misspelled keys"),
            );
            return report;
        }
    };
    validate_config(&cfg, &mut report);
    report
}

/// Validate a parsed `ClioConfig`, appending errors and warnings to `report`.
pub fn validate_config(cfg: &ClioConfig, report: &mut ConfigCheckReport) {
    if cfg.machine.trim().is_empty() || cfg.machine.len() > 128 {
        report.error(
            "machine",
            "invalid_machine",
            "machine must be 1..=128 non-whitespace characters",
            Some("set `machine = \"node-1\"` to identify this host in evidence references"),
        );
    }

    // Server listener checks.
    if cfg.server.http_listen.is_none() && cfg.server.unix_socket.is_none() {
        report.error(
            "server",
            "no_listener",
            "at least one of `server.http_listen` or `server.unix_socket` must be configured",
            Some(
                "set `http_listen = \"127.0.0.1:4318\"` or `unix_socket = \"/run/clio/otlp.sock\"`",
            ),
        );
    }
    if let Some(listen) = &cfg.server.http_listen {
        match listen.parse::<std::net::SocketAddr>() {
            Ok(addr) => {
                if !addr.ip().is_loopback() {
                    report.warning(
                        "server.http_listen",
                        "non_loopback_listener",
                        format!("`{listen}` binds outside loopback"),
                        Some("prefer `127.0.0.1:4318` or a Unix socket unless remote OTLP ingress is intentionally required"),
                    );
                }
            }
            Err(err) => {
                report.error(
                    "server.http_listen",
                    "invalid_socket_addr",
                    format!("invalid socket address `{listen}`: {err}"),
                    Some("use a literal IP and port such as `127.0.0.1:4318`"),
                );
            }
        }
    }
    check_size_field(
        "server.max_request_bytes",
        &cfg.server.max_request_bytes,
        1024,
        64 * 1024 * 1024,
        report,
    );

    // Storage checks.
    if cfg.storage.data_dir.as_os_str().is_empty() {
        report.error(
            "storage.data_dir",
            "empty_data_dir",
            "storage.data_dir must not be empty",
            Some("set `data_dir = \"/var/lib/clio\"`"),
        );
    } else {
        check_writable_dir("storage.data_dir", &cfg.storage.data_dir, report);
    }
    let global_max = check_size_field(
        "storage.global_max_bytes",
        &cfg.storage.global_max_bytes,
        1024 * 1024,
        u64::MAX,
        report,
    );
    if cfg.storage.max_streams == 0 || cfg.storage.max_streams > 1024 {
        report.error(
            "storage.max_streams",
            "invalid_max_streams",
            "storage.max_streams must be between 1 and 1024",
            Some("use a bounded cap such as `max_streams = 64`"),
        );
    }

    // Signal checks.
    check_duration_field(
        "signals.logs.max_age",
        &cfg.signals.logs.max_age,
        60_000,
        report,
    );
    let logs_max = check_size_field(
        "signals.logs.max_bytes_per_stream",
        &cfg.signals.logs.max_bytes_per_stream,
        1024 * 1024,
        u64::MAX,
        report,
    );
    let seg_bytes = check_size_field(
        "signals.logs.segment_bytes",
        &cfg.signals.logs.segment_bytes,
        64 * 1024,
        256 * 1024 * 1024,
        report,
    );
    if let (Some(seg), Some(max)) = (seg_bytes, logs_max)
        && seg > max
    {
        report.error(
            "signals.logs.segment_bytes",
            "segment_exceeds_stream_cap",
            "segment_bytes exceeds max_bytes_per_stream",
            Some("set segment_bytes <= max_bytes_per_stream"),
        );
    }
    if let (Some(g), Some(l)) = (global_max, logs_max)
        && l > g
    {
        report.warning(
            "signals.logs.max_bytes_per_stream",
            "stream_cap_exceeds_global",
            "per-stream log cap exceeds storage.global_max_bytes; global cap will evict earlier",
            None,
        );
    }
    check_duration_field(
        "signals.logs.rotate_interval",
        &cfg.signals.logs.rotate_interval,
        60_000,
        report,
    );
    check_duration_field(
        "signals.metrics.max_age",
        &cfg.signals.metrics.max_age,
        60_000,
        report,
    );
    check_size_field(
        "signals.metrics.max_bytes",
        &cfg.signals.metrics.max_bytes,
        1024 * 1024,
        u64::MAX,
        report,
    );
    check_duration_field(
        "signals.traces.max_age",
        &cfg.signals.traces.max_age,
        60_000,
        report,
    );
    check_size_field(
        "signals.traces.max_bytes_per_stream",
        &cfg.signals.traces.max_bytes_per_stream,
        1024 * 1024,
        u64::MAX,
        report,
    );

    // Remote sink checks.
    let mut names = HashSet::new();
    for (idx, sink) in cfg.remote.otlp.iter().enumerate() {
        let prefix = format!("remote.otlp[{idx}]");
        check_sink_name(&prefix, &sink.name, &mut names, report);
        check_http_endpoint(&format!("{prefix}.endpoint"), &sink.endpoint, report);
        match sink.signal {
            RemoteSignal::Metrics if sink.allow_metrics.is_empty() => {
                report.error(
                    format!("{prefix}.allow_metrics"),
                    "missing_allowlist",
                    "remote OTLP metrics sink must specify a non-empty `allow_metrics` allowlist",
                    Some("explicitly allowlist low-cardinality metric names to bound remote cost"),
                );
            }
            RemoteSignal::Logs if sink.min_severity.is_none() => {
                report.error(
                    format!("{prefix}.min_severity"),
                    "missing_severity_floor",
                    "remote OTLP logs sink must specify `min_severity` (`error` or `fatal`)",
                    Some("never ship raw info/debug L0 logs remotely; set `min_severity = \"fatal\"` or `\"error\"`"),
                );
            }
            _ => {}
        }
        if let Some(secret) = &sink.bearer_token_file {
            check_secret_file(&format!("{prefix}.bearer_token_file"), secret, report);
        }
        check_duration_field(
            &format!("{prefix}.flush_interval"),
            &sink.flush_interval,
            1_000,
            report,
        );
        check_size_field(
            &format!("{prefix}.max_bytes_per_hour"),
            &sink.max_bytes_per_hour,
            1024,
            u64::MAX,
            report,
        );
        if sink.queue_capacity == 0 {
            report.error(
                format!("{prefix}.queue_capacity"),
                "invalid_queue_capacity",
                "queue_capacity must be >= 1",
                None,
            );
        }
    }

    for (idx, sink) in cfg.remote.webhook.iter().enumerate() {
        let prefix = format!("remote.webhook[{idx}]");
        check_sink_name(&prefix, &sink.name, &mut names, report);
        check_http_endpoint(&format!("{prefix}.url"), &sink.url, report);
        check_secret_file(
            &format!("{prefix}.signing_secret_file"),
            &sink.signing_secret_file,
            report,
        );
        if sink.max_payload_bytes == 0 || sink.max_payload_bytes > MAX_WEBHOOK_PAYLOAD_BYTES {
            report.error(
                format!("{prefix}.max_payload_bytes"),
                "payload_cap_exceeded",
                format!(
                    "max_payload_bytes must be between 1 and {MAX_WEBHOOK_PAYLOAD_BYTES} bytes"
                ),
                Some("set `max_payload_bytes = 4096` or lower"),
            );
        }
        if sink.max_events_per_hour == 0 {
            report.error(
                format!("{prefix}.max_events_per_hour"),
                "invalid_rate_budget",
                "max_events_per_hour must be >= 1",
                None,
            );
        }
        check_duration_field(&format!("{prefix}.cooldown"), &sink.cooldown, 1_000, report);
        if sink.queue_capacity == 0 {
            report.error(
                format!("{prefix}.queue_capacity"),
                "invalid_queue_capacity",
                "queue_capacity must be >= 1",
                None,
            );
        }
    }

    for (idx, sink) in cfg.remote.command.iter().enumerate() {
        let prefix = format!("remote.command[{idx}]");
        check_sink_name(&prefix, &sink.name, &mut names, report);
        if sink.argv.is_empty() || sink.argv[0].trim().is_empty() {
            report.error(
                format!("{prefix}.argv"),
                "empty_command_argv",
                "command sink argv must contain at least an executable path",
                None,
            );
        }
        check_duration_field(&format!("{prefix}.timeout"), &sink.timeout, 100, report);
    }
}

fn check_sink_name(
    prefix: &str,
    name: &str,
    seen: &mut HashSet<String>,
    report: &mut ConfigCheckReport,
) {
    if name.trim().is_empty() || name.len() > 64 {
        report.error(
            format!("{prefix}.name"),
            "invalid_sink_name",
            "sink name must be 1..=64 characters",
            None,
        );
    } else if !seen.insert(name.to_owned()) {
        report.error(
            format!("{prefix}.name"),
            "duplicate_sink_name",
            format!("duplicate remote sink name `{name}`"),
            Some("every remote sink across otlp/webhook/command must have a unique name"),
        );
    }
}

fn check_http_endpoint(field: &str, url: &str, report: &mut ConfigCheckReport) {
    if !(url.starts_with("https://") || url.starts_with("http://")) {
        report.error(
            field,
            "invalid_url",
            format!("endpoint `{url}` must start with https:// or http://"),
            Some("use https:// for remote endpoints or http://127.0.0.1:... for local testing"),
        );
    } else if url.starts_with("http://")
        && !url.starts_with("http://127.0.0.1")
        && !url.starts_with("http://[::1]")
    {
        report.warning(
            field,
            "plaintext_remote_url",
            format!("remote endpoint `{url}` uses unencrypted http://"),
            Some("use https:// when crossing host boundaries"),
        );
    }
}

fn check_secret_file(field: &str, path: &Path, report: &mut ConfigCheckReport) {
    match std::fs::read_to_string(path) {
        Ok(content) => {
            if content.trim().is_empty() {
                report.error(
                    field,
                    "empty_secret_file",
                    format!("secret file `{}` is empty", path.display()),
                    Some("write a non-empty token or signing secret into the file"),
                );
            }
            #[cfg(unix)]
            if let Ok(meta) = std::fs::metadata(path) {
                use std::os::unix::fs::PermissionsExt;
                if meta.permissions().mode() & 0o004 != 0 {
                    report.warning(
                        field,
                        "world_readable_secret",
                        format!("secret file `{}` is world-readable", path.display()),
                        Some("restrict permissions with `chmod 0600`"),
                    );
                }
            }
        }
        Err(err) => {
            report.error(
                field,
                "secret_unreadable",
                format!("cannot read secret file `{}`: {err}", path.display()),
                Some("ensure the secret file exists and is readable before starting clio serve"),
            );
        }
    }
}

fn check_writable_dir(field: &str, path: &Path, report: &mut ConfigCheckReport) {
    if path.exists() {
        if !path.is_dir() {
            report.error(
                field,
                "not_a_directory",
                format!("`{}` exists but is not a directory", path.display()),
                None,
            );
        }
        return;
    }
    if let Some(parent) = path.parent()
        && !parent.as_os_str().is_empty()
        && !parent.exists()
    {
        report.warning(
            field,
            "parent_dir_missing",
            format!(
                "data_dir `{}` and its parent `{}` do not exist yet",
                path.display(),
                parent.display()
            ),
            Some("ensure the service has permission to create the directory on startup"),
        );
    }
}

fn check_size_field(
    field: &str,
    raw: &str,
    min: u64,
    max: u64,
    report: &mut ConfigCheckReport,
) -> Option<u64> {
    match parse_byte_size(raw) {
        Ok(v) if v < min || v > max => {
            report.error(
                field,
                "size_out_of_range",
                format!("byte size `{raw}` ({v} bytes) is out of allowed range [{min}, {max}]"),
                None,
            );
            None
        }
        Ok(v) => Some(v),
        Err(err) => {
            report.error(field, "invalid_byte_size", err, None);
            None
        }
    }
}

fn check_duration_field(field: &str, raw: &str, min_ms: u64, report: &mut ConfigCheckReport) {
    match parse_duration_ms(raw) {
        Ok(ms) if ms < min_ms => {
            report.error(
                field,
                "duration_too_short",
                format!("duration `{raw}` ({ms} ms) must be >= {min_ms} ms"),
                None,
            );
        }
        Ok(_) => {}
        Err(err) => {
            report.error(field, "invalid_duration", err, None);
        }
    }
}

#[allow(clippy::unnecessary_wraps)]
fn default_http_listen() -> Option<String> {
    Some("127.0.0.1:4318".into())
}
fn default_max_request_bytes() -> String {
    "4 MiB".into()
}
fn default_data_dir() -> PathBuf {
    PathBuf::from("/var/lib/clio")
}
fn default_global_max_bytes() -> String {
    "2 GiB".into()
}
fn default_max_streams() -> usize {
    64
}
fn default_true() -> bool {
    true
}
fn default_logs_max_age() -> String {
    "72h".into()
}
fn default_logs_max_bytes() -> String {
    "512 MiB".into()
}
fn default_segment_bytes() -> String {
    "8 MiB".into()
}
fn default_rotate_interval() -> String {
    "1h".into()
}
fn default_metrics_max_age() -> String {
    "7d".into()
}
fn default_metrics_max_bytes() -> String {
    "256 MiB".into()
}
fn default_slow_threshold_ms() -> u64 {
    1000
}
fn default_traces_max_age() -> String {
    "24h".into()
}
fn default_traces_max_bytes() -> String {
    "128 MiB".into()
}
fn default_flush_interval() -> String {
    "60s".into()
}
fn default_queue_capacity() -> usize {
    256
}
fn default_max_bytes_per_hour() -> String {
    "10 MiB".into()
}
fn default_webhook_severity() -> AlertSeverity {
    AlertSeverity::Fatal
}
fn default_episode_key_attr() -> String {
    "clio.episode_key".into()
}
fn default_webhook_payload_bytes() -> usize {
    MAX_WEBHOOK_PAYLOAD_BYTES
}
fn default_max_events_per_hour() -> u32 {
    30
}
fn default_cooldown() -> String {
    "5m".into()
}
fn default_webhook_queue() -> usize {
    128
}
fn default_command_timeout() -> String {
    "10s".into()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_byte_sizes_and_durations() {
        assert_eq!(parse_byte_size("4 MiB").unwrap(), 4 * 1024 * 1024);
        assert_eq!(parse_byte_size("2GiB").unwrap(), 2 * 1024 * 1024 * 1024);
        assert_eq!(parse_byte_size("1024").unwrap(), 1024);
        assert!(parse_byte_size("4 XiB").is_err());

        assert_eq!(parse_duration_ms("500ms").unwrap(), 500);
        assert_eq!(parse_duration_ms("60s").unwrap(), 60_000);
        assert_eq!(parse_duration_ms("5m").unwrap(), 300_000);
        assert_eq!(parse_duration_ms("72h").unwrap(), 72 * 3_600_000);
        assert_eq!(parse_duration_ms("7d").unwrap(), 7 * 86_400_000);
        assert!(parse_duration_ms("7w").is_err());
    }

    #[test]
    fn valid_config_with_secret_passes_preflight() {
        let dir = std::env::temp_dir().join(format!("clio-cfg-ok-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let secret = dir.join("webhook.secret");
        std::fs::write(&secret, "super-secret-value\n").unwrap();
        let cfg_path = dir.join("clio.toml");
        std::fs::write(
            &cfg_path,
            format!(
                r#"
machine = "node-1"

[storage]
data_dir = "{}"

[[remote.webhook]]
name = "alerts"
url = "https://alerts.example.com/webhook"
signing_secret_file = "{}"
min_severity = "fatal"
"#,
                dir.display(),
                secret.display()
            ),
        )
        .unwrap();

        let report = check_config_file(&cfg_path);
        assert!(report.ok, "unexpected errors: {:?}", report.diagnostics);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn rejects_unknown_fields_and_missing_remote_allowlist() {
        let dir = std::env::temp_dir().join(format!("clio-cfg-bad-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();

        let unknown = dir.join("unknown.toml");
        std::fs::write(&unknown, "machine = \"node-1\"\nbogus_key = 1\n").unwrap();
        let r1 = check_config_file(&unknown);
        assert!(!r1.ok);
        assert_eq!(r1.diagnostics[0].code, "invalid_toml");

        let no_allowlist = dir.join("no-allowlist.toml");
        std::fs::write(
            &no_allowlist,
            format!(
                r#"
machine = "node-1"
[storage]
data_dir = "{}"
[[remote.otlp]]
name = "m"
endpoint = "https://metrics.example.com/v1/metrics"
signal = "metrics"
"#,
                dir.display()
            ),
        )
        .unwrap();
        let r2 = check_config_file(&no_allowlist);
        assert!(!r2.ok);
        assert!(r2.diagnostics.iter().any(|d| d.code == "missing_allowlist"));

        let _ = std::fs::remove_dir_all(&dir);
    }
}
