//! Strict `vela.toml` configuration model and `vela config check` preflight validator.

use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashSet};
use std::net::IpAddr;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use vela_core::{AlertSeverity, MAX_WEBHOOK_PAYLOAD_BYTES};
use vela_fs::Policy;

const DEFAULT_HTTP_LISTEN: &str = "127.0.0.1:4318";
static PROBE_SEQ: AtomicU64 = AtomicU64::new(0);

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct VelaConfig {
    pub artifacts: Option<crate::artifacts::Settings>,
    pub artifacts_api: Option<crate::artifacts::Api>,
    pub assertions_api: Option<crate::services::Config>,
    pub assertions: Option<crate::assertions::Settings>,
    /// Host-operator stream pins. Absent means no listener and no pin state.
    pub pins_api: Option<crate::services::Config>,
    pub query_api: Option<crate::services::Config>,
    #[serde(default)]
    pub compute: vela_compute::ComputeConfig,
    /// How much of the host the server may use.
    #[serde(default)]
    pub limits: crate::limits::LimitsConfig,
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

impl VelaConfig {
    /// Build and validate the runtime `vela_fs::Policy` for log streams.
    pub fn logs_policy(&self) -> Result<Policy, String> {
        let retain_ms = parse_duration_ms(&self.signals.logs.max_age)?;
        let rotate_ms = parse_duration_ms(&self.signals.logs.rotate_interval)?;
        let max_bytes = parse_byte_size(&self.signals.logs.max_bytes_per_stream)?;
        let segment_bytes = parse_byte_size(&self.signals.logs.segment_bytes)?;
        let policy = Policy {
            retain_seconds: retain_ms / 1000,
            max_bytes,
            segment_bytes,
            rotate_seconds: rotate_ms / 1000,
            ..Policy::default()
        };
        policy.validate().map_err(|e| e.to_string())?;
        Ok(policy)
    }

    /// Build and validate the runtime `vela_fs::Policy` for trace streams.
    pub fn traces_policy(&self) -> Result<Policy, String> {
        let retain_ms = parse_duration_ms(&self.signals.traces.max_age)?;
        let max_bytes = parse_byte_size(&self.signals.traces.max_bytes_per_stream)?;
        let retain_seconds = retain_ms / 1000;
        let segment_bytes = (max_bytes / 4)
            .clamp(64 * 1024, 8 * 1024 * 1024)
            .min(max_bytes / 2);
        let rotate_seconds = 3600_u64.min(retain_seconds).max(1);
        let policy = Policy {
            retain_seconds,
            max_bytes,
            segment_bytes,
            rotate_seconds,
            ..Policy::default()
        };
        policy.validate().map_err(|e| e.to_string())?;
        Ok(policy)
    }

    /// Build and validate the runtime `vela_fs::EvidenceAccess` from `storage.reader_group`.
    pub fn resolve_evidence_access(&self) -> Result<vela_fs::EvidenceAccess, String> {
        match self.storage.reader_group.as_deref() {
            None => Ok(vela_fs::EvidenceAccess::Private),
            Some(group) => vela_fs::fs_security::resolve_assignable_group(group)
                .map(vela_fs::EvidenceAccess::ReaderGroup)
                .map_err(|e| format!("storage.reader_group `{group}`: {e}")),
        }
    }

    /// Resolve and validate `server.unix_socket_group`, enforcing distinctness from
    /// `storage.reader_group` and requiring `server.unix_socket` to be configured.
    pub fn resolve_unix_socket_group(&self) -> Result<Option<u32>, String> {
        let Some(group) = self.server.unix_socket_group.as_deref() else {
            return Ok(None);
        };
        if self.server.unix_socket.is_none() {
            return Err(
                "server.unix_socket_group requires server.unix_socket to be configured".into(),
            );
        }
        let sock_gid = vela_fs::fs_security::resolve_assignable_group(group)
            .map_err(|e| format!("server.unix_socket_group `{group}`: {e}"))?;
        if let vela_fs::EvidenceAccess::ReaderGroup(reader_gid) = self.resolve_evidence_access()?
            && sock_gid == reader_gid
        {
            return Err(
                "server.unix_socket_group must be distinct from storage.reader_group".into(),
            );
        }
        Ok(Some(sock_gid))
    }

    /// Return all configured credential/secret file paths paired with their config field names.
    #[must_use]
    pub fn configured_secret_paths(&self) -> Vec<(String, PathBuf)> {
        let mut out = Vec::new();
        for (idx, sink) in self.remote.otlp.iter().enumerate() {
            if let Some(path) = &sink.bearer_token_file {
                out.push((
                    format!("remote.otlp[{idx}].bearer_token_file"),
                    path.clone(),
                ));
            }
        }
        for (idx, sink) in self.remote.webhook.iter().enumerate() {
            out.push((
                format!("remote.webhook[{idx}].signing_secret_file"),
                sink.signing_secret_file.clone(),
            ));
        }
        out.extend(crate::services::secrets(self));
        out
    }

    /// Ensure no configured credential/secret file is placed inside a group-delegated storage
    /// tree or delegated Unix socket directory (#8).
    pub fn validate_secret_isolation(&self) -> Result<(), String> {
        let secrets = self.configured_secret_paths();
        if secrets.is_empty() {
            return Ok(());
        }
        if self.storage.reader_group.is_some() && !self.storage.data_dir.as_os_str().is_empty() {
            for (field, secret) in &secrets {
                match vela_fs::fs_security::path_overlaps_tree(secret, &self.storage.data_dir) {
                    Ok(false) => {}
                    Ok(true) => {
                        return Err(format!(
                            "{field} `{}` must not be placed inside delegated storage.data_dir `{}` when storage.reader_group is enabled",
                            secret.display(),
                            self.storage.data_dir.display()
                        ));
                    }
                    Err(err) => {
                        return Err(format!(
                            "{field} `{}` cannot be verified outside delegated storage.data_dir `{}`: {err}",
                            secret.display(),
                            self.storage.data_dir.display()
                        ));
                    }
                }
            }
        }
        if self.server.unix_socket_group.is_some()
            && let Some(sock_parent) = self
                .server
                .unix_socket
                .as_deref()
                .and_then(Path::parent)
                .filter(|p| !p.as_os_str().is_empty())
        {
            for (field, secret) in &secrets {
                match vela_fs::fs_security::path_overlaps_tree(secret, sock_parent) {
                    Ok(false) => {}
                    Ok(true) => {
                        return Err(format!(
                            "{field} `{}` must not be placed inside delegated unix socket directory `{}` when server.unix_socket_group is enabled",
                            secret.display(),
                            sock_parent.display()
                        ));
                    }
                    Err(err) => {
                        return Err(format!(
                            "{field} `{}` cannot be verified outside delegated unix socket directory `{}`: {err}",
                            secret.display(),
                            sock_parent.display()
                        ));
                    }
                }
            }
        }
        Ok(())
    }
}

/// A validated `VelaConfig` paired with secret file contents read during the same load.
///
/// Passing `LoadedConfig` directly to runtime avoids TOCTOU drift between preflight
/// validation and daemon startup.
#[derive(Debug, Clone)]
pub struct LoadedConfig {
    pub config: VelaConfig,
    pub otlp_bearer_tokens: BTreeMap<String, String>,
    pub webhook_secrets: BTreeMap<String, String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ServerConfig {
    /// TCP listen address. Omit when using `unix_socket` alone; set `""` to explicitly disable TCP.
    #[serde(default)]
    pub http_listen: Option<String>,
    /// Explicit opt-in required before binding `http_listen` to a non-loopback IP address (#28).
    #[serde(default)]
    pub allow_non_loopback: bool,
    #[serde(default)]
    pub unix_socket: Option<PathBuf>,
    /// Optional dedicated local group granted connect access to `unix_socket` for pull ingress.
    /// Must be distinct from `storage.reader_group`. Defaults to `None` (private `0600` socket).
    #[serde(default)]
    pub unix_socket_group: Option<String>,
    #[serde(default = "default_max_request_bytes")]
    pub max_request_bytes: String,
}

impl Default for ServerConfig {
    fn default() -> Self {
        Self {
            http_listen: None,
            allow_non_loopback: false,
            unix_socket: None,
            unix_socket_group: None,
            max_request_bytes: default_max_request_bytes(),
        }
    }
}

impl ServerConfig {
    /// Resolve the effective HTTP TCP listen address.
    ///
    /// - Explicit `http_listen = ""` disables TCP even if `unix_socket` is omitted.
    /// - Omitting `http_listen` while setting `unix_socket` runs Unix-socket-only.
    /// - Omitting both defaults to `127.0.0.1:4318`.
    #[must_use]
    pub fn effective_http_listen(&self) -> Option<&str> {
        match self.http_listen.as_deref() {
            Some(s) => {
                let trimmed = s.trim();
                (!trimmed.is_empty()).then_some(trimmed)
            }
            None => {
                if self.unix_socket.is_some() {
                    None
                } else {
                    Some(DEFAULT_HTTP_LISTEN)
                }
            }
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
    /// Longest admissible stream pin, at most `365d`.
    #[serde(default = "default_max_pin_ttl")]
    pub max_pin_ttl: String,
    /// Most bytes pins may hold; 25% of `global_max_bytes` when omitted, `0` disables pins.
    #[serde(default)]
    pub max_pinned_bytes: Option<String>,
    /// Optional local Unix group granted read-only (`0750`/`0640`) access to retained evidence.
    /// Writer-only state (`owner.lock`, credentials) remains strictly private (`0600`).
    #[serde(default)]
    pub reader_group: Option<String>,
}

impl Default for StorageConfig {
    fn default() -> Self {
        Self {
            data_dir: default_data_dir(),
            global_max_bytes: default_global_max_bytes(),
            max_streams: default_max_streams(),
            max_pin_ttl: default_max_pin_ttl(),
            max_pinned_bytes: None,
            reader_group: None,
        }
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SignalsConfig {
    pub assertions: Option<crate::assertions::Bridge>,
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
    #[serde(default)]
    pub raw: vela_fs::raw::Limits,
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
            raw: vela_fs::raw::Limits::default(),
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
#[serde(default, deny_unknown_fields)]
pub struct RedMetricsConfig {
    #[serde(default)]
    pub include_release: bool,
    pub enabled: bool,
    pub flush_interval: String,
    pub max_series_per_service: usize,
    pub max_global_series: usize,
    pub max_services: usize,
    pub max_memory_bytes: String,
}
impl Default for RedMetricsConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            include_release: false,
            flush_interval: "15s".into(),
            max_series_per_service: 2000,
            max_global_series: 16000,
            max_services: 64,
            max_memory_bytes: "4 MiB".into(),
        }
    }
}

fn keep_predicate<'de, D: serde::Deserializer<'de>>(
    d: D,
) -> Result<Option<vela_compute::Retention>, D::Error> {
    #[derive(Deserialize)]
    #[serde(untagged)]
    enum Input {
        Expression(String),
        Bound(vela_compute::Retention),
    }
    Ok(Some(match Input::deserialize(d)? {
        Input::Expression(select) => vela_compute::Retention {
            select,
            fields: BTreeMap::new(),
        },
        Input::Bound(r) => r,
    }))
}

impl TracesSignalConfig {
    pub(crate) fn validate_limits(&self, metrics: bool) -> Result<(), String> {
        let red = &self.red_metrics;
        if red.enabled && (!metrics || self.mode == TraceMode::Off) {
            return Err("red_metrics requires enabled metrics and an active trace mode".into());
        }
        if red.max_series_per_service < 32
            || red.max_global_series < 32
            || red.max_services == 0
            || !(16384..=4_194_304).contains(&parse_byte_size(&red.max_memory_bytes)?)
            || !(1..=86_400_000).contains(&parse_duration_ms(&red.flush_interval)?)
        {
            return Err("invalid red_metrics limits (minimum 32 series, 16 KiB to 4 MiB, interval up to one day)".into());
        }
        if !crate::ancestors::valid_capacity(self.pending_ancestor_max_entries)
            || parse_duration_ms(&self.pending_ancestor_ttl)? == 0
        {
            return Err("pending ancestors require a positive TTL and at most 4 MiB".into());
        }
        if !(2048..=16384).contains(&parse_byte_size(&self.diagnostic_max_bytes)?) {
            return Err(
                "diagnostic_max_bytes must fit metadata and identifiers (2 to 16 KiB)".into(),
            );
        }
        for (kind, threshold) in &self.slow_threshold_by_kind {
            if !matches!(
                kind.as_str(),
                "internal" | "server" | "client" | "producer" | "consumer" | "unspecified"
            ) || *threshold == 0
            {
                return Err(
                    "expected lowercase span kind and positive millisecond threshold".into(),
                );
            }
        }
        Ok(())
    }
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct TracesSignalConfig {
    #[serde(default)]
    pub ended_markers: bool,
    pub diagnostic_max_bytes: String,
    pub pending_ancestor_max_entries: usize,
    pub pending_ancestor_ttl: String,
    pub slow_threshold_by_kind: BTreeMap<String, u64>,
    #[serde(
        default,
        deserialize_with = "keep_predicate",
        skip_serializing_if = "Option::is_none"
    )]
    pub keep_if: Option<vela_compute::Retention>,
    pub red_metrics: RedMetricsConfig,
    #[serde(default)]
    pub retain_if: Option<vela_compute::Retention>,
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
            ended_markers: false,
            retain_if: None,
            diagnostic_max_bytes: "16 KiB".into(),
            pending_ancestor_max_entries: 64000,
            pending_ancestor_ttl: "60s".into(),
            slow_threshold_by_kind: BTreeMap::new(),
            keep_if: None,
            red_metrics: RedMetricsConfig::default(),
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
    /// Explicit outbound attribute key allowlist. Empty drops dynamic attributes by default.
    #[serde(default)]
    pub allow_attributes: Vec<String>,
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
    /// Explicit outbound attribute key allowlist. Empty drops dynamic attributes by default.
    #[serde(default)]
    pub allow_attributes: Vec<String>,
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
    /// Explicit outbound attribute key allowlist. Empty drops dynamic attributes by default.
    #[serde(default)]
    pub allow_attributes: Vec<String>,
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
    /// Byte range within the expression, when supplied by the CEL checker.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub span: Option<[usize; 2]>,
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
            span: None,
        });
    }

    fn compute_error(&mut self, prefix: &str, d: vela_compute::Diagnostic) {
        self.ok = false;
        self.diagnostics.push(CheckDiagnostic {
            severity: CheckSeverity::Error,
            field: format!("{prefix}.{}", d.path),
            code: d.code.into(),
            message: d.suggestion,
            hint: Some("check contracts/rule-v1.json".into()),
            span: Some(d.span),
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
            span: None,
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
        return Err("invalid byte size: missing leading non-negative integer".into());
    }
    let value: u64 = s[..split]
        .parse()
        .map_err(|_| "invalid byte size: integer overflows u64".to_owned())?;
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
            return Err(
                "invalid byte size: unsupported unit (allowed: B, KiB, MiB, GiB, TiB, KB, MB, GB, TB)"
                    .into(),
            );
        }
    };
    value
        .checked_mul(mul)
        .ok_or_else(|| "invalid byte size: value overflows u64".to_owned())
}

/// Parse a positive duration such as `"500ms"`, `"60s"`, `"5m"`, `"72h"`, or `"7d"`.
pub fn parse_duration_ms(raw: &str) -> Result<u64, String> {
    let s = raw.trim();
    if s.is_empty() {
        return Err("duration must not be empty".into());
    }
    let split = s.find(|c: char| !c.is_ascii_digit()).unwrap_or(s.len());
    if split == 0 {
        return Err("invalid duration: missing leading non-negative integer".into());
    }
    let value: u64 = s[..split]
        .parse()
        .map_err(|_| "invalid duration: integer overflows u64".to_owned())?;
    let unit = s[split..].trim().to_ascii_lowercase();
    let mul: u64 = match unit.as_str() {
        "ms" => 1,
        "s" => 1_000,
        "m" => 60_000,
        "h" => 3_600_000,
        "d" => 86_400_000,
        _ => {
            return Err("invalid duration: unsupported unit (allowed: ms, s, m, h, d)".into());
        }
    };
    value
        .checked_mul(mul)
        .ok_or_else(|| "invalid duration: value overflows u64".to_owned())
}

/// Read, parse, and strictly validate a `vela.toml` file in one pass, returning the
/// validated `LoadedConfig` (including secret contents) on success or the full diagnostic report.
pub fn load_and_check_config_file(
    path: &Path,
) -> Result<(LoadedConfig, ConfigCheckReport), ConfigCheckReport> {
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
                Some("verify the path exists and is readable by the vela service user"),
            );
            return Err(report);
        }
    };
    if removed_in_0_4(&raw, &mut report) {
        return Err(report);
    }
    let cfg: VelaConfig = match toml::from_str(&raw) {
        Ok(parsed) => parsed,
        Err(err) => {
            // Format only the error message and line/column location — NEVER `err.to_string()`,
            // which embeds the offending raw TOML line and can leak endpoint credentials (R15#18).
            let loc = err
                .span()
                .map(|span| {
                    let prefix = raw.get(..span.start).unwrap_or("");
                    let line = prefix.bytes().filter(|&b| b == b'\n').count() + 1;
                    let col = prefix
                        .rsplit('\n')
                        .next()
                        .map_or(1, |l| l.chars().count() + 1);
                    format!(" at line {line}, column {col}")
                })
                .unwrap_or_default();
            // Classify error into a value-free category so credentials pasted into typed fields,
            // enum variants, or unknown keys are NEVER echoed in diagnostics (R15#18, R16#16).
            let raw_msg = err.message();
            let missing_field_name = raw_msg
                .split_once("missing field `")
                .and_then(|(_, rest)| rest.split_once('`'))
                .map(|(name, _)| name)
                .filter(|name| {
                    !name.is_empty()
                        && name.len() <= 64
                        && name.bytes().all(|b| {
                            b.is_ascii_lowercase()
                                || b.is_ascii_digit()
                                || matches!(b, b'_' | b'-' | b'.')
                        })
                });
            let category: std::borrow::Cow<'static, str> = if raw_msg.contains("unknown field") {
                "unknown configuration field".into()
            } else if let Some(field) = missing_field_name {
                format!("missing required field `{field}`").into()
            } else if raw_msg.contains("missing field") {
                "missing required field".into()
            } else if raw_msg.contains("unknown variant") || raw_msg.contains("invalid type") {
                "invalid field type or value".into()
            } else if raw_msg.contains("duplicate key") {
                "duplicate configuration key".into()
            } else {
                "TOML syntax or schema error".into()
            };
            report.error(
                "<toml>",
                "invalid_toml",
                format!("invalid TOML ({category}){loc}"),
                Some("check TOML syntax and ensure there are no unknown or misspelled keys"),
            );
            return Err(report);
        }
    };
    let (otlp_bearer_tokens, webhook_secrets) = validate_config_and_load_secrets(&cfg, &mut report);
    if report.ok {
        Ok((
            LoadedConfig {
                config: cfg,
                otlp_bearer_tokens,
                webhook_secrets,
            },
            report,
        ))
    } else {
        Err(report)
    }
}

/// Sections that 0.4 deleted together with off-host raw export.
const REMOVED_SECTIONS: [&str; 2] = ["hub", "relay"];
/// Listener keys that only `[hub]` and `[relay]` read.
const REMOVED_LISTENER_FIELDS: [&str; 11] = [
    "max_bytes",
    "max_age",
    "lease_ttl_ms",
    "tenant_max_bytes",
    "tenant_max_batches",
    "allow_raw_l0",
    "raw_l0_max_bytes",
    "raw_l0_tenant_max_bytes",
    "raw_l0_max_batches",
    "raw_l0_tenant_max_batches",
    "raw_l0_max_age",
];
const REMOVED_TOKEN_FIELDS: [&str; 2] = ["allow_raw_l0", "authorized_node_ids"];
const REMOVED_HINT: &str = "the self-hosted Hub, relay and raw L0 export were removed in 0.4: \
    raw data never leaves the host, and the Cloudflare-native Hub is reached through `vela uplink`; \
    delete this setting";

/// Name every 0.3 setting that 0.4 removed, so an upgrade fails with a
/// migration message instead of a generic unknown-field error.
fn removed_in_0_4(raw: &str, report: &mut ConfigCheckReport) -> bool {
    let Ok(doc) = raw.parse::<toml::Table>() else {
        return false;
    };
    let before = report.diagnostics.len();
    for name in REMOVED_SECTIONS {
        if doc.contains_key(name) {
            report.error(
                name,
                "removed_section",
                format!(
                    "`[{name}]` was removed in 0.4: the Hub is Cloudflare-native, reached through `vela uplink`, and hosts no longer export raw data"
                ),
                Some(REMOVED_HINT),
            );
        }
    }
    for api in ["query_api", "assertions_api", "pins_api"] {
        let Some(table) = doc.get(api).and_then(toml::Value::as_table) else {
            continue;
        };
        for key in REMOVED_LISTENER_FIELDS {
            if table.contains_key(key) {
                report.error(
                    format!("{api}.{key}"),
                    "removed_field",
                    format!("`{api}.{key}` was removed in 0.4 together with `[hub]` and `[relay]`"),
                    Some(REMOVED_HINT),
                );
            }
        }
        let tokens = table.get("tokens").and_then(toml::Value::as_array);
        for (i, token) in tokens.into_iter().flatten().enumerate() {
            for key in REMOVED_TOKEN_FIELDS {
                if token.as_table().is_some_and(|t| t.contains_key(key)) {
                    report.error(
                        format!("{api}.tokens[{i}].{key}"),
                        "removed_field",
                        format!(
                            "`{api}.tokens[{i}].{key}` was removed in 0.4 together with `[hub]` and `[relay]`"
                        ),
                        Some(REMOVED_HINT),
                    );
                }
            }
        }
    }
    report.diagnostics.len() > before
}

/// Read, parse, and strictly validate a candidate `vela.toml` file.
#[must_use]
pub fn check_config_file(path: &Path) -> ConfigCheckReport {
    match load_and_check_config_file(path) {
        Ok((_, report)) | Err(report) => report,
    }
}

/// Validate a parsed `VelaConfig`, appending errors and warnings to `report`.
pub fn validate_config(cfg: &VelaConfig, report: &mut ConfigCheckReport) {
    let _ = validate_config_and_load_secrets(cfg, report);
}

#[allow(clippy::too_many_lines)]
fn validate_config_and_load_secrets(
    cfg: &VelaConfig,
    report: &mut ConfigCheckReport,
) -> (BTreeMap<String, String>, BTreeMap<String, String>) {
    if let Err(e) = crate::services::validate(cfg) {
        report.error("services", "invalid_listener", e.to_string(), None);
    }
    if let Err((field, why)) = crate::limits::check(cfg) {
        report.error(
            format!("limits.{field}"),
            "invalid_limit",
            why,
            Some("raise the limit, or lower server.max_request_bytes"),
        );
    }
    if let Err(d) = crate::metric_rules::compile(&cfg.compute, 0) {
        report.compute_error("compute", d);
    }
    if let Err(msg) = cfg
        .signals
        .traces
        .validate_limits(cfg.signals.metrics.enabled)
    {
        report.error("signals.traces", "invalid_trace_limits", msg, None);
    }
    if let Some(spec) = &cfg.signals.traces.keep_if
        && let Err(d) = vela_cel::retention(spec)
    {
        report.compute_error("signals.traces.keep_if", d);
    }
    if let Some(retain) = &cfg.signals.traces.retain_if
        && let Err(d) = vela_cel::retention(retain)
    {
        report.compute_error("signals.traces.retain_if", d);
    }
    for (i, r) in cfg.compute.rules.iter().enumerate() {
        for name in &r.actions {
            if !cfg
                .remote
                .webhook
                .iter()
                .any(|s| s.name == *name && s.min_severity <= r.severity)
                && !cfg
                    .remote
                    .command
                    .iter()
                    .any(|s| s.name == *name && s.min_severity <= r.severity)
            {
                report.error(
                    format!("compute.rules[{i}].actions"),
                    "RULE_ROUTE",
                    "choose a configured webhook or command accepting this severity",
                    None,
                );
            }
        }
        if matches!(r.input, vela_compute::Signal::Span)
            && cfg.signals.traces.mode == TraceMode::Off
            || matches!(r.input, vela_compute::Signal::Log) && !cfg.signals.logs.enabled
            || (matches!(r.input, vela_compute::Signal::Metric) || r.emit_metric.is_some())
                && !cfg.signals.metrics.enabled
        {
            report.error(
                format!("compute.rules[{i}].input"),
                "RULE_DISABLED",
                "enable the rule's input and output signals",
                None,
            );
        }
    }
    let mut otlp_tokens = BTreeMap::new();
    let mut webhook_secrets = BTreeMap::new();

    if cfg.machine.trim().is_empty() || cfg.machine.len() > 128 {
        report.error(
            "machine",
            "invalid_machine",
            "machine must be 1..=128 non-whitespace characters",
            Some("set `machine = \"node-1\"` to identify this host in evidence references"),
        );
    }

    // Server listener checks.
    let effective_http = cfg.server.effective_http_listen();
    if effective_http.is_none() && cfg.server.unix_socket.is_none() {
        report.error(
            "server",
            "no_listener",
            "at least one of `server.http_listen` or `server.unix_socket` must be configured",
            Some(
                "set `http_listen = \"127.0.0.1:4318\"` or `unix_socket = \"/run/vela/otlp.sock\"`",
            ),
        );
    }
    if let Some(listen) = effective_http {
        match listen.parse::<std::net::SocketAddr>() {
            Ok(addr) => {
                if !addr.ip().is_loopback() {
                    if cfg.server.allow_non_loopback {
                        report.warning(
                            "server.http_listen",
                            "non_loopback_listener",
                            format!(
                                "`{listen}` binds outside loopback (`server.allow_non_loopback = true`); endpoints are unauthenticated"
                            ),
                            Some("only expose behind a private overlay network or authenticated reverse proxy"),
                        );
                    } else {
                        report.error(
                            "server.http_listen",
                            "non_loopback_not_allowed",
                            format!(
                                "`{listen}` binds outside loopback without `server.allow_non_loopback = true`"
                            ),
                            Some("use `127.0.0.1:4318` or a Unix socket, or explicitly set `allow_non_loopback = true` behind a private overlay or authenticated proxy"),
                        );
                    }
                }
            }
            Err(_) => {
                report.error(
                    "server.http_listen",
                    "invalid_socket_addr",
                    "invalid server.http_listen socket address",
                    Some("use a literal IP and port such as `127.0.0.1:4318`"),
                );
            }
        }
    }
    // Group delegation checks (`storage.reader_group` and `server.unix_socket_group`).
    let reader_group_gid = check_delegated_group(
        "storage.reader_group",
        cfg.storage.reader_group.as_deref(),
        "invalid_reader_group",
        "unassignable_reader_group",
        report,
    );
    let socket_group_gid = if cfg.server.unix_socket_group.is_some() {
        if cfg.server.unix_socket.is_none() {
            report.error(
                "server.unix_socket_group",
                "unix_socket_group_without_socket",
                "server.unix_socket_group requires server.unix_socket to be configured",
                Some("set `server.unix_socket = \"/run/vela/otlp.sock\"` or remove `unix_socket_group`"),
            );
        }
        let sgid = check_delegated_group(
            "server.unix_socket_group",
            cfg.server.unix_socket_group.as_deref(),
            "invalid_unix_socket_group",
            "unassignable_unix_socket_group",
            report,
        );
        if let (Some(rg), Some(sg)) = (reader_group_gid, sgid)
            && rg == sg
        {
            report.error(
                "server.unix_socket_group",
                "socket_group_matches_reader_group",
                "server.unix_socket_group must be distinct from storage.reader_group",
                Some("use a dedicated pull ingress group separate from offline diagnostic reader access"),
            );
        }
        sgid
    } else {
        None
    };

    if let Some(sock) = &cfg.server.unix_socket {
        if sock.as_os_str().is_empty() {
            report.error(
                "server.unix_socket",
                "empty_unix_socket",
                "server.unix_socket must not be empty",
                Some("set `unix_socket = \"/run/vela/otlp.sock\"` or omit it"),
            );
        } else {
            check_unix_socket_path("server.unix_socket", sock, socket_group_gid, report);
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
    let evidence_access = reader_group_gid.map_or(
        vela_fs::EvidenceAccess::Private,
        vela_fs::EvidenceAccess::ReaderGroup,
    );
    if cfg.storage.data_dir.as_os_str().is_empty() {
        report.error(
            "storage.data_dir",
            "empty_data_dir",
            "storage.data_dir must not be empty",
            Some("set `data_dir = \"/var/lib/vela\"`"),
        );
    } else {
        check_writable_dir(
            "storage.data_dir",
            &cfg.storage.data_dir,
            evidence_access,
            false,
            report,
        );
        let resolved_data = resolve_against_cwd(&cfg.storage.data_dir);
        if vela_fs::fs_security::validate_dir_read_only(&resolved_data).is_ok_and(|exists| exists) {
            for sub in ["logs", "traces", "metrics", vela_fs::raw::ROOT] {
                let sub_path = resolved_data.join(sub);
                if std::fs::symlink_metadata(&sub_path).is_ok() {
                    check_writable_dir(
                        &format!("storage.data_dir/{sub}"),
                        &sub_path,
                        evidence_access,
                        false,
                        report,
                    );
                }
            }
            if matches!(evidence_access, vela_fs::EvidenceAccess::ReaderGroup(_))
                && let Err(err) = vela_fs::fs_security::audit_existing_tree_read_only(
                    &resolved_data,
                    evidence_access,
                )
            {
                report.error(
                    "storage.data_dir",
                    "unsafe_existing_storage_tree",
                    err.to_string(),
                    Some("audit existing storage ownership, modes, and POSIX ACLs offline before enabling storage.reader_group"),
                );
            }
        }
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

    if let Err(e) = crate::pins::limits(cfg) {
        report.error(
            "storage",
            "invalid_pin_limits",
            e.to_string(),
            Some("use `max_pin_ttl` up to `365d` and a `max_pinned_bytes` size"),
        );
    }

    // Signal checks.
    let logs_age_ok = check_duration_field(
        "signals.logs.max_age",
        &cfg.signals.logs.max_age,
        60_000,
        report,
    )
    .is_some();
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
    let logs_rot_ok = check_duration_field(
        "signals.logs.rotate_interval",
        &cfg.signals.logs.rotate_interval,
        60_000,
        report,
    )
    .is_some();
    if logs_age_ok
        && logs_rot_ok
        && logs_max.is_some()
        && seg_bytes.is_some()
        && let Err(err) = cfg.logs_policy()
    {
        report.error(
            "signals.logs",
            "invalid_log_policy",
            format!("invalid log retention policy: {err}"),
            Some("ensure max_bytes_per_stream >= 2 * segment_bytes and rotate_interval <= max_age"),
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

    let metrics = &cfg.signals.metrics;
    if metrics.raw.validate().is_err() {
        report.error(
            "signals.metrics.raw",
            "invalid_raw_limits",
            "require positive raw limits, consistent resident and overlap budgets, and 1–2 hour blocks",
            None,
        );
    }
    if parse_duration_ms(&metrics.max_age).is_ok_and(|ms| ms >= 2_592_000_000)
        && (parse_byte_size(&metrics.max_bytes).ok()
            <= parse_byte_size(&default_metrics_max_bytes()).ok()
            || parse_byte_size(&metrics.max_bytes).ok() > global_max)
    {
        report.error(
            "signals.metrics.max_bytes",
            "raw_retention_sizing",
            "explicitly size metric and global byte limits for 30-day retention",
            None,
        );
    }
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
    let traces_age_ok = check_duration_field(
        "signals.traces.max_age",
        &cfg.signals.traces.max_age,
        60_000,
        report,
    )
    .is_some();
    let traces_max_ok = check_size_field(
        "signals.traces.max_bytes_per_stream",
        &cfg.signals.traces.max_bytes_per_stream,
        1024 * 1024,
        u64::MAX,
        report,
    )
    .is_some();
    if traces_age_ok
        && traces_max_ok
        && let Err(err) = cfg.traces_policy()
    {
        report.error(
            "signals.traces",
            "invalid_trace_policy",
            format!("invalid trace retention policy: {err}"),
            Some("ensure traces.max_age >= 60s and traces.max_bytes_per_stream >= 1 MiB"),
        );
    }

    // Remote sink checks.
    let mut names = HashSet::new();
    for (idx, sink) in cfg.remote.otlp.iter().enumerate() {
        let prefix = format!("remote.otlp[{idx}]");
        check_sink_name(&prefix, &sink.name, &mut names, report);
        check_http_endpoint(&format!("{prefix}.endpoint"), &sink.endpoint, report);
        if sink.encoding == OtlpEncoding::Json {
            report.error(
                format!("{prefix}.encoding"),
                "unsupported_otlp_encoding",
                "remote OTLP JSON encoding is not implemented yet; only protobuf is supported",
                Some("set `encoding = \"protobuf\"`"),
            );
        }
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
            RemoteSignal::Traces => {
                report.error(
                    format!("{prefix}.signal"),
                    "unsupported_remote_signal",
                    "remote OTLP trace export is not implemented yet; only logs and metrics are supported",
                    Some("keep traces local in `signals.traces` or remove this remote OTLP trace sink"),
                );
            }
            _ => {}
        }
        if let Some(secret) = &sink.bearer_token_file
            && let Some(val) =
                check_secret_file(&format!("{prefix}.bearer_token_file"), secret, report)
        {
            otlp_tokens.insert(sink.name.clone(), val);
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
        if let Some(val) = check_secret_file(
            &format!("{prefix}.signing_secret_file"),
            &sink.signing_secret_file,
            report,
        ) {
            webhook_secrets.insert(sink.name.clone(), val);
        }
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
        if sink.queue_capacity == 0 {
            report.error(
                format!("{prefix}.queue_capacity"),
                "invalid_queue_capacity",
                "queue_capacity must be >= 1",
                None,
            );
        }
    }

    // Cross-check all configured secret/credential paths against group-delegated trees (#8).
    if cfg.storage.reader_group.is_some() && !cfg.storage.data_dir.as_os_str().is_empty() {
        for (field, secret) in cfg.configured_secret_paths() {
            match vela_fs::fs_security::path_overlaps_tree(&secret, &cfg.storage.data_dir) {
                Ok(false) => {}
                Ok(true) => {
                    report.error(
                        field,
                        "secret_inside_delegated_tree",
                        format!(
                            "secret file `{}` overlaps delegated storage.data_dir `{}`",
                            secret.display(),
                            cfg.storage.data_dir.display()
                        ),
                        Some("store credentials and tokens outside storage.data_dir in a strictly private 0700/0600 directory"),
                    );
                }
                Err(err) => {
                    report.error(
                        field,
                        "secret_inside_delegated_tree",
                        format!(
                            "secret file `{}` cannot be verified outside delegated storage.data_dir `{}`: {err}",
                            secret.display(),
                            cfg.storage.data_dir.display()
                        ),
                        Some("use a real, directly resolvable private path outside storage.data_dir"),
                    );
                }
            }
        }
    }
    if cfg.server.unix_socket_group.is_some()
        && let Some(sock_parent) = cfg
            .server
            .unix_socket
            .as_deref()
            .and_then(Path::parent)
            .filter(|p| !p.as_os_str().is_empty())
    {
        for (field, secret) in cfg.configured_secret_paths() {
            match vela_fs::fs_security::path_overlaps_tree(&secret, sock_parent) {
                Ok(false) => {}
                Ok(true) => {
                    report.error(
                        field,
                        "secret_inside_delegated_tree",
                        format!(
                            "secret file `{}` overlaps delegated unix socket directory `{}`",
                            secret.display(),
                            sock_parent.display()
                        ),
                        Some(
                            "store credentials and tokens outside the delegated unix socket directory",
                        ),
                    );
                }
                Err(err) => {
                    report.error(
                        field,
                        "secret_inside_delegated_tree",
                        format!(
                            "secret file `{}` cannot be verified outside delegated unix socket directory `{}`: {err}",
                            secret.display(),
                            sock_parent.display()
                        ),
                        Some("use a real, directly resolvable private path outside the delegated unix socket directory"),
                    );
                }
            }
        }
    }

    (otlp_tokens, webhook_secrets)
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
    // Never interpolate raw endpoint URLs into config-check diagnostics, since invalid or
    // plaintext endpoints may carry userinfo or query tokens (R14#16).
    let Ok(uri) = url.parse::<http::Uri>() else {
        report.error(
            field,
            "invalid_url",
            format!("{field} is not a valid HTTP(S) URI"),
            Some("use https://host/path or http://127.0.0.1:port/path for local testing"),
        );
        return;
    };
    let scheme = uri.scheme_str().unwrap_or_default();
    if scheme != "https" && scheme != "http" {
        report.error(
            field,
            "invalid_url",
            format!("{field} must use http:// or https://"),
            Some("use https:// for remote endpoints or http://127.0.0.1:... for local testing"),
        );
        return;
    }
    let Some(host) = uri.host().filter(|h| !h.is_empty()) else {
        report.error(
            field,
            "invalid_url",
            format!("{field} is missing a host authority"),
            Some("specify a valid hostname or IP address"),
        );
        return;
    };
    let safe_host = host.rsplit('@').next().unwrap_or(host);
    if scheme == "http" && !is_loopback_host(safe_host) {
        let safe_origin = match uri.port_u16() {
            Some(port) => format!("{scheme}://{safe_host}:{port}"),
            None => format!("{scheme}://{safe_host}"),
        };
        report.warning(
            field,
            "plaintext_remote_url",
            format!("remote endpoint `{safe_origin}` uses unencrypted http://"),
            Some("use https:// when crossing host boundaries"),
        );
    }
}

fn is_loopback_host(host: &str) -> bool {
    if host.eq_ignore_ascii_case("localhost") {
        return true;
    }
    let stripped = host.trim_start_matches('[').trim_end_matches(']');
    stripped.parse::<IpAddr>().is_ok_and(|ip| ip.is_loopback())
}

fn check_secret_file(field: &str, path: &Path, report: &mut ConfigCheckReport) -> Option<String> {
    match std::fs::read_to_string(path) {
        Ok(content) => {
            let trimmed = content.trim();
            if trimmed.is_empty() {
                report.error(
                    field,
                    "empty_secret_file",
                    format!("secret file `{}` is empty", path.display()),
                    Some("write a non-empty token or signing secret into the file"),
                );
                return None;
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
            Some(trimmed.to_owned())
        }
        Err(err) => {
            report.error(
                field,
                "secret_unreadable",
                format!("cannot read secret file `{}`: {err}", path.display()),
                Some("ensure the secret file exists and is readable before starting vela serve"),
            );
            None
        }
    }
}

fn resolve_against_cwd(path: &Path) -> PathBuf {
    if path.is_absolute() {
        path.to_path_buf()
    } else {
        std::env::current_dir().map_or_else(|_| path.to_path_buf(), |cwd| cwd.join(path))
    }
}

fn check_delegated_group(
    field: &str,
    group_name: Option<&str>,
    invalid_code: &str,
    unassignable_code: &str,
    report: &mut ConfigCheckReport,
) -> Option<u32> {
    let name = group_name?;
    if let Err(err) = vela_fs::fs_security::require_native_posix_acl_verification() {
        report.error(
            field,
            "acl_verification_unsupported",
            format!("{field} cannot be enabled on this platform: {err}"),
            Some("group delegation with fail-closed POSIX ACL verification is supported on Linux"),
        );
        return None;
    }
    let gid = match vela_fs::fs_security::resolve_local_group(name) {
        Ok(gid) => gid,
        Err(err) => {
            report.error(
                field,
                invalid_code,
                format!("{field} could not be resolved: {err}"),
                Some("specify an existing local Unix group name"),
            );
            return None;
        }
    };
    match vela_fs::fs_security::can_assign_group(gid) {
        Ok(true) => Some(gid),
        Ok(false) => {
            report.error(
                field,
                unassignable_code,
                format!("{field} resolved to gid {gid}, which the current process cannot assign"),
                Some("add the vela service user to the configured group"),
            );
            None
        }
        Err(err) => {
            report.error(
                field,
                unassignable_code,
                format!("unable to verify group assignability for {field}: {err}"),
                None,
            );
            None
        }
    }
}

fn check_writable_dir(
    field: &str,
    path: &Path,
    access: vela_fs::EvidenceAccess,
    allow_traverse_only_group: bool,
    report: &mut ConfigCheckReport,
) {
    let resolved = resolve_against_cwd(path);
    let path = resolved.as_path();
    // Share the runtime non-mutating `O_NOFOLLOW` descriptor walk across every ancestor so
    // `config check` rejects symlinks, untrusted/group-writable parents, and incompatible ACLs
    // identically to `serve` (R17#42, req-b20026, req-b20027).
    match vela_fs::fs_security::validate_ancestor_chain_with_access_read_only(
        path,
        Some(access),
        allow_traverse_only_group,
    ) {
        Ok((existing_dir, true)) => {
            probe_dir_writable(field, &existing_dir, access.group_gid(), report);
        }
        Ok((nearest_anc, false)) => {
            probe_dir_writable(field, &nearest_anc, access.group_gid(), report);
            if Some(nearest_anc.as_path()) != path.parent() {
                report.warning(
                    field,
                    "parent_dir_missing",
                    format!(
                        "`{}` and its immediate parent do not exist yet",
                        path.display()
                    ),
                    Some("ensure the service has permission to create the directory on startup"),
                );
            }
        }
        Err(err) => {
            report.error(
                field,
                "invalid_storage_directory",
                err.to_string(),
                Some("storage and socket directories must have real, trusted, non-group-writable ancestors and compatible permissions/ACLs"),
            );
        }
    }
}

fn check_unix_socket_path(
    field: &str,
    sock: &Path,
    socket_group_gid: Option<u32>,
    report: &mut ConfigCheckReport,
) {
    let resolved = resolve_against_cwd(sock);
    let sock = resolved.as_path();
    if let Ok(meta) = std::fs::symlink_metadata(sock) {
        #[cfg(unix)]
        {
            use std::os::unix::fs::{FileTypeExt, MetadataExt};
            if meta.file_type().is_symlink() || !meta.file_type().is_socket() {
                report.error(
                    field,
                    "unix_socket_not_a_socket",
                    format!(
                        "`{}` already exists and is not a Unix domain socket",
                        sock.display()
                    ),
                    Some("choose a dedicated socket path such as `/run/vela/otlp.sock`"),
                );
                return;
            }
            let euid = unsafe { libc::geteuid() };
            if meta.uid() != euid {
                report.error(
                    field,
                    "unix_socket_wrong_owner",
                    format!(
                        "`{}` is owned by uid {}, expected {euid}",
                        sock.display(),
                        meta.uid()
                    ),
                    Some("remove the foreign socket or choose a dedicated socket directory"),
                );
                return;
            }
        }
        #[cfg(not(unix))]
        let _ = meta;
    }
    if let Some(parent) = sock.parent()
        && !parent.as_os_str().is_empty()
    {
        let resolved_parent = resolve_against_cwd(parent);
        match vela_fs::fs_security::validate_socket_parent_chain_read_only(
            &resolved_parent,
            socket_group_gid,
        ) {
            Ok((existing_dir, true)) => {
                probe_dir_writable(field, &existing_dir, socket_group_gid, report);
            }
            Ok((nearest_anc, false)) => {
                probe_dir_writable(field, &nearest_anc, socket_group_gid, report);
                if Some(nearest_anc.as_path()) != resolved_parent.parent() {
                    report.warning(
                        field,
                        "parent_dir_missing",
                        format!(
                            "`{}` and its immediate parent do not exist yet",
                            resolved_parent.display()
                        ),
                        Some(
                            "ensure the service has permission to create the directory on startup",
                        ),
                    );
                }
            }
            Err(err) => {
                report.error(
                    field,
                    "invalid_storage_directory",
                    err.to_string(),
                    Some("unix socket directories must have real, trusted, non-group-writable ancestors and compatible socket permissions/ACLs"),
                );
            }
        }
    }
}

fn probe_dir_writable(
    field: &str,
    dir: &Path,
    expected_gid: Option<u32>,
    report: &mut ConfigCheckReport,
) {
    let seq = PROBE_SEQ.fetch_add(1, Ordering::Relaxed);
    let probe = dir.join(format!(
        ".vela-preflight-probe-{}-{seq}.tmp",
        std::process::id()
    ));
    let mut opts = std::fs::OpenOptions::new();
    opts.create_new(true).write(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        opts.mode(0o600).custom_flags(libc::O_NOFOLLOW);
    }
    match opts.open(&probe) {
        Ok(file) => {
            if let Some(gid) = expected_gid
                && let Err(err) = vela_fs::fs_security::fchown_group_fd(&file, gid)
            {
                report.error(
                    field,
                    "group_not_assignable_on_filesystem",
                    format!(
                        "cannot assign gid {gid} inside `{}`: {err}",
                        dir.display()
                    ),
                    Some("ensure the target filesystem and process credentials allow assigning the configured group"),
                );
            }
            drop(file);
            let _ = std::fs::remove_file(&probe);
        }
        Err(err) => {
            report.error(
                field,
                "dir_not_writable",
                format!("directory `{}` is not writable: {err}", dir.display()),
                Some("grant write permission on the target directory to the vela service user"),
            );
        }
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
                format!("byte size ({v} bytes) is out of allowed range [{min}, {max}]"),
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

fn check_duration_field(
    field: &str,
    raw: &str,
    min_ms: u64,
    report: &mut ConfigCheckReport,
) -> Option<u64> {
    match parse_duration_ms(raw) {
        Ok(ms) if ms < min_ms => {
            report.error(
                field,
                "duration_too_short",
                format!("duration `{raw}` ({ms} ms) must be >= {min_ms} ms"),
                None,
            );
            None
        }
        Ok(ms) => Some(ms),
        Err(err) => {
            report.error(field, "invalid_duration", err, None);
            None
        }
    }
}

fn default_max_request_bytes() -> String {
    "4 MiB".into()
}
fn default_data_dir() -> PathBuf {
    PathBuf::from("/var/lib/vela")
}
fn default_global_max_bytes() -> String {
    "2 GiB".into()
}
fn default_max_pin_ttl() -> String {
    "30d".into()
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
    "vela.episode_key".into()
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
    fn raw_budgets_and_retention_preflight() {
        let data = std::env::temp_dir().join(format!("vela-raw-config-{}", std::process::id()));
        let validate = |settings: &str| {
            let mut cfg: VelaConfig =
                toml::from_str(&format!("machine='example'\n[signals.metrics]\n{settings}"))
                    .unwrap();
            cfg.storage.data_dir.clone_from(&data);
            let mut report = ConfigCheckReport {
                path: String::new(),
                ok: true,
                diagnostics: vec![],
            };
            validate_config(&cfg, &mut report);
            report
        };
        for invalid in [
            "max_labels=0",
            "max_series=0",
            "overlap_chunks=0",
            "overlap_bytes=0",
            "late_window_ms=0",
            "resident_bytes=1024",
            "block_width_ms=3599999",
            "block_width_ms=7200001",
        ] {
            let result = validate(&format!("[signals.metrics.raw]\n{invalid}"));
            assert!(
                result
                    .diagnostics
                    .iter()
                    .any(|d| d.code == "invalid_raw_limits"),
                "{invalid}"
            );
        }
        assert!(
            validate("max_age='30d'")
                .diagnostics
                .iter()
                .any(|d| d.code == "raw_retention_sizing")
        );
        let good = validate(
            "max_age='30d'\nmax_bytes='1 GiB'\n[signals.metrics.raw]\nblock_width_ms=7200000",
        );
        assert!(good.ok, "{good:?}");
        let _ = std::fs::remove_dir_all(&data);
    }

    #[test]
    fn valid_config_with_secret_passes_preflight() {
        let dir = std::env::temp_dir().join(format!("vela-cfg-ok-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let secret = dir.join("webhook.secret");
        std::fs::write(&secret, "super-secret-value\n").unwrap();
        let cfg_path = dir.join("vela.toml");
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

        let (loaded, report) = load_and_check_config_file(&cfg_path).expect("valid config");
        assert!(report.ok, "unexpected errors: {:?}", report.diagnostics);
        assert_eq!(
            loaded.config.server.effective_http_listen(),
            Some("127.0.0.1:4318")
        );
        assert_eq!(
            loaded.webhook_secrets.get("alerts").map(String::as_str),
            Some("super-secret-value")
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn unix_socket_only_disables_default_tcp_listener() {
        let dir = std::env::temp_dir().join(format!("vela-cfg-unix-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let sock = dir.join("otlp.sock");
        let cfg_path = dir.join("vela.toml");
        std::fs::write(
            &cfg_path,
            format!(
                r#"
machine = "node-1"

[server]
unix_socket = "{}"

[storage]
data_dir = "{}"
"#,
                sock.display(),
                dir.display()
            ),
        )
        .unwrap();

        let (loaded, report) = load_and_check_config_file(&cfg_path).expect("unix-only valid");
        assert!(report.ok, "unexpected errors: {:?}", report.diagnostics);
        assert_eq!(loaded.config.server.effective_http_listen(), None);
        assert_eq!(
            loaded.config.server.unix_socket.as_deref(),
            Some(sock.as_path())
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn rejects_invalid_log_policy_and_unsupported_remote_options() {
        let dir = std::env::temp_dir().join(format!("vela-cfg-pol-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let cfg_path = dir.join("bad.toml");
        std::fs::write(
            &cfg_path,
            format!(
                r#"
machine = "node-1"

[storage]
data_dir = "{}"

[signals.logs]
max_bytes_per_stream = "10 MiB"
segment_bytes = "8 MiB"
max_age = "30m"
rotate_interval = "1h"

[[remote.otlp]]
name = "traces-remote"
endpoint = "http://127.0.0.1.evil.com/v1/traces"
signal = "traces"
encoding = "json"
"#,
                dir.display()
            ),
        )
        .unwrap();

        let report = check_config_file(&cfg_path);
        assert!(!report.ok);
        let codes: HashSet<&str> = report.diagnostics.iter().map(|d| d.code.as_str()).collect();
        assert!(codes.contains("invalid_log_policy"), "codes: {codes:?}");
        assert!(
            codes.contains("unsupported_remote_signal"),
            "codes: {codes:?}"
        );
        assert!(
            codes.contains("unsupported_otlp_encoding"),
            "codes: {codes:?}"
        );
        assert!(codes.contains("plaintext_remote_url"), "codes: {codes:?}");
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn rejects_unknown_fields_and_missing_remote_allowlist() {
        let dir = std::env::temp_dir().join(format!("vela-cfg-bad-{}", std::process::id()));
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

    #[test]
    fn non_loopback_http_listen_requires_explicit_opt_in() {
        let dir = std::env::temp_dir().join(format!("vela-cfg-nonloop-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();

        let denied = dir.join("denied.toml");
        std::fs::write(
            &denied,
            format!(
                "machine = \"node-1\"\n[server]\nhttp_listen = \"0.0.0.0:4318\"\n[storage]\ndata_dir = \"{}\"\n",
                dir.display()
            ),
        )
        .unwrap();
        let r1 = check_config_file(&denied);
        assert!(!r1.ok);
        assert!(
            r1.diagnostics
                .iter()
                .any(|d| d.code == "non_loopback_not_allowed"),
            "{:?}",
            r1.diagnostics
        );

        let allowed = dir.join("allowed.toml");
        std::fs::write(
            &allowed,
            format!(
                "machine = \"node-1\"\n[server]\nhttp_listen = \"0.0.0.0:4318\"\nallow_non_loopback = true\n[storage]\ndata_dir = \"{}\"\n",
                dir.display()
            ),
        )
        .unwrap();
        let r2 = check_config_file(&allowed);
        assert!(r2.ok, "{:?}", r2.diagnostics);
        assert!(
            r2.diagnostics
                .iter()
                .any(|d| d.code == "non_loopback_listener" && d.severity == CheckSeverity::Warning),
            "{:?}",
            r2.diagnostics
        );

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn round14_endpoint_diagnostics_never_leak_url_credentials() {
        let dir = std::env::temp_dir().join(format!("vela-cfg-r14-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let cfg = dir.join("cred.toml");
        std::fs::write(
            &cfg,
            format!(
                r#"machine = "node-1"
[storage]
data_dir = "{}"
[[remote.sinks]]
name = "otlp-bad"
kind = "otlp_http"
endpoint = "http://user:topsecret99@example.com/v1/logs?token=qssecret88"
allow_plaintext_http = true
[remote.sinks.export]
logs = {{ allow_attributes = ["code"] }}
"#,
                dir.display()
            ),
        )
        .unwrap();
        let rep = check_config_file(&cfg);
        assert!(!rep.ok, "userinfo endpoint must fail validation");
        let rendered = format!("{:?}", rep.diagnostics);
        assert!(
            !rendered.contains("topsecret99"),
            "leaked password: {rendered}"
        );
        assert!(
            !rendered.contains("qssecret88"),
            "leaked query token: {rendered}"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn round15_toml_syntax_error_omits_endpoint_credentials() {
        let dir = std::env::temp_dir().join(format!(
            "vela-cfg-r15-{}",
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let cfg = dir.join("bad.toml");
        std::fs::write(
            &cfg,
            "machine = \"node-1\"\n[remote.otlp]\nendpoint = \"https://u:toml_pw_secret@otlp.example/v1/logs\" broken\n",
        )
        .unwrap();
        let rep = check_config_file(&cfg);
        assert!(!rep.ok);
        let rendered = format!("{:?}", rep.diagnostics);
        assert!(
            !rendered.contains("toml_pw_secret"),
            "TOML parse error leaked source credentials: {rendered}"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }
    #[test]
    fn round16_config_errors_never_leak_values_or_listen_secrets() {
        let dir = std::env::temp_dir().join(format!(
            "vela-cfg-r16-{}",
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();

        let p1 = dir.join("unknown.toml");
        std::fs::write(
            &p1,
            "[server]\nhttp_listen = \"127.0.0.1:4318\"\nextra_secret = \"https://user:supersecret99@bad.example.com\"\n",
        )
        .unwrap();
        let rep1 = check_config_file(&p1);
        assert!(!rep1.ok);
        for e in &rep1.diagnostics {
            assert!(
                !e.message.contains("supersecret99"),
                "unknown field error leaked value: {e:?}"
            );
        }

        let p2 = dir.join("listen.toml");
        std::fs::write(
            &p2,
            "[server]\nhttp_listen = \"user:listen_secret_77@127.0.0.1:4318\"\n",
        )
        .unwrap();
        let rep2 = check_config_file(&p2);
        assert!(!rep2.ok);
        for e in &rep2.diagnostics {
            assert!(
                !e.message.contains("listen_secret_77"),
                "http_listen error leaked value: {e:?}"
            );
        }
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[cfg(target_os = "linux")]
    fn assignable_group_names() -> Vec<String> {
        use std::ffi::CStr;
        let mut gids = vec![unsafe { libc::getegid() }];
        let count = unsafe { libc::getgroups(0, std::ptr::null_mut()) };
        if count > 0 {
            let mut extra = vec![0 as libc::gid_t; count as usize];
            let actual = unsafe { libc::getgroups(count, extra.as_mut_ptr()) };
            if actual > 0 {
                for g in &extra[..actual as usize] {
                    if !gids.contains(g) {
                        gids.push(*g);
                    }
                }
            }
        }
        let mut names = Vec::new();
        for gid in gids {
            let mut grp: libc::group = unsafe { std::mem::zeroed() };
            let mut buf = vec![0u8; 4096];
            let mut res: *mut libc::group = std::ptr::null_mut();
            let rc = unsafe {
                libc::getgrgid_r(
                    gid,
                    &raw mut grp,
                    buf.as_mut_ptr().cast::<libc::c_char>(),
                    buf.len(),
                    &raw mut res,
                )
            };
            if rc == 0
                && !res.is_null()
                && !grp.gr_name.is_null()
                && let Ok(name) = unsafe { CStr::from_ptr(grp.gr_name) }.to_str()
            {
                names.push(name.to_owned());
            }
        }
        names
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn reader_group_and_unix_socket_group_preflight_validation() {
        use std::os::unix::fs::PermissionsExt;

        let groups = assignable_group_names();
        assert!(
            !groups.is_empty(),
            "process must have at least one resolvable group"
        );
        let g1 = &groups[0];

        let base = std::env::temp_dir().join(format!(
            "vela-cfg-groups-{}-{}",
            std::process::id(),
            PROBE_SEQ.fetch_add(1, Ordering::Relaxed)
        ));
        let _ = std::fs::remove_dir_all(&base);
        std::fs::create_dir_all(&base).unwrap();
        std::fs::set_permissions(&base, std::fs::Permissions::from_mode(0o700)).unwrap();

        // 1. Unknown reader_group and unix_socket_group fail closed.
        let p_bad_groups = base.join("bad-groups.toml");
        std::fs::write(
            &p_bad_groups,
            format!(
                r#"
machine = "node-1"
[server]
unix_socket = "{}"
unix_socket_group = "vela-nonexistent-group-xyz-99999"
[storage]
data_dir = "{}"
reader_group = "vela-nonexistent-reader-xyz-99999"
"#,
                base.join("run/otlp.sock").display(),
                base.join("data").display(),
            ),
        )
        .unwrap();
        let rep = check_config_file(&p_bad_groups);
        assert!(!rep.ok);
        let codes: HashSet<&str> = rep.diagnostics.iter().map(|d| d.code.as_str()).collect();
        assert!(codes.contains("invalid_reader_group"), "{codes:?}");
        assert!(codes.contains("invalid_unix_socket_group"), "{codes:?}");

        // 2. unix_socket_group without unix_socket fails closed.
        let p_no_sock = base.join("no-sock.toml");
        std::fs::write(
            &p_no_sock,
            format!(
                r#"
machine = "node-1"
[server]
unix_socket_group = "{g1}"
[storage]
data_dir = "{}"
"#,
                base.join("data-nosock").display(),
            ),
        )
        .unwrap();
        let rep = check_config_file(&p_no_sock);
        assert!(!rep.ok);
        assert!(
            rep.diagnostics
                .iter()
                .any(|d| d.code == "unix_socket_group_without_socket"),
            "{:?}",
            rep.diagnostics
        );

        // 3. unix_socket_group == storage.reader_group MUST fail closed.
        let p_same = base.join("same-group.toml");
        std::fs::write(
            &p_same,
            format!(
                r#"
machine = "node-1"
[server]
unix_socket = "{}"
unix_socket_group = "{g1}"
[storage]
data_dir = "{}"
reader_group = "{g1}"
"#,
                base.join("run-same/otlp.sock").display(),
                base.join("data-same").display(),
            ),
        )
        .unwrap();
        let rep = check_config_file(&p_same);
        assert!(!rep.ok);
        assert!(
            rep.diagnostics
                .iter()
                .any(|d| d.code == "socket_group_matches_reader_group"),
            "{:?}",
            rep.diagnostics
        );

        // 4. Unsafe existing world-accessible (0755) data_dir and socket parent fail closed.
        let unsafe_data = base.join("unsafe-data");
        std::fs::create_dir(&unsafe_data).unwrap();
        std::fs::set_permissions(&unsafe_data, std::fs::Permissions::from_mode(0o755)).unwrap();
        let unsafe_run = base.join("unsafe-run");
        std::fs::create_dir(&unsafe_run).unwrap();
        std::fs::set_permissions(&unsafe_run, std::fs::Permissions::from_mode(0o755)).unwrap();
        let p_unsafe_data = base.join("unsafe-data.toml");
        std::fs::write(
            &p_unsafe_data,
            format!(
                r#"
machine = "node-1"
[storage]
data_dir = "{}"
reader_group = "{g1}"
"#,
                unsafe_data.display(),
            ),
        )
        .unwrap();
        let rep = check_config_file(&p_unsafe_data);
        assert!(
            !rep.ok,
            "world-accessible data_dir must fail reader_group preflight"
        );

        let p_unsafe_sock = base.join("unsafe-sock.toml");
        std::fs::write(
            &p_unsafe_sock,
            format!(
                r#"
machine = "node-1"
[server]
unix_socket = "{}"
unix_socket_group = "{g1}"
[storage]
data_dir = "{}"
"#,
                unsafe_run.join("otlp.sock").display(),
                base.join("safe-data-priv").display(),
            ),
        )
        .unwrap();
        let rep = check_config_file(&p_unsafe_sock);
        assert!(
            !rep.ok,
            "world-accessible socket parent must fail unix_socket_group preflight"
        );

        // 5. Valid assignable reader_group passes preflight (for new or properly provisioned 0750 data_dir),
        //    while an unprovisioned existing 0700 data_dir fails closed (#9).
        let unprov_data = base.join("unprovisioned-data");
        std::fs::create_dir(&unprov_data).unwrap();
        std::fs::set_permissions(&unprov_data, std::fs::Permissions::from_mode(0o700)).unwrap();
        let p_unprov = base.join("unprov-reader.toml");
        std::fs::write(
            &p_unprov,
            format!(
                r#"
machine = "node-1"
[storage]
data_dir = "{}"
reader_group = "{g1}"
"#,
                unprov_data.display(),
            ),
        )
        .unwrap();
        let rep_unprov = check_config_file(&p_unprov);
        assert!(
            !rep_unprov.ok,
            "unprovisioned existing 0700 data_dir must fail closed when reader_group is enabled"
        );

        let good_data = base.join("good-data");
        let p_good_reader = base.join("good-reader.toml");
        std::fs::write(
            &p_good_reader,
            format!(
                r#"
machine = "node-1"
[storage]
data_dir = "{}"
reader_group = "{g1}"
"#,
                good_data.display(),
            ),
        )
        .unwrap();
        let rep = check_config_file(&p_good_reader);
        assert!(rep.ok, "unexpected preflight errors: {:?}", rep.diagnostics);

        // 6. Distinct assignable reader_group + unix_socket_group pass preflight when >= 2 groups exist.
        if let Some(g2) = groups.get(1) {
            let good_run = base.join("good-run");
            let p_distinct = base.join("good-distinct.toml");
            std::fs::write(
                &p_distinct,
                format!(
                    r#"
machine = "node-1"
[server]
unix_socket = "{}"
unix_socket_group = "{g2}"
[storage]
data_dir = "{}"
reader_group = "{g1}"
"#,
                    good_run.join("otlp.sock").display(),
                    good_data.display(),
                ),
            )
            .unwrap();
            let rep = check_config_file(&p_distinct);
            assert!(
                rep.ok,
                "distinct assignable groups must pass preflight: {:?}",
                rep.diagnostics
            );
        }

        let _ = std::fs::remove_dir_all(&base);
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn delegated_config_rejects_secret_files_inside_delegated_trees() {
        use std::os::unix::fs::PermissionsExt;

        let groups = assignable_group_names();
        assert!(!groups.is_empty());
        let g1 = &groups[0];

        let base = std::env::temp_dir().join(format!("vela-secret-overlap-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&base);
        std::fs::create_dir_all(&base).unwrap();
        std::fs::set_permissions(&base, std::fs::Permissions::from_mode(0o700)).unwrap();

        let g1_gid = vela_fs::fs_security::resolve_assignable_group(g1).unwrap();
        let data_dir = base.join("data");
        vela_fs::fs_security::ensure_dir_with_access(
            &data_dir,
            vela_fs::EvidenceAccess::ReaderGroup(g1_gid),
        )
        .unwrap();

        // Place a webhook signing secret inside data_dir with 0640 + reader_group gid (#8).
        let secret_inside = data_dir.join("webhook.secret");
        vela_fs::fs_security::atomic_write_evidence(
            &secret_inside,
            b"top-secret-signing-key\n",
            vela_fs::EvidenceAccess::ReaderGroup(g1_gid),
        )
        .unwrap();

        let cfg_path = base.join("secret-in-data.toml");
        std::fs::write(
            &cfg_path,
            format!(
                r#"
machine = "node-1"
[storage]
data_dir = "{}"
reader_group = "{g1}"
[[remote.webhook]]
name = "alerts"
url = "https://example.com/hook"
signing_secret_file = "{}"
"#,
                data_dir.display(),
                secret_inside.display(),
            ),
        )
        .unwrap();
        let rep = check_config_file(&cfg_path);
        assert!(
            !rep.ok,
            "secret inside delegated data_dir must fail preflight"
        );
        assert!(
            rep.diagnostics
                .iter()
                .any(|d| d.code == "secret_inside_delegated_tree"),
            "expected secret_inside_delegated_tree, got {:?}",
            rep.diagnostics
        );

        // Runtime validation must also reject overlapping secret paths before startup widens anything.
        let parsed: VelaConfig =
            toml::from_str(&std::fs::read_to_string(&cfg_path).unwrap()).unwrap();
        assert!(parsed.validate_secret_isolation().is_err());

        // Also reject OTLP bearer_token_file placed inside a delegated unix socket parent directory.
        let sock_dir = base.join("run");
        let token_in_sock = sock_dir.join("otlp.token");
        std::fs::create_dir(&sock_dir).unwrap();
        std::fs::set_permissions(&sock_dir, std::fs::Permissions::from_mode(0o750)).unwrap();
        std::fs::write(&token_in_sock, "bearer-token-value\n").unwrap();
        std::fs::set_permissions(&token_in_sock, std::fs::Permissions::from_mode(0o600)).unwrap();
        let cfg_sock_path = base.join("token-in-sock.toml");
        std::fs::write(
            &cfg_sock_path,
            format!(
                r#"
machine = "node-1"
[server]
unix_socket = "{}"
unix_socket_group = "{g1}"
[storage]
data_dir = "{}"
[[remote.otlp]]
name = "ship"
signal = "logs"
endpoint = "https://example.com/v1/logs"
bearer_token_file = "{}"
"#,
                sock_dir.join("otlp.sock").display(),
                base.join("priv-data").display(),
                token_in_sock.display(),
            ),
        )
        .unwrap();
        let rep_sock = check_config_file(&cfg_sock_path);
        assert!(!rep_sock.ok);
        assert!(
            rep_sock
                .diagnostics
                .iter()
                .any(|d| d.code == "secret_inside_delegated_tree"),
            "expected secret_inside_delegated_tree for delegated socket dir, got {:?}",
            rep_sock.diagnostics
        );

        let _ = std::fs::remove_dir_all(&base);
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn delegated_config_rejects_symlink_dotdot_and_unverifiable_secret_paths() {
        use std::os::unix::fs::PermissionsExt;

        let groups = assignable_group_names();
        assert!(!groups.is_empty());
        let g1 = &groups[0];
        let g1_gid = vela_fs::fs_security::resolve_assignable_group(g1).unwrap();

        let base =
            std::env::temp_dir().join(format!("vela-secret-symlink-dotdot-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&base);
        std::fs::create_dir_all(&base).unwrap();
        std::fs::set_permissions(&base, std::fs::Permissions::from_mode(0o700)).unwrap();

        let data_dir = base.join("data");
        let data_sub = data_dir.join("sub");
        vela_fs::fs_security::ensure_dir_with_access(
            &data_sub,
            vela_fs::EvidenceAccess::ReaderGroup(g1_gid),
        )
        .unwrap();
        let secret_real = data_dir.join("secret.key");
        std::fs::write(&secret_real, "super-secret\n").unwrap();
        std::fs::set_permissions(&secret_real, std::fs::Permissions::from_mode(0o600)).unwrap();

        let cfg_dir = base.join("config");
        std::fs::create_dir_all(&cfg_dir).unwrap();
        let link = cfg_dir.join("link");
        std::os::unix::fs::symlink(&data_sub, &link).unwrap();

        // 1. `/config/link/../secret.key` (`link -> /data/sub`) truly lives inside `data_dir`
        //    and MUST fail closed at both preflight and runtime (#2 / #8).
        let tricky = link.join("..").join("secret.key");
        let cfg_path = base.join("tricky.toml");
        std::fs::write(
            &cfg_path,
            format!(
                r#"
machine = "node-1"
[storage]
data_dir = "{}"
reader_group = "{g1}"
[[remote.webhook]]
name = "alerts"
url = "https://example.com/hook"
signing_secret_file = "{}"
"#,
                data_dir.display(),
                tricky.display(),
            ),
        )
        .unwrap();
        let rep = check_config_file(&cfg_path);
        assert!(!rep.ok);
        assert!(
            rep.diagnostics
                .iter()
                .any(|d| d.code == "secret_inside_delegated_tree"),
            "symlink+.. secret path into data_dir must fail preflight: {:?}",
            rep.diagnostics
        );
        let parsed: VelaConfig =
            toml::from_str(&std::fs::read_to_string(&cfg_path).unwrap()).unwrap();
        assert!(parsed.validate_secret_isolation().is_err());

        // 2. Unverifiable `..` after a missing component must also fail closed (#2 / #8).
        let missing_dotdot = cfg_dir.join("missing").join("..").join("secret.key");
        let mut parsed2 = parsed;
        parsed2.remote.webhook[0].signing_secret_file = missing_dotdot;
        assert!(parsed2.validate_secret_isolation().is_err());

        let _ = std::fs::remove_dir_all(&base);
    }

    #[cfg(all(unix, not(target_os = "linux")))]
    #[test]
    fn non_linux_unix_preflight_rejects_delegated_groups() {
        let base = std::env::temp_dir().join(format!("vela-nonlinux-cfg-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&base);
        std::fs::create_dir_all(&base).unwrap();
        let p = base.join("delegated.toml");
        std::fs::write(
            &p,
            format!(
                r#"
machine = "node-1"
[server]
unix_socket = "{}"
unix_socket_group = "wheel"
[storage]
data_dir = "{}"
reader_group = "staff"
"#,
                base.join("run/otlp.sock").display(),
                base.join("data").display(),
            ),
        )
        .unwrap();
        let rep = check_config_file(&p);
        assert!(!rep.ok);
        assert!(
            rep.diagnostics
                .iter()
                .any(|d| d.code == "acl_verification_unsupported"),
            "expected acl_verification_unsupported on non-Linux Unix, got {:?}",
            rep.diagnostics
        );
        let _ = std::fs::remove_dir_all(&base);
    }
}

#[test]
fn diagnostic_and_red_preflight() {
    let validate = |settings: &str| {
        let mut cfg: VelaConfig =
            toml::from_str(&format!("machine='example'\n[signals.traces]\n{settings}")).unwrap();
        cfg.storage.data_dir = std::env::temp_dir().join("vela-trace-config");
        let mut report = ConfigCheckReport {
            path: String::new(),
            ok: true,
            diagnostics: vec![],
        };
        validate_config(&cfg, &mut report);
        report.ok
    };
    assert!(validate(""));
    assert!(validate(
        "mode='errors_slow'\nkeep_if='true'\nslow_threshold_by_kind.server=20\nred_metrics.enabled=true"
    ));
    for invalid in [
        "red_metrics.enabled=true",
        "mode='full'\nred_metrics.enabled=true\n[signals.metrics]\nenabled=false",
        "red_metrics.max_series_per_service=31",
        "red_metrics.max_memory_bytes='5 MiB'",
        "red_metrics.flush_interval='0s'",
        "keep_if='missing()'",
        "pending_ancestor_max_entries=80000",
        "pending_ancestor_ttl='0ms'",
        "diagnostic_max_bytes='17 KiB'",
        "slow_threshold_by_kind.invalid=1",
    ] {
        assert!(!validate(invalid), "{invalid}");
    }
}

#[test]
fn red_release_is_opt_in() {
    assert!(!RedMetricsConfig::default().include_release);
    assert!(
        toml::from_str::<RedMetricsConfig>("include_release = true")
            .unwrap()
            .include_release
    );
}
