//! Strict `vela.toml` configuration model and `vela config check` preflight validator.

use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashSet};
use std::net::IpAddr;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use vela_core::{AlertSeverity, MAX_WEBHOOK_PAYLOAD_BYTES};
use vela_fs::Policy;

const DEFAULT_HTTP_LISTEN: &str = "127.0.0.1:4318";
pub const DEFAULT_QUERY_MAX_CONCURRENT: usize = 4;
pub const MAX_QUERY_MAX_CONCURRENT: usize = 64;
static PROBE_SEQ: AtomicU64 = AtomicU64::new(0);

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct VelaConfig {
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
    pub streams: Vec<StreamOverrideConfig>,
    #[serde(default)]
    pub remote: RemoteConfig,
}

impl VelaConfig {
    /// Build and validate the runtime `vela_fs::Policy` for log streams using global defaults.
    pub fn logs_policy(&self) -> Result<Policy, String> {
        self.logs_policy_for_override(None)
    }

    /// Build and validate the runtime `vela_fs::Policy` for a log stream with an optional override.
    pub fn logs_policy_for_override(
        &self,
        ov: Option<&StreamOverrideConfig>,
    ) -> Result<Policy, String> {
        let retain_raw = ov
            .and_then(|o| o.max_age.as_deref())
            .unwrap_or(&self.signals.logs.max_age);
        let retain_ms = parse_zeroable_duration_ms(retain_raw)?;
        if retain_ms > 0 && retain_ms < 60_000 {
            return Err(format!(
                "max_age `{retain_raw}` ({retain_ms} ms) must be 0 (unlimited) or >= 60s"
            ));
        }
        let rotate_ms = parse_duration_ms(&self.signals.logs.rotate_interval)?;
        let max_bytes = parse_byte_size(
            ov.and_then(|o| o.max_bytes.as_deref())
                .unwrap_or(&self.signals.logs.max_bytes_per_stream),
        )?;
        let segment_bytes = parse_byte_size(&self.signals.logs.segment_bytes)?;
        let sync_interval_ms = parse_zeroable_duration_ms(
            ov.and_then(|o| o.sync_interval.as_deref())
                .unwrap_or(&self.signals.logs.sync_interval),
        )?;
        let seal_idle_raw = ov
            .and_then(|o| o.seal_idle.as_deref())
            .unwrap_or(&self.signals.logs.seal_idle);
        let seal_idle_ms = parse_zeroable_duration_ms(seal_idle_raw)?;
        if seal_idle_ms > 0 && seal_idle_ms < 1_000 {
            return Err(format!(
                "seal_idle `{seal_idle_raw}` ({seal_idle_ms} ms) must be 0s or >= 1s"
            ));
        }
        let policy = Policy {
            retain_seconds: retain_ms / 1000,
            max_bytes,
            segment_bytes,
            rotate_seconds: rotate_ms / 1000,
            seal_idle_seconds: seal_idle_ms / 1000,
            sync_interval_ms,
            ..Policy::default()
        };
        policy.validate().map_err(|e| e.to_string())?;
        Ok(policy)
    }

    /// Build and validate the runtime `vela_fs::Policy` for trace streams using global defaults.
    pub fn traces_policy(&self) -> Result<Policy, String> {
        self.traces_policy_for_override(None)
    }

    /// Build and validate the runtime `vela_fs::Policy` for a trace stream with an optional override.
    pub fn traces_policy_for_override(
        &self,
        ov: Option<&StreamOverrideConfig>,
    ) -> Result<Policy, String> {
        let retain_raw = ov
            .and_then(|o| o.max_age.as_deref())
            .unwrap_or(&self.signals.traces.max_age);
        let retain_ms = parse_zeroable_duration_ms(retain_raw)?;
        if retain_ms > 0 && retain_ms < 60_000 {
            return Err(format!(
                "max_age `{retain_raw}` ({retain_ms} ms) must be 0 (unlimited) or >= 60s"
            ));
        }
        let max_bytes = parse_byte_size(
            ov.and_then(|o| o.max_bytes.as_deref())
                .unwrap_or(&self.signals.traces.max_bytes_per_stream),
        )?;
        let sync_interval_ms = parse_zeroable_duration_ms(
            ov.and_then(|o| o.sync_interval.as_deref())
                .unwrap_or(&self.signals.traces.sync_interval),
        )?;
        let seal_idle_raw = ov
            .and_then(|o| o.seal_idle.as_deref())
            .unwrap_or(&self.signals.traces.seal_idle);
        let seal_idle_ms = parse_zeroable_duration_ms(seal_idle_raw)?;
        if seal_idle_ms > 0 && seal_idle_ms < 1_000 {
            return Err(format!(
                "seal_idle `{seal_idle_raw}` ({seal_idle_ms} ms) must be 0s or >= 1s"
            ));
        }
        let retain_seconds = retain_ms / 1000;
        let segment_bytes = (max_bytes / 4)
            .clamp(64 * 1024, 8 * 1024 * 1024)
            .min(max_bytes / 2);
        let rotate_seconds = if retain_seconds == 0 {
            3600
        } else {
            3600_u64.min(retain_seconds).max(1)
        };
        let policy = Policy {
            retain_seconds,
            max_bytes,
            segment_bytes,
            rotate_seconds,
            seal_idle_seconds: seal_idle_ms / 1000,
            sync_interval_ms,
            ..Policy::default()
        };
        policy.validate().map_err(|e| e.to_string())?;
        Ok(policy)
    }

    /// Find the highest-precedence `[[streams]]` override matching `(canonical_service, signal)`.
    ///
    /// Precedence: exact service match > longest literal prefix glob > signal-specific over
    /// signal-omitted for identical selectors.
    #[must_use]
    pub fn matching_stream_override(
        &self,
        canonical_service: &str,
        signal: StreamSignal,
    ) -> Option<&StreamOverrideConfig> {
        let mut best: Option<((bool, usize, bool), &StreamOverrideConfig)> = None;
        for entry in &self.streams {
            if entry.signal.is_some_and(|s| s != signal) {
                continue;
            }
            let Ok(sel) = ServiceSelector::parse(&entry.service) else {
                continue;
            };
            if !sel.matches(canonical_service) {
                continue;
            }
            let (is_exact, prefix_len) = sel.precedence();
            let key = (is_exact, prefix_len, entry.signal.is_some());
            if best.as_ref().is_none_or(|(best_key, _)| key > *best_key) {
                best = Some((key, entry));
            }
        }
        best.map(|(_, entry)| entry)
    }

    /// Resolve effective log `Policy` for a canonical `service.name`.
    pub fn logs_policy_for_service(&self, canonical_service: &str) -> Result<Policy, String> {
        self.logs_policy_for_override(
            self.matching_stream_override(canonical_service, StreamSignal::Logs),
        )
    }

    /// Resolve effective trace `Policy` for a canonical `service.name`.
    pub fn traces_policy_for_service(&self, canonical_service: &str) -> Result<Policy, String> {
        self.traces_policy_for_override(
            self.matching_stream_override(canonical_service, StreamSignal::Traces),
        )
    }

    /// Resolve effective metrics `sync_interval` in milliseconds (default `1000`, `0` = strict per-batch).
    pub fn metrics_sync_interval_ms(&self, canonical_service: Option<&str>) -> Result<u64, String> {
        let ov = canonical_service
            .and_then(|svc| self.matching_stream_override(svc, StreamSignal::Metrics));
        let raw = ov
            .and_then(|o| o.sync_interval.as_deref())
            .unwrap_or_else(|| self.signals.metrics.effective_sync_interval());
        parse_zeroable_duration_ms(raw)
    }

    /// Resolve effective trace retention mode and optional per-stream slow threshold override
    /// for a canonical `service.name`.
    #[must_use]
    pub fn trace_settings_for_service(&self, canonical_service: &str) -> EffectiveTraceSettings {
        let ov = self.matching_stream_override(canonical_service, StreamSignal::Traces);
        let mode = ov
            .and_then(|o| o.traces.as_ref())
            .and_then(|t| t.mode)
            .unwrap_or(self.signals.traces.mode);
        let slow_threshold_ms = ov
            .and_then(|o| o.traces.as_ref())
            .and_then(|t| t.slow_threshold_ms);
        EffectiveTraceSettings {
            mode,
            slow_threshold_ms,
        }
    }

    /// Return `true` if global `signals.traces.mode` or any `[[streams]]` override enables traces.
    #[must_use]
    pub fn any_traces_enabled(&self) -> bool {
        self.signals.traces.mode != TraceMode::Off
            || self.streams.iter().any(|s| {
                matches!(s.signal, None | Some(StreamSignal::Traces))
                    && s.traces
                        .as_ref()
                        .and_then(|t| t.mode)
                        .is_some_and(|m| m != TraceMode::Off)
            })
    }

    /// Return `true` if global `signals.traces.mode` or any `[[streams]]` override uses `errors_slow`.
    #[must_use]
    pub fn any_traces_errors_slow(&self) -> bool {
        self.signals.traces.mode == TraceMode::ErrorsSlow
            || self.streams.iter().any(|s| {
                matches!(s.signal, None | Some(StreamSignal::Traces))
                    && s.traces.as_ref().and_then(|t| t.mode) == Some(TraceMode::ErrorsSlow)
            })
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
        self.remote
            .webhook
            .iter()
            .enumerate()
            .map(|(idx, sink)| {
                (
                    format!("remote.webhook[{idx}].signing_secret_file"),
                    sink.signing_secret_file.clone(),
                )
            })
            .collect()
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
        if self.server.query_socket_group.is_some()
            && let Some(sock_parent) = self
                .server
                .query_socket
                .as_deref()
                .and_then(Path::parent)
                .filter(|p| !p.as_os_str().is_empty())
        {
            for (field, secret) in &secrets {
                match vela_fs::fs_security::path_overlaps_tree(secret, sock_parent) {
                    Ok(false) => {}
                    Ok(true) => {
                        return Err(format!(
                            "{field} `{}` must not be placed inside delegated query socket directory `{}` when server.query_socket_group is enabled",
                            secret.display(),
                            sock_parent.display()
                        ));
                    }
                    Err(err) => {
                        return Err(format!(
                            "{field} `{}` cannot be verified outside delegated query socket directory `{}`: {err}",
                            secret.display(),
                            sock_parent.display()
                        ));
                    }
                }
            }
        }
        Ok(())
    }

    /// Resolve and validate `server.query_socket_group`, requiring `server.query_socket`.
    pub fn resolve_query_socket_group(&self) -> Result<Option<u32>, String> {
        let Some(group) = self.server.query_socket_group.as_deref() else {
            return Ok(None);
        };
        if self.server.query_socket.is_none() {
            return Err(
                "server.query_socket_group requires server.query_socket to be configured".into(),
            );
        }
        let gid = vela_fs::fs_security::resolve_assignable_group(group)
            .map_err(|e| format!("server.query_socket_group `{group}`: {e}"))?;
        Ok(Some(gid))
    }

    /// Validate `server.query_socket` settings (`query_max_concurrent`, collision with
    /// `server.unix_socket`, and `query_socket_group`).
    pub fn validate_query_socket_settings(&self) -> Result<(), String> {
        if let Some(n) = self.server.query_max_concurrent
            && !(1..=MAX_QUERY_MAX_CONCURRENT).contains(&n)
        {
            return Err(format!(
                "server.query_max_concurrent must be between 1 and {MAX_QUERY_MAX_CONCURRENT}"
            ));
        }
        if let Some(qs) = &self.server.query_socket {
            if qs.as_os_str().is_empty() {
                return Err("server.query_socket must not be empty".into());
            }
            if let Some(us) = &self.server.unix_socket
                && !us.as_os_str().is_empty()
                && unix_socket_paths_collide(qs, us)
            {
                return Err("server.query_socket must be distinct from server.unix_socket".into());
            }
        }
        let _ = self.resolve_query_socket_group()?;
        Ok(())
    }

    /// Build the default single-owner local `ExecPolicy` bound to `storage.data_dir`
    /// and `machine` when `server.query_policy` is omitted.
    #[must_use]
    pub fn default_query_policy(&self) -> vela_query::exec::ExecPolicy {
        vela_query::exec::ExecPolicy {
            version: 1,
            node: self.machine.clone(),
            data_dir: Some(self.storage.data_dir.clone()),
            sources: None,
            jobs: None,
            max_window_ms: 365 * 86_400_000,
            max_bytes: vela_core::protocol::HARD_MAX_RESULT_BYTES,
            max_rows: 10_000,
            max_groups: 4_096,
            allowed_ops: None,
            force_redact: true,
            allow_command_source: false,
        }
    }

    /// Load and validate `server.query_policy` when configured, or return
    /// [`Self::default_query_policy`].
    pub fn resolve_query_policy(&self) -> Result<vela_query::exec::ExecPolicy, String> {
        match &self.server.query_policy {
            None => Ok(self.default_query_policy()),
            Some(path) => {
                if path.as_os_str().is_empty() {
                    return Err("server.query_policy must not be empty".into());
                }
                let mut policy = vela_query::exec::ExecPolicy::load_file(path)
                    .map_err(|e| format!("server.query_policy `{}`: {e}", path.display()))?;
                if policy.data_dir.is_none() {
                    policy.data_dir = Some(self.storage.data_dir.clone());
                }
                Ok(policy)
            }
        }
    }

    /// Compute limits passed to in-process `query_socket` execution so local
    /// queries run at interactive/full speed without constrained 25% throttling.
    #[must_use]
    pub fn query_socket_compute_limits(&self) -> vela_compute::Limits {
        vela_compute::Limits {
            profile: Some("interactive".into()),
            max_threads: self.limits.max_threads.or(self.compute.limits.max_threads),
            max_memory_bytes: self.compute.limits.max_memory_bytes.clone(),
            ..Default::default()
        }
    }
}

/// A validated `VelaConfig` paired with secret file contents and optional validated
/// `query_policy` read during the same load.
///
/// Passing `LoadedConfig` directly to runtime avoids TOCTOU drift between preflight
/// validation and daemon startup.
#[derive(Debug, Clone)]
pub struct LoadedConfig {
    pub config: VelaConfig,
    pub webhook_secrets: BTreeMap<String, String>,
    pub query_policy: Option<vela_query::exec::ExecPolicy>,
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
    /// Optional local Unix domain socket serving read-only `QueryV1` -> `ResultV1` queries.
    /// Does not replace the OTLP ingest listener requirement (`http_listen` / `unix_socket`).
    #[serde(default)]
    pub query_socket: Option<PathBuf>,
    /// Optional local group granted `0660` connect access to `query_socket`. Defaults to private `0600`.
    #[serde(default)]
    pub query_socket_group: Option<String>,
    /// Optional path to a read-only `ExecPolicy` TOML file enforced on `query_socket`.
    #[serde(default)]
    pub query_policy: Option<PathBuf>,
    /// Maximum concurrent in-process queries served on `query_socket` (default 4, range 1..=64).
    #[serde(default)]
    pub query_max_concurrent: Option<usize>,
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
            query_socket: None,
            query_socket_group: None,
            query_policy: None,
            query_max_concurrent: None,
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

    #[must_use]
    pub fn effective_query_max_concurrent(&self) -> usize {
        self.query_max_concurrent
            .unwrap_or(DEFAULT_QUERY_MAX_CONCURRENT)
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
            reader_group: None,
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
    #[serde(default = "default_sync_interval")]
    pub sync_interval: String,
    #[serde(default = "default_seal_idle")]
    pub seal_idle: String,
}

impl Default for LogsSignalConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            max_age: default_logs_max_age(),
            max_bytes_per_stream: default_logs_max_bytes(),
            segment_bytes: default_segment_bytes(),
            rotate_interval: default_rotate_interval(),
            sync_interval: default_sync_interval(),
            seal_idle: default_seal_idle(),
        }
    }
}

/// Signal discriminator for `[[streams]]` overrides.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum StreamSignal {
    Logs,
    Traces,
    Metrics,
}

/// Per-stream trace retention overrides inside `[[streams]]`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StreamTracesOverride {
    #[serde(default)]
    pub mode: Option<TraceMode>,
    #[serde(default)]
    pub slow_threshold_ms: Option<u64>,
}

/// Per-stream policy override inheriting omitted fields from global defaults (`req-b20026`, `req-b20028`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StreamOverrideConfig {
    pub service: String,
    #[serde(default)]
    pub signal: Option<StreamSignal>,
    #[serde(default)]
    pub max_age: Option<String>,
    #[serde(default)]
    pub max_bytes: Option<String>,
    #[serde(default)]
    pub sync_interval: Option<String>,
    #[serde(default)]
    pub seal_idle: Option<String>,
    #[serde(default)]
    pub traces: Option<StreamTracesOverride>,
}

/// Effective trace retention settings resolved for a single canonical `service.name`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EffectiveTraceSettings {
    pub mode: TraceMode,
    /// `Some(ms)` when a matching `[[streams]]` entry explicitly overrides `slow_threshold_ms`.
    pub slow_threshold_ms: Option<u64>,
}

/// Parsed canonical `service.name` selector for `[[streams]]`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ServiceSelector {
    Exact(String),
    Prefix(String),
}

impl ServiceSelector {
    pub fn parse(raw: &str) -> Result<Self, String> {
        if raw.is_empty() || raw.trim() != raw {
            return Err(
                "service selector must be non-empty without leading or trailing whitespace".into(),
            );
        }
        let stars = raw.bytes().filter(|&b| b == b'*').count();
        if stars == 0 {
            return Ok(Self::Exact(raw.to_owned()));
        }
        if stars == 1
            && let Some(prefix) = raw.strip_suffix('*')
            && !prefix.is_empty()
        {
            return Ok(Self::Prefix(prefix.to_owned()));
        }
        Err(
            "service selector must be an exact service name or a single trailing prefix glob `<prefix>*` with a non-empty prefix"
                .into(),
        )
    }

    #[must_use]
    pub fn matches(&self, canonical_service: &str) -> bool {
        match self {
            Self::Exact(exact) => canonical_service == exact,
            Self::Prefix(prefix) => canonical_service.starts_with(prefix.as_str()),
        }
    }

    #[must_use]
    pub fn precedence(&self) -> (bool, usize) {
        match self {
            Self::Exact(exact) => (true, exact.len()),
            Self::Prefix(prefix) => (false, prefix.len()),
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
    /// Grouped `fdatasync` cadence for binary metrics WAL2 (default `"1s"`; `"0s"` forces strict per-batch sync).
    #[serde(default)]
    pub sync_interval: Option<String>,
}

impl Default for MetricsSignalConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            max_age: default_metrics_max_age(),
            raw: vela_fs::raw::Limits::default(),
            max_bytes: default_metrics_max_bytes(),
            sync_interval: None,
        }
    }
}

impl MetricsSignalConfig {
    /// Effective global metrics sync interval string (defaults to `"1s"` when unset).
    #[must_use]
    pub fn effective_sync_interval(&self) -> &str {
        self.sync_interval.as_deref().unwrap_or("1s")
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
    pub(crate) fn validate_limits_with_any_traces(
        &self,
        metrics: bool,
        any_traces_enabled: bool,
    ) -> Result<(), String> {
        let red = &self.red_metrics;
        if red.enabled && (!metrics || !any_traces_enabled) {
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
    #[serde(default = "default_sync_interval")]
    pub sync_interval: String,
    #[serde(default = "default_seal_idle")]
    pub seal_idle: String,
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
            sync_interval: default_sync_interval(),
            seal_idle: default_seal_idle(),
        }
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RemoteConfig {
    #[serde(default)]
    pub webhook: Vec<WebhookRemoteConfig>,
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

/// Parse a duration string where bare `"0"` or `"0s"` / `"0ms"` means zero (e.g. age-unlimited
/// `max_age`, per-batch `sync_interval`, or disabled `seal_idle`).
pub fn parse_zeroable_duration_ms(raw: &str) -> Result<u64, String> {
    if raw.trim() == "0" {
        return Ok(0);
    }
    parse_duration_ms(raw)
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
    let (webhook_secrets, query_policy) = validate_config_and_load_secrets(&cfg, &mut report);
    if report.ok {
        Ok((
            LoadedConfig {
                config: cfg,
                webhook_secrets,
                query_policy,
            },
            report,
        ))
    } else {
        Err(report)
    }
}

/// Sections that 0.4 deleted together with off-host raw export.
const REMOVED_SECTIONS: [&str; 2] = ["hub", "relay"];
/// Local HTTP query, assertion, artifact and pin services removed in 0.4.
const REMOVED_SERVICE_SECTIONS: [&str; 6] = [
    "query_api",
    "assertions",
    "assertions_api",
    "artifacts",
    "artifacts_api",
    "pins_api",
];
/// Nested settings removed in 0.4, keyed by their parent table.
const REMOVED_NESTED_FIELDS: [(&str, &[&str]); 3] = [
    ("remote", &["otlp", "command"]),
    ("signals", &["assertions"]),
    ("storage", &["max_pin_ttl", "max_pinned_bytes"]),
];
const REMOVED_SERVICE_HINT: &str = "local HTTP query, assertion, artifact and pin services and the \
    `remote.otlp`/`remote.command` sinks were removed in 0.4: read with `vela mcp --stdio` or the \
    `vela` CLI, alert through `[[remote.webhook]]`, and delete this setting";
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
    for name in REMOVED_SERVICE_SECTIONS {
        if doc.contains_key(name) {
            report.error(
                name,
                "removed_section",
                format!("`[{name}]` was removed in 0.4"),
                Some(REMOVED_SERVICE_HINT),
            );
        }
    }
    for (table, keys) in REMOVED_NESTED_FIELDS {
        let Some(fields) = doc.get(table).and_then(toml::Value::as_table) else {
            continue;
        };
        for key in keys {
            if fields.contains_key(*key) {
                report.error(
                    format!("{table}.{key}"),
                    "removed_field",
                    format!("`{table}.{key}` was removed in 0.4"),
                    Some(REMOVED_SERVICE_HINT),
                );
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
) -> (
    BTreeMap<String, String>,
    Option<vela_query::exec::ExecPolicy>,
) {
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
        .validate_limits_with_any_traces(cfg.signals.metrics.enabled, cfg.any_traces_enabled())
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
            {
                report.error(
                    format!("compute.rules[{i}].actions"),
                    "RULE_ROUTE",
                    "choose a configured webhook accepting this severity",
                    None,
                );
            }
        }
        if matches!(r.input, vela_compute::Signal::Span) && !cfg.any_traces_enabled()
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
    if let Some(n) = cfg.server.query_max_concurrent
        && !(1..=MAX_QUERY_MAX_CONCURRENT).contains(&n)
    {
        report.error(
            "server.query_max_concurrent",
            "invalid_query_max_concurrent",
            format!("server.query_max_concurrent must be between 1 and {MAX_QUERY_MAX_CONCURRENT}"),
            Some("omit for the default (4) or choose a value in 1..=64"),
        );
    }
    let query_socket_group_gid = if cfg.server.query_socket_group.is_some() {
        if cfg.server.query_socket.is_none() {
            report.error(
                "server.query_socket_group",
                "query_socket_group_without_socket",
                "server.query_socket_group requires server.query_socket to be configured",
                Some(
                    "set `server.query_socket = \"/run/vela/query.sock\"` or remove `query_socket_group`",
                ),
            );
        }
        check_delegated_group(
            "server.query_socket_group",
            cfg.server.query_socket_group.as_deref(),
            "invalid_query_socket_group",
            "unassignable_query_socket_group",
            report,
        )
    } else {
        None
    };
    if let Some(qsock) = &cfg.server.query_socket {
        if qsock.as_os_str().is_empty() {
            report.error(
                "server.query_socket",
                "empty_query_socket",
                "server.query_socket must not be empty",
                Some("set `query_socket = \"/run/vela/query.sock\"` or omit it"),
            );
        } else {
            if let Some(usock) = &cfg.server.unix_socket
                && !usock.as_os_str().is_empty()
                && unix_socket_paths_collide(qsock, usock)
            {
                report.error(
                    "server.query_socket",
                    "query_socket_collides_with_unix_socket",
                    "server.query_socket must be distinct from server.unix_socket",
                    Some("use a separate socket path such as `/run/vela/query.sock`"),
                );
            }
            check_unix_socket_path("server.query_socket", qsock, query_socket_group_gid, report);
        }
    }
    let query_policy = if let Some(path) = &cfg.server.query_policy {
        if path.as_os_str().is_empty() {
            report.error(
                "server.query_policy",
                "empty_query_policy",
                "server.query_policy must not be empty",
                Some("specify a readable ExecPolicy TOML file or omit `query_policy`"),
            );
            None
        } else {
            match cfg.resolve_query_policy() {
                Ok(policy) => Some(policy),
                Err(err) => {
                    report.error(
                        "server.query_policy",
                        "invalid_query_policy",
                        err,
                        Some("verify the path is readable and conforms to ExecPolicy TOML"),
                    );
                    None
                }
            }
        }
    } else if cfg.server.query_socket.is_some() {
        Some(cfg.default_query_policy())
    } else {
        None
    };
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

    // Signal checks.
    let logs_age_ok = check_zeroable_min_duration_field(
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
    let logs_sync_ok = check_zeroable_min_duration_field(
        "signals.logs.sync_interval",
        &cfg.signals.logs.sync_interval,
        0,
        report,
    )
    .is_some();
    let logs_seal_ok = check_zeroable_min_duration_field(
        "signals.logs.seal_idle",
        &cfg.signals.logs.seal_idle,
        1_000,
        report,
    )
    .is_some();
    if logs_age_ok
        && logs_rot_ok
        && logs_sync_ok
        && logs_seal_ok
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
    if let Some(sync) = cfg.signals.metrics.sync_interval.as_deref() {
        check_zeroable_min_duration_field("signals.metrics.sync_interval", sync, 0, report);
    }
    let traces_age_ok = check_zeroable_min_duration_field(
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
    let traces_sync_ok = check_zeroable_min_duration_field(
        "signals.traces.sync_interval",
        &cfg.signals.traces.sync_interval,
        0,
        report,
    )
    .is_some();
    let traces_seal_ok = check_zeroable_min_duration_field(
        "signals.traces.seal_idle",
        &cfg.signals.traces.seal_idle,
        1_000,
        report,
    )
    .is_some();
    if traces_age_ok
        && traces_max_ok
        && traces_sync_ok
        && traces_seal_ok
        && let Err(err) = cfg.traces_policy()
    {
        report.error(
            "signals.traces",
            "invalid_trace_policy",
            format!("invalid trace retention policy: {err}"),
            Some("ensure traces.max_age is 0 or >= 60s and traces.max_bytes_per_stream >= 1 MiB"),
        );
    }

    // Per-stream override checks (`[[streams]]`).
    let mut seen_stream_selectors: HashSet<(String, Option<StreamSignal>)> = HashSet::new();
    for (idx, ov) in cfg.streams.iter().enumerate() {
        let prefix = format!("streams[{idx}]");
        if let Err(err) = ServiceSelector::parse(&ov.service) {
            report.error(
                format!("{prefix}.service"),
                "invalid_stream_selector",
                err,
                Some("use an exact canonical service.name or a trailing prefix glob such as \"agent-*\""),
            );
        } else if !seen_stream_selectors.insert((ov.service.clone(), ov.signal)) {
            report.error(
                format!("{prefix}.service"),
                "duplicate_stream_selector",
                format!(
                    "duplicate [[streams]] selector for service `{}`",
                    ov.service
                ),
                Some("remove duplicate (service, signal) override entries"),
            );
        }
        if ov.traces.is_some()
            && matches!(ov.signal, Some(StreamSignal::Logs | StreamSignal::Metrics))
        {
            report.error(
                format!("{prefix}.traces"),
                "invalid_stream_traces_signal",
                "traces overrides are only valid when signal is omitted or \"traces\"",
                Some("remove the traces sub-table or set signal = \"traces\""),
            );
        }
        if let Some(traces_ov) = &ov.traces
            && traces_ov.slow_threshold_ms == Some(0)
        {
            report.error(
                format!("{prefix}.traces.slow_threshold_ms"),
                "invalid_slow_threshold",
                "traces.slow_threshold_ms must be >= 1 ms",
                None,
            );
        }
        let mut fields_ok = true;
        if let Some(age) = &ov.max_age {
            fields_ok &= check_zeroable_min_duration_field(
                &format!("{prefix}.max_age"),
                age,
                60_000,
                report,
            )
            .is_some();
        }
        if let Some(bytes) = &ov.max_bytes {
            let parsed = check_size_field(
                &format!("{prefix}.max_bytes"),
                bytes,
                1024 * 1024,
                u64::MAX,
                report,
            );
            fields_ok &= parsed.is_some();
            if let (Some(g), Some(s)) = (global_max, parsed)
                && s > g
            {
                report.warning(
                    format!("{prefix}.max_bytes"),
                    "stream_cap_exceeds_global",
                    "per-stream cap exceeds storage.global_max_bytes; global cap will evict earlier",
                    None,
                );
            }
        }
        if let Some(sync) = &ov.sync_interval {
            fields_ok &= check_zeroable_min_duration_field(
                &format!("{prefix}.sync_interval"),
                sync,
                0,
                report,
            )
            .is_some();
        }
        if let Some(idle) = &ov.seal_idle {
            fields_ok &= check_zeroable_min_duration_field(
                &format!("{prefix}.seal_idle"),
                idle,
                1_000,
                report,
            )
            .is_some();
        }
        if fields_ok {
            if matches!(ov.signal, None | Some(StreamSignal::Logs))
                && logs_age_ok
                && logs_rot_ok
                && logs_sync_ok
                && logs_seal_ok
                && logs_max.is_some()
                && seg_bytes.is_some()
                && let Err(err) = cfg.logs_policy_for_override(Some(ov))
            {
                report.error(
                    prefix.clone(),
                    "invalid_stream_policy",
                    format!("invalid effective log policy: {err}"),
                    Some("ensure effective max_bytes >= 2 * segment_bytes and rotate_interval <= max_age"),
                );
            }
            if matches!(ov.signal, None | Some(StreamSignal::Traces))
                && traces_age_ok
                && traces_max_ok
                && traces_sync_ok
                && traces_seal_ok
                && let Err(err) = cfg.traces_policy_for_override(Some(ov))
            {
                report.error(
                    prefix,
                    "invalid_stream_policy",
                    format!("invalid effective trace policy: {err}"),
                    Some("ensure effective traces policy bounds are valid"),
                );
            }
        }
    }

    // Warn (do not fail) when a shortened effective max_age makes existing on-disk bytes
    // immediately eligible for reclamation.
    if !cfg.storage.data_dir.as_os_str().is_empty() {
        let resolved_data = resolve_against_cwd(&cfg.storage.data_dir);
        if vela_fs::fs_security::validate_dir_read_only(&resolved_data).is_ok_and(|exists| exists) {
            warn_shortened_max_age(cfg, &resolved_data, report);
        }
    }

    // Remote sink checks.
    let mut names = HashSet::new();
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

    if cfg.server.query_socket_group.is_some()
        && let Some(sock_parent) = cfg
            .server
            .query_socket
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
                            "secret file `{}` overlaps delegated query socket directory `{}`",
                            secret.display(),
                            sock_parent.display()
                        ),
                        Some(
                            "store credentials and tokens outside the delegated query socket directory",
                        ),
                    );
                }
                Err(err) => {
                    report.error(
                        field,
                        "secret_inside_delegated_tree",
                        format!(
                            "secret file `{}` cannot be verified outside delegated query socket directory `{}`: {err}",
                            secret.display(),
                            sock_parent.display()
                        ),
                        Some("use a real, directly resolvable private path outside the delegated query socket directory"),
                    );
                }
            }
        }
    }

    (webhook_secrets, query_policy)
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
            Some("every remote webhook sink must have a unique name"),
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

pub(crate) fn unix_socket_paths_collide(a: &Path, b: &Path) -> bool {
    let ra = resolve_against_cwd(a);
    let rb = resolve_against_cwd(b);
    if ra == rb {
        return true;
    }
    let norm = |p: &Path| -> PathBuf {
        if let Ok(c) = std::fs::canonicalize(p) {
            return c;
        }
        if let (Some(parent), Some(name)) = (p.parent(), p.file_name())
            && let Ok(cp) = std::fs::canonicalize(parent)
        {
            return cp.join(name);
        }
        p.to_path_buf()
    };
    norm(&ra) == norm(&rb)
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

fn check_zeroable_min_duration_field(
    field: &str,
    raw: &str,
    min_nonzero_ms: u64,
    report: &mut ConfigCheckReport,
) -> Option<u64> {
    match parse_zeroable_duration_ms(raw) {
        Ok(0) => Some(0),
        Ok(ms) if ms < min_nonzero_ms => {
            report.error(
                field,
                "duration_too_short",
                format!("duration `{raw}` ({ms} ms) must be 0 or >= {min_nonzero_ms} ms"),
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

fn warn_shortened_max_age(cfg: &VelaConfig, data_dir: &Path, report: &mut ConfigCheckReport) {
    let now_ms = vela_fs::now_epoch_ms();
    for (sig, subdir) in [
        (StreamSignal::Logs, "logs"),
        (StreamSignal::Traces, "traces"),
    ] {
        let root = data_dir.join(subdir);
        let Ok(entries) = std::fs::read_dir(&root) else {
            continue;
        };
        let mut dirs: Vec<(String, PathBuf)> = entries
            .flatten()
            .filter_map(|e| {
                let ft = e.file_type().ok()?;
                if !ft.is_dir() {
                    return None;
                }
                let name = e.file_name().to_str()?.to_owned();
                Some((name, e.path()))
            })
            .collect();
        dirs.sort_by(|a, b| a.0.cmp(&b.0));
        for (slug, stream_dir) in dirs {
            let pol_path = stream_dir.join(vela_fs::POLICY_FILE);
            let Ok(raw_pol) = vela_fs::fs_security::read_regular_file_bounded(&pol_path, 64 * 1024)
            else {
                continue;
            };
            let Ok(old_pol) = serde_json::from_slice::<Policy>(&raw_pol) else {
                continue;
            };
            let new_pol = match sig {
                StreamSignal::Logs => {
                    if slug == "_other" {
                        cfg.logs_policy()
                    } else {
                        cfg.logs_policy_for_service(&slug)
                    }
                }
                StreamSignal::Traces => {
                    if slug == "_other" {
                        cfg.traces_policy()
                    } else {
                        cfg.traces_policy_for_service(&slug)
                    }
                }
                StreamSignal::Metrics => continue,
            };
            let Ok(new_pol) = new_pol else {
                continue;
            };
            let shortened = new_pol.retain_seconds > 0
                && (old_pol.retain_seconds == 0 || new_pol.retain_seconds < old_pol.retain_seconds);
            if !shortened {
                continue;
            }
            let eligible = vela_fs::estimate_age_reclaimable_bytes(
                &stream_dir,
                new_pol.retain_seconds,
                now_ms,
            );
            if eligible > 0 {
                let prev_desc = if old_pol.retain_seconds == 0 {
                    "unlimited".to_owned()
                } else {
                    format!("{}s", old_pol.retain_seconds)
                };
                report.warning(
                    format!("storage.data_dir/{subdir}/{slug}"),
                    "shortened_max_age_reclamation",
                    format!(
                        "stream `{slug}` ({subdir}) shortened max_age from {prev_desc} to {}s; ~{eligible} bytes on disk are immediately eligible for reclamation",
                        new_pol.retain_seconds
                    ),
                    Some("increase max_age or archive older evidence before restarting vela serve"),
                );
            }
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
fn default_sync_interval() -> String {
    "250ms".into()
}
fn default_seal_idle() -> String {
    "60s".into()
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
            "max_age='30d'\nmax_bytes='1 GiB'\nsync_interval='1s'\n[signals.metrics.raw]\nblock_width_ms=7200000",
        );
        assert!(good.ok, "{good:?}");
        let strict = validate("sync_interval='0s'");
        assert!(strict.ok, "{strict:?}");
        let bad_sync = validate("sync_interval='not-a-duration'");
        assert!(!bad_sync.ok);
        // Verify default `"1s"` and per-stream `[[streams]]` `sync_interval` override resolution.
        let cfg: VelaConfig = toml::from_str(
            r#"
machine = "example"
[signals.metrics]
[[streams]]
service = "critical-*"
signal = "metrics"
sync_interval = "0s"
[[streams]]
service = "fast"
signal = "metrics"
sync_interval = "250ms"
"#,
        )
        .unwrap();
        assert_eq!(cfg.metrics_sync_interval_ms(None).unwrap(), 1_000);
        assert_eq!(cfg.metrics_sync_interval_ms(Some("other")).unwrap(), 1_000);
        assert_eq!(
            cfg.metrics_sync_interval_ms(Some("critical-pay")).unwrap(),
            0
        );
        assert_eq!(cfg.metrics_sync_interval_ms(Some("fast")).unwrap(), 250);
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

[[remote.webhook]]
name = "alerts"
url = "http://127.0.0.1.evil.com/hooks/vela"
signing_secret_file = "{}/missing.secret"
max_payload_bytes = 8192
"#,
                dir.display(),
                dir.display()
            ),
        )
        .unwrap();

        let report = check_config_file(&cfg_path);
        assert!(!report.ok);
        let codes: HashSet<&str> = report.diagnostics.iter().map(|d| d.code.as_str()).collect();
        assert!(codes.contains("invalid_log_policy"), "codes: {codes:?}");
        assert!(codes.contains("plaintext_remote_url"), "codes: {codes:?}");
        assert!(codes.contains("payload_cap_exceeded"), "codes: {codes:?}");

        // Removed sinks are rejected by name, and remain unknown to the strict schema.
        for (sink, body) in [
            (
                "otlp",
                "name = \"m\"\nendpoint = \"https://otlp.example/v1/logs\"\nsignal = \"logs\"\n",
            ),
            ("command", "name = \"c\"\nargv = [\"/bin/true\"]\n"),
        ] {
            let path = dir.join(format!("remote-{sink}.toml"));
            let raw = format!("machine = \"node-1\"\n[[remote.{sink}]]\n{body}");
            std::fs::write(&path, &raw).unwrap();
            let report = check_config_file(&path);
            assert!(!report.ok, "remote.{sink} must be rejected");
            assert!(
                report
                    .diagnostics
                    .iter()
                    .any(|d| d.code == "removed_field" && d.field == format!("remote.{sink}")),
                "{:?}",
                report.diagnostics
            );
            assert!(toml::from_str::<VelaConfig>(&raw).is_err());
        }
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

        // Removed local HTTP services and their nested settings fail with a migration
        // diagnostic and stay unknown to the strict schema.
        for (raw, field, code) in [
            (
                "[query_api]\nlisten = \"127.0.0.1:4320\"\n",
                "query_api",
                "removed_section",
            ),
            (
                "[pins_api]\nlisten = \"127.0.0.1:4321\"\n",
                "pins_api",
                "removed_section",
            ),
            (
                "[artifacts]\nenabled = true\n",
                "artifacts",
                "removed_section",
            ),
            (
                "[assertions]\nenabled = true\n",
                "assertions",
                "removed_section",
            ),
            (
                "[assertions_api]\nlisten = \"127.0.0.1:4322\"\n",
                "assertions_api",
                "removed_section",
            ),
            (
                "[artifacts_api]\nlisten = \"127.0.0.1:4323\"\n",
                "artifacts_api",
                "removed_section",
            ),
            (
                "[signals.assertions]\nenabled = true\n",
                "signals.assertions",
                "removed_field",
            ),
            (
                "[storage]\nmax_pin_ttl = \"30d\"\n",
                "storage.max_pin_ttl",
                "removed_field",
            ),
        ] {
            let path = dir.join("removed.toml");
            let raw = format!("machine = \"node-1\"\n{raw}");
            std::fs::write(&path, &raw).unwrap();
            let report = check_config_file(&path);
            assert!(!report.ok, "{field} must be rejected");
            assert!(
                report
                    .diagnostics
                    .iter()
                    .any(|d| d.code == code && d.field == field),
                "{field}: {:?}",
                report.diagnostics
            );
            assert!(toml::from_str::<VelaConfig>(&raw).is_err(), "{field}");
        }

        // Webhook sinks stay strictly validated: unknown keys, missing secrets, and
        // zero rate budgets all fail preflight.
        let secret = dir.join("hook.secret");
        std::fs::write(&secret, "s3cr3t\n").unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&secret, std::fs::Permissions::from_mode(0o600)).unwrap();
        }
        let webhook = |extra: &str| {
            let path = dir.join("webhook.toml");
            std::fs::write(
                &path,
                format!(
                    "machine = \"node-1\"\n[storage]\ndata_dir = \"{}\"\n[[remote.webhook]]\nname = \"alerts\"\nurl = \"https://hooks.example/vela\"\n{extra}",
                    dir.join("data").display()
                ),
            )
            .unwrap();
            check_config_file(&path)
        };
        let missing_secret = webhook("");
        assert!(!missing_secret.ok);
        assert_eq!(missing_secret.diagnostics[0].code, "invalid_toml");
        let unknown_key = webhook(&format!(
            "signing_secret_file = \"{}\"\nallow_metrics = [\"x\"]\n",
            secret.display()
        ));
        assert!(!unknown_key.ok);
        assert_eq!(unknown_key.diagnostics[0].code, "invalid_toml");
        let no_budget = webhook(&format!(
            "signing_secret_file = \"{}\"\nmax_events_per_hour = 0\n",
            secret.display()
        ));
        assert!(!no_budget.ok);
        assert!(
            no_budget
                .diagnostics
                .iter()
                .any(|d| d.code == "invalid_rate_budget"),
            "{:?}",
            no_budget.diagnostics
        );
        let valid = webhook(&format!("signing_secret_file = \"{}\"\n", secret.display()));
        assert!(valid.ok, "{:?}", valid.diagnostics);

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
[[remote.webhook]]
name = "hook-bad"
url = "http://user:topsecret99@example.com/hooks/vela?token=qssecret88"
signing_secret_file = "{}/missing.secret"
"#,
                dir.display(),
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
            "machine = \"node-1\"\n[[remote.webhook]]\nurl = \"https://u:toml_pw_secret@hooks.example/vela\" broken\n",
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

        // Also reject a webhook signing_secret_file placed inside a delegated unix socket parent directory.
        let sock_dir = base.join("run");
        let token_in_sock = sock_dir.join("hook.secret");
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
[[remote.webhook]]
name = "ship"
url = "https://example.com/hooks/vela"
signing_secret_file = "{}"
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

#[test]
fn streams_inheritance_precedence_and_preflight_validation() {
    let base = std::env::temp_dir().join(format!(
        "vela-cfg-streams-{}-{}",
        std::process::id(),
        PROBE_SEQ.fetch_add(1, Ordering::Relaxed)
    ));
    let _ = std::fs::remove_dir_all(&base);
    std::fs::create_dir_all(&base).unwrap();
    let validate = |body: &str| {
        let path = base.join("test.toml");
        std::fs::write(
            &path,
            format!(
                "machine = \"node-1\"\n[storage]\ndata_dir = \"{}\"\n{body}",
                base.join("data").display()
            ),
        )
        .unwrap();
        check_config_file(&path)
    };

    // Valid inheritance + precedence + unlimited max_age + per-batch sync + red_metrics via stream override.
    let ok_toml = r#"
[signals.logs]
max_age = "72h"
max_bytes_per_stream = "512 MiB"
sync_interval = "250ms"
seal_idle = "60s"

[signals.traces]
mode = "off"
max_age = "24h"
max_bytes_per_stream = "128 MiB"
sync_interval = "250ms"
seal_idle = "60s"
red_metrics.enabled = true

[[streams]]
service = "agent-*"
max_age = "0"
sync_interval = "0s"
seal_idle = "15s"
traces = { mode = "full" }

[[streams]]
service = "agent-*"
signal = "traces"
max_bytes = "256 MiB"
traces = { mode = "errors_slow", slow_threshold_ms = 250 }

[[streams]]
service = "agent-eval-*"
max_age = "30d"
traces = { mode = "summary" }

[[streams]]
service = "agent-eval-prod"
max_age = "0s"
seal_idle = "0s"
traces = { mode = "full" }
"#;
    let rep = validate(ok_toml);
    assert!(rep.ok, "unexpected errors: {:?}", rep.diagnostics);
    let cfg: VelaConfig = toml::from_str(&format!(
        "machine = \"node-1\"\n[storage]\ndata_dir = \"{}\"\n{ok_toml}",
        base.join("data").display()
    ))
    .unwrap();

    // Unmatched service inherits global defaults.
    let infra_logs = cfg.logs_policy_for_service("infra-api").unwrap();
    assert_eq!(infra_logs.retain_seconds, 72 * 3600);
    assert_eq!(infra_logs.sync_interval_ms, 250);
    assert_eq!(infra_logs.seal_idle_seconds, 60);
    assert_eq!(
        cfg.trace_settings_for_service("infra-api").mode,
        TraceMode::Off
    );

    // Prefix `agent-*` matches logs via signal-omitted rule, and traces via signal-specific rule.
    let agent_logs = cfg.logs_policy_for_service("agent-1").unwrap();
    assert_eq!(agent_logs.retain_seconds, 0);
    assert_eq!(agent_logs.sync_interval_ms, 0);
    assert_eq!(agent_logs.seal_idle_seconds, 15);
    assert_eq!(agent_logs.max_bytes, 512 * 1024 * 1024); // inherited from global

    let agent_traces_pol = cfg.traces_policy_for_service("agent-1").unwrap();
    assert_eq!(agent_traces_pol.max_bytes, 256 * 1024 * 1024);
    assert_eq!(agent_traces_pol.retain_seconds, 24 * 3600); // inherited from global
    let agent_trace_cfg = cfg.trace_settings_for_service("agent-1");
    assert_eq!(agent_trace_cfg.mode, TraceMode::ErrorsSlow);
    assert_eq!(agent_trace_cfg.slow_threshold_ms, Some(250));

    // Longer literal prefix `agent-eval-*` beats `agent-*`.
    let eval_logs = cfg.logs_policy_for_service("agent-eval-dev").unwrap();
    assert_eq!(eval_logs.retain_seconds, 30 * 86_400);
    assert_eq!(
        cfg.trace_settings_for_service("agent-eval-dev").mode,
        TraceMode::Summary
    );

    // Exact match `agent-eval-prod` beats `agent-eval-*`.
    let prod_logs = cfg.logs_policy_for_service("agent-eval-prod").unwrap();
    assert_eq!(prod_logs.retain_seconds, 0);
    assert_eq!(prod_logs.seal_idle_seconds, 0);
    assert_eq!(
        cfg.trace_settings_for_service("agent-eval-prod").mode,
        TraceMode::Full
    );

    // Reject malformed selectors.
    for bad_sel in ["", "*", "a*b", "a**", "*a", " lead"] {
        let r = validate(&format!("[[streams]]\nservice = \"{bad_sel}\"\n"));
        assert!(!r.ok, "selector `{bad_sel}` must fail");
        assert!(
            r.diagnostics
                .iter()
                .any(|d| d.code == "invalid_stream_selector"),
            "{bad_sel}: {:?}",
            r.diagnostics
        );
    }

    // Reject duplicate (service, signal) selectors.
    let dup = validate(
        "[[streams]]\nservice = \"agent-*\"\n[[streams]]\nservice = \"agent-*\"\nmax_age = \"0\"\n",
    );
    assert!(!dup.ok);
    assert!(
        dup.diagnostics
            .iter()
            .any(|d| d.code == "duplicate_stream_selector"),
        "{:?}",
        dup.diagnostics
    );

    // Reject traces override on logs or metrics signal.
    for sig in ["logs", "metrics"] {
        let r = validate(&format!(
            "[[streams]]\nservice = \"api\"\nsignal = \"{sig}\"\ntraces = {{ mode = \"full\" }}\n"
        ));
        assert!(!r.ok, "traces on signal={sig} must fail");
        assert!(
            r.diagnostics
                .iter()
                .any(|d| d.code == "invalid_stream_traces_signal"),
            "{:?}",
            r.diagnostics
        );
    }

    // Reject invalid slow_threshold_ms, seal_idle < 1s, max_age < 60s, max_bytes < 2*segment_bytes.
    for bad in [
        "[[streams]]\nservice = \"api\"\ntraces = { mode = \"errors_slow\", slow_threshold_ms = 0 }\n",
        "[[streams]]\nservice = \"api\"\nseal_idle = \"500ms\"\n",
        "[[streams]]\nservice = \"api\"\nmax_age = \"30s\"\n",
        "[[streams]]\nservice = \"api\"\nmax_bytes = \"10 MiB\"\n",
    ] {
        let r = validate(bad);
        assert!(!r.ok, "expected rejection for:\n{bad}");
    }

    // Reject red_metrics when signals.metrics.enabled = false even if stream enables traces.
    let red_no_metrics = validate(
        "[signals.metrics]\nenabled = false\n[signals.traces]\nmode = \"off\"\nred_metrics.enabled = true\n[[streams]]\nservice = \"agent-*\"\ntraces = { mode = \"full\" }\n",
    );
    assert!(!red_no_metrics.ok);
    assert!(
        red_no_metrics
            .diagnostics
            .iter()
            .any(|d| d.code == "invalid_trace_limits"),
        "{:?}",
        red_no_metrics.diagnostics
    );

    // Reject red_metrics when global traces is off and stream override also sets traces = off.
    let red_all_off = validate(
        "[signals.traces]\nmode = \"off\"\nred_metrics.enabled = true\n[[streams]]\nservice = \"agent-*\"\ntraces = { mode = \"off\" }\n",
    );
    assert!(!red_all_off.ok);
    assert!(
        red_all_off
            .diagnostics
            .iter()
            .any(|d| d.code == "invalid_trace_limits"),
        "{:?}",
        red_all_off.diagnostics
    );

    let _ = std::fs::remove_dir_all(&base);
}

#[test]
fn shortened_max_age_emits_preflight_warning_without_failing() {
    let base = std::env::temp_dir().join(format!(
        "vela-cfg-shorten-{}-{}",
        std::process::id(),
        PROBE_SEQ.fetch_add(1, Ordering::Relaxed)
    ));
    let _ = std::fs::remove_dir_all(&base);
    let data = base.join("data");
    let stream_dir = data.join("logs").join("agent-1");
    std::fs::create_dir_all(&stream_dir).unwrap();

    // Seed an on-disk stream with unlimited retain_seconds = 0 and a record from 48h ago.
    let old_pol = Policy {
        retain_seconds: 0,
        ..Policy::default()
    };
    let mut store = vela_fs::LogFsStore::open(&stream_dir, Some(old_pol)).unwrap();
    let old_ms = vela_fs::now_epoch_ms().saturating_sub(48 * 3_600_000);
    let rec = vela_core::LogRecord {
        time_unix_nano: Some(old_ms * 1_000_000),
        received_unix_nano: old_ms * 1_000_000,
        severity_number: Some(9),
        body: Some(serde_json::Value::String("historical agent log".into())),
        ..Default::default()
    };
    let def = std::sync::Arc::new(vela_core::Definition::service("agent-1"));
    store.write(&rec, Some(&def)).unwrap();
    store.rotate_now(vela_fs::now_epoch_ms()).unwrap();
    drop(store);

    // 1. Shortening from unlimited to 1h warns without failing preflight.
    let cfg_short = base.join("short.toml");
    std::fs::write(
        &cfg_short,
        format!(
            "machine = \"node-1\"\n[storage]\ndata_dir = \"{}\"\n[[streams]]\nservice = \"agent-*\"\nmax_age = \"1h\"\n",
            data.display()
        ),
    )
    .unwrap();
    let rep = check_config_file(&cfg_short);
    assert!(
        rep.ok,
        "warning must not fail preflight: {:?}",
        rep.diagnostics
    );
    assert!(
        rep.diagnostics.iter().any(|d| {
            d.severity == CheckSeverity::Warning
                && d.code == "shortened_max_age_reclamation"
                && d.message.contains("agent-1")
        }),
        "expected shortened_max_age_reclamation warning, got {:?}",
        rep.diagnostics
    );

    // 2. Keeping unlimited ("0") produces no reclamation warning.
    let cfg_keep = base.join("keep.toml");
    std::fs::write(
        &cfg_keep,
        format!(
            "machine = \"node-1\"\n[storage]\ndata_dir = \"{}\"\n[[streams]]\nservice = \"agent-*\"\nmax_age = \"0\"\n",
            data.display()
        ),
    )
    .unwrap();
    let rep_keep = check_config_file(&cfg_keep);
    assert!(rep_keep.ok, "{:?}", rep_keep.diagnostics);
    assert!(
        !rep_keep
            .diagnostics
            .iter()
            .any(|d| d.code == "shortened_max_age_reclamation"),
        "unexpected warning when keeping unlimited max_age: {:?}",
        rep_keep.diagnostics
    );

    let _ = std::fs::remove_dir_all(&base);
}

#[test]
fn query_socket_preflight_validation_checks() {
    let base = std::env::temp_dir().join(format!("vela-query-socket-cfg-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&base);
    let data = base.join("data");
    let sock_dir = base.join("run");
    std::fs::create_dir_all(&data).unwrap();
    std::fs::create_dir_all(&sock_dir).unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&base, std::fs::Permissions::from_mode(0o700)).unwrap();
        std::fs::set_permissions(&data, std::fs::Permissions::from_mode(0o700)).unwrap();
        std::fs::set_permissions(&sock_dir, std::fs::Permissions::from_mode(0o700)).unwrap();
    }

    let write_and_check = |name: &str, server_block: &str| {
        let p = base.join(name);
        std::fs::write(
            &p,
            format!(
                "machine = \"node-1\"\n[server]\n{server_block}\n[storage]\ndata_dir = \"{}\"\n",
                data.display()
            ),
        )
        .unwrap();
        load_and_check_config_file(&p)
    };

    // 1. query_socket does NOT replace the OTLP ingest listener requirement.
    let err = write_and_check(
        "no-ingest.toml",
        &format!(
            "http_listen = \"\"\nquery_socket = \"{}\"",
            sock_dir.join("q.sock").display()
        ),
    )
    .unwrap_err();
    assert!(
        err.diagnostics.iter().any(|d| d.code == "no_listener"),
        "{:?}",
        err.diagnostics
    );

    // 2. Reject query_socket equal to unix_socket.
    let same = sock_dir.join("shared.sock");
    let err = write_and_check(
        "collide.toml",
        &format!(
            "unix_socket = \"{}\"\nquery_socket = \"{}\"",
            same.display(),
            same.display()
        ),
    )
    .unwrap_err();
    assert!(
        err.diagnostics
            .iter()
            .any(|d| d.code == "query_socket_collides_with_unix_socket"),
        "{:?}",
        err.diagnostics
    );

    // 3. Reject query_socket_group without query_socket.
    let err = write_and_check("group-only.toml", "query_socket_group = \"wheel\"").unwrap_err();
    assert!(
        err.diagnostics
            .iter()
            .any(|d| d.code == "query_socket_group_without_socket"),
        "{:?}",
        err.diagnostics
    );

    // 4. Reject query_max_concurrent outside 1..=64.
    for bad in [0_usize, 65] {
        let err = write_and_check(
            &format!("conc-{bad}.toml"),
            &format!(
                "query_socket = \"{}\"\nquery_max_concurrent = {bad}",
                sock_dir.join("q.sock").display()
            ),
        )
        .unwrap_err();
        assert!(
            err.diagnostics
                .iter()
                .any(|d| d.code == "invalid_query_max_concurrent"),
            "{:?}",
            err.diagnostics
        );
    }

    // 5. Reject invalid query_policy file (e.g. force_redact = false).
    let bad_policy = base.join("bad-policy.toml");
    std::fs::write(&bad_policy, "version = 1\nforce_redact = false\n").unwrap();
    let err = write_and_check(
        "bad-policy-cfg.toml",
        &format!(
            "query_socket = \"{}\"\nquery_policy = \"{}\"",
            sock_dir.join("q.sock").display(),
            bad_policy.display()
        ),
    )
    .unwrap_err();
    assert!(
        err.diagnostics
            .iter()
            .any(|d| d.code == "invalid_query_policy"),
        "{:?}",
        err.diagnostics
    );

    // 6. Valid query_socket with custom query_policy loads and caches ExecPolicy during preflight.
    let good_policy = base.join("good-policy.toml");
    std::fs::write(
        &good_policy,
        "version = 1\nnode = \"edge-q\"\nallowed_ops = [\"status\", \"plan\"]\nmax_rows = 50\n",
    )
    .unwrap();
    let (loaded, rep) = write_and_check(
        "ok-policy-cfg.toml",
        &format!(
            "http_listen = \"127.0.0.1:0\"\nquery_socket = \"{}\"\nquery_policy = \"{}\"\nquery_max_concurrent = 8",
            sock_dir.join("q.sock").display(),
            good_policy.display()
        ),
    )
    .unwrap();
    assert!(rep.ok, "{:?}", rep.diagnostics);
    let pol = loaded.query_policy.expect("preloaded query_policy");
    assert_eq!(pol.node, "edge-q");
    assert_eq!(pol.data_dir.as_deref(), Some(data.as_path()));
    assert_eq!(loaded.config.server.effective_query_max_concurrent(), 8);

    // 7. Valid query_socket without query_policy builds default local policy bound to machine & data_dir.
    let (loaded_default, rep_default) = write_and_check(
        "ok-default-cfg.toml",
        &format!(
            "http_listen = \"127.0.0.1:0\"\nquery_socket = \"{}\"",
            sock_dir.join("q2.sock").display()
        ),
    )
    .unwrap();
    assert!(rep_default.ok, "{:?}", rep_default.diagnostics);
    let def_pol = loaded_default.query_policy.expect("default query_policy");
    assert_eq!(def_pol.node, "node-1");
    assert_eq!(def_pol.data_dir.as_deref(), Some(data.as_path()));
    assert!(def_pol.allowed_ops.is_none());

    let _ = std::fs::remove_dir_all(&base);
}
