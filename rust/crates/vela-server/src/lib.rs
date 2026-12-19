//! Vela local OTLP/HTTP server, strict `vela.toml` configuration validation,
//! signed webhook cryptography, and outbound `RemoteSink` pipeline.

mod ancestors;
mod compaction;
pub mod config;
pub mod journal;
pub mod limits;
mod live;
pub mod metric_rules;
mod query_socket;
mod red;
pub mod remote;
mod series_cache;
pub mod server;
pub mod store_manager;
pub mod webhook;

pub use compaction::force_compact;
pub use config::{
    CheckDiagnostic, CheckSeverity, ConfigCheckReport, EffectiveTraceSettings, LoadedConfig,
    ServiceSelector, StreamOverrideConfig, StreamSignal, StreamTracesOverride, TraceMode,
    VelaConfig, WebhookRemoteConfig, check_config_file, load_and_check_config_file,
    parse_byte_size, parse_duration_ms, parse_zeroable_duration_ms,
};
pub use remote::{
    DeliveryOutcome, OutboundPayload, RemotePipeline, RemoteShutdownReport, RemoteSink,
    WebhookHttpSink, format_rfc3339_utc, new_delivery_id, send_test_webhook,
};
pub use server::{RunningServer, ServerShutdownReport, start_server, start_server_from_loaded};
pub use store_manager::{
    HEADER_LOG_POSITION, HealthResponse, IngestObserver, IngestOutcome, IngestStats,
    RemoteSinkStats, StatsResponse, StorageStats, StreamManager, StreamSyncPosition,
    sanitize_service_slug,
};
pub use webhook::{
    HEADER_DELIVERY_ID, HEADER_SIGNATURE, HEADER_TIMESTAMP, VerifyError, sign_webhook,
    verify_and_parse_webhook, verify_webhook,
};
