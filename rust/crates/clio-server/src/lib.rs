//! Clio local OTLP/HTTP server, strict `clio.toml` configuration validation,
//! signed webhook cryptography, and outbound `RemoteSink` pipeline.

pub mod config;
pub mod remote;
pub mod server;
pub mod store_manager;
pub mod webhook;

pub use config::{
    CheckDiagnostic, CheckSeverity, ClioConfig, CommandRemoteConfig, CompressionKind,
    ConfigCheckReport, OtlpEncoding, OtlpRemoteConfig, RemoteSignal, TraceMode,
    WebhookRemoteConfig, check_config_file, parse_byte_size, parse_duration_ms,
};
pub use remote::{
    CommandSink, DeliveryOutcome, OtlpHttpSink, OutboundPayload, RemotePipeline, RemoteSink,
    WebhookHttpSink, format_rfc3339_utc, send_test_webhook,
};
pub use server::{RunningServer, start_server};
pub use store_manager::{
    HealthResponse, IngestObserver, IngestStats, RemoteSinkStats, StatsResponse, StorageStats,
    StreamManager, sanitize_service_slug,
};
pub use webhook::{
    HEADER_DELIVERY_ID, HEADER_SIGNATURE, HEADER_TIMESTAMP, VerifyError, sign_webhook,
    verify_webhook,
};
