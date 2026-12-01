//! Clio server configuration validation, signed webhook cryptography, and
//! (in Phase 2/3) the local OTLP/HTTP receiver and `RemoteSink` pipeline.

pub mod config;
pub mod webhook;

pub use config::{
    CheckDiagnostic, CheckSeverity, ClioConfig, ConfigCheckReport, OtlpEncoding, OtlpRemoteConfig,
    RemoteSignal, TraceMode, WebhookRemoteConfig, check_config_file, parse_byte_size,
    parse_duration_ms,
};
pub use webhook::{
    HEADER_DELIVERY_ID, HEADER_SIGNATURE, HEADER_TIMESTAMP, VerifyError, sign_webhook,
    verify_webhook,
};
