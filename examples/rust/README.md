# Rust Integration Recipe (Official OpenTelemetry SDK + `tracing`)

Clio needs no Rust logging SDK. Register the official OpenTelemetry OTLP/HTTP
exporter once in `main()` and use standard `tracing` macros everywhere else.

## Dependencies

```toml
[dependencies]
opentelemetry = "0.29"
opentelemetry-appender-tracing = "0.29"
opentelemetry-otlp = { version = "0.29", features = ["http-proto", "logs", "metrics", "trace"] }
opentelemetry_sdk = { version = "0.29", features = ["rt-tokio"] }
tracing = "0.1"
tracing-subscriber = "0.3"
```

## Setup (`main.rs`)

```rust
use opentelemetry_appender_tracing::layer::OpenTelemetryTracingBridge;
use opentelemetry_otlp::LogExporter;
use opentelemetry_sdk::{Resource, logs::SdkLoggerProvider};
use tracing_subscriber::prelude::*;

fn init_telemetry(service: &'static str) -> SdkLoggerProvider {
    let exporter = LogExporter::builder()
        .with_http() // honors OTEL_EXPORTER_OTLP_ENDPOINT (default http://127.0.0.1:4318)
        .build()
        .expect("build OTLP HTTP log exporter");
    let provider = SdkLoggerProvider::builder()
        .with_resource(Resource::builder().with_service_name(service).build())
        .with_batch_exporter(exporter)
        .build();
    tracing_subscriber::registry()
        .with(OpenTelemetryTracingBridge::new(&provider))
        .init();
    provider
}
```

## Usage

```rust
let provider = init_telemetry("my-api");
tracing::info!(http.route = "/v1/orders", latency_ms = 18, "request served");
tracing::error!(http.route = "/v1/orders", "upstream timeout");
let _ = provider.shutdown();
```
