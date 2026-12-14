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


## Correlate a failure

In a chained `std::panic::set_hook`, emit a bounded `tracing::error!`
with `exception.type` set to `panic` and a sanitized message. Invoke the
previous hook. Avoid network calls or flushing inside the hook.

Set `service.version` on the resource. Use the OpenTelemetry W3C
propagator for `traceparent`. A server can return
`Server-Timing: traceparent;desc="00-..."` using its active span context.
Keep OTLP/HTTP export bounded with a finite queue, small batches and a
short timeout. Omit secrets, locals and request bodies. For unsampled
traces, log `exception.type` and `exception.message` with the trace ID.

Run `clio errors top --from 1h --json`, then `clio errors show <group> --json`.
Use `clio errors compare --release 1.4.0 --against 1.3.0 --json` for
release counts. See [trace settings and diagnostics](../../docs/integration.md).
