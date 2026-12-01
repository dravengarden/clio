# Go Integration Recipe (Official OpenTelemetry SDK + `log/slog`)

Register the official OpenTelemetry OTLP/HTTP exporter once in `main()` and
use Go's standard `log/slog` everywhere else.

## Dependencies

```bash
go get \
  go.opentelemetry.io/otel/sdk \
  go.opentelemetry.io/otel/sdk/log \
  go.opentelemetry.io/otel/exporters/otlp/otlplog/otlploghttp \
  go.opentelemetry.io/contrib/bridges/otelslog
```

## Setup (`main.go`)

```go
package main

import (
	"context"
	"log/slog"

	"go.opentelemetry.io/contrib/bridges/otelslog"
	"go.opentelemetry.io/otel/exporters/otlp/otlplog/otlploghttp"
	sdklog "go.opentelemetry.io/otel/sdk/log"
	"go.opentelemetry.io/otel/sdk/resource"
	semconv "go.opentelemetry.io/otel/semconv/v1.26.0"
)

func initTelemetry(ctx context.Context, service string) (func(context.Context) error, error) {
	// Honors OTEL_EXPORTER_OTLP_ENDPOINT (default http://127.0.0.1:4318).
	exp, err := otlploghttp.New(ctx, otlploghttp.WithInsecure())
	if err != nil {
		return nil, err
	}
	res, err := resource.New(ctx, resource.WithAttributes(semconv.ServiceName(service)))
	if err != nil {
		return nil, err
	}
	lp := sdklog.NewLoggerProvider(
		sdklog.WithResource(res),
		sdklog.WithProcessor(sdklog.NewBatchProcessor(exp)),
	)
	slog.SetDefault(otelslog.NewLogger(service, otelslog.WithLoggerProvider(lp)))
	return lp.Shutdown, nil
}
```

## Usage

```go
slog.InfoContext(ctx, "request served", slog.String("http.route", "/v1"), slog.Int64("latency_ms", 18))
slog.ErrorContext(ctx, "upstream timeout", slog.String("http.route", "/v1"))
```
