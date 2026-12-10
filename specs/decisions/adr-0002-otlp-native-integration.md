---
type: adr
status: accepted
description: Replace proprietary client SDKs with official OpenTelemetry integrations.
---

# ADR 0002: Native OTLP integration

## Context

The earlier library-first design required language-specific Clio SDKs for
Go, Node and Python. Maintaining proprietary producer interfaces duplicates
the OpenTelemetry ecosystem and couples application deployment to Clio's
storage representation.

## Decision

Use official OpenTelemetry SDKs and exporters over standard OTLP/HTTP
for logs, metrics and traces. Clio is the local collector and diagnostic
tool, not a proprietary client logging API. Provide integration recipes
instead of maintaining application SDKs or child-process logging wrappers
(F03). Both Protobuf and JSON ingress are supported.

## Consequences

Producers can use standard telemetry resources, scopes, attributes and
correlation IDs without knowing the disk layout. Collector-side signal
policies, decoding budgets and local storage determine retained evidence;
standard transport does not imply every exported item is retained.
Clio's HTTP contract remains in [OpenAPI](../../spec/openapi.yaml).

See [OTLP ingress](../domains/otlp.md) and the official SDK recipes for
[Go](../../examples/go/README.md), [Python](../../examples/python/README.md),
[TypeScript](../../examples/typescript/README.md) and
[Rust](../../examples/rust/README.md).
