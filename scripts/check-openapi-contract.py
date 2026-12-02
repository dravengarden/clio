#!/usr/bin/env python3
"""Verify OpenAPI 3.1 contract, webhook signing vector parity, and typed schema conformance."""
import hashlib
import hmac
import json
import pathlib
import re
import sys
from typing import Any


def parse_inline_scalar(raw: str) -> Any:
    raw = raw.strip()
    if raw.startswith("[") and raw.endswith("]"):
        inner = raw[1:-1].strip()
        if not inner:
            return []
        return [parse_inline_scalar(part) for part in inner.split(",")]
    if (raw.startswith('"') and raw.endswith('"')) or (raw.startswith("'") and raw.endswith("'")):
        return raw[1:-1]
    if raw == "true":
        return True
    if raw == "false":
        return False
    if raw == "null":
        return None
    try:
        return int(raw)
    except ValueError:
        pass
    try:
        return float(raw)
    except ValueError:
        return raw


def parse_openapi_schemas(spec_text: str) -> dict[str, dict[str, Any]]:
    """Parse `components.schemas.*` including type, additionalProperties (bool or schema),
    required, properties, field types, minimum, minLength, maxLength, minItems, maxItems,
    pattern, enum, items, and $ref."""
    schemas: dict[str, dict[str, Any]] = {}
    lines = spec_text.splitlines()
    in_components = False
    in_schemas = False
    cur_schema: str | None = None
    cur_section: str | None = None
    cur_prop: str | None = None
    sub_block: str | None = None

    for raw in lines:
        stripped = raw.strip()
        if not stripped or stripped.startswith("#"):
            continue
        indent = len(raw) - len(raw.lstrip(" "))

        if indent == 0:
            in_components = stripped == "components:"
            in_schemas = False
            cur_schema = None
            cur_section = None
            cur_prop = None
            sub_block = None
            continue
        if in_components and indent == 2:
            in_schemas = stripped == "schemas:"
            cur_schema = None
            cur_section = None
            cur_prop = None
            sub_block = None
            continue
        if not in_schemas:
            continue

        if indent == 4 and stripped.endswith(":"):
            cur_schema = stripped[:-1].strip()
            schemas[cur_schema] = {
                "type": None,
                "additionalProperties": True,
                "required": [],
                "properties": {},
            }
            cur_section = None
            cur_prop = None
            sub_block = None
            continue
        if cur_schema is None:
            continue

        sc = schemas[cur_schema]
        if indent == 6:
            cur_section = None
            cur_prop = None
            sub_block = None
            if stripped == "required:":
                cur_section = "required"
            elif stripped == "properties:":
                cur_section = "properties"
            elif ":" in stripped:
                k, v = stripped.split(":", 1)
                sc[k.strip()] = parse_inline_scalar(v)
        elif cur_section == "required" and indent == 8 and stripped.startswith("- "):
            sc["required"].append(parse_inline_scalar(stripped[2:]))
        elif cur_section == "properties" and indent == 8 and stripped.endswith(":"):
            cur_prop = stripped[:-1].strip()
            sc["properties"][cur_prop] = {}
            sub_block = None
        elif cur_section == "properties" and cur_prop is not None and indent == 10:
            sub_block = None
            if stripped in ("items:", "additionalProperties:"):
                key = stripped[:-1]
                sc["properties"][cur_prop][key] = {}
                sub_block = key
            elif ":" in stripped:
                k, v = stripped.split(":", 1)
                sc["properties"][cur_prop][k.strip()] = parse_inline_scalar(v)
        elif cur_section == "properties" and cur_prop is not None and sub_block is not None and indent == 12:
            if ":" in stripped:
                k, v = stripped.split(":", 1)
                sc["properties"][cur_prop][sub_block][k.strip()] = parse_inline_scalar(v)

    return schemas


def parse_declared_operation_refs(spec_text: str) -> dict[str, str]:
    """Extract declared schema `$ref` bindings from `paths:` and `webhooks:` sections so
    contract validation resolves through the actual public endpoint/webhook declarations."""
    refs: dict[str, str] = {}
    lines = spec_text.splitlines()
    top_section: str | None = None
    cur_key: str | None = None
    cur_method: str | None = None
    cur_sub: str | None = None
    cur_status: str | None = None
    in_app_json = False
    in_schema = False

    for raw in lines:
        stripped = raw.strip()
        if not stripped or stripped.startswith("#"):
            continue
        indent = len(raw) - len(raw.lstrip(" "))
        if indent == 0:
            top_section = stripped[:-1] if stripped.endswith(":") else None
            cur_key = None
            cur_method = None
            cur_sub = None
            cur_status = None
            in_app_json = False
            in_schema = False
            continue
        if top_section not in ("paths", "webhooks"):
            continue

        if indent == 2 and stripped.endswith(":"):
            cur_key = stripped[:-1].strip()
            cur_method = None
            cur_sub = None
            cur_status = None
            in_app_json = False
            in_schema = False
        elif indent == 4 and stripped.endswith(":"):
            cur_method = stripped[:-1].strip()
            cur_sub = None
            cur_status = None
            in_app_json = False
            in_schema = False
        elif indent == 6 and stripped.endswith(":"):
            cur_sub = stripped[:-1].strip()
            cur_status = None
            in_app_json = False
            in_schema = False
        elif cur_sub == "responses" and indent == 8 and stripped.endswith(":"):
            cur_status = str(parse_inline_scalar(stripped[:-1]))
            in_app_json = False
            in_schema = False
        elif stripped == "application/json:":
            in_app_json = True
            in_schema = False
        elif in_app_json and stripped == "schema:":
            in_schema = True
        elif in_schema and stripped.startswith("$ref:"):
            _, v = stripped.split(":", 1)
            ref = parse_inline_scalar(v)
            if cur_key and cur_method and cur_sub:
                if cur_sub == "responses" and cur_status:
                    refs[f"{top_section}:{cur_key}:{cur_method}:response:{cur_status}"] = ref
                elif cur_sub == "requestBody":
                    refs[f"{top_section}:{cur_key}:{cur_method}:requestBody"] = ref
            in_schema = False
        elif indent <= 8:
            in_app_json = False
            in_schema = False

    return refs


def resolve_schema_ref(schemas: dict[str, dict[str, Any]], ref: str, path: str) -> dict[str, Any]:
    prefix = "#/components/schemas/"
    assert isinstance(ref, str) and ref.startswith(prefix), (
        f"{path}: $ref must be a local components.schemas JSON Pointer, got {ref!r}"
    )
    ref_name = ref[len(prefix):]
    assert ref_name and "/" not in ref_name, f"{path}: invalid schema $ref {ref!r}"
    assert ref_name in schemas, f"{path}: unresolved $ref {ref!r}"
    return schemas[ref_name]


def verify_all_schema_refs(schemas: dict[str, dict[str, Any]]) -> None:
    """Verify every `$ref` inside `components.schemas.*` resolves to a defined schema."""
    def walk(node: Any, path: str) -> None:
        if isinstance(node, dict):
            if "$ref" in node:
                resolve_schema_ref(schemas, node["$ref"], path)
            for k, v in node.items():
                if k != "$ref":
                    walk(v, f"{path}.{k}")
        elif isinstance(node, list):
            for idx, item in enumerate(node):
                walk(item, f"{path}[{idx}]")

    for name, sc in schemas.items():
        walk(sc, f"components.schemas.{name}")


def _matches_type(value: Any, typ: str) -> bool:
    if typ == "null":
        return value is None
    if typ == "boolean":
        return isinstance(value, bool)
    if typ == "integer":
        return isinstance(value, int) and not isinstance(value, bool)
    if typ == "number":
        return isinstance(value, (int, float)) and not isinstance(value, bool)
    if typ == "string":
        return isinstance(value, str)
    if typ == "array":
        return isinstance(value, list)
    if typ == "object":
        return isinstance(value, dict)
    return False


def validate_value(schemas: dict[str, dict[str, Any]], schema: dict[str, Any], value: Any, path: str) -> None:
    if "$ref" in schema:
        target = resolve_schema_ref(schemas, schema["$ref"], path)
        validate_value(schemas, target, value, path)
        return

    expected_type = schema.get("type")
    allowed_types = expected_type if isinstance(expected_type, list) else [expected_type]
    assert any(isinstance(t, str) and _matches_type(value, t) for t in allowed_types), (
        f"{path}: value {value!r} ({type(value).__name__}) does not match allowed types {allowed_types}"
    )

    if value is None or isinstance(value, bool):
        return

    if isinstance(value, dict):
        props = schema.get("properties", {})
        for req in schema.get("required", []):
            assert req in value, f"{path}: missing required key `{req}`"
        addl = schema.get("additionalProperties", True)
        if addl is False:
            extra = set(value.keys()) - set(props.keys())
            assert not extra, f"{path}: unexpected keys {sorted(extra)}"
        for k, v in value.items():
            if k in props:
                validate_value(schemas, props[k], v, f"{path}.{k}")
            elif isinstance(addl, dict):
                validate_value(schemas, addl, v, f"{path}.{k}")
        return

    if isinstance(value, list):
        if "minItems" in schema:
            assert len(value) >= schema["minItems"], f"{path}: len {len(value)} < minItems {schema['minItems']}"
        if "maxItems" in schema:
            assert len(value) <= schema["maxItems"], f"{path}: len {len(value)} > maxItems {schema['maxItems']}"
        item_schema = schema.get("items")
        if item_schema:
            for idx, item in enumerate(value):
                validate_value(schemas, item_schema, item, f"{path}[{idx}]")
        return

    if isinstance(value, (int, float)):
        if "minimum" in schema:
            assert value >= schema["minimum"], f"{path}: {value} < minimum {schema['minimum']}"
        return

    if isinstance(value, str):
        if "enum" in schema:
            assert value in schema["enum"], f"{path}: {value!r} not in enum {schema['enum']}"
        if "minLength" in schema:
            assert len(value) >= schema["minLength"], f"{path}: len {len(value)} < minLength {schema['minLength']}"
        if "maxLength" in schema:
            assert len(value) <= schema["maxLength"], f"{path}: len {len(value)} > maxLength {schema['maxLength']}"
        if "pattern" in schema:
            assert re.search(schema["pattern"], value) is not None, (
                f"{path}: {value!r} does not match pattern {schema['pattern']!r}"
            )
        return


def validate_spec_contract(spec: str, vec_bytes: bytes) -> None:
    assert "openapi: 3.1.0" in spec, "OpenAPI 3.1.0 header missing"
    assert "webhooks:" in spec, "webhooks section missing"
    assert "X-Clio-Delivery-Id == event_id" in spec, "delivery-id invariant missing"

    schemas = parse_openapi_schemas(spec)
    verify_all_schema_refs(schemas)
    op_refs = parse_declared_operation_refs(spec)

    # Resolve public endpoint & webhook schemas from actual OpenAPI declarations (R7#23).
    health_ref = op_refs.get("paths:/healthz:get:response:200")
    stats_ref = op_refs.get("paths:/stats:get:response:200")
    webhook_ref = op_refs.get("webhooks:clioAlert:post:requestBody")
    assert health_ref, "missing paths./healthz.get.responses.200 schema $ref"
    assert stats_ref, "missing paths./stats.get.responses.200 schema $ref"
    assert webhook_ref, "missing webhooks.clioAlert.post.requestBody schema $ref"

    health_schema = resolve_schema_ref(schemas, health_ref, "paths./healthz.get.responses.200")
    stats_schema = resolve_schema_ref(schemas, stats_ref, "paths./stats.get.responses.200")
    webhook_schema = resolve_schema_ref(schemas, webhook_ref, "webhooks.clioAlert.post.requestBody")

    for name in ("HealthResponse", "StatsResponse", "IngestStats", "StorageStats", "RemoteSinkStats",
                 "WebhookEvent", "EvidenceRef", "EvidenceHint"):
        assert name in schemas, f"missing components.schemas.{name}"
        assert schemas[name]["additionalProperties"] is False, f"{name} must disallow additionalProperties"

    # Verify webhook vector HMAC, delivery ID, and full schema conformance (including nested EvidenceRef & EvidenceHint).
    v = json.loads(vec_bytes)
    hdrs = v["headers"]
    msg = hdrs["X-Clio-Timestamp"] + "." + v["raw_body"]
    sig = "sha256=" + hmac.new(v["secret"].encode(), msg.encode(), hashlib.sha256).hexdigest()
    assert hdrs["X-Clio-Signature"] == sig, "vector HMAC mismatch"
    body = json.loads(v["raw_body"])
    assert body["event_id"] == hdrs["X-Clio-Delivery-Id"], "delivery id mismatch"
    validate_value(schemas, webhook_schema, body, "webhooks.clioAlert.requestBody")

    # Validate representative typed HealthResponse & StatsResponse fixtures through resolved endpoint schemas.
    health_fixture = {
        "status": "ok",
        "version": "0.3.0",
        "uptime_seconds": 12,
    }
    validate_value(schemas, health_schema, health_fixture, "paths./healthz.200")

    stats_fixture = {
        "uptime_seconds": 42,
        "ingest": {
            "logs_accepted": 10,
            "logs_dropped": 0,
            "metrics_accepted": 5,
            "metrics_dropped": 1,
            "traces_accepted": 2,
            "traces_dropped_by_policy": 3,
            "traces_dropped_overflow": 0,
        },
        "storage": {
            "streams": 2,
            "total_bytes": 4096,
            "oldest_record_unix_ms": 1796000000000,
            "actual_retention_hours": 1.5,
            "write_errors": 0,
        },
        "remote_sinks": [
            {
                "name": "otlp-prod",
                "kind": "otlp_http",
                "sent": 4,
                "retried": 1,
                "dropped": 0,
                "rejected": 2,
                "backlog": 0,
                "last_success_unix_ms": 1796000000000,
                "last_error": None,
            }
        ],
    }
    validate_value(schemas, stats_schema, stats_fixture, "paths./stats.200")


def main() -> int:
    root = pathlib.Path(__file__).resolve().parent.parent
    spec = (root / "spec/openapi.yaml").read_text(encoding="utf-8")
    vec_bytes = (root / "spec/vectors/webhook-signed.json").read_bytes()
    for crate_vec in (
        root / "rust/crates/clio-core/src/webhook_vector.json",
        root / "rust/crates/clio-server/src/webhook_vector.json",
    ):
        assert crate_vec.read_bytes() == vec_bytes, f"{crate_vec} drifted from spec/vectors/webhook-signed.json"

    validate_spec_contract(spec, vec_bytes)
    return 0


if __name__ == "__main__":
    sys.exit(main())
