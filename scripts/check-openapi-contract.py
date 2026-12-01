#!/usr/bin/env python3
"""Verify OpenAPI 3.1 contract, webhook signing vector parity, and typed schema conformance."""
import hashlib
import hmac
import json
import pathlib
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
    """Parse `components.schemas.*` including type, additionalProperties, required, properties,
    field types, minimum, enum, items, and $ref."""
    schemas: dict[str, dict[str, Any]] = {}
    lines = spec_text.splitlines()
    in_components = False
    in_schemas = False
    cur_schema: str | None = None
    cur_section: str | None = None
    cur_prop: str | None = None
    in_items = False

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
            in_items = False
            continue
        if in_components and indent == 2:
            in_schemas = stripped == "schemas:"
            cur_schema = None
            cur_section = None
            cur_prop = None
            in_items = False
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
            in_items = False
            continue
        if cur_schema is None:
            continue

        sc = schemas[cur_schema]
        if indent == 6:
            cur_section = None
            cur_prop = None
            in_items = False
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
            in_items = False
        elif cur_section == "properties" and cur_prop is not None and indent == 10:
            in_items = False
            if stripped == "items:":
                sc["properties"][cur_prop]["items"] = {}
                in_items = True
            elif ":" in stripped:
                k, v = stripped.split(":", 1)
                sc["properties"][cur_prop][k.strip()] = parse_inline_scalar(v)
        elif cur_section == "properties" and cur_prop is not None and in_items and indent == 12:
            if ":" in stripped:
                k, v = stripped.split(":", 1)
                sc["properties"][cur_prop]["items"][k.strip()] = parse_inline_scalar(v)

    return schemas


def resolve_schema_ref(schemas: dict[str, dict[str, Any]], ref: str, path: str) -> dict[str, Any]:
    prefix = "#/components/schemas/"
    assert isinstance(ref, str) and ref.startswith(prefix), (
        f"{path}: $ref must be a local components.schemas JSON Pointer, got {ref!r}"
    )
    ref_name = ref[len(prefix):]
    assert ref_name and "/" not in ref_name, f"{path}: invalid schema $ref {ref!r}"
    assert ref_name in schemas, f"{path}: unresolved $ref {ref!r}"
    return schemas[ref_name]


def validate_value(schemas: dict[str, dict[str, Any]], schema: dict[str, Any], value: Any, path: str) -> None:
    if "$ref" in schema:
        target = resolve_schema_ref(schemas, schema["$ref"], path)
        validate_value(schemas, target, value, path)
        return

    expected_type = schema.get("type")
    allowed_types = expected_type if isinstance(expected_type, list) else [expected_type]

    if value is None:
        assert "null" in allowed_types, f"{path}: unexpected null (allowed={allowed_types})"
        return

    if "object" in allowed_types:
        assert isinstance(value, dict), f"{path}: expected object, got {type(value).__name__}"
        props = schema.get("properties", {})
        for req in schema.get("required", []):
            assert req in value, f"{path}: missing required key `{req}`"
        if schema.get("additionalProperties") is False:
            extra = set(value.keys()) - set(props.keys())
            assert not extra, f"{path}: unexpected keys {sorted(extra)}"
        for k, v in value.items():
            if k in props:
                validate_value(schemas, props[k], v, f"{path}.{k}")
        return

    if "array" in allowed_types:
        assert isinstance(value, list), f"{path}: expected array, got {type(value).__name__}"
        item_schema = schema.get("items")
        if item_schema:
            for idx, item in enumerate(value):
                validate_value(schemas, item_schema, item, f"{path}[{idx}]")
        return

    if "integer" in allowed_types:
        assert isinstance(value, int) and not isinstance(value, bool), (
            f"{path}: expected integer, got {type(value).__name__} ({value!r})"
        )
        if "minimum" in schema:
            assert value >= schema["minimum"], f"{path}: {value} < minimum {schema['minimum']}"
        return

    if "number" in allowed_types:
        assert isinstance(value, (int, float)) and not isinstance(value, bool), (
            f"{path}: expected number, got {type(value).__name__} ({value!r})"
        )
        if "minimum" in schema:
            assert value >= schema["minimum"], f"{path}: {value} < minimum {schema['minimum']}"
        return

    if "string" in allowed_types:
        assert isinstance(value, str), f"{path}: expected string, got {type(value).__name__}"
        if "enum" in schema:
            assert value in schema["enum"], f"{path}: {value!r} not in enum {schema['enum']}"
        return

    raise AssertionError(f"{path}: unsupported schema type {expected_type!r}")


def main() -> int:
    root = pathlib.Path(__file__).resolve().parent.parent
    spec = (root / "spec/openapi.yaml").read_text(encoding="utf-8")
    assert "openapi: 3.1.0" in spec, "OpenAPI 3.1.0 header missing"
    assert "webhooks:" in spec, "webhooks section missing"
    assert "X-Clio-Delivery-Id == event_id" in spec, "delivery-id invariant missing"

    # Verify webhook vector parity and HMAC-SHA256 signature.
    vec_bytes = (root / "spec/vectors/webhook-signed.json").read_bytes()
    for crate_vec in (
        root / "rust/crates/clio-core/src/webhook_vector.json",
        root / "rust/crates/clio-server/src/webhook_vector.json",
    ):
        assert crate_vec.read_bytes() == vec_bytes, f"{crate_vec} drifted from spec/vectors/webhook-signed.json"

    v = json.loads(vec_bytes)
    hdrs = v["headers"]
    msg = hdrs["X-Clio-Timestamp"] + "." + v["raw_body"]
    sig = "sha256=" + hmac.new(v["secret"].encode(), msg.encode(), hashlib.sha256).hexdigest()
    assert hdrs["X-Clio-Signature"] == sig, "vector HMAC mismatch"
    body = json.loads(v["raw_body"])
    assert body["event_id"] == hdrs["X-Clio-Delivery-Id"], "delivery id mismatch"

    schemas = parse_openapi_schemas(spec)
    for name in ("StatsResponse", "IngestStats", "StorageStats", "RemoteSinkStats"):
        assert name in schemas, f"missing components.schemas.{name}"
        assert schemas[name]["additionalProperties"] is False, f"{name} must disallow additionalProperties"

    # Validate representative typed StatsResponse fixture (catches both field-name and type drift).
    fixture = {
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
    validate_value(schemas, schemas["StatsResponse"], fixture, "StatsResponse")
    return 0


if __name__ == "__main__":
    sys.exit(main())
