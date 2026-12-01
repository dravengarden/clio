#!/usr/bin/env python3
"""Verify OpenAPI 3.1 contract, webhook signing vector parity, and schema properties."""
import hashlib
import hmac
import json
import pathlib
import sys


def parse_schema_block(spec_text: str, schema_name: str) -> tuple[bool, set[str], set[str]]:
    """Parse `components.schemas.<schema_name>` by YAML indentation.

    Returns `(additional_properties_false, required_fields, property_names)`.
    """
    lines = spec_text.splitlines()
    in_components = False
    in_schemas = False
    schema_indent = None
    in_target = False
    section = None
    section_indent = None
    additional_false = False
    required: set[str] = set()
    properties: set[str] = set()

    for raw in lines:
        stripped = raw.strip()
        if not stripped or stripped.startswith("#"):
            continue
        indent = len(raw) - len(raw.lstrip(" "))

        if indent == 0:
            in_components = stripped == "components:"
            in_schemas = False
            in_target = False
            section = None
            continue

        if in_components and indent == 2:
            in_schemas = stripped == "schemas:"
            in_target = False
            section = None
            continue

        if in_schemas and not in_target:
            if stripped == f"{schema_name}:":
                in_target = True
                schema_indent = indent
                section = None
            continue

        if in_target:
            assert schema_indent is not None
            if indent <= schema_indent:
                break
            if indent == schema_indent + 2:
                section = None
                if stripped == "additionalProperties: false":
                    additional_false = True
                elif stripped == "required:":
                    section = "required"
                    section_indent = indent
                elif stripped == "properties:":
                    section = "properties"
                    section_indent = indent
            elif section == "required" and section_indent is not None and indent == section_indent + 2:
                if stripped.startswith("- "):
                    required.add(stripped[2:].strip().strip("'\""))
            elif section == "properties" and section_indent is not None and indent == section_indent + 2:
                if ":" in stripped:
                    key = stripped.split(":", 1)[0].strip().strip("'\"")
                    properties.add(key)

    if not properties:
        raise AssertionError(f"schema components.schemas.{schema_name} not found in spec/openapi.yaml")
    return additional_false, required, properties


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

    # Structurally validate RemoteSinkStats and StatsResponse definitions in OpenAPI.
    add_false, req, props = parse_schema_block(spec, "RemoteSinkStats")
    assert add_false, "RemoteSinkStats must set additionalProperties: false"
    assert req.issubset(props), f"RemoteSinkStats required keys missing from properties: {req - props}"
    expected_sink_props = {
        "name",
        "kind",
        "sent",
        "retried",
        "dropped",
        "rejected",
        "backlog",
        "last_success_unix_ms",
        "last_error",
    }
    assert props == expected_sink_props, f"RemoteSinkStats properties mismatch: {props} != {expected_sink_props}"

    st_add_false, st_req, st_props = parse_schema_block(spec, "StatsResponse")
    assert st_add_false, "StatsResponse must set additionalProperties: false"
    assert st_req == {"uptime_seconds", "ingest", "storage", "remote_sinks"}
    assert st_props == st_req
    return 0


if __name__ == "__main__":
    sys.exit(main())
