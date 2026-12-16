#!/usr/bin/env python3
"""Verify OpenAPI 3.1 contract, webhook signing vector parity, and typed schema conformance."""
import hashlib
import hmac
import json
import math
import pathlib
import re
import sys
from typing import Any


def _strip_yaml_comment(text: str) -> str:
    in_single = False
    in_double = False
    escaped = False
    for idx, ch in enumerate(text):
        if escaped:
            escaped = False
            continue
        if in_double:
            if ch == "\\":
                escaped = True
            elif ch == '"':
                in_double = False
        elif in_single:
            if ch == "'":
                in_single = False
        else:
            if ch == '"':
                in_double = True
            elif ch == "'":
                in_single = True
            elif ch == "#" and (idx == 0 or text[idx - 1].isspace()):
                return text[:idx].rstrip()
    return text.rstrip()


def _split_key_value(text: str) -> tuple[str, str] | None:
    in_single = False
    in_double = False
    escaped = False
    depth = 0
    # Track whether the top-level prefix immediately preceding `:` is a closed quoted key.
    # YAML 1.2 permits `:` immediately adjacent to a quoted key without following whitespace
    # (e.g. `{"a":1}` or `"a":1`) (R14#54).
    just_closed_quote = False
    i = 0
    n = len(text)
    while i < n:
        ch = text[i]
        if escaped:
            escaped = False
            i += 1
            continue
        if in_double:
            if ch == "\\":
                escaped = True
            elif ch == '"':
                in_double = False
                if depth == 0:
                    just_closed_quote = True
        elif in_single:
            if ch == "'":
                if i + 1 < n and text[i + 1] == "'":
                    i += 2
                    continue
                in_single = False
                if depth == 0:
                    just_closed_quote = True
        else:
            if ch == '"':
                in_double = True
                just_closed_quote = False
            elif ch == "'":
                in_single = True
                just_closed_quote = False
            elif ch in "[{":
                depth += 1
                just_closed_quote = False
            elif ch in "]}":
                depth = max(0, depth - 1)
                just_closed_quote = False
            elif depth == 0 and ch == ":" and (
                i + 1 == n or text[i + 1].isspace() or just_closed_quote
            ):
                return text[:i].strip(), text[i + 1 :].strip()
            elif not ch.isspace():
                just_closed_quote = False
        i += 1
    return None


def _split_flow_items(inner: str) -> list[str]:
    items: list[str] = []
    buf: list[str] = []
    depth = 0
    in_single = False
    in_double = False
    escaped = False
    for ch in inner:
        if escaped:
            buf.append(ch)
            escaped = False
            continue
        if in_double:
            buf.append(ch)
            if ch == "\\":
                escaped = True
            elif ch == '"':
                in_double = False
        elif in_single:
            buf.append(ch)
            if ch == "'":
                in_single = False
        else:
            if ch == '"':
                in_double = True
                buf.append(ch)
            elif ch == "'":
                in_single = True
                buf.append(ch)
            elif ch in "[{":
                depth += 1
                buf.append(ch)
            elif ch in "]}":
                depth -= 1
                buf.append(ch)
            elif ch == "," and depth == 0:
                item = "".join(buf).strip()
                assert item, f"empty interior item in YAML flow collection: {inner!r}"
                items.append(item)
                buf = []
            else:
                buf.append(ch)
    tail = "".join(buf).strip()
    if tail:
        items.append(tail)
    return items


_YAML_SIMPLE_ESCAPES = {
    "0": "\x00",
    "a": "\x07",
    "b": "\x08",
    "t": "\t",
    "\t": "\t",
    "n": "\n",
    "v": "\x0b",
    "f": "\x0c",
    "r": "\r",
    "e": "\x1b",
    " ": " ",
    '"': '"',
    "/": "/",
    "\\": "\\",
    "N": "\u0085",
    "_": "\u00a0",
    "L": "\u2028",
    "P": "\u2029",
}


def _parse_yaml_double_quoted(raw: str) -> str:
    assert raw.startswith('"') and len(raw) >= 2 and raw.endswith('"'), (
        f"unterminated double-quoted YAML scalar: {raw!r}"
    )
    inner = raw[1:-1]
    out: list[str] = []
    i = 0
    n = len(inner)
    while i < n:
        ch = inner[i]
        if ch == '"':
            raise AssertionError(f"unescaped quote inside double-quoted YAML scalar: {raw!r}")
        if ch != "\\":
            out.append(ch)
            i += 1
            continue
        i += 1
        assert i < n, f"trailing backslash in double-quoted YAML scalar: {raw!r}"
        esc = inner[i]
        if esc in _YAML_SIMPLE_ESCAPES:
            out.append(_YAML_SIMPLE_ESCAPES[esc])
            i += 1
        elif esc in ("x", "u", "U"):
            width = {"x": 2, "u": 4, "U": 8}[esc]
            hex_part = inner[i + 1 : i + 1 + width]
            assert len(hex_part) == width and all(c in "0123456789abcdefABCDEF" for c in hex_part), (
                f"invalid YAML \\{esc} escape in {raw!r}"
            )
            cp = int(hex_part, 16)
            assert 0 <= cp <= 0x10FFFF and not (0xD800 <= cp <= 0xDFFF), (
                f"invalid Unicode scalar value in {raw!r}"
            )
            out.append(chr(cp))
            i += 1 + width
        else:
            raise AssertionError(f"unsupported YAML escape \\{esc} in {raw!r}")
    return "".join(out)


def _parse_quoted_scalar(raw: str) -> str:
    if raw.startswith('"'):
        return _parse_yaml_double_quoted(raw)
    assert raw.startswith("'") and len(raw) >= 2 and raw.endswith("'"), (
        f"unterminated single-quoted YAML scalar: {raw!r}"
    )
    inner = raw[1:-1]
    i = 0
    out_chars: list[str] = []
    while i < len(inner):
        if inner[i] == "'":
            assert i + 1 < len(inner) and inner[i + 1] == "'", (
                f"unexpected unescaped single quote in YAML scalar: {raw!r}"
            )
            out_chars.append("'")
            i += 2
        else:
            out_chars.append(inner[i])
            i += 1
    return "".join(out_chars)


def _unquote_key(raw: str) -> str:
    raw = raw.strip()
    if raw.startswith('"') or raw.startswith("'"):
        return _parse_quoted_scalar(raw)
    return raw


def _assert_balanced_flow(raw: str, open_ch: str, close_ch: str) -> None:
    assert raw.startswith(open_ch) and raw.endswith(close_ch), (
        f"unterminated YAML flow collection: {raw!r}"
    )
    stack: list[str] = []
    in_single = False
    in_double = False
    i = 0
    while i < len(raw):
        ch = raw[i]
        if in_single:
            if ch == "'":
                if i + 1 < len(raw) and raw[i + 1] == "'":
                    i += 2
                    continue
                in_single = False
        elif in_double:
            if ch == "\\":
                i += 2
                continue
            if ch == '"':
                in_double = False
        else:
            if ch == "'":
                in_single = True
            elif ch == '"':
                in_double = True
            elif ch == "[":
                stack.append("]")
            elif ch == "{":
                stack.append("}")
            elif ch in "]}":
                assert stack and stack[-1] == ch, f"mismatched YAML flow delimiter in {raw!r}"
                stack.pop()
                if not stack and i != len(raw) - 1:
                    raise AssertionError(f"trailing content after YAML flow collection: {raw!r}")
        i += 1
    assert not stack and not in_single and not in_double, (
        f"unterminated YAML flow collection: {raw!r}"
    )


def parse_inline_scalar(raw: str) -> Any:
    raw = _strip_yaml_comment(raw).strip()
    if raw.startswith("["):
        _assert_balanced_flow(raw, "[", "]")
        inner = raw[1:-1].strip()
        if not inner:
            return []
        return [parse_inline_scalar(part) for part in _split_flow_items(inner)]
    if raw.startswith("{"):
        _assert_balanced_flow(raw, "{", "}")
        inner = raw[1:-1].strip()
        if not inner:
            return {}
        out: dict[str, Any] = {}
        for part in _split_flow_items(inner):
            kv = _split_key_value(part)
            assert kv is not None, f"invalid flow mapping entry: {part!r}"
            key = _unquote_key(kv[0])
            assert key not in out, f"duplicate YAML flow mapping key {key!r}"
            out[key] = parse_inline_scalar(kv[1])
        return out
    if raw.startswith('"') or raw.startswith("'"):
        return _parse_quoted_scalar(raw)
    if raw in ("true", "True", "TRUE"):
        return True
    if raw in ("false", "False", "FALSE"):
        return False
    if raw in ("null", "Null", "NULL", "~"):
        return None
    # YAML 1.2 Core Schema numeric resolution is strictly ASCII; never use Python's
    # Unicode-aware `int()`/`float()` which would accept fullwidth digits like `８` (R14#54).
    if re.fullmatch(r"[+-]?[0-9]+", raw):
        return int(raw, 10)
    if re.fullmatch(r"0o[0-7]+", raw):
        return int(raw[2:], 8)
    if re.fullmatch(r"0x[0-9a-fA-F]+", raw):
        return int(raw[2:], 16)
    if re.fullmatch(r"[+-]?(?:\.[0-9]+|[0-9]+(?:\.[0-9]*)?)(?:[eE][+-]?[0-9]+)?", raw):
        return float(raw)
    # YAML 1.2 Core Schema special floats (R15#44): resolve as float so non-finite scalars
    # cannot slip through as string parameter names or JSON-only numbers.
    if re.fullmatch(r"[+-]?(?:\.inf|\.Inf|\.INF)", raw):
        return float("-" + "inf") if raw.startswith("-") else float("inf")
    if re.fullmatch(r"(?:\.nan|\.NaN|\.NAN)", raw):
        return float("nan")
    return raw


def _skip_blank_and_comments(lines: list[str], idx: int) -> int:
    n = len(lines)
    while idx < n:
        stripped = lines[idx].strip()
        if not stripped or stripped.startswith("#"):
            idx += 1
        else:
            break
    return idx


def _consume_block_scalar(lines: list[str], idx: int, parent_indent: int) -> tuple[str, int]:
    collected: list[str] = []
    n = len(lines)
    content_indent: int | None = None
    while idx < n:
        raw = lines[idx]
        if not raw.strip():
            collected.append("")
            idx += 1
            continue
        indent = len(raw) - len(raw.lstrip(" "))
        if indent <= parent_indent:
            break
        if content_indent is None:
            content_indent = indent
        collected.append(raw[min(content_indent, indent) :])
        idx += 1
    return "\n".join(collected).rstrip("\n"), idx


def _parse_block(lines: list[str], idx: int, expected_indent: int) -> tuple[Any, int]:
    idx = _skip_blank_and_comments(lines, idx)
    if idx >= len(lines):
        return {}, idx
    raw = lines[idx]
    indent = len(raw) - len(raw.lstrip(" "))
    if indent < expected_indent:
        return {}, idx
    content = _strip_yaml_comment(raw[indent:])
    if content == "-" or content.startswith("- "):
        return _parse_sequence(lines, idx, indent)
    return _parse_mapping(lines, idx, indent)


def _parse_sequence(lines: list[str], idx: int, seq_indent: int) -> tuple[list[Any], int]:
    items: list[Any] = []
    n = len(lines)
    while idx < n:
        idx = _skip_blank_and_comments(lines, idx)
        if idx >= n:
            break
        raw = lines[idx]
        indent = len(raw) - len(raw.lstrip(" "))
        if indent < seq_indent:
            break
        if indent > seq_indent:
            raise AssertionError(f"unexpected indentation {indent} in sequence at line {idx + 1}")
        content = _strip_yaml_comment(raw[indent:])
        if not (content == "-" or content.startswith("- ")):
            break
        rest = content[1:].lstrip(" ")
        idx += 1
        if not rest:
            next_idx = _skip_blank_and_comments(lines, idx)
            if next_idx < n:
                next_indent = len(lines[next_idx]) - len(lines[next_idx].lstrip(" "))
                if next_indent > seq_indent:
                    val, idx = _parse_block(lines, next_idx, next_indent)
                    items.append(val)
                    continue
            items.append(None)
            continue
        if rest.startswith("{") or rest.startswith("["):
            items.append(parse_inline_scalar(rest))
            continue
        kv = _split_key_value(rest)
        if kv is not None:
            k_raw, v_raw = kv
            k = _unquote_key(k_raw)
            obj: dict[str, Any] = {}
            val, idx = _parse_mapping_value(lines, idx, seq_indent + 2, v_raw)
            obj[k] = val
            # Consume any sibling keys belonging to this sequence item mapping.
            next_idx = _skip_blank_and_comments(lines, idx)
            if next_idx < n:
                next_indent = len(lines[next_idx]) - len(lines[next_idx].lstrip(" "))
                if next_indent > seq_indent:
                    more, idx = _parse_mapping(lines, next_idx, next_indent)
                    for mk, mv in more.items():
                        assert mk not in obj, f"duplicate YAML mapping key {mk!r} in sequence item"
                        obj[mk] = mv
            items.append(obj)
        else:
            items.append(parse_inline_scalar(rest))
    return items, idx


def _parse_mapping_value(
    lines: list[str], idx: int, parent_indent: int, v_raw: str
) -> tuple[Any, int]:
    v_clean = _strip_yaml_comment(v_raw).strip()
    if v_clean in ("|", "|-", "|+", ">", ">-", ">+"):
        return _consume_block_scalar(lines, idx, parent_indent)
    if v_clean:
        return parse_inline_scalar(v_clean), idx
    next_idx = _skip_blank_and_comments(lines, idx)
    if next_idx < len(lines):
        next_raw = lines[next_idx]
        next_indent = len(next_raw) - len(next_raw.lstrip(" "))
        next_content = _strip_yaml_comment(next_raw[next_indent:])
        if next_indent > parent_indent:
            return _parse_block(lines, next_idx, next_indent)
        if next_indent == parent_indent and (next_content == "-" or next_content.startswith("- ")):
            return _parse_sequence(lines, next_idx, next_indent)
    return None, idx


def _parse_mapping(lines: list[str], idx: int, map_indent: int) -> tuple[dict[str, Any], int]:
    mapping: dict[str, Any] = {}
    n = len(lines)
    while idx < n:
        idx = _skip_blank_and_comments(lines, idx)
        if idx >= n:
            break
        raw = lines[idx]
        indent = len(raw) - len(raw.lstrip(" "))
        if indent < map_indent:
            break
        if indent > map_indent:
            raise AssertionError(f"unexpected indentation {indent} in mapping at line {idx + 1}")
        content = _strip_yaml_comment(raw[indent:])
        if content == "-" or content.startswith("- "):
            break
        kv = _split_key_value(content)
        assert kv is not None, f"expected `key: value` at line {idx + 1}: {raw!r}"
        k_raw, v_raw = kv
        key = _unquote_key(k_raw)
        assert key not in mapping, f"duplicate YAML mapping key {key!r} at line {idx + 1}"
        idx += 1
        val, idx = _parse_mapping_value(lines, idx, map_indent, v_raw)
        mapping[key] = val
    return mapping, idx


def parse_yaml_document(spec_text: str) -> dict[str, Any]:
    """Parse an OpenAPI YAML document into nested Python dicts/lists preserving full hierarchy."""
    lines = spec_text.splitlines()
    doc, idx = _parse_block(lines, 0, 0)
    idx = _skip_blank_and_comments(lines, idx)
    assert idx == len(lines), f"unparsed trailing YAML content at line {idx + 1}: {lines[idx]!r}"
    assert isinstance(doc, dict), "OpenAPI root document must be a YAML mapping"
    return doc


def parse_openapi_schemas(spec_text: str) -> dict[str, dict[str, Any]]:
    doc = parse_yaml_document(spec_text)
    schemas = get_nested(doc, ["components", "schemas"])
    assert isinstance(schemas, dict), "components.schemas must be a mapping"
    return schemas


def get_nested(doc: dict[str, Any], path: list[str]) -> Any:
    cur: Any = doc
    walked: list[str] = []
    for key in path:
        walked.append(key)
        assert isinstance(cur, dict) and key in cur, (
            f"missing OpenAPI path `{'.'.join(walked)}`"
        )
        cur = cur[key]
    return cur


def resolve_schema_ref(schemas: dict[str, dict[str, Any]], ref: str, path: str) -> dict[str, Any]:
    prefix = "#/components/schemas/"
    assert isinstance(ref, str) and ref.startswith(prefix), (
        f"{path}: $ref must be a local components.schemas JSON Pointer, got {ref!r}"
    )
    ref_name = ref[len(prefix) :]
    assert ref_name and "/" not in ref_name, f"{path}: invalid schema $ref {ref!r}"
    assert ref_name in schemas, f"{path}: unresolved $ref {ref!r}"
    return schemas[ref_name]


def resolve_doc_ref(doc: dict[str, Any], ref: Any, path: str) -> dict[str, Any]:
    assert isinstance(ref, str) and ref.startswith("#/"), (
        f"{path}: $ref must be a local JSON Pointer, got {ref!r}"
    )
    target: Any = doc
    for raw_seg in ref[2:].split("/"):
        seg = raw_seg.replace("~1", "/").replace("~0", "~")
        if isinstance(target, dict):
            assert seg in target, f"{path}: unresolved $ref {ref!r}"
            target = target[seg]
        elif isinstance(target, list):
            assert seg.isdigit() and (seg == "0" or not seg.startswith("0")), (
                f"{path}: invalid array index {seg!r} in $ref {ref!r}"
            )
            idx = int(seg)
            assert 0 <= idx < len(target), f"{path}: array index out of bounds in $ref {ref!r}"
            target = target[idx]
        else:
            raise AssertionError(f"{path}: cannot traverse {type(target).__name__} in $ref {ref!r}")
    assert isinstance(target, dict), f"{path}: $ref target must be an object, got {type(target).__name__}"
    return target


def verify_all_doc_refs(doc: dict[str, Any], _schemas: dict[str, dict[str, Any]]) -> None:
    """Recursively verify EVERY `$ref` anywhere in the OpenAPI document resolves cleanly against
    the full document root (supporting `#/components/parameters/...`, schemas, etc., R16#48)."""
    def walk(node: Any, path: str) -> None:
        if isinstance(node, dict):
            if "$ref" in node:
                resolve_doc_ref(doc, node["$ref"], path)
            for k, v in node.items():
                if k != "$ref":
                    walk(v, f"{path}.{k}" if path else k)
        elif isinstance(node, list):
            for idx, item in enumerate(node):
                walk(item, f"{path}[{idx}]")

    walk(doc, "")


def reject_non_finite_values(node: Any, path: str = "doc") -> None:
    """Reject non-finite floats (`.inf`, `-.inf`, `.nan`) anywhere in parsed YAML/JSON (R16#49)."""
    if isinstance(node, float) and not math.isfinite(node):
        raise AssertionError(f"{path}: non-finite float {node!r} is not JSON-representable")
    if isinstance(node, dict):
        for k, v in node.items():
            reject_non_finite_values(v, f"{path}.{k}")
    elif isinstance(node, list):
        for idx, item in enumerate(node):
            reject_non_finite_values(item, f"{path}[{idx}]")


def _reject_json_constant(token: str) -> Any:
    raise AssertionError(f"non-standard JSON numeric constant {token!r} is forbidden")


def _matches_type(value: Any, typ: str) -> bool:
    if typ == "null":
        return value is None
    if typ == "boolean":
        return isinstance(value, bool)
    if typ == "integer":
        return isinstance(value, int) and not isinstance(value, bool)
    if typ == "number":
        return (
            isinstance(value, (int, float))
            and not isinstance(value, bool)
            and (not isinstance(value, float) or math.isfinite(value))
        )
    if typ == "string":
        return isinstance(value, str)
    if typ == "array":
        return isinstance(value, list)
    if typ == "object":
        return isinstance(value, dict)
    return False


def _json_schema_equal(a: Any, b: Any) -> bool:
    if isinstance(a, bool) or isinstance(b, bool):
        return type(a) is type(b) and a == b
    if a is None or b is None:
        return a is None and b is None
    if isinstance(a, (int, float)) and isinstance(b, (int, float)):
        return a == b
    if type(a) is not type(b):
        return False
    if isinstance(a, list):
        return len(a) == len(b) and all(_json_schema_equal(x, y) for x, y in zip(a, b))
    if isinstance(a, dict):
        return a.keys() == b.keys() and all(_json_schema_equal(a[k], b[k]) for k in a)
    return a == b


def validate_value(schemas: dict[str, dict[str, Any]], schema: dict[str, Any], value: Any, path: str) -> None:
    has_ref = "$ref" in schema
    if has_ref:
        target = resolve_schema_ref(schemas, schema["$ref"], path)
        validate_value(schemas, target, value, path)
        if len(schema) == 1:
            return

    if not has_ref or "type" in schema:
        expected_type = schema.get("type")
        allowed_types = expected_type if isinstance(expected_type, list) else [expected_type]
        assert any(isinstance(t, str) and _matches_type(value, t) for t in allowed_types), (
            f"{path}: value {value!r} ({type(value).__name__}) does not match allowed types {allowed_types}"
        )

    if "enum" in schema:
        # Enforce recursive JSON Schema enum equality BEFORE scalar early returns so booleans,
        # nulls, and nested containers cannot bypass enum checks (R10#31, R11#24).
        assert any(_json_schema_equal(value, opt) for opt in schema["enum"]), (
            f"{path}: {value!r} not in enum {schema['enum']}"
        )

    if value is None or isinstance(value, bool):
        return

    if isinstance(value, dict):
        props = schema.get("properties", {})
        for req in schema.get("required", []):
            assert req in value, f"{path}: missing required key `{req}`"
        if "minProperties" in schema:
            assert len(value) >= schema["minProperties"], (
                f"{path}: len {len(value)} < minProperties {schema['minProperties']}"
            )
        if "maxProperties" in schema:
            assert len(value) <= schema["maxProperties"], (
                f"{path}: len {len(value)} > maxProperties {schema['maxProperties']}"
            )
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
        if "maximum" in schema:
            assert value <= schema["maximum"], f"{path}: {value} > maximum {schema['maximum']}"
        return

    if isinstance(value, str):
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
    doc = parse_yaml_document(spec)
    reject_non_finite_values(doc, "openapi")
    assert doc.get("openapi") == "3.1.0", "OpenAPI 3.1.0 header missing"
    assert "webhooks" in doc and isinstance(doc["webhooks"], dict), "webhooks section missing"
    webhook_desc = get_nested(doc, ["webhooks", "velaAlert", "post", "description"])
    assert isinstance(webhook_desc, str) and "X-Vela-Delivery-Id == event_id" in webhook_desc, (
        "delivery-id invariant missing from parsed webhooks.velaAlert.post.description"
    )
    # Merge Path Item (`webhooks.velaAlert.parameters`) and Operation (`post.parameters`) per
    # OpenAPI 3.1.0 Section 4.7.9, resolving `$ref` parameters and applying operation overrides
    # by `(in, name)` (case-insensitive for headers) before validating required parameters (R15#43).
    path_item = get_nested(doc, ["webhooks", "velaAlert"])
    assert isinstance(path_item, dict), "webhooks.velaAlert must be a mapping"
    raw_path_params = path_item.get("parameters", [])
    assert isinstance(raw_path_params, list), "webhooks.velaAlert.parameters must be a list"
    op_post = get_nested(doc, ["webhooks", "velaAlert", "post"])
    assert isinstance(op_post, dict), "webhooks.velaAlert.post must be a mapping"
    raw_op_params = op_post.get("parameters", [])
    assert isinstance(raw_op_params, list), "webhooks.velaAlert.post.parameters must be a list"

    def _resolve_param(entry: Any) -> dict[str, Any]:
        assert isinstance(entry, dict), f"invalid webhook parameter entry: {entry!r}"
        if "$ref" in entry:
            ref = entry["$ref"]
            assert isinstance(ref, str) and ref.startswith("#/"), f"unsupported parameter $ref: {ref!r}"
            target: Any = doc
            for seg in ref[2:].split("/"):
                seg = seg.replace("~1", "/").replace("~0", "~")
                assert isinstance(target, dict) and seg in target, f"unresolvable parameter $ref: {ref!r}"
                target = target[seg]
            assert isinstance(target, dict), f"parameter $ref target is not an object: {ref!r}"
            return target
        return entry

    def _param_key(p: dict[str, Any]) -> tuple[str, str]:
        pname = p.get("name")
        pin = p.get("in")
        assert isinstance(pname, str) and pname, f"invalid webhook parameter name: {p!r}"
        assert isinstance(pin, str) and pin in ("header", "query", "path", "cookie"), (
            f"invalid webhook parameter location: {p!r}"
        )
        return (pin, pname.lower() if pin == "header" else pname)

    merged_params: dict[tuple[str, str], dict[str, Any]] = {}
    for scope_name, raw_list in (("path_item", raw_path_params), ("operation", raw_op_params)):
        seen_in_scope: set[tuple[str, str]] = set()
        for entry in raw_list:
            param = _resolve_param(entry)
            key = _param_key(param)
            assert key not in seen_in_scope, f"duplicate webhook {scope_name} parameter {key!r}"
            seen_in_scope.add(key)
            merged_params[key] = param

    webhook_params = list(merged_params.values())
    header_params: dict[str, dict[str, Any]] = {
        p["name"].lower(): p for p in webhook_params if p.get("in") == "header"
    }
    expected_header_schemas = {
        "X-Vela-Delivery-Id": {"type": "string", "minLength": 8, "maxLength": 128},
        "X-Vela-Timestamp": {"type": "string", "pattern": "^[0-9]{10,13}$"},
        "X-Vela-Signature": {"type": "string", "pattern": "^sha256=[0-9a-f]{64}$"},
    }
    # Reject any unexpected required webhook parameter (in any location, including inherited
    # Path Item parameters) not sent by Vela; normalize header names case-insensitively (R16#48).
    required_params = {
        (p["name"].lower() if p.get("in") == "header" else p.get("name"), p.get("in"))
        for p in webhook_params
        if p.get("required") is True
    }
    expected_required_params = {(name.lower(), "header") for name in expected_header_schemas}
    assert required_params == expected_required_params, (
        f"required webhook parameters must match sender contract {sorted(expected_required_params)!r}, "
        f"got {sorted(required_params)!r}"
    )
    for req_hdr, expected_sch in expected_header_schemas.items():
        assert req_hdr.lower() in header_params, f"missing webhook header parameter {req_hdr}"
        p = header_params[req_hdr.lower()]
        assert p.get("in") == "header", f"webhook parameter {req_hdr} must have in: header"
        assert p.get("required") is True, f"webhook parameter {req_hdr} must have required: true"
        sch = p.get("schema")
        assert isinstance(sch, dict), f"webhook parameter {req_hdr} missing schema"
        # Enforce exact validation-keyword equality so extra restrictive keywords (like `enum`)
        # cannot sneak into webhook header schemas (R12#21, R13#21).
        allowed_annotations = {"title", "description", "example", "examples"}
        validation_keys = {k: v for k, v in sch.items() if k not in allowed_annotations}
        assert validation_keys == expected_sch, (
            f"webhook parameter {req_hdr}.schema validation keywords must be {expected_sch!r}, "
            f"got {validation_keys!r}"
        )

    schemas = get_nested(doc, ["components", "schemas"])
    assert isinstance(schemas, dict), "components.schemas must be a mapping"
    verify_all_doc_refs(doc, schemas)

    # Resolve public endpoint & webhook schemas through exact nested OpenAPI paths (R7#23, R8#25).
    health_schema = get_nested(
        doc, ["paths", "/healthz", "get", "responses", "200", "content", "application/json", "schema"]
    )
    stats_schema = get_nested(
        doc, ["paths", "/stats", "get", "responses", "200", "content", "application/json", "schema"]
    )
    webhook_schema = get_nested(
        doc, ["webhooks", "velaAlert", "post", "requestBody", "content", "application/json", "schema"]
    )
    assert isinstance(health_schema, dict) and "$ref" in health_schema, (
        "paths./healthz.get.responses.200.content.application/json.schema must declare $ref"
    )
    assert isinstance(stats_schema, dict) and "$ref" in stats_schema, (
        "paths./stats.get.responses.200.content.application/json.schema must declare $ref"
    )
    assert isinstance(webhook_schema, dict) and "$ref" in webhook_schema, (
        "webhooks.velaAlert.post.requestBody.content.application/json.schema must declare $ref"
    )

    for name in (
        "HealthResponse",
        "StatsResponse",
        "IngestStats",
        "StorageStats",
        "StreamSyncPosition",
        "RemoteSinkStats",
        "WebhookEvent",
        "EvidenceRef",
        "EvidenceHint",
    ):
        assert name in schemas, f"missing components.schemas.{name}"
        assert schemas[name].get("additionalProperties") is False, (
            f"{name} must disallow additionalProperties"
        )

    # Verify webhook vector HMAC, delivery ID, and full schema conformance (including nested EvidenceRef & EvidenceHint).
    v = json.loads(vec_bytes)
    hdrs = v["headers"]
    for req_hdr in ("X-Vela-Delivery-Id", "X-Vela-Timestamp", "X-Vela-Signature"):
        assert req_hdr in hdrs, f"webhook vector missing header {req_hdr}"
        validate_value(
            schemas,
            header_params[req_hdr.lower()]["schema"],
            hdrs[req_hdr],
            f"webhooks.velaAlert.headers.{req_hdr}",
        )
    # Enforce that webhook header schemas actually reject weakened/malformed runtime values (R11#25).
    neg_headers = {
        "X-Vela-Delivery-Id": ["", "short", "x" * 129],
        "X-Vela-Timestamp": ["123", "12345678901234", "123456789a"],
        "X-Vela-Signature": ["sha256=deadbeef", "sha256=" + "A" * 64, "md5=" + "0" * 64],
    }
    for req_hdr, bad_vals in neg_headers.items():
        for bad in bad_vals:
            rejected = False
            try:
                validate_value(
                    schemas,
                    header_params[req_hdr.lower()]["schema"],
                    bad,
                    f"webhooks.velaAlert.headers.{req_hdr}",
                )
            except AssertionError:
                rejected = True
            assert rejected, (
                f"webhook header schema for {req_hdr} is too weak: accepted invalid value {bad!r}"
            )
    msg = hdrs["X-Vela-Timestamp"] + "." + v["raw_body"]
    sig = "sha256=" + hmac.new(v["secret"].encode(), msg.encode(), hashlib.sha256).hexdigest()
    assert hdrs["X-Vela-Signature"] == sig, "vector HMAC mismatch"
    body = json.loads(v["raw_body"], parse_constant=_reject_json_constant)
    assert body["event_id"] == hdrs["X-Vela-Delivery-Id"], "delivery id mismatch"
    validate_value(schemas, webhook_schema, body, "webhooks.velaAlert.requestBody")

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


def check_raw_metric_contract(root: pathlib.Path, spec: str) -> None:
    doc = parse_yaml_document(spec)
    schemas = doc["components"]["schemas"]
    response = get_nested(doc, ["paths", "/v1/metrics", "post", "responses"])
    for code in ("400", "408", "413", "415", "500", "503"):
        assert response[code]["x-retryable"] is (code == "503"), f"metric retryability drift for {code}"
    assert response["503"]["headers"]["Retry-After"]["schema"]["minimum"] == 1
    assert response["200"]["headers"]["Vela-Metric-Position"] == {
        "$ref": "#/components/headers/VelaMetricPosition"
    }
    header = get_nested(doc, ["components", "headers", "VelaMetricPosition", "schema"])
    vec = json.loads((root / "spec/vectors/raw-metrics.json").read_text(encoding="utf-8"))
    validate_value(schemas, header, vec["receipt"], "Vela-Metric-Position")
    position = schemas["StorageStats"]["properties"]["raw_synced_through"]
    assert position == {"$ref": "#/components/schemas/RawMetricPosition"}
    wm = vec["raw_synced_through"]
    validate_value(schemas, position, wm, "storage.raw_synced_through")
    epoch, sequence = vec["receipt"].split(":")
    metrics = vec["request"]["resourceMetrics"][0]["scopeMetrics"][0]["metrics"]
    assert epoch == wm["epoch"] and int(sequence) <= wm["sequence"]
    assert int(sequence) == sum(len(v["dataPoints"]) for m in metrics
                                for v in m.values() if isinstance(v, dict))
    assert vec["partial_response"]["partialSuccess"]["rejectedDataPoints"] == "3"
    for bad in vec["invalid_receipts"]:
        try:
            validate_value(schemas, header, bad, "Vela-Metric-Position")
        except AssertionError:
            continue
        raise AssertionError(f"accepted invalid metric receipt {bad!r}")


def check_log_sync_receipt_contract(root: pathlib.Path, spec: str) -> None:
    doc = parse_yaml_document(spec)
    schemas = get_nested(doc, ["components", "schemas"])
    headers = get_nested(doc, ["components", "headers"])
    assert isinstance(schemas, dict) and isinstance(headers, dict)

    logs_hdr_ref = get_nested(
        doc, ["paths", "/v1/logs", "post", "responses", "200", "headers", "Vela-Log-Position"]
    )
    assert logs_hdr_ref == {"$ref": "#/components/headers/VelaLogPosition"}, (
        f"paths./v1/logs.post.responses.200.headers.Vela-Log-Position must ref VelaLogPosition, got {logs_hdr_ref!r}"
    )
    hdr_schema = get_nested(headers, ["VelaLogPosition", "schema"])
    assert isinstance(hdr_schema, dict), "components.headers.VelaLogPosition.schema missing"
    stats_schema = get_nested(
        doc, ["paths", "/stats", "get", "responses", "200", "content", "application/json", "schema"]
    )
    pos_schema = {"$ref": "#/components/schemas/StreamSyncPosition"}

    vec = json.loads((root / "spec/vectors/log-sync-receipt.json").read_text(encoding="utf-8"))
    assert vec["receipt_header_name"] == "Vela-Log-Position"
    validate_value(schemas, hdr_schema, vec["receipt_header_value"], "Vela-Log-Position")
    validate_value(schemas, pos_schema, vec["parsed_receipt"], "parsed_receipt")
    validate_value(schemas, stats_schema, vec["stats_covering_receipt"], "stats_covering_receipt")
    for idx, wm in enumerate(vec["covering_watermarks"]):
        validate_value(schemas, pos_schema, wm, f"covering_watermarks[{idx}]")
    for idx, item in enumerate(vec["non_covering_watermarks"]):
        validate_value(schemas, pos_schema, item["watermark"], f"non_covering_watermarks[{idx}]")

    for bad_hdr in vec["invalid_receipt_headers"]:
        rejected = False
        try:
            validate_value(schemas, hdr_schema, bad_hdr, "Vela-Log-Position")
        except AssertionError:
            rejected = True
        assert rejected, f"VelaLogPosition OpenAPI schema accepted invalid header {bad_hdr!r}"

    base_pos = vec["parsed_receipt"]
    neg_positions = [
        {**base_pos, "stream": "_other"},
        {**base_pos, "stream": ""},
        {**base_pos, "stream": "UPPER"},
        {**base_pos, "epoch": "short"},
        {**base_pos, "epoch": "NOTHEX0123456789abcdef0123456789"},
        {**base_pos, "generation": 0},
        {**base_pos, "end_byte": 0},
        {**base_pos, "unexpected": True},
    ]
    for bad_pos in neg_positions:
        rejected = False
        try:
            validate_value(schemas, pos_schema, bad_pos, "StreamSyncPosition")
        except AssertionError:
            rejected = True
        assert rejected, f"StreamSyncPosition OpenAPI schema accepted invalid value {bad_pos!r}"


def check_evidence_ref_contract(root: pathlib.Path, spec: str, vec_bytes: bytes) -> None:
    schemas = parse_openapi_schemas(spec)
    expected = json.loads(json.dumps(schemas["EvidenceRef"]))
    expected["properties"]["hints"]["items"] = schemas["EvidenceHint"]
    standalone = json.loads((root / "contracts/evidence-ref.json").read_text(encoding="utf-8"))
    validation = {k: v for k, v in standalone.items() if k not in {
        "$schema", "$id", "title", "description"
    }}
    assert validation == expected, "standalone EvidenceRef contract drifted from OpenAPI"
    value = json.loads(vec_bytes)["event"]["evidence_ref"]
    validate_value(schemas, standalone, value, "evidence_ref")



def check_plan_contract(root: pathlib.Path) -> None:
    plan = json.loads((root / "contracts/plan-v1.json").read_text(encoding="utf-8"))
    assert plan["$schema"] == "https://json-schema.org/draft/2020-12/schema"
    assert plan["required"] == ["version", "reduce"]
    props = plan["properties"]
    assert props["version"]["enum"] == [1]
    assert props["profile"]["enum"] == ["cel-v1"]
    reducer = props["reduce"]["additionalProperties"]["properties"]
    assert set(reducer["op"]["enum"]) == {
        "count", "count_if", "sum", "min", "max", "first", "last", "histogram"
    }
    for example in plan["examples"]:
        validate_value({}, plan, example, "PlanV1")
    for invalid in ({"version": 1, "reduce": {}},
                    {"version": 2, "reduce": {"n": {"op": "count"}}},
                    {"version": 1, "reduce": {"n": {"op": "unknown"}}}):
        try:
            validate_value({}, plan, invalid, "PlanV1")
        except AssertionError:
            continue
        raise AssertionError(f"PlanV1 accepted {invalid}")


def check_query_v1_contract(root: pathlib.Path, spec: str) -> None:
    assert "  /v1/traces:" in spec, "spec/openapi.yaml missing /v1/traces path"
    query_schema = json.loads((root / "contracts/query-v1.json").read_text(encoding="utf-8"))
    assert query_schema["$schema"] == "https://json-schema.org/draft/2020-12/schema"
    assert query_schema["properties"]["v"]["enum"] == [1]
    assert set(query_schema["properties"]["encoding"]["enum"]) == {"objects", "rows"}
    for example in query_schema["examples"]:
        validate_value({}, query_schema, example, "QueryV1")
    for invalid in (
        {"v": 2, "operation": {"op": "status"}, "range": {"from_ms": 0, "to_ms": 1000}},
        {"v": 1, "operation": {"op": "sql"}, "range": {"from_ms": 0, "to_ms": 1000}},
        {"v": 1, "operation": {"op": "status"}, "range": {"from_ms": 0, "to_ms": 1000}, "encoding": "toon"},
    ):
        try:
            validate_value({}, query_schema, invalid, "QueryV1")
        except AssertionError:
            continue
        raise AssertionError(f"QueryV1 accepted invalid payload {invalid}")


def check_stage_c_contracts(root: pathlib.Path, doc: dict[str, Any]) -> None:
    """Snapshot, join, pin and raw L0 contracts stay identical to their OpenAPI copies."""
    schemas = doc["components"]["schemas"]

    def contract(name: str) -> dict[str, Any]:
        value = json.loads((root / f"contracts/{name}.json").read_text(encoding="utf-8"))
        assert value.pop("$schema") == "https://json-schema.org/draft/2020-12/schema"
        value.pop("$id")
        return value

    def refuses(schema: dict[str, Any], label: str, values: list[Any]) -> None:
        for value in values:
            try:
                validate_value(schemas, schema, value, label)
            except AssertionError:
                continue
            raise AssertionError(f"{label} accepted {value}")

    frontier = contract("snapshot-frontier-v1")
    examples = frontier.pop("examples")
    assert frontier == schemas["SnapshotFrontierV1"], "SnapshotFrontierV1 drifted from OpenAPI"
    for example in examples:
        validate_value(schemas, frontier, example, "SnapshotFrontierV1")
        body = {k: v for k, v in example.items() if k not in {"snapshot_id", "created_ms", "pin_ids"}}
        digest = hashlib.sha256(json.dumps(body, sort_keys=True, separators=(",", ":")).encode()).hexdigest()
        assert example["snapshot_id"] == "snap_" + digest, "frontier example digest"
    refuses(frontier, "SnapshotFrontierV1", [
        examples[0] | change for change in ({"v": 2}, {"targets": []}, {"snapshot_id": "x"}, {"extra": 1})
    ])

    query = contract("query-v1")
    query.pop("examples")
    mirrored = json.loads(json.dumps(schemas["QueryV1"]))
    assert mirrored["properties"].pop("snapshot") == {"$ref": "#/components/schemas/SnapshotFrontierV1"}
    assert query["properties"].pop("snapshot")["type"] == "object"
    assert query == mirrored, "QueryV1 drifted from OpenAPI"
    operation = query["properties"]["operation"]["properties"]
    assert {"semi_join", "left_join"} <= set(operation["mode"]["enum"])
    assert operation["value_filter"]["additionalProperties"] is False

    record = contract("l0-record-v1")
    for example in record.pop("examples"):
        validate_value(schemas, record, example, "L0RecordV1")
        refuses(record, "L0RecordV1", [
            {k: v for k, v in example.items() if k != "origin"}, example | {"v": 2}, example | {"row": {}},
        ])

    streams = doc["paths"]["/v1/pins/streams"]
    release = doc["paths"]["/v1/pins/streams/{kind}/{stream}/{pin_id}"]
    assert "200" in streams["get"]["responses"]
    assert {"200", "400", "403", "404", "409", "422", "503"} <= streams["post"]["responses"].keys()
    assert {"200", "403", "404", "503"} <= release["delete"]["responses"].keys()
    pin = {"kind": "logs", "stream": "app", "min_generation": 1, "max_generation": 3}
    validate_value(schemas, schemas["StreamPinRequest"], pin | {"ttl_ms": 1000}, "StreamPinRequest")
    validate_value(schemas, schemas["StreamPin"],
                   pin | {"pin_id": "p", "created_ms": 1, "expires_ms": 2}, "StreamPin")
    refuses(schemas["StreamPinRequest"], "StreamPinRequest", [
        pin, pin | {"ttl_ms": 0}, pin | {"ttl_ms": 1, "kind": "metrics"}, pin | {"ttl_ms": 1, "stream": "../x"},
    ])


def main() -> int:
    root = pathlib.Path(__file__).resolve().parent.parent
    spec = (root / "spec/openapi.yaml").read_text(encoding="utf-8")
    vec_bytes = (root / "spec/vectors/webhook-signed.json").read_bytes()
    for crate_vec in (
        root / "rust/crates/vela-core/src/webhook_vector.json",
        root / "rust/crates/vela-server/src/webhook_vector.json",
    ):
        assert crate_vec.read_bytes() == vec_bytes, (
            f"{crate_vec} drifted from spec/vectors/webhook-signed.json"
        )

    doc = parse_yaml_document(spec)
    batch = json.loads((root / "contracts/batch-envelope-v1.json").read_text())
    assert batch.pop("$schema") == "https://json-schema.org/draft/2020-12/schema"
    examples = batch.pop("examples")
    assert batch == doc["components"]["schemas"]["BatchEnvelopeV1"]
    assert set(batch["required"]) == set(batch["properties"]) - {"source_range"} and not batch["additionalProperties"]
    for example in examples:
        validate_value({}, batch, example, "BatchEnvelopeV1")
        assert example["from_ms"] < example["to_ms"]
        assert example["payload_sha256"] == hashlib.sha256(b"{}").hexdigest()
    for route in ['query', 'capabilities', 'mcp', 'import/batch', 'relay/push', 'relay/lease', 'relay/ack', 'usage', 'usage/reconcile']:
        method = "get" if route in ("capabilities", "usage") else "post"
        assert "200" in doc["paths"]["/v1/" + route][method]["responses"]
    assert "101" in doc["paths"]["/v1/doorbell"]["get"]["responses"]
    push = doc["paths"]["/v1/relay/push"]["post"]
    assert {"application/json", "application/octet-stream", "application/zstd"} <= push["requestBody"]["content"].keys()
    assert "X-Vela-Batch-Envelope" in str(push["parameters"])
    check_plan_contract(root)
    check_stage_c_contracts(root, doc)
    rule = json.loads((root / "contracts/rule-v1.json").read_text(encoding="utf-8"))
    assert rule["$schema"] == "https://json-schema.org/draft/2020-12/schema"
    assert rule["properties"]["input"]["enum"] == ["log", "span", "metric"]
    assert rule["additionalProperties"] is False
    plan = json.loads((root / "contracts/plan-v1.json").read_text(encoding="utf-8"))
    assert plan["properties"]["populations"]["maxProperties"] == 8
    track = rule["properties"]["track"]
    assert track == plan["properties"]["track"]
    assert set(track["properties"]["pattern"]["enum"]) == {"consecutive", "without", "sequence"}
    assert track["properties"]["max_keys"]["maximum"] == 4096
    for example in rule["examples"]:
        validate_value({}, rule, example, "RuleV1")
    for change in ({"version": 2}, {"input": "unknown"}, {"unexpected": True},
                   {"windows": {}}, {"step_ms": 0}, {"severity": "info"}):
        try:
            validate_value({}, rule, rule["examples"][0] | change, "RuleV1")
        except AssertionError:
            continue
        raise AssertionError(f"RuleV1 accepted {change}")
    validate_spec_contract(spec, vec_bytes)
    check_evidence_ref_contract(root, spec, vec_bytes)
    check_query_v1_contract(root, spec)
    check_log_sync_receipt_contract(root, spec)
    check_raw_metric_contract(root, spec)
    return 0


if __name__ == "__main__":
    sys.exit(main())
