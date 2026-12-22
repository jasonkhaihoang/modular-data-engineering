"""Avro schemas derived from ODCS source contracts, validation and wire encoding.

The ODCS source contract is the source of truth for the CDC row shape: column
names, order, types and required flags map 1:1 to Avro record fields. The
Debezium envelope wraps ``before``/``after`` row records with ``op``, ``ts_ms``
and the ``source`` coordinates, and the value is framed with the Confluent
wire header (magic byte + schema id) so Apicurio's ccompat API can resolve it.
"""

from __future__ import annotations

import io
import json
import re
from typing import Any

MAGIC_BYTE = 0

_VALID_ENTITY = re.compile(r"[^A-Za-z0-9_]")


class CompatibilityError(ValueError):
    """A new Avro schema is not backward compatible with the registered one."""


def _sanitize(name: str) -> str:
    cleaned = _VALID_ENTITY.sub("_", name)
    if not cleaned or cleaned[0].isdigit():
        cleaned = f"_{cleaned}"
    return cleaned


def _avro_type(odcs_type: str) -> Any:
    kind = (odcs_type or "string").strip().lower()
    if kind in ("string", "text", "varchar"):
        return "string"
    if kind in ("integer", "int"):
        return "long"
    if kind in ("number", "float", "double", "decimal"):
        return "double"
    if kind in ("boolean", "bool"):
        return "boolean"
    if kind in ("timestamp", "datetime"):
        return {"type": "long", "logicalType": "timestamp-micros"}
    if kind == "date":
        return {"type": "int", "logicalType": "date"}
    return "string"


def odcs_table_columns(contract: dict, table: str) -> list[dict]:
    """Columns of one source table from an ODCS contract (preserving contract order)."""
    for entry in contract.get("schema", []):
        if entry.get("name") == table:
            return list(entry.get("columns", []))
    raise KeyError(f"contract {contract.get('id')!r} has no schema entry {table!r}")


def row_avro_schema(
    contract: dict, table: str, namespace: str | None = None, *, record_name: str | None = None
) -> dict:
    """Avro record schema for one ODCS source table row.

    Required columns map to non-null Avro types; optional columns map to
    ``["null", T]`` with default null. Field order follows the contract.
    """
    domain = namespace or str(contract.get("id", "source")).replace("source_", "")
    schema_name = record_name or _sanitize(table)
    fields: list[dict] = []
    for column in odcs_table_columns(contract, table):
        avro_type = _avro_type(column.get("type", "string"))
        required = bool(column.get("required", False))
        if required:
            fields.append({"name": column["name"], "type": avro_type})
        else:
            fields.append(
                {"name": column["name"], "type": ["null", avro_type], "default": None}
            )
    return {
        "type": "record",
        "name": schema_name,
        "namespace": f"{domain}.cdc" if domain else "cdc",
        "fields": fields,
    }


def avro_schema_from_odcs(contract: dict, table: str, *, namespace: str | None = None) -> dict:
    """Debezium envelope Avro value schema aligned with one ODCS source table."""
    row_schema = row_avro_schema(contract, table, namespace)
    table_name = row_schema["name"]
    ns = row_schema["namespace"]
    row_ref = {
        "type": "record",
        "name": f"{table_name}Row",
        "namespace": ns,
        "fields": row_schema["fields"],
    }
    return {
        "type": "record",
        "name": f"{table_name}Envelope",
        "namespace": ns,
        "fields": [
            {"name": "before", "type": ["null", row_ref], "default": None},
            {
                "name": "after",
                "type": [
                    "null",
                    {
                        "type": "record",
                        "name": f"{table_name}After",
                        "namespace": ns,
                        "fields": row_schema["fields"],
                    },
                ],
                "default": None,
            },
            {
                "name": "source",
                "type": {
                    "type": "record",
                    "name": "Source",
                    "namespace": ns,
                    "fields": [
                        {"name": "db", "type": "string"},
                        {"name": "schema", "type": ["null", "string"], "default": None},
                        {"name": "table", "type": "string"},
                        {"name": "lsn", "type": ["null", "long"], "default": None},
                        {"name": "ts_ms", "type": ["null", "long"], "default": None},
                    ],
                },
            },
            {"name": "op", "type": "string"},
            {"name": "ts_ms", "type": "long"},
        ],
    }


def canonical_schema(schema: dict) -> str:
    return json.dumps(schema, sort_keys=True, separators=(",", ":"))


# --- Debezium 2.x Postgres envelope (wire layout matching the connector) ------


def debezium_envelope_schema(
    contract: dict, table: str, namespace: str | None = None
) -> dict:
    """Avro schema matching Debezium 2.x Postgres envelope wire layout.

    Debezium auto-registers its own envelope (``Envelope`` with ``before``/
    ``after`` row records, ``source``, ``transaction``, ``op``, ``ts_ms``,
    ``ts_us``, ``ts_ns``); its registered schema references the Source record
    by name without defining it. This local definition mirrors the connector
    wire layout so the streaming decoder can read Debezium-framed values
    without needing a complete registry schema; the row fields still come from
    the ODCS contract.
    """
    row_schema = row_avro_schema(contract, table, namespace)
    table_name = _sanitize(table)
    ns = row_schema["namespace"]
    row_fields = row_schema["fields"]
    source_fields = [
        {"name": "version", "type": "string"},
        {"name": "connector", "type": "string"},
        {"name": "name", "type": "string"},
        {"name": "ts_ms", "type": "long"},
        {"name": "snapshot", "type": ["string", "null"]},
        {"name": "db", "type": "string"},
        {"name": "sequence", "type": ["null", "string"], "default": None},
        {"name": "ts_us", "type": ["null", "long"], "default": None},
        {"name": "ts_ns", "type": ["null", "long"], "default": None},
        {"name": "schema", "type": "string"},
        {"name": "table", "type": "string"},
        {"name": "txId", "type": ["null", "long"], "default": None},
        {"name": "lsn", "type": ["null", "long"], "default": None},
        {"name": "xmin", "type": ["null", "long"], "default": None},
    ]
    return {
        "type": "record",
        "name": "Envelope",
        "namespace": f"debezium.{table_name}",
        "fields": [
            {
                "name": "before",
                "type": [
                    "null",
                    {"type": "record", "name": "Value", "fields": row_fields},
                ],
                "default": None,
            },
            {"name": "after", "type": ["null", "Value"], "default": None},
            {
                "name": "source",
                "type": {
                    "type": "record",
                    "name": "io.debezium.connector.postgresql.Source",
                    "fields": source_fields,
                },
            },
            {
                "name": "transaction",
                "type": [
                    "null",
                    {
                        "type": "record",
                        "name": "block",
                        "namespace": "event",
                        "fields": [
                            {"name": "id", "type": "string"},
                            {"name": "total_order", "type": "long"},
                            {"name": "data_collection_order", "type": "long"},
                        ],
                    },
                ],
                "default": None,
            },
            {"name": "op", "type": "string"},
            {"name": "ts_ms", "type": ["null", "long"], "default": None},
            {"name": "ts_us", "type": ["null", "long"], "default": None},
            {"name": "ts_ns", "type": ["null", "long"], "default": None},
        ],
    }


def _collect_records(node, found: dict[str, dict]) -> None:
    if isinstance(node, dict):
        if node.get("type") == "record" and isinstance(node.get("name"), str):
            found[node["name"]] = node
        for value in node.values():
            _collect_records(value, found)
    elif isinstance(node, list):
        for value in node:
            _collect_records(value, found)


def _resolve_after_record(schema: dict) -> dict:
    after_type = None
    for field in schema.get("fields", []):
        if field.get("name") == "after":
            after_type = field.get("type")
            break
    if after_type is None:
        if schema.get("type") == "record":
            return schema
        raise KeyError("schema has no `after` field")
    if isinstance(after_type, list):
        branches = [b for b in after_type if b != "null"]
        after_type = branches[0] if branches else None
    if isinstance(after_type, dict):
        return after_type
    found: dict[str, dict] = {}
    _collect_records(schema, found)
    if after_type in found:
        return found[after_type]
    for name, record in found.items():
        if name.split(".")[-1] == after_type:
            return record
    raise KeyError(f"cannot resolve after record {after_type!r}")


def row_fields_from_schema(schema: dict) -> list[dict]:
    """Fields of the row record (`after`) of a registered Avro schema."""
    return list(_resolve_after_record(schema).get("fields", []))


def _avro_base_type(node: Any) -> str:
    if isinstance(node, list):
        branches = [b for b in node if b != "null"]
        node = branches[0] if branches else "null"
    if isinstance(node, dict):
        kind = node.get("type")
        if isinstance(kind, dict):
            return _avro_base_type(kind)
        if isinstance(kind, list):
            return _avro_base_type(kind)
        return str(kind)
    return str(node)


def _allows_null(node: Any) -> bool:
    if isinstance(node, list):
        return any(branch == "null" or _allows_null(branch) for branch in node)
    if isinstance(node, dict):
        kind = node.get("type")
        if isinstance(kind, list):
            return "null" in kind
        return kind == "null"
    return node == "null"


_ALIGN_COMPATIBLE = {
    "string": {"string"},
    "long": {"int", "long"},
    "double": {"float", "double", "int", "long"},
    "boolean": {"boolean"},
    "int": {"int", "long"},
    "timestamp-micros": {"long", "int"},
    "timestamp-millis": {"long", "int"},
}


def alignment_errors(
    contract: dict, table: str, registered_schema: dict, namespace: str | None = None
) -> list[str]:
    """ODCS source contract ↔ registered Avro row (`after`) field alignment.

    Checks field names/order and compatible base types (Avro promotions such as
    Debezium `int` → ODCS integer `long` are accepted) and that required ODCS
    columns are non-null in the registered row record.
    """
    expected = row_avro_schema(contract, table, namespace)["fields"]
    actual = row_fields_from_schema(registered_schema)
    errors: list[str] = []
    expected_names = [f["name"] for f in expected]
    actual_names = [f["name"] for f in actual]
    if expected_names != actual_names:
        missing = [n for n in expected_names if n not in actual_names]
        extra = [n for n in actual_names if n not in expected_names]
        if missing:
            errors.append(f"missing_field:{missing}")
        if extra:
            errors.append(f"unknown_field:{extra}")
        if not missing and not extra:
            errors.append("field_order_mismatch")
        return errors
    for expected_field, actual_field in zip(expected, actual):
        expected_type = _avro_base_type(expected_field["type"])
        actual_type = _avro_base_type(actual_field["type"])
        compatible = _ALIGN_COMPATIBLE.get(expected_type, {expected_type})
        if actual_type not in compatible:
            errors.append(
                f"type_mismatch:{expected_field['name']}:{expected_type}!={actual_type}"
            )
        required = "default" not in expected_field
        if required and _allows_null(actual_field["type"]):
            errors.append(f"null_required:{expected_field['name']}")
    return errors


# --- validation -------------------------------------------------------------


def _allows_null(schema: Any) -> bool:
    if isinstance(schema, list):
        return any(_branch_allows_null(branch) for branch in schema)
    if isinstance(schema, dict):
        kind = schema.get("type")
        return kind == "null" or (isinstance(kind, list) and "null" in kind)
    return schema == "null"


def _branch_allows_null(branch: Any) -> bool:
    if branch == "null":
        return True
    if isinstance(branch, dict):
        return branch.get("type") == "null"
    return False


def _value_matches(value: Any, schema: Any) -> bool:
    if isinstance(schema, list):
        return any(_value_matches(value, branch) for branch in schema)
    if isinstance(schema, dict):
        kind = schema.get("type")
        if kind == "record":
            if not isinstance(value, dict):
                return False
            allowed = {f["name"] for f in schema.get("fields", [])}
            return set(value) <= allowed
        if kind == "array":
            return isinstance(value, list)
        if kind == "map":
            return isinstance(value, dict)
        return _value_matches(value, kind)
    if schema == "null":
        return value is None
    if schema == "string":
        return isinstance(value, str)
    if schema == "boolean":
        return isinstance(value, bool)
    if schema == "int":
        return isinstance(value, int) and not isinstance(value, bool)
    if schema == "long":
        return isinstance(value, int) and not isinstance(value, bool)
    if schema in ("float", "double"):
        return isinstance(value, (int, float)) and not isinstance(value, bool)
    if schema == "bytes":
        return isinstance(value, (bytes, bytearray))
    return True


def validate_record(record: Any, schema: dict, path: str = "") -> list[str]:
    """Structural validation against an Avro record schema.

    Returns a list of human-readable breach codes such as
    ``missing_field:locode``, ``null_required:amount``, ``unknown_field:x`` or
    ``bad_type:teu``. Empty list means the record conforms.
    """
    errors: list[str] = []
    if not isinstance(record, dict):
        return [f"bad_type:{path or 'record'}"]

    def walk(value: Any, node: Any, prefix: str) -> None:
        if isinstance(node, list):
            non_null = [branch for branch in node if branch != "null"]
            if value is None:
                if any(branch == "null" for branch in node):
                    return
                errors.append(f"null_required:{prefix}")
                return
            for branch in non_null:
                if not validate_inner(value, branch, prefix, errors):
                    return
            errors.append(f"bad_type:{prefix}")
            return
        if isinstance(node, dict) and node.get("type") == "record":
            validate_inner(value, node, prefix, errors, outer=True)
            return
        if value is None:
            errors.append(f"null_required:{prefix}")
            return
        if not _value_matches(value, node):
            errors.append(f"bad_type:{prefix}")

    def validate_inner(
        value: Any, node: Any, prefix: str, sink: list[str], *, outer: bool = False
    ) -> bool:
        if isinstance(node, str):
            if _value_matches(value, node):
                return True
            sink.append(f"bad_type:{prefix}")
            return False
        if isinstance(node, list):
            return _validate_with(value, node, prefix, sink)
        if isinstance(node, dict) and node.get("type") == "record":
            if not isinstance(value, dict):
                sink.append(f"bad_type:{prefix}")
                return False
            fields = node.get("fields", [])
            names = {f["name"] for f in fields}
            for name in value:
                if name not in names:
                    sink.append(f"unknown_field:{prefix + '.' + name if prefix else name}")
            for field in fields:
                name = field["name"]
                child = f"{prefix}.{name}" if prefix else name
                if name not in value:
                    if "default" not in field:
                        sink.append(f"missing_field:{child}")
                    continue
                if value[name] is None and not _allows_null(field["type"]):
                    sink.append(f"null_required:{child}")
                    continue
                if value[name] is not None:
                    _validate_with(value[name], field["type"], child, sink)
            return True
        if isinstance(node, dict):
            return validate_inner(value, node.get("type"), prefix, sink)
        return True

    def _validate_with(value: Any, node: Any, prefix: str, sink: list[str]) -> bool:
        if isinstance(node, list):
            if value is None:
                if any(_branch_allows_null(branch) for branch in node):
                    return True
                sink.append(f"null_required:{prefix}")
                return False
            non_null = [branch for branch in node if not _branch_allows_null(branch)]
            for branch in non_null:
                trial: list[str] = []
                if validate_inner(value, branch, prefix, trial):
                    return True
            sink.append(f"bad_type:{prefix}")
            return False
        if value is None:
            if node == "null" or (isinstance(node, dict) and node.get("type") == "null"):
                return True
            sink.append(f"null_required:{prefix}")
            return False
        return validate_inner(value, node, prefix, sink)

    if schema.get("type") == "record":
        validate_inner(record, schema, path, errors)
    else:
        walk(record, schema, path)
    return errors


# --- wire encoding ----------------------------------------------------------


def _parsed(schema: dict):
    import fastavro

    return fastavro.parse_schema(json.loads(json.dumps(schema)))


def encode_value(schema: dict, record: dict) -> bytes:
    """Avro binary encode one record (no wire header)."""
    import fastavro

    buffer = io.BytesIO()
    fastavro.schemaless_writer(buffer, _parsed(schema), record)
    return buffer.getvalue()


def decode_value(schema: dict, payload: bytes) -> dict:
    """Avro binary decode one record (no wire header)."""
    import fastavro

    return fastavro.schemaless_reader(io.BytesIO(payload), _parsed(schema))


def encode_confluent(schema: dict, schema_id: int, record: dict) -> bytes:
    """Confluent wire format: magic byte 0 + big-endian schema id + Avro payload."""
    return bytes([MAGIC_BYTE]) + int(schema_id).to_bytes(4, "big") + encode_value(schema, record)


def decode_confluent(schema: dict, payload: bytes) -> tuple[int, dict]:
    """Decode Confluent-framed Avro; returns ``(schema_id, record)``."""
    if len(payload) < 5 or payload[0] != MAGIC_BYTE:
        raise ValueError("not a Confluent-framed Avro payload")
    schema_id = int.from_bytes(payload[1:5], "big")
    return schema_id, decode_value(schema, payload[5:])


# --- schema evolution compatibility -----------------------------------------


_PROMOTIONS = {
    "int": {"long", "float", "double"},
    "long": {"float", "double"},
    "float": {"double"},
    "string": {"bytes"},
    "bytes": {"string"},
}


def _branches(schema: Any) -> list:
    return schema if isinstance(schema, list) else [schema]


def _base_type(node: Any) -> str:
    if isinstance(node, dict):
        kind = node.get("type")
        return kind if isinstance(kind, str) else "union"
    return str(node)


def _writer_to_reader(writer: Any, reader: Any, path: str, errors: list[str]) -> None:
    """Check that a reader schema can read values written with the writer schema."""
    reader_branches = _branches(reader)
    writer_branches = _branches(writer)
    if any(_branch_is_null(branch) for branch in writer_branches):
        if not any(_branch_is_null(branch) for branch in reader_branches):
            errors.append(f"null_removed:{path}")
            writer_branches = [b for b in writer_branches if not _branch_is_null(b)]
    for w_branch in writer_branches:
        if _branch_is_null(w_branch):
            continue
        ok = any(_single_compatible(w_branch, r_branch, path, []) for r_branch in reader_branches if not _branch_is_null(r_branch))
        if not ok:
            errors.append(f"incompatible_type:{path}")

def _branch_is_null(branch: Any) -> bool:
    return branch == "null" or (isinstance(branch, dict) and branch.get("type") == "null")


def _single_compatible(writer: Any, reader: Any, path: str, errors: list[str]) -> bool:
    if isinstance(writer, str) and isinstance(reader, str):
        if writer == reader:
            return True
        if reader in _PROMOTIONS.get(writer, set()):
            return True
        errors.append(f"incompatible_type:{path} ({writer} -> {reader})")
        return False
    if isinstance(writer, dict) and isinstance(reader, dict):
        w_kind, r_kind = writer.get("type"), reader.get("type")
        if w_kind == "record" and r_kind == "record":
            return _reader_can_read_record(writer, reader, path, errors)
        if w_kind == "enum" and r_kind == "enum":
            missing = set(writer.get("symbols", [])) - set(reader.get("symbols", []))
            if missing:
                errors.append(f"enum_symbols_removed:{path}")
                return False
            return True
        if isinstance(w_kind, str) and isinstance(r_kind, str):
            return _single_compatible(w_kind, r_kind, path, errors)
        if isinstance(r_kind, list):
            ok = any(_single_compatible(writer, branch, path, []) for branch in r_kind)
            if not ok:
                errors.append(f"incompatible_type:{path}")
            return ok
    if isinstance(writer, str) and isinstance(reader, dict):
        return _single_compatible(writer, reader.get("type"), path, errors)
    if isinstance(writer, dict) and isinstance(reader, str):
        return _single_compatible(writer.get("type"), reader, path, errors)
    errors.append(f"incompatible_type:{path}")
    return False


def _reader_can_read_record(writer: dict, reader: dict, path: str, errors: list[str]) -> bool:
    ok = True
    reader_fields = {f["name"]: f for f in reader.get("fields", [])}
    writer_fields = {f["name"]: f for f in writer.get("fields", [])}
    for name, w_field in writer_fields.items():
        child = f"{path}.{name}" if path else name
        if name in reader_fields:
            sub: list[str] = []
            _writer_to_reader(w_field["type"], reader_fields[name]["type"], child, sub)
            errors.extend(sub)
            ok = ok and not sub
    for name, r_field in reader_fields.items():
        if name not in writer_fields and "default" not in r_field:
            child = f"{path}.{name}" if path else name
            errors.append(f"new_field_without_default:{child}")
            ok = False
    return ok


def compatibility_errors(old_schema: dict, new_schema: dict) -> list[str]:
    """Backward-compatibility breaches: reading old data with the new schema.

    Backward compatible evolution allows adding fields with defaults and
    removing fields; it rejects removing nullability, changing field types
    (except Avro promotions such as int→long) and adding required fields.
    """
    errors: list[str] = []
    if (
        isinstance(old_schema, dict)
        and old_schema.get("type") == "record"
        and isinstance(new_schema, dict)
        and new_schema.get("type") == "record"
    ):
        _reader_can_read_record(old_schema, new_schema, "", errors)
    else:
        _writer_to_reader(old_schema, new_schema, "", errors)
    return errors


def is_backward_compatible(old_schema: dict, new_schema: dict) -> bool:
    return not compatibility_errors(old_schema, new_schema)
