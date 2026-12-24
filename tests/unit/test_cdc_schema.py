"""TC-56: ODCS→Avro schema helpers, structural validation and alignment logic (pure)."""

import pytest

from data_platform.cdc.schema import (
    alignment_errors,
    avro_schema_from_odcs,
    odcs_table_columns,
    row_avro_schema,
    validate_record,
)

CONTRACT = {
    "id": "source_demo",
    "schema": [
        {
            "name": "demo",
            "columns": [
                {"name": "id", "type": "string", "required": True},
                {"name": "amount", "type": "number"},
                {"name": "count", "type": "integer"},
                {"name": "at", "type": "timestamp", "required": True},
                {"name": "day", "type": "date"},
                {"name": "flag", "type": "boolean"},
            ],
        }
    ],
}

GOOD = {
    "id": "D1",
    "amount": 1.5,
    "count": 2,
    "at": 1700000000000000,
    "day": 19700,
    "flag": True,
}


@pytest.mark.tc("TC-56")
def test_row_schema_maps_odcs_types_and_requiredness():
    schema = row_avro_schema(CONTRACT, "demo", namespace="demo")
    fields = {field["name"]: field for field in schema["fields"]}
    assert [field["name"] for field in schema["fields"]] == [
        "id",
        "amount",
        "count",
        "at",
        "day",
        "flag",
    ]
    assert fields["id"]["type"] == "string"
    assert fields["amount"]["type"] == ["null", "double"]
    assert fields["amount"]["default"] is None
    assert fields["count"]["type"] == ["null", "long"]
    assert fields["at"]["type"] == {"type": "long", "logicalType": "timestamp-micros"}
    assert fields["day"]["type"] == ["null", {"type": "int", "logicalType": "date"}]
    assert fields["flag"]["type"] == ["null", "boolean"]
    envelope = avro_schema_from_odcs(CONTRACT, "demo", namespace="demo")
    after = next(f for f in envelope["fields"] if f["name"] == "after")
    assert after["type"][0] == "null"
    assert [f["name"] for f in after["type"][1]["fields"]] == [
        "id",
        "amount",
        "count",
        "at",
        "day",
        "flag",
    ]


@pytest.mark.tc("TC-56")
def test_validate_record_reports_structural_breaches():
    schema = row_avro_schema(CONTRACT, "demo", namespace="demo")
    assert validate_record(GOOD, schema) == []
    missing = dict(GOOD)
    missing.pop("id")
    assert validate_record(missing, schema) == ["missing_field:id"]
    assert validate_record({**GOOD, "extra": 1}, schema) == ["unknown_field:extra"]
    assert validate_record({**GOOD, "id": None}, schema) == ["null_required:id"]
    assert validate_record({**GOOD, "count": "two"}, schema) == ["bad_type:count"]


@pytest.mark.tc("TC-56")
def test_odcs_table_columns_and_alignment_errors():
    with pytest.raises(KeyError):
        odcs_table_columns(CONTRACT, "missing")
    registered = row_avro_schema(CONTRACT, "demo", namespace="demo")
    assert alignment_errors(CONTRACT, "demo", registered, namespace="demo") == []

    missing = {
        "type": "record",
        "name": "After",
        "fields": [f for f in registered["fields"] if f["name"] != "flag"],
    }
    assert any("missing_field" in error for error in alignment_errors(CONTRACT, "demo", missing))

    extra = {
        "type": "record",
        "name": "After",
        "fields": registered["fields"] + [{"name": "extra", "type": "string"}],
    }
    assert any("unknown_field" in error for error in alignment_errors(CONTRACT, "demo", extra))

    reordered = {
        "type": "record",
        "name": "After",
        "fields": list(reversed(registered["fields"])),
    }
    assert "field_order_mismatch" in alignment_errors(CONTRACT, "demo", reordered)

    wrong_type = {
        "type": "record",
        "name": "After",
        "fields": [
            {**field, "type": "string"} if field["name"] == "count" else field
            for field in registered["fields"]
        ],
    }
    assert any(
        "type_mismatch:count" in error
        for error in alignment_errors(CONTRACT, "demo", wrong_type)
    )

    nullable_required = {
        "type": "record",
        "name": "After",
        "fields": [
            {**field, "type": ["null", "string"], "default": None}
            if field["name"] == "id"
            else field
            for field in registered["fields"]
        ],
    }
    assert "null_required:id" in alignment_errors(CONTRACT, "demo", nullable_required)
