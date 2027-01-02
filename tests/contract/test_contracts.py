"""AC-3, TC-12, TC-13, TC-17, TC-18: ODCS YAMLs parse, validate, and drive enforcement (mutation-proven)."""

import pytest

import shipping.contracts.check as check_mod
from shipping.contracts.check import (
    ContractBreach,
    assert_product,
    enforce_source,
    load_contract,
)

CONTRACTS = [
    "source_cppi",
    "source_container_events",
    "gold_port_performance",
    "gold_voyage_economics",
    "gold_container_journeys",
]


@pytest.mark.parametrize("name", CONTRACTS)
@pytest.mark.tc("TC-17")
def test_contract_parses_with_required_sections(name):
    c = load_contract(name)
    assert c["apiVersion"].startswith("v3.2")
    assert c["kind"] == "DataContract"
    for section in ("fundamentals", "schema", "quality", "sla", "team", "roles", "support"):
        assert section in c, f"{name} missing {section}"


@pytest.mark.tc("TC-17")
def test_contract_ids_unique():
    ids = [load_contract(n)["id"] for n in CONTRACTS]
    assert len(set(ids)) == len(CONTRACTS)


@pytest.mark.tc("TC-12")
def test_enforce_source_quarantines_bad_locode(spark):
    df = spark.createDataFrame(
        [("E1", "C1", "Y1", "SGSIN", "LOAD", "2024-01-01T00:00:00", 2), ("E2", "C2", "Y1", "XXXXX", "LOAD", "2024-01-01T00:00:00", 2)],
        ["event_id", "container_id", "voyage_id", "port", "event_type", "event_time", "teu"],
    )
    valid, q = enforce_source(df, "source_container_events")
    assert valid.count() == 1
    assert q.filter("reason_code = 'invalid_locode'").count() == 1


_EVENT = "event_id string, container_id string, voyage_id string, port string, event_type string, event_time string, teu int"
_VOYAGE = "voyage_id string, vessel_id string, origin string, dest string, dep_planned string, dep_actual string, arr_planned string, arr_actual string"
_TIMES = ("2024-01-01T00:00:00",) * 4


@pytest.mark.parametrize(
    ("source", "key", "schema", "rows", "reasons"),
    [
        (
            "source_container_events",
            "event_id",
            _EVENT,
            [
                ("ok", "C1", "Y1", "SGSIN", "LOAD", "2024-01-01T00:00:00", 2),
                ("null_port", "C1", "Y1", None, "LOAD", "2024-01-01T00:00:00", 2),
                ("bad_port", "C1", "Y1", "XXXXX", "LOAD", "2024-01-01T00:00:00", 2),
                ("null_teu", "C1", "Y1", "SGSIN", "LOAD", "2024-01-01T00:00:00", None),
                ("zero_teu", "C1", "Y1", "SGSIN", "LOAD", "2024-01-01T00:00:00", 0),
                ("bad_both", "C1", "Y1", None, "LOAD", "2024-01-01T00:00:00", 0),
                (None, "C1", "Y1", None, "LOAD", "2024-01-01T00:00:00", 0),
            ],
            {
                "null_port": "invalid_locode",
                "bad_port": "invalid_locode",
                "null_teu": "bad_teu",
                "zero_teu": "bad_teu",
                "bad_both": "invalid_locode",
                None: "null_key",
            },
        ),
        (
            "source_container_events",
            "voyage_id",
            _VOYAGE,
            [
                ("ok", "V1", "SGSIN", "NLRTM", *_TIMES),
                ("null_origin", "V1", None, "NLRTM", *_TIMES),
                ("null_dest", "V1", "SGSIN", None, *_TIMES),
                ("bad_dest", "V1", "SGSIN", "XXXXX", *_TIMES),
                (None, "V1", "SGSIN", "NLRTM", *_TIMES),
            ],
            {
                "null_origin": "invalid_locode",
                "null_dest": "invalid_locode",
                "bad_dest": "invalid_locode",
                None: "null_key",
            },
        ),
        (
            "source_container_events",
            "vessel_id",
            "vessel_id string, imo string, capacity_teu int",
            [("ok", "I1", 10), ("null_teu", "I1", None), (None, "I1", 10)],
            {"null_teu": "bad_teu", None: "null_key"},
        ),
        (
            "source_cppi",
            "locode",
            "locode string, year int, rank int, updated_at string",
            [
                ("SGSIN", 2024, 1, "2024-01-01"),
                ("XXXXX", 2024, 2, "2024-01-01"),
                (None, 2024, 3, "2024-01-01"),
            ],
            {"XXXXX": "invalid_locode", None: "null_key"},
        ),
    ],
)
@pytest.mark.tc("TC-102")
def test_every_shipping_row_is_valid_or_quarantined(spark, source, key, schema, rows, reasons):
    valid, q = enforce_source(spark.createDataFrame(rows, schema), source)
    assert [r[key] for r in valid.collect()] == [rows[0][0]]
    assert sorted((str(r[key]), r["reason_code"]) for r in q.collect()) == sorted(
        (str(k), v) for k, v in reasons.items()
    )


@pytest.mark.tc("TC-12")
def test_enforce_source_missing_yaml_column_raises(spark):
    df = spark.createDataFrame(
        [("E1", "C1", "Y1", "SGSIN", "LOAD", "2024-01-01T00:00:00", 2)],
        ["event_id", "container_id", "voyage_id", "port", "event_type", "event_time", "teu"],
    )
    with pytest.raises(ContractBreach, match="source_container_events.*container_events.*teu"):
        enforce_source(df.drop("teu"), "source_container_events")


@pytest.mark.tc("TC-13")
def test_yaml_drives_source_gate_without_code_change(spark, monkeypatch):
    df = spark.createDataFrame(
        [("E1", "C1", "Y1", "SGSIN", "LOAD", "2024-01-01T00:00:00", 2)],
        ["event_id", "container_id", "voyage_id", "port", "event_type", "event_time", "teu"],
    )
    valid, _ = enforce_source(df, "source_container_events")
    assert valid.count() == 1

    real_load = check_mod.load_contract

    def patched(name):
        c = real_load(name)
        if name == "source_container_events":
            for entry in c["schema"]:
                if entry["name"] == "container_events":
                    entry["columns"].append(
                        {"name": "new_field", "type": "string", "required": True}
                    )
        return c

    monkeypatch.setattr(check_mod, "load_contract", patched)
    with pytest.raises(ContractBreach, match=r"source_container_events.*new_field"):
        enforce_source(df, "source_container_events")


@pytest.mark.tc("TC-18")
def test_yaml_drives_product_gate_without_code_change(spark, monkeypatch):
    df = spark.createDataFrame(
        [("SGSIN", "2024-01-01", 1, 10, 5.0, 100.0)],
        ["locode", "month", "vessel_calls", "total_teu", "avg_dwell_hrs", "on_time_pct"],
    )
    assert_product(df, "gold_port_performance")

    real_load = check_mod.load_contract

    def patched(name):
        c = real_load(name)
        if name == "gold_port_performance":
            for entry in c["schema"]:
                if entry["name"] == "gold_port_performance":
                    entry["columns"].append(
                        {"name": "extra_metric", "type": "number", "required": True}
                    )
        return c

    monkeypatch.setattr(check_mod, "load_contract", patched)
    with pytest.raises(ContractBreach, match=r"gold_port_performance.*extra_metric"):
        assert_product(df, "gold_port_performance")


@pytest.mark.tc("TC-12")
def test_enforce_source_unknown_contract(spark):
    df = spark.createDataFrame([("a",)], ["x"])
    with pytest.raises(ValueError, match="unknown source contract"):
        enforce_source(df, "source_nope")


@pytest.mark.tc("TC-18")
def test_assert_product_unknown_contract(spark):
    df = spark.createDataFrame([("a",)], ["x"])
    with pytest.raises(ValueError, match="unknown product contract"):
        assert_product(df, "gold_nope")


@pytest.mark.tc("TC-18")
def test_assert_product_ok_and_missing_column(spark):
    df = spark.createDataFrame(
        [("SGSIN", "2024-01-01", 1, 10, 5.0, 100.0)],
        ["locode", "month", "vessel_calls", "total_teu", "avg_dwell_hrs", "on_time_pct"],
    )
    assert_product(df, "gold_port_performance")
    with pytest.raises(ContractBreach, match="missing columns"):
        assert_product(df.drop("total_teu"), "gold_port_performance")


@pytest.mark.tc("TC-18")
def test_assert_product_rejects_negative_teu(spark):
    df = spark.createDataFrame(
        [("SGSIN", "2024-01-01", 1, -5, 5.0, 100.0)],
        ["locode", "month", "vessel_calls", "total_teu", "avg_dwell_hrs", "on_time_pct"],
    )
    with pytest.raises(ContractBreach, match="negative total_teu"):
        assert_product(df, "gold_port_performance")
