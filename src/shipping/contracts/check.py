from __future__ import annotations

from importlib import resources

import yaml
from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

from data_platform.contract_gate import ContractBreach, split_by_rules
from shipping.generate import LOCODE_SET


def load_contract(name: str) -> dict:
    text = (resources.files("shipping.contracts.specs") / f"{name}.yaml").read_text()
    return yaml.safe_load(text)


KNOWN_PKS = ("event_id", "voyage_id", "vessel_id", "locode")


def _pk(df: DataFrame) -> str:
    for c in KNOWN_PKS:
        if c in df.columns:
            return c
    raise ValueError(f"no known primary key in columns {df.columns}")


KNOWN_SOURCES = ("source_cppi", "source_container_events")


def enforce_source(df: DataFrame, name: str) -> tuple[DataFrame, DataFrame]:
    if name not in KNOWN_SOURCES:
        raise ValueError(f"unknown source contract: {name}")
    contract = load_contract(name)
    _require_columns(df, contract, _table_for(df))
    if name == "source_cppi":
        return _enforce_cppi(df)
    return _enforce_events(df)


def _table_for(df: DataFrame) -> str:
    pk = _pk(df)
    return {"locode": "cppi", "vessel_id": "vessels", "voyage_id": "voyages"}.get(
        pk, "container_events"
    )


def _require_columns(df: DataFrame, contract: dict, table: str) -> None:
    required = _required_columns(contract, table)
    missing = [c for c in required if c not in df.columns]
    if missing:
        raise ContractBreach(f"{contract.get('id')}: {table} missing columns {missing}")


def _required_columns(contract: dict, table: str) -> list[str]:
    for entry in contract.get("schema", []):
        if entry.get("name") == table:
            return [
                c["name"] for c in entry.get("columns", []) if c.get("required", False)
            ]
    return []


def _enforce_cppi(df: DataFrame) -> tuple[DataFrame, DataFrame]:
    return split_by_rules(
        df,
        [("null_key", F.col("locode").isNull()), ("invalid_locode", _bad_locode("locode"))],
    )


def _enforce_events(df: DataFrame) -> tuple[DataFrame, DataFrame]:
    rules = [("null_key", F.col(_pk(df)).isNull())]
    rules += [
        ("invalid_locode", _bad_locode(c)) for c in ("port", "origin", "dest") if c in df.columns
    ]
    rules += [("bad_teu", F.col(c) <= 0) for c in ("teu", "capacity_teu") if c in df.columns]
    return split_by_rules(df, rules)


def _bad_locode(column: str) -> Column:
    """Null for a missing code, which `split_by_rules` rejects; not for a plain filter."""
    return ~F.col(column).isin(sorted(LOCODE_SET))


def assert_product(df: DataFrame, name: str) -> None:
    try:
        contract = load_contract(name)
    except FileNotFoundError:
        raise ValueError(f"unknown product contract: {name}")
    _require_columns(df, contract, name)
    if "total_teu" in df.columns and df.filter(F.col("total_teu") < 0).count():
        raise ContractBreach(f"{name}: negative total_teu")
