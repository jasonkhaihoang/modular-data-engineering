from __future__ import annotations

from importlib import resources

import yaml
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from shipping_mart.generate import LOCODE_SET


class ContractBreach(Exception):
    pass


def load_contract(name: str) -> dict:
    text = (resources.files("shipping_mart.contracts.specs") / f"{name}.yaml").read_text()
    return yaml.safe_load(text)


def _reject(df: DataFrame, condition, reason: str) -> DataFrame:
    return df.filter(condition).withColumn("reason_code", F.lit(reason))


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
    nulls = _reject(df, F.col("locode").isNull(), "null_key")
    non_null = df.filter(F.col("locode").isNotNull())
    bad_loc = _reject(non_null, ~F.col("locode").isin(sorted(LOCODE_SET)), "invalid_locode")
    valid = non_null.filter(F.col("locode").isin(sorted(LOCODE_SET)))
    quarantine = nulls.unionByName(bad_loc, allowMissingColumns=True)
    return valid, quarantine


def _enforce_events(df: DataFrame) -> tuple[DataFrame, DataFrame]:
    pk = _pk(df)
    nulls = _reject(df, F.col(pk).isNull(), "null_key")
    non_null = df.filter(F.col(pk).isNotNull())
    bad_loc = _reject(non_null, _bad_locode(non_null), "invalid_locode")
    ok_loc = non_null.filter(~_bad_locode(non_null))
    bad_teu = _reject(ok_loc, _bad_teu(ok_loc), "bad_teu")
    valid = ok_loc.filter(~_bad_teu(ok_loc))
    quarantine = nulls.unionByName(bad_loc, allowMissingColumns=True).unionByName(
        bad_teu, allowMissingColumns=True
    )
    return valid, quarantine


def _bad_locode(df: DataFrame):
    cols = [c for c in ("port", "origin", "dest") if c in df.columns]
    if not cols:
        return F.lit(False)
    cond = ~F.col(cols[0]).isin(sorted(LOCODE_SET))
    for c in cols[1:]:
        cond = cond | ~F.col(c).isin(sorted(LOCODE_SET))
    return cond


def _bad_teu(df: DataFrame):
    cols = [c for c in ("teu", "capacity_teu") if c in df.columns]
    if not cols:
        return F.lit(False)
    cond = F.col(cols[0]).isNull() | (F.col(cols[0]) <= 0)
    for c in cols[1:]:
        cond = cond | F.col(c).isNull() | (F.col(c) <= 0)
    return cond


def assert_product(df: DataFrame, name: str) -> None:
    try:
        contract = load_contract(name)
    except FileNotFoundError:
        raise ValueError(f"unknown product contract: {name}")
    _require_columns(df, contract, name)
    if "total_teu" in df.columns and df.filter(F.col("total_teu") < 0).count():
        raise ContractBreach(f"{name}: negative total_teu")


SILVER_KEYS = {
    "vessels": ["vessel_id"],
    "voyages": ["voyage_id"],
    "container_events": ["event_id"],
}


def audit_silver(df: DataFrame, name: str, valid_locodes: list[str] | None = None) -> list[str]:
    reasons: list[str] = []
    keys = SILVER_KEYS.get(name)
    if keys is None:
        raise ValueError(f"unknown silver entity: {name}")
    pk = keys[0]
    locodes = valid_locodes if valid_locodes is not None else sorted(LOCODE_SET)
    n = df.count()
    if df.filter(F.col(pk).isNull()).count():
        reasons.append(f"null_{pk}")
    if df.select(pk).distinct().count() != n:
        reasons.append(f"duplicate_{pk}")
    if "vessel_id" in df.columns and name != "vessels":
        if df.filter(F.col("vessel_id").isNull()).count():
            reasons.append("null_vessel_id")
    teus = [c for c in ("teu", "capacity_teu") if c in df.columns]
    for c in teus:
        if df.filter(F.col(c).isNull() | (F.col(c) <= 0)).count():
            reasons.append(f"bad_{c}")
    loc_cols = [c for c in ("port", "origin", "dest") if c in df.columns]
    for c in loc_cols:
        if df.filter(~F.col(c).isin(locodes)).count():
            reasons.append(f"invalid_{c}")
    if "arr_actual" in df.columns and "dep_actual" in df.columns:
        if df.filter(
            F.col("arr_actual").isNotNull()
            & F.col("dep_actual").isNotNull()
            & (F.col("arr_actual") < F.col("dep_actual"))
        ).count():
            reasons.append("arr_before_dep")
    return reasons
