from __future__ import annotations

from importlib import resources

import yaml
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from finance.generate import (
    CREDIT_RATINGS,
    CURRENCIES,
    DISCREPANCY_CODES,
    DISCREPANCY_REASONS_BY_CODE,
    DOC_TYPES,
)


class ContractBreach(Exception):
    pass


KNOWN_SOURCES = ("source_trade_finance",)
KNOWN_PRODUCTS = (
    "gold_lc_exposure",
    "gold_portfolio_summary",
    "gold_document_discrepancies_and_causes",
)
PK_BY_TABLE = {
    "applicants": "applicant_id",
    "letters_of_credit": "lc_id",
    "presentations": "presentation_id",
}
NON_NEGATIVE = (
    "lc_count",
    "presentation_count",
    "discrepancy_count",
    "total_issued",
    "total_drawn",
    "issued_amount",
    "drawn_amount",
)
PERCENT = ("utilization_pct", "discrepancy_rate_pct")


def load_contract(name: str) -> dict:
    text = (resources.files("finance.contracts.specs") / f"{name}.yaml").read_text()
    return yaml.safe_load(text)


def _table_for(df: DataFrame) -> str:
    cols = set(df.columns)
    if "presentation_id" in cols:
        return "presentations"
    if "lc_id" in cols:
        return "letters_of_credit"
    if "applicant_id" in cols:
        return "applicants"
    raise ValueError(f"no finance source table for columns {df.columns}")


def _required_columns(contract: dict, table: str) -> list[str]:
    for entry in contract.get("schema", []):
        if entry.get("name") == table:
            return [
                c["name"] for c in entry.get("columns", []) if c.get("required", False)
            ]
    return []


def _require_columns(df: DataFrame, contract: dict, table: str) -> None:
    missing = [c for c in _required_columns(contract, table) if c not in df.columns]
    if missing:
        raise ContractBreach(f"{contract.get('id')}: {table} missing columns {missing}")


def _not_in(col: str, values) -> F.Column:
    return F.col(col).isNull() | ~F.col(col).isin(sorted(values))


def _valid_discrepancy_reason() -> F.Column:
    reason_ok = F.lit(False)
    for code, reasons in DISCREPANCY_REASONS_BY_CODE.items():
        if code == "NONE":
            combo = (F.col("discrepancy_code") == code) & F.col(
                "discrepancy_reason"
            ).isNull()
        else:
            combo = (
                (F.col("discrepancy_code") == code)
                & F.col("discrepancy_reason").isNotNull()
                & F.col("discrepancy_reason").isin(sorted(reasons))
            )
        reason_ok = reason_ok | combo
    return reason_ok


def _enforce(df: DataFrame, table: str) -> tuple[DataFrame, DataFrame]:
    pk = PK_BY_TABLE[table]
    rules: list[tuple[str, F.Column]] = [("null_key", F.col(pk).isNull())]
    if table == "letters_of_credit":
        rules.append(("null_key", F.col("applicant_id").isNull()))
    if table == "presentations":
        rules.append(("null_key", F.col("lc_id").isNull()))
    if "credit_rating" in df.columns:
        rules.append(("invalid_rating", _not_in("credit_rating", CREDIT_RATINGS)))
    if "currency" in df.columns:
        rules.append(("invalid_currency", _not_in("currency", CURRENCIES)))
    if "doc_type" in df.columns:
        rules.append(("invalid_doc_type", _not_in("doc_type", DOC_TYPES)))
    if "discrepancy_code" in df.columns:
        rules.append(
            ("invalid_discrepancy_code", _not_in("discrepancy_code", DISCREPANCY_CODES))
        )
    if "discrepancy_code" in df.columns and "discrepancy_reason" in df.columns:
        rules.append(("invalid_discrepancy_reason", ~_valid_discrepancy_reason()))
    if "amount" in df.columns:
        rules.append(
            ("bad_amount", F.col("amount").isNull() | (F.col("amount") <= 0))
        )
    timestamp_cols = [
        c for c in ("presented_date", "issue_date", "expiry_date") if c in df.columns
    ]
    if timestamp_cols:
        cond = F.lit(False)
        for col in timestamp_cols:
            cond = cond | F.try_to_timestamp(F.col(col)).isNull()
        rules.append(("bad_timestamp", cond))
    if table == "letters_of_credit":
        rules.append(
            (
                "expiry_before_issue",
                F.try_to_timestamp(F.col("expiry_date"))
                < F.try_to_timestamp(F.col("issue_date")),
            )
        )
    valid = df
    rejects: list[DataFrame] = []
    for reason, condition in rules:
        condition = F.coalesce(condition, F.lit(False))
        bad = valid.filter(condition).withColumn("reason_code", F.lit(reason))
        rejects.append(bad)
        valid = valid.filter(~condition)
    quarantine = rejects[0]
    for frame in rejects[1:]:
        quarantine = quarantine.unionByName(frame, allowMissingColumns=True)
    if not rejects:
        quarantine = valid.limit(0).withColumn("reason_code", F.lit("rejected"))
    return valid, quarantine


def enforce_source(df: DataFrame, name: str) -> tuple[DataFrame, DataFrame]:
    if name not in KNOWN_SOURCES:
        raise ValueError(f"unknown source contract: {name}")
    contract = load_contract(name)
    table = _table_for(df)
    _require_columns(df, contract, table)
    return _enforce(df, table)


def assert_product(df: DataFrame, name: str) -> None:
    if name not in KNOWN_PRODUCTS:
        raise ValueError(f"unknown product contract: {name}")
    contract = load_contract(name)
    _require_columns(df, contract, name)
    for column in NON_NEGATIVE:
        if column in df.columns and df.filter(F.col(column) < 0).count():
            raise ContractBreach(f"{name}: negative {column}")
    for column in PERCENT:
        if column in df.columns and df.filter(
            (F.col(column) < 0) | (F.col(column) > 100)
        ).count():
            raise ContractBreach(f"{name}: {column} out of bounds")
    if name == "gold_document_discrepancies_and_causes":
        invalid = df.filter(
            F.col("presentation_id").isNull()
            | F.col("presented_date").isNull()
            | ~F.col("doc_type").isin(sorted(DOC_TYPES))
            | ~F.col("discrepancy_code").isin(sorted(DISCREPANCY_CODES))
            | ~_valid_discrepancy_reason()
        ).count()
        if invalid:
            raise ContractBreach(f"{name}: invalid discrepancy fact row")
