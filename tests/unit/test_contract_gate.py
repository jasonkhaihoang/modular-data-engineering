"""TC-102 (AC-2): the shared contract gate accounts for every row."""

import pytest
from pyspark.sql import functions as F

from data_platform.contract_gate import ContractBreach, split_by_rules
from finance.contracts import check as finance_check
from shipping.contracts import check as shipping_check


@pytest.mark.tc("TC-102")
def test_each_row_is_valid_or_rejected_once_with_its_first_failed_rule(spark):
    df = spark.createDataFrame(
        [("good", 1), ("null", None), ("low", -1), (None, None)], "id string, amount int"
    )
    valid, rejected = split_by_rules(
        df, [("null_key", F.col("id").isNull()), ("bad_amount", F.col("amount") <= 0)]
    )
    assert valid.columns == ["id", "amount"]
    assert [r["id"] for r in valid.collect()] == ["good"]
    assert {r["id"]: r["reason_code"] for r in rejected.collect()} == {
        "null": "bad_amount",  # the rule is null, so it cannot prove the row is good
        "low": "bad_amount",
        None: "null_key",
    }


@pytest.mark.tc("TC-102")
def test_domains_share_one_breach_type():
    assert finance_check.ContractBreach is shipping_check.ContractBreach is ContractBreach
