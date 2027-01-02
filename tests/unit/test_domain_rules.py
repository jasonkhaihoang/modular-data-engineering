"""TC-84: canonical domain rules equal dbt project vars/schema vocabularies."""

from __future__ import annotations

from pathlib import Path

import pytest
import yaml

from finance import rules as finance_rules
from shipping import rules as shipping_rules

REPO = Path(__file__).resolve().parents[2]


@pytest.mark.tc("TC-84")
def test_shipping_rules_match_dbt_vars_and_mutation_fails():
    document = yaml.safe_load((REPO / "dbt" / "shipping" / "dbt_project.yml").read_text())
    assert shipping_rules.dbt_var_mismatches(document) == []
    mutated = yaml.safe_load(yaml.safe_dump(document))
    mutated["vars"]["locodes"] = mutated["vars"]["locodes"][:-1]
    assert shipping_rules.dbt_var_mismatches(mutated) == ["locodes"]


@pytest.mark.tc("TC-84")
def test_finance_rules_match_dbt_vars_and_mutation_fails():
    document = yaml.safe_load((REPO / "dbt" / "finance" / "dbt_project.yml").read_text())
    assert finance_rules.dbt_var_mismatches(document) == []
    mutated = yaml.safe_load(yaml.safe_dump(document))
    mutated["vars"]["doc_types"] = ["INVOICE"]
    assert finance_rules.dbt_var_mismatches(mutated) == ["doc_types"]


@pytest.mark.tc("TC-84")
@pytest.mark.parametrize("layer", ["silver", "gold"])
def test_finance_rules_match_every_dbt_schema_vocabulary(layer):
    expected = {
        "currency": finance_rules.CURRENCIES,
        "credit_rating": finance_rules.CREDIT_RATINGS,
        "doc_type": finance_rules.DOC_TYPES,
        "discrepancy_code": finance_rules.DISCREPANCY_CODES,
        "discrepancy_reason": finance_rules.DISCREPANCY_REASONS,
    }
    schema = yaml.safe_load(
        (REPO / "dbt" / "finance" / "models" / layer / "schema.yml").read_text()
    )
    found = {
        (model["name"], column["name"]): tuple(test["accepted_values"]["values"])
        for model in schema["models"]
        for column in model.get("columns", [])
        for test in column.get("data_tests", [])
        if isinstance(test, dict) and "accepted_values" in test and column["name"] in expected
    }
    assert {"doc_type", "discrepancy_code", "discrepancy_reason"} <= {c for _, c in found}
    assert found == {key: expected[key[1]] for key in found}
