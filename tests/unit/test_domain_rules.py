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
def test_finance_rules_match_dbt_vars_schema_and_mutation_fails():
    document = yaml.safe_load((REPO / "dbt" / "finance" / "dbt_project.yml").read_text())
    assert finance_rules.dbt_var_mismatches(document) == []
    mutated = yaml.safe_load(yaml.safe_dump(document))
    mutated["vars"]["doc_types"] = ["INVOICE"]
    assert finance_rules.dbt_var_mismatches(mutated) == ["doc_types"]

    schema = yaml.safe_load(
        (REPO / "dbt" / "finance" / "models" / "gold" / "schema.yml").read_text()
    )
    tests = schema["models"][2]["columns"][2]["data_tests"]
    doc_values = next(t["accepted_values"]["values"] for t in tests if isinstance(t, dict) and "accepted_values" in t)
    assert doc_values == list(finance_rules.DOC_TYPES)
