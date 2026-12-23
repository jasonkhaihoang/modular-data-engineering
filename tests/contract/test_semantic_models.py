"""AC-27, TC-67: canonical Apache Ossie shipping models and platform validation.

The shipping Ossie models are domain-owned inputs in `semantic/shipping/`. The
platform validates the canonical Ossie contract and the domain coverage contract
(views, datasets, dimensions, metrics, AI context) before any Cube model is
generated.
"""

from __future__ import annotations

import copy
import importlib
import importlib.metadata
import json
import re
import sqlite3
from pathlib import Path

import pytest
import yaml

from data_platform.semantic import (
    CONVERTER_COMMIT,
    CONVERTER_PACKAGE,
    CONVERTER_REPOSITORY,
    CONVERTER_SUBDIRECTORY,
    SemanticError,
    validate_domain,
    validate_model,
)

REPO = Path(__file__).resolve().parents[2]
SEMANTIC = REPO / "semantic"

# Required shipping coverage from docs/design/domains/shipping.md §2 and §5:
# every gold/RT product, its grain/dimensions and its KPI metrics.
REQUIRED_SHIPPING = {
    "shipping_port_performance": {
        "dataset": "gold.port_performance",
        "dimensions": {"locode", "month"},
        "metrics": {"vessel_calls", "total_teu", "avg_dwell_hrs", "on_time_pct"},
    },
    "shipping_voyage_economics": {
        "dataset": "gold.voyage_economics",
        "dimensions": {"voyage_id", "vessel_id", "lane"},
        "metrics": {"utilization_pct", "delay_hrs", "teu_proxy"},
    },
    "shipping_container_journeys": {
        "dataset": "gold.container_journeys",
        "dimensions": {"container_id", "origin", "dest"},
        "metrics": {"transship_count", "total_dwell_hrs"},
    },
    "shipping_port_performance_rt": {
        "dataset": "gold.port_performance_rt",
        "dimensions": {"locode", "month"},
        "metrics": {"vessel_calls", "total_teu", "avg_dwell_hrs", "on_time_pct"},
    },
}


def _contract() -> dict:
    return yaml.safe_load((SEMANTIC / "shipping" / "contract.yaml").read_text())


def _model(view: str) -> dict:
    return yaml.safe_load((SEMANTIC / "shipping" / f"{view}.ossie.yaml").read_text())


def _write_domain(tmp_path: Path, models: dict[str, object], contract: dict | None = None) -> Path:
    semantic_root = tmp_path / "semantic"
    root = semantic_root / "shipping"
    root.mkdir(parents=True)
    contract = contract if contract is not None else _contract()
    (root / "contract.yaml").write_text(yaml.safe_dump(contract, sort_keys=False))
    for view, doc in models.items():
        text = doc if isinstance(doc, str) else yaml.safe_dump(doc, sort_keys=False)
        (root / f"{view}.ossie.yaml").write_text(text)
    return semantic_root


def _declared_dimensions(document: dict) -> set[str]:
    return {
        field["name"]
        for dataset in document["datasets"]
        for field in dataset.get("fields") or []
        if "dimension" in field
    }


def _declared_metrics(document: dict) -> set[str]:
    names = {
        metric["name"]
        for dataset in document["datasets"]
        for metric in dataset.get("metrics") or []
    }
    names |= {metric["name"] for metric in document.get("metrics") or []}
    return names


def test_pinned_converter_commit_is_recorded_and_installed():
    """FR-18, AC-27: the Apache Ossie Cube converter pin is recorded and matches the install."""
    repository = f"{CONVERTER_REPOSITORY}.git"
    pin = (
        f"{CONVERTER_PACKAGE} @ git+{repository}@{CONVERTER_COMMIT}"
        f"#subdirectory={CONVERTER_SUBDIRECTORY}"
    )
    pyproject = (REPO / "pyproject.toml").read_text()
    assert pin in pyproject

    converter = importlib.import_module("ossie_cube")
    assert callable(converter.convert_ossie_to_cube)
    distribution = importlib.metadata.distribution(CONVERTER_PACKAGE)
    direct_url = distribution.read_text("direct_url.json")
    if direct_url:
        metadata = json.loads(direct_url)
        assert metadata["url"] == repository
        assert metadata["subdirectory"] == CONVERTER_SUBDIRECTORY
        assert metadata["vcs_info"]["commit_id"] == CONVERTER_COMMIT


@pytest.mark.tc("TC-67")
def test_shipping_models_satisfy_domain_contract():
    """TC-67, AC-27: every shipping Ossie model validates and is loaded for generation."""
    models = validate_domain("shipping", semantic_root=SEMANTIC)
    assert [m.view for m in models] == sorted(REQUIRED_SHIPPING)
    assert {m.dataset for m in models} == {
        spec["dataset"] for spec in REQUIRED_SHIPPING.values()
    }


@pytest.mark.tc("TC-67")
def test_shipping_models_cover_every_gold_and_rt_dataset():
    """TC-67, AC-27: the shipping model set covers all gold and RT products."""
    models = validate_domain("shipping", semantic_root=SEMANTIC)
    assert {m.dataset for m in models} == {
        "gold.port_performance",
        "gold.voyage_economics",
        "gold.container_journeys",
        "gold.port_performance_rt",
    }
    for model in models:
        assert model.source == f"{{catalog}}.{model.dataset}"


@pytest.mark.tc("TC-67")
def test_shipping_models_declare_required_dimensions_and_kpi_metrics():
    """TC-67, AC-27: every required shipping dimension and KPI metric is declared in Ossie."""
    models = {m.view: m for m in validate_domain("shipping", semantic_root=SEMANTIC)}
    assert set(models) == set(REQUIRED_SHIPPING)
    for view, spec in REQUIRED_SHIPPING.items():
        document = models[view].document
        assert models[view].dataset == spec["dataset"], view
        assert spec["dimensions"] <= _declared_dimensions(document), view
        assert spec["metrics"] <= _declared_metrics(document), view
        assert document.get("ai_context"), f"{view} has no AI context"


@pytest.mark.tc("TC-67")
def test_shipping_models_are_environment_agnostic():
    """TC-67, AC-27: domain Ossie input carries the catalog token, never a fixed catalog."""
    for view in REQUIRED_SHIPPING:
        raw = (SEMANTIC / "shipping" / f"{view}.ossie.yaml").read_text()
        assert "shipping_dev" not in raw, view
        assert "shipping_test" not in raw, view
        assert "shipping_prod" not in raw, view
        for dataset in _model(view)["datasets"]:
            assert dataset["source"].startswith("{catalog}.gold."), view


def _related_model() -> dict:
    document = _model("shipping_port_performance")
    extra = copy.deepcopy(document["datasets"][0])
    extra["name"] = "shipping_gold_port_performance_extra"
    extra["source"] = "{catalog}.gold.port_performance_extra"
    extra.pop("metrics", None)
    document["datasets"].append(extra)
    document["relationships"] = [
        {
            "name": "ports_to_extra",
            "from": "shipping_gold_port_performance",
            "to": "shipping_gold_port_performance_extra",
            "from_columns": ["locode", "month"],
            "to_columns": ["locode", "month"],
            "cardinality": "ManyToOne",
        }
    ]
    return document


@pytest.mark.tc("TC-67")
def test_valid_model_with_relationships_and_model_metric_passes_validation():
    """TC-67, AC-27: a valid composite relationship and model-scoped metric pass validation."""
    document = _related_model()
    document["metrics"] = [
        {
            "name": "calls_per_extra_port",
            "expression": {
                "sql": (
                    "AGG(shipping_gold_port_performance.vessel_calls) "
                    "/ COUNT(DISTINCT shipping_gold_port_performance_extra.locode)"
                )
            },
            "description": "Dataset-scoped metric evaluated across related datasets.",
            "datatype": "Float",
        }
    ]
    assert validate_model(document, domain="shipping") == "shipping_port_performance"


@pytest.mark.tc("TC-67")
def test_model_metric_referencing_dataset_metric_without_agg_fails_validation():
    """TC-67, AC-27: a model metric must reference a dataset metric through AGG(dataset.metric)."""
    document = _related_model()
    document["metrics"] = [
        {
            "name": "calls_bare",
            "expression": {"sql": "SUM(shipping_gold_port_performance.vessel_calls)"},
            "description": "Broken metric reference.",
            "datatype": "Float",
        }
    ]
    with pytest.raises(SemanticError, match="AGG"):
        validate_model(document, domain="shipping")


@pytest.mark.tc("TC-67")
def test_missing_required_view_fails_validation(tmp_path):
    """TC-67, AC-27: a required shipping view with no Ossie model fails validation."""
    models = {view: _model(view) for view in REQUIRED_SHIPPING if view != "shipping_container_journeys"}
    root = _write_domain(tmp_path, models)
    with pytest.raises(SemanticError, match="shipping_container_journeys"):
        validate_domain("shipping", semantic_root=root)


@pytest.mark.tc("TC-67")
def test_missing_required_dataset_fails_validation(tmp_path):
    """TC-67, AC-27: a product pointing at the wrong gold dataset fails validation."""
    models = {view: _model(view) for view in REQUIRED_SHIPPING}
    models["shipping_voyage_economics"]["datasets"][0]["source"] = "{catalog}.gold.other"
    root = _write_domain(tmp_path, models)
    with pytest.raises(SemanticError, match="gold.voyage_economics"):
        validate_domain("shipping", semantic_root=root)


@pytest.mark.tc("TC-67")
def test_missing_required_dimension_fails_validation(tmp_path):
    """TC-67, AC-27: dropping a required dimension fails validation."""
    models = {view: _model(view) for view in REQUIRED_SHIPPING}
    dataset = models["shipping_voyage_economics"]["datasets"][0]
    dataset["fields"] = [field for field in dataset["fields"] if field["name"] != "lane"]
    root = _write_domain(tmp_path, models)
    with pytest.raises(SemanticError, match="lane"):
        validate_domain("shipping", semantic_root=root)


@pytest.mark.tc("TC-67")
def test_missing_required_metric_fails_validation(tmp_path):
    """TC-67, AC-27: dropping a required KPI metric fails validation."""
    models = {view: _model(view) for view in REQUIRED_SHIPPING}
    dataset = models["shipping_voyage_economics"]["datasets"][0]
    dataset["metrics"] = [m for m in dataset["metrics"] if m["name"] != "delay_hrs"]
    root = _write_domain(tmp_path, models)
    with pytest.raises(SemanticError, match="delay_hrs"):
        validate_domain("shipping", semantic_root=root)


@pytest.mark.tc("TC-67")
def test_missing_ai_context_fails_validation():
    """TC-67, AC-27: the canonical contract requires model AI context."""
    document = _model("shipping_port_performance")
    del document["ai_context"]
    with pytest.raises(SemanticError, match="ai_context"):
        validate_model(document, domain="shipping")


@pytest.mark.tc("TC-67")
def test_unknown_relationship_dataset_fails_validation():
    """TC-67, AC-27: a relationship naming an unknown dataset is broken."""
    document = _model("shipping_port_performance")
    document["relationships"] = [
        {
            "name": "ports_to_missing",
            "from": "shipping_gold_port_performance",
            "to": "missing_dataset",
            "from_columns": ["locode"],
            "to_columns": ["locode"],
        }
    ]
    with pytest.raises(SemanticError, match="missing_dataset"):
        validate_model(document, domain="shipping")


@pytest.mark.tc("TC-67")
def test_broken_relationship_columns_fail_validation():
    """TC-67, AC-27: a relationship column that is not a declared field is broken."""
    document = _model("shipping_port_performance")
    extra = copy.deepcopy(document["datasets"][0])
    extra["name"] = "shipping_gold_extra"
    extra["source"] = "{catalog}.gold.extra"
    extra.pop("metrics", None)
    document["datasets"].append(extra)
    document["relationships"] = [
        {
            "name": "ports_to_extra",
            "from": "shipping_gold_port_performance",
            "to": "shipping_gold_extra",
            "from_columns": ["locode"],
            "to_columns": ["not_a_field"],
        }
    ]
    with pytest.raises(SemanticError, match="not_a_field"):
        validate_model(document, domain="shipping")


@pytest.mark.tc("TC-67")
def test_multi_dataset_model_without_relationship_fails_validation():
    """TC-67, AC-27: a multi-dataset model missing a relationship fails validation."""
    document = _model("shipping_port_performance")
    extra = copy.deepcopy(document["datasets"][0])
    extra["name"] = "shipping_gold_extra"
    extra["source"] = "{catalog}.gold.extra"
    extra.pop("metrics", None)
    document["datasets"].append(extra)
    with pytest.raises(SemanticError, match="relationship"):
        validate_model(document, domain="shipping")


@pytest.mark.tc("TC-67")
def test_duplicate_metric_fails_validation():
    """TC-67, AC-27: a duplicate metric name is rejected."""
    document = _model("shipping_port_performance")
    metrics = document["datasets"][0]["metrics"]
    metrics.append(copy.deepcopy(metrics[0]))
    with pytest.raises(SemanticError, match="duplicate metric"):
        validate_model(document, domain="shipping")


@pytest.mark.tc("TC-67")
def test_unknown_field_reference_in_metric_fails_validation():
    """TC-67, AC-27: a metric referencing an undeclared field is rejected."""
    document = _model("shipping_port_performance")
    document["datasets"][0]["metrics"][0]["expression"]["sql"] = "SUM(vessel_calls)"
    with pytest.raises(SemanticError, match="vessel_calls"):
        validate_model(document, domain="shipping")


@pytest.mark.tc("TC-67")
def test_unknown_model_metric_field_fails_validation():
    """TC-67, AC-27: a model-scoped metric referencing an unknown field is rejected."""
    document = _model("shipping_port_performance")
    document["metrics"] = [
        {
            "name": "bad_metric",
            "expression": {"sql": "SUM(shipping_gold_port_performance.not_a_field)"},
            "description": "Broken model metric.",
            "datatype": "Float",
        }
    ]
    with pytest.raises(SemanticError, match="not_a_field"):
        validate_model(document, domain="shipping")


@pytest.mark.tc("TC-67")
@pytest.mark.parametrize(
    ("label", "mutate", "message"),
    [
        (
            "legacy-wrapper",
            lambda doc: {"semantic_model": [doc]},
            "unsupported root key|semantic_model",
        ),
        ("wrong-version", lambda doc: {**doc, "version": "0.1.0"}, "version"),
        ("missing-datasets", lambda doc: {k: v for k, v in doc.items() if k != "datasets"}, "datasets"),
        (
            "hardcoded-catalog",
            lambda doc: {**doc, "datasets": [{**doc["datasets"][0], "source": "shipping_dev.gold.port_performance"}]},
            "catalog",
        ),
        (
            "unknown-field-key",
            lambda doc: {
                **doc,
                "datasets": [
                    {
                        **doc["datasets"][0],
                        "fields": [{**doc["datasets"][0]["fields"][0], "not_a_key": 1}],
                    }
                ],
            },
            "not_a_key",
        ),
        (
            "malformed-expression",
            lambda doc: {
                **doc,
                "datasets": [
                    {
                        **doc["datasets"][0],
                        "metrics": [
                            {**doc["datasets"][0]["metrics"][0], "expression": {"sql": "SUM("}}
                        ],
                    }
                ],
            },
            "expression",
        ),
    ],
)
def test_malformed_or_unsupported_ossie_fails_validation(label, mutate, message):
    """TC-67, AC-27: malformed or unsupported Ossie input fails validation."""
    document = mutate(_model("shipping_port_performance"))
    with pytest.raises(SemanticError, match=message):
        validate_model(document, domain="shipping")


# --- Finance Ossie coverage and semantic rules (TC-67, TC-78, AC-27) -----------

REQUIRED_FINANCE = {
    "finance_lc_exposure": {
        "dataset": "gold.lc_exposure",
        "dimensions": {"applicant_id", "country", "credit_rating", "currency"},
        "metrics": {"lc_count", "total_issued", "total_drawn", "utilization_pct"},
    },
    "finance_portfolio_summary": {
        "dataset": "gold.portfolio_summary",
        "dimensions": {"month", "currency"},
        "metrics": {"lc_count", "issued_amount", "drawn_amount", "utilization_pct"},
    },
    "finance_document_discrepancies": {
        "dataset": "gold.document_discrepancies_and_causes",
        "dimensions": {"presented_date", "doc_type"},
        "metrics": {"presentation_count", "discrepancy_count", "discrepancy_rate_pct"},
    },
    "finance_discrepancy_causes": {
        "dataset": "gold.document_discrepancies_and_causes",
        "dimensions": {
            "presented_date",
            "doc_type",
            "discrepancy_code",
            "discrepancy_reason",
        },
        "metrics": {"presentation_count", "discrepancy_count", "discrepancy_rate_pct"},
    },
    "finance_document_late_presentation_ops_rt": {
        "dataset": "gold.document_late_presentation_ops_rt",
        "dimensions": {
            "presentation_id",
            "lc_id",
            "doc_type",
            "presented_date",
            "discrepancy_code",
            "discrepancy_reason",
            "shipping_line_responsible",
            "requires_buyer_waiver",
        },
        "metrics": {"late_presentation_count", "late_presentation_amount"},
    },
}

# Allowed discrepancy_reason values per discrepancy_code from docs/design/domains/finance.md §1/§3.
ALLOWED_REASONS = {
    "LATE_PRESENTATION": {"SELLER_PROCESS", "CARRIER_DELAY", "PORT_DELAY", "UNKNOWN"},
    "AMOUNT_MISMATCH": {"SELLER_PROCESS", "UNKNOWN"},
    "MISSING_DOCUMENT": {"SELLER_PROCESS", "UNKNOWN"},
}


def _finance_contract() -> dict:
    return yaml.safe_load((SEMANTIC / "finance" / "contract.yaml").read_text())


def _finance_model(view: str) -> dict:
    return yaml.safe_load((SEMANTIC / "finance" / f"{view}.ossie.yaml").read_text())


def _write_finance_domain(
    tmp_path: Path, models: dict[str, object], contract: dict | None = None
) -> Path:
    semantic_root = tmp_path / "semantic"
    root = semantic_root / "finance"
    root.mkdir(parents=True)
    contract = contract if contract is not None else _finance_contract()
    (root / "contract.yaml").write_text(yaml.safe_dump(contract, sort_keys=False))
    for view, doc in models.items():
        text = doc if isinstance(doc, str) else yaml.safe_dump(doc, sort_keys=False)
        (root / f"{view}.ossie.yaml").write_text(text)
    return semantic_root


def _finance_field_sql(view: str, name: str) -> str:
    for dataset in _finance_model(view)["datasets"]:
        for field in dataset.get("fields") or []:
            if field["name"] == name:
                return field["expression"]["sql"]
    raise AssertionError(f"{view}: field '{name}' is not declared")


def _finance_metric_sql(view: str, name: str) -> str:
    for dataset in _finance_model(view)["datasets"]:
        for metric in dataset.get("metrics") or []:
            if metric["name"] == name:
                return metric["expression"]["sql"]
    for metric in _finance_model(view).get("metrics") or []:
        if metric["name"] == name:
            return metric["expression"]["sql"]
    raise AssertionError(f"{view}: metric '{name}' is not declared")


def _to_sqlite(expression: str) -> str:
    """Make an Ossie/Cube expression executable against an in-memory SQLite table."""
    sql = re.sub(r"\bsource\.", "", expression)
    sql = sql.replace("{CUBE}.", "")
    sql = re.sub(r"\bLEAST\(", "min(", sql)
    sql = re.sub(r"\bGREATEST\(", "max(", sql)
    return sql


def _sqlite_table(columns: list[str], rows: list[tuple]):
    connection = sqlite3.connect(":memory:")
    connection.execute(f"CREATE TABLE t ({', '.join(columns)})")
    placeholders = ", ".join("?" for _ in columns)
    connection.executemany(f"INSERT INTO t VALUES ({placeholders})", rows)
    return connection


@pytest.mark.tc("TC-67")
def test_finance_models_satisfy_domain_contract():
    """TC-67, AC-27: every finance Ossie model validates and is loaded for generation."""
    models = validate_domain("finance", semantic_root=SEMANTIC)
    assert [m.view for m in models] == sorted(REQUIRED_FINANCE)
    assert {m.dataset for m in models} == {
        spec["dataset"] for spec in REQUIRED_FINANCE.values()
    }


@pytest.mark.tc("TC-67")
def test_finance_models_cover_every_gold_and_rt_dataset():
    """TC-67, AC-27: finance covers LC exposure, portfolio, discrepancy fact and RT ops."""
    models = validate_domain("finance", semantic_root=SEMANTIC)
    assert {m.dataset for m in models} == {
        "gold.lc_exposure",
        "gold.portfolio_summary",
        "gold.document_discrepancies_and_causes",
        "gold.document_late_presentation_ops_rt",
    }
    for model in models:
        assert model.source == f"{{catalog}}.{model.dataset}"


@pytest.mark.tc("TC-67")
def test_finance_models_declare_required_dimensions_and_kpi_metrics():
    """TC-67, AC-27: every required finance dimension, KPI metric and AI context is declared."""
    models = {m.view: m for m in validate_domain("finance", semantic_root=SEMANTIC)}
    assert set(models) == set(REQUIRED_FINANCE)
    for view, spec in REQUIRED_FINANCE.items():
        document = models[view].document
        assert models[view].dataset == spec["dataset"], view
        assert spec["dimensions"] <= _declared_dimensions(document), view
        assert spec["metrics"] <= _declared_metrics(document), view
        assert document.get("ai_context"), f"{view} has no AI context"


@pytest.mark.tc("TC-67")
def test_finance_models_are_environment_agnostic():
    """TC-67, AC-27: finance Ossie input carries the catalog token, never a fixed catalog."""
    for view in REQUIRED_FINANCE:
        raw = (SEMANTIC / "finance" / f"{view}.ossie.yaml").read_text()
        assert "finance_dev" not in raw, view
        assert "finance_test" not in raw, view
        assert "finance_prod" not in raw, view
        for dataset in _finance_model(view)["datasets"]:
            assert dataset["source"].startswith("{catalog}.gold."), view


@pytest.mark.tc("TC-67")
def test_finance_missing_required_view_fails_validation(tmp_path):
    """TC-67, AC-27: a required finance view with no Ossie model fails validation."""
    models = {
        view: _finance_model(view)
        for view in REQUIRED_FINANCE
        if view != "finance_discrepancy_causes"
    }
    root = _write_finance_domain(tmp_path, models, _finance_contract())
    with pytest.raises(SemanticError, match="finance_discrepancy_causes"):
        validate_domain("finance", semantic_root=root)


@pytest.mark.tc("TC-67")
def test_finance_missing_required_dataset_fails_validation(tmp_path):
    """TC-67, AC-27: a finance product pointing at the wrong gold dataset fails validation."""
    models = {view: _finance_model(view) for view in REQUIRED_FINANCE}
    models["finance_lc_exposure"]["datasets"][0]["source"] = "{catalog}.gold.other"
    root = _write_finance_domain(tmp_path, models, _finance_contract())
    with pytest.raises(SemanticError, match="gold.lc_exposure"):
        validate_domain("finance", semantic_root=root)


@pytest.mark.tc("TC-67")
def test_finance_missing_required_dimension_fails_validation(tmp_path):
    """TC-67, AC-27: dropping a required finance dimension fails validation."""
    models = {view: _finance_model(view) for view in REQUIRED_FINANCE}
    dataset = models["finance_lc_exposure"]["datasets"][0]
    dataset["fields"] = [
        field for field in dataset["fields"] if field["name"] != "credit_rating"
    ]
    root = _write_finance_domain(tmp_path, models, _finance_contract())
    with pytest.raises(SemanticError, match="credit_rating"):
        validate_domain("finance", semantic_root=root)


@pytest.mark.tc("TC-67")
def test_finance_missing_required_metric_fails_validation(tmp_path):
    """TC-67, AC-27: dropping a required finance KPI metric fails validation."""
    models = {view: _finance_model(view) for view in REQUIRED_FINANCE}
    dataset = models["finance_portfolio_summary"]["datasets"][0]
    dataset["metrics"] = [
        metric for metric in dataset["metrics"] if metric["name"] != "drawn_amount"
    ]
    root = _write_finance_domain(tmp_path, models, _finance_contract())
    with pytest.raises(SemanticError, match="drawn_amount"):
        validate_domain("finance", semantic_root=root)


@pytest.mark.tc("TC-67")
def test_finance_unknown_field_reference_fails_validation():
    """TC-67, AC-27: a finance metric referencing an undeclared field is rejected."""
    document = _finance_model("finance_lc_exposure")
    document["datasets"][0]["metrics"][0]["expression"]["sql"] = "SUM(lc_count)"
    with pytest.raises(SemanticError, match="lc_count"):
        validate_model(document, domain="finance")


@pytest.mark.tc("TC-67")
def test_finance_duplicate_metric_fails_validation():
    """TC-67, AC-27: a duplicate finance metric name is rejected."""
    document = _finance_model("finance_lc_exposure")
    metrics = document["datasets"][0]["metrics"]
    metrics.append(copy.deepcopy(metrics[0]))
    with pytest.raises(SemanticError, match="duplicate metric"):
        validate_model(document, domain="finance")


@pytest.mark.tc("TC-67")
@pytest.mark.parametrize(
    ("label", "mutate", "message"),
    [
        (
            "hardcoded-catalog",
            lambda doc: {
                **doc,
                "datasets": [
                    {**doc["datasets"][0], "source": "finance_dev.gold.lc_exposure"}
                ],
            },
            "catalog",
        ),
        (
            "wrong-version",
            lambda doc: {**doc, "version": "0.2.0"},
            "version",
        ),
        (
            "missing-ai-context",
            lambda doc: {k: v for k, v in doc.items() if k != "ai_context"},
            "ai_context",
        ),
        (
            "broken-dependency-expression",
            lambda doc: {
                **doc,
                "datasets": [
                    {
                        **doc["datasets"][0],
                        "fields": [
                            {
                                **doc["datasets"][0]["fields"][0],
                                "expression": {"sql": "CASE WHEN"},
                            }
                        ],
                    }
                ],
            },
            "expression",
        ),
    ],
)
def test_finance_malformed_or_unsupported_ossie_fails_validation(label, mutate, message):
    """TC-67, AC-27: malformed or unsupported finance Ossie input fails validation."""
    document = mutate(_finance_model("finance_lc_exposure"))
    with pytest.raises(SemanticError, match=message):
        validate_model(document, domain="finance")


@pytest.mark.tc("TC-67")
def test_finance_utilization_metrics_are_zero_safe_and_bounded():
    """TC-67, AC-27: finance utilization is 0 at zero issued amount and bounded to [0, 100]."""
    sql = _to_sqlite(_finance_metric_sql("finance_lc_exposure", "utilization_pct"))
    connection = _sqlite_table(
        ["applicant_id", "currency", "total_issued", "total_drawn"],
        [
            ("A1", "USD", 0, 0),
            ("A2", "USD", 200, 50),
            ("A3", "EUR", 100, 150),
        ],
    )
    rows = dict(
        (f"{applicant}-{currency}", row)
        for applicant, currency, *row in connection.execute(
            f"SELECT applicant_id, currency, {sql} FROM t GROUP BY applicant_id, currency"
        ).fetchall()
    )
    assert rows["A1-USD"][0] == 0
    assert rows["A2-USD"][0] == 25.0
    assert rows["A3-EUR"][0] == 100.0


@pytest.mark.tc("TC-67")
def test_finance_late_presentation_ops_rt_derives_product_rules():
    """TC-67, AC-27: RT ops derives responsibility and buyer waiver instead of storing them."""
    responsible_sql = _to_sqlite(
        _finance_field_sql(
            "finance_document_late_presentation_ops_rt", "shipping_line_responsible"
        )
    )
    waiver_sql = _to_sqlite(
        _finance_field_sql(
            "finance_document_late_presentation_ops_rt", "requires_buyer_waiver"
        )
    )
    reasons = ["CARRIER_DELAY", "PORT_DELAY", "SELLER_PROCESS", "UNKNOWN", None]
    connection = _sqlite_table(
        ["discrepancy_reason"], [(reason,) for reason in reasons]
    )
    mapping = dict(
        connection.execute(
            f"SELECT discrepancy_reason, {responsible_sql} FROM t"
        ).fetchall()
    )
    assert mapping == {
        "CARRIER_DELAY": 1,
        "PORT_DELAY": 1,
        "SELLER_PROCESS": 0,
        "UNKNOWN": 0,
        None: 0,
    }
    waivers = connection.execute(f"SELECT {waiver_sql} FROM t").fetchall()
    assert waivers and all(row[0] == 1 for row in waivers)
    # Neither flag is a stored column: the reason is derived, the waiver is constant.
    assert "discrepancy_reason" in _finance_field_sql(
        "finance_document_late_presentation_ops_rt", "shipping_line_responsible"
    )
    assert "requires_buyer_waiver" not in waiver_sql.lower()
    rt_entries = _finance_model("finance_document_late_presentation_ops_rt")
    for dataset in rt_entries["datasets"]:
        for field in dataset.get("fields") or []:
            if field["name"] == "requires_buyer_waiver":
                assert "source." not in field["expression"]["sql"]
        for metric in dataset.get("metrics") or []:
            assert "requires_buyer_waiver" not in metric["expression"]["sql"]


@pytest.mark.tc("TC-78")
def test_document_discrepancy_views_count_all_presentations_including_none():
    """TC-78, AC-27: presentation_count includes NONE while discrepancy_count excludes it."""
    rows = _discrepancy_rows()
    overall = _discrepancy_overall(rows, "finance_document_discrepancies")
    month = overall[("2024-01", "INVOICE")]
    assert month["presentation_count"] == 4
    assert month["discrepancy_count"] == 2
    assert month["discrepancy_rate_pct"] == 50.0
    assert all(0.0 <= row["discrepancy_rate_pct"] <= 100.0 for row in overall.values())


@pytest.mark.tc("TC-78")
def test_all_none_cohort_has_zero_rate_and_no_cause_rows():
    """TC-78, AC-27: an all-NONE cohort yields rate 0 and no cause rows."""
    rows = [
        ("P1", "2024-03-05", "INVOICE", "NONE", None),
        ("P2", "2024-03-18", "INVOICE", "NONE", None),
        ("P3", "2024-03-27", "INVOICE", "NONE", None),
    ]
    overall = _discrepancy_overall(rows, "finance_document_discrepancies")
    cohort = overall[("2024-03", "INVOICE")]
    assert cohort["presentation_count"] == 3
    assert cohort["discrepancy_count"] == 0
    assert cohort["discrepancy_rate_pct"] == 0.0
    assert _cause_slices(rows) == {}


@pytest.mark.tc("TC-78")
def test_cause_slices_reconcile_with_overall_counts_and_rates():
    """TC-78, AC-27: cause slices exclude NONE, reconcile counts/rates and allow valid reasons."""
    rows = _discrepancy_rows()
    overall = _discrepancy_overall(rows, "finance_document_discrepancies")
    causes_overall = _discrepancy_overall(rows, "finance_discrepancy_causes")
    assert overall == causes_overall
    slices = _cause_slices(rows)
    assert slices, "expected non-NONE cause slices"
    for (month, doc_type, code, reason), count in slices.items():
        assert code != "NONE"
        assert reason in ALLOWED_REASONS[code]
        cohort = overall[(month, doc_type)]
        rate = 100.0 * count / cohort["presentation_count"]
        assert 0.0 <= rate <= 100.0
    for key, cohort in overall.items():
        month, doc_type = key
        cohort_slices = {
            slice_key: count
            for slice_key, count in slices.items()
            if slice_key[:2] == (month, doc_type)
        }
        assert sum(cohort_slices.values()) == cohort["discrepancy_count"]
        realised_rate = sum(
            100.0 * count / cohort["presentation_count"]
            for count in cohort_slices.values()
        )
        assert realised_rate == pytest.approx(cohort["discrepancy_rate_pct"])


@pytest.mark.tc("TC-78")
def test_discrepancy_views_share_cohort_metric_definitions():
    """TC-78, AC-27: both discrepancy views use the same cohort denominator and NONE rule."""
    for metric in ("presentation_count", "discrepancy_count", "discrepancy_rate_pct"):
        assert _finance_metric_sql(
            "finance_document_discrepancies", metric
        ) == _finance_metric_sql("finance_discrepancy_causes", metric), metric
    for metric in ("presentation_count", "discrepancy_count", "discrepancy_rate_pct"):
        sql = _finance_metric_sql("finance_discrepancy_causes", metric)
        if metric != "presentation_count":
            assert "'NONE'" in sql, metric
    code_sql = _finance_field_sql("finance_discrepancy_causes", "discrepancy_code")
    assert "NONE" in code_sql and "NULL" in code_sql.upper()


def _discrepancy_rows():
    """Two months and document types with NONE and non-NONE discrepancy rows."""
    return [
        ("P1", "2024-01-03", "INVOICE", "NONE", None),
        ("P2", "2024-01-10", "INVOICE", "LATE_PRESENTATION", "CARRIER_DELAY"),
        ("P3", "2024-01-18", "INVOICE", "LATE_PRESENTATION", "PORT_DELAY"),
        ("P4", "2024-01-25", "INVOICE", "NONE", None),
        ("P5", "2024-01-07", "BILL_OF_LADING", "AMOUNT_MISMATCH", "SELLER_PROCESS"),
        ("P6", "2024-01-14", "BILL_OF_LADING", "NONE", None),
        ("P7", "2024-02-02", "INVOICE", "MISSING_DOCUMENT", "UNKNOWN"),
        ("P8", "2024-02-19", "INVOICE", "NONE", None),
        ("P9", "2024-02-21", "INVOICE", "NONE", None),
    ]


def _discrepancy_overall(rows, view):
    presentation_count = _to_sqlite(_finance_metric_sql(view, "presentation_count"))
    discrepancy_count = _to_sqlite(_finance_metric_sql(view, "discrepancy_count"))
    rate = _to_sqlite(_finance_metric_sql(view, "discrepancy_rate_pct"))
    connection = _sqlite_table(
        ["presentation_id", "presented_date", "doc_type", "discrepancy_code", "discrepancy_reason"],
        rows,
    )
    results = connection.execute(
        f"SELECT substr(presented_date, 1, 7) AS month, doc_type, "
        f"{presentation_count}, {discrepancy_count}, {rate} "
        "FROM t GROUP BY 1, 2 ORDER BY 1, 2"
    ).fetchall()
    return {
        (month, doc_type): {
            "presentation_count": count,
            "discrepancy_count": discrepancies,
            "discrepancy_rate_pct": discrepancy_rate,
        }
        for month, doc_type, count, discrepancies, discrepancy_rate in results
    }


def _cause_slices(rows):
    """Non-NONE cause slices from the cause view's derived code dimension and metrics."""
    causes = "finance_discrepancy_causes"
    code_sql = _to_sqlite(_finance_field_sql(causes, "discrepancy_code"))
    discrepancy_count = _to_sqlite(_finance_metric_sql(causes, "discrepancy_count"))
    connection = _sqlite_table(
        ["presentation_id", "presented_date", "doc_type", "discrepancy_code", "discrepancy_reason"],
        rows,
    )
    results = connection.execute(
        f"SELECT substr(presented_date, 1, 7) AS month, doc_type, {code_sql} AS cause_code, "
        f"discrepancy_reason, {discrepancy_count} "
        f"FROM t WHERE ({code_sql}) IS NOT NULL "
        "GROUP BY 1, 2, 3, 4 ORDER BY 1, 2, 3, 4"
    ).fetchall()
    return {
        (month, doc_type, code, reason): count
        for month, doc_type, code, reason, count in results
    }
