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
