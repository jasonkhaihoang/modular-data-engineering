"""AC-27, TC-68, TC-69: deterministic Ossie -> Cube generation shell.

Offline unit tests: the pinned Apache Ossie Cube converter runs in-process (or in
fresh CLI processes), no services and no Spark are required.
"""

from __future__ import annotations

import copy
import os
import subprocess
import sys
from pathlib import Path

import pytest
import yaml

from data_platform.semantic import (
    MANIFEST_NAME,
    SemanticError,
    build_domain_files,
    generate_domain,
)

REPO = Path(__file__).resolve().parents[2]
SEMANTIC = REPO / "semantic"

EXPECTED_CUBES = {
    "shipping_gold_port_performance": "shipping_dev.gold.port_performance",
    "shipping_gold_voyage_economics": "shipping_dev.gold.voyage_economics",
    "shipping_gold_container_journeys": "shipping_dev.gold.container_journeys",
    "shipping_gold_port_performance_rt": "shipping_dev.gold.port_performance_rt",
}

EXPECTED_VIEWS = {
    "shipping_port_performance",
    "shipping_voyage_economics",
    "shipping_container_journeys",
    "shipping_port_performance_rt",
}

# KPI metric -> (Cube measure type, Ossie expression) from docs/design/domains/shipping.md §2.
EXPECTED_METRICS = {
    "shipping_port_performance": {
        "vessel_calls": ("sum", "SUM(source.vessel_calls)"),
        "total_teu": ("sum", "SUM(source.total_teu)"),
        "avg_dwell_hrs": ("avg", "AVG(source.avg_dwell_hrs)"),
        "on_time_pct": ("avg", "AVG(source.on_time_pct)"),
    },
    "shipping_port_performance_rt": {
        "vessel_calls": ("sum", "SUM(source.vessel_calls)"),
        "total_teu": ("sum", "SUM(source.total_teu)"),
        "avg_dwell_hrs": ("avg", "AVG(source.avg_dwell_hrs)"),
        "on_time_pct": ("avg", "AVG(source.on_time_pct)"),
    },
    "shipping_voyage_economics": {
        "utilization_pct": ("avg", "AVG(source.utilization_pct)"),
        "delay_hrs": ("avg", "AVG(source.delay_hrs)"),
        "teu_proxy": ("sum", "SUM(source.teu_proxy)"),
    },
    "shipping_container_journeys": {
        "transship_count": ("sum", "SUM(source.transship_count)"),
        "total_dwell_hrs": ("avg", "AVG(source.total_dwell_hrs)"),
    },
}

# Each contract view maps to its generated Cube cube file.
VIEW_TO_CUBE = {
    "shipping_port_performance": "shipping_gold_port_performance",
    "shipping_port_performance_rt": "shipping_gold_port_performance_rt",
    "shipping_voyage_economics": "shipping_gold_voyage_economics",
    "shipping_container_journeys": "shipping_gold_container_journeys",
}


def _files(env: str = "dev") -> dict[str, str]:
    return build_domain_files("shipping", env, semantic_root=SEMANTIC)


def _parse(files: dict[str, str], path: str) -> dict:
    return yaml.safe_load(files[path])


def _cubes(files: dict[str, str]) -> dict[str, dict]:
    cubes: dict[str, dict] = {}
    for path, content in files.items():
        if "/cubes/" not in path:
            continue
        for cube in yaml.safe_load(content)["cubes"]:
            cubes[cube["name"]] = cube
    return cubes


def _views(files: dict[str, str]) -> dict[str, dict]:
    views: dict[str, dict] = {}
    for path, content in files.items():
        if "/views/" not in path:
            continue
        for view in yaml.safe_load(content)["views"]:
            views[view["name"]] = view
    return views


def _measure_provenance(measure: dict) -> dict:
    return ((measure.get("meta") or {}).get("ossie")) or {}


def _mapping_keys(value):
    if isinstance(value, dict):
        for key, child in value.items():
            yield key
            yield from _mapping_keys(child)
    elif isinstance(value, list):
        for item in value:
            yield from _mapping_keys(item)


@pytest.mark.tc("TC-68")
def test_generation_emits_domain_prefixed_views_and_cubes():
    """TC-68, AC-27: shipping generation emits domain-prefixed cubes and one view per product."""
    files = _files("dev")
    assert sorted(files) == sorted(
        [f"model/cubes/{name}.yml" for name in EXPECTED_CUBES]
        + [f"model/views/{name}.yml" for name in EXPECTED_VIEWS]
    )
    cubes = _cubes(files)
    assert {name: cube["sql_table"] for name, cube in cubes.items()} == EXPECTED_CUBES
    assert all(name.startswith("shipping_") for name in cubes)
    views = _views(files)
    assert set(views) == EXPECTED_VIEWS
    assert all(name.startswith("shipping_") for name in views)
    for view_name, cube_name in VIEW_TO_CUBE.items():
        entries = views[view_name]["cubes"]
        assert [entry["join_path"] for entry in entries] == [cube_name]
        assert entries[0]["includes"] == "*"


@pytest.mark.tc("TC-68")
def test_generation_resolves_selected_environment_catalog():
    """TC-68, AC-27: generation resolves the selected <domain>_<env> catalog."""
    files = _files("test")
    cubes = _cubes(files)
    assert cubes["shipping_gold_port_performance"]["sql_table"] == "shipping_test.gold.port_performance"
    assert all(
        cube["sql_table"].startswith("shipping_test.gold.") for cube in cubes.values()
    )
    joined = "\n".join(files.values())
    assert "{catalog}" not in joined
    assert "shipping_dev" not in joined
    production = _cubes(_files("prod"))
    assert production["shipping_gold_port_performance_rt"]["sql_table"] == (
        "shipping_prod.gold.port_performance_rt"
    )


@pytest.mark.tc("TC-68")
def test_generation_rejects_unknown_environment():
    """TC-68, AC-27: only declared environments can be resolved into a catalog."""
    with pytest.raises(SemanticError, match="environment"):
        build_domain_files("shipping", "qa", semantic_root=SEMANTIC)


@pytest.mark.tc("TC-68")
def test_every_generated_metric_maps_to_its_ossie_definition():
    """TC-68, AC-27: every metric maps back to its Ossie definition and no stray measures exist."""
    files = _files("dev")
    cubes = _cubes(files)
    for view_name, expected in EXPECTED_METRICS.items():
        cube = cubes[VIEW_TO_CUBE[view_name]]
        measures = {measure["name"]: measure for measure in cube.get("measures") or []}
        assert set(measures) == set(expected), view_name
        for name, (measure_type, expression) in expected.items():
            measure = measures[name]
            assert measure["type"] == measure_type, name
            assert measure.get("public", True) is not False, name
            provenance = _measure_provenance(measure)
            assert provenance["dataset_metric"]["name"] == name
            assert provenance["dataset_metric"]["expression"]["sql"] == expression


@pytest.mark.tc("TC-68")
def test_generated_model_has_no_pre_aggregations_or_cache():
    """TC-68, AC-27: generated Cube files carry no pre-aggregations or caching entries."""
    files = _files("dev")
    assert files, "generation produced no files"
    for path, content in files.items():
        document = yaml.safe_load(content)
        keys = set(_mapping_keys(document))
        assert not keys & {
            "pre_aggregations",
            "preAggregations",
            "refresh_key",
            "scheduled_refresh",
            "cache",
            "caching",
        }, path
        assert "pre_aggregations" not in content, path
        assert "preAggregations" not in content, path
    # Non-vacuous: the model we scanned really does carry cubes, views and measures.
    assert _cubes(files) and _views(files)
    assert any(cube.get("measures") for cube in _cubes(files).values())


@pytest.mark.tc("TC-68")
def test_generation_is_byte_stable_across_processes(tmp_path):
    """TC-68, AC-27: repeated generation in fresh processes is byte-identical."""
    outputs = []
    for seed in ("0", "1"):
        out = tmp_path / f"seed-{seed}"
        env = os.environ.copy()
        env["PYTHONHASHSEED"] = seed
        env["PYTHONPATH"] = os.pathsep.join(
            [str(REPO / "src"), env.get("PYTHONPATH", "")]
        ).rstrip(os.pathsep)
        result = subprocess.run(
            [
                sys.executable,
                "-m",
                "data_platform.semantic",
                "generate",
                "--domain",
                "shipping",
                "--env",
                "dev",
                "--output",
                str(out),
                "--semantic-root",
                str(SEMANTIC),
            ],
            cwd=REPO,
            env=env,
            capture_output=True,
            text=True,
        )
        assert result.returncode == 0, result.stderr
        outputs.append(
            {
                str(path.relative_to(out)): path.read_bytes()
                for path in sorted(out.rglob("*"))
                if path.is_file()
            }
        )
    assert outputs[0] == outputs[1]
    expected = _files("dev")
    generated = {
        key: value
        for key, value in outputs[0].items()
        if key != MANIFEST_NAME
    }
    assert set(generated) == set(expected)
    for relative, text in expected.items():
        assert outputs[0][relative] == text.encode()
    port_cube = outputs[0]["model/cubes/shipping_gold_port_performance.yml"].decode()
    assert "sql_table: shipping_dev.gold.port_performance" in port_cube
    assert "- name: shipping_port_performance" in outputs[0][
        "model/views/shipping_port_performance.yml"
    ].decode()


@pytest.mark.tc("TC-68")
def test_generate_domain_writes_deterministic_model_and_manifest(tmp_path):
    """TC-68, AC-27: the shell writes the build artifact and a stable manifest."""
    output = tmp_path / "cube"
    first = generate_domain("shipping", "dev", semantic_root=SEMANTIC, output_dir=output)
    expected = _files("dev")
    assert first.files == tuple(sorted(expected))
    assert first.removed == ()
    assert (output / MANIFEST_NAME).is_file()
    manifest = yaml.safe_load((output / MANIFEST_NAME).read_text())
    assert manifest == {"domains": {"shipping": sorted(expected)}}
    for relative, text in expected.items():
        assert (output / relative).read_text() == text

    manifest_after_first = (output / MANIFEST_NAME).read_text()
    second = generate_domain("shipping", "dev", semantic_root=SEMANTIC, output_dir=output)
    assert second.files == first.files
    assert (output / MANIFEST_NAME).read_text() == manifest_after_first
    for relative, text in expected.items():
        assert (output / relative).read_text() == text


# --- TC-69: malformed/unsupported input fails before writing Cube models --------


def _shipping_model(view: str) -> dict:
    return yaml.safe_load((SEMANTIC / "shipping" / f"{view}.ossie.yaml").read_text())


def _semantic_root_with(tmp_path: Path, view: str, bad_model: object) -> Path:
    """Copy the shipping inputs into a temp semantic root, replacing one model."""
    root = tmp_path / "semantic"
    target = root / "shipping"
    target.mkdir(parents=True)
    (target / "contract.yaml").write_text(
        (SEMANTIC / "shipping" / "contract.yaml").read_text()
    )
    for path in sorted((SEMANTIC / "shipping").glob("*.ossie.yaml")):
        if path.name == f"{view}.ossie.yaml":
            continue
        (target / path.name).write_text(path.read_text())
    if isinstance(bad_model, str):
        (target / f"{view}.ossie.yaml").write_text(bad_model)
    else:
        (target / f"{view}.ossie.yaml").write_text(
            yaml.safe_dump(bad_model, sort_keys=False)
        )
    return root


def _broken_cases():
    valid = _shipping_model("shipping_port_performance")

    duplicate_metric = copy.deepcopy(valid)
    metrics = duplicate_metric["datasets"][0]["metrics"]
    metrics.append(copy.deepcopy(metrics[0]))

    unknown_field = copy.deepcopy(valid)
    unknown_field["datasets"][0]["metrics"][0]["expression"]["sql"] = "SUM(vessel_calls)"

    broken_relationship = copy.deepcopy(valid)
    extra = copy.deepcopy(broken_relationship["datasets"][0])
    extra["name"] = "shipping_gold_extra"
    extra["source"] = "{catalog}.gold.extra"
    extra.pop("metrics", None)
    broken_relationship["datasets"].append(extra)
    broken_relationship["relationships"] = [
        {
            "name": "ports_to_missing",
            "from": "shipping_gold_port_performance",
            "to": "missing_dataset",
            "from_columns": ["locode"],
            "to_columns": ["locode"],
        }
    ]

    hardcoded_catalog = copy.deepcopy(valid)
    hardcoded_catalog["datasets"][0]["source"] = "shipping_dev.gold.port_performance"

    return [
        (
            "malformed-yaml",
            "version: 0.3.0.dev0\nname: [unclosed\n",
            "malformed YAML",
        ),
        (
            "legacy-wrapper",
            {"semantic_model": [valid]},
            "semantic_model",
        ),
        (
            "wrong-version",
            {**copy.deepcopy(valid), "version": "0.1.0"},
            "version",
        ),
        (
            "unknown-field",
            unknown_field,
            "vessel_calls",
        ),
        (
            "duplicate-metric",
            duplicate_metric,
            "duplicate metric",
        ),
        (
            "broken-relationship",
            broken_relationship,
            "missing_dataset",
        ),
        (
            "hardcoded-catalog",
            hardcoded_catalog,
            "catalog",
        ),
    ]


BROKEN_CASES = _broken_cases()


@pytest.mark.tc("TC-69")
@pytest.mark.parametrize(
    ("label", "bad_model", "message"),
    BROKEN_CASES,
    ids=[case[0] for case in BROKEN_CASES],
)
def test_invalid_ossie_fails_generation_before_writing_cube_models(
    tmp_path, label, bad_model, message
):
    """TC-69, AC-27: invalid input fails generation before any Cube model is written."""
    root = _semantic_root_with(tmp_path, "shipping_port_performance", bad_model)
    output = tmp_path / "cube"
    with pytest.raises(SemanticError, match=message):
        generate_domain("shipping", "dev", semantic_root=root, output_dir=output)
    assert not (output / "model").exists()
    assert not output.exists() or not any(output.iterdir())


@pytest.mark.tc("TC-69")
def test_failed_generation_leaves_previous_output_untouched(tmp_path):
    """TC-69, AC-27: a failed regeneration keeps the previous valid build artifact intact."""
    output = tmp_path / "cube"
    good = generate_domain("shipping", "dev", semantic_root=SEMANTIC, output_dir=output)
    snapshot = {
        relative: (output / relative).read_text() for relative in good.files
    }
    manifest_before = (output / MANIFEST_NAME).read_text()

    broken = _shipping_model("shipping_port_performance")
    broken["datasets"][0]["metrics"][0]["expression"]["sql"] = "SUM(vessel_calls)"
    root = _semantic_root_with(tmp_path, "shipping_port_performance", broken)
    with pytest.raises(SemanticError, match="vessel_calls"):
        generate_domain("shipping", "dev", semantic_root=root, output_dir=output)

    for relative, text in snapshot.items():
        assert (output / relative).read_text() == text
    assert (output / MANIFEST_NAME).read_text() == manifest_before


# --- Finance generation (TC-67, TC-68, TC-69, AC-27) ---------------------------

EXPECTED_FINANCE_CUBES = {
    "finance_gold_lc_exposure": "finance_dev.gold.lc_exposure",
    "finance_gold_portfolio_summary": "finance_dev.gold.portfolio_summary",
    "finance_gold_document_discrepancies": (
        "finance_dev.gold.document_discrepancies_and_causes"
    ),
    "finance_gold_discrepancy_causes": "finance_dev.gold.document_discrepancies_and_causes",
    "finance_gold_document_late_presentation_ops_rt": (
        "finance_dev.gold.document_late_presentation_ops_rt"
    ),
}

EXPECTED_FINANCE_VIEWS = {
    "finance_lc_exposure",
    "finance_portfolio_summary",
    "finance_document_discrepancies",
    "finance_discrepancy_causes",
    "finance_document_late_presentation_ops_rt",
}

FINANCE_VIEW_TO_CUBE = {
    "finance_lc_exposure": "finance_gold_lc_exposure",
    "finance_portfolio_summary": "finance_gold_portfolio_summary",
    "finance_document_discrepancies": "finance_gold_document_discrepancies",
    "finance_discrepancy_causes": "finance_gold_discrepancy_causes",
    "finance_document_late_presentation_ops_rt": (
        "finance_gold_document_late_presentation_ops_rt"
    ),
}


def _finance_files(env: str = "dev") -> dict[str, str]:
    return build_domain_files("finance", env, semantic_root=SEMANTIC)


@pytest.mark.tc("TC-67", "TC-68")
def test_finance_generation_emits_domain_prefixed_views_and_cubes():
    """TC-67/TC-68, AC-27: finance generation emits domain-prefixed cubes and one view per product."""
    files = _finance_files("dev")
    assert sorted(files) == sorted(
        [f"model/cubes/{name}.yml" for name in EXPECTED_FINANCE_CUBES]
        + [f"model/views/{name}.yml" for name in EXPECTED_FINANCE_VIEWS]
    )
    cubes = _cubes(files)
    assert {name: cube["sql_table"] for name, cube in cubes.items()} == EXPECTED_FINANCE_CUBES
    assert all(name.startswith("finance_") for name in cubes)
    views = _views(files)
    assert set(views) == EXPECTED_FINANCE_VIEWS
    assert all(name.startswith("finance_") for name in views)
    for view_name, cube_name in FINANCE_VIEW_TO_CUBE.items():
        entries = views[view_name]["cubes"]
        assert [entry["join_path"] for entry in entries] == [cube_name]
        assert entries[0]["includes"] == "*"


@pytest.mark.tc("TC-67", "TC-68")
def test_finance_generation_resolves_selected_environment_catalog():
    """TC-67/TC-68, AC-27: finance generation resolves the selected <domain>_<env> catalog."""
    files = _finance_files("test")
    cubes = _cubes(files)
    assert (
        cubes["finance_gold_lc_exposure"]["sql_table"]
        == "finance_test.gold.lc_exposure"
    )
    assert all(cube["sql_table"].startswith("finance_test.gold.") for cube in cubes.values())
    joined = "\n".join(files.values())
    assert "{catalog}" not in joined
    assert "finance_dev" not in joined
    production = _cubes(_finance_files("prod"))
    assert production["finance_gold_document_late_presentation_ops_rt"]["sql_table"] == (
        "finance_prod.gold.document_late_presentation_ops_rt"
    )
    with pytest.raises(SemanticError, match="environment"):
        build_domain_files("finance", "qa", semantic_root=SEMANTIC)


@pytest.mark.tc("TC-67", "TC-68")
def test_finance_generated_model_has_no_pre_aggregations_or_cache():
    """TC-67/TC-68, AC-27: finance Cube files carry no pre-aggregations or caching entries."""
    files = _finance_files("dev")
    assert files, "generation produced no files"
    for path, content in files.items():
        document = yaml.safe_load(content)
        keys = set(_mapping_keys(document))
        assert not keys & {
            "pre_aggregations",
            "preAggregations",
            "refresh_key",
            "scheduled_refresh",
            "cache",
            "caching",
        }, path
        assert "pre_aggregations" not in content, path
        assert "preAggregations" not in content, path
    assert _cubes(files) and _views(files)
    assert any(cube.get("measures") for cube in _cubes(files).values())


@pytest.mark.tc("TC-67", "TC-68")
def test_finance_generation_is_byte_stable_across_processes(tmp_path):
    """TC-67/TC-68, AC-27: repeated finance generation in fresh processes is byte-identical."""
    outputs = []
    for seed in ("0", "1"):
        out = tmp_path / f"seed-{seed}"
        env = os.environ.copy()
        env["PYTHONHASHSEED"] = seed
        env["PYTHONPATH"] = os.pathsep.join(
            [str(REPO / "src"), env.get("PYTHONPATH", "")]
        ).rstrip(os.pathsep)
        result = subprocess.run(
            [
                sys.executable,
                "-m",
                "data_platform.semantic",
                "generate",
                "--domain",
                "finance",
                "--env",
                "dev",
                "--output",
                str(out),
                "--semantic-root",
                str(SEMANTIC),
            ],
            cwd=REPO,
            env=env,
            capture_output=True,
            text=True,
        )
        assert result.returncode == 0, result.stderr
        outputs.append(
            {
                str(path.relative_to(out)): path.read_bytes()
                for path in sorted(out.rglob("*"))
                if path.is_file()
            }
        )
    assert outputs[0] == outputs[1]
    expected = _finance_files("dev")
    generated = {key: value for key, value in outputs[0].items() if key != MANIFEST_NAME}
    assert set(generated) == set(expected)
    for relative, text in expected.items():
        assert outputs[0][relative] == text.encode()


@pytest.mark.tc("TC-67")
def test_finance_generated_model_keeps_derived_rt_product_rules():
    """TC-67, AC-27: generated RT ops cube derives both flags instead of storing columns."""
    cube = _cubes(_finance_files("dev"))["finance_gold_document_late_presentation_ops_rt"]
    dimensions = {dim["name"]: dim for dim in cube["dimensions"]}
    responsible = dimensions["shipping_line_responsible"]
    assert responsible["type"] == "boolean"
    assert "CARRIER_DELAY" in responsible["sql"]
    assert "PORT_DELAY" in responsible["sql"]
    assert "discrepancy_reason" in responsible["sql"]
    waiver = dimensions["requires_buyer_waiver"]
    assert waiver["type"] == "boolean"
    assert waiver["sql"].strip().lower() in {"true", "1", "1 = 1"}
    for measure in cube["measures"]:
        assert "requires_buyer_waiver" not in measure.get("sql", "")


def _finance_model(view: str) -> dict:
    return yaml.safe_load((SEMANTIC / "finance" / f"{view}.ossie.yaml").read_text())


def _finance_semantic_root_with(tmp_path: Path, view: str, bad_model: object) -> Path:
    """Copy the finance inputs into a temp semantic root, replacing one model."""
    root = tmp_path / "semantic"
    target = root / "finance"
    target.mkdir(parents=True)
    (target / "contract.yaml").write_text(
        (SEMANTIC / "finance" / "contract.yaml").read_text()
    )
    for path in sorted((SEMANTIC / "finance").glob("*.ossie.yaml")):
        if path.name == f"{view}.ossie.yaml":
            continue
        (target / path.name).write_text(path.read_text())
    if isinstance(bad_model, str):
        (target / f"{view}.ossie.yaml").write_text(bad_model)
    else:
        (target / f"{view}.ossie.yaml").write_text(
            yaml.safe_dump(bad_model, sort_keys=False)
        )
    return root


def _broken_finance_cases():
    valid = _finance_model("finance_document_discrepancies")

    duplicate_metric = copy.deepcopy(valid)
    metrics = duplicate_metric["datasets"][0]["metrics"]
    metrics.append(copy.deepcopy(metrics[0]))

    unknown_field = copy.deepcopy(valid)
    unknown_field["datasets"][0]["metrics"][0]["expression"]["sql"] = "COUNT(not_a_field)"

    hardcoded_catalog = copy.deepcopy(valid)
    hardcoded_catalog["datasets"][0]["source"] = (
        "finance_dev.gold.document_discrepancies_and_causes"
    )

    broken_cause_expression = copy.deepcopy(_finance_model("finance_discrepancy_causes"))
    broken_cause_expression["datasets"][0]["fields"][3]["expression"]["sql"] = "CASE WHEN"

    missing_required_metric = copy.deepcopy(_finance_model("finance_portfolio_summary"))
    missing_required_metric["datasets"][0]["metrics"] = [
        metric
        for metric in missing_required_metric["datasets"][0]["metrics"]
        if metric["name"] != "utilization_pct"
    ]

    return [
        (
            "malformed-yaml",
            "finance_document_discrepancies",
            "version: 0.3.0.dev0\nname: [unclosed\n",
            "malformed YAML",
        ),
        (
            "unknown-field",
            "finance_document_discrepancies",
            unknown_field,
            "not_a_field",
        ),
        (
            "duplicate-metric",
            "finance_document_discrepancies",
            duplicate_metric,
            "duplicate metric",
        ),
        (
            "hardcoded-catalog",
            "finance_document_discrepancies",
            hardcoded_catalog,
            "catalog",
        ),
        (
            "broken-cause-expression",
            "finance_discrepancy_causes",
            broken_cause_expression,
            "expression",
        ),
        (
            "missing-required-metric",
            "finance_portfolio_summary",
            missing_required_metric,
            "utilization_pct",
        ),
    ]


BROKEN_FINANCE_CASES = _broken_finance_cases()


@pytest.mark.tc("TC-67", "TC-69")
@pytest.mark.parametrize(
    ("label", "view", "bad_model", "message"),
    BROKEN_FINANCE_CASES,
    ids=[case[0] for case in BROKEN_FINANCE_CASES],
)
def test_finance_invalid_ossie_fails_generation_before_writing_cube_models(
    tmp_path, label, view, bad_model, message
):
    """TC-67/TC-69, AC-27: invalid finance input fails generation before any Cube model write."""
    root = _finance_semantic_root_with(tmp_path, view, bad_model)
    output = tmp_path / "cube"
    with pytest.raises(SemanticError, match=message):
        generate_domain("finance", "dev", semantic_root=root, output_dir=output)
    assert not (output / "model").exists()
    assert not output.exists() or not any(output.iterdir())


@pytest.mark.tc("TC-67", "TC-69")
def test_finance_failed_generation_leaves_previous_output_untouched(tmp_path):
    """TC-67/TC-69, AC-27: a failed finance regeneration keeps the previous valid artifact."""
    output = tmp_path / "cube"
    good = generate_domain("finance", "dev", semantic_root=SEMANTIC, output_dir=output)
    snapshot = {relative: (output / relative).read_text() for relative in good.files}
    manifest_before = (output / MANIFEST_NAME).read_text()

    broken = _finance_model("finance_document_discrepancies")
    broken["datasets"][0]["metrics"][0]["expression"]["sql"] = "COUNT(not_a_field)"
    root = _finance_semantic_root_with(tmp_path, "finance_document_discrepancies", broken)
    with pytest.raises(SemanticError, match="not_a_field"):
        generate_domain("finance", "dev", semantic_root=root, output_dir=output)

    for relative, text in snapshot.items():
        assert (output / relative).read_text() == text
    assert (output / MANIFEST_NAME).read_text() == manifest_before
