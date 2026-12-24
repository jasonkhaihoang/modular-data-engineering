"""Versioned governed Superset dashboard specs (M4 #45, FR-20 / AC-29)."""

from __future__ import annotations

import copy
import json
from pathlib import Path

import pytest
import yaml

from data_platform.bi import (
    GOVERNED_FILENAME,
    build_chart_sql,
    load_governed_specs,
)
from data_platform.bi.__main__ import main as bi_main
from data_platform.bi.spec import (
    FORBIDDEN_SQL_TOKENS,
    PrototypeSpecError,
    parse_governed_document,
    rendered_queries,
)
from data_platform.bi.superset import superset_chart_payload, superset_dashboard_payload
from data_platform.semantic.inputs import load_domain_documents

REPO = Path(__file__).resolve().parents[2]


def _governed_documents() -> dict[str, dict]:
    return {
        domain: yaml.safe_load((REPO / "dashboards" / domain / GOVERNED_FILENAME).read_text())
        for domain in ("shipping", "finance")
    }


@pytest.mark.tc("TC-73")
def test_governed_specs_cover_every_domain_semantic_view_and_are_semantic_only():
    specs = load_governed_specs()
    assert specs, "no governed dashboard specs loaded"
    by_domain = {"shipping": [], "finance": []}
    for spec in specs:
        by_domain[spec.domain].append(spec)
        assert spec.source_kind == "governed"
    titles = [spec.title for spec in specs]
    chart_titles = [chart.title for spec in specs for chart in spec.charts]
    assert len(titles) == len(set(titles))
    assert len(chart_titles) == len(set(chart_titles))

    for domain, domain_specs in by_domain.items():
        contract, _ = load_domain_documents(domain)
        declared_views = set(contract["views"])
        covered = {view for spec in domain_specs for view in spec.semantic_views}
        assert covered == declared_views
        for spec in domain_specs:
            assert spec.semantic_views
            for chart in spec.charts:
                sql = build_chart_sql(chart)
                upper = sql.upper()
                assert "MEASURE(" in upper
                for token in FORBIDDEN_SQL_TOKENS:
                    assert token not in upper, (chart.id, token, sql)
                assert spec.labels.metric_label(chart.metrics[0]) != ""
                for dimension in chart.dimensions:
                    assert spec.labels.dimension_label(dimension) != dimension or dimension == "doc_type" or spec.labels.dimension_label(dimension) in ("Month", "Currency")
        # Every governed chart maps back to its semantic contract view members.
        for spec in domain_specs:
            for query in rendered_queries(spec):
                assert query["sql"].startswith("SELECT ")
                assert query["view"] in declared_views


def test_governed_validation_rejects_missing_view_duplicate_titles_and_missing_labels():
    document = _governed_documents()["shipping"]

    missing_view = copy.deepcopy(document)
    missing_view["dashboards"] = [
        dashboard
        for dashboard in missing_view["dashboards"]
        if dashboard["id"] != "shipping_rt_port_kpis"
    ]
    with pytest.raises(PrototypeSpecError, match="do not cover semantic views"):
        parse_governed_document(missing_view, source_path=Path("governed.yaml"))

    duplicate_chart_title = copy.deepcopy(document)
    duplicate_chart_title["dashboards"][1]["charts"][0]["title"] = duplicate_chart_title[
        "dashboards"
    ][0]["charts"][0]["title"]
    with pytest.raises(PrototypeSpecError, match="duplicate chart titles"):
        parse_governed_document(duplicate_chart_title, source_path=Path("governed.yaml"))

    missing_labels = copy.deepcopy(document)
    missing_labels["labels"]["metrics"].pop("vessel_calls")
    with pytest.raises(PrototypeSpecError, match="lacks readable labels"):
        parse_governed_document(missing_labels, source_path=Path("governed.yaml"))


def test_governed_superset_payloads_use_governed_identity_and_semantic_sql():
    specs = load_governed_specs()
    for spec in specs:
        chart_entries = [
            {"spec_id": chart.id, "id": index, "title": chart.title}
            for index, chart in enumerate(spec.charts, start=1)
        ]
        payload = superset_dashboard_payload(spec, chart_entries)
        assert payload["slug"] == f"governed-{spec.id}"
        assert payload["dashboard_title"] == spec.title
        position = json.loads(payload["json_metadata"])["positions"]
        for entry in chart_entries:
            panel = position[f"CHART-{entry['id']}"]
            assert panel["meta"]["chartId"] == entry["id"]
            assert panel["meta"]["uuid"].startswith(f"governed-chart-{spec.id}-")
        for chart in spec.charts:
            chart_payload = superset_chart_payload(chart, 1, spec.labels, spec.source_kind)
            assert chart_payload["datasource_id"] == 1
            assert "Governed query:" in chart_payload["description"]
            params = json.loads(chart_payload["params"])
            serialized = json.dumps(params).upper()
            assert "MEASURE(" in serialized
            for token in FORBIDDEN_SQL_TOKENS:
                assert token not in serialized


def test_governed_cli_render_lists_all_dashboards(capsys):
    exit_code = bi_main(["render", "--kind", "governed", "--json"])
    assert exit_code == 0
    payload = json.loads(capsys.readouterr().out)
    assert payload
    assert {entry["domain"] for entry in payload} == {"shipping", "finance"}
    assert all(entry["source_kind"] == "governed" for entry in payload)
    assert all(entry["charts"] for entry in payload)
    for entry in payload:
        for chart in entry["charts"]:
            assert "MEASURE(" in chart["sql"]


def test_governed_startup_wiring_uses_cube_sql_api_and_versioned_dashboards():
    compose = yaml.safe_load((REPO / "docker-compose.yml").read_text())
    services = compose["services"]
    superset = services["superset"]
    provision = services["superset-provision"]
    assert superset["build"]["context"] == "./conf/superset"
    assert superset["depends_on"]["cube"]["condition"] == "service_healthy"
    assert "superset_config.py" in " ".join(superset["volumes"])
    assert provision["depends_on"]["superset"]["condition"] == "service_healthy"
    assert provision["build"]["context"] == "./conf/provision"
    provision_dockerfile = (REPO / "conf" / "provision" / "Dockerfile").read_text()
    assert "sqlglot==30.41.0" in provision_dockerfile
    assert "PyYAML==6.0.2" in provision_dockerfile
    command = provision["command"]
    assert "--kind" in command and "governed" in command
    assert "--tool" in command and "superset" in command
    assert any("/app/dashboards" in volume for volume in provision["volumes"])
    assert any("/app/semantic" in volume for volume in provision["volumes"])
    assert any("/app/src" in volume for volume in provision["volumes"])
    assert provision["environment"]["SUPERSET_URL"] == "http://superset:8088"
    cube_uri = provision["environment"]["SUPERSET_CUBE_SQLALCHEMY_URI"]
    assert "cube:15432" in cube_uri and "trino" not in cube_uri.lower()
    makefile = (REPO / "Makefile").read_text()
    assert "superset superset-provision" in makefile
    assert "bi-governed-provision:" in makefile
