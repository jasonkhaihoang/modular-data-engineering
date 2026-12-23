"""Versioned Grafana RT operations dashboards (M4 #46, FR-20 / AC-29)."""

from __future__ import annotations

import copy
import json
from pathlib import Path

import pytest
import yaml

from data_platform.bi import (
    GRAFANA_DATASOURCE_UID,
    build_chart_sql,
    build_grafana_dashboard,
    grafana_dashboard_filename,
    grafana_dashboard_uid,
    load_rt_dashboard_specs,
    render_grafana_dashboard_json,
    write_grafana_dashboards,
)
from data_platform.bi.__main__ import main as bi_main
from data_platform.bi.spec import (
    FORBIDDEN_SQL_TOKENS,
    PrototypeSpecError,
    parse_dashboard_spec,
)

REPO = Path(__file__).resolve().parents[2]
OPS_DIR = REPO / "dashboards"


def test_rt_dashboard_specs_cover_rt_semantic_views_with_semantic_sql_only():
    specs = load_rt_dashboard_specs()
    assert {spec.domain for spec in specs} == {"shipping", "finance"}
    by_domain = {spec.domain: spec for spec in specs}
    assert by_domain["shipping"].semantic_views == ("shipping_port_performance_rt",)
    assert by_domain["finance"].semantic_views == (
        "finance_document_late_presentation_ops_rt",
    )
    for spec in specs:
        assert spec.source_kind == "rt"
        assert all(chart.view in spec.semantic_views for chart in spec.charts)
        for chart in spec.charts:
            sql = build_chart_sql(chart)
            assert "MEASURE(" in sql.upper()
            for token in FORBIDDEN_SQL_TOKENS:
                assert token not in sql.upper(), (chart.id, token, sql)

    finance_sql = "\n".join(
        build_chart_sql(chart) for chart in by_domain["finance"].charts
    )
    assert "shipping_line_responsible" in finance_sql
    assert "requires_buyer_waiver" in finance_sql
    assert "discrepancy_reason" in finance_sql
    assert by_domain["finance"].labels.dimension_label("shipping_line_responsible") == (
        "Shipping line responsible"
    )
    assert by_domain["finance"].labels.dimension_label("requires_buyer_waiver") == (
        "Requires buyer waiver"
    )


def test_grafana_dashboard_rendering_is_deterministic_and_cube_sql_only():
    specs = load_rt_dashboard_specs()
    rendered = []
    for spec in specs:
        dashboard = build_grafana_dashboard(spec)
        rendered.append(dashboard)
        assert dashboard["uid"] == f"{spec.domain}-rt-operations"
        assert dashboard["title"] == spec.title
        assert len(dashboard["panels"]) == len(spec.charts)
        serialized = json.dumps(dashboard).lower()
        assert "trino" not in serialized
        for panel in dashboard["panels"]:
            assert panel["datasource"] == {
                "type": "postgres",
                "uid": GRAFANA_DATASOURCE_UID,
            }
            assert len(panel["targets"]) == 1
            target = panel["targets"][0]
            assert target["datasource"]["uid"] == GRAFANA_DATASOURCE_UID
            assert target["datasource"]["type"] == "postgres"
            assert "MEASURE(" in target["rawSql"].upper()
            view = (
                "shipping_port_performance_rt"
                if spec.domain == "shipping"
                else "finance_document_late_presentation_ops_rt"
            )
            assert view in target["rawSql"]
            for token in FORBIDDEN_SQL_TOKENS:
                assert token not in target["rawSql"].upper()
        assert render_grafana_dashboard_json(spec) == render_grafana_dashboard_json(spec)
        assert grafana_dashboard_uid(spec) == f"{spec.domain}-rt-operations"
        assert grafana_dashboard_filename(spec) == f"{spec.domain}_operations_rt.json"

    finance = next(d for d in rendered if d["uid"] == "finance-rt-operations")
    finance_sql = "\n".join(
        target["rawSql"]
        for panel in finance["panels"]
        for target in panel["targets"]
    )
    assert "shipping_line_responsible" in finance_sql
    assert "requires_buyer_waiver" in finance_sql


def test_write_grafana_dashboards_is_idempotent(tmp_path):
    first = write_grafana_dashboards(tmp_path)
    assert {path.name for path in first} == {
        "shipping_operations_rt.json",
        "finance_operations_rt.json",
    }
    first_bytes = {path.name: path.read_bytes() for path in first}
    second = write_grafana_dashboards(tmp_path)
    assert second == first
    assert {path.name: path.read_bytes() for path in second} == first_bytes


def test_invalid_rt_spec_fails_before_provisioning():
    document = copy.deepcopy(
        yaml.safe_load((OPS_DIR / "shipping" / "operations_rt.yaml").read_text())
    )
    document["dashboard"]["charts"][0]["metrics"] = ["not_a_semantic_metric"]
    with pytest.raises(PrototypeSpecError, match="not declared by view"):
        parse_dashboard_spec(
            document,
            source_path=Path("dashboards/shipping/operations_rt.yaml"),
            source_kind="rt",
        )

    missing = copy.deepcopy(
        yaml.safe_load((OPS_DIR / "finance" / "operations_rt.yaml").read_text())
    )
    missing["dashboard"]["charts"][-1]["dimensions"].append("unknown_dimension")
    with pytest.raises(PrototypeSpecError, match="dimensions"):
        parse_dashboard_spec(
            missing,
            source_path=Path("dashboards/finance/operations_rt.yaml"),
            source_kind="rt",
        )


def test_render_grafana_cli_writes_both_domain_files(tmp_path, capsys):
    exit_code = bi_main(["render-grafana", "--output", str(tmp_path)])
    assert exit_code == 0
    payload = json.loads(capsys.readouterr().out)
    assert len(payload["files"]) == 2
    assert {Path(path).name for path in payload["files"]} == {
        "shipping_operations_rt.json",
        "finance_operations_rt.json",
    }
    for path in payload["files"]:
        dashboard = json.loads(Path(path).read_text())
        assert dashboard["panels"]
        assert all(
            target["datasource"]["uid"] == GRAFANA_DATASOURCE_UID
            for panel in dashboard["panels"]
            for target in panel["targets"]
        )


def test_grafana_startup_provisioning_is_cube_sql_only():
    compose = yaml.safe_load((REPO / "docker-compose.yml").read_text())
    grafana = compose["services"]["grafana"]
    assert grafana["image"] == "grafana/grafana:11.6.0"
    assert grafana["depends_on"]["cube"]["condition"] == "service_healthy"
    mounts = " ".join(grafana["volumes"])
    for path in (
        "/etc/grafana/provisioning/datasources",
        "/etc/grafana/provisioning/dashboards",
        "/var/lib/grafana/dashboards",
    ):
        assert path in mounts
    assert "build/grafana/dashboards" in mounts
    assert "trino" not in json.dumps(grafana).lower()

    datasource = yaml.safe_load(
        (REPO / "conf/grafana/provisioning/datasources/cube.yml").read_text()
    )["datasources"][0]
    assert datasource["uid"] == GRAFANA_DATASOURCE_UID
    assert datasource["type"] == "postgres"
    assert datasource["url"] == "cube:15432"
    assert "trino" not in json.dumps(datasource).lower()
    assert datasource["editable"] is False

    provider = yaml.safe_load(
        (REPO / "conf/grafana/provisioning/dashboards/dashboards.yml").read_text()
    )["providers"][0]
    assert provider["type"] == "file"
    assert provider["options"]["path"] == "/var/lib/grafana/dashboards"
    assert provider["allowUiUpdates"] is False

    makefile = (REPO / "Makefile").read_text()
    assert "bi-grafana-dashboards:" in makefile
    assert "semantic-up: semantic-models bi-grafana-dashboards" in makefile
    assert "grafana" in makefile.split("semantic-up:", 1)[1].splitlines()[1]
    assert "docker compose stop cube superset grafana" in makefile
