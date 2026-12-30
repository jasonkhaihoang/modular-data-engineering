"""AC-29, TC-74 (visual-gate portion): offline checks for the BI prototype.

Covers the versioned thin prototype dashboard specs, the Superset/Metabase
provisioning payloads over Cube's SQL API (Postgres wire), the prototype-only
Compose/config wiring and the recorded visual-gate decision/review evidence.
No services or Docker daemon are used.
"""

from __future__ import annotations

import copy
import json
import os
import subprocess
import sys
from pathlib import Path
from typing import Any

import pytest
import yaml

from data_platform.bi import (
    MetabaseProvisioner,
    PrototypeSpecError,
    SupersetProvisioner,
    build_chart_sql,
    load_dashboard_spec,
    load_prototype_specs,
    rendered_queries,
)
from data_platform.bi.common import BiClientError
from data_platform.bi.metabase import (
    metabase_card_payload,
    metabase_dashboard_cards_payload,
    metabase_dashboard_payload,
    metabase_database_details,
    metabase_database_payload,
    metabase_visualization_settings,
)
from data_platform.bi.spec import (
    CHART_KINDS,
    FORBIDDEN_SQL_TOKENS,
    parse_dashboard_spec,
)
from data_platform.bi.superset import (
    superset_chart_params,
    superset_chart_payload,
    superset_dashboard_payload,
    superset_dataset_payload,
)

REPO = Path(__file__).resolve().parents[2]
SEMANTIC = REPO / "semantic"
DASHBOARDS = REPO / "dashboards"
PROTOTYPE_COMPOSE = REPO / "docker-compose.prototype.yml"
MAIN_COMPOSE = REPO / "docker-compose.yml"
SCRIPT = REPO / "scripts" / "bi_prototype.sh"
MAKEFILE = REPO / "Makefile"
DOCKERFILE = REPO / "conf" / "superset" / "Dockerfile"
SUPERSET_CONFIG = REPO / "conf" / "superset" / "superset_config.py"
VISUAL_GATE = REPO / "docs" / "verification" / "m4" / "visual-gate.md"
SCREENSHOT_DIR = REPO / "docs" / "verification" / "m4" / "visual-gate"
EXPECTED_SCREENSHOTS = (
    "superset-shipping.png",
    "superset-finance.png",
    "metabase-shipping.png",
    "metabase-finance.png",
)


def _base_document(domain: str = "shipping") -> dict[str, Any]:
    return yaml.safe_load((DASHBOARDS / domain / "prototype.yaml").read_text())


def _metrics(payload: dict[str, Any]) -> list[dict[str, Any]]:
    params = json.loads(payload["params"])
    if params.get("metrics"):
        return list(params["metrics"])
    return [params["metric"]]


# --- semantic specs + SQL ------------------------------------------------------


def test_prototype_specs_cover_both_domains_with_semantic_members_only():
    specs = load_prototype_specs()
    by_domain = {spec.domain: spec for spec in specs}
    assert set(by_domain) == {"shipping", "finance"}
    assert {spec.id for spec in specs} == {
        "shipping_port_performance",
        "finance_document_discrepancies",
    }
    shipping, finance = by_domain["shipping"], by_domain["finance"]
    assert shipping.semantic_views == ("shipping_port_performance",)
    assert finance.semantic_views == (
        "finance_document_discrepancies",
        "finance_discrepancy_causes",
    )
    # Thin dashboards: a handful of KPI/table/bar panels, not full dashboards.
    assert 4 <= len(shipping.charts) <= 8
    assert 4 <= len(finance.charts) <= 8
    assert {chart.kind for chart in shipping.charts} == CHART_KINDS

    queries = {
        spec.domain: {item["id"]: item["sql"] for item in rendered_queries(spec)}
        for spec in specs
    }
    assert "MEASURE(vessel_calls)" in queries["shipping"]["vessel_calls_kpi"]
    assert queries["shipping"]["port_performance_by_port"].startswith(
        "SELECT locode, MEASURE(vessel_calls) AS vessel_calls"
    )
    assert "GROUP BY locode" in queries["shipping"]["port_performance_by_port"]
    assert "MEASURE(discrepancy_rate_pct)" in queries["finance"]["discrepancy_rate_kpi"]
    causes_sql = queries["finance"]["discrepancy_causes"]
    assert "FROM finance_discrepancy_causes" in causes_sql
    assert "WHERE discrepancy_code IS NOT NULL" in causes_sql
    assert "MEASURE(discrepancy_count)" in causes_sql
    for sql in [sql for domain in queries.values() for sql in domain.values()]:
        upper = sql.upper()
        for token in FORBIDDEN_SQL_TOKENS:
            assert token not in upper, sql
        assert "MEASURE(" in sql


def test_chart_sql_rejects_hand_authored_metric_formulas():
    shipping = load_dashboard_spec("shipping")
    chart = copy.deepcopy(shipping.charts[0])
    # A metric expression cannot smuggle a formula through a chart metric name;
    # the builder always emits MEASURE(<contract metric>).
    sql = build_chart_sql(chart)
    assert sql == "SELECT MEASURE(vessel_calls) AS vessel_calls FROM shipping_port_performance"


@pytest.mark.parametrize(
    "mutate, message",
    [
        (
            lambda doc: (
                [
                    chart.__setitem__("view", "unknown_view")
                    for chart in doc["dashboard"]["charts"]
                ],
                doc["dashboard"].__setitem__("semantic_views", ["unknown_view"]),
            ),
            "unknown semantic view",
        ),
        (
            lambda doc: doc["dashboard"]["charts"][0].__setitem__("metrics", ["not_a_metric"]),
            "not declared by view",
        ),
        (
            lambda doc: doc["dashboard"]["charts"][4].__setitem__("dimensions", ["unknown_dim"]),
            "not declared by view",
        ),
        (
            lambda doc: doc["dashboard"]["charts"][4].__setitem__("kind", "pie"),
            "unknown chart kind",
        ),
        (
            lambda doc: doc["dashboard"]["charts"][1].__setitem__("id", "vessel_calls_kpi"),
            "duplicate chart ids",
        ),
        (
            lambda doc: doc["dashboard"].__setitem__("semantic_views", ["shipping_voyage_economics"]),
            "do not match chart views",
        ),
        (
            lambda doc: doc["labels"]["metrics"].__setitem__("bogus_metric", "Bogus"),
            "labels.metrics",
        ),
        (
            lambda doc: doc["dashboard"]["charts"][0].__setitem__("dimensions", ["locode"]),
            "kpi charts must not declare dimensions",
        ),
        (
            lambda doc: doc["dashboard"]["charts"][4].__setitem__("dimensions", []),
            "must declare at least one dimension",
        ),
        (
            lambda doc: doc["dashboard"]["charts"][4].__setitem__(
                "filters", [{"dimension": "locode", "operator": "equals"}]
            ),
            "unsupported filter operator",
        ),
        (
            lambda doc: doc["dashboard"]["charts"][4].__setitem__(
                "order_by", {"field": "not_a_dimension", "direction": "desc"}
            ),
            "order_by field",
        ),
    ],
)
def test_invalid_prototype_specs_fail_before_any_provisioning(mutate, message):
    document = _base_document("shipping")
    mutate(document)
    with pytest.raises(PrototypeSpecError, match=message.replace(" ", ".*")):
        parse_dashboard_spec(
            document, source_path=Path("dashboards/shipping/prototype.yaml"), semantic_root=SEMANTIC
        )


def test_metabase_and_superset_share_the_same_semantic_render_sql():
    specs = load_prototype_specs()
    for spec in specs:
        for chart in spec.charts:
            sql = build_chart_sql(chart)
            superset_params = superset_chart_params(chart, 99, spec.labels)
            metric_expressions = (
                [superset_params["metric"]["sqlExpression"]]
                if chart.kind == "kpi"
                else [metric["sqlExpression"] for metric in superset_params["metrics"]]
            )
            expected = [f"MEASURE({metric})" for metric in chart.metrics]
            assert metric_expressions == expected
            metabase = metabase_card_payload(chart, 7, spec.labels)
            assert metabase["dataset_query"]["native"]["query"] == sql


# --- Superset provisioning payloads -------------------------------------------


def test_superset_payloads_use_cube_sql_api_measures_and_readable_labels():
    shipping = load_dashboard_spec("shipping")
    finance = load_dashboard_spec("finance")
    destination = superset_dataset_payload("shipping_port_performance", 1)
    assert destination == {
        "database": 1,
        "schema": "public",
        "table_name": "shipping_port_performance",
    }

    kpi = next(chart for chart in shipping.charts if chart.kind == "kpi")
    kpi_payload = superset_chart_payload(kpi, 1, shipping.labels)
    assert kpi_payload["viz_type"] == "big_number_total"
    assert _metrics(kpi_payload)[0]["sqlExpression"] == "MEASURE(vessel_calls)"
    assert _metrics(kpi_payload)[0]["label"] == "Vessel calls"

    table = next(chart for chart in shipping.charts if chart.kind == "table")
    table_payload = superset_chart_payload(table, 1, shipping.labels)
    table_params = json.loads(table_payload["params"])
    assert table_payload["viz_type"] == "table"
    assert table_params["groupby"] == ["locode"]
    assert [metric["label"] for metric in table_params["metrics"]] == [
        "Vessel calls",
        "Total TEU",
        "Avg dwell (hrs)",
        "On-time arrivals (%)",
    ]
    assert all(
        metric["sqlExpression"].startswith("MEASURE(") for metric in table_params["metrics"]
    )
    assert table_params["show_cell_bars"] is False

    bar = next(chart for chart in finance.charts if chart.kind == "bar")
    bar_params = json.loads(superset_chart_payload(bar, 2, finance.labels)["params"])
    assert bar_params["viz_type"] == "echarts_timeseries_bar"
    assert bar_params["x_axis"] == "doc_type"
    assert bar_params["x_axis_sort"] == "doc_type"

    causes = next(chart for chart in finance.charts if chart.id == "discrepancy_causes")
    causes_params = json.loads(superset_chart_payload(causes, 3, finance.labels)["params"])
    assert causes_params["adhoc_filters"] == [
        {
            "expressionType": "SQL",
            "sqlExpression": "discrepancy_code IS NOT NULL",
            "clause": "WHERE",
        }
    ]
    assert causes_params["groupby"] == ["doc_type", "discrepancy_code", "discrepancy_reason"]
    assert causes_params["metrics"][0]["sqlExpression"] == "MEASURE(discrepancy_count)"
    assert causes_params["metrics"][0]["label"] == "Discrepancies"


def test_superset_dashboard_payload_has_readable_layout_and_chart_associations():
    shipping = load_dashboard_spec("shipping")
    entries = [
        {"spec_id": chart.id, "id": index + 1, "title": chart.title}
        for index, chart in enumerate(shipping.charts)
    ]
    payload = superset_dashboard_payload(shipping, entries)
    assert payload["dashboard_title"] == shipping.title
    assert payload["slug"] == "prototype-shipping_port_performance"
    position = json.loads(payload["position_json"])
    metadata = json.loads(payload["json_metadata"])
    assert metadata["positions"] == position
    assert position["ROW-KPI"]["children"] == [
        "CHART-1",
        "CHART-2",
        "CHART-3",
        "CHART-4",
    ]
    kpi_panels = [position[panel] for panel in position["ROW-KPI"]["children"]]
    assert all(panel["type"] == "CHART" for panel in kpi_panels)
    assert all(panel["meta"]["chartId"] in {1, 2, 3, 4} for panel in kpi_panels)
    assert all(panel["meta"]["width"] == 3 for panel in kpi_panels)
    assert all(panel["meta"]["height"] == 16 for panel in kpi_panels)
    table_panel = position["CHART-5"]
    assert table_panel["meta"]["height"] == 65
    assert table_panel["meta"]["width"] == 12
    assert "no-secret" not in json.dumps(payload).lower()


def test_superset_connection_targets_cube_sql_api_not_trino(monkeypatch):
    monkeypatch.delenv("SUPERSET_CUBE_SQLALCHEMY_URI", raising=False)
    provisioner = SupersetProvisioner()
    assert provisioner.cube_sqlalchemy_uri == "postgresql://cube:cube@cube:15432/postgres"
    assert "trino" not in provisioner.cube_sqlalchemy_uri.lower()
    assert superset_chart_params(load_dashboard_spec("shipping").charts[0], 1)["datasource"] == "1__table"


@pytest.mark.tc("TC-73")
def test_superset_provisioner_recovers_from_concurrent_create_conflicts():
    """A concurrent provisioner winning a create race must not fail the loser with HTTP 422."""
    provisioner = SupersetProvisioner(base_url="http://superset.test")
    provisioner._token = "test-token"
    existing_database = {"id": 11, "database_name": "Cube SQL API"}
    existing_dataset = {
        "id": 22,
        "table_name": "finance_document_late_presentation_ops_rt",
        "database": {"id": 11},
    }
    state = {"database": None, "dataset": None}
    calls: list[tuple[str, str]] = []

    def fake_request(method, path, body=None, *, expected=(200, 201)):
        calls.append((method, path))
        if method == "GET" and path.startswith("/api/v1/database/"):
            return {"result": [state["database"]] if state["database"] else []}
        if method == "GET" and path.startswith("/api/v1/dataset/"):
            return {"result": [state["dataset"]] if state["dataset"] else []}
        if method == "POST" and path == "/api/v1/database/":
            state["database"] = existing_database
            raise BiClientError("HTTP 422 POST /api/v1/database/: Database could not be created.", status=422)
        if method == "POST" and path == "/api/v1/dataset/":
            state["dataset"] = existing_dataset
            raise BiClientError("HTTP 422 POST /api/v1/dataset/: Dataset could not be created.", status=422)
        if method == "PUT":
            return {}
        raise AssertionError((method, path))

    provisioner._request = fake_request
    database_id = provisioner.ensure_database()
    dataset_id = provisioner.ensure_dataset(existing_dataset["table_name"], database_id)
    assert (database_id, dataset_id) == (11, 22)
    assert ("PUT", "/api/v1/database/11") in calls
    assert ("PUT", "/api/v1/dataset/22") in calls


# --- Metabase provisioning payloads -------------------------------------------


def test_metabase_payloads_use_cube_sql_api_native_queries_and_labels():
    shipping = load_dashboard_spec("shipping")
    finance = load_dashboard_spec("finance")
    details = metabase_database_details()
    assert details == {
        "host": "cube",
        "port": 15432,
        "user": "cube",
        "password": "cube",
        "dbname": "postgres",
        "ssl": False,
    }
    database = metabase_database_payload(details=details)
    assert database["engine"] == "postgres"
    assert database["is_full_sync"] is False
    assert "trino" not in json.dumps(database).lower()

    table = next(chart for chart in shipping.charts if chart.kind == "table")
    card = metabase_card_payload(table, 4, shipping.labels)
    assert card["display"] == "table"
    assert card["dataset_query"]["type"] == "native"
    assert card["dataset_query"]["database"] == 4
    assert card["dataset_query"]["native"]["query"] == build_chart_sql(table)
    settings = metabase_visualization_settings(table, shipping.labels)
    assert settings["column_settings"]['["name","locode"]'] == {"column_title": "Port"}
    assert settings["column_settings"]['["name","total_teu"]'] == {"column_title": "Total TEU"}

    kpi = next(chart for chart in finance.charts if chart.kind == "kpi")
    assert metabase_card_payload(kpi, 5, finance.labels)["display"] == "scalar"
    bar = next(chart for chart in finance.charts if chart.kind == "bar")
    bar_settings = metabase_visualization_settings(bar, finance.labels)
    assert bar_settings["graph.dimensions"] == ["doc_type"]
    assert bar_settings["graph.metrics"] == ["discrepancy_rate_pct"]
    assert bar_settings["graph.x_axis.title_text"] == "Document type"
    assert bar_settings["graph.y_axis.title_text"] == "Discrepancy rate (%)"


def test_metabase_dashboard_payloads_stack_full_width_cards():
    shipping = load_dashboard_spec("shipping")
    cards = [
        {"spec_id": chart.id, "id": index + 1, "title": chart.title}
        for index, chart in enumerate(shipping.charts)
    ]
    dashboard = metabase_dashboard_payload(shipping)
    assert dashboard["name"] == shipping.title
    layout = metabase_dashboard_cards_payload(shipping, cards)
    entries = layout["cards"]
    assert len(entries) == len(shipping.charts)
    kpi_entries = [entry for entry in entries if entry["row"] == 0]
    assert len(kpi_entries) == 4
    assert all(entry["size_x"] == 6 and entry["size_y"] == 3 for entry in kpi_entries)
    other = [entry for entry in entries if entry["row"] != 0]
    assert all(entry["col"] == 0 and entry["size_x"] == 24 for entry in other)
    assert [entry["row"] for entry in other] == sorted(entry["row"] for entry in other)


def test_metabase_provisioner_defaults_target_local_prototype_port(monkeypatch):
    monkeypatch.delenv("METABASE_URL", raising=False)
    monkeypatch.delenv("METABASE_EMAIL", raising=False)
    monkeypatch.delenv("METABASE_PASSWORD", raising=False)
    provisioner = MetabaseProvisioner()
    assert provisioner.base_url == "http://localhost:18090"
    assert provisioner.database_details["host"] == "cube"
    assert provisioner.database_details["port"] == 15432


# --- prototype Compose / config wiring ----------------------------------------


def test_prototype_services_are_pinned_profile_opt_in_and_metabase_is_prototype_only():
    prototype = yaml.safe_load(PROTOTYPE_COMPOSE.read_text())
    services = prototype["services"]
    assert set(services) == {"superset", "metabase"}
    for name, service in services.items():
        assert service.get("profiles") == ["bi-prototype"], name
    superset = services["superset"]
    assert superset["build"] == {
        "context": "./conf/superset",
        "dockerfile": "Dockerfile",
    }
    assert superset["ports"] == ["${SUPERSET_PROTOTYPE_PORT:-18089}:8088"]
    assert "./conf/superset/superset_config.py:/app/pythonpath/superset_config.py:ro" in superset[
        "volumes"
    ]
    env = superset["environment"]
    assert env["SUPERSET_CONFIG_PATH"] == "/app/pythonpath/superset_config.py"
    assert env["SUPERSET_DATABASE_URI"].startswith("sqlite:///")
    assert env["SUPERSET_SECRET_KEY"].startswith("${SUPERSET_PROTOTYPE_SECRET_KEY:-")
    # Cube SQL API is the only data connection; Trino is never configured in BI.
    assert "trino" not in json.dumps(superset).lower()
    assert "TRINO" not in json.dumps(env)

    metabase = services["metabase"]
    assert metabase["image"] == "metabase/metabase:v0.58.48"
    assert metabase["ports"] == ["${METABASE_PROTOTYPE_PORT:-18090}:3000"]
    assert "trino" not in json.dumps(metabase).lower()
    assert "depends_on" not in metabase

    # Metabase is prototype-only and not part of the permanent stack file;
    # Superset became the permanent governed KPI surface in #45 (still Cube SQL
    # API only, no direct Trino connection).
    main = yaml.safe_load(MAIN_COMPOSE.read_text())
    assert "metabase" not in main["services"]
    governed_superset = main["services"]["superset"]
    assert governed_superset["build"]["context"] == "./conf/superset"
    assert "trino" not in json.dumps(governed_superset).lower()
    assert "metabase" not in (REPO / ".gitignore").read_text()


def test_superset_prototype_image_pins_base_and_postgres_driver():
    dockerfile = DOCKERFILE.read_text()
    assert "FROM apache/superset:4.1.2" in dockerfile
    assert "psycopg2-binary==2.9.10" in dockerfile
    config = SUPERSET_CONFIG.read_text()
    assert "SECRET_KEY" in config
    assert "local_superset_prototype_secret" in config
    assert '{"CACHE_TYPE": "NullCache"}' in config
    assert "WTF_CSRF_ENABLED = False" in config
    # No real secret committed; config reads env overrides.
    assert "os.environ.get" in config


@pytest.mark.tc("TC-74")
def test_prototype_provisioning_and_cleanup_are_repeatable():
    script = SCRIPT.read_text()
    assert os.access(SCRIPT, os.X_OK)
    for command in ("up)", "provision)", "status)", "render)", "down)", "cleanup)"):
        assert command in script
    assert "-m data_platform.bi provision" in script
    assert "--profile bi-prototype" in script
    assert "--build" in script
    # Cleanup removes only prototype containers/scratch volumes, never the
    # semantic stack or lake volumes.
    cleanup_block = script.split("cleanup)", 1)[1].split(";;", 1)[0]
    assert "compose rm -sf" in cleanup_block
    assert "docker volume rm -f" in cleanup_block
    assert "down --volumes" not in script
    assert "down -v" not in script
    subprocess.run(["bash", "-n", str(SCRIPT)], check=True)

    makefile = MAKEFILE.read_text()
    for target in (
        "bi-prototype-up:",
        "bi-prototype-provision:",
        "bi-prototype-status:",
        "bi-prototype-down:",
        "bi-prototype-cleanup:",
        "test-bi-prototype:",
    ):
        assert target in makefile
    assert "scripts/bi_prototype.sh cleanup" in makefile

    # Repeatable offline render CLI: both domains render semantic SQL only.
    result = subprocess.run(
        [
            sys.executable,
            "-m",
            "data_platform.bi",
            "render",
            "--json",
        ],
        cwd=REPO,
        env={**os.environ, "PYTHONPATH": str(REPO / "src")},
        check=True,
        capture_output=True,
        text=True,
    )
    payload = json.loads(result.stdout)
    assert {item["domain"] for item in payload} == {"shipping", "finance"}
    for item in payload:
        for chart in item["charts"]:
            assert "MEASURE(" in chart["sql"]
            assert "SUM(" not in chart["sql"].upper()

    selector = subprocess.run(
        [
            sys.executable,
            str(REPO / "scripts" / "select_tests.py"),
            "--files",
            "dashboards/shipping/prototype.yaml",
            "scripts/bi_prototype.sh",
            "docker-compose.prototype.yml",
            "src/data_platform/bi/spec.py",
        ],
        cwd=REPO,
        check=True,
        capture_output=True,
        text=True,
    )
    selected = json.loads(selector.stdout)
    assert selected["jobs"] == ["unit-contract", "behavior-service-semantic"]
    assert selected["targets"]["unit-contract"] == [
        "tests/unit/test_bi_prototype.py",
        "tests/unit/test_bi_governed.py",
        "tests/unit/test_bi_grafana.py",
    ]
    assert selected["targets"]["behavior-service-semantic"] == [
        "tests/behavior/service/test_superset_governed_dashboards.py",
        "tests/behavior/service/test_grafana_rt_dashboards.py",
    ]


# --- decision / visual-gate evidence ------------------------------------------


@pytest.mark.tc("TC-74")
def test_visual_gate_decision_artifact_records_review_and_fallback():
    assert VISUAL_GATE.is_file()
    report = VISUAL_GATE.read_text()
    lower = report.lower()
    # Decision + fallback recorded before full dashboards; no invented approval.
    assert "decision" in lower
    assert "superset" in lower and "metabase" in lower
    assert "prototype-only" in lower or "prototype only" in lower
    assert "fallback" in lower
    assert "no separate user approval" in lower or "user sign-off" in lower
    assert "clarity" in lower and "readability" in lower
    # Evidence references the captured screenshots and observed KPI values.
    for screenshot in EXPECTED_SCREENSHOTS:
        path = SCREENSHOT_DIR / screenshot
        assert path.is_file(), screenshot
        assert path.stat().st_size > 10_000, screenshot
        assert path.read_bytes()[:8] == b"\x89PNG\r\n\x1a\n", screenshot
        assert screenshot in report
    for value in ("80", "158", "3097", "50", "19", "38"):
        assert value in report
    # Reproducible runbook commands are documented in the report.
    assert "make bi-prototype-up" in report
    assert "make bi-prototype-provision" in report
    assert "make bi-prototype-cleanup" in report

    # Canonical design/spec/ADR record the decision, not just the verification log.
    design = (REPO / "docs" / "design" / "master" / "architecture.md").read_text()
    assert "docs/verification/m4/visual-gate.md" in design
    assert "Superset" in design and "Metabase" in design
    coverage = (
        REPO / "docs" / "functional" / "platform" / "semantic-layer" / "coverage" / "README.md"
    ).read_text()
    assert "TC-74" in coverage
    assert "tests/unit/test_bi_prototype.py::test_visual_gate_decision_artifact_records_review_and_fallback" in coverage
    adr = (REPO / "docs" / "adr" / "0004-ossie-first-cube-semantic-layer.md").read_text()
    assert "docs/verification/m4/visual-gate.md" in adr
    readme = (REPO / "docs" / "verification" / "m4" / "README.md").read_text()
    assert "Ticket #44" in readme
