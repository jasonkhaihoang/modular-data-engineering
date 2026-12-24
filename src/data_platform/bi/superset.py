"""Superset adapter for the thin BI prototype (FR-20, AC-29 visual gate).

Creates/updates one Cube SQL API database connection, physical datasets over the
domain-prefixed Cube views, charts whose metrics are semantic ``MEASURE(...)``
references and a dashboard layout. Provisioning is idempotent: repeat runs find
the same database/dataset/chart/dashboard by name and update them in place.
"""

from __future__ import annotations

import json
import os
import time
from typing import Any

from .common import BiClientError, ProvisionResult, request_json
from .spec import (
    ChartSpec,
    DashboardSpec,
    FilterSpec,
    LabelSpec,
    build_chart_sql,
    build_filter_sql,
)

DEFAULT_SUPERSET_URL = "http://localhost:18089"
DEFAULT_SUPERSET_USERNAME = "admin"
DEFAULT_SUPERSET_PASSWORD = "admin"
DEFAULT_SUPERSET_DATABASE = "Cube SQL API"
# Inside the prototype Compose project Superset reaches Cube on the shared
# network at cube:15432 (SQL/Postgres wire). Local overrides may point elsewhere.
DEFAULT_CUBE_SQLALCHEMY_URI = "postgresql://cube:cube@cube:15432/postgres"

VIZ_TYPES = {"kpi": "big_number_total", "table": "table", "bar": "echarts_timeseries_bar"}


def adhoc_metric(metric: str, label: str | None = None) -> dict[str, Any]:
    """Superset adhoc metric that references a Cube semantic measure only."""
    return {
        "expressionType": "SQL",
        "sqlExpression": f"MEASURE({metric})",
        "label": label or metric,
        "datasourceWarning": False,
        "optionName": f"metric_{metric}",
    }


def superset_adhoc_filters(filters: tuple[FilterSpec, ...]) -> list[dict[str, Any]]:
    return [
        {
            "expressionType": "SQL",
            "sqlExpression": build_filter_sql(flt),
            "clause": "WHERE",
        }
        for flt in filters
    ]


def superset_dataset_payload(view: str, database_id: int) -> dict[str, Any]:
    """Physical Superset dataset mapping a Cube view exposed on the SQL API."""
    return {
        "database": database_id,
        "schema": "public",
        "table_name": view,
    }


def superset_chart_params(
    chart: ChartSpec, dataset_id: int, labels: LabelSpec | None = None
) -> dict[str, Any]:
    """Chart params whose metric SQL is only ``MEASURE(<semantic metric>)``."""
    viz_type = VIZ_TYPES[chart.kind]
    metric_label = labels.metric_label if labels else (lambda metric: metric)
    metrics = [adhoc_metric(metric, metric_label(metric)) for metric in chart.metrics]
    params: dict[str, Any] = {
        "datasource": f"{dataset_id}__table",
        "viz_type": viz_type,
        "adhoc_filters": superset_adhoc_filters(chart.filters),
        "time_range": "No filter",
    }
    if chart.kind == "kpi":
        params.update(
            {
                "metric": metrics[0],
                "header_font_size": 0.4,
                "subheader_font_size": 0.125,
                "y_axis_format": "SMART_NUMBER",
            }
        )
        return params
    if chart.kind == "table":
        params.update(
            {
                "query_mode": "aggregate",
                "groupby": list(chart.dimensions),
                "metrics": metrics,
                "row_limit": chart.limit or 50,
                "order_desc": chart.order_by.direction == "desc" if chart.order_by else False,
                "show_cell_bars": False,
                "color_pn": False,
                "include_search": False,
                "table_timestamp_format": "smart_date",
            }
        )
        if chart.order_by:
            if chart.order_by.field in chart.dimensions:
                direction = chart.order_by.direction == "desc"
                params["order_by_cols"] = [json.dumps([chart.order_by.field, direction])]
            else:
                params["timeseries_limit_metric"] = adhoc_metric(
                    chart.order_by.field, metric_label(chart.order_by.field)
                )
        return params
    # bar: ECharts timeseries bar handles both temporal and categorical x-axis
    # and supports explicit x-axis sorting (no metric formula involved).
    first_dimension = chart.dimensions[0]
    params.update(
        {
            "x_axis": first_dimension,
            "groupby": [],
            "metrics": metrics,
            "columns": [],
            "row_limit": chart.limit or 50,
            "x_axis_sort": chart.order_by.field if chart.order_by else first_dimension,
            "x_axis_sort_asc": chart.order_by.direction == "asc" if chart.order_by else True,
            "show_legend": len(chart.metrics) > 1,
            "legendOrientation": "top",
            "legendType": "scroll",
            "y_axis_format": "SMART_NUMBER",
            "orientation": "vertical",
        }
    )
    return params


def superset_chart_payload(
    chart: ChartSpec,
    dataset_id: int,
    labels: LabelSpec | None = None,
    source_kind: str = "prototype",
) -> dict[str, Any]:
    """API payload for one chart (semantic reference only, no metric formulas)."""
    params = superset_chart_params(chart, dataset_id, labels)
    return {
        "slice_name": chart.title,
        "viz_type": VIZ_TYPES[chart.kind],
        "datasource_id": dataset_id,
        "datasource_type": "table",
        "params": json.dumps(params),
        "description": (
            f"Cube SQL API view {chart.view}; semantic measure reference only "
            "(metrics come from semantic/<domain>/ Ossie models).\n"
            f"{source_kind.capitalize()} query: {build_chart_sql(chart)}"
        ),
    }


def superset_dashboard_payload(
    spec: DashboardSpec, charts: list[dict[str, Any]]
) -> dict[str, Any]:
    """Build dashboard metadata + grid layout for the provisioned charts.

    ``charts`` entries carry ``spec_id``, ``id`` (Superset numeric id), ``title``.
    """
    by_spec_id = {chart.id: chart for chart in spec.charts}
    ordered = sorted(
        charts,
        key=lambda entry: [c.id for c in spec.charts].index(entry["spec_id"]),
    )
    kpi_charts = [entry for entry in ordered if by_spec_id[entry["spec_id"]].kind == "kpi"]
    other_charts = [entry for entry in ordered if by_spec_id[entry["spec_id"]].kind != "kpi"]
    prefix = "governed" if spec.source_kind == "governed" else "prototype"

    position: dict[str, Any] = {
        "DASHBOARD_VERSION_KEY": "v2",
        "ROOT_ID": {"type": "ROOT", "id": "ROOT_ID", "children": ["GRID_ID"]},
        "GRID_ID": {"type": "GRID", "id": "GRID_ID", "children": [], "parents": ["ROOT_ID"]},
        "HEADER_ID": {
            "type": "HEADER",
            "id": "HEADER_ID",
            "meta": {"text": spec.title},
            "parents": ["ROOT_ID"],
        },
    }
    rows: list[dict[str, Any]] = []
    if kpi_charts:
        width = 12 // max(1, len(kpi_charts)) if len(kpi_charts) <= 4 else 3
        rows.append({"id": "ROW-KPI", "charts": kpi_charts, "width": max(width, 2), "height": 16})
    for index, entry in enumerate(other_charts, start=1):
        chart_kind = by_spec_id[entry["spec_id"]].kind
        height = 65 if chart_kind == "table" else 52
        rows.append({"id": f"ROW-CHART-{index}", "charts": [entry], "width": 12, "height": height})

    for row in rows:
        row_id = row["id"]
        position[row_id] = {
            "type": "ROW",
            "id": row_id,
            "children": [],
            "parents": ["ROOT_ID", "GRID_ID"],
            "meta": {"background": "BACKGROUND_TRANSPARENT"},
        }
        position["GRID_ID"]["children"].append(row_id)
        for entry in row["charts"]:
            panel_id = f"CHART-{entry['id']}"
            position[row_id]["children"].append(panel_id)
            position[panel_id] = {
                "type": "CHART",
                "id": panel_id,
                "children": [],
                "parents": ["ROOT_ID", "GRID_ID", row_id],
                "meta": {
                    "chartId": entry["id"],
                    "height": row["height"],
                    "width": row["width"],
                    "sliceName": entry["title"],
                    "uuid": f"{prefix}-chart-{spec.id}-{entry['id']}",
                },
            }
    json_metadata = {
        # Superset's dashboard update syncs its `slices` relation from
        # json_metadata["positions"]; the same layout is mirrored into
        # position_json on disk by DashboardDAO.set_dash_metadata.
        "positions": position,
        "chart_configuration": {},
        "global_chart_configuration": {
            "queryFields": {},
            "extraFormData": {},
            "chartConfig": {},
        },
        "default_filters": "{}",
        "filter_scopes": {},
        "expanded_slices": {},
        "refresh_frequency": 0,
        "timed_refresh_immune_slices": [],
        "color_scheme": "supersetColors",
        "label_colors": {},
        "shared_label_colors": {},
        "native_filter_configuration": [],
    }
    return {
        "dashboard_title": spec.title,
        "slug": f"{prefix}-{spec.id}",
        "published": True,
        "css": "",
        "position_json": json.dumps(position),
        "json_metadata": json.dumps(json_metadata),
    }


class SupersetProvisioner:
    """Provision the thin prototype dashboard in one Superset instance."""

    tool = "superset"

    def __init__(
        self,
        base_url: str | None = None,
        *,
        username: str | None = None,
        password: str | None = None,
        cube_sqlalchemy_uri: str | None = None,
        database_name: str = DEFAULT_SUPERSET_DATABASE,
        timeout: float = 90.0,
    ) -> None:
        self.base_url = (base_url or os.environ.get("SUPERSET_URL") or DEFAULT_SUPERSET_URL).rstrip("/")
        self.username = username or os.environ.get("SUPERSET_USERNAME") or DEFAULT_SUPERSET_USERNAME
        self.password = password or os.environ.get("SUPERSET_PASSWORD") or DEFAULT_SUPERSET_PASSWORD
        self.cube_sqlalchemy_uri = (
            cube_sqlalchemy_uri
            or os.environ.get("SUPERSET_CUBE_SQLALCHEMY_URI")
            or DEFAULT_CUBE_SQLALCHEMY_URI
        )
        self.database_name = database_name
        self.timeout = timeout
        self._token: str | None = None

    # --- HTTP ------------------------------------------------------------------

    def _headers(self) -> dict[str, str]:
        headers = {}
        if self._token:
            headers["Authorization"] = f"Bearer {self._token}"
        return headers

    def _request(
        self, method: str, path: str, body: Any = None, *, expected: tuple[int, ...] = (200, 201)
    ) -> Any:
        return request_json(
            self.base_url + path,
            method=method,
            body=body,
            headers=self._headers(),
            timeout=self.timeout,
            expected=expected,
        )

    def wait_ready(self, timeout: float = 180.0) -> None:
        deadline = time.time() + timeout
        while time.time() < deadline:
            try:
                request_json(self.base_url + "/health", timeout=5.0)
                return
            except BiClientError:
                time.sleep(2.0)
        raise BiClientError(f"Superset did not become ready at {self.base_url}")

    def login(self) -> str:
        if self._token:
            return self._token
        payload = request_json(
            self.base_url + "/api/v1/security/login",
            method="POST",
            body={
                "username": self.username,
                "password": self.password,
                "provider": "db",
                "refresh": False,
            },
            timeout=self.timeout,
        )
        token = payload.get("access_token") if isinstance(payload, dict) else None
        if not token:
            raise BiClientError(f"Superset login returned no access_token: {payload!r}")
        self._token = str(token)
        return self._token

    # --- lookup helpers --------------------------------------------------------

    def _list(self, resource: str) -> list[dict[str, Any]]:
        payload = self._request("GET", f"/api/v1/{resource}/?q=(page_size:200)")
        result = payload.get("result") if isinstance(payload, dict) else None
        if not isinstance(result, list):
            raise BiClientError(f"Superset {resource} list returned unexpected payload: {payload!r}")
        return result

    def _find(self, resource: str, key: str, value: str) -> dict[str, Any] | None:
        for item in self._list(resource):
            if item.get(key) == value:
                return item
        return None

    def _create_or_update_on_conflict(
        self, resource: str, key: str, value: str, payload: dict[str, Any]
    ) -> int:
        try:
            created = self._request("POST", f"/api/v1/{resource}/", payload)
            return int(created["id"])
        except BiClientError as exc:
            if exc.status not in (409, 422):
                raise
            existing = self._find(resource, key, value)
            if not existing:
                raise
            self._request("PUT", f"/api/v1/{resource}/{existing['id']}", payload)
            return int(existing["id"])

    def ensure_database(self) -> int:
        existing = self._find("database", "database_name", self.database_name)
        payload = {
            "database_name": self.database_name,
            "sqlalchemy_uri": self.cube_sqlalchemy_uri,
            "expose_in_sqllab": True,
            "allow_ctas": False,
            "allow_cvas": False,
            "allow_dml": False,
            "allow_run_async": False,
            "extra": json.dumps(
                {
                    "allows_virtual_table_explore": True,
                    "disable_driver_ads": True,
                    "disable_customization": True,
                }
            ),
        }
        if existing:
            self._request("PUT", f"/api/v1/database/{existing['id']}", payload)
            return int(existing["id"])
        return self._create_or_update_on_conflict(
            "database", "database_name", self.database_name, payload
        )

    def ensure_dataset(self, view: str, database_id: int) -> int:
        existing = self._find("dataset", "table_name", view)
        if existing and int(existing.get("database", {}).get("id", database_id)) == database_id:
            return int(existing["id"])
        payload = superset_dataset_payload(view, database_id)
        if existing:
            self._request("PUT", f"/api/v1/dataset/{existing['id']}", payload)
            return int(existing["id"])
        return self._create_or_update_on_conflict("dataset", "table_name", view, payload)

    def ensure_chart(
        self,
        chart: ChartSpec,
        dataset_id: int,
        labels: LabelSpec | None = None,
        source_kind: str = "prototype",
    ) -> int:
        payload = superset_chart_payload(chart, dataset_id, labels, source_kind)
        existing = self._find("chart", "slice_name", chart.title)
        if existing:
            self._request("PUT", f"/api/v1/chart/{existing['id']}", payload)
            return int(existing["id"])
        return self._create_or_update_on_conflict("chart", "slice_name", chart.title, payload)

    def ensure_dashboard(self, spec: DashboardSpec, chart_entries: list[dict[str, Any]]) -> int:
        payload = superset_dashboard_payload(spec, chart_entries)
        existing = self._find("dashboard", "dashboard_title", spec.title)
        if existing:
            dashboard_id = int(existing["id"])
            self._request("PUT", f"/api/v1/dashboard/{dashboard_id}", payload)
            return dashboard_id
        try:
            created = self._request("POST", "/api/v1/dashboard/", payload)
            dashboard_id = int(created["id"])
        except BiClientError as exc:
            if exc.status not in (409, 422):
                raise
            existing = self._find("dashboard", "dashboard_title", spec.title)
            if not existing:
                raise
            dashboard_id = int(existing["id"])
        # Create stores the payload but only the update path syncs the dashboard
        # slices from json_metadata["positions"].
        self._request("PUT", f"/api/v1/dashboard/{dashboard_id}", payload)
        return dashboard_id

    # --- entrypoint ------------------------------------------------------------

    def provision(self, spec: DashboardSpec) -> ProvisionResult:
        self.wait_ready()
        self.login()
        database_id = self.ensure_database()
        dataset_ids = {view: self.ensure_dataset(view, database_id) for view in spec.semantic_views}
        chart_entries: list[dict[str, Any]] = []
        for chart in spec.charts:
            chart_id = self.ensure_chart(
                chart, dataset_ids[chart.view], spec.labels, spec.source_kind
            )
            chart_entries.append(
                {"spec_id": chart.id, "id": chart_id, "title": chart.title}
            )
        dashboard_id = self.ensure_dashboard(spec, chart_entries)
        return ProvisionResult(
            tool=self.tool,
            dashboard_id=str(dashboard_id),
            dashboard_url=f"{self.base_url}/superset/dashboard/{dashboard_id}/",
            charts=tuple(f"{chart.id}:{chart.title}" for chart in spec.charts),
        )

    def status(self) -> dict[str, Any]:
        self.wait_ready()
        self.login()
        return {
            "databases": [d.get("database_name") for d in self._list("database")],
            "datasets": [d.get("table_name") for d in self._list("dataset")],
            "charts": [c.get("slice_name") for c in self._list("chart")],
            "dashboards": [d.get("dashboard_title") for d in self._list("dashboard")],
        }
