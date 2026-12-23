"""Metabase adapter for the thin BI prototype (FR-20, AC-29 visual gate).

Metabase is prototype-only (not a permanent stack dependency). Native SQL
questions run the exact Cube SQL rendered from the same prototype spec used by
Superset: ``MEASURE(<semantic metric>)`` over the domain-prefixed Cube view,
with categorical/bar visualisations and one dashboard per domain.
"""

from __future__ import annotations

import os
import time
from typing import Any

from .common import BiClientError, ProvisionResult, request_json
from .spec import ChartSpec, DashboardSpec, LabelSpec, build_chart_sql

DEFAULT_METABASE_URL = "http://localhost:18090"
DEFAULT_METABASE_EMAIL = "prototype@example.com"
DEFAULT_METABASE_PASSWORD = "prototype-pass-123"
DEFAULT_METABASE_DATABASE = "Cube SQL API"
DEFAULT_CUBE_SQL_HOST = "cube"
DEFAULT_CUBE_SQL_PORT = 15432
DEFAULT_CUBE_SQL_USER = "cube"
DEFAULT_CUBE_SQL_PASSWORD = "cube"
DEFAULT_CUBE_SQL_DBNAME = "postgres"

METABASE_DISPLAYS = {"kpi": "scalar", "table": "table", "bar": "bar"}


def metabase_database_details(
    *,
    host: str | None = None,
    port: int | None = None,
    user: str | None = None,
    password: str | None = None,
    dbname: str | None = None,
) -> dict[str, Any]:
    """Cube SQL API connection details for Metabase's Postgres driver."""
    return {
        "host": host or os.environ.get("CUBE_SQL_HOST") or DEFAULT_CUBE_SQL_HOST,
        "port": int(port or os.environ.get("CUBE_SQL_PORT_INTERNAL") or DEFAULT_CUBE_SQL_PORT),
        "user": user or os.environ.get("CUBE_SQL_USER") or DEFAULT_CUBE_SQL_USER,
        "password": password or os.environ.get("CUBE_SQL_PASSWORD") or DEFAULT_CUBE_SQL_PASSWORD,
        "dbname": dbname or DEFAULT_CUBE_SQL_DBNAME,
        "ssl": False,
    }


def metabase_database_payload(
    *, name: str = DEFAULT_METABASE_DATABASE, details: dict[str, Any] | None = None
) -> dict[str, Any]:
    return {
        "engine": "postgres",
        "name": name,
        "details": details or metabase_database_details(),
        "is_full_sync": False,
        "is_on_demand": False,
        "auto_run_queries": True,
        "schedules": {},
    }


def metabase_column_settings(chart: ChartSpec, labels: LabelSpec | None = None) -> dict[str, Any]:
    """Human-readable column titles for dimensions and semantic measures."""
    settings: dict[str, Any] = {}
    dimension_label = labels.dimension_label if labels else (lambda name: name)
    metric_label = labels.metric_label if labels else (lambda name: name)
    for dimension in chart.dimensions:
        settings[f'["name","{dimension}"]'] = {
            "column_title": dimension_label(dimension)
        }
    for metric in chart.metrics:
        settings[f'["name","{metric}"]'] = {"column_title": metric_label(metric)}
    return settings


def metabase_visualization_settings(
    chart: ChartSpec, labels: LabelSpec | None = None
) -> dict[str, Any]:
    column_settings = metabase_column_settings(chart, labels)
    if chart.kind == "kpi":
        return {"scalar.field": chart.metrics[0]}
    if chart.kind == "table":
        return {"table.pivot": False, "column_settings": column_settings}
    dimension_label = labels.dimension_label if labels else (lambda name: name)
    metric_label = labels.metric_label if labels else (lambda name: name)
    return {
        "graph.dimensions": list(chart.dimensions),
        "graph.metrics": list(chart.metrics),
        "graph.show_values": True,
        "graph.x_axis.title_text": dimension_label(chart.dimensions[0]),
        "graph.y_axis.title_text": ", ".join(metric_label(m) for m in chart.metrics),
        "column_settings": column_settings,
    }


def metabase_card_payload(
    chart: ChartSpec, database_id: int, labels: LabelSpec | None = None
) -> dict[str, Any]:
    """Native SQL card payload; the query references semantic measures only."""
    sql = build_chart_sql(chart)
    return {
        "name": chart.title,
        "description": (
            f"Cube SQL API view {chart.view}; semantic MEASURE(...) references only "
            "(metrics come from semantic/<domain>/ Ossie models).\nPrototype query: {sql}"
        ),
        "display": METABASE_DISPLAYS[chart.kind],
        "dataset_query": {
            "type": "native",
            "native": {"query": sql, "template-tags": {}},
            "database": database_id,
        },
        "visualization_settings": metabase_visualization_settings(chart, labels),
        "collection_id": None,
        "parameters": [],
    }


def metabase_dashboard_payload(spec: DashboardSpec) -> dict[str, Any]:
    return {
        "name": spec.title,
        "description": spec.description,
        "collection_id": None,
        "parameters": [],
    }


def metabase_dashboard_cards_payload(
    spec: DashboardSpec, cards: list[dict[str, Any]]
) -> dict[str, Any]:
    """Grid layout for the provisioned cards (KPI row + one row per other chart)."""
    by_spec_id = {chart.id: chart for chart in spec.charts}
    ordered = sorted(
        cards, key=lambda entry: [c.id for c in spec.charts].index(entry["spec_id"])
    )
    kpi_cards = [entry for entry in ordered if by_spec_id[entry["spec_id"]].kind == "kpi"]
    other_cards = [entry for entry in ordered if by_spec_id[entry["spec_id"]].kind != "kpi"]
    entries: list[dict[str, Any]] = []
    if kpi_cards:
        width = max(24 // max(1, len(kpi_cards)), 4) if len(kpi_cards) <= 4 else 4
        for index, entry in enumerate(kpi_cards):
            entries.append(
                {
                    "id": -(index + 1),
                    "card_id": entry["id"],
                    "row": 0,
                    "col": index * width,
                    "size_x": width,
                    "size_y": 3,
                    "parameter_mappings": [],
                    "visualization_settings": {},
                }
            )
    row = 3
    for index, entry in enumerate(other_cards):
        chart = by_spec_id[entry["spec_id"]]
        # Stack non-KPI cards full width so wide tables and charts stay readable.
        size_y = 14 if chart.kind == "table" else 9
        entries.append(
            {
                "id": -(100 + index),
                "card_id": entry["id"],
                "row": row,
                "col": 0,
                "size_x": 24,
                "size_y": size_y,
                "parameter_mappings": [],
                "visualization_settings": {},
            }
        )
        row += size_y
    return {"cards": entries}


class MetabaseProvisioner:
    """Provision the thin prototype dashboard in one Metabase instance."""

    tool = "metabase"

    def __init__(
        self,
        base_url: str | None = None,
        *,
        email: str | None = None,
        password: str | None = None,
        database_name: str = DEFAULT_METABASE_DATABASE,
        database_details: dict[str, Any] | None = None,
        setup_site_name: str = "Vesper BI prototype",
        timeout: float = 90.0,
    ) -> None:
        self.base_url = (base_url or os.environ.get("METABASE_URL") or DEFAULT_METABASE_URL).rstrip("/")
        self.email = email or os.environ.get("METABASE_EMAIL") or DEFAULT_METABASE_EMAIL
        self.password = password or os.environ.get("METABASE_PASSWORD") or DEFAULT_METABASE_PASSWORD
        self.database_name = database_name
        self.database_details = database_details or metabase_database_details()
        self.setup_site_name = setup_site_name
        self.timeout = timeout
        self._session: str | None = None

    # --- HTTP ------------------------------------------------------------------

    def _headers(self) -> dict[str, str]:
        headers: dict[str, str] = {}
        if self._session:
            headers["X-Metabase-Session"] = self._session
        return headers

    def _request(
        self, method: str, path: str, body: Any = None, *, expected: tuple[int, ...] = (200, 201, 202)
    ) -> Any:
        return request_json(
            self.base_url + path,
            method=method,
            body=body,
            headers=self._headers(),
            timeout=self.timeout,
            expected=expected,
        )

    def wait_ready(self, timeout: float = 240.0) -> None:
        deadline = time.time() + timeout
        while time.time() < deadline:
            try:
                request_json(self.base_url + "/api/health", timeout=5.0)
                return
            except BiClientError:
                time.sleep(2.0)
        raise BiClientError(f"Metabase did not become ready at {self.base_url}")

    def ensure_session(self) -> str:
        if self._session:
            return self._session
        # First boot: use the one-time setup token to create the prototype admin.
        properties = request_json(
            self.base_url + "/api/session/properties", timeout=self.timeout
        )
        setup_token = properties.get("setup-token") if isinstance(properties, dict) else None
        if setup_token:
            try:
                setup_response = request_json(
                    self.base_url + "/api/setup",
                    method="POST",
                    body={
                        "token": setup_token,
                        "user": {
                            "first_name": "Prototype",
                            "last_name": "Admin",
                            "email": self.email,
                            "password": self.password,
                            "site_name": self.setup_site_name,
                        },
                        "prefs": {
                            "site_name": self.setup_site_name,
                            "allow_tracking": False,
                        },
                    },
                    timeout=self.timeout,
                )
            except BiClientError:
                setup_response = {}
        else:
            setup_response = {}
        if isinstance(setup_response, dict) and setup_response.get("id"):
            self._session = str(setup_response["id"])
            return self._session
        session = request_json(
            self.base_url + "/api/session",
            method="POST",
            body={"username": self.email, "password": self.password},
            timeout=self.timeout,
        )
        session_id = session.get("id") if isinstance(session, dict) else None
        if not session_id:
            raise BiClientError(f"Metabase login returned no session id: {session!r}")
        self._session = str(session_id)
        return self._session

    # --- lookup helpers --------------------------------------------------------

    def _list(self, resource: str) -> list[dict[str, Any]]:
        payload = self._request("GET", f"/api/{resource}")
        if isinstance(payload, dict) and isinstance(payload.get("data"), list):
            return payload["data"]
        if isinstance(payload, list):
            return payload
        raise BiClientError(f"Metabase {resource} list returned unexpected payload: {payload!r}")

    def _find(self, resource: str, key: str, value: str) -> dict[str, Any] | None:
        for item in self._list(resource):
            if item.get(key) == value:
                return item
        return None

    def ensure_database(self) -> int:
        existing = self._find("database", "name", self.database_name)
        payload = metabase_database_payload(
            name=self.database_name, details=self.database_details
        )
        if existing:
            self._request("PUT", f"/api/database/{existing['id']}", payload)
            return int(existing["id"])
        created = self._request("POST", "/api/database", payload)
        return int(created["id"])

    def ensure_card(
        self, chart: ChartSpec, database_id: int, labels: LabelSpec | None = None
    ) -> int:
        payload = metabase_card_payload(chart, database_id, labels)
        existing = self._find("card", "name", chart.title)
        if existing:
            card_id = int(existing["id"])
            update = dict(payload)
            update["id"] = card_id
            self._request("PUT", f"/api/card/{card_id}", update)
            return card_id
        created = self._request("POST", "/api/card", payload)
        return int(created["id"])

    def ensure_dashboard(self, spec: DashboardSpec, cards: list[dict[str, Any]]) -> int:
        existing = self._find("dashboard", "name", spec.title)
        payload = metabase_dashboard_payload(spec)
        if existing:
            dashboard_id = int(existing["id"])
            self._request("PUT", f"/api/dashboard/{dashboard_id}", payload)
        else:
            created = self._request("POST", "/api/dashboard", payload)
            dashboard_id = int(created["id"])
        cards_payload = metabase_dashboard_cards_payload(spec, cards)
        self._request(
            "PUT",
            f"/api/dashboard/{dashboard_id}/cards",
            cards_payload,
            expected=(200, 201, 202, 204),
        )
        return dashboard_id

    # --- entrypoint ------------------------------------------------------------

    def provision(self, spec: DashboardSpec) -> ProvisionResult:
        self.wait_ready()
        self.ensure_session()
        database_id = self.ensure_database()
        card_entries: list[dict[str, Any]] = []
        for chart in spec.charts:
            card_id = self.ensure_card(chart, database_id, spec.labels)
            card_entries.append({"spec_id": chart.id, "id": card_id, "title": chart.title})
        dashboard_id = self.ensure_dashboard(spec, card_entries)
        return ProvisionResult(
            tool=self.tool,
            dashboard_id=str(dashboard_id),
            dashboard_url=f"{self.base_url}/dashboard/{dashboard_id}",
            charts=tuple(f"{chart.id}:{chart.title}" for chart in spec.charts),
        )

    def status(self) -> dict[str, Any]:
        self.wait_ready()
        self.ensure_session()
        return {
            "databases": [d.get("name") for d in self._list("database")],
            "cards": [c.get("name") for c in self._list("card")],
            "dashboards": [d.get("name") for d in self._list("dashboard")],
        }
