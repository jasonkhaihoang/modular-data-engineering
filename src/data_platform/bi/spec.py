"""Versioned BI dashboard specifications (FR-20, AC-29).

Two versioned spec kinds live under ``dashboards/<domain>/``, both authored in
semantic terms only (Cube views, dimensions, metrics, optional filters and
ordering):

- ``prototype.yaml`` — the thin M4 visual-gate prototype (#44), provisioned
  into Superset and the prototype-only Metabase fallback;
- ``governed.yaml`` — the full governed KPI dashboards (#45), provisioned into
  the permanent Superset service at startup. A governed file declares one or
  more dashboards covering every semantic view in the domain contract.

The platform builds the Cube SQL (``MEASURE(<metric>)`` over the
domain-prefixed view) and translates the same spec into the BI surfaces, so
neither BI tool nor this module hand-authors a metric formula.

The module is pure apart from reading the versioned YAML/config artefacts and
the domain semantic contracts; no services or tool APIs are touched here.
"""

from __future__ import annotations

import re
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from data_platform.domain_binding import available_domains
from data_platform.semantic.inputs import (
    CONTRACT_FILE,
    SEMANTIC_ROOT,
    load_domain_documents,
    load_yaml_document,
)
from data_platform.semantic.validation import semantic_models

REPO_ROOT = Path(__file__).resolve().parents[3]
DASHBOARDS_ROOT = REPO_ROOT / "dashboards"
PROTOTYPE_FILENAME = "prototype.yaml"
GOVERNED_FILENAME = "governed.yaml"
RT_DASHBOARD_FILENAME = "operations_rt.yaml"
DOMAINS = available_domains()
CHART_KINDS = frozenset({"kpi", "table", "bar"})
FILTER_OPERATORS = frozenset({"is_not_null"})
SOURCE_KINDS = frozenset({"prototype", "governed", "rt"})
IDENTIFIER = re.compile(r"\A[A-Za-z_][A-Za-z0-9_]*\Z")
FORBIDDEN_SQL_TOKENS = (
    "SUM(",
    "AVG(",
    "COUNT(",
    "MIN(",
    "MAX(",
    "CASE WHEN",
    "100.0 *",
)


class PrototypeSpecError(ValueError):
    """Raised when a dashboard spec is malformed or breaks the contract."""


# Governed specs raise the same validation error type; the alias keeps call
# sites readable without changing prototype error semantics.
GovernedSpecError = PrototypeSpecError
DashboardSpecError = PrototypeSpecError


@dataclass(frozen=True)
class FilterSpec:
    dimension: str
    operator: str = "is_not_null"


@dataclass(frozen=True)
class OrderSpec:
    field: str
    direction: str = "asc"


@dataclass(frozen=True)
class ChartSpec:
    id: str
    title: str
    kind: str
    view: str
    dimensions: tuple[str, ...]
    metrics: tuple[str, ...]
    filters: tuple[FilterSpec, ...] = ()
    order_by: OrderSpec | None = None
    limit: int | None = None


@dataclass(frozen=True)
class LabelSpec:
    """Presentation-only labels for semantic dimensions/metrics (no formulas)."""

    metrics: tuple[tuple[str, str], ...] = ()
    dimensions: tuple[tuple[str, str], ...] = ()

    def metric_label(self, metric: str) -> str:
        return dict(self.metrics).get(metric, metric)

    def dimension_label(self, dimension: str) -> str:
        return dict(self.dimensions).get(dimension, dimension)


@dataclass(frozen=True)
class DashboardSpec:
    version: int
    domain: str
    id: str
    title: str
    description: str
    semantic_views: tuple[str, ...]
    charts: tuple[ChartSpec, ...]
    source_path: Path
    labels: LabelSpec = LabelSpec()
    # "prototype" (thin visual-gate surface) or "governed" (full KPI surface);
    # controls the dashboard slug/uuid prefix and the Superset query label.
    source_kind: str = "prototype"


# --- load + validate -----------------------------------------------------------


def _require_mapping(value: Any, what: str) -> dict[str, Any]:
    if not isinstance(value, dict):
        raise PrototypeSpecError(f"{what}: expected a mapping")
    return value


def _require_keys(mapping: dict[str, Any], allowed: set[str], what: str) -> None:
    extra = sorted(set(mapping) - allowed)
    if extra:
        raise PrototypeSpecError(f"{what}: unknown key(s) {extra}")


def _string_list(value: Any, what: str, *, allow_empty: bool = True) -> tuple[str, ...]:
    if value is None:
        value = []
    if not isinstance(value, list) or not all(isinstance(item, str) for item in value):
        raise PrototypeSpecError(f"{what}: expected a list of strings")
    if not value and not allow_empty:
        raise PrototypeSpecError(f"{what}: must not be empty")
    for item in value:
        if not IDENTIFIER.match(item):
            raise PrototypeSpecError(f"{what}: invalid identifier '{item}'")
    if len(set(value)) != len(value):
        raise PrototypeSpecError(f"{what}: duplicate entries {value}")
    return tuple(value)


def _parse_filter(raw: Any, what: str) -> FilterSpec:
    mapping = _require_mapping(raw, what)
    _require_keys(mapping, {"dimension", "operator"}, what)
    dimension = mapping.get("dimension")
    operator = mapping.get("operator", "is_not_null")
    if not isinstance(dimension, str) or not IDENTIFIER.match(dimension):
        raise PrototypeSpecError(f"{what}: dimension must be an identifier")
    if operator not in FILTER_OPERATORS:
        raise PrototypeSpecError(
            f"{what}: unsupported filter operator '{operator}' "
            f"(expected one of {sorted(FILTER_OPERATORS)})"
        )
    return FilterSpec(dimension=dimension, operator=operator)


def _parse_order(raw: Any, what: str) -> OrderSpec | None:
    if raw is None:
        return None
    mapping = _require_mapping(raw, what)
    _require_keys(mapping, {"field", "direction"}, what)
    field = mapping.get("field")
    direction = str(mapping.get("direction", "asc")).lower()
    if not isinstance(field, str) or not IDENTIFIER.match(field):
        raise PrototypeSpecError(f"{what}: field must be an identifier")
    if direction not in {"asc", "desc"}:
        raise PrototypeSpecError(f"{what}: direction must be 'asc' or 'desc'")
    return OrderSpec(field=field, direction=direction)


def _parse_chart(raw: Any, what: str) -> ChartSpec:
    mapping = _require_mapping(raw, what)
    _require_keys(
        mapping,
        {"id", "title", "kind", "view", "dimensions", "metrics", "filters", "order_by", "limit"},
        what,
    )
    chart_id = mapping.get("id")
    title = mapping.get("title")
    kind = mapping.get("kind")
    view = mapping.get("view")
    if not isinstance(chart_id, str) or not IDENTIFIER.match(chart_id):
        raise PrototypeSpecError(f"{what}: id must be an identifier")
    if not isinstance(title, str) or not title.strip():
        raise PrototypeSpecError(f"{what}: title is required")
    if kind not in CHART_KINDS:
        raise PrototypeSpecError(
            f"{what}: unknown chart kind '{kind}' (expected one of {sorted(CHART_KINDS)})"
        )
    if not isinstance(view, str) or not IDENTIFIER.match(view):
        raise PrototypeSpecError(f"{what}: view must be an identifier")
    dimensions = _string_list(mapping.get("dimensions", []), f"{what}.dimensions")
    metrics = _string_list(mapping.get("metrics"), f"{what}.metrics", allow_empty=False)
    if kind == "kpi" and dimensions:
        raise PrototypeSpecError(f"{what}: kpi charts must not declare dimensions")
    if kind in {"table", "bar"} and not dimensions:
        raise PrototypeSpecError(f"{what}: {kind} charts must declare at least one dimension")
    if kind == "kpi" and len(metrics) != 1:
        raise PrototypeSpecError(f"{what}: kpi charts must declare a single metric")
    raw_filters = mapping.get("filters") or []
    if not isinstance(raw_filters, list):
        raise PrototypeSpecError(f"{what}.filters: expected a list")
    filters = tuple(
        _parse_filter(item, f"{what}.filters[{index}]")
        for index, item in enumerate(raw_filters)
    )
    order_by = _parse_order(mapping.get("order_by"), f"{what}.order_by")
    limit = mapping.get("limit")
    if limit is not None:
        if not isinstance(limit, int) or isinstance(limit, bool) or limit <= 0:
            raise PrototypeSpecError(f"{what}.limit: expected a positive integer")
        if limit > 1000:
            raise PrototypeSpecError(f"{what}.limit: must be <= 1000")
    return ChartSpec(
        id=chart_id,
        title=title.strip(),
        kind=kind,
        view=view,
        dimensions=dimensions,
        metrics=metrics,
        filters=filters,
        order_by=order_by,
        limit=limit,
    )


def _parse_labels(raw: Any, what: str) -> LabelSpec:
    if raw is None:
        return LabelSpec()
    mapping = _require_mapping(raw, what)
    _require_keys(mapping, {"metrics", "dimensions"}, what)

    def pairs(section: Any, section_name: str) -> tuple[tuple[str, str], ...]:
        if section is None:
            return ()
        values = _require_mapping(section, f"{what}.{section_name}")
        result: list[tuple[str, str]] = []
        for key, label in values.items():
            if not isinstance(key, str) or not IDENTIFIER.match(key):
                raise PrototypeSpecError(f"{what}.{section_name}: invalid identifier {key!r}")
            if not isinstance(label, str) or not label.strip():
                raise PrototypeSpecError(f"{what}.{section_name}.{key}: label must be text")
            result.append((key, label.strip()))
        return tuple(sorted(result))

    return LabelSpec(
        metrics=pairs(mapping.get("metrics"), "metrics"),
        dimensions=pairs(mapping.get("dimensions"), "dimensions"),
    )


def _parse_dashboard_block(
    raw: Any,
    *,
    source_path: Path,
    domain: str,
    labels: LabelSpec,
    source_kind: str,
    what: str,
) -> DashboardSpec:
    dashboard = _require_mapping(raw, what)
    _require_keys(
        dashboard,
        {"id", "title", "description", "semantic_views", "charts"},
        what,
    )
    dashboard_id = dashboard.get("id")
    title = dashboard.get("title")
    description = dashboard.get("description", "")
    if not isinstance(dashboard_id, str) or not IDENTIFIER.match(dashboard_id):
        raise PrototypeSpecError(f"{what}: id must be an identifier")
    if not isinstance(title, str) or not title.strip():
        raise PrototypeSpecError(f"{what}: title is required")
    if not isinstance(description, str):
        raise PrototypeSpecError(f"{what}: description must be text")
    semantic_views = _string_list(
        dashboard.get("semantic_views"), f"{what}.semantic_views", allow_empty=False
    )
    raw_charts = dashboard.get("charts")
    if not isinstance(raw_charts, list) or not raw_charts:
        raise PrototypeSpecError(f"{what}: charts must be a non-empty list")
    charts = tuple(
        _parse_chart(item, f"{what}.charts[{index}]")
        for index, item in enumerate(raw_charts)
    )
    ids = [chart.id for chart in charts]
    if len(set(ids)) != len(ids):
        raise PrototypeSpecError(f"{what}: duplicate chart ids {sorted(ids)}")
    used_views = {chart.view for chart in charts}
    if set(semantic_views) != used_views:
        raise PrototypeSpecError(
            f"{what}: semantic_views {sorted(semantic_views)} do not match chart "
            f"views {sorted(used_views)}"
        )
    return DashboardSpec(
        version=1,
        domain=domain,
        id=dashboard_id,
        title=title.strip(),
        description=description,
        semantic_views=semantic_views,
        charts=charts,
        source_path=source_path,
        labels=labels,
        source_kind=source_kind,
    )


def parse_dashboard_spec(
    document: Any,
    *,
    source_path: Path,
    semantic_root: Path | str = SEMANTIC_ROOT,
    source_kind: str = "prototype",
) -> DashboardSpec:
    """Validate one dashboard spec and its semantic model."""
    if source_kind not in SOURCE_KINDS:
        raise PrototypeSpecError(
            f"{source_path}: unsupported source kind {source_kind!r}"
        )
    root = _require_mapping(document, str(source_path))
    _require_keys(root, {"version", "domain", "dashboard", "labels"}, str(source_path))
    version = root.get("version")
    domain = root.get("domain")
    if version != 1:
        raise PrototypeSpecError(f"{source_path}: unsupported spec version {version!r}")
    if domain not in DOMAINS:
        raise PrototypeSpecError(
            f"{source_path}: domain must be one of {list(DOMAINS)}, got {domain!r}"
        )
    labels = _parse_labels(root.get("labels"), f"{source_path}.labels")
    spec = _parse_dashboard_block(
        root.get("dashboard"),
        source_path=source_path,
        domain=domain,
        labels=labels,
        source_kind=source_kind,
        what=f"{source_path}.dashboard",
    )
    validate_against_semantic(spec, semantic_root=semantic_root)
    return spec


def _require_governed_labels(spec: DashboardSpec) -> None:
    """Governed dashboards must label every metric and dimension they surface."""
    used_metrics = {metric for chart in spec.charts for metric in chart.metrics}
    used_dimensions = {
        dimension
        for chart in spec.charts
        for dimension in (
            *chart.dimensions,
            *(flt.dimension for flt in chart.filters),
        )
    }
    labeled_metrics = {name for name, _ in spec.labels.metrics}
    labeled_dimensions = {name for name, _ in spec.labels.dimensions}
    missing_metrics = sorted(used_metrics - labeled_metrics)
    if missing_metrics:
        raise PrototypeSpecError(
            f"{spec.source_path}: governed dashboard '{spec.id}' lacks readable labels "
            f"for metrics {missing_metrics}"
        )
    missing_dimensions = sorted(used_dimensions - labeled_dimensions)
    if missing_dimensions:
        raise PrototypeSpecError(
            f"{spec.source_path}: governed dashboard '{spec.id}' lacks readable labels "
            f"for dimensions {missing_dimensions}"
        )


def parse_governed_document(
    document: Any, *, source_path: Path, semantic_root: Path | str = SEMANTIC_ROOT
) -> tuple[DashboardSpec, ...]:
    """Validate one domain's versioned governed dashboard file (one or more dashboards)."""
    root = _require_mapping(document, str(source_path))
    _require_keys(root, {"version", "domain", "labels", "dashboards"}, str(source_path))
    version = root.get("version")
    domain = root.get("domain")
    if version != 1:
        raise PrototypeSpecError(f"{source_path}: unsupported spec version {version!r}")
    if domain not in DOMAINS:
        raise PrototypeSpecError(
            f"{source_path}: domain must be one of {list(DOMAINS)}, got {domain!r}"
        )
    labels = _parse_labels(root.get("labels"), f"{source_path}.labels")
    raw_dashboards = root.get("dashboards")
    if not isinstance(raw_dashboards, list) or not raw_dashboards:
        raise PrototypeSpecError(f"{source_path}: dashboards must be a non-empty list")
    specs = tuple(
        _parse_dashboard_block(
            item,
            source_path=source_path,
            domain=domain,
            labels=labels,
            source_kind="governed",
            what=f"{source_path}.dashboards[{index}]",
        )
        for index, item in enumerate(raw_dashboards)
    )
    ids = [spec.id for spec in specs]
    duplicates = sorted({value for value in ids if ids.count(value) > 1})
    if duplicates:
        raise PrototypeSpecError(f"{source_path}: duplicate dashboard ids {duplicates}")
    titles = [spec.title for spec in specs]
    duplicate_titles = sorted({value for value in titles if titles.count(value) > 1})
    if duplicate_titles:
        raise PrototypeSpecError(f"{source_path}: duplicate dashboard titles {duplicate_titles}")
    chart_titles = [chart.title for spec in specs for chart in spec.charts]
    duplicate_chart_titles = sorted(
        {value for value in chart_titles if chart_titles.count(value) > 1}
    )
    if duplicate_chart_titles:
        # Superset identifies charts by slice_name; duplicate titles would make
        # dashboards share/overwrite one chart instead of provisioning distinct panels.
        raise PrototypeSpecError(
            f"{source_path}: duplicate chart titles {duplicate_chart_titles}"
        )
    for spec in specs:
        validate_against_semantic(spec, semantic_root=semantic_root)
        _require_governed_labels(spec)
    contract, documents = load_domain_documents(domain, semantic_root)
    semantic_models(domain, contract, documents)
    declared_views = set(contract.get("views") or {})
    covered_views = {view for spec in specs for view in spec.semantic_views}
    missing_views = sorted(declared_views - covered_views)
    if missing_views:
        raise PrototypeSpecError(
            f"{source_path}: governed dashboards do not cover semantic views {missing_views}"
        )
    return specs


def validate_against_semantic(
    spec: DashboardSpec, *, semantic_root: Path | str = SEMANTIC_ROOT
) -> None:
    """Reject specs referencing views/dimensions/metrics outside the domain contract."""
    contract_path = Path(semantic_root) / spec.domain / CONTRACT_FILE
    if not contract_path.is_file():
        raise PrototypeSpecError(
            f"{spec.source_path}: semantic contract missing at {contract_path}"
        )
    contract, documents = load_domain_documents(spec.domain, semantic_root)
    semantic_models(spec.domain, contract, documents)
    if contract.get("domain") != spec.domain:
        raise PrototypeSpecError(
            f"{spec.source_path}: contract domain {contract.get('domain')!r} does not "
            f"match spec domain '{spec.domain}'"
        )
    views = contract.get("views") or {}
    all_metrics = {
        metric for view in views.values() for metric in (view.get("metrics") or [])
    }
    all_dimensions = {
        dimension
        for view in views.values()
        for dimension in (view.get("dimensions") or [])
    }
    unknown_label_metrics = sorted(
        name for name, _ in spec.labels.metrics if name not in all_metrics
    )
    if unknown_label_metrics:
        raise PrototypeSpecError(
            f"{spec.source_path}: labels.metrics {unknown_label_metrics} are not declared "
            "by the domain semantic contract"
        )
    unknown_label_dimensions = sorted(
        name for name, _ in spec.labels.dimensions if name not in all_dimensions
    )
    if unknown_label_dimensions:
        raise PrototypeSpecError(
            f"{spec.source_path}: labels.dimensions {unknown_label_dimensions} are not "
            "declared by the domain semantic contract"
        )
    for chart in spec.charts:
        what = f"{spec.source_path}: chart '{chart.id}'"
        view = views.get(chart.view)
        if view is None:
            raise PrototypeSpecError(f"{what}: unknown semantic view '{chart.view}'")
        allowed_dimensions = set(view.get("dimensions") or [])
        allowed_metrics = set(view.get("metrics") or [])
        unknown_metrics = sorted(set(chart.metrics) - allowed_metrics)
        if unknown_metrics:
            raise PrototypeSpecError(
                f"{what}: metrics {unknown_metrics} are not declared by view '{chart.view}'"
            )
        unknown_dimensions = sorted(
            (set(chart.dimensions) | {flt.dimension for flt in chart.filters})
            - allowed_dimensions
        )
        if unknown_dimensions:
            raise PrototypeSpecError(
                f"{what}: dimensions {unknown_dimensions} are not declared by view '{chart.view}'"
            )
        if chart.order_by is not None:
            field = chart.order_by.field
            if field not in set(chart.dimensions) | set(chart.metrics):
                raise PrototypeSpecError(
                    f"{what}: order_by field '{field}' must be a chart dimension or metric"
                )


def load_dashboard_spec(
    domain: str,
    *,
    root: Path | str = DASHBOARDS_ROOT,
    semantic_root: Path | str = SEMANTIC_ROOT,
    filename: str = PROTOTYPE_FILENAME,
    source_kind: str = "prototype",
) -> DashboardSpec:
    """Read and validate one domain dashboard spec (``dashboards/<domain>/<filename>``)."""
    path = Path(root) / domain / filename
    if not path.is_file():
        raise PrototypeSpecError(f"dashboard spec missing: {path}")
    document = load_yaml_document(path.read_text(), str(path))
    return parse_dashboard_spec(
        document,
        source_path=path,
        semantic_root=semantic_root,
        source_kind=source_kind,
    )


def load_rt_dashboard_spec(
    domain: str,
    *,
    root: Path | str = DASHBOARDS_ROOT,
    semantic_root: Path | str = SEMANTIC_ROOT,
) -> DashboardSpec:
    """Read and validate ``dashboards/<domain>/operations_rt.yaml`` (#46)."""
    if domain not in DOMAINS:
        raise PrototypeSpecError(
            f"domain must be one of {list(DOMAINS)}, got {domain!r}"
        )
    return load_dashboard_spec(
        domain,
        root=root,
        semantic_root=semantic_root,
        filename=RT_DASHBOARD_FILENAME,
        source_kind="rt",
    )


def load_rt_dashboard_specs(
    *, root: Path | str = DASHBOARDS_ROOT, semantic_root: Path | str = SEMANTIC_ROOT
) -> tuple[DashboardSpec, ...]:
    """Load both domain RT operations specs in stable domain order."""
    return tuple(
        load_rt_dashboard_spec(domain, root=root, semantic_root=semantic_root)
        for domain in DOMAINS
    )


def load_prototype_specs(
    *, root: Path | str = DASHBOARDS_ROOT, semantic_root: Path | str = SEMANTIC_ROOT
) -> tuple[DashboardSpec, ...]:
    """Load both domain prototype specs in stable domain order."""
    return tuple(
        load_dashboard_spec(domain, root=root, semantic_root=semantic_root)
        for domain in DOMAINS
    )


def load_governed_dashboard_specs(
    domain: str, *, root: Path | str = DASHBOARDS_ROOT, semantic_root: Path | str = SEMANTIC_ROOT
) -> tuple[DashboardSpec, ...]:
    """Read and validate ``dashboards/<domain>/governed.yaml`` (one or more dashboards)."""
    if domain not in DOMAINS:
        raise PrototypeSpecError(
            f"domain must be one of {list(DOMAINS)}, got {domain!r}"
        )
    path = Path(root) / domain / GOVERNED_FILENAME
    if not path.is_file():
        raise PrototypeSpecError(f"governed dashboard spec missing: {path}")
    document = load_yaml_document(path.read_text(), str(path))
    return parse_governed_document(document, source_path=path, semantic_root=semantic_root)


def load_governed_specs(
    domain: str | None = None,
    *,
    root: Path | str = DASHBOARDS_ROOT,
    semantic_root: Path | str = SEMANTIC_ROOT,
) -> tuple[DashboardSpec, ...]:
    """Load governed dashboards for one domain or both in stable domain order.

    Dashboard titles and chart titles must be unique across all governed specs
    because Superset identifies dashboards/charts by those names in one instance.
    """
    domains = (domain,) if domain else DOMAINS
    specs: list[DashboardSpec] = []
    for item in domains:
        specs.extend(
            load_governed_dashboard_specs(item, root=root, semantic_root=semantic_root)
        )
    dashboard_titles = [spec.title for spec in specs]
    duplicate_dashboards = sorted(
        {title for title in dashboard_titles if dashboard_titles.count(title) > 1}
    )
    if duplicate_dashboards:
        raise PrototypeSpecError(f"duplicate governed dashboard titles {duplicate_dashboards}")
    chart_titles = [chart.title for spec in specs for chart in spec.charts]
    duplicate_charts = sorted(
        {title for title in chart_titles if chart_titles.count(title) > 1}
    )
    if duplicate_charts:
        raise PrototypeSpecError(f"duplicate governed chart titles {duplicate_charts}")
    return tuple(specs)


# --- semantic SQL rendering ----------------------------------------------------


def build_filter_sql(filter_spec: FilterSpec) -> str:
    if filter_spec.operator == "is_not_null":
        return f"{filter_spec.dimension} IS NOT NULL"
    raise PrototypeSpecError(f"unsupported filter operator '{filter_spec.operator}'")


def build_chart_sql(chart: ChartSpec) -> str:
    """Render Cube SQL using semantic measure references only (no metric formulas)."""
    if not chart.metrics:
        raise PrototypeSpecError(f"chart '{chart.id}': no metrics declared")
    select_items = [*chart.dimensions, *[f"MEASURE({metric}) AS {metric}" for metric in chart.metrics]]
    sql = f"SELECT {', '.join(select_items)} FROM {chart.view}"
    if chart.filters:
        sql += " WHERE " + " AND ".join(build_filter_sql(flt) for flt in chart.filters)
    if chart.dimensions:
        sql += " GROUP BY " + ", ".join(chart.dimensions)
    if chart.order_by is not None:
        field = chart.order_by.field
        expression = field if field in chart.dimensions else f"MEASURE({field})"
        sql += f" ORDER BY {expression} {chart.order_by.direction.upper()}"
    if chart.limit is not None:
        sql += f" LIMIT {chart.limit}"
    audit_semantic_sql(sql)
    return sql


def audit_semantic_sql(sql: str) -> None:
    """Fail if generated dashboard SQL embeds a hand-authored metric formula."""
    upper = sql.upper()
    for token in FORBIDDEN_SQL_TOKENS:
        if token in upper:
            raise PrototypeSpecError(
                f"dashboard SQL embeds a hand-authored metric formula token '{token}': {sql}"
            )
    if not re.search(r"\bMEASURE\([A-Za-z_][A-Za-z0-9_]*\)", sql):
        raise PrototypeSpecError(f"dashboard SQL has no semantic MEASURE(...) reference: {sql}")


def rendered_queries(spec: DashboardSpec) -> tuple[dict[str, str], ...]:
    """Return chart id/title/sql records used by both BI provisioners and evidence."""
    return tuple(
        {
            "id": chart.id,
            "title": chart.title,
            "kind": chart.kind,
            "view": chart.view,
            "sql": build_chart_sql(chart),
        }
        for chart in spec.charts
    )
