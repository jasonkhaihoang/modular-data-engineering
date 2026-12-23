"""Pure Apache Ossie semantic-model contract validation (FR-17/18, AC-27).

No file I/O and no converter call: callers hand in parsed Ossie documents and the
domain coverage contract. Everything here fails closed with `SemanticError` and a
message naming the offending key, dataset, field, relationship or metric, so a
malformed or unsupported model is rejected before any Cube model is generated.

Canonical contract enforced on top of Apache Ossie 0.3.0.dev0:

- root keys, version, name, description and model-level AI context are required;
- sources are environment-agnostic (`{catalog}.gold.<table>`) and every dataset
  and model name is domain-prefixed (`<domain>_*`);
- fields are dimensions with a datatype and scalar, parseable SQL;
- dataset-scoped metrics aggregate declared fields or `source.<column>`;
  model-scoped metrics reference `dataset.field` and dataset metrics only through
  `AGG(dataset.metric)`; unknown/undeclared references fail;
- metric names are unique across the model;
- relationships address declared datasets and declared fields, and a model with
  several datasets must relate every one of them;
- the domain coverage contract requires a model per view, covering its gold
  dataset, required dimensions and required KPI metrics.
"""

from __future__ import annotations

import re
from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any

import sqlglot
from sqlglot import exp

OSSIE_VERSION = "0.3.0.dev0"
CATALOG_TOKEN = "{catalog}"
ALLOWED_SCHEMA = "gold"

DATA_TYPES = frozenset(
    {
        "String",
        "Integer",
        "Decimal",
        "Float",
        "Boolean",
        "Date",
        "Time",
        "DateTime",
        "DateTimeTz",
        "Opaque",
    }
)
CARDINALITIES = frozenset({"ManyToOne", "OneToMany", "OneToOne"})

_ROOT_KEYS = frozenset(
    {
        "version",
        "name",
        "description",
        "ai_context",
        "datasets",
        "relationships",
        "metrics",
        "nonportable_extensions",
    }
)
_DATASET_KEYS = frozenset(
    {
        "name",
        "source",
        "primary_key",
        "unique_keys",
        "description",
        "ai_context",
        "fields",
        "metrics",
        "nonportable_extensions",
    }
)
_FIELD_KEYS = frozenset(
    {
        "name",
        "expression",
        "dimension",
        "label",
        "display_name",
        "description",
        "datatype",
        "ai_context",
        "extended_metadata",
        "nonportable_extensions",
    }
)
_METRIC_KEYS = frozenset(
    {
        "name",
        "expression",
        "display_name",
        "description",
        "datatype",
        "ai_context",
        "extended_metadata",
        "nonportable_extensions",
    }
)
_RELATIONSHIP_KEYS = frozenset(
    {
        "name",
        "from",
        "to",
        "from_columns",
        "to_columns",
        "cardinality",
        "ai_context",
        "nonportable_extensions",
    }
)
_EXPRESSION_KEYS = frozenset({"sql", "nonportable_dialects"})
_CONTRACT_KEYS = frozenset({"domain", "views"})
_VIEW_KEYS = frozenset({"dataset", "dimensions", "metrics"})

_IDENTIFIER = re.compile(r"\A[A-Za-z_][A-Za-z0-9_]*\Z")

# Function names that read as aggregates; a field expression must stay scalar.
_AGGREGATE_FUNCTIONS = frozenset(
    {
        "AGG",
        "SUM",
        "AVG",
        "COUNT",
        "MIN",
        "MAX",
        "MEDIAN",
        "STDDEV",
        "STDDEV_POP",
        "STDDEV_SAMP",
        "VARIANCE",
        "VAR_POP",
        "VAR_SAMP",
        "ARRAY_AGG",
        "COLLECT_LIST",
        "COLLECT_SET",
        "APPROX_COUNT_DISTINCT",
        "PERCENTILE",
        "PERCENTILE_APPROX",
    }
)


class SemanticError(ValueError):
    """Raised when canonical Ossie input, a domain contract or generation breaks the semantic contract."""


@dataclass(frozen=True)
class SemanticModel:
    """One validated domain-owned Ossie model and the dataset it covers."""

    domain: str
    view: str
    dataset: str
    source: str
    document: Mapping[str, Any]


# --- generic helpers ------------------------------------------------------------


def _require_mapping(value: Any, where: str) -> Mapping[str, Any]:
    if not isinstance(value, Mapping):
        raise SemanticError(f"{where}: expected a mapping, got {type(value).__name__}")
    return value


def _require_list(value: Any, where: str, key: str) -> list[Any]:
    if not isinstance(value, list) or not value:
        raise SemanticError(f"{where}: '{key}' must be a non-empty list")
    return value


def _require_text(mapping: Mapping[str, Any], key: str, where: str) -> str:
    value = mapping.get(key)
    if not isinstance(value, str) or not value.strip():
        raise SemanticError(f"{where}: '{key}' is required and must be a non-empty string")
    return value


def _require_identifier(value: Any, where: str) -> str:
    if not isinstance(value, str) or not _IDENTIFIER.match(value):
        raise SemanticError(f"{where}: expected an identifier, got {value!r}")
    return value


def _reject_unknown_keys(mapping: Mapping[str, Any], allowed: frozenset[str], where: str) -> None:
    unknown = sorted(set(mapping) - allowed)
    if unknown:
        raise SemanticError(f"{where}: unsupported key '{unknown[0]}'")


def _validate_ai_context(ai_context: Any, where: str, *, require_instructions: bool = False) -> None:
    if ai_context is None:
        raise SemanticError(f"{where}: 'ai_context' is required for AI consumers")
    if isinstance(ai_context, str):
        if not ai_context.strip():
            raise SemanticError(f"{where}: 'ai_context' must not be empty")
        return
    if isinstance(ai_context, Mapping):
        instructions = ai_context.get("instructions")
        if require_instructions and (
            not isinstance(instructions, str) or not instructions.strip()
        ):
            raise SemanticError(f"{where}: 'ai_context' requires non-empty 'instructions'")
        if instructions is not None and (
            not isinstance(instructions, str) or not instructions.strip()
        ):
            raise SemanticError(f"{where}: 'ai_context.instructions' must be a non-empty string")
        described = False
        for key in ("synonyms", "examples"):
            values = ai_context.get(key)
            if values is None:
                continue
            if not isinstance(values, list) or not all(
                isinstance(item, str) and item.strip() for item in values
            ):
                raise SemanticError(
                    f"{where}: 'ai_context.{key}' must be a list of non-empty strings"
                )
            described = described or bool(values)
        if not (
            (isinstance(instructions, str) and instructions.strip())
            or described
        ):
            raise SemanticError(
                f"{where}: 'ai_context' needs 'instructions', 'synonyms' or 'examples'"
            )
        return
    raise SemanticError(
        f"{where}: 'ai_context' must be a non-empty string or a mapping with 'instructions'"
    )


def _parse_sql(sql: str, where: str) -> exp.Expression:
    try:
        statements = [statement for statement in sqlglot.parse(sql) if statement is not None]
    except sqlglot.errors.ParseError as exc:
        raise SemanticError(f"{where}: malformed SQL expression {sql!r}: {exc}") from None
    if len(statements) != 1:
        raise SemanticError(f"{where}: expression must be a single SQL expression, got {sql!r}")
    return statements[0]


def _validate_expression(expression: Any, where: str) -> tuple[str, exp.Expression]:
    expression = _require_mapping(expression, f"{where}: expression")
    _reject_unknown_keys(expression, _EXPRESSION_KEYS, f"{where}: expression")
    sql = expression.get("sql")
    if not isinstance(sql, str) or not sql.strip():
        raise SemanticError(f"{where}: expression requires a non-empty 'sql'")
    sql = sql.strip()
    return sql, _parse_sql(sql, where)


def _aggregate_calls(tree: exp.Expression) -> list[exp.Expression]:
    """`AGG(...)` calls: only model-scoped metrics may use them, over source measures."""
    calls = []
    for node in tree.walk():
        if isinstance(node, exp.Agg) or (
            isinstance(node, exp.Anonymous) and str(node.this).upper() == "AGG"
        ):
            calls.append(node)
    return calls


def _aggregate_argument(call: exp.Expression) -> exp.Column | None:
    if isinstance(call, exp.Agg):
        argument = call.this
    else:
        arguments = call.expressions
        if len(arguments) != 1:
            return None
        argument = arguments[0]
    return argument if isinstance(argument, exp.Column) else None


def _has_aggregate(tree: exp.Expression) -> bool:
    for node in tree.walk():
        if isinstance(node, exp.AggFunc):
            return True
        if isinstance(node, exp.Anonymous) and str(node.this).upper() in _AGGREGATE_FUNCTIONS:
            return True
    return False


def _column_parts(column: exp.Column) -> tuple[str, str] | None:
    if column.catalog or column.db:
        return None
    return str(column.table or ""), column.name


# --- datasets, fields, metrics, relationships ----------------------------------


def _validate_field(field: Any, where: str) -> tuple[str, dict[str, Any]]:
    field = _require_mapping(field, where)
    _reject_unknown_keys(field, _FIELD_KEYS, where)
    name = _require_identifier(field.get("name"), f"{where}: field name")
    where = f"{where}: field '{name}'"
    _, tree = _validate_expression(field.get("expression"), where)
    if _has_aggregate(tree):
        raise SemanticError(f"{where}: field expression must be scalar (no aggregate functions)")
    datatype = field.get("datatype")
    if datatype not in DATA_TYPES:
        raise SemanticError(f"{where}: 'datatype' is required and must be one of {sorted(DATA_TYPES)}")
    dimension = field.get("dimension")
    if not isinstance(dimension, Mapping):
        raise SemanticError(f"{where}: 'dimension' metadata is required (use {{is_time: false}} for non-time dimensions)")
    unknown = sorted(set(dimension) - {"is_time"})
    if unknown:
        raise SemanticError(f"{where}: unsupported dimension key '{unknown[0]}'")
    if "is_time" in dimension and not isinstance(dimension["is_time"], bool):
        raise SemanticError(f"{where}: dimension.is_time must be a boolean")
    _require_text(field, "description", where)
    if "ai_context" in field:
        _validate_ai_context(field["ai_context"], where)
    return name, dict(field)


def _validate_metric(metric: Any, where: str) -> dict[str, Any]:
    metric = _require_mapping(metric, where)
    _reject_unknown_keys(metric, _METRIC_KEYS, where)
    name = _require_identifier(metric.get("name"), f"{where}: metric name")
    where = f"{where}: metric '{name}'"
    sql, tree = _validate_expression(metric.get("expression"), where)
    datatype = metric.get("datatype")
    if datatype not in DATA_TYPES:
        raise SemanticError(f"{where}: 'datatype' is required and must be one of {sorted(DATA_TYPES)}")
    _require_text(metric, "description", where)
    if "ai_context" in metric:
        _validate_ai_context(metric["ai_context"], where)
    return {"name": name, "sql": sql, "tree": tree, "datatype": datatype}


def _validate_dataset_metric_references(
    tree: exp.Expression, where: str, field_names: dict[str, str]
) -> None:
    if _aggregate_calls(tree):
        raise SemanticError(
            f"{where}: AGG is only valid over a measure relation; aggregate declared "
            "fields or 'source.<column>' instead"
        )
    for column in tree.find_all(exp.Column):
        parts = _column_parts(column)
        if parts is None:
            raise SemanticError(f"{where}: unsupported qualified reference '{column.sql()}'")
        table, name = parts
        if table.lower() == "source":
            continue
        if table:
            raise SemanticError(
                f"{where}: reference '{table}.{name}' must be an unqualified declared field "
                "or a 'source.<column>' source column"
            )
        if name.lower() not in field_names:
            raise SemanticError(
                f"{where}: unknown field '{name}' (dataset declares {sorted(field_names.values())})"
            )


def _validate_model_metric_references(
    tree: exp.Expression, where: str, datasets: dict[str, dict[str, Any]]
) -> None:
    agg_arguments: set[int] = set()
    for call in _aggregate_calls(tree):
        column = _aggregate_argument(call)
        if column is None:
            raise SemanticError(f"{where}: AGG requires a single dataset.metric reference")
        parts = _column_parts(column)
        if parts is None or not parts[0]:
            raise SemanticError(
                f"{where}: AGG requires a single 'dataset.metric' reference, got '{column.sql()}'"
            )
        dataset_name, metric_name = parts
        info = datasets.get(dataset_name.lower())
        if info is None:
            raise SemanticError(f"{where}: AGG references unknown dataset '{dataset_name}'")
        if metric_name.lower() not in info["metrics"]:
            raise SemanticError(
                f"{where}: AGG references unknown dataset metric '{dataset_name}.{metric_name}'"
            )
        agg_arguments.add(id(column))
    for column in tree.find_all(exp.Column):
        if id(column) in agg_arguments:
            continue
        parts = _column_parts(column)
        if parts is None or not parts[0]:
            raise SemanticError(
                f"{where}: model-scoped metric must reference fields as 'dataset.field', "
                f"got '{column.sql()}'"
            )
        dataset_name, name = parts
        info = datasets.get(dataset_name.lower())
        if info is None:
            raise SemanticError(f"{where}: unknown dataset '{dataset_name}'")
        if name.lower() not in info["fields"]:
            if name.lower() in info["metrics"]:
                raise SemanticError(
                    f"{where}: metric reference '{dataset_name}.{name}' must be wrapped in AGG(...)"
                )
            raise SemanticError(f"{where}: unknown field '{dataset_name}.{name}'")


def _validate_dataset_metrics(
    metrics: Any,
    where: str,
    field_names: dict[str, str],
    seen_metrics: dict[str, str],
) -> dict[str, dict[str, Any]]:
    validated: dict[str, dict[str, Any]] = {}
    if metrics is None:
        return validated
    if not isinstance(metrics, list):
        raise SemanticError(f"{where}: 'metrics' must be a list")
    for index, metric in enumerate(metrics):
        item = _validate_metric(metric, f"{where}: metric {index}")
        key = item["name"].lower()
        if key in validated or key in seen_metrics:
            raise SemanticError(f"{where}: duplicate metric '{item['name']}'")
        if key in field_names:
            raise SemanticError(
                f"{where}: metric '{item['name']}' collides with a field of the same dataset"
            )
        _validate_dataset_metric_references(
            item["tree"], f"{where}: metric '{item['name']}'", field_names
        )
        validated[key] = item
        seen_metrics[key] = item["name"]
    return validated


def _validate_relationship(
    relationship: Any, where: str, datasets: dict[str, dict[str, Any]]
) -> tuple[str, str, str]:
    relationship = _require_mapping(relationship, where)
    _reject_unknown_keys(relationship, _RELATIONSHIP_KEYS, where)
    name = _require_identifier(relationship.get("name"), f"{where}: relationship name")
    where = f"relationship '{name}'"
    sides: dict[str, str] = {}
    for side in ("from", "to"):
        target = relationship.get(side)
        if not isinstance(target, str) or not target:
            raise SemanticError(f"{where}: '{side}' is required")
        info = datasets.get(target.lower())
        if info is None:
            raise SemanticError(f"{where}: unknown dataset '{target}' in '{side}'")
        sides[side] = target
    if sides["from"].lower() == sides["to"].lower():
        raise SemanticError(f"{where}: must connect two different datasets")
    cardinality = relationship.get("cardinality")
    if cardinality is not None and cardinality not in CARDINALITIES:
        raise SemanticError(
            f"{where}: 'cardinality' must be one of {sorted(CARDINALITIES)}"
        )
    columns: dict[str, list[str]] = {}
    for side in ("from", "to"):
        values = relationship.get(f"{side}_columns")
        if not isinstance(values, list) or not values:
            raise SemanticError(f"{where}: '{side}_columns' must be a non-empty list")
        if not all(isinstance(value, str) and value for value in values):
            raise SemanticError(f"{where}: '{side}_columns' must contain field names")
        if len({value.lower() for value in values}) != len(values):
            raise SemanticError(f"{where}: '{side}_columns' names a field more than once")
        declared = datasets[sides[side].lower()]["fields"]
        for column in values:
            if column.lower() not in declared:
                raise SemanticError(
                    f"{where}: column '{column}' is not a declared field of dataset "
                    f"'{sides[side]}'"
                )
        columns[side] = values
    if len(columns["from"]) != len(columns["to"]):
        raise SemanticError(
            f"{where}: 'from_columns' and 'to_columns' must have the same number of fields"
        )
    if "ai_context" in relationship:
        _validate_ai_context(relationship["ai_context"], where)
    return name, sides["from"], sides["to"]


def _validate_dataset(
    dataset: Any, where: str, domain: str | None, seen_metrics: dict[str, str]
) -> dict[str, Any]:
    dataset = _require_mapping(dataset, where)
    _reject_unknown_keys(dataset, _DATASET_KEYS, where)
    name = _require_identifier(dataset.get("name"), f"{where}: dataset name")
    where = f"dataset '{name}'"
    if domain is not None and not name.startswith(f"{domain}_"):
        raise SemanticError(f"{where}: dataset name must be domain-prefixed with '{domain}_'")
    source = dataset.get("source")
    if not isinstance(source, str):
        raise SemanticError(
            f"{where}: 'source' must be the environment-agnostic string "
            f"'{CATALOG_TOKEN}.{ALLOWED_SCHEMA}.<table>'"
        )
    prefix = f"{CATALOG_TOKEN}."
    if not source.startswith(prefix):
        raise SemanticError(
            f"{where}: source '{source}' must start with the environment-agnostic catalog "
            f"token '{CATALOG_TOKEN}' (for example '{CATALOG_TOKEN}.{ALLOWED_SCHEMA}.port_performance')"
        )
    parts = source[len(prefix) :].split(".")
    if len(parts) != 2 or not all(_IDENTIFIER.match(part) for part in parts):
        raise SemanticError(
            f"{where}: source '{source}' must be '{CATALOG_TOKEN}.{ALLOWED_SCHEMA}.<table>'"
        )
    if parts[0] != ALLOWED_SCHEMA:
        raise SemanticError(
            f"{where}: source '{source}' must expose the '{ALLOWED_SCHEMA}' schema"
        )
    _require_text(dataset, "description", where)
    if "ai_context" in dataset:
        _validate_ai_context(dataset["ai_context"], where)

    fields = _require_list(dataset.get("fields"), where, "fields")
    field_names: dict[str, str] = {}
    validated_fields: list[dict[str, Any]] = []
    for index, field in enumerate(fields):
        field_name, validated = _validate_field(field, f"{where}: field {index}")
        key = field_name.lower()
        if key in field_names:
            raise SemanticError(f"{where}: duplicate field '{field_name}'")
        field_names[key] = field_name
        validated_fields.append(validated)

    primary_key = dataset.get("primary_key")
    if not isinstance(primary_key, list) or not primary_key:
        raise SemanticError(f"{where}: 'primary_key' must be a non-empty list of declared fields")
    if len({k.lower() for k in primary_key}) != len(primary_key):
        raise SemanticError(f"{where}: 'primary_key' names a field more than once")
    for key_name in primary_key:
        if not isinstance(key_name, str) or key_name.lower() not in field_names:
            raise SemanticError(f"{where}: primary_key field '{key_name}' is not a declared field")

    metrics = _validate_dataset_metrics(
        dataset.get("metrics"), where, field_names, seen_metrics
    )
    return {
        "name": name,
        "source": source,
        "fields": field_names,
        "field_documents": {field["name"]: field for field in validated_fields},
        "metrics": metrics,
    }


def validate_model(model: Any, *, domain: str | None = None) -> str:
    """Validate one canonical Ossie model document and return its model name.

    Raises `SemanticError` naming the offending element when the document is
    malformed, uses unsupported keys or references an unknown dataset/field/
    relationship/metric.
    """
    model = _require_mapping(model, "Ossie model")
    _reject_unknown_keys(model, _ROOT_KEYS, "Ossie model")
    if "version" not in model:
        raise SemanticError("Ossie model: missing required 'version'")
    if str(model["version"]) != OSSIE_VERSION:
        raise SemanticError(
            f"Ossie model: unsupported version '{model['version']}' (supported: {OSSIE_VERSION})"
        )
    name = _require_identifier(model.get("name"), "Ossie model name")
    if domain is not None and not name.startswith(f"{domain}_"):
        raise SemanticError(f"Ossie model '{name}': name must be domain-prefixed with '{domain}_'")
    where = f"Ossie model '{name}'"
    _require_text(model, "description", where)
    _validate_ai_context(model.get("ai_context"), where, require_instructions=True)
    datasets = _require_list(model.get("datasets"), where, "datasets")

    dataset_info: dict[str, dict[str, Any]] = {}
    seen_metrics: dict[str, str] = {}
    for index, dataset in enumerate(datasets):
        info = _validate_dataset(dataset, f"{where}: dataset {index}", domain, seen_metrics)
        key = info["name"].lower()
        if key in dataset_info:
            raise SemanticError(f"{where}: duplicate dataset '{info['name']}'")
        dataset_info[key] = info

    relationships = model.get("relationships")
    participants: set[str] = set()
    relationship_names: set[str] = set()
    if relationships is not None:
        if not isinstance(relationships, list):
            raise SemanticError(f"{where}: 'relationships' must be a list")
        for index, relationship in enumerate(relationships):
            rel_name, from_dataset, to_dataset = _validate_relationship(
                relationship, f"{where}: relationship {index}", dataset_info
            )
            if rel_name.lower() in relationship_names:
                raise SemanticError(f"{where}: duplicate relationship '{rel_name}'")
            relationship_names.add(rel_name.lower())
            participants.update({from_dataset.lower(), to_dataset.lower()})
    if len(dataset_info) > 1:
        if not relationships:
            raise SemanticError(
                f"{where}: model with {len(dataset_info)} datasets requires relationships "
                "between them"
            )
        unlinked = sorted(
            info["name"] for key, info in dataset_info.items() if key not in participants
        )
        if unlinked:
            raise SemanticError(
                f"{where}: dataset(s) {', '.join(unlinked)} have no relationship; "
                "every dataset in a multi-dataset model must be related"
            )

    model_metrics = model.get("metrics")
    if model_metrics is not None:
        if not isinstance(model_metrics, list):
            raise SemanticError(f"{where}: 'metrics' must be a list")
        validated_metrics: dict[str, dict[str, Any]] = {}
        for index, metric in enumerate(model_metrics):
            item = _validate_metric(metric, f"{where}: metric {index}")
            key = item["name"].lower()
            if key in validated_metrics or key in seen_metrics:
                raise SemanticError(f"{where}: duplicate metric '{item['name']}'")
            _validate_model_metric_references(
                item["tree"], f"{where}: metric '{item['name']}'", dataset_info
            )
            validated_metrics[key] = item
            seen_metrics[key] = item["name"]
    return name


# --- domain coverage contract ---------------------------------------------------


def _validate_view_coverage(domain: str, view: str, spec: Any, document: Mapping[str, Any]) -> None:
    spec = _require_mapping(spec, f"contract view '{view}'")
    _reject_unknown_keys(spec, _VIEW_KEYS, f"contract view '{view}'")
    dataset_ref = spec.get("dataset")
    if not isinstance(dataset_ref, str) or "." not in dataset_ref:
        raise SemanticError(
            f"contract view '{view}': 'dataset' must be '<schema>.<table>' (for example 'gold.port_performance')"
        )
    schema, table = dataset_ref.split(".", 1)
    if schema != ALLOWED_SCHEMA or not _IDENTIFIER.match(table):
        raise SemanticError(
            f"contract view '{view}': dataset '{dataset_ref}' must be '{ALLOWED_SCHEMA}.<table>'"
        )
    expected_source = f"{CATALOG_TOKEN}.{dataset_ref}"
    matching = [ds for ds in document["datasets"] if ds.get("source") == expected_source]
    if not matching:
        raise SemanticError(
            f"view '{view}': required dataset '{dataset_ref}' ({expected_source}) is not "
            "declared by the Ossie model"
        )
    dataset = matching[0]
    fields = {field["name"]: field for field in dataset.get("fields") or []}

    dimensions = spec.get("dimensions")
    if not isinstance(dimensions, list) or not dimensions:
        raise SemanticError(f"contract view '{view}': 'dimensions' must be a non-empty list")
    for dimension in dimensions:
        if not isinstance(dimension, str) or not dimension:
            raise SemanticError(f"contract view '{view}': dimensions must be field names")
        field = fields.get(dimension)
        if field is None or "dimension" not in field:
            raise SemanticError(
                f"view '{view}': required dimension '{dimension}' is not declared on dataset "
                f"'{dataset['name']}'"
            )

    metrics = spec.get("metrics")
    if not isinstance(metrics, list) or not metrics:
        raise SemanticError(f"contract view '{view}': 'metrics' must be a non-empty list")
    declared_metrics = {metric["name"] for metric in dataset.get("metrics") or []}
    declared_metrics |= {metric["name"] for metric in document.get("metrics") or []}
    missing_metrics = sorted(
        metric for metric in metrics if isinstance(metric, str) and metric not in declared_metrics
    )
    if missing_metrics:
        raise SemanticError(
            f"view '{view}': required metric(s) missing from the Ossie model: "
            f"{', '.join(missing_metrics)}"
        )
    if any(not isinstance(metric, str) or not metric for metric in metrics):
        raise SemanticError(f"contract view '{view}': metrics must be metric names")


def validate_domain_models(
    domain: str, contract: Any, documents: list[Mapping[str, Any]]
) -> tuple[str, ...]:
    """Validate a domain's coverage contract against its parsed Ossie documents.

    Returns the sorted view names the domain declares.
    """
    _require_identifier(domain, "semantic domain")
    contract = _require_mapping(contract, "semantic contract")
    _reject_unknown_keys(contract, _CONTRACT_KEYS, "semantic contract")
    if contract.get("domain") != domain:
        raise SemanticError(
            f"semantic contract: domain '{contract.get('domain')}' does not match '{domain}'"
        )
    views = _require_mapping(contract.get("views"), "semantic contract views")
    if not views:
        raise SemanticError("semantic contract views: 'views' must be non-empty")
    for view in views:
        if not view.startswith(f"{domain}_"):
            raise SemanticError(
                f"semantic contract: view '{view}' must be domain-prefixed with '{domain}_'"
            )

    by_view: dict[str, Mapping[str, Any]] = {}
    for document in documents:
        name = validate_model(document, domain=domain)
        if name in by_view:
            raise SemanticError(f"domain '{domain}': duplicate Ossie model '{name}'")
        by_view[name] = document
    missing = sorted(set(views) - set(by_view))
    if missing:
        raise SemanticError(
            f"domain '{domain}': missing Ossie model for required view(s): {', '.join(missing)}"
        )
    unlisted = sorted(set(by_view) - set(views))
    if unlisted:
        raise SemanticError(
            f"domain '{domain}': Ossie model(s) not declared in the contract: {', '.join(unlisted)}"
        )
    for view in sorted(views):
        _validate_view_coverage(domain, view, views[view], by_view[view])
    return tuple(sorted(views))


def semantic_models(
    domain: str, contract: Mapping[str, Any], documents: list[Mapping[str, Any]]
) -> tuple[SemanticModel, ...]:
    """Pair each validated Ossie document with the dataset its contract view covers."""
    views = validate_domain_models(domain, contract, documents)
    by_view = {document["name"]: document for document in documents}
    result = []
    for view in views:
        dataset = contract["views"][view]["dataset"]
        result.append(
            SemanticModel(
                domain=domain,
                view=view,
                dataset=dataset,
                source=f"{CATALOG_TOKEN}.{dataset}",
                document=by_view[view],
            )
        )
    return tuple(result)
