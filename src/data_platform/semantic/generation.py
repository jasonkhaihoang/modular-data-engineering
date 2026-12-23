"""Deterministic Ossie -> Cube generation shell (FR-18, AC-27).

The shell is deliberately thin: load and validate the domain's environment-
agnostic Ossie models, resolve `{catalog}` to `<domain>_<env>`, call the pinned
`apache-ossie-cube` converter, verify the generated Cube model (domain-prefixed
views/cubes, env-resolved `sql_table`, every metric mapped to its Ossie
definition, no pre-aggregations or caching), and only then write the build/start
artifact atomically. Nothing is written when any model fails validation or
conversion.
"""

from __future__ import annotations

import argparse
import copy
import json
import os
import sys
import tempfile
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import yaml

from .inputs import SEMANTIC_ROOT, load_domain_documents
from .validation import CATALOG_TOKEN, SemanticError, SemanticModel, semantic_models

REPO_ROOT = Path(__file__).resolve().parents[3]
DEFAULT_OUTPUT_ROOT = REPO_ROOT / "build" / "cube"
MANIFEST_NAME = ".semantic-manifest.json"
ENVIRONMENTS = ("dev", "test", "prod")

_FORBIDDEN_MODEL_KEYS = frozenset(
    {
        "pre_aggregations",
        "preAggregations",
        "refresh_key",
        "scheduled_refresh",
        "cache",
        "caching",
    }
)


@dataclass(frozen=True)
class GenerationResult:
    """Outcome of one domain generation run."""

    domain: str
    env: str
    output_dir: Path
    files: tuple[str, ...]
    removed: tuple[str, ...]


def _converter():
    """Import the pinned Apache Ossie Cube converter lazily with a clear failure."""
    try:
        from ossie_cube import ConversionError, IssueType, convert_ossie_to_cube
    except ModuleNotFoundError as exc:  # pragma: no cover - install-time failure
        raise SemanticError(
            "pinned converter 'apache-ossie-cube' is not installed; install the "
            "pinned Git dependency from pyproject.toml"
        ) from exc
    return convert_ossie_to_cube, ConversionError, IssueType


def _validate_target(domain: str, env: str) -> None:
    if not domain or not all(part.isidentifier() for part in domain.split("_")):
        raise SemanticError(f"semantic domain '{domain}' must be an identifier")
    if env not in ENVIRONMENTS:
        raise SemanticError(
            f"unsupported environment '{env}' (expected one of {', '.join(ENVIRONMENTS)})"
        )


def resolve_catalog(document: dict[str, Any], domain: str, env: str) -> dict[str, Any]:
    """Return a copy of the model with `{catalog}` resolved to `<domain>_<env>`."""
    resolved = copy.deepcopy(document)
    catalog = f"{domain}_{env}"
    for dataset in resolved.get("datasets") or []:
        source = dataset.get("source")
        if not isinstance(source, str) or not source.startswith(f"{CATALOG_TOKEN}."):
            raise SemanticError(
                f"dataset '{dataset.get('name')}': source {source!r} does not start with "
                f"the catalog token '{CATALOG_TOKEN}'"
            )
        dataset["source"] = catalog + source[len(CATALOG_TOKEN) :]
    return resolved


def build_domain_files(
    domain: str, env: str, *, semantic_root: Path | str = SEMANTIC_ROOT
) -> dict[str, str]:
    """Validate, resolve and convert one domain; return {relative path: YAML text}.

    Pure with respect to the repository: nothing is written. Raises
    `SemanticError` when validation, conversion or output verification fails.
    """
    _validate_target(domain, env)
    contract, documents = load_domain_documents(domain, semantic_root)
    models = semantic_models(domain, contract, documents)

    convert, conversion_error, issue_type = _converter()
    allowed_issues = {issue_type.CUBE_LEVEL_AI_CONTEXT_INERT}
    files: dict[str, str] = {}
    for model in models:
        resolved = resolve_catalog(dict(model.document), domain, env)
        resolved_yaml = yaml.safe_dump(resolved, sort_keys=False, allow_unicode=True)
        try:
            generated, issues = convert(resolved_yaml)
        except conversion_error as exc:
            raise SemanticError(
                f"view '{model.view}': pinned Apache Ossie Cube converter rejected the "
                f"model: {exc}"
            ) from None
        fatal = [issue for issue in issues if issue.issue_type not in allowed_issues]
        if fatal:
            details = "; ".join(str(issue) for issue in fatal)
            raise SemanticError(
                f"view '{model.view}': converter reported {len(fatal)} conversion "
                f"issue(s): {details}"
            )
        _verify_generated(domain, env, model, resolved, generated)
        for path, content in sorted(generated.items()):
            if path in files:
                raise SemanticError(
                    f"view '{model.view}': generated file '{path}' collides with another "
                    "model's output"
                )
            files[path] = content
    if not files:
        raise SemanticError(f"semantic domain '{domain}': generation produced no Cube files")
    return dict(sorted(files.items()))


# --- generated output verification ----------------------------------------------


def _iter_mapping_keys(value: Any):
    if isinstance(value, dict):
        for key, child in value.items():
            yield key, child
            yield from _iter_mapping_keys(child)
    elif isinstance(value, list):
        for item in value:
            yield from _iter_mapping_keys(item)


def _load_generated(path: str, content: str) -> dict[str, Any]:
    document = yaml.safe_load(content)
    if not isinstance(document, dict):
        raise SemanticError(f"generated Cube file '{path}' is not a mapping")
    return document


def _verify_no_pre_aggregations(path: str, content: str, document: dict[str, Any]) -> None:
    for key, _ in _iter_mapping_keys(document):
        if key in _FORBIDDEN_MODEL_KEYS:
            raise SemanticError(
                f"generated Cube file '{path}' contains forbidden caching key '{key}'; "
                "pre-aggregations and caching are not allowed in the semantic layer"
            )
    for token in ("pre_aggregations", "preAggregations", "refresh_key"):
        if token in content:
            raise SemanticError(
                f"generated Cube file '{path}' mentions forbidden caching key '{token}'"
            )


def _measure_provenance(measure: dict[str, Any]) -> dict[str, Any]:
    meta = measure.get("meta") or {}
    return meta.get("ossie") or {}


def _verify_metric_mapping(
    view: str,
    document: dict[str, Any],
    cubes: dict[str, dict[str, Any]],
) -> None:
    dataset_scoped: list[tuple[str, str]] = []
    for dataset in document["datasets"]:
        for metric in dataset.get("metrics") or []:
            dataset_scoped.append((metric["name"], metric["expression"]["sql"].strip()))
    model_scoped: list[tuple[str, str]] = [
        (metric["name"], metric["expression"]["sql"].strip())
        for metric in document.get("metrics") or []
    ]
    public_measures: dict[str, list[tuple[str, dict[str, Any]]]] = {}
    for cube_name, cube in cubes.items():
        for measure in cube.get("measures") or []:
            if not isinstance(measure, dict):
                continue
            if measure.get("public", True) is not False:
                public_measures.setdefault(measure["name"], []).append((cube_name, measure))

    def expect_matches(name: str, sql: str, kind: str) -> None:
        matches = []
        for cube_name, measure in public_measures.get(name, []):
            provenance = _measure_provenance(measure)
            if kind == "dataset":
                metric_meta = provenance.get("dataset_metric") or {}
                expression = (metric_meta.get("expression") or {}).get("sql")
                if metric_meta.get("name") == name and expression == sql:
                    matches.append(cube_name)
            else:
                expression = (provenance.get("expression") or {}).get("sql")
                if provenance.get("model_scoped") is True and expression == sql:
                    matches.append(cube_name)
        if len(matches) != 1:
            raise SemanticError(
                f"view '{view}': metric '{name}' does not map back to a single public "
                f"Cube measure carrying its Ossie definition {sql!r} (matches: {matches})"
            )

    for name, sql in dataset_scoped:
        expect_matches(name, sql, "dataset")
    for name, sql in model_scoped:
        expect_matches(name, sql, "model")
    declared = {name for name, _ in dataset_scoped} | {name for name, _ in model_scoped}
    extra = sorted(set(public_measures) - declared)
    if extra:
        raise SemanticError(
            f"view '{view}': generated Cube measures {extra} are not derived from an "
            "Ossie metric"
        )


def _verify_generated(
    domain: str,
    env: str,
    model: SemanticModel,
    resolved: dict[str, Any],
    generated: dict[str, str],
) -> None:
    catalog = f"{domain}_{env}"
    expected_sources = {dataset["source"] for dataset in resolved["datasets"]}

    files: dict[str, dict[str, Any]] = {}
    for path, content in sorted(generated.items()):
        document = _load_generated(path, content)
        _verify_no_pre_aggregations(path, content, document)
        files[path] = document

    cubes: dict[str, dict[str, Any]] = {}
    for path, document in files.items():
        for cube in document.get("cubes") or []:
            if not isinstance(cube, dict) or not cube.get("name"):
                raise SemanticError(f"generated Cube file '{path}' holds a cube without a name")
            name = cube["name"]
            if not name.startswith(f"{domain}_"):
                raise SemanticError(
                    f"generated Cube '{name}' is not domain-prefixed with '{domain}_'"
                )
            if "sql_table" not in cube or "sql" in cube:
                raise SemanticError(
                    f"generated Cube '{name}' must use a static sql_table source"
                )
            sql_table = cube["sql_table"]
            if sql_table not in expected_sources:
                raise SemanticError(
                    f"generated Cube '{name}' reads '{sql_table}', expected one of "
                    f"{sorted(expected_sources)} resolved for catalog '{catalog}'"
                )
            cubes[name] = cube

    views: list[str] = []
    for path, document in files.items():
        for view in document.get("views") or []:
            if not isinstance(view, dict) or not view.get("name"):
                raise SemanticError(f"generated Cube file '{path}' holds a view without a name")
            name = view["name"]
            if not name.startswith(f"{domain}_"):
                raise SemanticError(
                    f"generated Cube view '{name}' is not domain-prefixed with '{domain}_'"
                )
            if name != model.view:
                raise SemanticError(
                    f"generated Cube view '{name}' does not match the Ossie model view "
                    f"'{model.view}'"
                )
            for entry in view.get("cubes") or []:
                root = str(entry.get("join_path", "")).split(".")[0]
                if root not in cubes:
                    raise SemanticError(
                        f"generated Cube view '{name}' references unknown cube '{root}'"
                    )
            views.append(name)
    if views != [model.view]:
        raise SemanticError(
            f"view '{model.view}': expected exactly one generated Cube view named "
            f"'{model.view}', got {views}"
        )

    if not cubes:
        raise SemanticError(f"view '{model.view}': generation produced no Cube cubes")
    _verify_metric_mapping(model.view, resolved, cubes)


# --- atomic build/start output --------------------------------------------------


def _manifest_domains(output_dir: Path) -> dict[str, list[str]]:
    manifest_path = output_dir / MANIFEST_NAME
    if not manifest_path.is_file():
        return {}
    try:
        payload = json.loads(manifest_path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return {}
    domains = payload.get("domains") if isinstance(payload, dict) else None
    if not isinstance(domains, dict):
        return {}
    return {
        str(domain): [str(item) for item in values]
        for domain, values in domains.items()
        if isinstance(values, list)
    }


def _write_atomically(output_dir: Path, files: dict[str, str]) -> None:
    """Write every file via a temp sibling, renaming only after all writes succeed."""
    staged: list[tuple[Path, Path]] = []
    try:
        for relative, text in sorted(files.items()):
            target = output_dir / relative
            target.parent.mkdir(parents=True, exist_ok=True)
            handle, temp_name = tempfile.mkstemp(
                prefix=f".{target.name}.", dir=target.parent
            )
            temp_path = Path(temp_name)
            with os.fdopen(handle, "w", encoding="utf-8", newline="\n") as stream:
                stream.write(text)
            staged.append((temp_path, target))
        for temp_path, target in staged:
            os.replace(temp_path, target)
    except BaseException:
        for temp_path, _ in staged:
            try:
                temp_path.unlink(missing_ok=True)
            except OSError:  # pragma: no cover - best effort cleanup
                pass
        raise


def generate_domain(
    domain: str,
    env: str,
    *,
    semantic_root: Path | str = SEMANTIC_ROOT,
    output_dir: Path | str = DEFAULT_OUTPUT_ROOT,
) -> GenerationResult:
    """Generate and write one domain's Cube model as a build/start artifact.

    Validation and conversion complete before anything is written; existing
    files for the domain are replaced atomically and files a previous
    generation produced that are no longer generated are removed via the
    deterministic manifest.
    """
    files = build_domain_files(domain, env, semantic_root=semantic_root)
    output = Path(output_dir)
    previous = _manifest_domains(output)
    removed = sorted(
        relative
        for relative in previous.get(domain) or []
        if relative not in files
    )

    written: list[str] = []
    _write_atomically(output, files)
    written = sorted(files)
    for relative in removed:
        stale = output / relative
        if stale.is_file():
            stale.unlink()
    manifest = dict(previous)
    manifest[domain] = written
    payload = json.dumps(
        {"domains": {key: sorted(value) for key, value in sorted(manifest.items())}},
        indent=2,
        sort_keys=True,
    )
    _write_atomically(output, {MANIFEST_NAME: payload + "\n"})
    return GenerationResult(
        domain=domain,
        env=env,
        output_dir=output,
        files=tuple(written),
        removed=tuple(removed),
    )


# --- CLI ------------------------------------------------------------------------


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="python -m data_platform.semantic",
        description="Validate domain Ossie models and generate Cube models at build/start.",
    )
    sub = parser.add_subparsers(dest="command", required=True)
    generate = sub.add_parser(
        "generate",
        help="Validate a domain's Ossie model and generate its domain-prefixed Cube model",
    )
    generate.add_argument("--domain", required=True, help="domain name, e.g. shipping")
    generate.add_argument(
        "--env",
        default=os.environ.get("ENV", "dev"),
        help="environment to resolve into the <domain>_<env> catalog (dev|test|prod)",
    )
    generate.add_argument(
        "--output",
        default=os.environ.get("SEMANTIC_OUTPUT_DIR", str(DEFAULT_OUTPUT_ROOT)),
        help=f"Cube model output root (default: {DEFAULT_OUTPUT_ROOT})",
    )
    generate.add_argument(
        "--semantic-root",
        default=str(SEMANTIC_ROOT),
        help=f"root holding <domain>/*.ossie.yaml inputs (default: {SEMANTIC_ROOT})",
    )
    return parser


def main(argv: list[str] | None = None) -> int:
    args = _build_parser().parse_args(argv)
    try:
        result = generate_domain(
            args.domain,
            args.env,
            semantic_root=args.semantic_root,
            output_dir=args.output,
        )
    except SemanticError as exc:
        print(f"semantic generation failed: {exc}", file=sys.stderr)
        return 1
    for relative in result.files:
        print(f"generated {result.output_dir / relative}")
    return 0
