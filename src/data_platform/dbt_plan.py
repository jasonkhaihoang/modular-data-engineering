"""Pure planning for dbt runs: endpoint, catalog, arguments and environment."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path

from data_platform.io import storage

_ERROR_MARKERS = (
    "ERROR",
    "Error",
    "Exception",
    "Caused by",
    "unsupported",
    "Unsupported",
    "not supported",
    "must",
    "Invalid",
    "invalid",
)


@dataclass(frozen=True)
class DbtPlan:
    """Arguments and environment of one dbt invocation."""

    args: tuple[str, ...]
    env: dict[str, str]


def thrift_endpoint(project: str, env: Mapping[str, str]) -> tuple[str, int]:
    """Thrift Server for a dbt project: `DBT_THRIFT_HOST_<PROJECT>`/`_PORT_<PROJECT>`, then shared."""
    suffix = project.upper().replace("-", "_")
    host = env.get(f"DBT_THRIFT_HOST_{suffix}") or env.get("DBT_THRIFT_HOST") or "localhost"
    port = env.get(f"DBT_THRIFT_PORT_{suffix}") or env.get("DBT_THRIFT_PORT") or "10000"
    return host, int(port)


def project_catalog(project: str, env: Mapping[str, str]) -> str | None:
    """Unity Catalog catalog a project must run on, or None without Unity Catalog."""
    if not env.get("UNITY_CATALOG_URL"):
        return None
    return f"{project}_{env.get('ENV', 'dev')}"


def is_disposable_lake(root: str | Path, temp_root: Path, env: Mapping[str, str]) -> bool:
    """Catalog reset is only safe for disposable temp lakes or explicit opt-in."""
    if env.get("DBT_ALLOW_CATALOG_RESET", "").lower() == "true":
        return True
    if storage.is_remote_path(root):
        return False
    return Path(root).resolve().is_relative_to(temp_root.resolve())


def select_for(layers: Sequence[str] | None, select: str | None) -> str:
    if select:
        return select
    # dbt uses spaces for union and commas for intersection.
    return " ".join(f"tag:{layer}" for layer in (layers or ["silver", "gold"]))


def plan_dbt_run(
    command: str,
    *,
    project_path: Path,
    lake_root: str | Path,
    disposable: bool,
    endpoint: tuple[str, int],
    catalog: str | None,
    env: Mapping[str, str],
    select: str | None = None,
    full_refresh: bool = False,
    extra_args: Sequence[str] = (),
) -> DbtPlan:
    """Plan one dbt invocation.

    Disposable lakes share one server, so its catalog entries may point at any of
    them. Every invocation on one rebinds the tables it uses (`DBT_RESET_CATALOG`);
    remembering a "current" lake would be wrong after any run that selects only
    some models.
    """
    host, port = endpoint
    args = [command, "--project-dir", str(project_path), "--profiles-dir", str(project_path)]
    args += ["--target", "dev", "--no-use-colors"]
    if select:
        args += ["--select", select]
    if full_refresh:
        args.append("--full-refresh")
    args += extra_args
    run_env = {
        **env,
        "LAKE_ROOT": str(lake_root),
        "DBT_THRIFT_HOST": host,
        "DBT_THRIFT_PORT": str(port),
        "DBT_PROFILES_DIR": str(project_path),
        "DBT_SEND_ANONYMOUS_USAGE_STATS": "false",
        "DBT_RESET_CATALOG": "true" if disposable else "false",
        "DBT_CATALOG_MANAGED": "true" if catalog and not disposable else "false",
    }
    if catalog:
        run_env["UC_CATALOG"] = catalog
    return DbtPlan(tuple(args), run_env)


def failure_report(command: str, returncode: int, output: str) -> str:
    """Head, error lines and tail of a failed dbt invocation."""
    errors = [
        line for line in output.splitlines() if any(marker in line for marker in _ERROR_MARKERS)
    ]
    return (
        f"dbt {command} failed ({returncode}):\n{output[:2500]}\n...\n"
        + "\n".join(errors[:80])
        + f"\n...\n{output[-4000:]}"
    )
