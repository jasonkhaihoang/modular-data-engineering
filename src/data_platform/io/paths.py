from __future__ import annotations

import os
from pathlib import Path

from data_platform.io.storage import is_remote_path

REFERENCE = Path("data/reference")
CONTRACTS = Path("contracts")


def normalize_root(value: str | Path) -> str | Path:
    if is_remote_path(value):
        return str(value).rstrip("/")
    return Path(value)


def lake_root_from_env() -> str | Path:
    """Read the lake root in an entrypoint; pure layout code takes it explicitly."""
    return normalize_root(os.environ.get("LAKE_ROOT", "data/lake"))
