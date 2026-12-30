from __future__ import annotations

import os
from pathlib import Path

from data_platform.io.storage import is_remote_path

REFERENCE = Path("data/reference")
CONTRACTS = Path("contracts")


def lake_root_from_env() -> str | Path:
    """Read the lake root in an entrypoint; pure layout code takes it explicitly."""
    value = os.environ.get("LAKE_ROOT", "data/lake")
    return value.rstrip("/") if is_remote_path(value) else Path(value)
