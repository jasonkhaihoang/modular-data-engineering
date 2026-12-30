from __future__ import annotations

import os
from pathlib import Path

REFERENCE = Path("data/reference")
CONTRACTS = Path("contracts")


def lake_root_from_env() -> Path:
    """Read the lake root in an entrypoint; pure layout code takes it explicitly."""
    return Path(os.environ.get("LAKE_ROOT", "data/lake"))
