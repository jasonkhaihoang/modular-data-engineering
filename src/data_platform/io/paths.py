from __future__ import annotations

import os
from pathlib import Path

LAKE_ROOT = Path(os.environ.get("LAKE_ROOT", "data/lake"))
REFERENCE = Path("data/reference")
CONTRACTS = Path("contracts")
LAYERS = ("raw", "bronze", "silver", "gold", "control")


def lake_path(domain: str, layer: str, entity: str) -> Path:
    return LAKE_ROOT / domain / layer / entity
