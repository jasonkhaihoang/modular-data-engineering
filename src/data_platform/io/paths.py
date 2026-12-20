from __future__ import annotations

from pathlib import Path

LAKE_ROOT = Path("data/lake")
REFERENCE = Path("data/reference")
CONTRACTS = Path("contracts")
LAYERS = ("raw", "bronze", "silver", "gold")


def lake_path(domain: str, layer: str, entity: str) -> Path:
    return LAKE_ROOT / domain / layer / entity
