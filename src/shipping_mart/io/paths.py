from __future__ import annotations

from pathlib import Path

LAKE_ROOT = Path("data/lake")

RAW = LAKE_ROOT / "raw"
BRONZE = LAKE_ROOT / "bronze"
SILVER = LAKE_ROOT / "silver"
GOLD = LAKE_ROOT / "gold"

REFERENCE = Path("data/reference")
CONTRACTS = Path("contracts")
