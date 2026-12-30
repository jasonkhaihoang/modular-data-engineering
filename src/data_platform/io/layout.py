"""Pure logical-table address resolution for one domain and lake root."""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path

LAYERS = ("raw", "bronze", "silver", "gold", "control")


def _is_remote(path: str | Path) -> bool:
    return isinstance(path, str) and "://" in path


@dataclass(frozen=True)
class AddressLayout:
    """Resolve logical table names to addresses without touching I/O."""

    domain: str
    lake_root: str | Path

    def __post_init__(self) -> None:
        if not self.domain:
            raise ValueError("domain is required")
        if _is_remote(self.lake_root):
            object.__setattr__(self, "lake_root", str(self.lake_root).rstrip("/"))
        else:
            object.__setattr__(self, "lake_root", Path(self.lake_root))

    @property
    def is_remote(self) -> bool:
        return _is_remote(self.lake_root)

    def layer_path(self, layer: str, entity: str) -> str | Path:
        if layer not in LAYERS or not entity:
            raise ValueError(f"unknown lake layer/entity: {layer!r}/{entity!r}")
        if self.is_remote:
            return f"{self.lake_root}/{self.domain}/{layer}/{entity}"
        return self.lake_root / self.domain / layer / entity

    def table_path(self, table: str) -> str | Path:
        layer, sep, entity = table.partition("_")
        if not sep or layer not in LAYERS or not entity:
            raise ValueError(f"unknown logical table: {table!r}")
        return self.layer_path(layer, entity)
