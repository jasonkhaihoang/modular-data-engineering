"""Saved offsets of a Spark streaming checkpoint, on local disk or in an object store.

Spark owns the checkpoint. This module holds all we know about its layout: one
`offsets/<batch id>` text file per batch, with a hidden binary `.crc` file next
to each one on local disk. Callers see batch names and offset text only.
"""

from __future__ import annotations

import json
from collections.abc import Iterable
from pathlib import Path

from data_platform.io import storage
from data_platform.io.object_store import ObjectStore


def rewind_idle_offset(text: str, latest: int) -> str | None:
    """Return offset text rewound from `latest + 1` to `latest`, or None if unchanged.

    An offset further ahead than `latest + 1` means the source history went
    backwards (for example a recreated table), so it is rejected, not rewound.
    """
    lines = text.splitlines()
    if not lines:
        return None
    try:
        payload = json.loads(lines[-1])
    except json.JSONDecodeError:
        return None
    version = payload.get("reservoirVersion") if isinstance(payload, dict) else None
    if not isinstance(version, int) or version <= latest:
        return None
    if version > latest + 1:
        raise ValueError(
            f"checkpoint offset version {version} is ahead of latest source version {latest}; "
            "the source table may have been recreated"
        )
    payload["reservoirVersion"] = latest
    lines[-1] = json.dumps(payload, separators=(",", ":"))
    return "\n".join(lines) + "\n"


class StreamCheckpoint:
    """The saved offsets under one checkpoint location."""

    def __init__(self, location: str | Path, store: ObjectStore | None = None):
        self._offsets = storage.join_path(location, "offsets")
        remote = storage.is_remote_path(self._offsets)
        if remote and store is None:
            raise ValueError("an object store is required for remote streaming checkpoints")
        self._store = store if remote else None

    def has_offsets(self) -> bool:
        if self._store is not None:
            return self._store.has_entries(str(self._offsets))
        local = Path(self._offsets)
        return local.exists() and any(local.iterdir())

    def latest_offset(self) -> tuple[str, str] | None:
        """Name and text of the most recent batch's offsets, or None before the first batch."""
        if self._store is not None:
            texts = self._store.list_texts(str(self._offsets), suffix=None)
            name = _latest_batch(texts)
            return None if name is None else (name, texts[name])
        local = Path(self._offsets)
        name = _latest_batch(path.name for path in local.iterdir()) if local.exists() else None
        return None if name is None else (name, (local / name).read_text())

    def replace_offset(self, name: str, text: str) -> None:
        if self._store is not None:
            self._store.put_text(
                str(storage.join_path(self._offsets, name)), text, content_type="text/plain"
            )
            return
        Path(self._offsets, name).write_text(text)


def _latest_batch(names: Iterable[str]) -> str | None:
    return max((name for name in names if name.isdigit()), key=int, default=None)
