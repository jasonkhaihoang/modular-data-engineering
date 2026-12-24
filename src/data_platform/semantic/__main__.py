"""CLI entry point for `python -m data_platform.semantic`."""

from __future__ import annotations

from .generation import main

if __name__ == "__main__":  # pragma: no cover - module entry point
    raise SystemExit(main())
