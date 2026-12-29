import os
from pathlib import Path

DEFAULT_SKILL = Path(__file__).resolve().parent.parent / "SKILL.md"


def call_api(prompt: str, options: dict, context: dict) -> dict:
    """Return the skill body under test."""
    path = Path(os.environ.get("MODULARIZE_SKILL_PATH") or DEFAULT_SKILL).resolve()
    return {"output": path.read_text(encoding="utf-8")}
