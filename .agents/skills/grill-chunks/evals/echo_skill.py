import os
from pathlib import Path

DEFAULT_SKILL = Path(__file__).resolve().parent.parent / "SKILL.md"


def call_api(prompt: str, options: dict, context: dict) -> dict:
    """Return the skill body under test.

    `verify_harness.py` points GRILL_CHUNKS_SKILL_PATH at a mutated copy to prove
    the deterministic contract assertions fail when the skill regresses.
    """
    path = Path(os.environ.get("GRILL_CHUNKS_SKILL_PATH") or DEFAULT_SKILL).resolve()
    return {"output": path.read_text(encoding="utf-8")}
