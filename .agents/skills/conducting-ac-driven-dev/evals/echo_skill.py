from pathlib import Path


def call_api(prompt: str, options: dict, context: dict) -> dict:
    skill = Path(__file__).resolve().parent.parent / "SKILL.md"
    return {"output": skill.read_text(encoding="utf-8")}
