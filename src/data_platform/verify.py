"""Pure verification result checks shared by CLI and DAG entrypoints."""

from __future__ import annotations

from collections.abc import Mapping

VerifySummary = dict[str, int | bool]


def failed_checks(summary: Mapping[str, int | bool | str]) -> list[str]:
    return [
        key
        for key, value in summary.items()
        if value is False or (key.endswith("_rows") and value == 0)
    ]


def failure_message(summary: Mapping[str, int | bool | str]) -> str | None:
    failed = failed_checks(summary)
    if not failed:
        return None
    return f"verify failed: {failed} :: {summary}"
