"""Shared batch pipeline shell: sequence domain steps and return the verify result."""

from __future__ import annotations

from collections.abc import Callable

from data_platform.io.table_store import TableStore
from data_platform.verify import VerifySummary


def run_batch_pipeline(
    store: TableStore,
    *,
    ingest: Callable[[TableStore], None],
    run_silver: Callable[[], None],
    register_silver: Callable[[TableStore], None],
    run_gold: Callable[[TableStore], object],
    run_verify: Callable[[TableStore], VerifySummary],
) -> VerifySummary:
    """Run batch steps in order; entrypoints decide how the result maps to exit status."""
    ingest(store)
    run_silver()
    register_silver(store)
    run_gold(store)
    return run_verify(store)
