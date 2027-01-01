"""`python -m finance`: run the finance batch pipeline."""

from __future__ import annotations

from data_platform import batch_main
from finance import pipeline
from finance.binding import BINDING

STEPS = batch_main.BatchSteps(
    ingest=lambda spark, store: pipeline.run_batch_ingest(store),
    demo=pipeline.run_demo,
    run_silver=pipeline.run_silver,
    register_silver=pipeline.register_silver,
    run_gold=lambda store: pipeline.run_gold(store=store),
    run_verify=pipeline.run_verify,
)

if __name__ == "__main__":
    raise SystemExit(batch_main.main(None, BINDING, STEPS))
