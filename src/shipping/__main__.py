"""`python -m shipping`: run the shipping batch pipeline."""

from __future__ import annotations

from data_platform import batch_main
from shipping import pipeline
from shipping.binding import BINDING
from shipping.reference import read_reference_entity

STEPS = batch_main.BatchSteps(
    ingest=lambda spark, store: pipeline.run_batch_ingest(
        store, read_fn=lambda entity: read_reference_entity(spark, entity)
    ),
    demo=pipeline.run_demo,
    run_silver=pipeline.run_silver,
    register_silver=pipeline.register_silver,
    run_gold=lambda store: pipeline.run_gold(store=store),
    run_verify=pipeline.run_verify,
)

if __name__ == "__main__":
    raise SystemExit(batch_main.main(None, BINDING, STEPS))
