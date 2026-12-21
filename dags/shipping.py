from __future__ import annotations

import os
from datetime import datetime

from airflow import DAG
from airflow.operators.python import PythonOperator

from data_platform.io.spark import get_spark
from data_platform.io.store import DeltaStore
from shipping.pipeline import (
    ENTITIES,
    run_bronze,
    run_gold,
    run_silver,
    run_streaming_health,
    run_verify,
    seed_store,
)

SEED = 7
SCALE = "tiny"


ENV = os.environ.get("ENV", "dev")


def _store():
    return DeltaStore(get_spark("shipping-mart-airflow"), domain="shipping", env=ENV)


def task_seed():
    spark = get_spark("shipping-mart-airflow")
    try:
        seed_store(spark, _store(), SEED, SCALE)
    finally:
        spark.stop()


def task_bronze():
    run_bronze(_store(), ENTITIES)


def task_silver():
    # Airflow triggers dbt via the batch shell; Spark executes the SQL.
    run_silver()


def task_gold():
    run_gold(store=_store())


def task_verify():
    result = run_verify(_store())
    failed = [k for k, v in result.items() if v is False or (k.endswith("_rows") and v == 0)]
    if failed:
        raise ValueError(f"verify failed: {failed} :: {result}")
    return result


def task_streaming():
    # Streaming health: report streaming-owned *_rt tables (materialize via
    # `python -m data_platform.streaming.cli rt ...` or the streaming DAG).
    return run_streaming_health(_store())


with DAG(
    dag_id="shipping",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    tags=["shipping-mart"],
) as dag:
    generate = PythonOperator(task_id="generate", python_callable=task_seed)
    bronze = PythonOperator(task_id="bronze", python_callable=task_bronze)
    silver = PythonOperator(task_id="silver", python_callable=task_silver)
    gold = PythonOperator(task_id="gold", python_callable=task_gold)
    verify = PythonOperator(task_id="verify", python_callable=task_verify)
    streaming = PythonOperator(task_id="streaming", python_callable=task_streaming)

    generate >> bronze >> silver >> gold >> verify >> streaming
