from __future__ import annotations

import os
from datetime import datetime

from airflow import DAG
from airflow.operators.python import PythonOperator

from data_platform.io.spark import get_spark
from data_platform.io.store import DeltaStore
from shipping.pipeline import run_batch_ingest

ENV = os.environ.get("ENV", "dev")


def task_batch_ingest():
    spark = get_spark("shipping-batch-ingest-airflow")
    try:
        run_batch_ingest(DeltaStore(spark, domain="shipping", env=ENV))
    finally:
        spark.stop()


with DAG(
    dag_id="shipping_batch_ingest",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    tags=["shipping-mart", "batch", "ingest"],
) as dag:
    batch_ingest = PythonOperator(
        task_id="batch_ingest", python_callable=task_batch_ingest
    )
