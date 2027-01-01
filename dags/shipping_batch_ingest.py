from __future__ import annotations

import os
from datetime import datetime

from airflow import DAG
from airflow.operators.python import PythonOperator

from data_platform.io import paths
from data_platform.io.delta_store import DeltaStore
from data_platform.io.layout import AddressLayout
from data_platform.io.spark import get_spark
from shipping.binding import BINDING
from shipping.pipeline import run_batch_ingest
from shipping.reference import read_reference_entity

ENV = os.environ.get("ENV", "dev")
CATALOG_URL = os.environ.get("UNITY_CATALOG_URL")
CATALOG = BINDING.catalog_name(ENV)


def _spark():
    return get_spark(
        f"{BINDING.domain}-batch-ingest-airflow",
        catalog_url=CATALOG_URL,
        catalog=CATALOG,
    )


def task_batch_ingest():
    spark = _spark()
    try:
        store = DeltaStore(
            spark,
            AddressLayout(BINDING.domain, paths.lake_root_from_env()),
            env=ENV,
            catalog_url=CATALOG_URL,
            catalog=CATALOG,
        )
        run_batch_ingest(store, read_fn=lambda entity: read_reference_entity(spark, entity))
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
