from __future__ import annotations

import os
from datetime import datetime

from airflow import DAG
from airflow.operators.python import PythonOperator

from data_platform.io import paths
from data_platform.io.delta_store import DeltaStore
from data_platform.io.layout import AddressLayout
from data_platform.io.spark import get_spark
from data_platform.verify import failed_checks
from shipping.binding import BINDING
from shipping.pipeline import run_gold, run_silver, run_verify

ENV = os.environ.get("ENV", "dev")
CATALOG_URL = os.environ.get("UNITY_CATALOG_URL")
CATALOG = BINDING.catalog_name(ENV)


def _store():
    return DeltaStore(
        get_spark(
            f"{BINDING.domain}-batch-transform-airflow",
            catalog_url=CATALOG_URL,
            catalog=CATALOG,
        ),
        AddressLayout(BINDING.domain, paths.lake_root_from_env()),
        env=ENV,
        catalog_url=CATALOG_URL,
        catalog=CATALOG,
    )


def task_silver():
    run_silver()


def task_gold():
    run_gold(store=_store())


def task_verify(store=None):
    result = run_verify(store if store is not None else _store())
    failed = failed_checks(result)
    if failed:
        raise ValueError(f"verify failed: {failed} :: {result}")
    return result


with DAG(
    dag_id="shipping_batch_transform",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    tags=["shipping-mart", "batch", "transform"],
) as dag:
    silver = PythonOperator(task_id="silver", python_callable=task_silver)
    gold = PythonOperator(task_id="gold", python_callable=task_gold)
    verify = PythonOperator(task_id="verify", python_callable=task_verify)

    silver >> gold >> verify
