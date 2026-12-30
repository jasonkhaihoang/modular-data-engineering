from __future__ import annotations

from datetime import datetime

from airflow import DAG
from airflow.operators.python import PythonOperator

from finance.binding import BINDING
from finance.pipeline import validate_batch_sources


def task_validate_batch_sources():
    return {
        "domain": BINDING.domain,
        "batch_entities": validate_batch_sources(),
        "status": "cdc-only",
    }


with DAG(
    dag_id="finance_batch_ingest",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    tags=["finance-mart", "batch", "ingest"],
) as dag:
    validate_batch_sources_task = PythonOperator(
        task_id="validate_batch_sources",
        python_callable=task_validate_batch_sources,
    )
