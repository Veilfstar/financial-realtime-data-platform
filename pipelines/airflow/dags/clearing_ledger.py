"""Isolated synthetic clearing ledger. Preserve settlement facts unchanged."""
from datetime import datetime
from airflow import DAG
from common import DAY, DEFAULT_ARGS, RELEASE_TAG, Published, publish, spark_job

with DAG("clearing_ledger", schedule="15 6 * * *", start_date=datetime(2026, 10, 1), catchup=False,
         max_active_runs=1, default_args={**DEFAULT_ARGS, "depends_on_past": False},
         tags=["card", "synthetic", RELEASE_TAG]) as dag:
    spark_job("apply_clearing", "clearing_ledger.py", [DAY]) >> publish(Published("lakehouse://clearing"))
