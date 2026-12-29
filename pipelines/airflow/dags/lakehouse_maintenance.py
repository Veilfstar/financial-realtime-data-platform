"""Weekly small-file compaction in the same pool as ingestion and dbt."""
from datetime import datetime

from airflow import DAG
from common import DEFAULT_ARGS, RELEASE_TAG, spark_job

with DAG("lakehouse_maintenance", schedule="30 4 * * 0", start_date=datetime(2026, 10, 1),
         catchup=False, max_active_runs=1, default_args={**DEFAULT_ARGS, "depends_on_past": False},
         tags=["maintenance", RELEASE_TAG]) as dag:
    spark_job("compact_delta", "compact_delta.py", priority_weight=1)
