"""Optional replica for cross-domain reporting. Enable after the first card Gold build."""
from datetime import datetime
from airflow import DAG
from common import DEFAULT_ARGS, RELEASE_TAG, Published, publish, spark_job

with DAG("loan_snapshot", schedule=[Published("postgres://loan-warehouse/analytics/analytics/marts")],
         start_date=datetime(2026, 10, 1), catchup=False, max_active_runs=1,
         default_args={**DEFAULT_ARGS, "depends_on_past": False}, tags=["loan", RELEASE_TAG]) as dag:
    spark_job("replicate_marts", "loan_snapshot.py") >> publish(Published("lakehouse://loan-snapshot"))
