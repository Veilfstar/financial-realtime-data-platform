"""Fineract extractor, PostgreSQL dbt validation and Superset refresh in Airflow 2."""

from datetime import datetime

from airflow import DAG
from airflow.operators.bash import BashOperator

from common import DEFAULT_ARGS, RELEASE_TAG, Published, publish
from loan_runner_tasks import execute_runner
from datahub_support import DATAHUB, ENV, RECIPES

LOAN_MARTS = Published("postgres://loan-warehouse/analytics/analytics/marts")


with DAG("loan_ingestion", schedule="@daily", start_date=datetime(2026, 10, 1), catchup=False, max_active_runs=1,
         default_args={**DEFAULT_ARGS, "depends_on_past": False}, tags=["loan", RELEASE_TAG], doc_md=__doc__) as dag:
    ingest = execute_runner.override(task_id="extract_and_build")("loan-ingest")
    refresh = execute_runner.override(task_id="refresh_superset")("loan-refresh", job_mode="refresh")
    metadata = BashOperator(
        task_id="loan_metadata",
        bash_command=f'if [ "$AIRFLOW__DATAHUB__ENABLED" = true ]; then {DATAHUB} ingest -c {RECIPES}/loan_dbt.yml; fi',
        env={**ENV, "DBT_TARGET": "/opt/airflow/loan-dbt-artifacts"}, append_env=True,
    )
    ingest >> refresh >> metadata >> publish(LOAN_MARTS)
