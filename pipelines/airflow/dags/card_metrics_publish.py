"""Revalidate the dashboard datasets before publishing the card BI catalog."""

from datetime import datetime

from airflow import DAG
from airflow.operators.bash import BashOperator

from common import AUTH_FACTS, GOLD, RELEASE_TAG, WAREHOUSE_BATCH_ARGS, Published, publish
from dbt_support import DBT, DBT_ARGS, DBT_ENV, SAVE_BUILD_RESULTS
from datahub_support import DATAHUB, ENV as DATAHUB_ENV, RECIPES
from loan_runner_tasks import execute_runner

CARD_METRICS = Published("financial://card/metrics/v1")
BRIDGE_TARGET = "{{ var.value.dbt_artifacts_dir }}/card_link/target"
BRIDGE_ENV = {**DBT_ENV, "DBT_TARGET_PATH": BRIDGE_TARGET,
              "DBT_LOG_PATH": "{{ var.value.dbt_artifacts_dir }}/card_link/logs"}

with DAG("card_metrics_publish", schedule=[GOLD, AUTH_FACTS], start_date=datetime(2026, 10, 1),
         catchup=False, max_active_runs=1, default_args={**WAREHOUSE_BATCH_ARGS, "depends_on_past": False},
         tags=["card", "metrics", RELEASE_TAG], doc_md=__doc__) as dag:
    bridge = BashOperator(task_id="build_demo_settlement_links",
                          bash_command=f"{DBT} build {DBT_ARGS} --select tag:card_link{SAVE_BUILD_RESULTS}",
                          env=BRIDGE_ENV,
                          append_env=True, pool="spark")
    catalog = BashOperator(
        task_id="catalog_settlement_links",
        bash_command=f'if [ "$AIRFLOW__DATAHUB__ENABLED" = true ]; then {DBT} docs generate {DBT_ARGS}; fi',
        env=BRIDGE_ENV, append_env=True, pool="spark",
    )
    ingest = BashOperator(
        task_id="ingest_settlement_lineage",
        bash_command=f'if [ "$AIRFLOW__DATAHUB__ENABLED" = true ]; then {DATAHUB} ingest -c {RECIPES}/card_events.yml; fi',
        env={**DATAHUB_ENV, "DBT_TARGET": BRIDGE_TARGET}, append_env=True,
    )
    refresh = execute_runner.override(task_id="validate_and_refresh_card_bi")(
        "loan-refresh", job_mode="card_refresh",
    )
    bridge >> catalog >> ingest >> refresh >> publish(CARD_METRICS)
