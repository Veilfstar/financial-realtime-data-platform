"""Ingest committed Kafka landing files and publish checked authorization facts."""

from datetime import datetime

from airflow import DAG
from airflow.operators.bash import BashOperator
from openlineage.client.run import Dataset

from common import DEFAULT_ARGS, RELEASE_TAG, AUTH_FACTS, publish, spark_job
from datahub_support import DATAHUB, ENV as DATAHUB_ENV, RECIPES
from dbt_support import DBT, DBT_ARGS, DBT_ENV, SAVE_BUILD_RESULTS

EVENT_DBT_ENV = {**DBT_ENV,
                 "DBT_TARGET_PATH": "{{ var.value.dbt_artifacts_dir }}/card_events/target",
                 "DBT_LOG_PATH": "{{ var.value.dbt_artifacts_dir }}/card_events/logs"}

with DAG("card_event_to_silver", schedule="@hourly", start_date=datetime(2026, 10, 1), catchup=False,
         max_active_runs=1, default_args={**DEFAULT_ARGS, "depends_on_past": False},
         tags=["card", "stream", RELEASE_TAG], doc_md=__doc__) as dag:
    auth = spark_job("ingest_authorizations", "ingest_bronze.py", ["--part", "landing"],
                     inlets=[Dataset("s3", "lakehouse/landing/card_authorizations")],
                     outlets=[Dataset("hive", "bronze.raw_card_authorizations")])
    app = spark_job("ingest_app_events", "ingest_bronze.py", ["--part", "landing-app"],
                    inlets=[Dataset("s3", "lakehouse/landing/app_events")],
                    outlets=[Dataset("hive", "bronze.raw_app_events")])
    silver = spark_job("build_event_silver", "build_event_silver.py")
    gold = BashOperator(task_id="build_authorization_fact", bash_command=f"{DBT} build {DBT_ARGS} --select tag:card_events{SAVE_BUILD_RESULTS}",
                        env=EVENT_DBT_ENV, append_env=True, pool="spark")
    docs = BashOperator(task_id="authorization_catalog", bash_command=f"{DBT} docs generate {DBT_ARGS}",
                        env=EVENT_DBT_ENV, append_env=True, pool="spark")
    metadata = BashOperator(
        task_id="authorization_metadata",
        bash_command=f'if [ "$AIRFLOW__DATAHUB__ENABLED" = true ]; then {DATAHUB} ingest -c {RECIPES}/card_events.yml; fi',
        env={**DATAHUB_ENV, "DBT_TARGET": EVENT_DBT_ENV["DBT_TARGET_PATH"]}, append_env=True,
    )
    [auth, app] >> silver >> gold >> docs >> metadata >> publish(AUTH_FACTS)
