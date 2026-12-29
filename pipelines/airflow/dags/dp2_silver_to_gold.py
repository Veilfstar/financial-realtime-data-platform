"""DP2, gold pipeline: silver -> gold star schema (dbt-spark) + fraud labels (PySpark), validated.

Scheduled on the Airflow dataset `lakehouse://silver`: it runs when silver has a new checked version, for the
business day carried by that event (common.DAY). The silver pipeline does not trigger it; run by hand, it uses its
own `ds` and reads the last committed Delta version of silver.

| Task | What it does |
|---|---|
| `dbt_build` | dbt-spark (session target: its own Spark session, pool `spark`): dims, SCD2 `dim_customer`, incremental `fact_transaction`, and the dbt tests (unique, not_null, relationships fact -> dims, reconciliation with silver) |
| `dbt_docs` | `dbt docs generate`: manifest + catalog for dbt docs and DataHub |
| `build_labels` | Spark: `gold.label_transaction` as of the business day (new transactions + labels flipped by disputes reported since the last run) |
| `validate_dp2_gold` | GE on the fact rows of this export, `dim_customer`, and the labels written as of the business day |
| `publish_gold` | Publishes a checked version of the `lakehouse://gold` dataset for downstream consumers |
"""
import os
from datetime import datetime
from control_publication import release_token

from airflow import DAG
from airflow.decorators import task
from airflow.hooks.base import BaseHook
from airflow.operators.bash import BashOperator

from common import CORE_DB_ENV, DAY, GOLD, RELEASE_TAG, SILVER, WAREHOUSE_BATCH_ARGS, publish, spark_job, validate

from dbt_support import DBT, DBT_ARGS, DBT_ENV, SAVE_BUILD_RESULTS


with DAG("dp2_silver_to_gold", schedule=[SILVER], start_date=datetime(2026, 10, 1), catchup=False, max_active_runs=1,
         default_args=WAREHOUSE_BATCH_ARGS, doc_md=__doc__, tags=["dp2", "gold", "dbt", RELEASE_TAG]) as dag:
    # pool `spark`: a dbt run is a Spark application like the others
    dbt_build = BashOperator(task_id="dbt_build", bash_command=f"{DBT} build {DBT_ARGS} --exclude tag:card_events tag:card_link{SAVE_BUILD_RESULTS}", env=DBT_ENV, append_env=True,
                             pool="spark")
    dbt_docs = BashOperator(task_id="dbt_docs", bash_command=f"{DBT} docs generate {DBT_ARGS}", env=DBT_ENV,
                            append_env=True, pool="spark")
    @task
    def reference_source():
        import psycopg2

        source = BaseHook.get_connection("core_banking_db")
        with psycopg2.connect(host=source.host, port=source.port, dbname=source.schema, user=source.login,
                              password=source.password, connect_timeout=10) as connection:
            with connection.cursor() as cursor:
                cursor.execute("SELECT to_regclass('card_platform.reference_authority')")
                if cursor.fetchone()[0] is not None:
                    cursor.execute("SELECT mode FROM card_platform.reference_authority ORDER BY revision DESC LIMIT 1")
                    row = cursor.fetchone()
                    if row is not None:
                        return row[0]
        return "snapshot"

    labels = spark_job("build_labels", "build_labels.py", ["--as-of", DAY], env=CORE_DB_ENV)

    reference_source() >> dbt_build >> dbt_docs
    checked = validate("dp2_gold")
    [dbt_build, labels] >> checked
    if os.getenv("DP2_PHYSICAL_RELEASE", "false").lower() == "true":
        @task
        def snapshot_token(*, ti=None, dag_run=None):
            return release_token(dag_run.run_id, ti.xcom_pull(task_ids="validate_dp2_gold.freeze_versions"))

        stage = spark_job("stage_release", "stage_release.py", [
            "{{ ti.xcom_pull(task_ids='snapshot_token') }}",
            "{{ ti.xcom_pull(task_ids='validate_dp2_gold.freeze_versions') | tojson }}",
        ])
        checked >> snapshot_token() >> stage >> publish(GOLD)
    else:
        checked >> publish(GOLD)
