"""Shared command and environment for Spark-backed dbt tasks."""

from common import RELEASE, S3_ENV, SPARK_CONF

DBT = "/opt/venvs/dbt/bin/dbt"
DBT_ARGS = "--project-dir {{ var.value.dbt_project_dir }} --profiles-dir {{ var.value.dbt_project_dir }} --target session"
SAVE_BUILD_RESULTS = ' && cp "$DBT_TARGET_PATH/run_results.json" "$DBT_TARGET_PATH/build_results.json"'
LINEAGE_OPTION = "--conf spark.extraListeners= " if "spark.extraListeners" in SPARK_CONF else ""
# Target `session`: dbt opens a Spark session in this process (driver in the scheduler, same spark-defaults, so the
# OpenLineage listener sees dbt's SQL too). pyspark comes from SPARK_HOME; artifacts go to a volume (the project
# mount is read-only).
DBT_ENV = {
    **S3_ENV,
    "PYTHONPATH": "/opt/spark/python/lib/pyspark.zip:/opt/spark/python/lib/py4j-0.10.9.9-src.zip",
    "PYSPARK_PYTHON": "python3",   # executors' Python; the driver is the dbt venv's
    "PYSPARK_SUBMIT_ARGS": "--conf spark.executor.memory=1536m --conf spark.cores.max=2 "
                           "--conf spark.openlineage.appName=dp2_silver_to_gold "
                           f"--conf spark.driver.bindAddress=0.0.0.0 --conf spark.fraud.release={RELEASE} "
                           f"{LINEAGE_OPTION}--name dbt_gold pyspark-shell",
    "DBT_TARGET_PATH": "{{ var.value.dbt_artifacts_dir }}/target",
    "DBT_LOG_PATH": "{{ var.value.dbt_artifacts_dir }}/logs",
    "CARD_REFERENCE_SOURCE": "{{ ti.xcom_pull(task_ids='reference_source') or 'snapshot' }}",
}
