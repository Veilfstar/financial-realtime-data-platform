"""Commit the real risk decisions and alerts to Delta with Kafka lineage."""

from datetime import datetime

from airflow import DAG
from openlineage.client.run import Dataset

from common import DEFAULT_ARGS, RELEASE_TAG, Published, publish, spark_job

RISK_FACTS = Published("lakehouse://card-risk-facts")

with DAG("card_risk_to_gold", schedule="@hourly", start_date=datetime(2026, 10, 1), catchup=False,
         max_active_runs=1, default_args={**DEFAULT_ARGS, "depends_on_past": False},
         tags=["card", "risk", RELEASE_TAG], doc_md=__doc__) as dag:
    spark_job("build_risk_facts", "build_risk_facts.py",
              inlets=[Dataset("kafka", "warehouse.risk_decision.v1"), Dataset("kafka", "warehouse.risk_alert.v1")],
              outlets=[Dataset("hive", "gold.fact_risk_decision"), Dataset("hive", "gold.fact_fraud_alert")]) >> publish(RISK_FACTS)
