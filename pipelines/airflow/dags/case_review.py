"""Opt-in scheduling for synthetic alert review and feedback CDC."""

import json
import os
from contextlib import closing
from datetime import date, datetime
from urllib.request import Request, urlopen

from airflow import DAG
from airflow.decorators import task
from openlineage.client.run import Dataset

from common import DAY, DEFAULT_ARGS, RELEASE_TAG, spark_job


OPTIONS = {"start_date": datetime(2026, 10, 1), "catchup": False, "max_active_runs": 1,
           "default_args": {**DEFAULT_ARGS, "depends_on_past": False}, "tags": ["case-review", RELEASE_TAG]}


with DAG("risk_case_open_from_alerts", schedule="@daily", **OPTIONS) as cases:
    @task
    def create_synthetic_cases(day):
        import pymysql

        with closing(pymysql.connect(host="doris", port=9030, user="financial_reader", database="financial_rt",
                                     password=os.environ["DORIS_READER_PASSWORD"], connect_timeout=5)) as db, db.cursor() as cur:
            cur.execute("SELECT alert_id FROM dwd_fraud_alert_detail WHERE business_date=%s ORDER BY alert_id",
                        (date.fromisoformat(day),))
            ids = [row[0] for row in cur.fetchall()]
        for identifier in ids:
            request = Request(f"http://control-api:8000/risk/cases/by-alert/{identifier}", method="POST", headers={
                "Authorization": f"Bearer {os.environ['PLATFORM_OPERATOR_TOKEN']}",
                "Idempotency-Key": f"alert-{identifier}",
            })
            with urlopen(request, timeout=20) as result:
                json.load(result)
        print({"alerts_processed": len(ids)})

    create_synthetic_cases(DAY)


with DAG("risk_case_feedback_to_gold", schedule="@hourly", **OPTIONS) as feedback:
    spark_job("publish_case_feedback_fact", "build_case_facts.py",
              inlets=[Dataset("kafka", "risk_case.cdc.case_event")],
              outlets=[Dataset("hive", "gold.fact_case_feedback_event")])
