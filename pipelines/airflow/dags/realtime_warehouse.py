"""Inspect the native Flink and Doris jobs and reconcile settled event windows."""

import json
import os
from contextlib import closing
from datetime import date, datetime
from itertools import zip_longest
from urllib.request import urlopen

from airflow import DAG
from airflow.decorators import task

from common import DAY, DEFAULT_ARGS, GOLD, RELEASE_TAG
from doris_dimensions import DIMENSIONS, sync_dimensions
from physical_lineage import publish_upstreams

OPTIONS = {"start_date": datetime(2026, 10, 1), "catchup": False, "max_active_runs": 1,
           "default_args": {**DEFAULT_ARGS, "depends_on_past": False}, "tags": ["card", "doris", RELEASE_TAG]}
REQUIRED_FLINK_JOBS = (
    "raw_landing", "raw_app_landing", "card_cdc_landing", "risk_event_landing", "case_event_landing",
    "warehouse_events", "card_rule_job", "card_risk_windows", "ato_cep",
)


def flink(path):
    with urlopen(f"http://flink-jobmanager:8081/{path}", timeout=10) as response:
        return json.load(response)


def doris(admin=False):
    import pymysql
    user = "root" if admin else "financial_reader"
    return pymysql.connect(host="doris", port=9030, user=user, database="financial_rt",
                           password=os.environ["DORIS_ADMIN_PASSWORD" if admin else "DORIS_READER_PASSWORD"],
                           connect_timeout=5, read_timeout=30, autocommit=True)


def trino_lake():
    import trino

    return trino.dbapi.connect(host="trino", port=8080, user="financial_metrics", request_timeout=30)


with DAG("publish_doris_dimensions", schedule=[GOLD], **OPTIONS) as dimensions_dag:
    @task
    def publish_reference_snapshot():
        with closing(trino_lake()) as lake, closing(doris(admin=True)) as target:
            sync_dimensions(lake, target)
        for name in DIMENSIONS:
            publish_upstreams("doris", f"financial_rt.{name}_current", [("hive", f"gold.{name}")],
                              "Published Delta dimension snapshot. Source version is recorded in Doris.")

    publish_reference_snapshot()


with DAG("realtime_warehouse_health", schedule="*/10 * * * *", **OPTIONS) as health_dag:
    @task
    def health():
        jobs = {item["name"].split()[0]: item for item in flink("jobs/overview")["jobs"] if item["state"] == "RUNNING"}
        for name in REQUIRED_FLINK_JOBS:
            if name not in jobs:
                raise RuntimeError(f"Required Flink job is missing: {name}")
            report = flink(f"jobs/{jobs[name]['jid']}/checkpoints")
            counts = report["counts"]
            print({"job": name, "checkpoint_counts": counts})
            if counts["completed"] == 0:
                raise RuntimeError(f"No completed checkpoint for {name}")
        with closing(doris(admin=True)) as connection, connection.cursor() as cursor:
            cursor.execute("SHOW ROUTINE LOAD")
            fields = [column[0] for column in cursor.description]
            loads = {row["Name"]: row for row in (dict(zip(fields, result)) for result in cursor)}
        mappings = {
            "auth": ("dwd_card_auth_detail", ["card_authorizations"]),
            "app": ("dwd_app_event_detail", ["app_events"]),
            "risk_decision": ("dwd_risk_decision_detail", ["fraud_predictions"]),
            "risk_alert": ("dwd_fraud_alert_detail", ["ato_alerts_cep", "warehouse.auth.v1"]),
            "card_risk_5min": ("dws_card_risk_5min_stream", ["warehouse.auth.v1"]),
        }
        for kind, (target, upstream_topics) in mappings.items():
            name = f"load_{kind}_v1"
            row = loads.get(name, {})
            print({field: row.get(field) for field in ("Name", "State", "Progress", "Statistic", "Lag")})
            if row.get("State") != "RUNNING":
                raise RuntimeError(f"Doris Routine Load is unavailable: {name}")
            topic = f"warehouse.{kind}.v1"
            publish_upstreams("kafka", topic, [("kafka", physical) for physical in upstream_topics],
                              "Standardized card platform output with source Kafka coordinates.")
            publish_upstreams("doris", f"financial_rt.{target}", [("kafka", topic)],
                              f"Realtime serving table fed by Doris Routine Load {name}.")
        print({"flink_jobs_checked": REQUIRED_FLINK_JOBS, "doris_loads_checked": len(mappings)})
    health()


with DAG("reconcile_realtime_daily", schedule="0 2 * * *", **OPTIONS) as compare_dag:
    @task.sensor(mode="reschedule", poke_interval=600, timeout=16 * 3600)
    def wait_for_authorizations(day):
        day = date.fromisoformat(day)
        with (closing(trino_lake()) as lake, closing(lake.cursor()) as lake_rows,
              closing(doris()) as replica, replica.cursor() as replica_rows):
            lake_rows.execute("SELECT 1 FROM delta.gold.fact_authorization WHERE business_date = ? LIMIT 1", [day])
            replica_rows.execute("SELECT 1 FROM financial_rt.dwd_card_auth_detail WHERE business_date = %s LIMIT 1", (day,))
            present_in_delta = lake_rows.fetchone() is not None
            present_in_doris = replica_rows.fetchone() is not None
        print({"business_date": day.isoformat(), "delta_has_rows": present_in_delta, "doris_has_rows": present_in_doris})
        return present_in_delta and present_in_doris

    @task
    def compare(day):
        import pymysql
        day = date.fromisoformat(day)
        with (closing(trino_lake()) as lake, closing(lake.cursor()) as lake_rows, closing(doris()) as replica,
              replica.cursor(pymysql.cursors.SSCursor) as replica_rows):
            lake_rows.execute("""
                SELECT auth_id, amount_vnd, channel FROM delta.gold.fact_authorization
                WHERE business_date = CAST(? AS DATE) ORDER BY auth_id
            """, [day])
            replica_rows.execute("""
                SELECT auth_id, amount_vnd, channel FROM financial_rt.dwd_card_auth_detail
                WHERE business_date = %s ORDER BY auth_id
            """, (day,))
            count, amount = 0, 0
            for left, right in zip_longest(lake_rows, replica_rows):
                if left is None or right is None or tuple(left) != tuple(right):
                    raise RuntimeError(f"Delta vs Doris mismatch on {day} after {count} matched authorizations")
                count += 1
                amount += left[1]
            print({"business_date": day.isoformat(), "matched_rows": count, "matched_amount_vnd": amount})
            if not count:
                raise RuntimeError(f"No authorization evidence for {day}")
    wait_for_authorizations(DAY) >> compare(DAY)
