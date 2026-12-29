"""Collect live operational signals through the underlying service APIs."""

import base64
import json
import os
from threading import Event, Lock, Thread
from time import monotonic
from contextlib import closing
from datetime import datetime, timezone
from urllib.request import Request, urlopen

import psycopg
import pymysql
from confluent_kafka import Consumer, TopicPartition
from prometheus_client import REGISTRY, start_http_server
from prometheus_client.core import GaugeMetricFamily


def response(url, headers=None):
    with urlopen(Request(url, headers=headers or {}), timeout=3) as result:
        return json.load(result)


def gauge(name, description, labels, values):
    metric = GaugeMetricFamily(f"financial_{name}", description, labels=labels)
    for key, value in values:
        if value is not None:
            metric.add_metric([str(item) for item in key], float(value))
    return metric


def flink():
    base = "http://flink-jobmanager:8081"
    jobs = response(base + "/jobs/overview")["jobs"]
    active = [job for job in jobs if job["state"] == "RUNNING"]
    stats = []
    pressures = []
    for job in active:
        name, identifier = job["name"].split()[0], job["jid"]
        checkpoints = response(f"{base}/jobs/{identifier}/checkpoints")
        stats.extend([((name, "completed"), checkpoints["counts"]["completed"]),
                      ((name, "failed"), checkpoints["counts"]["failed"]),
                      ((name, "duration_ms"), (checkpoints["latest"]["completed"] or {}).get("end_to_end_duration"))])
        details = response(f"{base}/jobs/{identifier}")
        ratios = []
        for vertex in details["vertices"]:
            backpressure = response(f"{base}/jobs/{identifier}/vertices/{vertex['id']}/backpressure")
            ratios.extend(task.get("ratio", 0) for task in backpressure.get("subtasks", []))
        if ratios:
            pressures.append(((name,), max(ratios)))
    return [gauge("flink_running", "Flink job running", ["job"], [((job["name"].split()[0],), 1) for job in active]),
            gauge("flink_checkpoint", "Flink checkpoint counters and latest duration", ["job", "kind"], stats),
            gauge("flink_backpressure", "Maximum reported Flink subtask backpressure ratio", ["job"], pressures)]


def kafka():
    broker = {"bootstrap.servers": "kafka:19092", "enable.auto.commit": False,
              "socket.timeout.ms": 1500, "log.connection.close": False}
    offsets = []
    for group, topic in (("warehouse-events-v1", "card_authorizations"), ("warehouse-events-v1", "app_events"),
                         ("card-shadow-rules-v1", "warehouse.auth.v1")):
        consumer = Consumer({**broker, "group.id": group})
        try:
            metadata = consumer.list_topics(topic, timeout=2).topics[topic]
            partitions = [TopicPartition(topic, number) for number in metadata.partitions]
            for committed in consumer.committed(partitions, timeout=2):
                low, high = consumer.get_watermark_offsets(committed, timeout=2)
                offsets.append(((group, topic, committed.partition), high - max(low, committed.offset)))
        finally:
            consumer.close()
    return [gauge("kafka_consumer_lag", "End offset minus committed consumer offset", ["group", "topic", "partition"], offsets)]


def doris():
    with closing(pymysql.connect(host="doris", user="root", port=9030, database="financial_rt",
                                 password=os.getenv("DORIS_ADMIN_PASSWORD", ""), connect_timeout=3, read_timeout=3,
                                 cursorclass=pymysql.cursors.DictCursor)) as db, db.cursor() as cursor:
        cursor.execute("SHOW ROUTINE LOAD")
        rows = cursor.fetchall()
    jobs = [((row["Name"],), int(row["State"] == "RUNNING")) for row in rows]
    errors = [((row["Name"],), json.loads(row["Statistic"]).get("errorRows")) for row in rows]
    lag = [((row["Name"], partition), int(value)) for row in rows for partition, value in
           (json.loads(row.get("Lag") or "{}") or {}).items() if str(value).isdigit()]
    return [gauge("doris_load_running", "Doris Routine Load job running", ["job"], jobs),
            gauge("doris_load_error_rows", "Doris Routine Load error rows", ["job"], errors),
            gauge("doris_load_lag", "Doris Routine Load lag", ["job", "partition"], lag)]


def postgres():
    with psycopg.connect(os.environ["MONITOR_SOURCE_DSN"], connect_timeout=3) as db:
        rows = db.execute("""
            SELECT slot_name, active, pg_wal_lsn_diff(pg_current_wal_lsn(), restart_lsn)
            FROM pg_replication_slots
        """).fetchall()
    return [gauge("pg_slot_active", "PostgreSQL capture slot active", ["slot"], [((key,), int(active)) for key, active, _ in rows]),
            gauge("pg_slot_expected", "Configured live replication slot", ["slot"],
                  [((os.getenv("MONITOR_EXPECTED_SLOT", "fbi_card_g0"),), 1)]),
            gauge("pg_retained_wal_bytes", "PostgreSQL WAL bytes retained by slot", ["slot"],
                  [((key,), retained) for key, _, retained in rows])]


def airflow():
    raw = f"admin:{os.environ['AIRFLOW_ADMIN_PASSWORD']}".encode()
    headers = {"Authorization": "Basic " + base64.b64encode(raw).decode()}
    base = "http://airflow-webserver:8080/api/v1"
    rows = []
    for dag in ("dp1_source_to_bronze", "dp2_silver_to_gold", "card_cdc_reconcile",
                "reconcile_realtime_daily", "card_metrics_publish", "loan_ingestion"):
        records = response(f"{base}/dags/{dag}/dagRuns?limit=1&order_by=-execution_date", headers)["dag_runs"]
        if records:
            rows.append((dag, records[0]))
    delays = [((dag,), (datetime.now(timezone.utc) - datetime.fromisoformat(row["end_date"])).total_seconds())
              for dag, row in rows if row["end_date"] and row["state"] == "success"]
    quality = []
    bronze = next((row for dag, row in rows if dag == "dp1_source_to_bronze"), None)
    if bronze and (run_time := bronze.get("logical_date") or bronze.get("execution_date")):
        day = datetime.fromisoformat(run_time).date().isoformat()
        request = f"http://metric-api:8000/v1/metrics/card.dp1_quality_pass_rate?start={day}&end={day}"
        token = os.environ.get("CARD_METRIC_TOKEN")
        if token:
            report = response(request, {"Authorization": f"Bearer {token}"})
            quality = [(("dp1",), point["value"]) for point in report["points"]]
    return [gauge("airflow_latest_failed", "Latest Airflow DAG run failed", ["dag"],
                  [((dag,), int(row["state"] == "failed")) for dag, row in rows]),
            gauge("airflow_time_since_success_seconds", "Age of the last successful run if the latest run succeeded",
                  ["dag"], delays), gauge("quality_pass_rate", "Verified quality rule pass rate", ["suite"], quality)]


def spark():
    base = "http://spark-history:18080/api/v1/applications"
    apps = response(base + "?limit=1")
    if not apps:
        return []
    latest = apps[0]
    identifier = latest["id"]
    attempts = latest.get("attempts", [])
    stages = response(f"{base}/{identifier}/stages")
    return [gauge("spark_latest_duration_ms", "Latest Spark application duration", ["application"],
                  [((latest["name"],), attempts[0].get("duration") if attempts else None)]),
            gauge("spark_latest_stage_bytes", "Aggregate shuffle and spill from the latest Spark application",
                  ["kind"], [((field,), sum(stage.get(field, 0) for stage in stages))
                             for field in ("shuffleReadBytes", "shuffleWriteBytes", "diskBytesSpilled")])]


class NativeCollector:
    """One bounded worker per backend. Scrapes only read published snapshots."""

    def __init__(self, checks=None, interval=30):
        self.checks = checks or {"flink": flink, "kafka": kafka, "doris": doris,
                                 "postgres": postgres, "airflow": airflow, "spark": spark}
        self.interval = interval
        self.lock = Lock()
        self.snapshots = {}
        self.stop = Event()

    def refresh(self, name):
        try:
            values = tuple(self.checks[name]())
            success = True
        except Exception:
            values, success = (), False
        with self.lock:
            self.snapshots[name] = (monotonic(), success, values)

    def poll(self, name):
        while not self.stop.is_set():
            self.refresh(name)
            self.stop.wait(self.interval)

    def start(self):
        for name in self.checks:
            Thread(target=self.poll, args=(name,), daemon=True).start()

    def collect(self):
        with self.lock:
            snapshots = self.snapshots.copy()
        now = monotonic()
        states, ages = [], []
        for name in self.checks:
            stamp, ok, values = snapshots.get(name, (None, False, ()))
            if stamp is not None:
                ages.append(((name,), now - stamp))
                ok = ok and now - stamp <= 3 * self.interval
            states.append(((name,), int(ok)))
            if ok:
                yield from values
        yield gauge("collector_snapshot_age_seconds", "Seconds since last completed poll", ["component"], ages)
        yield gauge("collector_success", "Fresh successful native poll", ["component"], states)


if __name__ == "__main__":
    collector = NativeCollector(interval=max(5, int(os.getenv("NATIVE_POLL_SECONDS", "30"))))
    REGISTRY.register(collector)
    collector.start()
    start_http_server(9108)
    collector.stop.wait()
