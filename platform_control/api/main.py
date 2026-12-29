"""Unified integration API for the real Airflow, Flink and Connect control surfaces."""

import base64
import hashlib
import json
import os
import re
import threading
from contextlib import asynccontextmanager
from dataclasses import asdict
from datetime import date
from pathlib import Path
from typing import Literal
from uuid import UUID
from urllib.error import HTTPError, URLError
from urllib.parse import quote
from urllib.request import Request, urlopen

import psycopg
from psycopg_pool import ConnectionPool
from identity import authenticated, operator
from fastapi import Depends, FastAPI, Header, HTTPException
from pydantic import BaseModel, Field
from psycopg import sql
from cases import open_case, read_case, transition
from risk_rules import RulePolicy
from psycopg.types.json import Jsonb

@asynccontextmanager
async def lifespan(application):
    with ConnectionPool(os.environ["CONTROL_DSN"], min_size=0, max_size=6, timeout=5,
                        kwargs={"connect_timeout": 5}, check=ConnectionPool.check_connection) as pool:
        application.state.pool = pool
        async with workers():
            yield


@asynccontextmanager
async def workers():
    schema = Path(__file__).with_name("schema")
    if not schema.is_dir():
        schema = Path(__file__).resolve().parents[1] / "schema"
    with database() as db:
        db.execute("SELECT pg_advisory_xact_lock(917455211)")
        for migration in sorted(schema.glob("*.sql")):
            db.execute(migration.read_text(encoding="utf-8"))
        password = os.getenv("CONTROL_PUBLISHER_PASSWORD")
        if password:
            db.execute("DO $$ BEGIN CREATE ROLE financial_publisher LOGIN; EXCEPTION WHEN duplicate_object THEN NULL; END $$")
            db.execute(sql.SQL("ALTER ROLE financial_publisher PASSWORD {}").format(sql.Literal(password)))
            db.execute("GRANT USAGE ON SCHEMA control TO financial_publisher")
            db.execute("GRANT SELECT, INSERT ON control.publish_record, control.snapshot_release TO financial_publisher")
            db.execute("GRANT USAGE ON SEQUENCE control.snapshot_release_release_id_seq TO financial_publisher")
            db.execute("GRANT SELECT, INSERT, UPDATE ON control.quality_run TO financial_publisher")
            if db.execute("SELECT to_regclass('semantic.source_publication')").fetchone()[0]:
                db.execute("GRANT USAGE ON SCHEMA semantic TO financial_publisher")
                db.execute("GRANT SELECT, INSERT, UPDATE ON semantic.source_publication TO financial_publisher")
        policy = RulePolicy()
        db.execute("INSERT INTO risk.rule_version (version,policy) VALUES (%s,%s) ON CONFLICT DO NOTHING",
                   (policy.version, Jsonb(asdict(policy))))
        db.execute("INSERT INTO risk.active_rule VALUES (true,%s) ON CONFLICT DO NOTHING", (policy.version,))
    stopped = threading.Event()
    worker = threading.Thread(target=reconcile, args=(stopped,), daemon=True)
    worker.start()
    try:
        yield
    finally:
        stopped.set()
        worker.join(timeout=5)


app = FastAPI(title="Financial Platform Control", version="1", lifespan=lifespan)
PIPELINES = {
    name: {"engine": "airflow", "native_id": name, "version": 1}
    for name in ("dp1_source_to_bronze", "dp2_bronze_to_silver", "dp2_silver_to_gold", "dp3_gold_to_features",
                 "card_event_to_silver", "card_cdc_apply", "card_cdc_reconcile", "card_source_reconcile",
                 "card_cdc_stage_generation",
                 "realtime_warehouse_health", "reconcile_realtime_daily", "publish_doris_dimensions",
                 "card_metrics_publish", "card_risk_to_gold",
                 "loan_ingestion", "loan_snapshot", "clearing_ledger", "lakehouse_maintenance", "datahub_metadata", "metric_metadata", "risk_case_open_from_alerts",
                 "risk_case_feedback_to_gold", "feast_materialize", "drift_monitoring")
}
DATASETS = {"loan-snapshot": "loan_snapshot", "clearing": "clearing_ledger", "card-settlements": "dp2_silver_to_gold", "card-authorization": "card_event_to_silver",
            "card-risk": "card_risk_to_gold", "card-metrics": "card_metrics_publish", "loan-marts": "loan_ingestion"}
PUBLICATIONS = {"loan-snapshot": "lakehouse://loan-snapshot", "clearing": "lakehouse://clearing", "card-settlements": "lakehouse://gold", "card-authorization": "lakehouse://card-authorization-facts",
                "card-risk": "lakehouse://card-risk-facts", "card-metrics": "financial://card/metrics/v1",
                "loan-marts": "postgres://loan-warehouse/analytics/analytics/marts"}
DATE_BACKFILLS = {"clearing_ledger", "dp1_source_to_bronze", "dp2_bronze_to_silver", "dp2_silver_to_gold",
                  "dp3_gold_to_features", "reconcile_realtime_daily"}
QUALITY_TASK_PREFIXES = ("validate", "dbt_build", "build_authorization_fact", "compare_", "extract_and_build")
NATIVE_ID = re.compile(r"[a-f0-9]{32}")
SOURCE = "card"
CONNECTOR = "fbi-src-card-g0"


class SourceRegistration(BaseModel):
    source_id: str = Field(pattern=r"^[a-z][a-z0-9-]{0,31}$")
    contract_version: int = Field(ge=1)
    capture_generation: int = Field(ge=0)
    connection_ref: str = Field(pattern=r"^env:[A-Z][A-Z0-9_]{2,79}$")


class CaseChange(BaseModel):
    state: Literal["IN_REVIEW", "CONFIRMED", "DISMISSED", "CLOSED"]
    revision: int = Field(ge=0)
    reason_code: str | None = Field(default=None, pattern=r"^[A-Z][A-Z0-9_]{1,63}$")


def database():
    return app.state.pool.connection()



def native(engine, path, method="GET", body=None, accept_conflict=False):
    hosts = {"airflow": "http://airflow-webserver:8080/api/v1", "flink": "http://flink-jobmanager:8081",
             "connect": "http://card-connect:8083"}
    headers = {"Content-Type": "application/json"}
    if engine == "airflow":
        auth = base64.b64encode(f"admin:{os.environ['AIRFLOW_ADMIN_PASSWORD']}".encode()).decode()
        headers["Authorization"] = f"Basic {auth}"
    payload = json.dumps(body).encode() if body is not None else None
    try:
        with urlopen(Request(hosts[engine] + path, data=payload, method=method, headers=headers), timeout=12) as res:
            data = res.read()
            return json.loads(data) if data else {"accepted": True}
    except HTTPError as err:
        if err.code == 409 and accept_conflict:
            return None
        if err.code == 404:
            raise HTTPException(404, f"{engine} object not found") from None
        raise HTTPException(502, f"{engine} returned HTTP {err.code}") from None
    except (TimeoutError, URLError):
        raise HTTPException(503, f"{engine} unavailable") from None


def record_run(db, pipeline, row, business_date=None):
    db.execute("""
        INSERT INTO control.pipeline_run AS run
            (pipeline_id, native_run_id, business_date, status, interval_start, interval_end, error_code)
        VALUES (%s, %s, %s, %s, %s, %s, %s)
        ON CONFLICT (pipeline_id, native_run_id) DO UPDATE SET
            business_date = COALESCE(run.business_date, excluded.business_date),
            status = excluded.status, interval_start = excluded.interval_start, interval_end = excluded.interval_end,
            error_code = excluded.error_code, observed_at = now()
    """, (pipeline, row["dag_run_id"], business_date, row["state"], row.get("data_interval_start"),
          row.get("data_interval_end"), "NATIVE_RUN_FAILED" if row["state"] == "failed" else None))


def observe_source(db, source, connector):
    try:
        raw = native("connect", f"/connectors/{connector}/status")
        state = {"connector_state": raw["connector"]["state"],
                 "tasks": [{"id": task["id"], "state": task["state"]} for task in raw["tasks"]]}
    except HTTPException as error:
        state = {"connector_state": "UNAVAILABLE", "tasks": [], "native_http_status": error.status_code}
    db.execute("UPDATE control.data_source SET observed_state=%s,last_observed_at=now() WHERE source_id=%s",
               (Jsonb(state), source))
    return state


def reconcile(stopped):
    while not stopped.wait(30):
        try:
            with database() as db:
                sources = db.execute("SELECT source_id, connector_id FROM control.data_source").fetchall()
                active = db.execute("""
                    SELECT pipeline_id, native_run_id FROM control.pipeline_run
                    WHERE status NOT IN ('success', 'failed') ORDER BY observed_at LIMIT 20
                """).fetchall()
                streams_to_check = db.execute("""
                    SELECT native_job_id FROM control.stream_state
                    WHERE observed_state IS NULL OR observed_state NOT IN ('FINISHED','FAILED','CANCELED')
                    ORDER BY observed_at LIMIT 20
                """).fetchall()
            for source, connector in sources:
                if stopped.is_set():
                    return
                with database() as db:
                    observe_source(db, source, connector)
            for pipeline, run in active:
                if stopped.is_set():
                    return
                try:
                    row = native("airflow", f"/dags/{pipeline}/dagRuns/{quote(run, safe='')}")
                    with database() as db:
                        record_run(db, pipeline, row)
                except HTTPException:
                    with database() as db:
                        db.execute("""
                            UPDATE control.pipeline_run SET observed_at=now(),error_code='NATIVE_UNAVAILABLE'
                            WHERE pipeline_id=%s AND native_run_id=%s AND status NOT IN ('success','failed')
                        """, (pipeline, run))
            if streams_to_check and not stopped.is_set():
                try:
                    jobs = native("flink", "/jobs/overview")["jobs"]
                except HTTPException:
                    jobs = []
                observed = {job["jid"]: job["state"] for job in jobs}
                with database() as db:
                    for (job,) in streams_to_check:
                        if job in observed:
                            db.execute("UPDATE control.stream_state SET observed_state=%s,observed_at=now() WHERE native_job_id=%s",
                                       (observed[job], job))
        except psycopg.Error:
            continue


def mutation(actor, key, action, resource, arguments, invoke):
    if not key or not re.fullmatch(r"[a-zA-Z0-9_-]{8,96}", key):
        raise HTTPException(422, "Idempotency-Key must have 8–96 URL-safe characters")
    digest = hashlib.sha256(json.dumps([action, resource, arguments], sort_keys=True).encode()).hexdigest()
    # Commit the intent before calling outside PostgreSQL. A deterministic native request ID reconciles retries.
    with database() as db:
        db.execute("INSERT INTO control.operation(actor,request_key,action,resource,request_hash) VALUES (%s,%s,%s,%s,%s) "
                   "ON CONFLICT DO NOTHING", (actor, key, action, resource, digest))
    try:
        with database() as db:
            return perform_mutation(db, actor, key, digest, invoke)
    except HTTPException as error:
        with database() as db:
            db.execute("""
                UPDATE control.operation SET finished_at = now(), error_code = %s
                WHERE actor = %s AND request_key = %s AND request_hash = %s AND result IS NULL
            """, (f"HTTP_{error.status_code}", actor, key, digest))
        raise


def perform_mutation(db, actor, key, digest, invoke):
    observed_hash, result = db.execute(
        "SELECT request_hash,result FROM control.operation WHERE actor=%s AND request_key=%s FOR UPDATE",
        (actor, key),
    ).fetchone()
    if observed_hash != digest:
        raise HTTPException(409, "Idempotency key is already bound to another request")
    if result is not None:
        return result
    result = invoke(db)
    db.execute("UPDATE control.operation SET result=%s,finished_at=now(),error_code=NULL WHERE actor=%s AND request_key=%s",
               (Jsonb(result), actor, key))
    return result


@app.get("/health")
def health():
    with database() as db:
        db.execute("SELECT 1 FROM control.operation LIMIT 1")
    return {"status": "ok"}


@app.get("/pipelines")
def pipelines(_=Depends(authenticated)):
    return PIPELINES


@app.get("/pipelines/{pipeline}")
def pipeline_details(pipeline: str, _=Depends(authenticated)):
    if pipeline not in PIPELINES:
        raise HTTPException(404, "Pipeline not registered")
    dag = native("airflow", f"/dags/{pipeline}")
    tasks = native("airflow", f"/dags/{pipeline}/tasks")["tasks"]
    return {**PIPELINES[pipeline], "owners": dag.get("owners"), "schedule": dag.get("schedule_interval"),
            "release": [tag["name"] for tag in dag.get("tags", []) if tag["name"].startswith("release:")],
            "dependencies": [{"task": row["task_id"], "downstream": row.get("downstream_task_ids", [])} for row in tasks]}


@app.post("/pipelines/{pipeline}/runs")
def start_run(pipeline: str, mode: str | None = None, business_date: date | None = None, actor=Depends(operator),
              idempotency_key: str | None = Header(None)):
    if pipeline not in PIPELINES:
        raise HTTPException(404, "Pipeline not registered")
    if mode is not None and (pipeline != "loan_ingestion" or mode not in ("incremental", "backfill")):
        raise HTTPException(422, "Invalid run mode")
    if business_date is not None and pipeline not in DATE_BACKFILLS:
        raise HTTPException(422, "Pipeline does not support business-date replays")
    run_id = "platform__" + hashlib.sha256(f"{actor}:{idempotency_key}".encode()).hexdigest()
    path = f"/dags/{pipeline}/dagRuns"

    conf = {"mode": mode} if mode else {}
    if business_date is not None:
        conf["business_date"] = business_date.isoformat()

    def invoke(db):
        run = native("airflow", path, "POST", {"dag_run_id": run_id, "conf": conf},
                     accept_conflict=True)
        if run is None:
            run = native("airflow", f"{path}/{run_id}")
        record_run(db, pipeline, run, business_date)
        return {"pipeline": pipeline, "run_id": run["dag_run_id"], "state": run["state"]}

    arguments = {"mode": mode, **({"business_date": business_date.isoformat()} if business_date else {})}
    return mutation(actor, idempotency_key, "start_run", pipeline, arguments, invoke)


@app.get("/pipelines/{pipeline}/runs/{run_id}")
def read_run(pipeline: str, run_id: str, _=Depends(authenticated)):
    if pipeline not in PIPELINES or not re.fullmatch(r"[a-zA-Z0-9_.:+-]{1,250}", run_id):
        raise HTTPException(404, "Unknown pipeline or run")
    row = native("airflow", f"/dags/{pipeline}/dagRuns/{quote(run_id, safe='')}")
    with database() as db:
        record_run(db, pipeline, row)
    return {key: row.get(key) for key in ("dag_id", "dag_run_id", "state", "start_date", "end_date",
                                         "data_interval_start", "data_interval_end")}


@app.get("/datasets/{dataset}/freshness")
def freshness(dataset: str, _=Depends(authenticated)):
    if dataset not in DATASETS:
        raise HTTPException(404, "Dataset not registered")
    pipeline = DATASETS[dataset]
    with database() as db:
        publication = db.execute("""
            SELECT business_date,native_run_id,release,quality_run_id,source_versions,published_at
            FROM control.publish_record WHERE rtrim(dataset, '/')=ANY(%s) ORDER BY business_date DESC,published_at DESC LIMIT 1
        """, ([PUBLICATIONS[dataset]] + (["postgres://loan-warehouse/analytics/marts"] if dataset == "loan-marts" else []),)).fetchone()
    fields = ("business_date", "native_run_id", "release", "quality_run_id", "source_versions", "published_at")
    response = native("airflow", f"/dags/{pipeline}/dagRuns?state=success&limit=1&order_by=-end_date")
    latest = next(iter(response["dag_runs"]), None)
    return {"dataset": dataset, "pipeline": pipeline, "publication": dict(zip(fields, publication)) if publication else None,
            "last_success": ({field: latest[field] for field in ("dag_run_id", "end_date", "data_interval_end")}
                             if latest else None)}


@app.get("/snapshots/{business_date}")
def snapshot(business_date: date, release_id: int | None = None, _=Depends(authenticated)):
    with database() as db:
        row = db.execute("""
            SELECT release_id, native_run_id, root_uri, versions, published_at
            FROM control.snapshot_release WHERE business_date=%s AND (%s::bigint IS NULL OR release_id=%s)
            ORDER BY release_id DESC LIMIT 1
        """, (business_date, release_id, release_id)).fetchone()
    if not row:
        raise HTTPException(404, "No physical snapshot for this date")
    return dict(zip(("release_id", "native_run_id", "root_uri", "versions", "published_at"), row))


@app.get("/quality/runs")
def quality_runs(pipeline: str, run_id: str, _=Depends(authenticated)):
    if pipeline not in PIPELINES or not re.fullmatch(r"[a-zA-Z0-9_.:+-]{1,250}", run_id):
        raise HTTPException(404, "Unknown pipeline or run")
    native_tasks = native("airflow", f"/dags/{pipeline}/dagRuns/{quote(run_id, safe='')}/taskInstances")["task_instances"]
    with database() as db:
        suites = db.execute("""
            SELECT suite,business_date,suite_version,result_ref,expectations,failures,evaluated_at
            FROM control.quality_run WHERE pipeline_id=%s AND native_run_id=%s ORDER BY suite
        """, (pipeline, run_id)).fetchall()
    fields = ("suite", "business_date", "suite_version", "result_ref", "expectations", "failures", "evaluated_at")
    return [{"task": task["task_id"], "state": task["state"], "completed_at": task["end_date"],
             "try_number": task["try_number"]} for task in native_tasks
            if any(task["task_id"].startswith(prefix) for prefix in QUALITY_TASK_PREFIXES)] + [
                {**dict(zip(fields, suite_rows)), "passed": suite_rows[5] == 0} for suite_rows in suites
            ]


@app.post("/sources/{source}")
def register_source(source: str, actor=Depends(operator), idempotency_key: str | None = Header(None)):
    if source != SOURCE:
        raise HTTPException(404, "Source is missing a supported contract")

    def invoke(db):
        db.execute("INSERT INTO control.data_source(source_id,contract_version,connection_ref,connector_id) "
                   "VALUES ('card',1,'env:FBI_SRC_CARD_PASSWORD',%s) ON CONFLICT DO NOTHING", (CONNECTOR,))
        return {"source": source, "contract_version": 1, "connector": CONNECTOR}

    return mutation(actor, idempotency_key, "register_source", source, {}, invoke)


@app.post("/sources")
def register_configured_source(request: SourceRegistration, actor=Depends(operator),
                               idempotency_key: str | None = Header(None)):
    source = request.source_id
    connector = f"fbi-src-{source}-g{request.capture_generation}"
    body = request.model_dump()

    def invoke(db):
        native_config = native("connect", f"/connectors/{connector}/config")
        if native_config.get("connector.class") != "io.debezium.connector.postgresql.PostgresConnector":
            raise HTTPException(422, "Connector does not match the PostgreSQL CDC contract")
        prior = db.execute("""
            SELECT contract_version,capture_generation,connection_ref,connector_id
            FROM control.data_source WHERE source_id=%s FOR UPDATE
        """, (source,)).fetchone()
        expected = (request.contract_version, request.capture_generation, request.connection_ref, connector)
        if prior and prior != expected:
            raise HTTPException(409, "Source is registered with another contract or generation")
        db.execute("""
            INSERT INTO control.data_source (source_id,contract_version,capture_generation,connection_ref,connector_id)
            VALUES (%s,%s,%s,%s,%s) ON CONFLICT DO NOTHING
        """, (source, *expected))
        registered = db.execute("""
            SELECT contract_version,capture_generation,connection_ref,connector_id
            FROM control.data_source WHERE source_id=%s
        """, (source,)).fetchone()
        if registered != expected:
            raise HTTPException(409, "Source was registered concurrently with another contract or generation")
        return {**body, "connector": connector}

    return mutation(actor, idempotency_key, "register_configured_source", source, body, invoke)


@app.get("/sources/{source}/status")
def source_status(source: str, _=Depends(authenticated)):
    with database() as db:
        registered = db.execute("SELECT contract_version,connector_id,desired_state FROM control.data_source WHERE source_id=%s",
                                (source,)).fetchone()
    if not registered:
        raise HTTPException(404, "Source is not registered")
    with database() as db:
        observed = observe_source(db, source, registered[1])
    return {"source": source, "contract_version": registered[0], "desired_state": registered[2], **observed}


@app.post("/sources/{source}/validate")
def validate_source(source: str, actor=Depends(operator), idempotency_key: str | None = Header(None)):
    def invoke(db):
        row = source_status(source, actor)
        row["valid"] = (row["connector_state"] == "RUNNING" and bool(row["tasks"])
                        and all(task["state"] == "RUNNING" for task in row["tasks"]))
        return row
    return mutation(actor, idempotency_key, "validate_source", source, {}, invoke)


@app.post("/sources/{source}/{action}")
def transition_source(source: str, action: str, actor=Depends(operator), idempotency_key: str | None = Header(None)):
    if action not in ("pause", "resume"):
        raise HTTPException(404, "Unsupported source action")

    def invoke(db):
        row = db.execute("SELECT connector_id FROM control.data_source WHERE source_id=%s FOR UPDATE", (source,)).fetchone()
        if row is None:
            raise HTTPException(404, "Source is not registered")
        native("connect", f"/connectors/{row[0]}/{action}", "PUT")
        db.execute("UPDATE control.data_source SET desired_state=%s WHERE source_id=%s",
                   ("PAUSED" if action == "pause" else "RUNNING", source))
        return {"source": source, "action": action, "accepted": True}
    return mutation(actor, idempotency_key, action, source, {}, invoke)


@app.get("/streams")
def streams(_=Depends(authenticated)):
    return native("flink", "/jobs/overview")


@app.get("/rules/active")
def active_rule(_=Depends(authenticated)):
    with database() as db:
        return db.execute("SELECT policy FROM risk.rule_version JOIN risk.active_rule USING (version)").fetchone()[0]


@app.post("/rules")
def publish_rule(body: dict, actor=Depends(operator), idempotency_key: str | None = Header(None)):
    try:
        policy = RulePolicy.from_config(body)
    except ValueError as error:
        raise HTTPException(422, str(error)) from error

    def invoke(db):
        db.execute("INSERT INTO risk.rule_version (version,policy) VALUES (%s,%s) ON CONFLICT DO NOTHING",
                   (policy.version, Jsonb(body)))
        stored = db.execute("SELECT policy FROM risk.rule_version WHERE version=%s", (policy.version,)).fetchone()[0]
        if stored != body:
            raise HTTPException(409, "This version already has a different policy")
        return {"version": policy.version}

    return mutation(actor, idempotency_key, "publish_rule", policy.version, body, invoke)


@app.post("/rules/{version}/activate")
def activate_rule(version: str, actor=Depends(operator), idempotency_key: str | None = Header(None)):
    def invoke(db):
        if not db.execute("SELECT 1 FROM risk.rule_version WHERE version=%s", (version,)).fetchone():
            raise HTTPException(404, "Rule version is not registered")
        db.execute("UPDATE risk.active_rule SET version=%s", (version,))
        return {"version": version}

    return mutation(actor, idempotency_key, "activate_rule", version, {}, invoke)


@app.post("/risk/cases/by-alert/{alert_id}")
def create_risk_case(alert_id: str, actor=Depends(operator), idempotency_key: str | None = Header(None)):
    if not re.fullmatch(r"[a-f0-9]{64}", alert_id):
        raise HTTPException(422, "Invalid alert ID")
    return mutation(actor, idempotency_key, "open_case", alert_id, {}, lambda db: open_case(db, alert_id, actor))


@app.get("/risk/cases/{case_id}")
def risk_case(case_id: UUID, _=Depends(authenticated)):
    with database() as db:
        return read_case(db, case_id)


@app.post("/risk/cases/{case_id}/transition")
def transition_risk_case(case_id: UUID, change: CaseChange, actor=Depends(operator),
                         idempotency_key: str | None = Header(None)):
    return mutation(actor, idempotency_key, "transition_case", str(case_id), change.model_dump(),
                    lambda db: transition(db, case_id, change.state, change.reason_code, change.revision, actor))


@app.post("/streams/{job}/stop")
def stop_stream(job: str, actor=Depends(operator), idempotency_key: str | None = Header(None)):
    if not NATIVE_ID.fullmatch(job):
        raise HTTPException(404, "Unknown Flink job")
    trigger = hashlib.sha256(f"{actor}:{idempotency_key}:{job}".encode()).hexdigest()[:32]

    def invoke(db):
        plan = native("flink", f"/jobs/{job}/plan")
        fingerprint = hashlib.sha256(json.dumps(plan, sort_keys=True).encode()).hexdigest()
        row = native("flink", f"/jobs/{job}/stop", "POST",
                     {"drain": False, "targetDirectory": "s3://lakehouse/flink/savepoints", "triggerId": trigger},
                     accept_conflict=True)
        native_trigger = row["request-id"] if row else trigger
        db.execute("""
            INSERT INTO control.stream_state (native_job_id,desired_state,savepoint_trigger,configuration_hash)
            VALUES (%s,'STOPPED',%s,%s)
            ON CONFLICT (native_job_id) DO UPDATE SET desired_state=excluded.desired_state,
                savepoint_trigger=excluded.savepoint_trigger,configuration_hash=excluded.configuration_hash,
                savepoint_path=CASE WHEN control.stream_state.savepoint_trigger=excluded.savepoint_trigger
                                    THEN control.stream_state.savepoint_path END
        """, (job, native_trigger, fingerprint))
        return {"job": job, "trigger": native_trigger}

    return mutation(actor, idempotency_key, "stop_stream", job, {}, invoke)


@app.get("/streams/{job}/savepoints/{trigger}")
def savepoint(job: str, trigger: str, _=Depends(authenticated)):
    if not NATIVE_ID.fullmatch(job) or not NATIVE_ID.fullmatch(trigger):
        raise HTTPException(404, "Unknown Flink operation")
    response = native("flink", f"/jobs/{job}/savepoints/{trigger}")
    if response.get("status", {}).get("id") == "COMPLETED" and (
        path := (response.get("operation") or {}).get("location")
    ):
        with database() as db:
            db.execute("UPDATE control.stream_state SET savepoint_path=%s WHERE native_job_id=%s AND savepoint_trigger=%s",
                       (path, job, trigger))
    return response


@app.post("/streams/{job}/restore")
def restore(job: str, trigger: str, actor=Depends(operator), idempotency_key: str | None = Header(None)):
    if not NATIVE_ID.fullmatch(job) or not NATIVE_ID.fullmatch(trigger):
        raise HTTPException(404, "Unknown Flink operation")

    def invoke(db):
        # The execution graph returned by /jobs/{id} can be cached after a stop.
        # The dispatcher overview has the current job state and the same job name.
        jobs = native("flink", "/jobs/overview")["jobs"]
        previous = next((row for row in jobs if row["jid"] == job), None)
        if previous is None:
            previous = native("flink", f"/jobs/{job}")
        if previous["state"] not in ("FINISHED", "CANCELED", "FAILED"):
            raise HTTPException(409, "Stop the prior job before restoring")
        recorded = db.execute("""
            SELECT savepoint_path FROM control.stream_state
            WHERE native_job_id=%s AND savepoint_trigger=%s AND desired_state='STOPPED'
        """, (job, trigger)).fetchone()
        if recorded is None:
            raise HTTPException(409, "No managed stop matches this savepoint trigger")
        location = recorded[0]
        if not location:
            checkpoint = savepoint(job, trigger, actor)
            if checkpoint.get("status", {}).get("id") == "COMPLETED":
                location = (checkpoint.get("operation") or {}).get("location")
        if not location:
            raise HTTPException(409, "The savepoint has not completed successfully")
        payload = json.dumps({"job": previous["name"].split()[0], "savepoint": location}).encode()
        headers = {"Authorization": f"Bearer {os.environ['FLINK_RESTORE_TOKEN']}", "Content-Type": "application/json"}
        try:
            with urlopen(Request("http://flink-restore:8078/restore", data=payload, headers=headers), timeout=110) as result:
                restored = json.load(result)
                db.execute("""
                    INSERT INTO control.stream_state
                        (native_job_id,desired_state,savepoint_path,previous_job_id)
                    VALUES (%s,'RUNNING',%s,%s) ON CONFLICT DO NOTHING
                """, (restored["job_id"], location, job))
                return restored
        except (URLError, TimeoutError):
            raise HTTPException(502, "Flink restore runner could not restore the named savepoint") from None

    return mutation(actor, idempotency_key, "restore_stream", job, {"trigger": trigger}, invoke)
