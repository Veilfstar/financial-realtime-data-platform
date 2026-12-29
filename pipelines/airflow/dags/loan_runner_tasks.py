"""Submit and monitor the fixed Fineract job runner commands."""

import hashlib
import json
import os
import time
from datetime import timedelta
from urllib.request import Request, urlopen

from airflow.decorators import task
from airflow.exceptions import AirflowException
from airflow.operators.python import get_current_context

def verify_registry(domain):
    with open("/opt/bi-definitions.json", encoding="utf8") as file:
        expected = {k: v for k, v in json.load(file).items() if k.startswith(domain + ".")}
    request = Request("http://metric-api:8000/v1/metrics",
                      headers={"Authorization": f"Bearer {os.environ[domain.upper() + '_METRIC_TOKEN']}"})
    with urlopen(request, timeout=15) as response:
        active = {m["id"]: m["definition_hash"] for m in json.load(response)}
    changed = sorted(k for k, v in expected.items() if active.get(k) != v)
    if not expected or changed:
        raise AirflowException(f"BI definition mismatch for {domain}: {changed}")


@task(execution_timeout=timedelta(hours=3))
def execute_runner(host, job_mode=None):
    if job_mode in {"refresh", "card_refresh"} and os.getenv("BI_VERIFY_REGISTRY", "false").lower() == "true":
        verify_registry("loan" if job_mode == "refresh" else "card")
    context = get_current_context()
    dag_run, ti = context["dag_run"], context["ti"]
    mode = (dag_run.conf or {}).get("mode", "incremental")
    if mode not in ("backfill", "incremental") or (mode == "backfill" and dag_run.run_type != "manual"):
        raise AirflowException("Use a manual run for backfill, or choose incremental")
    identifier = hashlib.sha256(f"{dag_run.run_id}:{ti.task_id}:{ti.try_number}".encode()).hexdigest()
    base = f"http://{host}:8078"
    headers = {"Authorization": f"Bearer {os.environ['LOAN_RUNNER_TOKEN']}", "Content-Type": "application/json"}
    data = json.dumps({"id": identifier, "mode": job_mode or mode}).encode()
    with urlopen(Request(base + "/runs", data=data, headers=headers), timeout=30) as response:
        result = json.load(response)
    while result["status"] == "running":
        time.sleep(15)
        with urlopen(Request(base + "/runs/" + identifier, headers=headers), timeout=30) as response:
            result = json.load(response)
    if result["status"] != "success":
        raise AirflowException(f"Loan runner {host} failed. Run log ID {identifier}.")
    return identifier
