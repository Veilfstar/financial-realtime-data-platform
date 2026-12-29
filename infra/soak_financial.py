"""Observe the running stack without starting, stopping or reconfiguring services."""
import argparse
import json
import subprocess
import time
from urllib.parse import urlencode
from datetime import datetime, timezone
from pathlib import Path
from urllib.request import urlopen

ROOT = Path(__file__).resolve().parents[1]
SERVICES = set("""postgres seaweedfs kafka hive-metastore spark-master spark-worker spark-history trino
flink-jobmanager flink-taskmanager airflow-webserver airflow-scheduler control-api metric-api doris
card-connect platform-prometheus platform-exporter platform-grafana datahub-gms datahub-frontend""".split())
LOAN_SERVICES = {"warehouse", "fineract-db", "loan-ingest", "loan-refresh", "superset"}
LANDINGS = {"card_cdc_landing", "raw_landing", "raw_app_landing", "risk_event_landing", "case_event_landing"}
FLOWS = {"warehouse_events", "card_rule_job", "ato_cep", "card_risk_windows"}
LOADS = {"load_" + k + "_v1" for k in ("auth", "app", "risk_decision", "risk_alert", "card_risk_5min")}
COMPONENTS = {"flink", "kafka", "doris", "postgres", "airflow", "spark"}


def inventory(project="fraud"):
    raw = subprocess.check_output(["docker", "ps", "--filter", f"label=com.docker.compose.project={project}",
                                   "--format", '{{.Label "com.docker.compose.service"}} {{.ID}} {{.Status}}'],
                                  text=True, timeout=12)
    containers = {name: instance for line in raw.splitlines() if line
                  for name, instance, status in [line.split(" ", 2)] if status.startswith("Up")
                  and "unhealthy" not in status and "starting" not in status}
    if not containers:
        return {}
    # A Docker restart can preserve the ID. Compare start times as well.
    starts = subprocess.check_output(["docker", "inspect", "--format", "{{.State.StartedAt}}",
                                      *containers.values()], text=True, timeout=12).splitlines()
    return {name: f"{instance}@{stamp}" for (name, instance), stamp in zip(containers.items(), starts, strict=True)}


def series(query, label):
    rows = get(19090, "api/v1/query?" + urlencode({"query": query}))["data"]["result"]
    now = time.time()
    return {item["metric"][label]: float(item["value"][1]) for item in rows
            if now - float(item["value"][0]) <= 90}


def telemetry():
    checks = series("financial_collector_success", "component")
    if any(checks.get(k) != 1 for k in COMPONENTS):
        raise RuntimeError("Missing or failed native collectors")
    running = series("financial_flink_running", "job")
    compact = "platform_landing" in running
    if compact and LANDINGS.intersection(running):
        raise RuntimeError("Duplicate Flink landing topologies")
    expected = FLOWS | ({"platform_landing"} if compact else LANDINGS)
    completed = series('financial_flink_checkpoint{kind="completed"}', "job")
    if any(running.get(k) != 1 or not completed.get(k, 0) > 0 for k in expected):
        raise RuntimeError("Missing Flink jobs or checkpoints")
    loads = series("financial_doris_load_running", "job")
    if any(loads.get(k) != 1 for k in LOADS):
        raise RuntimeError("Missing or paused Doris Routine Load")
    return {k: completed[k] for k in expected}


def get(port, path):
    with urlopen(f"http://127.0.0.1:{port}/{path}", timeout=5) as response:
        return json.load(response)


def sample(baseline):
    live = inventory()
    loan = inventory("fineract-business-intelligence")
    missing = (SERVICES - live.keys()) | (LOAN_SERVICES - loan.keys())
    if missing:
        raise RuntimeError("missing or unhealthy: " + ", ".join(sorted(missing)))
    identifiers = {name: live[name] for name in SERVICES}
    identifiers.update({name: loan[name] for name in LOAN_SERVICES})
    if baseline and baseline["services"] != identifiers:
        raise RuntimeError("Service identities changed")
    for port in (18000, 18001):
        if get(port, "health").get("status") != "ok":
            raise RuntimeError(f"Failed health probe {port}")
    if get(13000, "api/health").get("database") != "ok":
        raise RuntimeError("Grafana metadata unavailable")
    with urlopen("http://127.0.0.1:18088/health", timeout=5) as response:
        if response.read().strip() != b"OK":
            raise RuntimeError("Superset not ready")
    completed = telemetry()
    if baseline:
        prior = baseline["checkpoints"]
        if prior.keys() != completed.keys() or any(completed[k] < prior[k] for k in prior):
            raise RuntimeError("Flink topology changed or counters reset")
    return {"services": identifiers, "checkpoints": completed}


def check_progress(initial, latest):
    if latest.keys() != initial.keys() or any(latest[k] <= initial[k] for k in initial):
        raise RuntimeError("Flink checkpoint counters did not advance")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--minutes", type=int, default=60)
    parser.add_argument("--interval", type=int, default=30)
    args = parser.parse_args()
    if args.minutes < 1 or not 5 <= args.interval <= 60:
        parser.error("Use a positive duration and a 5–60 second interval")
    folder = ROOT / "data/validation"
    folder.mkdir(parents=True, exist_ok=True)
    path = folder / f"soak-{time.time_ns()}.jsonl"
    print(path, flush=True)
    baseline = None
    deadline = None
    with path.open("x", encoding="utf8") as log:
        while True:
            record = {"at": datetime.now(timezone.utc).isoformat()}
            try:
                current = sample(baseline)
                if baseline is None:
                    started = time.monotonic()
                    deadline = started + args.minutes * 60
                    initial = current["checkpoints"]
                    progress_due = started + 180
                if time.monotonic() >= progress_due:
                    check_progress(initial, current["checkpoints"])
                    initial = current["checkpoints"]
                    progress_due = time.monotonic() + 180
                baseline = current
            except Exception as exc:
                record.update(ok=False, reason=str(exc))
                print(json.dumps(record), file=log, flush=True)
                raise SystemExit(str(exc)) from exc
            record.update(ok=True, **baseline)
            print(json.dumps(record), file=log, flush=True)
            left = deadline - time.monotonic()
            if left <= 0:
                break
            time.sleep(min(left, args.interval))
    print("PASS", path)


if __name__ == "__main__":
    main()
