"""Observe the running stack without starting, stopping or reconfiguring services."""
import argparse
import json
import math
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
    # An instant query returns evaluation time. Check scrape time inside PromQL.
    selector = query.replace("{", '{job="native",', 1) if "{" in query else query + '{job="native"}'
    fresh = f"{selector} and (time() - timestamp({selector}) <= 90)"
    response = get(19090, "api/v1/query?" + urlencode({"query": fresh}))
    if response.get("warnings"):
        raise RuntimeError(f"Prometheus warnings for {query}: {response['warnings']}")
    result = {}
    for item in response["data"]["result"]:
        name = item["metric"].get(label)
        value = float(item["value"][1])
        if not name or name in result or not math.isfinite(value):
            raise RuntimeError(f"Invalid or duplicate {label}={name} for {query}")
        result[name] = value
    return result


def require_running(expected, values, description):
    failed = sorted(k for k in expected if values.get(k) != 1)
    if failed:
        raise RuntimeError(f"{description}: {', '.join(failed)}")


def telemetry():
    checks = series("financial_collector_success", "component")
    require_running(COMPONENTS, checks, "Missing or failed native collectors")
    # Prometheus reserves job for the scrape target and renames the exporter label.
    running = series("financial_flink_running", "exported_job")
    compact = "platform_landing" in running
    if compact and LANDINGS.intersection(running):
        raise RuntimeError("Duplicate Flink landing topologies")
    expected = FLOWS | ({"platform_landing"} if compact else LANDINGS)
    require_running(expected, running, "Missing Flink jobs")
    completed = series('financial_flink_checkpoint{kind="completed"}', "exported_job")
    missing = sorted(k for k in expected if completed.get(k, 0) <= 0)
    if missing:
        raise RuntimeError("Missing Flink checkpoints: " + ", ".join(missing))
    loads = series("financial_doris_load_running", "exported_job")
    require_running(LOADS, loads, "Missing or paused Doris Routine Load")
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


def check_progress(initial, latest, last_change=None, now=None):
    stalled = initial.keys() ^ latest.keys()
    for job in initial.keys() & latest.keys():
        if latest[job] > initial[job]:
            if last_change is not None:
                last_change[job] = now
        elif last_change is None or now - last_change[job] >= 180:
            stalled.add(job)
    if stalled:
        raise RuntimeError("Flink checkpoint counters did not advance: " + ", ".join(sorted(stalled)))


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
                    last_change = dict.fromkeys(current["checkpoints"], started)
                else:
                    check_progress(baseline["checkpoints"], current["checkpoints"], last_change, time.monotonic())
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
