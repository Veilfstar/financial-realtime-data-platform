"""Submit absent financial Flink jobs after the local stream cluster is ready."""

import argparse
import json
import subprocess
from urllib.request import urlopen


JOBS = (
    ("raw_landing", "raw_landing.py", ["--live"], []),
    ("raw_app_landing", "raw_landing.py", ["--stream", "app_events", "--live"], []),
    ("card_cdc_landing", "cdc_landing.py", [], []),
    ("risk_event_landing", "cdc_landing.py", ["--risk"], []),
    ("case_event_landing", "cdc_landing.py", ["--cases"], []),
    ("warehouse_events", "warehouse_events.py", [], []),
    ("card_rule_job", "card_rule_job.py", [], ["rt_features.py", "risk_rules.py"]),
    ("card_risk_windows", "card_risk_windows.py", [], ["rt_features.py"]),
    ("ato_cep", "ato_cep.py", ["--live"], []),
)
COMPACT = ("platform_landing", "raw_landing.py", ["--live", "--compact"], ["cdc_landing.py"])
LANDINGS = {job[0] for job in JOBS[:5]}
ACTIVE = {"CANCELLING", "SCHEDULED", "CREATED", "INITIALIZING", "RUNNING", "RESTARTING", "RECONCILING"}
ROOT = "/opt/flink/jobs"


def flink(path):
    with urlopen(f"http://127.0.0.1:8088/{path}", timeout=10) as response:
        return json.load(response)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--job", action="append", choices=[job[0] for job in JOBS])
    parser.add_argument("--compact", action="store_true", help="combine five landing streams on a clean start")
    options = parser.parse_args()
    if options.compact and options.job:
        parser.error("--compact starts the full topology and cannot select individual jobs")
    jobs = (COMPACT, *JOBS[5:]) if options.compact else JOBS
    if not flink("taskmanagers")["taskmanagers"]:
        raise SystemExit("Flink has no registered TaskManager")
    for name, entry, arguments, dependencies in jobs:
        if options.job and name not in options.job:
            continue
        active = {job["name"].split()[0] for job in flink("jobs/overview")["jobs"] if job["state"] in ACTIVE}
        if ((name == COMPACT[0] and active & LANDINGS) or (name in LANDINGS and COMPACT[0] in active)):
            raise SystemExit("Conflicting landing topology. Drain old writers before switching.")
        if name in active:
            print(f"{name}: present", flush=True)
            continue
        files = ["-pyfs", ",".join(f"{ROOT}/{file}" for file in dependencies)] if dependencies else []
        subprocess.run(["docker", "exec", "flink-jobmanager", "flink", "run", "-d",
                        *files, "-py", f"{ROOT}/{entry}", *arguments], check=True)


if __name__ == "__main__":
    main()
