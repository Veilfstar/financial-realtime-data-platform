"""Enable or inspect the platform schedules through the local Airflow API."""

import argparse
import json
from datetime import date
from urllib.error import HTTPError
from urllib.request import Request, urlopen
from base64 import b64encode

from make_env import read_env


CORE = (
    "dp2_bronze_to_silver", "dp2_silver_to_gold", "publish_doris_dimensions",
    "card_event_to_silver", "card_risk_to_gold", "card_metrics_publish",
    "card_cdc_apply", "card_cdc_reconcile", "realtime_warehouse_health",
    "reconcile_realtime_daily", "loan_ingestion", "dp1_source_to_bronze",
)
GOVERNANCE = ("datahub_metadata", "metric_metadata")
FEATURES = ("dp3_gold_to_features", "feast_materialize")
CASES = ("risk_case_open_from_alerts", "risk_case_feedback_to_gold")


def request(headers, path, method="GET", body=None):
    payload = json.dumps(body).encode() if body is not None else None
    url = f"http://127.0.0.1:8082/api/v1{path}"
    with urlopen(Request(url, headers=headers, data=payload, method=method), timeout=20) as result:
        return json.load(result)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("status", "enable"))
    parser.add_argument("--governance", action="store_true")
    parser.add_argument("--features", action="store_true")
    parser.add_argument("--cases", action="store_true")
    parser.add_argument("--loan-snapshot", action="store_true")
    parser.add_argument("--clearing", action="store_true")
    parser.add_argument("--maintenance", action="store_true")
    parser.add_argument("--drift", action="store_true")
    parser.add_argument("--replay", type=date.fromisoformat, help="Queue one known export date before unpausing DP1")
    options = parser.parse_args()
    env = read_env()
    auth = b64encode(f"admin:{env['AIRFLOW_ADMIN_PASSWORD']}".encode()).decode()
    headers = {"Authorization": f"Basic {auth}", "Content-Type": "application/json"}
    groups = ((options.clearing, ("clearing_ledger",)), (options.loan_snapshot, ("loan_snapshot",)),
              (options.maintenance, ("lakehouse_maintenance",)), (options.governance, GOVERNANCE),
              (options.features, FEATURES), (options.cases, CASES), (options.drift, ("drift_monitoring",)))
    names = CORE + tuple(name for enabled, group in groups if enabled for name in group)
    # Resolve every selected DAG before changing any pause state.
    listed = {name: request(headers, f"/dags/{name}") for name in names}
    if options.action == "enable" and options.replay:
        day = options.replay.isoformat()
        try:
            request(headers, "/dags/dp1_source_to_bronze/dagRuns", "POST",
                    {"dag_run_id": f"activation_replay__{day}", "conf": {"business_date": day}})
        except HTTPError as error:
            if error.code != 409:
                raise
    for name in names:
        path = f"/dags/{name}"
        info = listed[name]
        if options.action == "enable" and info["is_paused"]:
            info = request(headers, path + "?update_mask=is_paused", "PATCH", {"is_paused": False})
        print(json.dumps({"dag": name, "paused": info["is_paused"],
                          "schedule": info.get("schedule_interval"), "timetable": info.get("timetable_description")}))


if __name__ == "__main__":
    main()
