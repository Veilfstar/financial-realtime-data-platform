"""Run two native Fineract incremental jobs and check insert/delete propagation."""

import argparse
import subprocess
from pathlib import Path
from uuid import uuid4

ROOT = Path(__file__).resolve().parents[1]
SOURCE = ["docker", "exec", "-i", "fineract-bi-fineract-db", "psql", "-X", "-v", "ON_ERROR_STOP=1",
          "-U", "root", "-d", "fineract_default"]
QUERY = ("SELECT _is_deleted FROM raw.raw_m_loan_delinquency_tag_history "
         "WHERE id=9000001 AND source_id='default'")
RUN = """
import json, os, sys, time
from urllib.request import Request, urlopen
base = "http://127.0.0.1:8078/runs"
headers = {"Authorization": "Bearer " + os.environ["LOAN_RUNNER_TOKEN"], "Content-Type": "application/json"}
data = json.dumps({"id": sys.argv[1], "mode": sys.argv[2]}).encode()
with urlopen(Request(base, headers=headers, data=data), timeout=10) as response:
    run = json.load(response)
for _ in range(48):
    if run["status"] != "running":
        print(run)
        sys.exit(run["status"] != "success")
    time.sleep(5)
    with urlopen(Request(base + "/" + run["id"], headers=headers), timeout=10) as response:
        run = json.load(response)
sys.exit("The loan runner did not finish within four minutes")
"""


def run_job(label, mode):
    subprocess.run(["docker", "exec", "-i", "fineract-bi-loan-ingest", "python", "-", f"{label}-{uuid4().hex}", mode],
                   input=RUN, text=True, check=True)


def run_phase(label, deleted):
    run_job(label, "incremental")
    result = subprocess.run(["docker", "exec", "fineract-bi-warehouse", "psql", "-X", "-At", "-U",
                             "analytics_admin", "-d", "analytics", "-c", QUERY],
                            capture_output=True, text=True, check=True).stdout.strip()
    if result != deleted:
        raise AssertionError(f"{label}: expected source deletion state {deleted}, found {result!r}")
    print(f"{label} deletion state: {result}")


def mart_signatures():
    signatures = {}
    for table in ("mart_portfolio_health", "mart_delinquency_par", "mart_repayment_behavior"):
        command = f"""
            SELECT count(*), coalesce(md5(string_agg(hash, '' ORDER BY hash)), '')
            FROM (SELECT md5((to_jsonb(row) - 'dbt_loaded_at')::text) AS hash FROM analytics.{table} AS row) hashed
        """
        row = subprocess.run(["docker", "exec", "fineract-bi-warehouse", "psql", "-X", "-At", "-v", "ON_ERROR_STOP=1",
                              "-U", "analytics_admin", "-d", "analytics", "-c", command],
                             capture_output=True, text=True, check=True)
        signatures[table] = row.stdout.strip()
    return signatures


if __name__ == "__main__":
    # The isolated demo source must remain unchanged during the equivalence comparison.
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--equivalence-only", action="store_true")
    options = parser.parse_args()
    if options.equivalence_only:
        incremental = mart_signatures()
        run_job("full-equivalence", "backfill")
        refreshed = mart_signatures()
        if incremental != refreshed:
            raise AssertionError({"incremental": incremental, "full": refreshed})
        print({"matching_mart_signatures": refreshed})
    else:
        fixture = (ROOT / "tests" / "fixtures" / "loan_incremental_marker.sql").read_text(encoding="utf-8")
        subprocess.run(SOURCE, input=fixture, text=True, check=True)
        run_phase("insert", "f")
        subprocess.run(SOURCE + ["-c", "DELETE FROM public.m_loan_delinquency_tag_history WHERE id=9000001"], check=True)
        run_phase("delete", "t")
