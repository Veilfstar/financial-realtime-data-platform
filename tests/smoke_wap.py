"""Verify that Airflow rejects a corrupt isolated export and preserves lakeFS main."""

import io
import json
import subprocess
import sys
from pathlib import Path

import boto3
import pyarrow as pa
import pyarrow.parquet as parquet

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "infra"))
from init_lakefs import call
from make_env import read_env

DAY = "2026-10-16"
EXPORT = "transactions/export_date=2026-10-17/"
FIXTURE_KEY = EXPORT + "isolated-wap-bad-export.parquet"
RESULTS = f"_validation/dp1/ds={DAY}/results.json"


def main():
    cfg = read_env()
    s3 = boto3.client("s3", endpoint_url="http://127.0.0.1:8333", region_name="us-east-1",
                      aws_access_key_id=cfg["S3_ACCESS_KEY"], aws_secret_access_key=cfg["S3_SECRET_KEY"])
    export_bucket = "core-banking-export"
    if s3.list_objects_v2(Bucket=export_bucket, Prefix=EXPORT, MaxKeys=1).get("Contents"):
        raise RuntimeError("Choose an unused export day for the WAP fault fixture")
    before = call("GET", "/repositories/bronze/branches/main")["commit_id"]
    valid = ROOT / "data" / "source" / "core-banking-export" / "transactions" / "export_date=2026-10-16"
    row = parquet.ParquetFile(next(valid.glob("*.parquet"))).read().slice(0, 1)
    amount = row.schema.get_field_index("amount_vnd")
    invalid = row.set_column(amount, row.schema.field(amount), pa.array([None], type=row.schema.field(amount).type))
    body = io.BytesIO()
    parquet.write_table(invalid, body)
    s3.put_object(Bucket=export_bucket, Key=FIXTURE_KEY, Body=body.getvalue())
    log_file = ROOT / "data" / "validation" / "wap-failed-run.log"
    try:
        with log_file.open("wb") as log:
            subprocess.run(["docker", "exec", "airflow-scheduler", "airflow", "dags", "test",
                            "dp1_source_to_bronze", DAY], stdout=log, stderr=subprocess.STDOUT, timeout=900, check=False)
        report = json.load(s3.get_object(Bucket="lakehouse", Key=RESULTS)["Body"])
        failed = [check for check in report["results"] if not check["success"]]
        if not any(check["table"] == "bronze.raw_transactions" and check["kwargs"].get("column") == "amount_vnd"
                   for check in failed):
            raise AssertionError("The intentional null amount did not reach the GE gate")
        after = call("GET", "/repositories/bronze/branches/main")["commit_id"]
        if before != after:
            raise AssertionError("A failed audit changed the published branch")
        check = subprocess.run(
            ["docker", "exec", "airflow-db", "psql", "-X", "-At", "-U", "airflow", "-d", "airflow", "-c",
             "SELECT count(*) FROM dataset_event WHERE source_dag_id='dp1_source_to_bronze' "
             "AND source_run_id IN (SELECT run_id FROM dag_run WHERE dag_id='dp1_source_to_bronze' "
             f"AND CAST(execution_date AS date)=DATE '{DAY}')"],
            text=True, capture_output=True, check=True,
        )
        if check.stdout.strip() != "0":
            raise AssertionError("The failed DAG emitted a publication event")
        print({"day": DAY, "main": before, "failed_expectations": len(failed), "published_events": 0})
    finally:
        s3.delete_object(Bucket=export_bucket, Key=FIXTURE_KEY)


if __name__ == "__main__":
    main()
