"""Exercise actual catalog SQL through the API against the running local databases."""

import os
import sys
from pathlib import Path

import httpx
import psycopg
import trino
from fastapi.testclient import TestClient

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "infra"))
sys.path.insert(0, str(ROOT / "services" / "metric_api"))
from main import app
from make_env import read_env


def main():
    env = read_env()
    for entry in ("CARD_METRIC_TOKEN", "LOAN_METRIC_TOKEN", "DORIS_READER_PASSWORD", "LOAN_TENANT_ID", "LOAN_SOURCE_ID"):
        os.environ[entry] = env[entry]
    os.environ["LOAN_READ_DSN"] = env["LOAN_READ_DSN"].replace("loan-warehouse:5432", "127.0.0.1:15434")
    os.environ.update(TRINO_HOST="127.0.0.1", TRINO_PORT="8090", DORIS_HOST="127.0.0.1", DORIS_PORT="19030")

    base_url = os.getenv("METRIC_API_BASE_URL")
    client = httpx.Client(base_url=base_url, timeout=25) if base_url else TestClient(app)
    card = {"Authorization": f"Bearer {env['CARD_METRIC_TOKEN']}"}
    loan = {"Authorization": f"Bearer {env['LOAN_METRIC_TOKEN']}"}
    args = {"start": "2024-01-02", "end": "2024-01-04"}
    for metric_id in ("card.settled_count", "card.authorization_count"):
        response = client.get(f"/v1/metrics/{metric_id}", params={**args, "allow_provisional": "true"}, headers=card)
        response.raise_for_status()
        result = response.json()
        if len(result["points"]) != 3:
            raise AssertionError(result)
        print(metric_id, result["points"])
        if metric_id == "card.authorization_count":
            with trino.dbapi.connect(host="127.0.0.1", port=8090, user="financial_metrics") as engine:
                rows = engine.cursor().execute("""
                    SELECT business_date, count(*) FROM delta.gold.fact_authorization
                    WHERE business_date BETWEEN DATE '2024-01-02' AND DATE '2024-01-04'
                    GROUP BY business_date ORDER BY business_date
                """).fetchall()
            if [(row[0].isoformat(), row[1]) for row in rows] != [
                (point["business_date"], point["value"]) for point in result["points"]
            ]:
                raise AssertionError("Doris/API authorization counts differ from Delta")
    result = client.get("/v1/metrics/loan.par_30_ratio", params={**args, "allow_provisional": "true"}, headers=card)
    if result.status_code != 403:
        raise AssertionError("Card analyst saw a loan metric")
    result = client.get("/v1/metrics/card.authorization_count", params=args, headers=loan)
    if result.status_code != 403:
        raise AssertionError("Loan analyst saw a card metric")
    print("Cross-domain API access denied in both directions")
    with psycopg.connect(os.environ["LOAN_READ_DSN"], connect_timeout=5) as engine:
        day, currency = engine.execute("""
            SELECT snapshot_date, currency_code FROM analytics.mart_portfolio_health
            WHERE tenant_id=%s AND source_id=%s
            ORDER BY snapshot_date DESC, currency_code LIMIT 1
        """, (env["LOAN_TENANT_ID"], env["LOAN_SOURCE_ID"])).fetchone()
    result = client.get("/v1/metrics/loan.par_30_ratio",
                        params={"start": day.isoformat(), "end": day.isoformat(), "currency": currency}, headers=loan)
    result.raise_for_status()
    if not result.json()["points"]:
        raise AssertionError("Loan metric returned no points")
    print("loan.par_30_ratio", result.json()["points"])


if __name__ == "__main__":
    main()
