"""Exercise the control API against a disposable database created by the test runner."""
import os
import sys
from pathlib import Path

from fastapi.testclient import TestClient

root = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(root / "platform_control/api"), str(root / "pipelines/flink")]
from main import app, database
sys.path.append(str(root / "pipelines/airflow/dags"))
from control_publication import promote_snapshot, release_token

if __name__ == "__main__":
    if os.environ.get("CONTROL_FIXTURE") != "temporary":
        raise SystemExit("Use a disposable control fixture")
    with TestClient(app) as client:
        assert client.get("/health").status_code == 200
        assert client.get("/pipelines").status_code == 401
        headers = {"Authorization": "Bearer " + os.environ["PLATFORM_READER_TOKEN"]}
        for _ in range(12):
            result = client.get("/pipelines", headers=headers)
            assert "clearing_ledger" in result.json()
            assert client.get("/health").status_code == 200
        assert client.post("/pipelines/clearing_ledger/runs", headers=headers).status_code == 403
        day = "2026-01-01"
        uri = "/snapshots/" + day
        versions = {"delta.silver.events": 0, "delta.gold.events": 1}
        assert client.get(uri, headers=headers).status_code == 404
        with database() as db:
            promote_snapshot(db.cursor(), day, "first", versions, release_token("first", versions))
            assert client.get(uri, headers=headers).status_code == 404
        first = client.get(uri, headers=headers).json()
        assert first["versions"] == versions
        try:
            with database() as db:
                promote_snapshot(db.cursor(), day, "failed", versions, release_token("failed", versions))
                raise RuntimeError("force rollback")
        except RuntimeError as exc:
            assert str(exc) == "force rollback"
        assert client.get(uri, headers=headers).json() == first
        with database() as db:
            promote_snapshot(db.cursor(), day, "second", versions, release_token("second", versions))
        assert client.get(uri, headers=headers).json()["native_run_id"] == "second"
        assert client.get(uri, params={"release_id": first["release_id"]}, headers=headers).json() == first
        print("PASS: precommit invisible, rollback and historical lookup")
        stats = app.state.pool.get_stats()
        assert stats["connections_num"] <= 6 and stats["requests_num"] >= 13
        print("PASS: pooled health probes, pipeline lookup and write denial", stats)
