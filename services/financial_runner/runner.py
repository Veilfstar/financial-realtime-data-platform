"""Single-writer HTTP runner for fixed Fineract commands."""

import hmac
import json
import os
import re
import shutil
import sqlite3
import subprocess
import threading
from contextlib import closing
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

STATE = Path(os.getenv("RUNNER_STATE_DIR", "/state"))
TOKEN = os.environ["LOAN_RUNNER_TOKEN"]
RUNNER = os.environ["RUNNER_KIND"]
RUN_ID = re.compile(r"[a-zA-Z0-9_-]{1,96}")
MODES = {"backfill", "incremental"} if RUNNER == "ingest" else {"refresh", "card_refresh"}
LOCK = threading.Lock()


def sql(statement, args=()):
    with closing(sqlite3.connect(STATE / "runs.sqlite3")) as db, db:
        return db.execute(statement, args).fetchone()


def run_job(identifier, mode):
    status = "failed"
    try:
        if RUNNER == "ingest":
            steps = [
                (["python", "-m", "extractor.cli", mode], "/app"),
                *([(["python", "-m", "extractor.cli", "reconcile"], "/app")] if mode == "incremental" else []),
                (["dbt", "deps"], "/app/dbt"),
                (["dbt", "build", *(["--full-refresh"] if mode == "backfill" else [])], "/app/dbt"),
                (["dbt", "docs", "generate"], "/app/dbt"),
            ]
        elif mode == "refresh":
            steps = [(["bash", "/workspace/docker/superset/refresh_superset_assets.sh"], "/workspace")]
        else:
            steps = [(["python", "/workspace/docker/superset/bootstrap_card_assets.py"], "/workspace")]
        with (STATE / f"{identifier}.log").open("ab") as output:
            for command, directory in steps:
                if command[:3] == ["python", "-m", "extractor.cli"]:
                    result = subprocess.run(command, cwd=directory, stdout=subprocess.PIPE, stderr=output,
                                            check=False, timeout=2700)
                    output.write(result.stdout)
                    rows = json.loads(result.stdout)
                    if result.returncode or not rows or any(row["status"] != "success" for row in rows):
                        raise RuntimeError("Loan extraction did not complete for all registered sources")
                else:
                    subprocess.run(command, cwd=directory, stdout=output, stderr=subprocess.STDOUT,
                                   check=True, timeout=2700)
                    if command[:2] == ["dbt", "build"]:
                        artifacts = Path(directory) / "target"
                        shutil.copyfile(artifacts / "run_results.json", artifacts / "build_results.json")
        status = "success"
    finally:
        with LOCK:
            sql("UPDATE runs SET status=? WHERE id=?", (status, identifier))


class Requests(BaseHTTPRequestHandler):
    def reply(self, code, payload):
        body = json.dumps(payload, separators=(",", ":")).encode()
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def authenticated(self):
        if hmac.compare_digest(self.headers.get("Authorization", ""), f"Bearer {TOKEN}"):
            return True
        self.reply(401, {"error": "unauthorized"})
        return False

    def do_GET(self):
        if self.path == "/health":
            self.reply(200, {"status": "ok"})
            return
        if not self.authenticated():
            return
        identifier = self.path.removeprefix("/runs/")
        if not self.path.startswith("/runs/") or not RUN_ID.fullmatch(identifier):
            self.reply(404, {"error": "unknown route"})
            return
        result = sql("SELECT mode, status FROM runs WHERE id=?", (identifier,))
        self.reply(200, {"id": identifier, "mode": result[0], "status": result[1]}) if result else self.reply(
            404, {"error": "unknown run"})

    def do_POST(self):
        if not self.authenticated():
            return
        if self.path != "/runs":
            self.reply(404, {"error": "unknown route"})
            return
        try:
            length = int(self.headers.get("Content-Length", "0"))
            if not 0 < length <= 1024:
                raise ValueError
            body = json.loads(self.rfile.read(length))
            identifier, mode = body["id"], body["mode"]
            if not RUN_ID.fullmatch(identifier) or mode not in MODES:
                raise ValueError
        except (KeyError, TypeError, ValueError):
            self.reply(400, {"error": "invalid run request"})
            return
        with LOCK:
            prior = sql("SELECT mode, status FROM runs WHERE id=?", (identifier,))
            if prior:
                if prior[0] != mode:
                    self.reply(409, {"error": "run ID is already bound to another mode"})
                    return
                self.reply(200, {"id": identifier, "mode": mode, "status": prior[1]})
                return
            if sql("SELECT id FROM runs WHERE status='running'"):
                self.reply(409, {"error": "a run is already active"})
                return
            sql("INSERT INTO runs VALUES (?, ?, 'running')", (identifier, mode))
            threading.Thread(target=run_job, args=(identifier, mode), daemon=True).start()
            self.reply(202, {"id": identifier, "mode": mode, "status": "running"})


if __name__ == "__main__":
    if not TOKEN:
        raise RuntimeError("LOAN_RUNNER_TOKEN is required")
    STATE.mkdir(parents=True, exist_ok=True)
    sql("CREATE TABLE IF NOT EXISTS runs (id TEXT PRIMARY KEY, mode TEXT NOT NULL, status TEXT NOT NULL)")
    sql("UPDATE runs SET status='failed' WHERE status='running'")
    ThreadingHTTPServer(("0.0.0.0", 8078), Requests).serve_forever()
