"""Serve authenticated restore requests for the platform's fixed Flink jobs."""

import hmac
import json
import os
import re
import subprocess
from http.server import BaseHTTPRequestHandler, HTTPServer
from urllib.request import urlopen

HOST = "flink-jobmanager:8081"
JOB_ROOT = "/opt/flink/jobs/"
JOBS = {
    "platform_landing": ("raw_landing.py", ["--live", "--compact"]),
    "raw_landing": ("raw_landing.py", ["--live"]),
    "raw_app_landing": ("raw_landing.py", ["--live", "--stream", "app_events"]),
    "warehouse_events": ("warehouse_events.py", []),
    "card_cdc_landing": ("cdc_landing.py", []),
    "risk_event_landing": ("cdc_landing.py", ["--risk"]),
    "case_event_landing": ("cdc_landing.py", ["--cases"]),
    "ato_cep": ("ato_cep.py", ["--live"]),
    "card_rule_job": ("card_rule_job.py", []),
    "card_risk_windows": ("card_risk_windows.py", []),
    "rt_features": ("rt_features.py", ["--topic", "card_authorizations", "--live"]),
}
SAVEPOINT = re.compile(r"s3://lakehouse/flink/savepoints/savepoint-[a-z0-9-]{4,100}")
ACTIVE = {"INITIALIZING", "CREATED", "SCHEDULED", "RUNNING", "RESTARTING", "RECONCILING", "CANCELLING"}


class Restore(BaseHTTPRequestHandler):
    def respond(self, status, body):
        data = json.dumps(body).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def do_POST(self):
        token = os.environ.get("FLINK_RESTORE_TOKEN")
        if not token or not hmac.compare_digest(self.headers.get("Authorization", ""), f"Bearer {token}"):
            return self.respond(401, {"error": "unauthorized"})
        if self.path != "/restore":
            return self.respond(404, {"error": "unknown operation"})
        try:
            size = int(self.headers.get("Content-Length", "0"))
            if not 0 < size <= 1024:
                raise ValueError
            data = json.loads(self.rfile.read(size))
            job, path = data["job"], data["savepoint"]
            if job not in JOBS or not SAVEPOINT.fullmatch(path):
                raise ValueError
        except (KeyError, TypeError, ValueError):
            return self.respond(422, {"error": "invalid job or savepoint"})
        try:
            separate = {"raw_landing", "raw_app_landing", "card_cdc_landing", "risk_event_landing", "case_event_landing"}
            conflicts = separate if job == "platform_landing" else ({"platform_landing"} if job in separate else set())
            with urlopen(f"http://{HOST}/jobs/overview", timeout=8) as response:
                for row in json.load(response)["jobs"]:
                    if row["name"].split()[0] in conflicts and row["state"] in ACTIVE:
                        return self.respond(409, {"error": "conflicting landing topology"})
                    if row["name"].split()[0] == job and row["state"] in ACTIVE:
                        return self.respond(200, {"job_id": row["jid"], "already_active": True})
            script, args = JOBS[job]
            imports = {"platform_landing": ["cdc_landing.py"], "card_rule_job": ["rt_features.py", "risk_rules.py"],
                       "card_risk_windows": ["rt_features.py"]}
            dependencies = ["-pyfs", ",".join(JOB_ROOT + name for name in imports[job])] if job in imports else []
            status = subprocess.run(
                ["/opt/flink/bin/flink", "run", "-d", "-m", HOST, "-s", path, *dependencies,
                 "-py", JOB_ROOT + script, *args],
                capture_output=True, text=True, check=True, timeout=95,
            )
            match = re.search(r"JobID ([a-f0-9]{32})", status.stdout)
            if not match:
                raise RuntimeError("missing job submission ID")
            self.respond(202, {"job_id": match[1], "already_active": False})
        except (subprocess.SubprocessError, OSError, RuntimeError):
            self.respond(502, {"error": "native Flink restore failed"})


if __name__ == "__main__":
    HTTPServer(("0.0.0.0", 8078), Restore).serve_forever()
