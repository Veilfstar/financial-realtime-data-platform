"""Verify role checks, idempotent stop and actual Flink savepoint restoration."""

import json
import sys
import time
from pathlib import Path
from urllib.error import HTTPError
from urllib.request import Request, urlopen
from uuid import uuid4

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "infra"))
from make_env import read_env

BASE = "http://127.0.0.1:18001"


def call(path, token, method="GET", key=None):
    headers = {"Authorization": f"Bearer {token}", "Content-Type": "application/json"}
    if key is not None:
        headers["Idempotency-Key"] = key
    with urlopen(Request(BASE + path, headers=headers, method=method), timeout=125) as response:
        return json.load(response)


def await_savepoint(path, token):
    deadline = time.monotonic() + 90
    while time.monotonic() < deadline:
        result = call(path, token)
        if result["status"]["id"] == "COMPLETED":
            if not (result.get("operation") or {}).get("location"):
                cause = (result.get("operation") or {}).get("failure-cause", {})
                raise AssertionError(cause.get("stack-trace", "missing savepoint").splitlines()[0])
            return result["operation"]["location"]
        time.sleep(2)
    raise RuntimeError("The savepoint did not complete")


def main():
    env = read_env()
    operator, reader = env["PLATFORM_OPERATOR_TOKEN"], env["PLATFORM_READER_TOKEN"]
    jobs = call("/streams", reader)["jobs"]
    chosen = [row for row in jobs if row["state"] == "RUNNING" and row["name"].split()[0] == "raw_app_landing"]
    if len(chosen) != 1:
        raise RuntimeError("Start one raw_app_landing job before running the isolated management smoke")
    old = chosen[0]["jid"]
    for _ in range(35):
        with urlopen(f"http://127.0.0.1:8088/jobs/{old}/checkpoints", timeout=10) as response:
            if json.load(response)["counts"]["completed"] >= 1:
                break
        time.sleep(2)
    else:
        raise RuntimeError("The stream has not completed its first checkpoint")
    key = uuid4().hex
    try:
        call(f"/streams/{old}/stop", reader, "POST", key)
        raise AssertionError("Read-only operator was able to stop a stream")
    except HTTPError as failure:
        if failure.code != 403:
            raise
    stop = call(f"/streams/{old}/stop", operator, "POST", key)
    assert call(f"/streams/{old}/stop", operator, "POST", key) == stop
    saved = await_savepoint(f"/streams/{old}/savepoints/{stop['trigger']}", reader)
    for _ in range(35):
        prior = next((row for row in call("/streams", reader)["jobs"] if row["jid"] == old), None)
        if prior and prior["state"] in {"FINISHED", "CANCELED", "FAILED"}:
            break
        time.sleep(2)
    else:
        raise RuntimeError("The old job did not reach a terminal state after saving its checkpoint")
    restore_path = f"/streams/{old}/restore?trigger={stop['trigger']}"
    new_key = uuid4().hex
    for retry in range(15):
        try:
            restored = call(restore_path, operator, "POST", new_key)
            break
        except HTTPError as failure:
            detail = failure.read().decode()
            if failure.code != 409 or ("Stop the prior job" not in detail and "has not completed" not in detail):
                raise RuntimeError(detail) from failure
            print(f"Waiting for native restore readiness ({retry + 1}): {detail}", flush=True)
            time.sleep(2)
    else:
        raise RuntimeError("The saved stream did not become ready to restore")
    assert call(restore_path, operator, "POST", new_key) == restored
    assert restored["job_id"] != old
    for _ in range(45):
        active = [row for row in call("/streams", reader)["jobs"] if row["jid"] == restored["job_id"]]
        if active and active[0]["state"] == "RUNNING":
            print({"original_job": old, "restored_job": restored["job_id"], "savepoint": saved,
                   "reader_rejected": True, "repeated_requests_idempotent": True})
            return
        time.sleep(2)
    raise AssertionError("The restored job did not reach RUNNING")


if __name__ == "__main__":
    main()
