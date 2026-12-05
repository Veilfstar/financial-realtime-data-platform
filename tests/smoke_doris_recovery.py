"""Pause one demo Doris load and verify Kafka catch-up and duplicate collapse."""

import json
import sys
import time
from pathlib import Path
from uuid import uuid4

import pymysql
from confluent_kafka import Producer

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "infra"))
from make_env import read_env


def until(check, timeout=90):
    end = time.monotonic() + timeout
    while time.monotonic() < end:
        if check():
            return
        time.sleep(1)
    raise AssertionError("Routine Load did not reach the expected state")


def main():
    identifier = "smoke_recovery_" + uuid4().hex[:12]
    message = {
        "auth_id": identifier, "card_id": "smoke_recovery_card", "merchant_id": "smoke_recovery_merchant",
        "amount_vnd": 500_000, "channel": "pos", "auth_ts": "2026-10-22 10:00:00.000",
        "received_ts": "2026-10-22 10:00:00.100", "geo_city": "Ha Noi",
    }
    with pymysql.connect(host="127.0.0.1", port=19030, user="root", database="financial_rt",
                         password=read_env().get("DORIS_ADMIN_PASSWORD", ""), connect_timeout=5,
                         autocommit=True) as db, db.cursor() as cursor:
        def count():
            cursor.execute("SELECT count(*) FROM dwd_card_auth_detail WHERE auth_id=%s", (identifier,))
            return cursor.fetchone()[0]

        def received():
            cursor.execute("SHOW ROUTINE LOAD FOR load_auth_v1")
            row = dict(zip([column[0] for column in cursor.description], cursor.fetchone()))
            return row["State"], json.loads(row["Statistic"])["loadedRows"]

        until(lambda: received()[0] == "RUNNING")
        previous = received()[1]
        cursor.execute("PAUSE ROUTINE LOAD FOR load_auth_v1")
        try:
            until(lambda: received()[0] == "PAUSED")
            producer = Producer({"bootstrap.servers": "127.0.0.1:9092", "enable.idempotence": True})
            errors = []
            for _ in range(2):
                producer.produce("card_authorizations", key=message["card_id"], value=json.dumps(message),
                                 on_delivery=lambda err, _record: errors.append(err) if err else None)
            if producer.flush(15) or errors:
                raise RuntimeError("Kafka did not acknowledge both demo records")
            assert count() == 0
        finally:
            cursor.execute("RESUME ROUTINE LOAD FOR load_auth_v1")
        until(lambda: received()[1] >= previous + 2 and count() == 1)
        print({"authorization": identifier, "submitted": 2, "visible_before_resume": 0,
               "visible_after_resume": count(), "routine_load_recovered": True})


if __name__ == "__main__":
    main()
