"""Replay duplicate and out-of-order authorization events into the live window job."""

import json
import os
import sys
import time
from contextlib import closing
from datetime import datetime, timedelta, timezone
from pathlib import Path
from uuid import uuid4

import pymysql
from confluent_kafka import Producer

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "infra"))
from make_env import read_env


def main():
    identity = f"window-check-{uuid4().hex}"
    now = datetime.now(timezone.utc).replace(second=0, microsecond=0)
    window = now - timedelta(minutes=now.minute % 5)
    producer = Producer({"bootstrap.servers": "127.0.0.1:9092"})
    delivered = []
    case = (("a", 120, 10000), ("b", 180, 20000), ("a", 120, 10000), ("c", 60, 30000))
    for offset, (suffix, second, amount) in enumerate(case):
        timestamp = window + timedelta(seconds=second)
        instant = timestamp.strftime("%Y-%m-%d %H:%M:%S.000")
        entity = f"{identity}-{suffix}"
        event = {"auth_id": entity, "event_id": entity, "event_type": "auth", "card_id": identity,
                 "merchant_id": "window_test_merchant", "channel": "pos", "amount_vnd": amount,
                 "event_ts": instant, "received_ts": instant, "business_date": timestamp.date().isoformat(),
                 "source_partition": 0, "source_offset": offset, "schema_version": 1,
                 "row_sequence": -int(timestamp.timestamp() * 1000), "trace_id": f"{identity}:{offset}"}
        producer.produce("warehouse.auth.v1", json.dumps(event), key=identity,
                         on_delivery=lambda error, message: delivered.append(error is None))
    assert producer.flush(15) == 0 and delivered == [True] * 4
    settings = read_env()
    with closing(pymysql.connect(host=os.getenv("DORIS_HOST", "127.0.0.1"), port=19030,
                                 user="financial_reader", password=settings["DORIS_READER_PASSWORD"],
                                 database="financial_rt", autocommit=True)) as connection, connection.cursor() as cursor:
        deadline = time.monotonic() + 90
        while time.monotonic() < deadline:
            cursor.execute("""
                SELECT auth_count,auth_amount_vnd,row_sequence FROM dws_card_risk_5min_stream
                WHERE card_id=%s AND window_start=%s
            """, (identity, window.strftime("%Y-%m-%d %H:%M:%S")))
            result = cursor.fetchone()
            if result == (3, 60000, 3):
                print({"fixture": identity, "count": 3, "amount_vnd": 60000, "same_key_updates": True})
                return
            if result is not None and result[0] > 3:
                raise AssertionError(f"Duplicate counted in window: {result}")
            time.sleep(2)
    raise AssertionError(f"Expected window never became visible for {identity}")


if __name__ == "__main__":
    main()
