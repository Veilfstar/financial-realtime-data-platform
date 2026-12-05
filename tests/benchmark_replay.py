"""Measure local Kafka-to-Doris visibility using a separate synthetic replay prefix."""

import argparse
import json
import math
import sys
import time
from datetime import datetime, timedelta
from pathlib import Path
from threading import Lock, Thread
from uuid import uuid4

import pymysql
from confluent_kafka import Producer

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "infra"))
from make_env import read_env


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--events", type=int, default=240)
    parser.add_argument("--rate", type=int, default=100)
    args = parser.parse_args()
    if args.events < 10 or args.rate < 1:
        parser.error("use at least 10 events and a positive send rate")
    prefix = f"bench{uuid4().hex[:12]}"
    start = datetime(2026, 10, 21, 9)
    sent = {}
    latencies = {}
    lock = Lock()
    errors = []

    def watch():
        try:
            with pymysql.connect(host="127.0.0.1", port=19030, user="financial_reader", database="financial_rt",
                                 password=read_env()["DORIS_READER_PASSWORD"], connect_timeout=8,
                                 read_timeout=8, autocommit=True) as db, db.cursor() as cursor:
                deadline = time.monotonic() + 90 + args.events / args.rate
                while len(latencies) < args.events and time.monotonic() < deadline:
                    cursor.execute("SELECT auth_id FROM dwd_card_auth_detail WHERE auth_id LIKE %s", (prefix + "%",))
                    now = time.monotonic()
                    with lock:
                        for (identifier,) in cursor:
                            if identifier in sent:
                                latencies.setdefault(identifier, now - sent[identifier])
                    time.sleep(0.2)
        except Exception as exc:
            errors.append(exc)

    producer = Producer({"bootstrap.servers": "127.0.0.1:9092", "enable.idempotence": True})
    reader = Thread(target=watch)
    reader.start()
    began = time.monotonic()
    for index in range(args.events):
        time.sleep(max(0, began + index / args.rate - time.monotonic()))
        key = f"{prefix}{index:06}"
        card = f"{prefix}card{index % 50:02}"
        ts = start + timedelta(milliseconds=index * 10)
        event = {"auth_id": key, "card_id": card, "merchant_id": prefix, "channel": "pos", "amount_vnd": 500_000,
                 "auth_ts": ts.isoformat(sep=" ", timespec="milliseconds"),
                 "received_ts": (ts + timedelta(milliseconds=100)).isoformat(sep=" ", timespec="milliseconds"),
                 "geo_city": "Ha Noi"}
        with lock:
            sent[key] = time.monotonic()
        producer.produce("card_authorizations", key=card, value=json.dumps(event),
                         on_delivery=lambda err, _: errors.append(err) if err else None)
        producer.poll(0)
    pending = producer.flush(15)
    send_seconds = time.monotonic() - began
    reader.join()
    if pending or errors or len(latencies) != args.events:
        raise RuntimeError(f"Sent {args.events}, observed {len(latencies)}, pending {pending}, errors {len(errors)}")
    ordered = sorted(latencies.values())
    report = {f"p{int(p * 100)}_seconds": round(ordered[math.ceil(p * len(ordered)) - 1], 3)
              for p in (0.5, 0.95, 0.99)}
    print(json.dumps({
        "fixture": prefix, "events": args.events, "configured_events_per_second": args.rate,
        "broker_confirmed_events_per_second": round(args.events / send_seconds, 2),
        "visibility_poll_seconds": 0.2, **report,
    }))


if __name__ == "__main__":
    main()
