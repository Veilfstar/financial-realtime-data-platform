"""Publish a clearly labeled set of synthetic authorization rule scenarios."""

import argparse
import json
from datetime import datetime, timedelta

from confluent_kafka import Producer


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--prefix", choices=("smoke_shadow", "smoke_shadow2", "smoke_shadow3"), default="smoke_shadow")
    prefix = parser.parse_args().prefix
    producer = Producer({"bootstrap.servers": "127.0.0.1:9092", "enable.idempotence": True})
    # The fixture date is outside the generated export interval and uses a separate synthetic merchant and cards.
    start = datetime(2026, 10, 20, 9)
    errors = []
    rows = []
    for number, amount in enumerate([10000] * 10 + [20000000]):
        ts = start + timedelta(seconds=number * 3)
        rows.append({
            "auth_id": f"{prefix}_{number:02d}", "card_id": f"{prefix}_card", "merchant_id": "smoke_shadow_merchant",
            "amount_vnd": amount, "channel": "ecom", "auth_ts": ts.isoformat(sep=" ", timespec="milliseconds"),
            "received_ts": (ts + timedelta(milliseconds=70)).isoformat(sep=" ", timespec="milliseconds"),
            "geo_city": "Ha Noi",
        })
    for row in rows + [rows[-1]]:
        producer.produce("card_authorizations", key=row["card_id"], value=json.dumps(row),
                         on_delivery=lambda error, _: errors.append(error) if error else None)
    if producer.flush(15) or errors:
        raise RuntimeError("Kafka did not confirm the smoke fixture")
    print(f"Published {len(rows)} distinct rule inputs and one replay")


if __name__ == "__main__":
    main()
