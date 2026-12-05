"""Seed a local replay or reconcile mature rule outcomes using an authorized read-only Trino account."""

import argparse
import json
import os
import uuid
from datetime import date
from pathlib import Path

import trino


GOLD = "delta.gold"
DEMO_VERSION = "mature-outcome-demo-v1"


def connect(production):
    if production:
        return trino.dbapi.connect(
            host=os.environ["ACCEPTANCE_TRINO_HOST"], port=int(os.getenv("ACCEPTANCE_TRINO_PORT", "443")),
            user=os.environ["ACCEPTANCE_TRINO_USER"], http_scheme="https",
            auth=trino.auth.JWTAuthentication(os.environ["ACCEPTANCE_TRINO_TOKEN"]), request_timeout=60,
        )
    return trino.dbapi.connect(host="127.0.0.1", port=8090, user="financial_metrics", request_timeout=30)


def seed(cursor):
    from confluent_kafka import Producer

    cursor.execute(f"""
        WITH eligible AS (
            SELECT a.auth_id, a.card_id, a.amount_vnd, a.channel, a.auth_ts, a.business_date,
                   a.kafka_partition, a.kafka_offset, l.is_fraud
            FROM {GOLD}.fact_authorization a JOIN {GOLD}.bridge_authorization_transaction b ON a.auth_id = b.auth_id
            JOIN {GOLD}.fact_transaction t ON t.transaction_id = b.transaction_id
            JOIN {GOLD}.label_transaction l ON l.transaction_id = t.transaction_id
            WHERE b.link_origin = 'card_demo_generator_counter_v1'
              AND l.label_as_of >= date_add('day', 60, CAST(t.txn_ts AS DATE))
              AND a.business_date < current_date - INTERVAL '60' DAY
              AND (NOT l.is_fraud OR CAST(l.fraud_reported_ts AS DATE) <= current_date)
              AND a.channel IN ('atm', 'ecom', 'pos') AND a.amount_vnd > 0
        ), first_mixed_day AS (
            SELECT min(business_date) AS business_date FROM (
                SELECT business_date FROM eligible GROUP BY business_date
                HAVING count_if(is_fraud) > 0 AND count_if(NOT is_fraud) > 0
            ) mixed
        )
        SELECT auth_id, card_id, amount_vnd, channel, auth_ts, business_date, kafka_partition, kafka_offset
        FROM (
            SELECT eligible.*, row_number() OVER (PARTITION BY is_fraud ORDER BY auth_id) AS rank
            FROM eligible JOIN first_mixed_day ON eligible.business_date = first_mixed_day.business_date
        ) ranked WHERE rank = 1
    """)
    records = cursor.fetchall()
    if len(records) != 2:
        raise RuntimeError("The local synthetic snapshot needs one mature positive and one mature negative")
    producer = Producer({"bootstrap.servers": "127.0.0.1:9092"})
    delivered = []
    for auth, card, amount, channel, ts, day, partition, offset in records:
        event = {"auth_id": auth, "card_id": card, "amount_vnd": amount, "channel": channel,
                 "event_ts": ts.isoformat(sep=" ", timespec="milliseconds"),
                 "business_date": day.isoformat(), "trace_id": str(uuid.uuid5(uuid.NAMESPACE_URL, auth)),
                 "source_partition": partition, "source_offset": offset}
        for _ in range(2):
            producer.produce("acceptance.mature_auth.v1", key=auth, value=json.dumps(event),
                             on_delivery=lambda error, _: delivered.append(error))
    if producer.flush(10) or len(delivered) != 4 or any(delivered):
        raise RuntimeError("Synthetic replay was not acknowledged by the local Kafka broker")
    print(json.dumps({"business_date": records[0][5].isoformat(), "unique_inputs": 2,
                      "published_messages": 4, "expected_confirmed": 1}))


def reconcile(cursor, production, start, end, as_of, expected):
    condition = "rule_version = ?" if not production else "rule_version <> ?"
    cursor.execute(f"""
        WITH alerts AS (
            SELECT DISTINCT auth_id, rule_id FROM {GOLD}.fact_fraud_alert
            WHERE rule_id IS NOT NULL AND {condition}
        )
        SELECT CAST(t.txn_ts AS DATE) AS business_date, r.rule_id, count(*) AS linked_alerts,
               count_if(l.is_fraud AND CAST(l.fraud_reported_ts AS DATE) <= ?) AS confirmed_count
        FROM alerts r
        JOIN {GOLD}.bridge_authorization_transaction b USING (auth_id)
        JOIN {GOLD}.fact_transaction t ON t.transaction_id = b.transaction_id
        JOIN {GOLD}.label_transaction l ON l.transaction_id = t.transaction_id
            AND l.label_as_of >= date_add('day', 60, CAST(t.txn_ts AS DATE))
        WHERE CAST(t.txn_ts AS DATE) BETWEEN ? AND ?
          AND CAST(t.txn_ts AS DATE) < date_add('day', -60, ?)
          AND (NOT ? OR b.link_origin <> 'card_demo_generator_counter_v1')
        GROUP BY 1, 2 ORDER BY 1, 2
    """, [DEMO_VERSION, as_of, start, end, as_of, production])
    actual = [{"business_date": day.isoformat(), "rule_id": rule, "linked_alerts": linked, "confirmed_count": count}
              for day, rule, linked, count in cursor.fetchall()]
    if production:
        reference = json.loads(expected.read_text(encoding="utf-8"))
        passed = bool(actual) and actual == sorted(reference, key=lambda row: (row["business_date"], row["rule_id"]))
    else:
        passed = (len(actual) == 1 and actual[0]["rule_id"] == "large_amount" and
                  actual[0]["linked_alerts"] == 2 and actual[0]["confirmed_count"] == 1)
    print(json.dumps({"scope": "production" if production else "synthetic", "as_of": as_of.isoformat(),
                      "passed": passed, "rows": actual}))
    return passed


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("mode", choices=("seed-demo", "check-demo", "check-production"))
    parser.add_argument("--start", type=date.fromisoformat, default=date(2024, 1, 1))
    parser.add_argument("--end", type=date.fromisoformat, default=date(2024, 3, 1))
    parser.add_argument("--as-of", type=date.fromisoformat, default=date.today())
    parser.add_argument("--expected", type=Path)
    options = parser.parse_args()
    production = options.mode == "check-production"
    if production and not options.expected:
        parser.error("--expected must point to independent authorized reconciliation totals")
    if not options.start <= options.end <= options.as_of:
        parser.error("Required date order: start <= end <= as-of")
    with connect(production) as connection:
        with connection.cursor() as cursor:
            if options.mode == "seed-demo":
                seed(cursor)
            elif not reconcile(cursor, production, options.start, options.end, options.as_of, options.expected):
                raise SystemExit(1)


if __name__ == "__main__":
    main()
