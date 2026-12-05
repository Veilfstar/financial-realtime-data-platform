"""Verify one HTTP fallback decision survives an unavailable broker and is replayed."""

import json
import sqlite3
import sys
import tempfile
import time
from pathlib import Path
from contextlib import closing
from uuid import uuid4

from confluent_kafka import Consumer, TopicPartition
from fastapi.testclient import TestClient
from prometheus_client import CollectorRegistry

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "services" / "scoring_api"))
from app.clients import ModelClient
from app.main import create_app
from app.outbox import DecisionOutbox
from app.policy import FallbackPolicy, ThresholdPolicy
from app.scorer import FraudScorer

KAFKA = "127.0.0.1:9092"
TOPIC = "fraud_predictions"


class KnownFeatures:
    async def features(self, _):
        return {"smoke_feature": 1.0}


def expect_record(consumer, identifier):
    deadline = time.monotonic() + 35
    while time.monotonic() < deadline:
        record = consumer.poll(0.5)
        if record and not record.error():
            value = json.loads(record.value())
            if value.get("decision_id") == identifier:
                return value
    raise AssertionError("The durable decision was not replayed to the real Kafka broker")


def main():
    consumer = Consumer({"bootstrap.servers": KAFKA, "group.id": f"decision-audit-{uuid4().hex}",
                         "enable.auto.commit": False, "auto.offset.reset": "error"})
    consumer.assign([TopicPartition(TOPIC, index, consumer.get_watermark_offsets(
        TopicPartition(TOPIC, index), timeout=8)[1]) for index in range(6)])
    try:
        with tempfile.TemporaryDirectory() as directory:
            outbox = Path(directory) / "decision-outbox.sqlite"
            identifier = "smoke_scoring_" + uuid4().hex[:16]

            def app(broker):
                return create_app(
                    scorer_factory=lambda _: FraudScorer(
                        KnownFeatures(), ModelClient("http://127.0.0.1:1/predict", 0.2),
                        ThresholdPolicy(0.05, 0.5), FallbackPolicy(2_000_000),
                        DecisionOutbox(str(outbox), broker, TOPIC), 0.2, 0.2,
                    ), registry=CollectorRegistry(),
                )

            with TestClient(app("127.0.0.1:2")) as client:
                result = client.post("/v1/score", json={
                    "auth_id": identifier, "card_id": "smoke_demo_card", "customer_id": "smoke_demo_customer",
                    "merchant_id": "smoke_demo_merchant", "channel": "ecom", "currency": "VND",
                    "amount_vnd": 3_000_000, "auth_ts": "2026-10-22T09:00:00",
                })
                result.raise_for_status()
                decision = result.json()
                assert decision["fallback"] and decision["decision"] == "step_up"
            with closing(sqlite3.connect(outbox)) as db:
                row = db.execute("SELECT decision_id FROM audit_outbox").fetchone()
                assert row and len(row[0]) == 32
                decision_id = row[0]
            with TestClient(app(KAFKA)):
                delivered = expect_record(consumer, decision_id)
            assert delivered["auth_id"] == identifier and delivered["strategy_version"].startswith("amount-fallback-v1")
            print({"auth_id": identifier, "decision_id": decision_id, "fallback": True, "replayed": True})
    finally:
        consumer.close()


if __name__ == "__main__":
    main()
