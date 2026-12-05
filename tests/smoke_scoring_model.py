"""Verify real Feast, a pinned HTTP predictor, and durable scoring audit on the local stack."""

import json
import os
import sys
import tempfile
import time
from pathlib import Path
from uuid import uuid4

from confluent_kafka import Consumer, TopicPartition
from fastapi.testclient import TestClient
from prometheus_client import CollectorRegistry

ROOT = Path(__file__).resolve().parents[1]
SCORING = ROOT / "services" / "scoring_api"
sys.path[:0] = [str(SCORING), str(ROOT / "infra")]

from app.main import create_app
from app.settings import Settings
from make_env import read_env


def main():
    env = read_env()
    for key in ("ML_DB_PASSWORD", "REDIS_PASSWORD"):
        os.environ.setdefault(key, env[key])
    kafka = "127.0.0.1:9092"
    topic = "fraud_predictions"
    identifier = f"smoke_model_{uuid4().hex[:16]}"
    consumer = Consumer({"bootstrap.servers": kafka, "group.id": identifier,
                         "enable.auto.commit": False, "auto.offset.reset": "error"})
    try:
        partitions = consumer.list_topics(topic, timeout=8).topics[topic].partitions
        consumer.assign([TopicPartition(topic, index, consumer.get_watermark_offsets(
            TopicPartition(topic, index), timeout=8)[1]) for index in partitions])
        with tempfile.TemporaryDirectory() as directory:
            repo = Path(directory)
            config = (SCORING / "feature_store.yaml").read_text(encoding="utf-8")
            (repo / "feature_store.yaml").write_text(
                config.replace("ml-db:5432", "127.0.0.1:5434").replace("redis:6379", "127.0.0.1:6379"),
                encoding="utf-8",
            )
            settings = Settings(feature_repo=str(repo), feature_timeout_s=4, model_timeout_s=4,
                                kafka_bootstrap=kafka, prediction_topic=topic,
                                audit_outbox_path=str(repo / "audit.sqlite"),
                                model_url="http://127.0.0.1:18003/v1/models/card-fraud:predict")
            with TestClient(create_app(settings=settings, registry=CollectorRegistry())) as client:
                response = client.post("/v1/score", json={
                    "auth_id": identifier, "card_id": "smoke_model_card", "customer_id": "smoke_model_customer",
                    "merchant_id": "smoke_model_merchant", "amount_vnd": 50_000, "channel": "pos",
                    "currency": "VND", "auth_method": "chip_pin", "auth_ts": "2026-10-15T09:00:00",
                })
                response.raise_for_status()
                result = response.json()
                assert result["model_version"] == "1" and not result["fallback"], result
                assert 0 <= result["score"] <= 1, result
                deadline = time.monotonic() + 20
                while time.monotonic() < deadline:
                    message = consumer.poll(0.5)
                    if message is not None and not message.error():
                        audit = json.loads(message.value())
                        if audit.get("auth_id") == identifier:
                            assert audit["model_version"] == result["model_version"]
                            assert audit["decision"] == result["decision"]
                            print(json.dumps({"decision": result, "audit_id": audit["decision_id"],
                                              "audited_in_kafka": True}))
                            return
                raise AssertionError("The scoring audit was not read back from Kafka")
    finally:
        consumer.close()


if __name__ == "__main__":
    main()
