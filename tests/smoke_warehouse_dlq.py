"""Verify malformed authorization quarantine in the live Kafka/Flink path."""

import json
import time
import uuid

from confluent_kafka import Consumer, Producer


def main():
    broker = "127.0.0.1:9092"
    source_topic = "card_authorizations"
    identifier = f"schema-invalid-{uuid.uuid4().hex}"
    producer = Producer({"bootstrap.servers": broker})
    delivery = []
    producer.produce(source_topic, json.dumps({
        "auth_id": identifier,
        "auth_ts": "2024-01-02T08:00:00",
        "received_ts": "2024-01-02T08:00:01",
        "card_id": "schema-invalid",
        "merchant_id": "schema-invalid",
        "channel": "pos",
        "amount_vnd": "invalid",
    }), on_delivery=lambda error, message: delivery.append((error, message)))
    assert producer.flush(15) == 0 and len(delivery) == 1
    error, message = delivery[0]
    assert error is None, error
    trace_id = f"{source_topic}:{message.partition()}:{message.offset()}"
    consumer = Consumer({"bootstrap.servers": broker, "group.id": identifier,
                         "auto.offset.reset": "earliest", "enable.auto.commit": False})
    try:
        consumer.subscribe(["warehouse.dlq.v1"])
        deadline = time.monotonic() + 45
        while time.monotonic() < deadline:
            record = consumer.poll(1)
            if record is None or record.error():
                continue
            payload = json.loads(record.value())
            if payload.get("trace_id") == trace_id:
                assert payload["error_code"] == "INVALID_EVENT"
                assert "payload" not in payload and identifier not in record.value().decode()
                print({"trace_id": trace_id, "error_code": payload["error_code"], "coordinate_only": True})
                return
        raise AssertionError(f"DLQ entry missing for {trace_id}")
    finally:
        consumer.close()


if __name__ == "__main__":
    main()
