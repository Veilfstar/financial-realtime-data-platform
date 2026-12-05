import asyncio
import json
import sqlite3

import aiokafka
import pytest

from app.outbox import AuditUnavailable, DecisionOutbox


async def pending(writer):
    return await asyncio.to_thread(writer._sql, "SELECT decision_id FROM audit_outbox")


@pytest.mark.asyncio
async def test_queue_survives_a_delivery_failure_and_replays_by_decision_id(tmp_path, monkeypatch):
    delivered = []
    unavailable = True

    class Producer:
        def __init__(self, **_options):
            pass

        async def start(self):
            if unavailable:
                raise ConnectionError("broker unavailable")

        async def stop(self):
            pass

        async def send_and_wait(self, topic, value, key):
            delivered.append((topic, json.loads(value), key))

    monkeypatch.setattr(aiokafka, "AIOKafkaProducer", Producer)
    path = str(tmp_path / "outbox.db")
    outbox = DecisionOutbox(path, "broker", "decisions")
    record = {"decision_id": "attempt_1", "card_id": "card_1"}
    await outbox.start()
    try:
        await outbox.send(record)
        with pytest.raises(AuditUnavailable):
            await outbox.send(record)
        assert await pending(outbox) == [("attempt_1",)]
    finally:
        await outbox.stop()
    with sqlite3.connect(path) as db:
        assert db.execute("SELECT count(*) FROM audit_outbox").fetchone()[0] == 1
    unavailable = False
    resumed = DecisionOutbox(path, "broker", "decisions")
    await resumed.start()
    try:
        for _ in range(100):
            if not await pending(resumed):
                break
            await asyncio.sleep(0.02)
        assert not await pending(resumed)
        assert delivered == [("decisions", record, b"card_1")]
    finally:
        await resumed.stop()
