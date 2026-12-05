"""Durable scoring audit with at-least-once delivery and stable decision IDs."""

import asyncio
import json
import logging
import sqlite3
from contextlib import closing, suppress

log = logging.getLogger(__name__)


class AuditUnavailable(RuntimeError):
    """The decision was not durably accepted for audit."""


class DecisionOutbox:
    def __init__(self, path, bootstrap, topic):
        self.path, self.bootstrap, self.topic = path, bootstrap, topic
        self.worker = None
        self.wake = asyncio.Event()

    def _sql(self, statement, parameters=()):
        with closing(sqlite3.connect(self.path, timeout=1)) as conn, conn:
            conn.execute("PRAGMA synchronous=FULL")
            return conn.execute(statement, parameters).fetchall()

    async def start(self):
        await asyncio.to_thread(self._sql, "PRAGMA journal_mode=WAL")
        await asyncio.to_thread(self._sql, """
            CREATE TABLE IF NOT EXISTS audit_outbox (
                seq INTEGER PRIMARY KEY, decision_id TEXT NOT NULL UNIQUE, card_id TEXT NOT NULL, payload TEXT NOT NULL
            )
        """)
        self.worker = asyncio.create_task(self._deliver())

    async def stop(self):
        if self.worker:
            self.worker.cancel()
            with suppress(asyncio.CancelledError):
                await self.worker

    async def send(self, record):
        try:
            await asyncio.to_thread(
                self._sql, "INSERT INTO audit_outbox(decision_id, card_id, payload) VALUES (?, ?, ?)",
                (record["decision_id"], record["card_id"], json.dumps(record, separators=(",", ":"), allow_nan=False)),
            )
        except (sqlite3.Error, ValueError) as exc:
            raise AuditUnavailable("decision audit unavailable") from exc
        self.wake.set()

    async def _deliver(self):
        from aiokafka import AIOKafkaProducer

        while True:
            producer = AIOKafkaProducer(bootstrap_servers=self.bootstrap, enable_idempotence=True,
                                        request_timeout_ms=5000)
            try:
                await asyncio.wait_for(producer.start(), 10)
                while True:
                    self.wake.clear()
                    rows = await asyncio.to_thread(
                        self._sql, "SELECT seq, card_id, payload FROM audit_outbox ORDER BY seq LIMIT 100",
                    )
                    if not rows:
                        with suppress(TimeoutError):
                            await asyncio.wait_for(self.wake.wait(), 5)
                        continue
                    for seq, card, record in rows:
                        await producer.send_and_wait(self.topic, record.encode(), key=card.encode())
                        await asyncio.to_thread(self._sql, "DELETE FROM audit_outbox WHERE seq = ?", (seq,))
            except Exception as exc:
                log.warning("Decision audit delivery paused (%s)", type(exc).__name__)
            finally:
                with suppress(Exception):
                    await asyncio.wait_for(producer.stop(), 5)
            await asyncio.sleep(3)
