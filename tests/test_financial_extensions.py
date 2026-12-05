import asyncio
import json
import sqlite3
from datetime import date

import pytest

from pipelines.flink.risk_rules import MINUTE, RulePolicy, alert_id, matches
from pipelines.flink.warehouse_events import normalize
from services.metric_api.catalog import query
from services.scoring_api.app.outbox import AuditUnavailable, DecisionOutbox


def test_authorization_event_preserves_clock_and_leaves_first_reception_highest_sequence():
    event = {"auth_id": "a", "card_id": "c", "merchant_id": "m", "channel": "atm", "amount_vnd": 1,
             "auth_ts": "2026-10-12 23:59:59.123", "received_ts": "2026-10-13 00:00:00.123"}
    first = json.loads(normalize("card_authorizations", json.dumps(event), 2, 31))
    event["received_ts"] = "2026-10-13 00:00:01.123"
    retry = json.loads(normalize("card_authorizations", json.dumps(event), 2, 32))
    assert first["business_date"] == "2026-10-12"
    assert first["event_id"] == retry["event_id"] == "a"
    assert first["row_sequence"] > retry["row_sequence"]
    assert first["trace_id"] == "card_authorizations:2:31"


def test_rejects_do_not_expose_original_message():
    record = json.loads(normalize("card_authorizations", '{"private": "hidden"}', 0, 10))
    assert record["event_type"] == "invalid"
    assert record["error_code"] == "INVALID_EVENT"
    assert "hidden" not in json.dumps(record)


def test_separate_rule_windows_and_no_future_or_duplicate_history():
    policy = RulePolicy(velocity_count=3, small_count=3, minimum_history=2)
    t = 100 * MINUTE
    history = [("a", 1, t - 7 * MINUTE, "ecom"), ("b", 1, t - 9 * MINUTE, "ecom"),
               ("now", 1, t - MINUTE, "ecom"), ("future", 1, t + MINUTE, "ecom")]
    assert matches(policy, ("now", 1, t, "ecom"), history) == ["small_payment_10m"]
    assert matches(policy, ("now", 15_000_000, t, "ecom"), history) == ["large_amount", "spend_deviation"]
    assert alert_id("a", policy.version, "velocity") != alert_id("a", "v2", "velocity")


def test_metric_maturity_and_loan_scope_are_parameterized():
    start, end, as_of = date(2026, 1, 1), date(2026, 2, 1), date(2026, 7, 1)
    sql, params = query("card.mature_fraud_rate", start, end, "channel", as_of=as_of)
    assert sql.count("?") == len(params) == 3
    assert "2026-" not in sql
    with pytest.raises(ValueError):
        query("card.mature_fraud_rate", start, end, as_of=end)
    with pytest.raises(ValueError):
        query("card.settled_count", start, end, "channel) DROP TABLE x")
    with pytest.raises(ValueError):
        query("loan.par_30_ratio", start, start, currency="USD")
    sql, params = query("loan.par_30_ratio", start, start, scope=("tenant", "source"), currency="USD")
    assert sql.count("%s") == len(params) == 5
    assert params[-3:] == ["tenant", "source", "USD"]


def test_scoring_decision_is_written_before_broker_delivery(tmp_path):
    class NoBroker(DecisionOutbox):
        async def _deliver(self):
            await asyncio.Event().wait()

    async def check():
        path = tmp_path / "audit.sqlite"
        writer = NoBroker(path, "invalid", "fraud_predictions")
        await writer.start()
        try:
            await writer.send({"decision_id": "d", "card_id": "c"})
            with sqlite3.connect(path) as connection:
                assert connection.execute("SELECT decision_id FROM audit_outbox").fetchall() == [("d",)]
            with pytest.raises(AuditUnavailable):
                await writer.send({"decision_id": "d", "card_id": "c"})
        finally:
            await writer.stop()

    asyncio.run(check())
