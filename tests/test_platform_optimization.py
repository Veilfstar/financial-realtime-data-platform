import json
import re
import sqlite3
import sys
from datetime import date, timedelta
from pathlib import Path
from unittest.mock import Mock

import pytest
from jinja2 import Template

from services.metric_api.publication import plan

ROOT = Path(__file__).resolve().parents[1]


def test_daily_publications():
    d = date(2026, 1, 1)
    days = [d + timedelta(days=i) for i in range(3)]
    a, b = {"delta.gold.t": 1}, {"delta.gold.t": 2}
    records = {day: (json.dumps(version), None) for day, version in zip(days, [a, a, b])}
    args = d, days[-1], set(a), records
    assert plan(*args, {}, False) == [(d, days[1], a), (days[-1], days[-1], b)]
    with pytest.raises(ValueError):
        plan(*args, a, False)
    for value in (None, {}, {"delta.gold.t": True}, {"delta.gold.t": -1}, {"x": 1}):
        records[d] = (json.dumps(value), None)
        with pytest.raises(ValueError):
            plan(*args, {}, False)
    del records[d]
    with pytest.raises(ValueError):
        plan(*args, {}, False)
    assert plan(*args, {}, True) == [(d, days[-1], {})]


def test_collector_scrapes_use_only_fresh_snapshots(monkeypatch):
    from infra.monitoring import export_native as exp
    clock = Mock(return_value=100)
    monkeypatch.setattr(exp, "monotonic", clock)
    check = Mock(return_value=["sample"])
    c = exp.NativeCollector({"test": check})
    c.refresh("test")
    for _ in range(10):
        assert list(c.collect())[0] == "sample"
    check.assert_called_once()
    clock.return_value = 200
    assert list(c.collect())[-1].samples[0].value == 0
    check.side_effect = TimeoutError
    c.refresh("test")
    assert list(c.collect())[-1].samples[0].value == 0


def test_compact_streams(monkeypatch):
    monkeypatch.setitem(sys.modules, "pyflink.table", Mock())
    from pipelines.flink import raw_landing, cdc_landing
    from infra.flink.start_platform_jobs import LANDINGS
    t, statements = Mock(), Mock()
    args = Mock(topic=None, live=True, compact=True, from_ms=None)
    for stream in ("card_authorizations", "app_events"):
        raw_landing.add_stream(t, statements, stream, args)
    for mode in ("card", "risk", "cases"):
        cdc_landing.add_cdc(t, statements, mode)
    ddl = " ".join(call.args[0] for call in t.execute_sql.call_args_list)
    assert len(set(re.findall(r"CREATE TABLE (\w+)", ddl))) == 10
    assert set(re.findall(r"'properties.group.id' = '([^']+)'", ddl)) == LANDINGS
    assert statements.add_insert_sql.call_count == 5


def test_review_only_matches():
    model = ROOT / "pipelines/dbt/models/gold/settlement_review.sql"
    sql = Template(model.read_text()).render(config=lambda **kw: "", source=lambda _, t: t,
                                             ref=str, var=lambda k, default: default)
    db = sqlite3.connect(":memory:")
    db.create_function("unix_timestamp", 1, int)
    db.executescript("""
        create table stg_transactions(transaction_id,txn_ts,card_id,merchant_id,amount_vnd,status);
        create table fact_authorization(auth_id,auth_ts,card_id,merchant_id,amount_vnd);
        create table bridge_authorization_transaction(transaction_id,auth_id);
        insert into fact_authorization values ('a',1,1,1,100), ('b',1,2,1,100),
            ('c',1,3,1,100), ('d',2,3,1,100), ('e',1,4,1,100);
        insert into bridge_authorization_transaction values (1,'a');
        insert into stg_transactions values (1,1,1,1,100,'settled'), (2,2,2,1,105,'settled'),
          (3,3,2,1,106,'settled'), (4,3,3,1,100,'settled'), (5,4,4,1,100,'settled'),
          (6,3,4,1,100,'settled'), (7,2,2,1,100,'reversed'), (8,86402,2,1,100,'settled');
    """)
    assert {r[0]:r[-1] for r in db.execute(sql)} == {
        1:"confirmed", 2:"tolerance_review", 3:"unmatched", 4:"ambiguous", 5:"shared_authorization",
        6:"shared_authorization", 7:"reversed", 8:"unmatched"}
    db.close()


def test_compaction_skips_large_and_missing_tables():
    from pipelines.spark.compact_delta import compact
    spark = Mock()
    spark.catalog.tableExists.side_effect = [False, True, True, True, False]
    spark.sql.return_value.first.side_effect = [
        {"numFiles": 2}, {"numFiles": 20, "sizeInBytes": 1024**3},
        {"numFiles": 20, "sizeInBytes": 1024}, {"numFiles": 1}]
    compact(spark)
    assert [c.args[0] for c in spark.sql.call_args_list if c.args[0].startswith("OPTIMIZE")] == [
        "OPTIMIZE gold.fact_transaction"]


def test_metric_http_gate(monkeypatch):
    from fastapi.testclient import TestClient
    monkeypatch.syspath_prepend(str(ROOT / "services/metric_api"))
    import main as api
    from registry import RegisteredMetric
    from catalog import CATALOG
    key = "card.settled_count"
    entry = RegisteredMetric(key, 1, "test", CATALOG[key], "test")
    monkeypatch.setenv("CARD_METRIC_TOKEN", "test")
    monkeypatch.setattr(api, "select_metrics", lambda *args: [entry])
    records = {}
    monkeypatch.setattr(api, "source_publications", lambda *args: records)
    connect = Mock()
    monkeypatch.setattr(api, "connection", connect)
    client = TestClient(api.app, headers={"Authorization": "Bearer test"})
    day = date(2026, 1, 1)
    args = {"metric_id": key, "start": str(day), "end": str(day)}
    url = "/v1/metrics/query"
    assert client.post(url, json=args).status_code == 409
    connect.assert_not_called()
    cursor = connect.return_value.cursor.return_value
    cursor.description = [("business_date",), ("numerator",)]
    cursor.fetchmany.return_value = [(day, 10)]
    records[day] = ('{"delta.gold.fact_transaction": 3}', "published")
    point = client.post(url, json=args).json()["points"][0]
    assert not point["is_provisional"]
    assert "FOR VERSION AS OF 3" in cursor.execute.call_args.args[0]
    import runtime
    cache = Mock()
    cache.get.return_value = None
    monkeypatch.setenv("METRIC_REDIS_URL", "redis://fixture")
    monkeypatch.setattr(runtime, "client", lambda url: cache)
    response = client.post(url, json=args)
    assert response.status_code == 200
    cache.get.return_value = cache.setex.call_args.args[2]
    before = cursor.execute.call_count
    assert client.post(url, json=args).json() == response.json()
    assert cursor.execute.call_count == before
    cursor.fetchone.return_value = (4,)
    point = client.post(url, json={**args, "allow_provisional": True}).json()["points"][0]
    assert point["is_provisional"] and point["source_version"]["delta.gold.fact_transaction"] == 4


def test_event_contract_and_doris_columns():
    import jsonschema
    from pipelines.flink.warehouse_events import normalize, STREAMS
    schema = json.loads((ROOT / "contracts/events/warehouse-v1.json").read_text())
    assert set(schema["properties"]["event_type"]["enum"]) == {item[0] for item in STREAMS.values()}
    ts = "2026-01-01 10:00:00"
    event = dict(auth_id="a", card_id="c", merchant_id="m", channel="atm", amount_vnd=1,
                 auth_ts=ts, received_ts=ts)
    row = json.loads(normalize("card_authorizations", json.dumps(event), 1, 10))
    jsonschema.validate(row, schema, format_checker=jsonschema.FormatChecker())
    ddl = (ROOT / "infra/doris/schema.sql").read_text().split("dwd_card_auth_detail (")[1].split("UNIQUE KEY")[0]
    assert set(re.findall(r"^    (\w+) ", ddl, re.M)) <= row.keys()
