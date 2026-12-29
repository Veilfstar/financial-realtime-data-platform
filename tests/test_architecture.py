from datetime import date
from unittest.mock import Mock
import time

import jwt
import pytest
import yaml
from cryptography.hazmat.primitives.asymmetric import rsa
from cryptography.hazmat.primitives.serialization import Encoding, PublicFormat

from generator.clearing import replay
from infra.compact_metadata import compact, ROOT, DATABASES
from infra.doris.check_federation import compare
from infra.render_card_metrics import OUTPUT, render
from services.metric_api import runtime


def test_compact():
    config = compact(yaml.safe_load((ROOT / "docker-compose.yaml").read_text(encoding="utf8")))
    services = config["services"]
    assert not set(DATABASES).intersection(services)
    assert services["metadata-db"]["networks"]["default"]["aliases"] == list(DATABASES)
    assert all("metadata-db" in services[s]["depends_on"] for s in
               ("hive-metastore", "airflow-init", "mlflow", "datahub-system-update"))


def test_contract():
    assert OUTPUT.read_text() == render()


def test_compare():
    lake, doris = Mock(), Mock()
    lake.fetchall.return_value = [("a", 1, "ecom")]
    doris.fetchall.return_value = [("a", 1, "ecom")]
    compare(lake, doris, "external_delta", date.today())
    assert lake.execute.call_count == 2
    for rows in ([], [("a", 2, "ecom")]):
        doris.fetchall.return_value = rows
        with pytest.raises(RuntimeError):
            compare(lake, doris, "external_delta", date.today())


def test_clearing():
    def event(i, op, amount, day=1, key="x"):
        return dict(event_id=str(i), operation=op, amount_vnd=amount, payment_id=key,
                    timestamp=f"2026-01-0{day}T03:00:00+00:00")
    events = [event(1, "authorize", 10), event(2, "capture", 6), event(3, "capture", 4),
              event(4, "reverse", 10, 2), event(5, "force_post", 8, 2, "y")]
    rows = replay(events + [events[1]], 4)
    assert [r["net_vnd"] for r in rows] == [0, 6, 10, 0, 8]
    assert rows[3]["business_date"] == "2026-01-01"
    for e in [event(6, "capture", 1, 2), event(7, "reverse", 1, 2), event(1, "authorize", 3)]:
        with pytest.raises(ValueError):
            replay(events + [e])


def test_scopes(monkeypatch):
    private = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    monkeypatch.setenv("METRIC_JWT_PUBLIC_KEY", private.public_key().public_bytes(
        Encoding.PEM, PublicFormat.SubjectPublicKeyInfo).decode())
    monkeypatch.setenv("METRIC_JWT_ISSUER", "test")
    monkeypatch.setenv("LOAN_TENANT_ID", "t")
    claims = dict(sub="u", exp=int(time.time())+60, iat=int(time.time()), iss="test",
                  aud="financial-metrics", scope="loan:read", tenant_id="t")
    def token(**changes):
        return "Bearer " + jwt.encode({**claims, **changes}, private, algorithm="RS256")
    assert runtime.authorized(token(), "loan")
    assert not runtime.authorized(token(), "card")
    for bad in (token(tenant_id="x"), token(exp=1), token(iss="wrong"), "Bearer invalid"):
        assert not runtime.authorized(bad, "loan")


def test_cache(monkeypatch):
    monkeypatch.setenv("METRIC_REDIS_URL", "redis://fixture")
    entry, req = Mock(checksum="a", version=1), Mock(allow_provisional=False)
    entry.metric.engine = "trino"
    req.model_dump.return_value = {"metric_id": "card.settled_count"}
    keys = [runtime.cache_key(entry, req, None, {date.today(): (str(v), "now")}) for v in [1, 2]]
    assert keys[0] != keys[1]
    req.allow_provisional = True
    assert runtime.cache_key(entry, req, None, {}) is None
    fake = Mock()
    monkeypatch.setattr(runtime, "client", lambda url: fake)
    runtime.cached(keys[0], {"points": []})
    fake.get.return_value = fake.setex.call_args.args[2]
    assert runtime.cached(keys[0]) == {"points": []}


def test_signed_control_principals(monkeypatch):
    from fastapi import HTTPException
    from platform_control.api.identity import authenticated, operator
    key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    monkeypatch.setenv("CONTROL_JWT_PUBLIC_KEY", key.public_key().public_bytes(
        Encoding.PEM, PublicFormat.SubjectPublicKeyInfo).decode())
    monkeypatch.setenv("CONTROL_JWT_ISSUER", "fixture")
    monkeypatch.setenv("PLATFORM_OPERATOR_TOKEN", "legacy")

    def token(scope, sub="analyst", aud="financial-control"):
        claims = dict(iss="fixture", sub=sub, aud=aud, iat=int(time.time()), exp=int(time.time())+90, scope=scope)
        return "Bearer " + jwt.encode(claims, key, algorithm="RS256")

    assert operator(authenticated(token("control:write"))) == "jwt:analyst"
    with pytest.raises(HTTPException) as error:
        operator(authenticated(token("control:read", "operator")))
    assert error.value.status_code == 403
    for value in ("Bearer legacy", token("card:read"), token("control:write", aud="financial-metrics")):
        with pytest.raises(HTTPException):
            authenticated(value)


def test_clearing_cutoff_and_replay():
    from datetime import timedelta, timezone
    from generator.clearing import scenario
    events = scenario(date(2026, 1, 1))
    rows = replay(events, 4, timezone(timedelta(hours=7)))
    assert len(rows) == 6
    assert rows[2]["business_date"] == "2026-01-01"
    assert rows[3]["business_date"] == "2026-01-02"
    assert rows[3]["state"] == "partially_reversed"
    assert sum(e["delta_vnd"] for e in rows) == 75000


@pytest.mark.parametrize("zone", ["silver", "gold", "features"])
def test_publication_rejects_concurrent_writes(zone):
    from pipelines.airflow.dags.control_publication import verify_checked
    key = "lakehouse://" + zone
    verify_checked(key, {"x": 3}, {"x": 3})
    for checked in [None, {}, {"x": 2}, {"x": 3, "y": 1}]:
        with pytest.raises(RuntimeError):
            verify_checked(key, {"x": 3}, checked)


def test_historical_federation_requires_distinguishable_snapshots():
    lake, replica = Mock(), Mock()
    versions = [(7,), (6,)]
    new, old = [("a", 100, "pos")], [("a", 90, "pos")]
    lake.fetchall.side_effect = [versions, new, old] * 2
    replica.fetchall.side_effect = [new, old] * 2
    compare(lake, replica, "hms", date.today(), history=True)
    assert "FOR VERSION AS OF 6" in replica.execute.call_args.args[0]
    lake.fetchall.side_effect = [versions, new, old]
    replica.fetchall.side_effect = [new, new]
    with pytest.raises(RuntimeError):
        compare(lake, replica, "hms", date.today(), history=True)


def test_bi_all_projections_resolve_and_match_registry():
    import ast
    import hashlib
    import json
    from infra.render_card_metrics import manifest
    from services.metric_api.catalog import CATALOG
    from dataclasses import asdict
    active = json.loads(OUTPUT.with_suffix(".json").read_text())
    assert active == manifest()
    for name, digest in active.items():
        raw = json.dumps(asdict(CATALOG[name]), sort_keys=True, separators=(",", ":"))
        assert hashlib.sha256(raw.encode()).hexdigest() == digest
    tree = ast.parse(OUTPUT.read_text())
    bi = ast.literal_eval(tree.body[-1].value)
    assert all("{" not in sql for sql in bi.values())
    for file in ("bootstrap_superset_assets.py", "asset_specs.py", "bootstrap_card_assets.py"):
        tree = ast.parse((OUTPUT.parent / file).read_text(encoding="utf8"))
        for node in ast.walk(tree):
            if isinstance(node, ast.Subscript) and ast.unparse(node.value) == "shared.BI":
                if isinstance(node.slice, ast.Constant):
                    assert node.slice.value in bi
    assert "row_number()" in bi["dataset.strategy"]
    assert "current_date" in bi["dataset.mature"]


@pytest.mark.parametrize("compact", [False, True])
def test_stack_rejects_telemetry_gaps(monkeypatch, compact):
    from infra import soak_financial as soak
    jobs = soak.FLOWS | ({"platform_landing"} if compact else soak.LANDINGS)
    signals = {"financial_collector_success": dict.fromkeys(soak.COMPONENTS, 1),
               "financial_flink_running": dict.fromkeys(jobs, 1),
               'financial_flink_checkpoint{kind="completed"}': dict.fromkeys(jobs, 2),
               "financial_doris_load_running": dict.fromkeys(soak.LOADS, 1)}
    monkeypatch.setattr(soak, "series", lambda query, label: signals[query])
    counts = soak.telemetry()
    with pytest.raises(RuntimeError, match="advance"):
        soak.check_progress(counts, counts)
    soak.check_progress(counts, dict.fromkeys(jobs, 3))
    for mapping in signals.values():
        key = next(iter(mapping))
        value = mapping.pop(key)
        with pytest.raises(RuntimeError):
            soak.telemetry()
        mapping[key] = value
    signals["financial_flink_running"].update(platform_landing=1, raw_landing=1)
    with pytest.raises(RuntimeError, match="Duplicate"):
        soak.telemetry()


def test_restart_detection(monkeypatch):
    from infra import soak_financial as soak
    ids = dict.fromkeys(soak.SERVICES | soak.LOAN_SERVICES, "id@old")
    monkeypatch.setattr(soak, "inventory", lambda *args: {**ids, "doris": "id@new"})
    with pytest.raises(RuntimeError, match="changed"):
        soak.sample({"services": ids})


@pytest.mark.parametrize("mart,clock", [
    ("delinquency_par", "snapshot_date"),
    ("portfolio_health", "snapshot_date"),
    ("repayment_behavior", "reporting_date"),
])
def test_latest_respects_scope_and_zero_day(mart, clock):
    import sqlite3
    from jinja2 import Template
    template = ROOT.parent / "extensions/loan-analytics/superset/datasets" / f"{mart}_secure_latest.sql"
    db = sqlite3.connect(":memory:")
    db.execute("attach ':memory:' as analytics")
    db.execute(f"create table analytics.mart_{mart}(tenant_id, source_id, office_id, {clock}, par_30_amount)")
    db.executemany(f"insert into analytics.mart_{mart} values (?, 's', ?, ?, ?)", [
        ("a", 1, "2024-01-01", 95), ("a", 1, "2024-01-02", 0),
        ("a", 2, "2024-01-03", 200), ("b", 1, "2024-01-04", 10), ("a", 1, "2099-01-01", 999)])
    sql = Template(template.read_text()).render(current_username=lambda: "analyst")
    sql = sql.replace("meta.is_admin_user('analyst')", "0").replace(
        "meta.user_scope('analyst')", "(select 's' as source_id, 1 as office_id)")
    assert sorted(db.execute(sql)) == [("a", "s", 1, "2024-01-02", 0), ("b", "s", 1, "2024-01-04", 10)]
    db.close()


def test_snapshot_requires_every_physical_commit():
    from pipelines.airflow.dags.control_publication import DELTA_TABLES, verify_stage, release_token
    versions = {"delta." + table: 1 for zone in ("silver", "gold") for table in DELTA_TABLES["lakehouse://" + zone]}
    token = release_token("a", versions)
    s3 = Mock()
    s3.check_for_key.return_value = True
    verify_stage(s3, "a", versions, token)
    assert s3.check_for_key.call_count == len(versions)
    with pytest.raises(ValueError, match="Stale stage"):
        verify_stage(s3, "b", versions, token)
    s3.check_for_key.return_value = False
    with pytest.raises(RuntimeError, match="Missing staged"):
        verify_stage(s3, "a", versions, token)
    versions.pop("delta.silver.stg_customers")
    with pytest.raises(ValueError, match="Incomplete"):
        verify_stage(s3, "a", versions, release_token("a", versions))
