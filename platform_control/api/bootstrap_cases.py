"""Provision CDC for the synthetic case event table alone."""

import json
import os
import time
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen

import psycopg
from psycopg import sql


def main():
    password = os.environ["FBI_SRC_RISK_CASE_PASSWORD"]
    if not password:
        raise RuntimeError("A separate case CDC password is required")
    with psycopg.connect(os.environ["CONTROL_DSN"], connect_timeout=5) as db:
        db.execute("SELECT pg_advisory_xact_lock(917455212)")
        if db.execute("SHOW wal_level").fetchone()[0] != "logical":
            raise RuntimeError("Case CDC requires logical WAL")
        db.execute("DO $$ BEGIN CREATE ROLE case_capture LOGIN REPLICATION; EXCEPTION WHEN duplicate_object THEN NULL; END $$")
        db.execute(sql.SQL("ALTER ROLE case_capture PASSWORD {}").format(sql.Literal(password)))
        db.execute("GRANT USAGE ON SCHEMA risk TO case_capture")
        db.execute("GRANT SELECT ON risk.case_event TO case_capture")
        if not db.execute("SELECT 1 FROM pg_publication WHERE pubname='risk_case_events'").fetchone():
            db.execute("CREATE PUBLICATION risk_case_events FOR TABLE risk.case_event WITH (publish='insert')")
    config = {
        "connector.class": "io.debezium.connector.postgresql.PostgresConnector",
        "database.hostname": "control-db",
        "database.port": "5432",
        "database.user": "case_capture",
        "database.password": "${env:FBI_SRC_RISK_CASE_PASSWORD}",
        "database.dbname": "financial_control",
        "database.sslmode": "disable",
        "topic.prefix": "risk-case",
        "plugin.name": "pgoutput",
        "slot.name": "risk_case_events_g0",
        "slot.drop.on.stop": "false",
        "publication.name": "risk_case_events",
        "publication.autocreate.mode": "disabled",
        "snapshot.mode": "initial",
        "table.include.list": "risk.case_event",
        "tombstones.on.delete": "false",
        "transforms": "route",
        "transforms.route.type": "org.apache.kafka.connect.transforms.RegexRouter",
        "transforms.route.regex": r"^risk-case\.risk\.case_event$",
        "transforms.route.replacement": "risk_case.cdc.case_event",
        "key.converter": "org.apache.kafka.connect.json.JsonConverter",
        "key.converter.schemas.enable": "false",
        "value.converter": "org.apache.kafka.connect.json.JsonConverter",
        "value.converter.schemas.enable": "false",
    }
    request = Request("http://card-connect:8083/connectors/fbi-src-risk-case-g0/config",
                      method="PUT", headers={"Content-Type": "application/json"},
                      data=json.dumps(config).encode())
    for attempt in range(6):
        try:
            with urlopen(request, timeout=15) as response:
                print(f"Case event connector configured: HTTP {response.status}")
                return
        except HTTPError as error:
            if error.code not in {409, 502, 503, 504}:
                raise RuntimeError(f"Case connector rejected with HTTP {error.code}") from None
        except (URLError, TimeoutError):
            pass
        time.sleep(2 ** min(attempt, 4))
    raise RuntimeError("Case connector did not become ready")


if __name__ == "__main__":
    main()
