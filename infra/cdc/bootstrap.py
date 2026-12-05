"""Provision the card publication and submit the Fineract contract-based connector."""

import argparse
import json
import re
import sys
import time
from dataclasses import replace
from http.client import RemoteDisconnected
from pathlib import Path
from urllib import error, request

import psycopg
from confluent_kafka.admin import AdminClient, NewTopic
from psycopg import sql

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "extensions" / "loan-analytics"))
sys.path.insert(0, str(ROOT / "infra"))

from controlplane.connectors import CdcSettings, build_connector_config
from controlplane.contract import load_contract
from controlplane.registry import SourceRecord
from make_env import read_env

PUBLICATION = "card_cdc"
REPLICATION_ROLE = "card_replication"


def provision(env, contract):
    with psycopg.connect(host="127.0.0.1", port=5433, dbname="core_banking",
                         user=env["CORE_DB_USER"], password=env["CORE_DB_PASSWORD"]) as conn:
        conn.execute("SELECT pg_advisory_xact_lock(77193625)")
        if conn.execute("SHOW wal_level").fetchone()[0] != "logical":
            raise RuntimeError("Restart the source Postgres service with wal_level=logical.")
        role = sql.Identifier(REPLICATION_ROLE)
        if not conn.execute("SELECT 1 FROM pg_roles WHERE rolname=%s", (REPLICATION_ROLE,)).fetchone():
            conn.execute(sql.SQL("CREATE ROLE {} LOGIN REPLICATION").format(role))
        conn.execute(sql.SQL("ALTER ROLE {} PASSWORD {}").format(role, sql.Literal(env["FBI_SRC_CARD_PASSWORD"])))
        conn.execute(sql.SQL("GRANT USAGE ON SCHEMA public TO {}").format(role))
        tables = []
        for table in contract.tables:
            physical = sql.Identifier(contract.source_schema, table.table_name)
            captured = sql.SQL(", ").join(sql.Identifier(c.name) for c in table.columns if not c.pii)
            conn.execute(sql.SQL("GRANT SELECT ({}) ON {} TO {}").format(captured, physical, role))
            tables.append(sql.SQL("{} ({})").format(physical, captured))
        if not conn.execute("SELECT 1 FROM pg_publication WHERE pubname=%s", (PUBLICATION,)).fetchone():
            conn.execute(sql.SQL("CREATE PUBLICATION {} FOR TABLE {}").format(
                sql.Identifier(PUBLICATION), sql.SQL(", ").join(tables)))


def connector_config(contract, generation=0):
    if generation:
        contract = replace(contract, topic_prefix=f"{contract.topic_prefix}.g{generation}")
    source = SourceRecord(source_id="card", tenant_id="card-demo", db_host="postgres", db_name="core_banking",
                          db_user=REPLICATION_ROLE, secret_ref="env:FBI_SRC_CARD_PASSWORD", labels={"sslmode": "disable"},
                          capture_generation=generation)
    source.validate()
    settings = CdcSettings(connect_clusters={"default": "http://card-connect:8083"},
                           kafka_bootstrap="kafka:19092", publication_mode="disabled",
                           publication_name=PUBLICATION, signal_topic=f"{contract.topic_prefix}.signals",
                           overrides={"provide.transaction.metadata": "true", "query.fetch.size": "2000",
                                      "transforms.route.regex": rf"^card\.{re.escape(contract.source_schema)}\.(.*)$",
                                      "topic.transaction": f"{contract.topic_prefix}.transaction" if generation else "card.transaction"})
    return source.connector_name, build_connector_config(source, contract, settings)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--connect-url", default="http://127.0.0.1:18084")
    parser.add_argument("--generation", type=int, default=0)
    options = parser.parse_args()
    if not 0 <= options.generation <= 9999:
        parser.error("generation must be between 0 and 9999")
    contract = load_contract(ROOT / "contracts" / "card_tables.json")
    env = read_env()
    provision(env, contract)
    if options.generation:
        prefix = f"{contract.topic_prefix}.g{options.generation}"
        admin = AdminClient({"bootstrap.servers": "127.0.0.1:9092"})
        existing = admin.list_topics(timeout=10).topics
        topics = {f"{prefix}.{table.table_name}": table.kafka_partitions for table in contract.tables}
        topics.update({f"{prefix}.{suffix}": 1 for suffix in ("heartbeats", "signals", "transaction")})
        pending = [NewTopic(topic, partitions, 1, config={"retention.ms": "-1"})
                   for topic, partitions in topics.items() if topic not in existing]
        if pending:
            for future in admin.create_topics(pending).values():
                future.result()
    name, config = connector_config(contract, options.generation)
    update = request.Request(f"{options.connect_url.rstrip('/')}/connectors/{name}/config",
                             data=json.dumps(config).encode(), method="PUT",
                             headers={"Content-Type": "application/json"})
    for attempt in range(5):
        try:
            with request.urlopen(update, timeout=30) as response:
                print(f"{name}: HTTP {response.status}")
                return
        except error.HTTPError as caught:
            if caught.code not in (409, 502, 503, 504):
                detail = json.load(caught).get("message", "").replace(env["FBI_SRC_CARD_PASSWORD"], "[redacted]")
                raise RuntimeError(f"Connect rejected {name}: HTTP {caught.code} {detail[:700]}") from None
        except (error.URLError, TimeoutError, RemoteDisconnected):
            pass
        time.sleep(2 ** attempt)
    raise RuntimeError(f"{name}: Connect did not accept the config after five attempts")


if __name__ == "__main__":
    main()
