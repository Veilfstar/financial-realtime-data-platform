"""Create the Doris serving schema and idempotent Kafka load jobs."""

import argparse
import json
import os
import sys
from pathlib import Path

import pymysql

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from make_env import read_env

LOADS = {
    "auth": "dwd_card_auth_detail",
    "app": "dwd_app_event_detail",
    "risk_decision": "dwd_risk_decision_detail",
    "risk_alert": "dwd_fraud_alert_detail",
    "card_risk_5min": "dws_card_risk_5min_stream",
}


def configure(connection, reader_password, only=None):
    with connection.cursor() as cursor:
        schema = Path(__file__).with_name("schema.sql").read_text(encoding="utf-8")
        for statement in filter(str.strip, schema.split(";")):
            cursor.execute(statement)
        cursor.execute("CREATE USER IF NOT EXISTS 'financial_reader' IDENTIFIED BY %s", (reader_password,))
        cursor.execute("GRANT SELECT_PRIV ON internal.financial_rt.* TO 'financial_reader'")
        cursor.execute("SHOW ROUTINE LOAD")
        existing_jobs = {row["Name"]: row for row in cursor.fetchall()}
        for kind, table in LOADS.items():
            if only is not None and kind != only:
                continue
            name = f"load_{kind}_v1"
            existing = existing_jobs.get(name)
            if existing:
                if existing["State"] not in {"RUNNING", "NEED_SCHEDULE"}:
                    raise RuntimeError(f"{name} is {existing['State']}; inspect the existing load before resuming it")
                continue
            cursor.execute(f"SHOW COLUMNS FROM {table}")
            fields = [row["Field"] for row in cursor.fetchall()]
            paths = json.dumps([f"$.{column}" for column in fields], separators=(",", ":")).replace('"', r'\"')
            cursor.execute(f'''
                CREATE ROUTINE LOAD {name} ON {table}
                COLUMNS({",".join(fields)})
                PROPERTIES ("format"="json", "jsonpaths"="{paths}", "strict_mode"="true",
                            "max_error_number"="0", "desired_concurrent_number"="1",
                            "max_batch_interval"="5", "timezone"="UTC")
                FROM KAFKA ("kafka_broker_list"="kafka:19092", "kafka_topic"="warehouse.{kind}.v1",
                            "property.kafka_default_offsets"="OFFSET_BEGINNING")
            ''')
            print(f"Created {name}")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=19030)
    parser.add_argument("--load", choices=LOADS, help="configure only this Routine Load job")
    options = parser.parse_args()
    with pymysql.connect(host=options.host, port=options.port, user=os.getenv("DORIS_ADMIN_USER", "root"),
                         password=os.getenv("DORIS_ADMIN_PASSWORD", ""), autocommit=True,
                         cursorclass=pymysql.cursors.DictCursor, connect_timeout=10) as connection:
        configure(connection, read_env()["DORIS_READER_PASSWORD"], options.load)


if __name__ == "__main__":
    main()
