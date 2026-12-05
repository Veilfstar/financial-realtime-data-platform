"""Schedule Delta CDC ingestion and report the native connector and source state."""

import json
from datetime import datetime
from urllib.request import urlopen

from airflow import DAG
from airflow.decorators import task
from airflow.hooks.base import BaseHook
from airflow.models.param import Param
from openlineage.client.run import Dataset

from common import CORE_DB_ENV, DEFAULT_ARGS, RELEASE_TAG, spark_job
from physical_lineage import publish_upstreams

OPTIONS = {"start_date": datetime(2026, 10, 1), "catchup": False, "max_active_runs": 1,
           "default_args": {**DEFAULT_ARGS, "depends_on_past": False}, "tags": ["card", "cdc", RELEASE_TAG]}
TABLES = ("customers", "accounts", "cards", "merchants", "disputes")

with DAG("card_cdc_apply", schedule="*/10 * * * *", **OPTIONS) as apply_dag:
    spark_job("apply_card_cdc", "apply_cdc.py",
              env=CORE_DB_ENV,
              inlets=[Dataset("kafka", f"card.cdc.{table}") for table in TABLES],
              outlets=[Dataset("hive", "bronze.card_cdc_history"),
                       *(Dataset("hive", f"silver.{table}_cdc_state") for table in TABLES)])

with DAG("card_source_reconcile", schedule=None,
         params={"authority": Param("verify", enum=["verify", "cdc", "snapshot"], type="string"),
                 "generation": Param(-1, type="integer", minimum=-1, maximum=9999)},
         **OPTIONS) as source_dag:
    spark_job("compare_quiesced_source", "reconcile_card_cdc.py",
              ["--authority", "{{ params.authority }}", "--generation", "{{ params.generation }}"], env=CORE_DB_ENV)


with DAG("card_cdc_stage_generation", schedule=None, params={"generation": Param(1, type="integer", minimum=1,
                                                                                maximum=9999)},
         **OPTIONS) as stage_dag:
    spark_job("apply_shadow_generation", "apply_cdc.py", ["--generation", "{{ params.generation }}"], env=CORE_DB_ENV)

with DAG("card_cdc_reconcile", schedule="*/10 * * * *", **OPTIONS) as reconcile_dag:
    @task
    def connector_and_wal():
        import psycopg2

        postgres = BaseHook.get_connection("core_banking_db")
        with psycopg2.connect(host=postgres.host, port=postgres.port, dbname=postgres.schema,
                              user=postgres.login, password=postgres.password, connect_timeout=5) as connection:
            with connection.cursor() as cursor:
                cursor.execute("""
                    SELECT EXISTS (SELECT 1 FROM information_schema.columns
                    WHERE table_schema='card_platform' AND table_name='reference_authority'
                    AND column_name='capture_generation')
                """)
                generation = 0
                if cursor.fetchone()[0]:
                    cursor.execute("SELECT capture_generation FROM card_platform.reference_authority ORDER BY revision DESC LIMIT 1")
                    generation = cursor.fetchone()[0]
                cursor.execute("""
                    SELECT active, pg_wal_lsn_diff(pg_current_wal_lsn(), restart_lsn),
                           pg_wal_lsn_diff(pg_current_wal_lsn(), confirmed_flush_lsn)
                    FROM pg_replication_slots WHERE slot_name=%s
                """, (f"fbi_card_g{generation}",))
                slot = cursor.fetchone()
        connector = f"fbi-src-card-g{generation}"
        with urlopen(f"http://card-connect:8083/connectors/{connector}/status", timeout=15) as response:
            result = json.load(response)
        states = [result["connector"]["state"], *(entry["state"] for entry in result["tasks"])]
        if len(states) < 2 or any(state != "RUNNING" for state in states):
            raise RuntimeError(f"Connector/task status for {connector}: {states}")
        if not slot or not slot[0] or slot[1] is None:
            raise RuntimeError("Card replication slot is inactive or invalid")
        print({"retained_wal_bytes": int(slot[1]), "unconfirmed_wal_bytes": int(slot[2])})
        if slot[1] >= 1024 ** 3:
            raise RuntimeError("Card replication slot has retained at least 1 GiB of WAL")
        for table in TABLES:
            prefix = f"card.cdc.g{generation}" if generation else "card.cdc"
            publish_upstreams("kafka", f"{prefix}.{table}", [("postgres", f"core_banking.public.{table}")],
                              f"Debezium capture of the card source using slot fbi_card_g{generation}.")

    connector_and_wal()
