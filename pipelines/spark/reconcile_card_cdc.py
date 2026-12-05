"""Compare current CDC business rows with a quiesced card source."""

import argparse
import json
import os
from pathlib import Path

from pyspark.sql import SparkSession
from card_reference_source import current_generation, current_mode, generation_suffix, reference_db

CONTRACT = Path("/opt/financial-contracts/card_tables.json")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--authority", choices=("verify", "cdc", "snapshot"), default="verify")
    parser.add_argument("--generation", type=int)
    args = parser.parse_args()
    if args.generation == -1:
        args.generation = None
    if args.generation is not None and not 0 <= args.generation <= 9999:
        parser.error("generation must be between 0 and 9999")
    if args.authority == "snapshot" and args.generation is not None:
        parser.error("snapshot rollback retains the last selected capture generation")
    authority = args.authority
    spark = SparkSession.builder.appName("card_source_reconcile").getOrCreate()
    try:
        with reference_db(spark, locked=True) as (connection, statement):
            connection.setAutoCommit(False)
            statement.execute("LOCK TABLE public.customers, public.accounts, public.cards, "
                              "public.merchants, public.disputes IN SHARE MODE")
            active_generation = current_generation(statement)
            generation = active_generation if args.generation is None else args.generation
            counts = compare(spark, generation) if authority != "snapshot" else {}
            if authority == "cdc":
                if not slot_active(statement, generation):
                    raise RuntimeError("The expected card CDC replication slot is inactive")
                if generation != active_generation:
                    if current_mode(statement) != "snapshot" or slot_active(statement, active_generation):
                        raise RuntimeError("Before promoting a generation, select snapshot authority and stop the old slot")
                    switch_views(spark, generation)
            if authority != "verify":
                statement.execute("CREATE SCHEMA IF NOT EXISTS card_platform")
                statement.execute("""
                    CREATE TABLE IF NOT EXISTS card_platform.reference_authority(
                        revision BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
                        mode TEXT NOT NULL CHECK (mode IN ('cdc', 'snapshot')),
                        committed_at TIMESTAMPTZ NOT NULL DEFAULT now(),
                        source_wal PG_LSN NOT NULL DEFAULT pg_current_wal_lsn(),
                        evidence JSONB NOT NULL
                    )
                """)
                statement.execute("""
                    ALTER TABLE card_platform.reference_authority
                    ADD COLUMN IF NOT EXISTS capture_generation integer NOT NULL DEFAULT 0
                """)
                write = connection.prepareStatement(
                    "INSERT INTO card_platform.reference_authority(mode,evidence,capture_generation) "
                    "VALUES (?, CAST(? AS jsonb), ?)"
                )
                write.setString(1, authority)
                write.setString(2, json.dumps(counts, sort_keys=True))
                write.setInt(3, generation)
                write.executeUpdate()
                write.close()
                print(f"Reference authority switched to {authority}")
            connection.commit()
    finally:
        spark.stop()


def slot_active(statement, generation):
    state = statement.executeQuery(f"SELECT active FROM pg_replication_slots WHERE slot_name='fbi_card_g{generation}'")
    active = state.next() and state.getBoolean(1)
    state.close()
    return active


def switch_views(spark, generation):
    suffix = generation_suffix(generation)
    for spec in json.loads(CONTRACT.read_text(encoding="utf-8"))["tables"]:
        table = spec["table_name"]
        columns = ", ".join(col["name"] for col in spec["columns"] if not col.get("pii"))
        spark.sql(f"CREATE OR REPLACE VIEW silver.{table}_cdc_current "
                  f"AS SELECT {columns} FROM silver.{table}_cdc_state{suffix} WHERE NOT is_deleted")


def compare(spark, generation=0):
    counts = {}
    suffix = generation_suffix(generation)
    for spec in json.loads(CONTRACT.read_text(encoding="utf-8"))["tables"]:
        table = spec["table_name"]
        columns = ", ".join(col["name"] for col in spec["columns"] if not col.get("pii"))
        source = (spark.read.format("jdbc").options(
            url=os.environ.get("CORE_DB_URL", "jdbc:postgresql://postgres:5432/core_banking"),
            dbtable=f"(SELECT {columns} FROM public.{table}) as source_rows",
            user=os.environ["CORE_DB_USER"], password=os.environ["CORE_DB_PASSWORD"],
            driver="org.postgresql.Driver", preferTimestampNTZ="true",
        ).load().cache())
        target = spark.sql(f"SELECT {columns} FROM silver.{table}_cdc_state{suffix} WHERE NOT is_deleted").cache()
        missing, extra = source.exceptAll(target).count(), target.exceptAll(source).count()
        version = spark.sql(f"DESCRIBE HISTORY silver.{table}_cdc_state{suffix} LIMIT 1").first()["version"]
        counts[table] = {"delta_version": version, "source_count": source.count(), "target_count": target.count(),
                         "source_only_or_changed": missing, "target_only_or_changed": extra}
        print(json.dumps({"table": table, **counts[table]}))
        source.unpersist()
        target.unpersist()
        if missing or extra:
            raise RuntimeError(f"CDC mismatch in {table}; pause source writes and wait for the capture to converge")
    return counts


if __name__ == "__main__":
    main()
