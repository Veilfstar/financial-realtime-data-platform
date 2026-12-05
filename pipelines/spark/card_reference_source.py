"""Coordinate reference-data authority and CDC writers through PostgreSQL."""

import os
from contextlib import contextmanager

REFERENCE_TABLES = ("accounts", "cards", "merchants", "disputes")
WRITER_LOCK = 77193626


@contextmanager
def reference_db(spark, locked=False):
    jdbc = spark._jvm.java.sql.DriverManager
    spark._jvm.java.lang.Class.forName("org.postgresql.Driver")
    connection = jdbc.getConnection(
        os.getenv("CORE_DB_URL", "jdbc:postgresql://postgres:5432/core_banking"),
        os.environ["CORE_DB_USER"], os.environ["CORE_DB_PASSWORD"],
    )
    statement = connection.createStatement()
    try:
        statement.execute("SET statement_timeout TO '15s'")
        if locked:
            rows = statement.executeQuery(f"SELECT pg_try_advisory_lock({WRITER_LOCK})")
            rows.next()
            if not rows.getBoolean(1):
                raise RuntimeError("Another CDC writer or authority transition is active")
        yield connection, statement
    finally:
        statement.close()
        connection.close()


def current_mode(statement):
    result = statement.executeQuery("SELECT to_regclass('card_platform.reference_authority')")
    result.next()
    present = result.getString(1) is not None
    result.close()
    if not present:
        return "snapshot"
    result = statement.executeQuery("SELECT mode FROM card_platform.reference_authority ORDER BY revision DESC LIMIT 1")
    mode = result.getString(1) if result.next() else "snapshot"
    result.close()
    return mode


def current_generation(statement):
    result = statement.executeQuery("""
        SELECT EXISTS (
            SELECT 1 FROM information_schema.columns WHERE table_schema='card_platform'
            AND table_name='reference_authority' AND column_name='capture_generation'
        )
    """)
    result.next()
    present = result.getBoolean(1)
    result.close()
    if not present:
        return 0
    result = statement.executeQuery("SELECT capture_generation FROM card_platform.reference_authority ORDER BY revision DESC LIMIT 1")
    generation = result.getInt(1) if result.next() else 0
    result.close()
    return generation


def generation_suffix(generation):
    return f"_g{generation}" if generation else ""


def reference(spark, table, mode):
    if mode == "cdc" and table in REFERENCE_TABLES:
        return spark.table(f"silver.{table}_cdc_current")
    return spark.table(f"bronze.raw_{table}")
