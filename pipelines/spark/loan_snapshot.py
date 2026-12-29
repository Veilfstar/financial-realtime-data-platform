"""Replicate three checked loan marts in one PostgreSQL snapshot and Delta commit."""
import os
from urllib.parse import unquote, urlsplit

MARTS = {"portfolio_health": "snapshot_date", "delinquency_par": "snapshot_date",
         "repayment_behavior": "reporting_date"}
TARGET = "gold.loan_snapshot"


def source_query():
    # One unpartitioned JDBC query gives all UNION branches the same MVCC snapshot.
    return " UNION ALL ".join(
        f"""SELECT '{name}' AS mart, {day}::date AS business_date,
        tenant_id::text AS tenant_id, source_id::text AS source_id, currency_code::text AS currency,
        office_id::text AS office_id, product_id::text AS product_id,
        dbt_loaded_at, row_to_json(m)::text AS payload FROM analytics.mart_{name} m"""
        for name, day in MARTS.items())


def replicate(spark, path="s3a://lakehouse/gold/loan_snapshot"):
    from pyspark.sql import functions as f
    from pyspark import StorageLevel

    db = urlsplit(os.environ["LOAN_READ_DSN"])
    if db.hostname != "loan-warehouse" or not db.password or not db.username:
        raise ValueError("Expected the configured loan warehouse reader")
    data = (spark.read.format("jdbc").option("url", f"jdbc:postgresql://loan-warehouse:{db.port or 5432}{db.path}")
            .option("user", unquote(db.username)).option("password", unquote(db.password))
            .option("driver", "org.postgresql.Driver").option("fetchsize", "2000")
            .option("query", source_query()).load().persist(StorageLevel.DISK_ONLY))
    try:
        summary = {r.mart: r.total for r in data.groupBy("mart").agg(f.count("*").alias("total")).collect()}
        if set(summary) != set(MARTS) or data.where(
                "business_date IS NULL OR tenant_id IS NULL OR source_id IS NULL OR currency IS NULL "
                "OR dbt_loaded_at IS NULL OR payload IS NULL").limit(1).count():
            raise ValueError("Incomplete loan snapshot")
        data.write.format("delta").mode("overwrite").partitionBy("mart").save(path)
        spark.sql(f"CREATE TABLE IF NOT EXISTS {TARGET} USING DELTA LOCATION '{path}'")
        print({"committed": summary})
    finally:
        data.unpersist()


if __name__ == "__main__":
    from pyspark.sql import SparkSession
    session = SparkSession.builder.appName("loan_snapshot").getOrCreate()
    try:
        replicate(session)
    finally:
        session.stop()
