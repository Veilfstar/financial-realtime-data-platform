"""Compact small Delta files without expiring published time-travel versions."""
TABLES = ("silver.stg_authorizations", "silver.stg_app_events", "gold.fact_authorization",
          "gold.fact_transaction", "gold.label_transaction")


def compact(spark):
    for name in TABLES:
        if not spark.catalog.tableExists(name):
            print({"table": name, "status": "not_created"})
            continue
        detail = spark.sql(f"DESCRIBE DETAIL {name}").first()
        count = detail["numFiles"]
        if count < 16 or detail["sizeInBytes"] >= count * 32 * 1024**2:
            print({"table": name, "status": "skipped", "files": count})
            continue
        spark.sql(f"OPTIMIZE {name}").collect()
        after = spark.sql(f"DESCRIBE DETAIL {name}").first()
        print({"table": name, "before": count, "after": after["numFiles"]})


if __name__ == "__main__":
    from pyspark.sql import SparkSession
    session = SparkSession.builder.appName("compact_delta").getOrCreate()
    try:
        compact(session)
    finally:
        session.stop()
