from datetime import date
from clearing_ledger import apply
from pyspark.sql import SparkSession

spark = SparkSession.builder.getOrCreate()
try:
    spark.sql("CREATE DATABASE gold")
    for day in (1, 2, 1):
        apply(spark, date(2026, 1, day), "file:///tmp/clearing-test")
    result = spark.sql("""
        SELECT count(*), count(distinct event_id), sum(delta_vnd), count(distinct business_date)
        FROM gold.synthetic_clearing
    """).first()
    assert tuple(result) == (12, 12, 150000, 3), result
    print("PASS", result)
finally:
    spark.stop()
