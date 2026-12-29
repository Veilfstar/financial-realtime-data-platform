"""Run via spark-submit against a disposable PostgreSQL fixture only."""
from loan_snapshot import replicate
from pyspark.sql import SparkSession

spark = SparkSession.builder.getOrCreate()
try:
    spark.sql("CREATE DATABASE gold")
    for _ in range(2):
        replicate(spark, "file:///tmp/check-loan-delta")
        assert spark.table("gold.loan_snapshot").count() == 3
    assert spark.sql("DESCRIBE HISTORY gold.loan_snapshot").count() == 2
    print("PASS: two Delta commits, three mart rows, no duplicates")
finally:
    spark.stop()
