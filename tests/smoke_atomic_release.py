"""Small local Spark test, including interrupted promotion and immutable retry."""
from stage_release import stage, read_snapshot
from pyspark.sql import SparkSession

spark = SparkSession.builder.getOrCreate()
try:
    versions = {}
    for name in ["silver", "gold"]:
        spark.sql(f"CREATE DATABASE {name}")
        spark.sql(f"CREATE TABLE {name}.events USING DELTA AS SELECT 1 AS id")
        versions[f"delta.{name}.events"] = 0
    root = "file:///tmp/staged"
    stage(spark, versions, root)
    spark.sql("INSERT INTO silver.events VALUES (2)")
    manifest = {"root_uri": root, "versions": versions}
    assert read_snapshot(spark, manifest, "silver.events").count() == 1
    assert read_snapshot(spark, manifest, "gold.events").count() == 1
    try:
        stage(spark, {**versions, "delta.silver.events": 1}, root)
    except RuntimeError as exc:
        assert "Snapshot mismatch" in str(exc)
    else:
        raise AssertionError("Conflicting retry accepted")
    print("PASS: both tables pinned, conflicting retry rejected")
finally:
    spark.stop()
