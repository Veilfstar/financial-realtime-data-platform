"""Merge synthetic case-review events into a separate append-only Delta fact."""

from delta.tables import DeltaTable
from pyspark.sql import SparkSession, functions as F


ROOT = "s3a://lakehouse"
CASE_EVENTS = (
    "op STRING, after STRUCT<event_id:STRING,case_id:STRING,alert_id:STRING,revision:INT,"
    "state:STRING,reason_code:STRING,provenance:STRING,event_time:STRING>"
)


def apply_batch(batch, _):
    if batch.isEmpty():
        return
    spark = batch.sparkSession
    facts = (batch.select(F.from_json("envelope", CASE_EVENTS).alias("record"), "kafka_partition", "kafka_offset")
             .select("record.after.*", F.col("record.op").alias("change_type"), "kafka_partition", "kafka_offset")
             .withColumn("event_time", F.to_timestamp("event_time")))
    invalid = (F.col("event_id").isNull() | F.col("case_id").isNull() | F.col("alert_id").isNull()
               | F.col("revision").isNull() | F.col("event_time").isNull()
               | ~F.col("provenance").eqNullSafe(F.lit("synthetic_case_review"))
               | ~F.coalesce(F.col("change_type").isin("c", "r"), F.lit(False)))
    if not facts.where(invalid).isEmpty():
        raise RuntimeError("Invalid case CDC event. Inspect its retained raw envelope.")
    facts = facts.drop("change_type").dropDuplicates(["event_id"])
    target = f"{ROOT}/gold/fact_case_feedback_event"
    if not DeltaTable.isDeltaTable(spark, target):
        spark.createDataFrame([], facts.schema).write.format("delta").save(target)
    (DeltaTable.forPath(spark, target).alias("old").merge(facts.alias("latest"), "old.event_id=latest.event_id")
     .whenNotMatchedInsertAll().execute())
    spark.sql(f"CREATE TABLE IF NOT EXISTS gold.fact_case_feedback_event USING DELTA LOCATION '{target}'")


def main():
    spark = SparkSession.builder.appName("synthetic_case_feedback").getOrCreate()
    try:
        spark.conf.set("spark.sql.session.timeZone", "UTC")
        source = spark.readStream.schema("envelope STRING, kafka_partition INT, kafka_offset LONG, topic STRING").json(
            f"{ROOT}/landing/case_events")
        (source.writeStream.foreachBatch(apply_batch).trigger(availableNow=True)
         .option("checkpointLocation", f"{ROOT}/_checkpoints/case-feedback").start().awaitTermination())
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
