"""Land standardized risk attempts and alerts as merge-by-ID Delta facts."""

import argparse
import re

from delta.tables import DeltaTable
from pyspark.sql import SparkSession, Window, functions as F

ROOT = "s3a://lakehouse"
LANDING = f"{ROOT}/landing/risk_events"
RAW_SCHEMA = "envelope STRING, kafka_partition INT, kafka_offset LONG, topic STRING"
COMMON = ("event_id STRING, event_ts STRING, ingest_ts STRING, business_date DATE, source_system STRING, "
          "source_partition INT, source_offset BIGINT, trace_id STRING, schema_version INT, auth_id STRING, "
          "rule_version STRING, row_sequence BIGINT")
TABLES = (
    ("warehouse.risk_decision.v1", "fact_risk_decision",
     "decision_id STRING, card_id STRING, decision STRING, score DOUBLE, model_version STRING, "
     "strategy_version STRING, fallback BOOLEAN"),
    ("warehouse.risk_alert.v1", "fact_fraud_alert",
     "alert_id STRING, session_id STRING, rule_id STRING, pattern STRING, amount_vnd BIGINT, reason_code STRING"),
)


def update_fact(raw, topic, name, schema):
    spark = raw.sparkSession
    path = f"{ROOT}/gold/{name}"
    stream = (raw.where(F.col("topic") == topic)
              .select(F.from_json("envelope", f"{COMMON}, {schema}").alias("data"))
              .select("data.*")
              .withColumn("event_ts", F.to_timestamp_ntz("event_ts")))
    if not DeltaTable.isDeltaTable(spark, path):
        spark.createDataFrame([], stream.schema).write.format("delta").save(path)

    def merge(batch, batch_id):
        if batch.isEmpty():
            return
        if not batch.where("event_id is null or event_ts is null or business_date is null or schema_version != 1").isEmpty():
            raise ValueError(f"{topic} batch {batch_id} violated the v1 contract")
        window = Window.partitionBy("event_id").orderBy(F.desc("row_sequence"), "source_partition", "source_offset")
        rows = batch.withColumn("_rank", F.row_number().over(window)).where("_rank = 1").drop("_rank")
        (DeltaTable.forPath(batch.sparkSession, path).alias("t").merge(rows.alias("s"), "s.event_id = t.event_id")
         .whenNotMatchedInsertAll().execute())

    if stream.isStreaming:
        (stream.writeStream.foreachBatch(merge).option("checkpointLocation", f"{ROOT}/_checkpoints/{name}")
         .trigger(availableNow=True).start().awaitTermination())
    else:
        merge(stream, "explicit file replay")
    spark.sql(f"CREATE TABLE IF NOT EXISTS gold.{name} USING DELTA LOCATION '{path}'")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--replay-alert-file", help="Replay one finalized Flink risk alert file by its part filename")
    args = parser.parse_args()
    if args.replay_alert_file and not re.fullmatch(r"part-[a-f0-9-]+-[0-9]+-[0-9]+", args.replay_alert_file):
        parser.error("Expected a finalized Flink part filename")
    spark = SparkSession.builder.appName("card_risk_to_gold").getOrCreate()
    try:
        spark.sql(f"CREATE DATABASE IF NOT EXISTS gold LOCATION '{ROOT}/gold'")
        if args.replay_alert_file:
            table = TABLES[1]
            topic = table[0]
            raw_events = (spark.read.schema(RAW_SCHEMA)
                          .json(f"{LANDING}/topic={topic}/{args.replay_alert_file}")
                          .withColumn("topic", F.lit(topic)))
            update_fact(raw_events, *table)
        else:
            raw_events = spark.readStream.schema(RAW_SCHEMA).json(LANDING)
            for table in TABLES:
                update_fact(raw_events, *table)
    finally:
        spark.stop()
