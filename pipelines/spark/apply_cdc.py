"""Apply a captured card generation to isolated Delta state and retain tombstones."""

import argparse
import json
from pathlib import Path

from delta.tables import DeltaTable
from pyspark.sql import SparkSession, Window, functions as F
from card_reference_source import current_generation, generation_suffix, reference_db

ROOT = "s3a://lakehouse"
CDC_LANDING = f"{ROOT}/landing/card_cdc"
CONTRACT_FILE = Path("/opt/financial-contracts/card_tables.json")
TYPES = {"text": "STRING", "timestamp": "BIGINT", "date": "INT", "int": "INT", "bigint": "BIGINT", "boolean": "BOOLEAN"}


def assert_valid(rows, condition, reason):
    if not rows.where(condition).isEmpty():
        raise ValueError(reason)


def quarantine(invalid, table, generation):
    location = f"{ROOT}/bronze/card_cdc_quarantine"
    spark = invalid.sparkSession
    records = invalid.select(
        F.sha2(F.concat_ws("|", "topic", "kafka_partition", "kafka_offset", F.sha2("envelope", 256)), 256).alias("reject_id"),
        "topic", "kafka_partition", "kafka_offset",
        F.lit(table).alias("source_table"), F.lit(generation).alias("capture_generation"),
        F.lit("INVALID_CDC_ENVELOPE").alias("error_code"), F.current_timestamp().alias("first_seen_at"),
    ).dropDuplicates(["reject_id"])
    if not DeltaTable.isDeltaTable(spark, location):
        spark.createDataFrame([], records.schema).write.format("delta").save(location)
    (DeltaTable.forPath(spark, location).alias("target").merge(records.alias("reject"), "target.reject_id = reject.reject_id")
     .whenNotMatchedInsertAll().execute())
    spark.sql(f"CREATE TABLE IF NOT EXISTS bronze.card_cdc_quarantine USING DELTA LOCATION '{location}'")


def drain_landing(spark):
    history = f"{ROOT}/bronze/card_cdc_history"
    raw = (spark.readStream.schema("envelope STRING, kafka_partition INT, kafka_offset LONG, topic STRING")
           .json(CDC_LANDING))
    (raw.writeStream.format("delta").partitionBy("topic")
     .option("checkpointLocation", f"{ROOT}/_checkpoints/card-cdc-history")
     .trigger(availableNow=True).start(history).awaitTermination())
    spark.sql(f"CREATE TABLE IF NOT EXISTS bronze.card_cdc_history USING DELTA LOCATION '{history}'")
    return history


def normalize(batch, spec, generation=0):
    keys = spec["primary_key"]
    keys = [keys] if isinstance(keys, str) else keys
    columns = [col for col in spec["columns"] if not col.get("pii")]
    row_schema = ", ".join(f"{col['name']} {TYPES[col['type']]}" for col in columns)
    schema = (f"op STRING, before STRUCT<{row_schema}>, after STRUCT<{row_schema}>, "
              "source STRUCT<table:STRING, lsn:BIGINT, txId:BIGINT>, transaction STRUCT<total_order:BIGINT>")
    batch = (batch.withColumn("_event", F.from_json("envelope", schema))
             .withColumn("is_deleted", F.col("_event.op") == "d")
             .withColumn("_row", F.when(F.col("is_deleted"), F.col("_event.before")).otherwise(F.col("_event.after"))))
    fields = []
    for col in columns:
        name, kind = col["name"], col["type"]
        field = F.col(f"_row.{name}")
        if kind == "timestamp":
            field = F.timestamp_micros(field).cast("timestamp_ntz")
        elif kind == "date":
            field = F.date_from_unix_date(field)
        fields.append(field.alias(name))
    result = batch.select(
        *fields, "is_deleted", "kafka_partition", "kafka_offset", "envelope", "topic",
        F.col("_event.op").alias("op"), F.col("_event.source.table").alias("source_table"),
        F.col("_event.source.lsn").alias("source_lsn"), F.col("_event.source.txId").alias("source_txid"),
        F.coalesce(F.col("_event.transaction.total_order"), F.lit(0)).alias("source_order"),
        F.when(F.col("_event.op") == "r", F.lit(0)).otherwise(F.lit(1)).alias("is_change"),
        F.lit(generation).alias("capture_generation"),
    )
    invalid = (~F.coalesce(F.col("op").isin("r", "c", "u", "d"), F.lit(False))
               | ~F.col("source_table").eqNullSafe(F.lit(spec["table_name"]))
               | F.col("kafka_partition").isNull() | F.col("kafka_offset").isNull()
               | ((F.col("is_change") == 1) & (F.col("source_lsn").isNull() | (F.col("source_order") <= 0))))
    for key in keys:
        invalid |= F.col(key).isNull()
    for col in columns:
        if not col.get("nullable", True):
            invalid |= (~F.col("is_deleted")) & F.col(col["name"]).isNull()
    rejected = result.where(invalid)
    if not rejected.isEmpty():
        quarantine(rejected, spec["table_name"], generation)
        raise ValueError(f"Invalid CDC envelope in {spec['table_name']}. See bronze.card_cdc_quarantine for source coordinates.")
    return result.drop("op", "source_table", "envelope", "topic"), keys


def merge_changes(rows, path, keys):
    spark = rows.sparkSession
    if not DeltaTable.isDeltaTable(spark, path):
        spark.createDataFrame([], rows.schema).write.format("delta").mode("errorifexists").save(path)
    target = DeltaTable.forPath(spark, path)
    assert_valid(rows.groupBy(*keys).agg(F.countDistinct("kafka_partition").alias("partitions")),
                 F.col("partitions") > 1, "A CDC key moved Kafka partitions")
    joined = rows.alias("s").join(target.toDF().alias("t"), keys)
    assert_valid(joined, F.col("s.kafka_partition") != F.col("t.kafka_partition"), "A CDC key moved Kafka partitions")
    columns = ("capture_generation", "is_change", "source_lsn", "source_order", "kafka_offset")
    window = Window.partitionBy(*keys).orderBy(*(F.col(name).desc_nulls_last() for name in columns))
    latest = rows.withColumn("_rank", F.row_number().over(window)).where("_rank = 1").drop("_rank")
    def sequence(alias):
        return "struct(" + ", ".join(f"coalesce({alias}.{name}, -1)" for name in columns) + ")"
    matches = " AND ".join(f"s.`{key}` = t.`{key}`" for key in keys)
    (target.alias("t").merge(latest.alias("s"), matches)
     .whenMatchedUpdateAll(condition=f"{sequence('s')} > {sequence('t')}")
     .whenNotMatchedInsertAll().execute())


def apply_table(spark, history, topic, spec, generation):
    table = spec["table_name"]
    suffix = generation_suffix(generation)
    path = f"{ROOT}/silver/{table}_cdc_state{suffix}"
    raw = spark.readStream.format("delta").load(history).where(F.col("topic") == f"{topic}.{table}")

    def apply(batch, _batch_id):
        if not batch.isEmpty():
            rows, keys = normalize(batch, spec, generation)
            merge_changes(rows, path, keys)

    (raw.writeStream.foreachBatch(apply).option("checkpointLocation", f"{ROOT}/_checkpoints/card-cdc-{table}{suffix}")
     .trigger(availableNow=True).start().awaitTermination())
    if DeltaTable.isDeltaTable(spark, path):
        spark.sql(f"CREATE TABLE IF NOT EXISTS silver.{table}_cdc_state{suffix} USING DELTA LOCATION '{path}'")
        columns = ", ".join(c["name"] for c in spec["columns"] if not c.get("pii"))
        if generation:
            spark.sql(f"CREATE OR REPLACE VIEW silver.{table}_cdc_current{suffix} "
                      f"AS SELECT {columns} FROM silver.{table}_cdc_state{suffix} WHERE NOT is_deleted")
        else:
            spark.sql(f"CREATE VIEW IF NOT EXISTS silver.{table}_cdc_current "
                      f"AS SELECT {columns} FROM silver.{table}_cdc_state WHERE NOT is_deleted")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--generation", type=int)
    args = parser.parse_args()
    if args.generation is not None and not 0 <= args.generation <= 9999:
        parser.error("generation must be between 0 and 9999")
    contract = json.loads(CONTRACT_FILE.read_text(encoding="utf-8"))
    spark = SparkSession.builder.appName("card_cdc_apply").getOrCreate()
    try:
        spark.conf.set("spark.sql.session.timeZone", "UTC")
        for layer in ("bronze", "silver"):
            spark.sql(f"CREATE DATABASE IF NOT EXISTS {layer} LOCATION '{ROOT}/{layer}'")
        with reference_db(spark, locked=True) as (_, statement):
            generation = current_generation(statement) if args.generation is None else args.generation
            topic = contract["topic_prefix"] + (f".g{generation}" if generation else "")
            history = drain_landing(spark)
            for spec in contract["tables"]:
                apply_table(spark, history, topic, spec, generation)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
