"""Deduplicate raw authorization and APP landings into Delta using replay-safe merges."""

from delta.tables import DeltaTable
from pyspark.sql import SparkSession, Window, functions as F

from build_silver import SILVER, unit_lookup

STREAMS = (
    ("raw_card_authorizations", "stg_authorizations", "auth_id", "auth_ts"),
    ("raw_app_events", "stg_app_events", "event_id", "event_ts"),
)


def merge_batch(batch, path, key):
    if batch.isEmpty():
        return
    keys = Window.partitionBy(key)
    order = keys.orderBy("received_ts", "kafka_partition", "kafka_offset")
    rows = (batch.withColumn("last_received_ts", F.max("received_ts").over(keys))
            .withColumn("_row_number", F.row_number().over(order))
            .where("_row_number = 1").drop("_row_number"))
    target = DeltaTable.forPath(batch.sparkSession, path)
    earlier = ("struct(s.received_ts, s.kafka_partition, s.kafka_offset) < "
               "struct(t.received_ts, t.kafka_partition, t.kafka_offset)")
    updates = {column: f"IF({earlier}, s.`{column}`, t.`{column}`)" for column in rows.columns if column != key}
    updates["last_received_ts"] = "greatest(t.last_received_ts, s.last_received_ts)"
    (target.alias("t").merge(rows.alias("s"), f"t.{key} = s.{key}")
     .whenMatchedUpdate(condition=f"{earlier} OR s.last_received_ts > t.last_received_ts", set=updates)
     .whenNotMatchedInsertAll().execute())


def build_stream(spark, raw, target, key, clock):
    table = f"bronze.{raw}"
    path = f"{SILVER}/{target}"
    if not spark.catalog.tableExists(table) or spark.table(table).isEmpty():
        raise RuntimeError(f"No committed events in {table}")
    stream = spark.readStream.table(table)
    invalid = (F.col(key).isNull() | (F.length(F.trim(key)) == 0) | F.col(clock).isNull()
               | F.col("received_ts").isNull() | F.col("kafka_offset").isNull() | F.col("kafka_partition").isNull())
    if key == "auth_id":
        units = unit_lookup(spark)
        stream = stream.join(F.broadcast(units), stream.geo_city == units.name, "left").drop("name")
        stream = stream.withColumnRenamed("unit", "geo_unit")
        invalid = (invalid | F.col("card_id").isNull() | F.col("merchant_id").isNull()
                   | F.col("amount_vnd").isNull() | (F.col("amount_vnd") <= 0)
                   | ~F.coalesce(F.col("channel").isin("pos", "atm", "ecom"), F.lit(False)))
    else:
        invalid = (invalid | F.col("event_type").isNull() | F.col("session_id").isNull()
                   | F.col("customer_id").isNull() | (F.coalesce(F.col("amount_vnd"), F.lit(0)) < 0))
    stream = stream.withColumn("business_date", F.to_date(clock))

    if not DeltaTable.isDeltaTable(spark, path):
        schema = stream.withColumn("last_received_ts", F.col("received_ts")).schema
        spark.createDataFrame([], schema).write.format("delta").mode("errorifexists").save(path)

    def apply(batch, batch_id):
        if not batch.where(invalid).isEmpty():
            raise ValueError(f"{table} batch {batch_id} has invalid events. Inspect the committed raw data.")
        merge_batch(batch, path, key)

    (stream.writeStream.foreachBatch(apply).option("checkpointLocation", f"{SILVER}/_checkpoints/{target}")
     .trigger(availableNow=True).start().awaitTermination())
    spark.sql(f"CREATE TABLE IF NOT EXISTS silver.{target} USING DELTA LOCATION '{path}'")
    version = DeltaTable.forPath(spark, path).history(1).first()["version"]
    print(f"silver.{target} Delta version {version}")


if __name__ == "__main__":
    spark = SparkSession.builder.appName("card_event_to_silver").getOrCreate()
    try:
        spark.sql(f"CREATE DATABASE IF NOT EXISTS silver LOCATION '{SILVER}'")
        for spec in STREAMS:
            build_stream(spark, *spec)
    finally:
        spark.stop()
