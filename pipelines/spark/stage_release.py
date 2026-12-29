"""Write private, immutable Delta copies of pinned DP2 inputs before promotion."""
import json
import re
import sys


def stage(spark, versions, root):
    from delta.tables import DeltaTable

    if not versions or not all(re.fullmatch(r"delta\.(silver|gold)\.[a-z][a-z0-9_]*", name)
                               and type(version) is int and version >= 0 for name, version in versions.items()):
        raise ValueError("Invalid release manifest")
    for name, version in sorted(versions.items()):
        table = name.removeprefix("delta.")
        source = spark.sql(f"SELECT * FROM {table} VERSION AS OF {version}")
        path = f"{root}/{table.replace('.', '/')}"
        if not DeltaTable.isDeltaTable(spark, path):
            source.write.format("delta").mode("errorifexists").save(path)
        saved = spark.read.format("delta").option("versionAsOf", 0).load(path)
        if (saved.dtypes != source.dtypes or not saved.exceptAll(source).isEmpty()
                or not source.exceptAll(saved).isEmpty()):
            raise RuntimeError(f"Snapshot mismatch for {name} at {version}")
        print({"staged": name, "version": version})


def read_snapshot(spark, manifest, table):
    if not re.fullmatch(r"(silver|gold)\.[a-z][a-z0-9_]*", table) or "delta." + table not in manifest["versions"]:
        raise ValueError("Table outside this release")
    return spark.read.format("delta").option("versionAsOf", 0).load(
        manifest["root_uri"] + "/" + table.replace(".", "/"))


if __name__ == "__main__":
    from pyspark.sql import SparkSession
    token, raw = sys.argv[1:]
    if not re.fullmatch("[0-9a-f]{64}", token):
        raise ValueError("Invalid snapshot identifier")
    session = SparkSession.builder.appName("stage_dp2_release").getOrCreate()
    try:
        stage(session, json.loads(raw), "s3a://lakehouse/_releases/" + token)
    finally:
        session.stop()
