"""Raw authorizations, exactly as received (duplicates and late events included), -> S3 landing zone.

  Kafka card_authorizations -> s3://lakehouse/landing/card_authorizations/auth_date=YYYY-MM-DD/  (JSON lines)

Nothing is cleaned here: the raw copy is what replays, audits and lineage go back to. Kafka partition and offset are
kept so any row can be traced to its message. pipelines/spark/ingest_bronze.py then loads the landing files into the Delta
table bronze.raw_card_authorizations.
ponytail: JSON, not Parquet. Flink's Parquet writer needs the Hadoop client jars on the classpath; JSON needs none,
and Spark converts it to Delta in the next step anyway.

A part file is closed at 64 MB or 30 seconds after opening and becomes visible on the next
checkpoint (10 s standalone, 60 s compact). Until then it is an unfinished S3 multipart upload, so a reader never sees a half-written file.

Usage (stream profile up):
  docker exec flink-jobmanager flink run -d -py /opt/flink/jobs/raw_landing.py --topic card_authorizations --live   # live
  docker exec flink-jobmanager flink run -py /opt/flink/jobs/raw_landing.py              # backfill: whole topic, then stops
  ... raw_landing.py --from-ms 1792430000000   # backfill: only messages appended since then (Kafka time), then stops
--live is unbounded and resumes from the group's committed offsets (the whole topic on the first start). Run a
backfill only while the live job is stopped: both would land the same messages.
"""
import argparse

from pyflink.table import EnvironmentSettings, TableEnvironment

AUTH_COLUMNS = (
    ("auth_id", "STRING"), ("card_id", "STRING"), ("merchant_id", "STRING"), ("amount_vnd", "BIGINT"),
    ("channel", "STRING"), ("terminal_id", "STRING"), ("device_id", "STRING"), ("geo_city", "STRING"),
    ("auth_ts", "STRING"), ("received_ts", "STRING"),
)
APP_COLUMNS = (
    ("event_id", "STRING"), ("session_id", "STRING"), ("customer_id", "STRING"), ("event_type", "STRING"),
    ("device_id", "STRING"), ("is_new_device", "BOOLEAN"), ("event_ts", "STRING"), ("amount_vnd", "BIGINT"),
    ("payee_id", "STRING"), ("transfer_type", "STRING"), ("auth_method", "STRING"), ("result", "STRING"),
    ("reason", "STRING"), ("received_ts", "STRING"),
)

def add_stream(t, statements, stream, args):
    app = stream == "app_events"
    topic = args.topic or stream
    if not topic or any(char not in "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789._-" for char in topic):
        raise ValueError("invalid Kafka topic")
    columns = APP_COLUMNS if app else AUTH_COLUMNS
    declarations = ", ".join(f"`{name}` {kind}" for name, kind in columns)
    fields = ", ".join(f"`{name}`" for name, _ in columns)
    clock, date = ("event_ts", "event_date") if app else ("auth_ts", "auth_date")
    required = ("event_id", "session_id", "event_type", "event_ts", "received_ts") if app else (
        "auth_id", "card_id", "merchant_id", "channel", "amount_vnd", "auth_ts", "received_ts")
    valid_shape = " AND ".join(f"`{field}` IS NOT NULL" for field in required)
    for timestamp in (clock, "received_ts"):
        valid_shape += f" AND TRY_CAST(REPLACE(SUBSTRING({timestamp}, 1, 23), 'T', ' ') AS TIMESTAMP(3)) IS NOT NULL"
    if not app:
        valid_shape += " AND amount_vnd > 0 AND channel IN ('pos', 'atm', 'ecom')"
    job_name = "raw_app_landing" if app else "raw_landing"
    if args.from_ms:
        start = f"'scan.startup.mode' = 'timestamp', 'scan.startup.timestamp-millis' = '{args.from_ms}'"
    elif args.live:   # no committed offsets yet (first start): from the earliest offset
        start = "'scan.startup.mode' = 'group-offsets', 'properties.auto.offset.reset' = 'earliest'"
    else:
        start = "'scan.startup.mode' = 'earliest-offset'"
    end = "" if args.live else ", 'scan.bounded.mode' = 'latest-offset'"
    src, sink = (f"src_{stream}", f"sink_{stream}") if args.compact else ("kafka_auth", "landing")
    t.execute_sql(f"""
        CREATE TABLE {src} (
            {declarations},
            kafka_partition INT METADATA FROM 'partition' VIRTUAL,
            kafka_offset BIGINT METADATA FROM 'offset' VIRTUAL
        ) WITH (
            'connector' = 'kafka', 'topic' = '{topic}',
            'properties.bootstrap.servers' = 'kafka:19092', 'properties.group.id' = '{job_name}',
            {start}{end},
            'format' = 'json',
            'json.ignore-parse-errors' = 'true'
        )""")
    t.execute_sql(f"""
        CREATE TABLE {sink} (
            {declarations}, kafka_partition INT, kafka_offset BIGINT, {date} STRING
        ) PARTITIONED BY ({date}) WITH (
            'connector' = 'filesystem', 'path' = 's3://lakehouse/landing/{stream}',
            'format' = 'json', 'sink.rolling-policy.file-size' = '64MB',
            'sink.rolling-policy.rollover-interval' = '30 s', 'sink.rolling-policy.check-interval' = '5 s'
        )""")
    statements.add_insert_sql(f"""
        INSERT INTO {sink}
        SELECT {fields}, kafka_partition, kafka_offset, SUBSTRING({clock}, 1, 10)
        FROM {src} WHERE {valid_shape}""")


if __name__ == "__main__":
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--topic", help="override the selected stream's Kafka topic")
    ap.add_argument("--stream", choices=["card_authorizations", "app_events"], default="card_authorizations")
    ap.add_argument("--live", action="store_true", help="unbounded, resume from the group's committed offsets")
    ap.add_argument("--from-ms", type=int, help="start at this Kafka timestamp (epoch ms) instead of the earliest offset")
    ap.add_argument("--release", default="", help="code version, added to the job name (pipelines/flink/Jenkinsfile)")
    ap.add_argument("--compact", action="store_true")
    args = ap.parse_args()
    if args.compact and (not args.live or args.topic or args.from_ms is not None):
        ap.error("compact mode requires live group offsets without overrides")
    job_name = "platform_landing" if args.compact else ("raw_app_landing" if args.stream == "app_events" else "raw_landing")
    t = TableEnvironment.create(EnvironmentSettings.in_streaming_mode())
    t.get_config().set("execution.checkpointing.interval", "60 s" if args.compact else "10 s")   # files and Kafka offsets are committed on checkpoints
    t.get_config().set("parallelism.default", "1")
    if args.live:   # a backfill keeps Flink's default name, so the Jenkinsfile never upgrades it
        t.get_config().set("pipeline.name", f"{job_name} {args.release}".strip())
    statements = t.create_statement_set()
    if args.compact:
        from cdc_landing import add_cdc
        for stream in ("card_authorizations", "app_events"):
            add_stream(t, statements, stream, args)
        for mode in ("card", "risk", "cases"):
            add_cdc(t, statements, mode)
    else:
        add_stream(t, statements, args.stream, args)
    job = statements.execute()
    if not args.live:   # a live job never ends: `flink run -d` returns once it is submitted
        job.wait()
