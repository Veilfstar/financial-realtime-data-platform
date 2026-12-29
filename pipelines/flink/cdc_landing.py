"""Land card Debezium envelopes with Kafka coordinates for incremental Delta ingestion."""

import argparse

from pyflink.table import EnvironmentSettings, TableEnvironment


def add_cdc(table, statements, mode, compact=True):
    if mode == "risk":
        name, path, pattern = "risk_event_landing", "risk_events", "warehouse[.]risk_(decision|alert)[.]v1"
    elif mode == "cases":
        name, path, pattern = "case_event_landing", "case_events", "risk_case[.]cdc[.]case_event"
    else:
        name, path = "card_cdc_landing", "card_cdc"
        pattern = "card[.]cdc[.](g[1-9][0-9]*[.])?(customers|accounts|cards|merchants|disputes)"
    suffix = f"_{path}" if compact else ""
    table.execute_sql(f"""
        CREATE TABLE cdc_source{suffix} (
            envelope STRING,
            topic STRING METADATA FROM 'topic' VIRTUAL,
            kafka_partition INT METADATA FROM 'partition' VIRTUAL,
            kafka_offset BIGINT METADATA FROM 'offset' VIRTUAL
        ) WITH (
            'connector' = 'kafka',
            'topic-pattern' = '{pattern}',
            'properties.bootstrap.servers' = 'kafka:19092',
            'properties.group.id' = '{name}',
            'scan.startup.mode' = 'group-offsets',
            'properties.auto.offset.reset' = 'earliest',
            'format' = 'raw'
        )
    """)
    table.execute_sql(f"""
        CREATE TABLE cdc_files{suffix} (
            envelope STRING, kafka_partition INT, kafka_offset BIGINT, topic STRING
        ) PARTITIONED BY (topic) WITH (
            'connector' = 'filesystem',
            'path' = 's3://lakehouse/landing/{path}',
            'format' = 'json',
            'sink.rolling-policy.rollover-interval' = '30 s',
            'sink.rolling-policy.check-interval' = '5 s'
        )
    """)
    statements.add_insert_sql(f"INSERT INTO cdc_files{suffix} SELECT envelope, kafka_partition, kafka_offset, topic FROM cdc_source{suffix}")
    return name


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    modes = parser.add_mutually_exclusive_group()
    modes.add_argument("--risk", action="store_true", help="land standardized risk events")
    modes.add_argument("--cases", action="store_true", help="land case feedback CDC")
    args = parser.parse_args()
    table = TableEnvironment.create(EnvironmentSettings.in_streaming_mode())
    config = table.get_config()
    config.set("execution.checkpointing.interval", "10 s")
    config.set("parallelism.default", "1")
    statements = table.create_statement_set()
    name = add_cdc(table, statements, "risk" if args.risk else "cases" if args.cases else "card", compact=False)
    config.set("pipeline.name", name)
    statements.execute()


if __name__ == "__main__":
    main()
