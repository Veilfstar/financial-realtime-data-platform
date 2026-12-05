"""Publish validated warehouse records and coordinate-only rejects from live card topics."""

import hashlib
import json
from datetime import datetime, timezone

STREAMS = {
    "card_authorizations": ("auth", "auth_id", "auth_ts",
                            ("card_id", "merchant_id", "channel", "amount_vnd", "received_ts", "geo_city")),
    "app_events": ("app", "event_id", "event_ts",
                   ("session_id", "event_type", "amount_vnd", "received_ts", "transfer_type", "result")),
    "fraud_predictions": ("risk_decision", "decision_id", "decision_ts",
                          ("auth_id", "card_id", "decision", "score", "model_version", "strategy_version", "fallback",
                           "rule_version", "matched_rule_ids", "decision_reason", "rule_input_as_of")),
    "ato_alerts_cep": ("risk_alert", "alert_id", "last_ts", ("session_id", "pattern", "amount_vnd", "first_ts")),
}


def clock(value):
    ts = datetime.fromisoformat(value)
    return ts.replace(tzinfo=timezone.utc) if ts.tzinfo is None else ts.astimezone(timezone.utc)


def normalize(topic, raw, partition, offset):
    kind, key, time_field, projected = STREAMS[topic]
    metadata = {"schema_version": 1, "source_system": "card_demo", "source_topic": topic,
                "source_partition": partition, "source_offset": offset}
    trace = f"{topic}:{partition}:{offset}"
    ingested = datetime.now(timezone.utc)
    try:
        row = json.loads(raw)
        if not isinstance(row, dict):
            raise ValueError("expected object")
        event = clock(row[time_field])
        identifier = row.get(key)
        if kind == "risk_alert":
            identity = "|".join(str(row[field]) for field in ("session_id", "pattern", "first_ts", "last_ts"))
            identifier = hashlib.sha256(identity.encode()).hexdigest()
        if not isinstance(identifier, str) or not identifier.strip() or len(identifier) > 64:
            raise ValueError("invalid identifier")
        payload = {name: row.get(name) for name in projected}
        if kind in ("auth", "app"):
            received = clock(row["received_ts"])
            payload["received_ts"] = received.strftime("%Y-%m-%d %H:%M:%S.%f")[:-3]
            sequence = -int(received.timestamp() * 1000)
        else:
            sequence = int(event.timestamp() * 1000)
        if kind == "auth" and (not payload["card_id"] or not payload["merchant_id"]
                               or payload["channel"] not in {"pos", "atm", "ecom"}
                               or type(payload["amount_vnd"]) is not int or payload["amount_vnd"] <= 0):
            raise ValueError("invalid authorization")
        if kind == "app" and (not payload["session_id"] or not payload["event_type"]):
            raise ValueError("invalid application event")
        if kind == "risk_decision" and (not payload["auth_id"]
                                        or payload["decision"] not in {"approve", "step_up", "decline"}
                                        or not payload["strategy_version"]):
            raise ValueError("invalid decision")
        result = {**metadata, **payload, key: identifier, "event_id": identifier, "event_type": kind,
                  "trace_id": trace, "event_ts": event.strftime("%Y-%m-%d %H:%M:%S.%f")[:-3],
                  "ingest_ts": ingested.isoformat(timespec="milliseconds"), "payload": payload,
                  "business_date": event.date().isoformat(), "row_sequence": sequence}
        if kind == "app":
            result["app_event_type"] = payload["event_type"]
    except (ValueError, KeyError, TypeError, OverflowError):
        result = {**metadata, "event_type": "invalid", "trace_id": trace,
                  "ingest_ts": ingested.isoformat(timespec="milliseconds"), "error_code": "INVALID_EVENT"}
    return json.dumps(result, ensure_ascii=False, separators=(",", ":"))


def main():
    from pyflink.table import DataTypes, EnvironmentSettings, TableEnvironment
    from pyflink.table.udf import udf

    table = TableEnvironment.create(EnvironmentSettings.in_streaming_mode())
    config = table.get_config()
    config.set("pipeline.name", "warehouse_events")
    config.set("execution.checkpointing.interval", "10 s")
    config.set("parallelism.default", "1")
    table.create_temporary_system_function("normalize_record", udf(normalize, result_type=DataTypes.STRING()))
    topics = "|".join(STREAMS)
    table.execute_sql(f"""
        CREATE TABLE raw_events (
            value_text STRING, source_topic STRING METADATA FROM 'topic' VIRTUAL,
            kafka_partition INT METADATA FROM 'partition' VIRTUAL,
            kafka_offset BIGINT METADATA FROM 'offset' VIRTUAL
        ) WITH (
            'connector' = 'kafka', 'topic-pattern' = '({topics})',
            'properties.bootstrap.servers' = 'kafka:19092',
            'properties.group.id' = 'warehouse-events-v1',
            'scan.startup.mode' = 'group-offsets',
            'properties.auto.offset.reset' = 'earliest', 'format' = 'raw'
        )
    """)
    table.execute_sql("""
        CREATE TEMPORARY VIEW records AS SELECT
          normalize_record(source_topic, value_text, kafka_partition, kafka_offset) AS body FROM raw_events
    """)
    jobs = table.create_statement_set()
    for kind in ("auth", "app", "risk_decision", "risk_alert", "dlq"):
        table.execute_sql(f"""
            CREATE TABLE out_{kind} (routing_key STRING, body STRING) WITH (
                'connector' = 'kafka', 'topic' = 'warehouse.{kind}.v1',
                'properties.bootstrap.servers' = 'kafka:19092',
                'sink.delivery-guarantee' = 'at-least-once',
                'key.format' = 'raw', 'key.fields' = 'routing_key',
                'value.format' = 'raw', 'value.fields-include' = 'EXCEPT_KEY'
            )
        """)
        event_kind = "invalid" if kind == "dlq" else kind
        routing = {"auth": "card_id", "app": "session_id", "risk_decision": "auth_id",
                   "risk_alert": "session_id", "dlq": "trace_id"}[kind]
        jobs.add_insert_sql(f"INSERT INTO out_{kind} SELECT JSON_VALUE(body, '$.{routing}'), body FROM records "
                            f"WHERE JSON_VALUE(body, '$.event_type') = '{event_kind}'")
    jobs.execute()


if __name__ == "__main__":
    main()
