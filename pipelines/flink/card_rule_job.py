"""Run the card rule policy in shadow, with CF's Kafka and authorization ID state."""

import argparse
import json
import os
from datetime import datetime, timezone
from urllib.request import Request, urlopen

from pyflink.common import Configuration, Time, Types, WatermarkStrategy
from pyflink.common.serialization import SimpleStringSchema
from pyflink.datastream import StreamExecutionEnvironment
from pyflink.datastream.connectors.kafka import (KafkaOffsetResetStrategy, KafkaOffsetsInitializer,
                                                KafkaRecordSerializationSchema, KafkaSink, KafkaSource)
from pyflink.datastream.functions import KeyedProcessFunction
from pyflink.datastream.state import StateTtlConfig, ValueStateDescriptor

from risk_rules import MINUTE, RulePolicy, alert_id, matches
from rt_features import FirstSeen, KAFKA, epoch_ms

def load_policy():
    if os.getenv("RISK_POLICY_FROM_CONTROL", "false").lower() != "true":
        return RulePolicy()
    request = Request("http://control-api:8000/rules/active",
                      headers={"Authorization": f"Bearer {os.environ['PLATFORM_READER_TOKEN']}"})
    with urlopen(request, timeout=10) as response:
        return RulePolicy.from_config(json.load(response))


def decode_demo_event(raw):
    event = json.loads(raw)
    timestamp = datetime.fromisoformat(event["event_ts"])
    if timestamp.tzinfo is not None:
        timestamp = timestamp.astimezone(timezone.utc).replace(tzinfo=None)
    event["event_ts"] = timestamp.isoformat(sep=" ", timespec="milliseconds")
    return event


class EvaluateCard(KeyedProcessFunction):
    def __init__(self, policy):
        self.policy = policy

    def open(self, runtime):
        descriptor = ValueStateDescriptor("authorization-history", Types.PICKLED_BYTE_ARRAY())
        descriptor.enable_time_to_live(StateTtlConfig.new_builder(Time.hours(3)).build())
        self.history = runtime.get_state(descriptor)

    def process_element(self, event, ctx):
        identifier, amount, ts, channel = event["auth_id"], event["amount_vnd"], epoch_ms(event["event_ts"]), event["channel"]
        frontier, history = self.history.value() or (ts, [])
        if ts < frontier - self.policy.allowed_disorder_ms:
            print(f"Shadow rule event beyond disorder allowance: {identifier}")
            return
        frontier = max(frontier, ts)
        history = [row for row in history if row[2] >= frontier - 60 * MINUTE - self.policy.allowed_disorder_ms]
        current = (identifier, amount, ts, channel)
        for rule in matches(self.policy, current, history):
            aid = alert_id(identifier, self.policy.version, rule)
            payload = {"auth_id": identifier, "rule_id": rule, "rule_version": self.policy.version,
                       "matched": True, "reason_code": rule, "feature_as_of": event["event_ts"]}
            yield json.dumps({
                **payload, "alert_id": aid, "event_id": aid, "event_type": "risk_alert", "pattern": rule,
                "event_ts": event["event_ts"], "business_date": event["business_date"], "amount_vnd": amount,
                "schema_version": 1, "source_system": "card_demo", "trace_id": event["trace_id"],
                "source_partition": event["source_partition"], "source_offset": event["source_offset"],
                "row_sequence": ts, "ingest_ts": datetime.now(timezone.utc).isoformat(timespec="milliseconds"),
                "payload": payload,
            })
        self.history.update((frontier, history + [current]))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--mature-demo", action="store_true",
                        help="Replay linked synthetic authorizations from the dedicated demo topic")
    args = parser.parse_args()
    # This replay never alters the active operational policy or republishes authorizations.
    policy = (RulePolicy(version="mature-outcome-demo-v1", large_amount={"atm": 1, "ecom": 1, "pos": 1})
              if args.mature_demo else load_policy())
    source_topic = "acceptance.mature_auth.v1" if args.mature_demo else "warehouse.auth.v1"
    group_id = "card-mature-outcome-demo-v1" if args.mature_demo else "card-shadow-rules-v1"
    job_name = "card_mature_outcome_demo" if args.mature_demo else "card_rule_job"
    config = Configuration()
    config.set_string("pipeline.name", job_name)
    env = StreamExecutionEnvironment.get_execution_environment(config)
    env.set_parallelism(1)
    env.enable_checkpointing(10_000)
    source = (KafkaSource.builder().set_bootstrap_servers(KAFKA).set_topics(source_topic)
              .set_group_id(group_id).set_starting_offsets(
                  KafkaOffsetsInitializer.committed_offsets(KafkaOffsetResetStrategy.EARLIEST))
              .set_value_only_deserializer(SimpleStringSchema()).build())
    sink = (KafkaSink.builder().set_bootstrap_servers(KAFKA).set_record_serializer(
        KafkaRecordSerializationSchema.builder().set_topic("warehouse.risk_alert.v1")
        .set_value_serialization_schema(SimpleStringSchema()).build()).build())
    stream = env.from_source(source, WatermarkStrategy.no_watermarks(), "standardized authorizations").map(
        decode_demo_event if args.mature_demo else json.loads
    )
    (stream.key_by(lambda event: event["auth_id"]).process(FirstSeen())
     .key_by(lambda event: event["card_id"]).process(EvaluateCard(policy), output_type=Types.STRING()).sink_to(sink))
    env.execute(job_name)


if __name__ == "__main__":
    main()
