"""Publish deduplicated upserts for event-time five-minute authorization windows."""

import json
from datetime import datetime, timezone

from pyflink.common import Configuration, Duration, Time, Types, WatermarkStrategy
from pyflink.common.serialization import SimpleStringSchema
from pyflink.common.watermark_strategy import TimestampAssigner
from pyflink.datastream import StreamExecutionEnvironment
from pyflink.datastream.connectors.kafka import (
    KafkaOffsetResetStrategy, KafkaOffsetsInitializer, KafkaRecordSerializationSchema, KafkaSink, KafkaSource,
)
from pyflink.datastream.functions import KeyedProcessFunction
from pyflink.datastream.state import MapStateDescriptor, StateTtlConfig

from rt_features import FirstSeen, KAFKA, epoch_ms


MINUTE = 60_000
WINDOW = 5 * MINUTE
LATE_UPDATE = 5 * MINUTE


class AuthorizationTime(TimestampAssigner):
    def extract_timestamp(self, value, record_timestamp):
        return epoch_ms(value["event_ts"])


class RiskWindows(KeyedProcessFunction):
    def open(self, runtime):
        state = MapStateDescriptor("card-window-totals", Types.LONG(), Types.TUPLE([Types.LONG(), Types.LONG()]))
        state.enable_time_to_live(StateTtlConfig.new_builder(Time.hours(24)).build())
        self.totals = runtime.get_map_state(state)

    def process_element(self, row, ctx):
        timestamp = ctx.timestamp()
        start = timestamp - timestamp % WINDOW
        deadline = start + WINDOW + LATE_UPDATE
        timer = ctx.timer_service()
        if timer.current_watermark() >= deadline:
            return
        count, amount = self.totals.get(start) or (0, 0)
        count += 1
        amount += row["amount_vnd"]
        self.totals.put(start, (count, amount))
        timer.register_event_time_timer(deadline)
        yield json.dumps({
            "card_id": row["card_id"],
            "window_start": datetime.fromtimestamp(start / 1000, timezone.utc).strftime("%Y-%m-%d %H:%M:%S"),
            "auth_count": count, "auth_amount_vnd": amount, "row_sequence": count,
        }, separators=(",", ":"))

    def on_timer(self, timestamp, ctx):
        self.totals.remove(timestamp - WINDOW - LATE_UPDATE)
        return []


def main():
    config = Configuration()
    config.set_string("pipeline.name", "card_risk_windows")
    env = StreamExecutionEnvironment.get_execution_environment(config)
    env.set_parallelism(1)
    env.enable_checkpointing(10_000)
    source = (KafkaSource.builder().set_bootstrap_servers(KAFKA).set_topics("warehouse.auth.v1")
              .set_group_id("card-risk-windows-v1")
              .set_starting_offsets(KafkaOffsetsInitializer.committed_offsets(KafkaOffsetResetStrategy.EARLIEST))
              .set_value_only_deserializer(SimpleStringSchema()).build())
    sink = (KafkaSink.builder().set_bootstrap_servers(KAFKA).set_record_serializer(
        KafkaRecordSerializationSchema.builder().set_topic("warehouse.card_risk_5min.v1")
        .set_value_serialization_schema(SimpleStringSchema()).build()).build())
    watermarks = (WatermarkStrategy.for_bounded_out_of_orderness(Duration.of_minutes(30))
                  .with_timestamp_assigner(AuthorizationTime()).with_idleness(Duration.of_minutes(1)))
    (env.from_source(source, WatermarkStrategy.no_watermarks(), "standardized authorizations").map(json.loads)
     .key_by(lambda row: row["auth_id"]).process(FirstSeen())
     .assign_timestamps_and_watermarks(watermarks)
     .key_by(lambda row: row["card_id"]).process(RiskWindows(), output_type=Types.STRING()).sink_to(sink))
    env.execute("card_risk_windows")


if __name__ == "__main__":
    main()
