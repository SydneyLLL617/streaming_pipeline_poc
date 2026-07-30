import json
import os
from datetime import datetime, timezone

from pyflink.common import Types, WatermarkStrategy
from pyflink.common.serialization import SimpleStringSchema
from pyflink.common.time import Time
from pyflink.datastream import (
    StreamExecutionEnvironment,
    ProcessFunction,
    KeyedProcessFunction,
)
from pyflink.datastream.connectors.kafka import (
    KafkaSource,
    KafkaSink,
    KafkaRecordSerializationSchema,
    KafkaOffsetsInitializer,
)
from pyflink.datastream.state import ValueStateDescriptor, StateTtlConfig

KAFKA_BOOTSTRAP_SERVERS = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
SOURCE_TOPIC = os.environ.get("SOURCE_TOPIC", "cashout-requests")
FRAUD_ALERTS_TOPIC = os.environ.get("FRAUD_ALERTS_TOPIC", "fraud-alerts")
FRAUD_AMOUNT_THRESHOLD = float(os.environ.get("FRAUD_AMOUNT_THRESHOLD", "5000"))
FLINK_PARALLELISM = int(os.environ.get("FLINK_PARALLELISM", "2"))
DEDUP_TTL_SECONDS = int(os.environ.get("DEDUP_TTL_SECONDS", "300"))


class DeduplicateByEventId(KeyedProcessFunction):
    """Drops events whose event_id has already been seen within the TTL
    window. Must run keyed by event_id (not per-partition) so that a
    redelivered copy of an event -- which can land on any source
    partition -- is routed to the same subtask as the original and caught.

    event_id is assigned once by the producer before its first send
    attempt, so retried/redelivered copies carry the same id; a random id
    generated here in Flink would instead change on every reprocessing
    attempt and defeat dedup entirely.
    """

    def open(self, runtime_context):
        ttl_config = (
            StateTtlConfig.new_builder(Time.seconds(DEDUP_TTL_SECONDS))
            .set_update_type(StateTtlConfig.UpdateType.OnCreateAndWrite)
            .set_state_visibility(StateTtlConfig.StateVisibility.NeverReturnExpired)
            .build()
        )
        descriptor = ValueStateDescriptor("seen", Types.BOOLEAN())
        descriptor.enable_time_to_live(ttl_config)
        self.seen_state = runtime_context.get_state(descriptor)

    def process_element(self, value, ctx):
        if self.seen_state.value():
            return
        self.seen_state.update(True)
        yield value


class DetectFraud(ProcessFunction):
    """Emits only events that trip the fraud rule, tagged with ingestion
    time and a flag reason, for the fraud-alerts topic.

    This job no longer writes an all-events stream anywhere -- ClickHouse
    reads cashout-requests directly instead, independent of this job. The
    flagging rule below is a placeholder so the alerting path is provable
    end-to-end -- real fraud logic (velocity checks, device/IP reputation,
    stateful scoring, etc.) replaces it later.
    """

    def process_element(self, value, ctx):
        event = json.loads(value)

        # TODO: replace with real fraud-detection logic.
        if event.get("amount", 0) > FRAUD_AMOUNT_THRESHOLD:
            event["ingestion_time"] = datetime.now(timezone.utc).isoformat()
            event["is_flagged"] = True
            event["flag_reason"] = f"amount exceeds {FRAUD_AMOUNT_THRESHOLD}"
            yield json.dumps(event)


def build_kafka_sink(topic: str) -> KafkaSink:
    return (
        KafkaSink.builder()
        .set_bootstrap_servers(KAFKA_BOOTSTRAP_SERVERS)
        .set_record_serializer(
            KafkaRecordSerializationSchema.builder()
            .set_topic(topic)
            .set_value_serialization_schema(SimpleStringSchema())
            .build()
        )
        .build()
    )


def main():
    env = StreamExecutionEnvironment.get_execution_environment()
    env.set_parallelism(FLINK_PARALLELISM)

    source = (
        KafkaSource.builder()
        .set_bootstrap_servers(KAFKA_BOOTSTRAP_SERVERS)
        .set_topics(SOURCE_TOPIC)
        .set_group_id("fraud-detection-job")
        .set_starting_offsets(KafkaOffsetsInitializer.latest())
        .set_value_only_deserializer(SimpleStringSchema())
        .build()
    )

    raw_stream = env.from_source(
        source, WatermarkStrategy.no_watermarks(), "cashout-requests-source"
    )

    deduped = (
        raw_stream.key_by(lambda v: json.loads(v)["event_id"], key_type=Types.STRING())
        .process(DeduplicateByEventId(), output_type=Types.STRING())
    )

    fraud_stream = deduped.process(DetectFraud(), output_type=Types.STRING())
    fraud_stream.sink_to(build_kafka_sink(FRAUD_ALERTS_TOPIC))

    env.execute("cashout-fraud-detection")


if __name__ == "__main__":
    main()
