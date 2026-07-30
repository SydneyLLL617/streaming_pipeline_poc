import json
import os
import uuid
from datetime import datetime, timezone

from pyflink.common import Types, WatermarkStrategy
from pyflink.common.serialization import SimpleStringSchema
from pyflink.datastream import StreamExecutionEnvironment, ProcessFunction, OutputTag
from pyflink.datastream.connectors.kafka import (
    KafkaSource,
    KafkaSink,
    KafkaRecordSerializationSchema,
    KafkaOffsetsInitializer,
)

KAFKA_BOOTSTRAP_SERVERS = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
SOURCE_TOPIC = os.environ.get("SOURCE_TOPIC", "cashout-requests")
ENRICHED_TOPIC = os.environ.get("ENRICHED_TOPIC", "enriched-events")
FRAUD_ALERTS_TOPIC = os.environ.get("FRAUD_ALERTS_TOPIC", "fraud-alerts")
FRAUD_AMOUNT_THRESHOLD = float(os.environ.get("FRAUD_AMOUNT_THRESHOLD", "5000"))
FLINK_PARALLELISM = int(os.environ.get("FLINK_PARALLELISM", "2"))

FRAUD_ALERT_TAG = OutputTag("fraud-alerts", Types.STRING())


class EnrichAndDetectFraud(ProcessFunction):
    """Tags every event with an event_id + ingestion time, then splits the
    stream into enriched-events (all events) and fraud-alerts (flagged
    events) via a side output.

    The flagging rule below is a placeholder so the two-topic structure is
    provable end-to-end -- real fraud logic (velocity checks, device/IP
    reputation, stateful scoring, etc.) replaces it later.
    """

    def process_element(self, value, ctx):
        event = json.loads(value)
        event["event_id"] = str(uuid.uuid4())
        event["ingestion_time"] = datetime.now(timezone.utc).isoformat()

        # TODO: replace with real fraud-detection logic.
        event["is_flagged"] = event.get("amount", 0) > FRAUD_AMOUNT_THRESHOLD

        if event["is_flagged"]:
            event["flag_reason"] = f"amount exceeds {FRAUD_AMOUNT_THRESHOLD}"
            yield FRAUD_ALERT_TAG, json.dumps(event)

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

    processed = raw_stream.process(EnrichAndDetectFraud(), output_type=Types.STRING())
    fraud_stream = processed.get_side_output(FRAUD_ALERT_TAG)

    processed.sink_to(build_kafka_sink(ENRICHED_TOPIC))
    fraud_stream.sink_to(build_kafka_sink(FRAUD_ALERTS_TOPIC))

    env.execute("cashout-fraud-detection")


if __name__ == "__main__":
    main()
