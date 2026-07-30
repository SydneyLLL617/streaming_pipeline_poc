import json
import os
from datetime import datetime, timezone

from pyflink.common import Duration, RestartStrategies, Types, WatermarkStrategy
from pyflink.common.serialization import SimpleStringSchema
from pyflink.common.time import Time
from pyflink.common.watermark_strategy import TimestampAssigner
from pyflink.datastream import (
    StreamExecutionEnvironment,
    ProcessFunction,
    KeyedProcessFunction,
    KeyedBroadcastProcessFunction,
)
from pyflink.datastream.connectors.kafka import (
    KafkaSource,
    KafkaSink,
    KafkaRecordSerializationSchema,
    KafkaOffsetsInitializer,
)
from pyflink.datastream.state import ValueStateDescriptor, StateTtlConfig, MapStateDescriptor

KAFKA_BOOTSTRAP_SERVERS = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
SOURCE_TOPIC = os.environ.get("SOURCE_TOPIC", "cashout-requests")
ACCOUNT_CDC_TOPIC = os.environ.get("ACCOUNT_CDC_TOPIC", "cdc.public.accounts")
FRAUD_ALERTS_TOPIC = os.environ.get("FRAUD_ALERTS_TOPIC", "fraud-alerts")
FRAUD_AMOUNT_THRESHOLD = float(os.environ.get("FRAUD_AMOUNT_THRESHOLD", "1000"))
FLINK_PARALLELISM = int(os.environ.get("FLINK_PARALLELISM", "2"))
DEDUP_TTL_SECONDS = int(os.environ.get("DEDUP_TTL_SECONDS", "300"))
WATERMARK_MAX_OUT_OF_ORDERNESS_SECONDS = int(
    os.environ.get("WATERMARK_MAX_OUT_OF_ORDERNESS_SECONDS", "30")
)
VELOCITY_WINDOW_SECONDS = int(os.environ.get("VELOCITY_WINDOW_SECONDS", "30"))


class RequestTimestampAssigner(TimestampAssigner):
    """Extracts event time (ms since epoch) from request_timestamp, so the
    watermark strategy tracks progress against when requests actually
    happened rather than when Flink gets around to processing them --
    otherwise event-time features like the velocity check below can't
    distinguish a genuinely late event from one that's merely out of order.
    """

    def extract_timestamp(self, value, record_timestamp):
        event = json.loads(value)
        return int(datetime.fromisoformat(event["request_timestamp"]).timestamp() * 1000)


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


class DetectVelocityFraud(KeyedProcessFunction):
    """Flags a cashout if the same user made another cashout within
    VELOCITY_WINDOW_SECONDS of it, comparing event time rather than
    processing time -- so a request delayed in transit is still checked
    against the actual gap between requests, not the gap between when Flink
    happened to see them.
    """

    def open(self, runtime_context):
        ttl_config = (
            StateTtlConfig.new_builder(Time.seconds(VELOCITY_WINDOW_SECONDS * 2))
            .set_update_type(StateTtlConfig.UpdateType.OnCreateAndWrite)
            .set_state_visibility(StateTtlConfig.StateVisibility.NeverReturnExpired)
            .build()
        )
        descriptor = ValueStateDescriptor("last_cashout_event_time", Types.LONG())
        descriptor.enable_time_to_live(ttl_config)
        self.last_cashout_state = runtime_context.get_state(descriptor)

    def process_element(self, value, ctx):
        event_time = ctx.timestamp()
        last_event_time = self.last_cashout_state.value()

        if (
            last_event_time is not None
            and event_time - last_event_time <= VELOCITY_WINDOW_SECONDS * 1000
        ):
            event = json.loads(value)
            event["ingestion_time"] = datetime.now(timezone.utc).isoformat()
            event["is_flagged"] = True
            event["flag_reason"] = f"2 cashouts within {VELOCITY_WINDOW_SECONDS}s for user"
            yield json.dumps(event)

        self.last_cashout_state.update(event_time)


# account_id -> JSON {"status": ..., "risk_tier": ...}, fed by Debezium CDC
# events off the accounts table. Broadcast (not keyed) state because every
# parallel subtask of the cashout stream needs the full account table, not
# just the slice for the keys it happens to own.
ACCOUNT_STATE_DESCRIPTOR = MapStateDescriptor("account-status", Types.STRING(), Types.STRING())


class EnrichWithAccountStatus(KeyedBroadcastProcessFunction):
    """Flags a cashout if the account it's on is currently frozen or rated
    high risk, per the latest state Debezium has streamed out of Postgres.

    Unlike DetectFraud/DetectVelocityFraud above, this rule isn't computed
    from the cashout event itself -- it depends on external, mutable
    account state, which is exactly what broadcast state is for: the
    account-status stream is small and infrequently updated relative to
    cashout traffic, so it's broadcast to every subtask instead of shuffled
    by key.
    """

    def process_element(self, value, ctx):
        event = json.loads(value)
        account_state = ctx.get_broadcast_state(ACCOUNT_STATE_DESCRIPTOR)
        account_json = account_state.get(event["account_id"])
        if account_json is None:
            return

        account = json.loads(account_json)
        if account.get("status") == "frozen" or account.get("risk_tier") == "high":
            event["ingestion_time"] = datetime.now(timezone.utc).isoformat()
            event["is_flagged"] = True
            event["flag_reason"] = (
                f"account status={account.get('status')} risk_tier={account.get('risk_tier')}"
            )
            yield json.dumps(event)

    def process_broadcast_element(self, value, ctx):
        cdc_event = json.loads(value)
        after = cdc_event.get("after")
        account_state = ctx.get_broadcast_state(ACCOUNT_STATE_DESCRIPTOR)

        if after is None:
            # Deletes carry the pre-delete row in "before" instead.
            before = cdc_event.get("before")
            if before is not None:
                account_state.remove(before["account_id"])
            return

        account_state.put(
            after["account_id"],
            json.dumps({"status": after["status"], "risk_tier": after["risk_tier"]}),
        )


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
    # Without an explicit strategy, Flink defaults to zero retries, so a
    # transient failure -- e.g. the accounts-cdc-source starting before
    # Debezium has created cdc.public.accounts -- kills the job permanently
    # instead of recovering once the dependency is ready.
    env.set_restart_strategy(RestartStrategies.fixed_delay_restart(5, 10000))

    source = (
        KafkaSource.builder()
        .set_bootstrap_servers(KAFKA_BOOTSTRAP_SERVERS)
        .set_topics(SOURCE_TOPIC)
        .set_group_id("fraud-detection-job")
        .set_starting_offsets(KafkaOffsetsInitializer.latest())
        .set_value_only_deserializer(SimpleStringSchema())
        .build()
    )

    watermark_strategy = WatermarkStrategy.for_bounded_out_of_orderness(
        Duration.of_seconds(WATERMARK_MAX_OUT_OF_ORDERNESS_SECONDS)
    ).with_timestamp_assigner(RequestTimestampAssigner())

    raw_stream = env.from_source(
        source, watermark_strategy, "cashout-requests-source"
    )

    deduped = (
        raw_stream.key_by(lambda v: json.loads(v)["event_id"], key_type=Types.STRING())
        .process(DeduplicateByEventId(), output_type=Types.STRING())
    )

    amount_flagged = deduped.process(DetectFraud(), output_type=Types.STRING())
    velocity_flagged = (
        deduped.key_by(lambda v: json.loads(v)["user_id"], key_type=Types.STRING())
        .process(DetectVelocityFraud(), output_type=Types.STRING())
    )

    account_source = (
        KafkaSource.builder()
        .set_bootstrap_servers(KAFKA_BOOTSTRAP_SERVERS)
        .set_topics(ACCOUNT_CDC_TOPIC)
        .set_group_id("fraud-detection-job-accounts")
        # earliest(), not latest(): the job needs the full current table
        # state -- including Debezium's initial snapshot of pre-existing
        # rows -- not just changes that happen after this job starts.
        .set_starting_offsets(KafkaOffsetsInitializer.earliest())
        .set_value_only_deserializer(SimpleStringSchema())
        .build()
    )
    account_broadcast = env.from_source(
        account_source, WatermarkStrategy.no_watermarks(), "accounts-cdc-source"
    ).broadcast(ACCOUNT_STATE_DESCRIPTOR)

    account_flagged = (
        deduped.key_by(lambda v: json.loads(v)["account_id"], key_type=Types.STRING())
        .connect(account_broadcast)
        .process(EnrichWithAccountStatus(), output_type=Types.STRING())
    )

    fraud_stream = amount_flagged.union(velocity_flagged, account_flagged)
    fraud_stream.sink_to(build_kafka_sink(FRAUD_ALERTS_TOPIC))

    env.execute("cashout-fraud-detection")


if __name__ == "__main__":
    main()
